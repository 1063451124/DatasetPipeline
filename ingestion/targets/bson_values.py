"""Physical BSON projection and comparison; no database access."""

from dataclasses import dataclass

from ..models import FieldError, Result
from ..nested import member_tree, RULE

MISSING = object()


def get(doc, path):
    for key in path:
        if not isinstance(doc, dict) or key not in doc:
            return MISSING
        doc = doc[key]
    return doc


def equal(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(equal(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(equal(x, y) for x, y in zip(a, b))
    return a == b


def _physical(value, kind, node, long):
    if value is None:
        return None
    kind = node.get(RULE, {}).get("type", kind)
    if kind == "int64":
        return long(value)
    if isinstance(value, list):
        inner = kind[6:-1] if kind.startswith("array<") else "json"
        return [_physical(x, inner, node.get(None, {}), long) for x in value]
    if isinstance(value, dict):
        return {k: _physical(v, "json", node.get(k, {}), long) for k, v in value.items()}
    return value


def _scalar_kind(kind):
    return not (kind in ("array", "object", "map", "json") or kind.startswith("array<"))


def _depth(value, level, modern, kind=None):
    if level > 100:
        raise FieldError("BSON_DEPTH", ())
    # A typed array of scalars was already validated leaf by leaf by transform;
    # nothing below it can be a container, so skip the per-element walk.
    if kind and kind.startswith("array<") and _scalar_kind(kind[6:-1]):
        return
    if isinstance(value, dict):
        for k, v in value.items():
            if k.count(".") >= 255 or not modern and ("." in k or k.startswith("$")):
                raise FieldError("INVALID_KEY", (k,))
            if isinstance(v, (list, dict)):
                _depth(v, level + 1, modern)
    else:
        inner = kind[6:-1] if kind and kind.startswith("array<") else None
        for v in value:
            if isinstance(v, (list, dict)):
                _depth(v, level + 1, modern, inner)


@dataclass(frozen=True, kw_only=True)
class EncodedResult(Result):
    """Keep approved Python values available for conflict checks and evidence."""

    wire: object


class Projection:
    def __init__(self, rules, modern, *, for_insert=False):
        from bson import BSON, Int64
        from bson.codec_options import CodecOptions
        from bson.raw_bson import RawBSONDocument

        self.encode = BSON.encode
        self.raw_document = RawBSONDocument
        self.raw_options = CodecOptions(document_class=RawBSONDocument, tz_aware=True)
        self.long = Int64
        self.modern = modern
        self.integer = rules["id_rule"]["type"] == "integer"
        self.paths = {}
        for rule in rules["fields"] + rules["derived"]:
            if rule.get("write", True):
                self.paths[tuple(rule["path"])] = rule
        # Reuse the size check's bytes only for expensive containers. Small
        # documents cost less to re-encode than to wrap and retain.
        self.wire_paths = []
        if for_insert:
            for path, rule in self.paths.items():
                kind = rule["type"]
                if _scalar_kind(kind) or rule.get("storage") == "item_json_text":
                    continue
                scalar_list = kind.startswith("array<") and _scalar_kind(kind[6:-1])
                self.wire_paths.append((path, 512 if scalar_list else 64))
        self.casts = [
            (p, r["type"], member_tree(r.get("members", ())))
            for p, r in self.paths.items()
            if r.get("storage") != "item_json_text"
            and ("int64" in r["type"] or any("int64" in m.get("type", "") for m in r.get("members", ())))
        ]
        # Validate static top-level keys once instead of walking the whole document
        # on every row; only container-valued fields need a runtime depth walk.
        self.key_error = None
        seen = []
        for k in ("_id", "run_id", *(p[0] for p in self.paths)):
            if k in seen:
                continue
            seen.append(k)
            if k.count(".") >= 255 or not modern and ("." in k or k.startswith("$")):
                self.key_error = FieldError("INVALID_KEY", (k,))
                break
        containers = {}
        for p, r in self.paths.items():
            if len(p) > 1:
                kind = None
            else:
                kind = r["type"]
                members = r.get("members", ())
                if not (kind in ("array", "object", "map", "json") or kind.startswith("array<")):
                    continue
                if r.get("storage") == "item_json_text":
                    # Runtime output is a list[str] of compact JSON text.
                    continue
                if kind.startswith("array<") and not members and _scalar_kind(kind[6:-1]):
                    continue
                if members:
                    # Member rules can override the element type (e.g. array<int32>
                    # with $/[] typed object); walk without trusting the declared kind.
                    kind = None
            key = p[0]
            if key in containers:
                if containers[key] != kind:
                    containers[key] = None
            else:
                containers[key] = kind
        self.containers = tuple(containers.items())

    def _reuse_encoding(self, doc):
        # Inspect only configured containers. A large unrelated text field must
        # not cause a second, retained representation of a tiny array.
        for path, threshold in self.wire_paths:
            value = get(doc, path)
            if isinstance(value, (list, dict)) and len(value) >= threshold:
                return True
        return False

    def prepare(self, result, limit):
        from bson.errors import BSONError

        if result.error:
            return result, 0
        doc = result.document
        try:
            if self.integer:
                doc["_id"] = self.long(doc["_id"])
            for path, kind, node in self.casts:
                parent = get(doc, path[:-1])
                parent[path[-1]] = _physical(parent[path[-1]], kind, node, self.long)
            if self.key_error is not None:
                return Result(result.source, doc, self.key_error, key_preview=result.key_preview), 0
            for key, kind in self.containers:
                value = doc.get(key)
                if isinstance(value, (dict, list)):
                    _depth(value, 2, self.modern, kind)
            encoded = self.encode(doc)
            size = len(encoded)
            if size > limit:
                raise FieldError("BSON_SIZE", ())
            if size >= 4096 and self.wire_paths and self._reuse_encoding(doc):
                result = EncodedResult(
                    result.source, doc, key_preview=result.key_preview,
                    wire=self.raw_document(encoded, self.raw_options),
                )
            return result, size
        except FieldError as error:
            return Result(result.source, doc, error, key_preview=result.key_preview), 0
        except (BSONError, OverflowError, UnicodeError, RecursionError):
            error = FieldError("BSON_ENCODING", ())
            return Result(result.source, doc, error, key_preview=result.key_preview), 0

    def differences(self, doc, actual):
        return [path for path in self.paths if not equal(get(doc, path), get(actual, path))]

    def approved(self, actual):
        doc = {"_id": actual["_id"]}
        for path in self.paths:
            value = get(actual, path)
            if value is not MISSING:
                parent = doc
                for k in path[:-1]:
                    parent = parent.setdefault(k, {})
                parent[path[-1]] = value
        return doc
