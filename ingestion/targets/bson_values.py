"""Physical BSON projection and comparison; no database access."""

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


def _depth(value, level, modern):
    if level > 100:
        raise FieldError("BSON_DEPTH", ())
    if isinstance(value, dict):
        for k, v in value.items():
            if k.count(".") >= 255 or not modern and ("." in k or k.startswith("$")):
                raise FieldError("INVALID_KEY", (k,))
            if isinstance(v, (list, dict)):
                _depth(v, level + 1, modern)
    else:
        for v in value:
            if isinstance(v, (list, dict)):
                _depth(v, level + 1, modern)


class Projection:
    def __init__(self, rules, modern):
        from bson import BSON, Int64

        self.encode = BSON.encode
        self.long = Int64
        self.modern = modern
        self.integer = rules["id_rule"]["type"] == "integer"
        self.paths = {}
        for rule in rules["fields"] + rules["derived"]:
            if rule.get("write", True):
                self.paths[tuple(rule["path"])] = rule
        self.casts = [
            (p, r["type"], member_tree(r.get("members", ())))
            for p, r in self.paths.items()
            if r.get("storage") != "item_json_text"
            and ("int64" in r["type"] or any("int64" in m.get("type", "") for m in r.get("members", ())))
        ]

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
            _depth(doc, 1, self.modern)
            size = len(self.encode(doc))
            if size > limit:
                raise FieldError("BSON_SIZE", ())
            return result, size
        except FieldError as error:
            return Result(result.source, doc, error), 0
        except (BSONError, OverflowError, UnicodeError, RecursionError):
            return Result(result.source, doc, FieldError("BSON_ENCODING", ())), 0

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
