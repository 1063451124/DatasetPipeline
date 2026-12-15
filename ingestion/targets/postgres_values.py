"""PostgreSQL value projection, without importing the driver at module load."""

import json
import math
from decimal import Decimal

from ..models import FieldError, Result
from ..temporal import Interval
from .common import projected, Snapshot

MISSING = object()


def copy_type(physical):
    if physical.endswith("[]"):
        return copy_type(physical[:-2]) + "[]"
    return {"SMALLINT": "int2", "INTEGER": "int4", "BIGINT": "int8",
            "DOUBLE PRECISION": "float8", "BOOLEAN": "bool"}.get(physical, physical.lower())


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


def json_equal(a, b):
    if type(a) in (int, float, Decimal) and type(b) in (int, float, Decimal):
        return Decimal(str(a)) == Decimal(str(b))
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(json_equal(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(json_equal(x, y) for x, y in zip(a, b))
    return a == b


def _validate(value):
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("NUL")
        value.encode("utf-8")
    elif isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Non-finite")
    elif isinstance(value, dict):
        for key, child in value.items():
            _validate(key)
            _validate(child)
    elif isinstance(value, list):
        for child in value:
            _validate(child)


_COPY_SPECIAL = b"\\\b\f\n\r\t\v"


def _int_bounds(kind):
    if kind.startswith(("int", "uint")) and kind[3:].lstrip("int").isdigit():
        unsigned = kind.startswith("uint")
        bits = int(kind[4:] if unsigned else kind[3:])
        bound = 1 << (bits if unsigned else bits - 1)
        return (0 if unsigned else -bound), bound
    return None


def _compile_validator(kind):
    """Build a single-pass validator that enforces both UTF-8/NUL/finite and logical bounds."""
    if kind.startswith("array<") and kind.endswith(">"):
        inner = _compile_validator(kind[6:-1])

        def check_array(value):
            if value is None:
                return
            if not isinstance(value, list):
                raise ValueError("Expected array")
            for item in value:
                inner(item)

        return check_array
    bounds = _int_bounds(kind)
    if bounds is not None:
        low, high = bounds

        def check_int(value):
            if value is not None and (type(value) is not int or not low <= value < high):
                raise ValueError("Integer range")

        return check_int
    if kind == "boolean":
        def check_bool(value):
            if value is not None and type(value) is not bool:
                raise ValueError("Expected boolean")

        return check_bool
    if kind == "float64":
        def check_float(value):
            if value is not None and (type(value) is not float or not math.isfinite(value)):
                raise ValueError("Expected finite float")

        return check_float
    return _validate


def _typed(value, kind):
    if value is None:
        return
    if kind.startswith("array<") and kind.endswith(">"):
        if not isinstance(value, list):
            raise ValueError("Expected array")
        inner = kind[6:-1]
        for item in value:
            _typed(item, inner)
    elif (bounds := _int_bounds(kind)) is not None:
        low, high = bounds
        if type(value) is not int or not low <= value < high:
            raise ValueError("Integer range")
    elif kind == "boolean" and type(value) is not bool:
        raise ValueError("Expected boolean")
    elif kind == "float64" and (type(value) is not float or not math.isfinite(value)):
        raise ValueError("Expected finite float")


def _escape_copy_field(field):
    if field is None:
        return b"\\N"
    raw = field if type(field) is bytes else bytes(field)
    if len(raw.translate(None, _COPY_SPECIAL)) == len(raw):
        return raw
    return (
        raw.replace(b"\\", b"\\\\")
        .replace(b"\b", b"\\b")
        .replace(b"\f", b"\\f")
        .replace(b"\n", b"\\n")
        .replace(b"\r", b"\\r")
        .replace(b"\t", b"\\t")
        .replace(b"\v", b"\\v")
    )


def _json_dumps(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


class Projection:
    def __init__(self, rules, target):
        from psycopg import adapters, pq
        from psycopg.adapt import PyFormat, Transformer
        from psycopg.types.json import Jsonb

        self.paths = {tuple(r["path"]): r for r in rules["fields"] + rules["derived"] if r.get("write", True)}
        self.columns = projected(rules, Snapshot(target, "projection"))
        self.names = list(self.columns)
        self.formats = [PyFormat.TEXT] * len(self.names)
        self.transformer = Transformer()
        self.transformer.set_dumper_types(
            [adapters.types.get_oid(copy_type(self.columns[n].physical)) for n in self.names], pq.Format.TEXT
        )
        self._jsonb = Jsonb
        self._value_plan = tuple(
            (
                name,
                1 if col.physical == "JSONB"
                else 2 if col.physical == "JSONB[]"
                else 3 if col.physical == "INTERVAL"
                else 4 if col.physical == "INTERVAL[]"
                else 0,
            )
            for name, col in self.columns.items()
        )
        self._direct_checks = []
        self._folded_tops = set()
        self._folded_checks = []
        for path, rule in self.paths.items():
            if len(path) == 1:
                checker = _validate if rule.get("storage") == "item_json_text" else _compile_validator(rule["type"])
                self._direct_checks.append((path[0], checker))
            else:
                self._folded_tops.add(path[0])
                if rule.get("storage") != "item_json_text":
                    self._folded_checks.append((path, rule["type"]))
        self._checked_keys = {"_id", "run_id", *(n for n, _ in self._direct_checks), *self._folded_tops}

    def _validate_doc(self, doc):
        _validate(doc.get("_id"))
        _validate(doc.get("run_id"))
        for name, checker in self._direct_checks:
            if name in doc:
                checker(doc[name])
        for top in self._folded_tops:
            if top in doc:
                _validate(doc[top])
        for path, kind in self._folded_checks:
            value = get(doc, path)
            if value is not MISSING:
                _typed(value, kind)
        if len(doc) > len(self._checked_keys) or not self._checked_keys.issuperset(doc):
            for key, value in doc.items():
                if key not in self._checked_keys:
                    _validate(key)
                    _validate(value)

    def encode_copy_tail(self, doc):
        """Encode one document into a PostgreSQL TEXT COPY row tail (without src_pos)."""
        fields = self.transformer.dump_sequence(self.values(doc), self.formats)
        return b"\t".join(_escape_copy_field(field) for field in fields) + b"\n"

    def prepare_tail(self, result, limit, max_rows=4096):
        import psycopg

        if result.error:
            return result, 0, None
        try:
            self._validate_doc(result.document)
            tail = self.encode_copy_tail(result.document)
            size = len(str(max_rows - 1)) + 1 + len(tail)
            if size > limit:
                raise ValueError("Too large")
            return result, size, tail
        except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError, psycopg.Error):
            return Result(result.source, result.document, FieldError("PG_ENCODING", ())), 0, None

    def prepare(self, result, limit, max_rows=4096):
        prepared, size, _ = self.prepare_tail(result, limit, max_rows)
        return prepared, size

    def values(self, doc):
        Jsonb = self._jsonb
        values = []
        for name, tag in self._value_plan:
            value = doc.get(name)
            if value is not None:
                if tag == 1:
                    value = Jsonb(value, dumps=_json_dumps)
                elif tag == 2:
                    value = [None if x is None else Jsonb(x) for x in value]
                elif tag == 3 and isinstance(value, Interval):
                    value = f"{value.months} mons {value.days} days {value.microseconds} microseconds"
                elif tag == 4:
                    value = [None if x is None else f"{x.months} mons {x.days} days {x.microseconds} microseconds" for x in value]
            values.append(value)
        return values

    def differences(self, doc, actual):
        return [p for p in self.paths if not (
            json_equal if self.columns[p[0]].physical.startswith("JSONB") else equal
        )(get(doc, p), get(actual, p))]

    def approved(self, actual):
        doc = {"_id": actual["_id"]}
        for path in self.paths:
            value = get(actual, path)
            if value is not MISSING:
                parent = doc
                for key in path[:-1]:
                    parent = parent.setdefault(key, {})
                parent[path[-1]] = value
        return doc
