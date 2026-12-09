"""Bounded structural observations of JSON values."""
import json
from itertools import islice

from schema_probe.models import NestedObservation

MAX_CELL_CHARS = 65_536
MAX_MEMBERS = 128
MAX_DEPTH = 8
MAX_PATHS = 4096


def _kind(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        for bits in (8, 16, 32, 64, 128):
            if -(1 << (bits - 1)) <= value < (1 << (bits - 1)):
                return f"int{bits}"
        return "integer"
    if isinstance(value, float):
        return "decimal"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    raise ValueError(f"Unsupported JSON value: {type(value).__name__}")


def _reject_constant(value: str):
    raise ValueError(f"Non-finite JSON number: {value}")


def observe_json(raw: str, result: NestedObservation | None = None) -> NestedObservation:
    result = result if result is not None else NestedObservation()
    if len(raw) > MAX_CELL_CHARS:
        result.skipped_cells += 1
        result.limited = True
        return result
    try:
        value = json.loads(raw, parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        result.skipped_cells += 1
        return result
    result.observed_cells += 1
    todo = [(value, "$", 0)]
    while todo:
        value, path, depth = todo.pop()
        if depth > MAX_DEPTH or (path not in result.path_types and len(result.path_types) >= MAX_PATHS):
            result.limited = True
            continue
        kinds = set(result.path_types.get(path, ()))
        kinds.add(_kind(value))
        result.path_types[path] = sorted(kinds)
        if isinstance(value, (list, dict)):
            if len(value) > MAX_MEMBERS:
                result.limited = True
            if isinstance(value, list):
                todo.extend((item, path + "/[]", depth + 1) for item in value[:MAX_MEMBERS])
            else:
                for key, item in islice(value.items(), MAX_MEMBERS):
                    key = key.replace("~", "~0").replace("/", "~1").replace("[", "~2")
                    todo.append((item, path + "/" + key, depth + 1))
    return result
