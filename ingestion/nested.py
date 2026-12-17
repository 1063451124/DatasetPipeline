"""Lossless JSON parsing and container traversal. Leaf coercion is supplied by transform."""

import ast
import json
import math
import re
from decimal import Decimal, InvalidOperation

from .models import FieldError, MapEntries
from .temporal import TIME_TYPES


RULE = ()  # Path keys are strings, None is the array wildcard.


class _Pairs(list):
    pass


def _parse(text, path, literal=False):
    try:
        if literal:
            node = ast.parse(text, mode="eval").body
            if not isinstance(node, ast.List) or any(
                not isinstance(x, (ast.List, ast.Load, ast.Constant))
                or isinstance(x, ast.Constant)
                and type(x.value) not in (str, int, bool, type(None))
                for x in ast.walk(node)
            ):
                raise ValueError
            return ast.literal_eval(node)
        return json.loads(text, object_pairs_hook=_Pairs, parse_float=Decimal, parse_constant=Decimal)
    except (ValueError, SyntaxError, RecursionError) as exc:
        raise FieldError("INVALID_JSON", path) from exc


def compact(value):
    """Canonical JSON, preserving numeric tokens without a binary64 round-trip."""
    if isinstance(value, dict):
        return "{" + ",".join(compact(k) + ":" + compact(value[k]) for k in sorted(value)) + "}"
    if isinstance(value, list):
        return "[" + ",".join(map(compact, value)) + "]"
    if isinstance(value, (Decimal, float)):
        number = Decimal(str(value))
        if not number.is_finite() or abs(number.adjusted()) > 131072:
            raise ValueError("Unrepresentable decimal")
        if not number:
            return "0"
        text = format(number, "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def member_tree(rules):
    """Upstream [] is a wildcard. A literal opening bracket is escaped as ~2."""
    tree = {}
    for rule in rules:
        path = rule["path"]
        if not isinstance(path, str) or not path.startswith("$/") or re.search(r"~(?![012])", path):
            raise ValueError("Invalid member path")
        node = tree
        for part in path[2:].split("/"):
            key = None if part == "[]" else part.replace("~2", "[").replace("~1", "/").replace("~0", "~")
            node = node.setdefault(key, {})
        if RULE in node:
            raise ValueError("Duplicate member rule")
        node[RULE] = rule
    return tree


def _object(value, path, allow_map):
    if isinstance(value, MapEntries) and not allow_map:
        raise FieldError("MAP_REQUIRES_RULE", path)
    result = {}
    for k, v in value:
        if not isinstance(k, str) or "\0" in k:
            raise FieldError("INVALID_KEY", path)
        if k in result:
            raise FieldError("DUPLICATE_KEY", (*path, k))
        result[k] = v
    return result


def _untyped(value, path, pg, text):
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeError as exc:
            raise FieldError("INVALID_UNICODE", path) from exc
        if not text and pg and "\0" in value:
            raise FieldError("NUL", path)
    elif type(value) is int:
        if not text and not pg and not -(2**63) <= value < 2**63:
            raise FieldError("INTEGER_OVERFLOW", path)
    elif isinstance(value, Decimal):
        if not value.is_finite() or abs(value.adjusted()) > 131072:
            raise FieldError("NUMERIC_RANGE", path)
        if not text and not pg:
            f = float(value)
            if not math.isfinite(f) or Decimal.from_float(f) != value:
                raise FieldError("PRECISION_LOSS", path)
            return f
        if not text and (value.adjusted() >= 131072 or value.as_tuple().exponent < -16383):
            raise FieldError("NUMERIC_RANGE", path)
    elif type(value) is float:
        if not math.isfinite(value):
            raise FieldError("NON_FINITE", path)
    elif type(value) is not bool:
        raise FieldError("UNSUPPORTED_LEAF", path)
    return value


def convert_nested(value, rule, pg, scalar, members, *, element=None):
    root = tuple(rule["path"])
    text = rule.get("storage") == "item_json_text"
    if isinstance(value, str):
        value = _parse(value, root, rule.get("list_literal", False))

    # A typed scalar list has no per-index rules or nested keys. Its scalar
    # converters already enforce signed range, finite values and valid text.
    # On malformed input use the general walker for exact error codes and paths.
    if element is not None and type(value) is list:
        try:
            return [None if x is None else element(x) for x in value]
        except (ValueError, InvalidOperation, OverflowError):
            pass

    def visit(v, path, kind, node, nullable=True):
        local = node.get(RULE, {})
        kind = local.get("type", kind)
        if v is None:
            if not local.get("nullable", nullable):
                raise FieldError("NULL", path)
            return None
        if (
            kind == "object"
            and isinstance(v, str)
            and not text
            and len(path) == len(root) + 1
            and rule["type"] == "array<object>"
        ):
            v = _parse(v, path)
        if isinstance(v, (_Pairs, MapEntries)):
            v = _object(v, path, kind == "map")
        if kind == "array" or kind.startswith("array<"):
            if not isinstance(v, list):
                raise FieldError("EXPECTED_ARRAY", path)
            inner = kind[6:-1] if kind != "array" else "json"
        elif kind in ("object", "map"):
            if not isinstance(v, dict):
                raise FieldError("EXPECTED_OBJECT", path)
        elif kind != "json":
            if kind in TIME_TYPES and (
                text
                or pg
                and (len(path) != len(root) + 1 or not rule["type"].startswith("array<" + kind + ">"))
            ):
                raise FieldError("TIME_REPRESENTATION_REQUIRED", path)
            leaf = dict(local, type=kind)
            if not local and "time_policy" in rule:
                leaf["time_policy"] = rule["time_policy"]
            result = scalar(v, leaf, path)
            if not pg and not text and kind not in TIME_TYPES:
                return _untyped(result, path, pg, text)
            return result
        else:
            inner = "json"
        if isinstance(v, list):
            if any(isinstance(key, str) for key in node):
                raise FieldError("EXPECTED_OBJECT", path)
            result = []
            for i, child in enumerate(v):
                encode = text and path == root and child is not None
                if encode and not isinstance(child, (list, dict)):
                    raise FieldError("ITEM_NOT_CONTAINER", (*path, i))
                item = visit(child, (*path, i), inner, node.get(None, {}))
                if encode:
                    if not isinstance(item, (list, dict)):
                        raise FieldError("ITEM_NOT_CONTAINER", (*path, i))
                    try:
                        item = compact(item)
                    except (ValueError, TypeError) as exc:
                        raise FieldError("JSON_ENCODING", (*path, i)) from exc
                result.append(item)
            return result
        if isinstance(v, dict):
            if None in node:
                raise FieldError("EXPECTED_ARRAY", path)
            result = {}
            for k, child in v.items():
                if not isinstance(k, str) or "\0" in k:
                    raise FieldError("INVALID_KEY", path)
                _untyped(k, (*path, k), pg, text)
                result[k] = visit(child, (*path, k), "json", node.get(k, {}))
            for key, branch in node.items():
                if key == RULE or key in v:
                    continue
                policy = branch.get(RULE, {}).get("missing", rule.get("missing", "error"))
                if policy == "error":
                    raise FieldError("MISSING", (*path, key))
                if policy == "null":
                    result[key] = visit(None, (*path, key), "json", branch)
            return result
        if node.keys() - {RULE}:
            raise FieldError("EXPECTED_CONTAINER", path)
        return _untyped(v, path, pg, text)

    return visit(value, root, rule["type"], members, rule["nullable"])
