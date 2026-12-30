"""Lossless JSON parsing and container traversal. Leaf coercion is supplied by transform."""

import ast
import json
import math
import re
from decimal import Decimal, InvalidOperation

from .models import FieldError, MapEntries
from .temporal import TIME_TYPES, convert_time


_FLAG_VALUES = {0: False, 1: True, None: None}
_FLAG_TYPES = frozenset((bool, int, type(None)))
RULE = ()  # Path keys are strings, None is the array wildcard.


class Fallback(Exception):
    """Compiled fast path declined; the caller runs convert_nested for exact semantics."""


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


def _missing_policy(branch, rule):
    return branch.get(RULE, {}).get("missing", rule.get("missing", "error"))


def effective_type_policy(local, inherited_type, inherited_policy):
    """Resolve one node's effective type and time_policy from its parent context.

    An explicit type replaces the inherited type. An explicit time_policy key,
    including an explicit None, always wins; otherwise the inherited policy is
    used only while the effective type equals the inherited type.
    """
    kind = local["type"] if "type" in local else inherited_type
    if "time_policy" in local:
        policy = local["time_policy"]
    elif kind == inherited_type:
        policy = inherited_policy
    else:
        policy = None
    return kind, policy


def child_type_policy(kind, policy):
    """Return the (inherited_type, inherited_policy) for a node's child slots."""
    if kind == "array":
        return "json", policy
    if kind is not None and kind.startswith("array<"):
        return kind[6:-1], policy
    if kind in ("object", "map", "json"):
        return "json", policy
    return None, None


def _flag_list(values):
    # Python considers 1.0 and Decimal(1) equal to 1. Check exact types
    # before looking up flags, and never mutate a shared source list.
    if values and type(values[0]) not in _FLAG_TYPES:
        return None
    try:
        if set(map(type, values)) <= _FLAG_TYPES:
            return list(map(_FLAG_VALUES.__getitem__, values))
    except (KeyError, TypeError):
        pass
    return None


def convert_nested(value, rule, pg, scalar, members, *, element=None):
    root = tuple(rule["path"])
    text = rule.get("storage") == "item_json_text"
    if isinstance(value, str):
        value = _parse(value, root, rule.get("list_literal", False))

    # A typed scalar list has no per-index rules or nested keys. Its scalar
    # converters already enforce signed range, finite values and valid text.
    # On malformed input use the general walker for exact error codes and paths.
    if element is not None and type(value) is list:
        if rule["type"] == "array<boolean>":
            flags = _flag_list(value)
            if flags is not None:
                return flags
        try:
            return [None if x is None else element(x) for x in value]
        except (ValueError, InvalidOperation, OverflowError):
            pass

    def visit(v, path, inherited_type, inherited_policy, node, nullable=True, *, local=None):
        local = node.get(RULE, {}) if local is None else local
        kind, time_policy = effective_type_policy(local, inherited_type, inherited_policy)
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
            leaf = dict(local, type=kind, time_policy=time_policy)
            result = scalar(v, leaf, path)
            if not pg and not text and kind not in TIME_TYPES:
                return _untyped(result, path, pg, text)
            return result
        inner, child_policy = child_type_policy(kind, time_policy)
        if isinstance(v, list):
            if any(isinstance(key, str) for key in node):
                raise FieldError("EXPECTED_OBJECT", path)
            result = []
            for i, child in enumerate(v):
                encode = text and path == root and child is not None
                if encode and not isinstance(child, (list, dict)):
                    raise FieldError("ITEM_NOT_CONTAINER", (*path, i))
                item = visit(child, (*path, i), inner, child_policy, node.get(None, {}))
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
                result[k] = visit(child, (*path, k), inner, child_policy, node.get(k, {}))
            for key, branch in node.items():
                if key == RULE or key in v:
                    continue
                missing = _missing_policy(branch, rule)
                if missing == "error":
                    raise FieldError("MISSING", (*path, key))
                if missing == "null":
                    result[key] = visit(None, (*path, key), inner, child_policy, branch)
            return result
        if node.keys() - {RULE}:
            raise FieldError("EXPECTED_CONTAINER", path)
        return _untyped(v, path, pg, text)

    return visit(value, root, None, None, members, rule["nullable"], local=rule)


def _fast_untyped(value, pg):
    try:
        return _untyped(value, (), pg, False)
    except FieldError:
        raise Fallback from None


def _fast_key(key, pg):
    if type(key) is not str or "\0" in key:
        raise Fallback
    try:
        _untyped(key, (), pg, False)
    except FieldError:
        raise Fallback from None


def _fast_json(value, pg):
    """Untyped JSON subtree. Native containers are returned unchanged when valid."""
    if value is None:
        return None
    kind = type(value)
    if kind in (bool, int, float, str, Decimal):
        return _fast_untyped(value, pg)
    if kind is dict:
        changed = None
        for key, child in value.items():
            _fast_key(key, pg)
            converted = _fast_json(child, pg)
            if converted is not child:
                if changed is None:
                    changed = dict(value)
                changed[key] = converted
        return value if changed is None else changed
    if kind is list:
        changed = None
        for index, child in enumerate(value):
            converted = _fast_json(child, pg)
            if converted is not child:
                if changed is None:
                    changed = list(value)
                changed[index] = converted
        return value if changed is None else changed
    raise Fallback


def compile_nested(rule, pg, primitive):
    """Compile a happy-path converter for one structured field rule.

    It mirrors convert_nested but binds leaf primitives once. Any shape or value
    the compiled tree does not cover raises Fallback; the caller then runs
    convert_nested, so error codes, paths and missing policies keep one definition.
    """
    if rule.get("storage") == "item_json_text":
        return None
    root_type = rule["type"]
    members = member_tree(rule.get("members", ()))

    def slow(value):
        raise Fallback

    def compile_node(node, inherited_type, inherited_policy, depth, nullable, *, local=None):
        local = node.get(RULE, {}) if local is None else local
        kind, time_policy = effective_type_policy(local, inherited_type, inherited_policy)
        nullable = local.get("nullable", nullable)
        if kind == "array" or kind.startswith("array<"):
            if any(isinstance(key, str) for key in node):
                return slow
            inner, child_policy = child_type_policy(kind, time_policy)
            child = compile_node(node.get(None, {}), inner, child_policy, depth + 1, True)

            def array(value):
                if value is None:
                    if not nullable:
                        raise Fallback
                    return None
                if type(value) is not list:
                    raise Fallback
                return [child(item) for item in value]

            return array
        if kind in ("object", "map"):
            if None in node:
                return slow
            child_kind, child_policy = child_type_policy(kind, time_policy)
            children = {
                key: compile_node(branch, child_kind, child_policy, depth + 1, True)
                for key, branch in node.items() if key is not RULE
            }
            required = []
            filled = []
            for key, branch in node.items():
                if key is RULE:
                    continue
                missing = _missing_policy(branch, rule)
                if missing == "error":
                    required.append(key)
                elif missing == "null":
                    filled.append((key, children[key]))

            def object_node(value):
                if value is None:
                    if not nullable:
                        raise Fallback
                    return None
                if type(value) is not dict:
                    raise Fallback
                out = {}
                for key, child in value.items():
                    _fast_key(key, pg)
                    convert = children.get(key)
                    out[key] = _fast_json(child, pg) if convert is None else convert(child)
                for key in required:
                    if key not in value:
                        raise Fallback
                for key, child in filled:
                    if key not in value:
                        out[key] = child(None)
                return out

            return object_node
        if kind == "json":
            keys = [key for key in node if key is not RULE]
            if not keys:
                def json_generic(value):
                    if value is None:
                        if not nullable:
                            raise Fallback
                        return None
                    return _fast_json(value, pg)

                return json_generic
            if None in node:
                return slow
            child_kind, child_policy = child_type_policy(kind, time_policy)
            children = {key: compile_node(node[key], child_kind, child_policy, depth + 1, True) for key in keys}
            required = []
            filled = []
            for key in keys:
                missing = _missing_policy(node[key], rule)
                if missing == "error":
                    required.append(key)
                elif missing == "null":
                    filled.append((key, children[key]))

            def json_object(value):
                if value is None:
                    if not nullable:
                        raise Fallback
                    return None
                if type(value) is dict:
                    out = {}
                    for key, child in value.items():
                        _fast_key(key, pg)
                        convert = children.get(key)
                        out[key] = _fast_json(child, pg) if convert is None else convert(child)
                    for key in required:
                        if key not in value:
                            raise Fallback
                    for key, child in filled:
                        if key not in value:
                            out[key] = child(None)
                    return out
                raise Fallback

            return json_object
        if kind in TIME_TYPES:
            if pg and (depth != 1 or not root_type.startswith("array<" + kind + ">")):
                return slow

            def time_leaf(value):
                if value is None:
                    if not nullable:
                        raise Fallback
                    return None
                try:
                    return convert_time(value, kind, pg, time_policy)
                except (ValueError, InvalidOperation, OverflowError):
                    raise Fallback from None

            return time_leaf
        convert = primitive(kind, pg, local.get("truncate_places"))
        if convert is None:
            return slow
        if pg:
            def pg_leaf(value):
                if value is None:
                    if not nullable:
                        raise Fallback
                    return None
                try:
                    return convert(value)
                except (ValueError, InvalidOperation, OverflowError):
                    raise Fallback from None

            return pg_leaf

        def leaf(value):
            if value is None:
                if not nullable:
                    raise Fallback
                return None
            try:
                result = convert(value)
                return _untyped(result, (), pg, False)
            except (ValueError, InvalidOperation, OverflowError, FieldError):
                raise Fallback from None

        return leaf

    return compile_node(members, None, None, 0, rule["nullable"], local=rule)
