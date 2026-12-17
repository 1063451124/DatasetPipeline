"""Compile projections once per plan. One input produces one document or one located error."""

import math
import re
from decimal import Decimal, InvalidOperation, ROUND_DOWN, getcontext
from functools import lru_cache
from uuid import UUID, uuid5

from .models import FieldError, Result, canonical, digest
from .nested import RULE, convert_nested, member_tree
from .temporal import TIME_TYPES, convert_time

GENERATED_V1 = UUID("762999dd-edca-5b3a-89fb-5193009cbd70")
SPACES = " \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u202f\u205f\u3000"
INTEGER = re.compile(r"[+-]?[0-9]+")
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


def generated_key(run_id, pos):
    if run_id is None:
        return "<generated-v1>"
    return uuid5(GENERATED_V1, canonical([run_id, *pos])).hex


def _integer(value, lower, upper):
    if isinstance(value, str) and INTEGER.fullmatch(value.strip()):
        value = int(value)
    if type(value) is not int or not lower <= value < upper:
        raise ValueError("Integer range")
    return value


def _number(value, quantum):
    if type(value) is float and quantum is None:
        if not math.isfinite(value):
            raise ValueError("Non-finite")
        return 0.0 if value == 0 else value
    if type(value) is Decimal:
        number = value
    else:
        text = str(value).strip()
        if type(value) not in (float, int) and not NUMBER.fullmatch(text):
            raise ValueError("Invalid decimal")
        number = Decimal(text)
    if not number.is_finite() or number.adjusted() > 308:
        raise ValueError("Overflow")
    if quantum is not None:
        ctx = getcontext().copy()
        ctx.prec = 320
        ctx.rounding = ROUND_DOWN
        number = ctx.quantize(number, quantum)
    result = float(number)
    if not math.isfinite(result) or (not result and number):
        raise ValueError("Unrepresentable float")
    return 0.0 if result == 0 else result


def _boolean(value):
    if type(value) is bool:
        return value
    if type(value) is int and value in (0, 1):
        return bool(value)
    if type(value) is str:
        token = value.strip().lower()
        if token in ("0", "1", "true", "false"):
            return token in ("1", "true")
    raise ValueError("Invalid boolean")


def _string(value, pg):
    if type(value) not in (str, int, bool, float, Decimal):
        raise ValueError("Invalid string")
    if isinstance(value, (float, Decimal)) and not Decimal(str(value)).is_finite():
        raise ValueError("Non-finite")
    text = str(value)
    if pg and "\0" in text:
        raise ValueError("NUL")
    text.encode()
    return text


@lru_cache(maxsize=64)
def _primitive(kind, pg, places=None):
    """Bind only type parameters. Never retain source data or conversion results."""
    if kind == "boolean":
        return _boolean
    if kind == "string":
        return lambda v: _string(v, pg)
    if kind == "float64":
        quantum = Decimal((0, (1,), -places)) if places is not None else None
        return lambda v: _number(v, quantum)
    if kind in TIME_TYPES:
        return None
    if kind.startswith(("int", "uint")):
        unsigned = kind.startswith("u")
        bits = int(kind.split("int")[1])
        upper = 1 << (bits if unsigned else bits - 1)
        lower = 0 if unsigned else -upper
        return lambda v: _integer(v, lower, upper)
    return None


def scalar(value, rule, path, pg):
    kind = rule["type"]
    try:
        if kind in TIME_TYPES:
            return convert_time(value, kind, pg, rule.get("time_policy"))
        convert = _primitive(kind, pg, rule.get("truncate_places"))
        if convert is None:
            raise ValueError
        return convert(value)
    except (ValueError, InvalidOperation, OverflowError) as exc:
        raise FieldError("INVALID_" + kind.upper(), path) from exc


class _Slow(Exception):
    """Fast converter hit a shape or value the general walker must decide."""


def _fast_untyped(value, pg):
    """Happy-path mirror of nested._untyped(text=False); raises _Slow on doubt."""
    kind = type(value)
    if kind is bool:
        return value
    if kind is str:
        if pg and "\0" in value:
            raise _Slow
        if not value.isascii():
            try:
                value.encode("utf-8")
            except UnicodeError:
                raise _Slow from None
        return value
    if kind is int:
        if not pg and not -(2**63) <= value < 2**63:
            raise _Slow
        return value
    if kind is float:
        if not math.isfinite(value):
            raise _Slow
        return value
    if kind is Decimal:
        if not value.is_finite() or abs(value.adjusted()) > 131072:
            raise _Slow
        if pg:
            if value.adjusted() >= 131072 or value.as_tuple().exponent < -16383:
                raise _Slow
            return value
        f = float(value)
        if not math.isfinite(f) or Decimal.from_float(f) != value:
            raise _Slow
        return f
    raise _Slow


def _fast_slow(value):
    raise _Slow


def _fast_json(value, pg):
    """Untyped JSON subtree: containers keep keys validated, leaves go through _fast_untyped."""
    kind = type(value)
    if value is None:
        return None
    if kind is dict:
        out = {}
        for key, child in value.items():
            if type(key) is not str or "\0" in key:
                raise _Slow
            if not key.isascii():
                try:
                    key.encode("utf-8")
                except UnicodeError:
                    raise _Slow from None
            out[key] = _fast_json(child, pg)
        return out
    if kind is list:
        return [_fast_json(child, pg) for child in value]
    return _fast_untyped(value, pg)


def _fast_converter(rule, pg):
    """Compile one happy-path tree per field rule; any doubt falls back to convert_nested."""
    if rule.get("storage") == "item_json_text":
        return _fast_slow
    root_type = rule["type"]
    members = member_tree(rule.get("members", ()))
    generic = lambda value: _fast_json(value, pg)

    def compile_node(kind, node, depth, nullable):
        local = node.get(RULE, {})
        kind = local.get("type", kind)
        nullable = local.get("nullable", nullable)
        if kind == "array" or kind.startswith("array<"):
            if any(isinstance(key, str) for key in node):
                return _fast_slow
            inner = kind[6:-1] if kind != "array" else "json"
            child = compile_node(inner, node.get(None, {}), depth + 1, True)

            def array(value):
                if value is None:
                    if not nullable:
                        raise _Slow
                    return None
                if type(value) is not list:
                    raise _Slow
                return [child(item) for item in value]

            return array
        if kind in ("object", "map"):
            if None in node:
                return _fast_slow
            children = {
                key: compile_node("json", branch, depth + 1, True)
                for key, branch in node.items()
                if key is not RULE
            }
            missing = []
            for key, branch in node.items():
                if key is RULE:
                    continue
                policy = branch.get(RULE, {}).get("missing", rule.get("missing", "error"))
                if policy == "error":
                    missing.append((key, False, None))
                elif policy == "null":
                    missing.append((key, True, children[key]))

            def obj(value):
                if value is None:
                    if not nullable:
                        raise _Slow
                    return None
                if type(value) is not dict:
                    raise _Slow
                out = {}
                for key, child in value.items():
                    if type(key) is not str or "\0" in key:
                        raise _Slow
                    if not key.isascii():
                        try:
                            key.encode("utf-8")
                        except UnicodeError:
                            raise _Slow from None
                    convert_child = children.get(key, generic)
                    out[key] = convert_child(child)
                for key, null_policy, child in missing:
                    if key in value:
                        continue
                    if null_policy:
                        out[key] = child(None)
                    else:
                        raise _Slow
                return out

            return obj
        if kind == "json":
            if not node or node.keys() == {RULE}:

                def json_generic(value):
                    if value is None:
                        if not nullable:
                            raise _Slow
                        return None
                    return _fast_json(value, pg)

                return json_generic
            if None in node:
                return _fast_slow
            children = {
                key: compile_node("json", branch, depth + 1, True)
                for key, branch in node.items()
                if key is not RULE
            }
            missing = []
            for key, branch in node.items():
                if key is RULE:
                    continue
                policy = branch.get(RULE, {}).get("missing", rule.get("missing", "error"))
                if policy == "error":
                    missing.append((key, False, None))
                elif policy == "null":
                    missing.append((key, True, children[key]))

            def json_obj(value):
                if value is None:
                    if not nullable:
                        raise _Slow
                    return None
                if type(value) is list:
                    raise _Slow
                if type(value) is dict:
                    out = {}
                    for key, child in value.items():
                        if type(key) is not str or "\0" in key:
                            raise _Slow
                        if not key.isascii():
                            try:
                                key.encode("utf-8")
                            except UnicodeError:
                                raise _Slow from None
                        out[key] = children.get(key, generic)(child)
                    for key, null_policy, child in missing:
                        if key in value:
                            continue
                        if null_policy:
                            out[key] = child(None)
                        else:
                            raise _Slow
                    return out
                if node.keys() - {RULE}:
                    raise _Slow
                return _fast_untyped(value, pg)

            return json_obj
        if kind in TIME_TYPES:
            if pg and (depth != 1 or not root_type.startswith("array<" + kind + ">")):
                return _fast_slow
            leaf = dict(local, type=kind)
            if not local and "time_policy" in rule:
                leaf["time_policy"] = rule["time_policy"]

            def time_leaf(value):
                if value is None:
                    if not nullable:
                        raise _Slow
                    return None
                try:
                    return scalar(value, leaf, (), pg)
                except (ValueError, InvalidOperation, OverflowError, FieldError):
                    raise _Slow from None

            return time_leaf
        leaf = dict(local, type=kind)
        if not local and "time_policy" in rule:
            leaf["time_policy"] = rule["time_policy"]

        def leaf_fn(value):
            if value is None:
                if not nullable:
                    raise _Slow
                return None
            try:
                result = scalar(value, leaf, (), pg)
            except (ValueError, InvalidOperation, OverflowError, FieldError):
                raise _Slow from None
            if not pg:
                return _fast_untyped(result, False)
            return result

        return leaf_fn

    fast = compile_node(root_type, members, 0, rule["nullable"])

    def convert(value):
        if isinstance(value, str):
            raise _Slow
        return fast(value)

    return convert


def _projection(rule, pg):
    """Resolve fixed paths, field access and coercion once per plan projection."""
    path = tuple(rule["path"])
    source = None if "function" in rule or "molecule" in rule else rule["source"]
    kind = rule["type"]
    if kind in ("array", "object", "map", "json") or kind.startswith("array<"):
        members = member_tree(rule.get("members", ()))
        element = None
        if kind.startswith("array<") and not members and rule.get("storage") != "item_json_text":
            element = _primitive(kind[6:-1], pg)
        fast = _fast_converter(rule, pg) if element is None else None

        def leaf(value, spec, where):
            return scalar(value, spec, where, pg)

        def convert(value):
            # The bound primitive list path is already the cheapest form; the
            # compiled tree only beats the walker for structured containers.
            if fast is not None:
                try:
                    return fast(value)
                except _Slow:
                    pass
            return convert_nested(value, rule, pg, leaf, members, element=element)
    elif kind in TIME_TYPES:

        def convert(value):
            return scalar(value, rule, path, pg)
    else:
        coerce = _primitive(kind, pg, rule.get("truncate_places"))
        if coerce is None:
            raise ValueError(f"Unsupported scalar type: {kind}")

        def convert(value):
            try:
                return coerce(value)
            except (ValueError, InvalidOperation, OverflowError) as exc:
                raise FieldError("INVALID_" + kind.upper(), path) from exc

    return rule, path, source, convert


def _molecule(text, path):
    from rdkit import Chem, rdBase

    if not isinstance(text, str) or not text.strip():
        raise FieldError("INVALID_SMILES", path)
    with rdBase.BlockLogs():
        mol = Chem.MolFromSmiles(text.strip())
    if mol is None or not mol.GetNumAtoms():
        raise FieldError("INVALID_SMILES", path)
    smiles = Chem.MolToSmiles(mol, canonical=True, isomericSmiles=True)
    Chem.RemoveStereochemistry(mol)
    flat = Chem.MolToSmiles(mol, canonical=True, isomericSmiles=True)
    return {"SMILES": smiles, "flat_smiles": flat, "is_flat": smiles == flat}


class Transform:
    def __init__(self, rules, functions, run_id=None):
        self.id = rules["id_rule"]
        self.pg = rules["target_identity"]["backend"] == "postgresql"
        self.fields = [
            _projection(f, self.pg) for f in [*rules["fields"], *rules["derived"]] if f.get("write", True)
        ]
        self.nulls = frozenset(rules["policies"]["null_tokens"])
        self.functions = functions
        self.run_id = run_id

    def _null(self, value):
        return None if isinstance(value, str) and value.strip(SPACES) in self.nulls else value

    def _key(self, row, resolve):
        if self.id["mode"] == "generated":
            return generated_key(self.run_id, row.pos)
        key = resolve(self.id, ("_id",))
        if self.id["mode"] == "smiles":
            return digest(key)[:20]
        if isinstance(key, str) and (not key.strip() or key.strip() in self.nulls):
            raise FieldError("EMPTY_ID", ("_id",))
        if self.id["type"] == "integer":
            if self.id["mode"] == "python" and type(key) is not int:
                raise FieldError("INVALID_ID", ("_id",))
            return scalar(key, {"type": "int64"}, ("_id",), self.pg)
        if not isinstance(key, str) or self.pg and "\0" in key:
            raise FieldError("INVALID_ID", ("_id",))
        return key

    def __call__(self, row):
        molecules = {}

        def resolve(rule, path):
            if "function" in rule:
                fn = self.functions[rule["function"]]
                args = [self._null(row.values[k]) for k in rule["inputs"]]
                try:
                    return fn(*args)
                except Exception as exc:
                    raise FieldError("FUNCTION_ERROR", path) from exc
            name = rule["source"]
            if "molecule" in rule or rule.get("mode") == "smiles":
                if name not in molecules:
                    molecules[name] = _molecule(self._null(row.values[name]), path)
                return molecules[name][rule.get("molecule", "SMILES")]
            return row.values[name]

        path = ()
        try:
            if row.error:
                raise FieldError(row.error, ())
            doc = {"_id": self._key(row, resolve), "run_id": self.run_id}
            for rule, path, source, convert in self.fields:
                raw = row.values[source] if source is not None else resolve(rule, path)
                value = self._null(raw)
                if value is None:
                    if not rule["nullable"]:
                        raise FieldError("NULL", path)
                else:
                    value = convert(value)
                if len(path) == 1:
                    doc[path[0]] = value
                    continue
                target = doc
                for key in path[:-1]:
                    target = target.setdefault(key, {})
                target[path[-1]] = value
            return Result(row, doc)
        except FieldError as exc:
            return Result(row, None, exc)
        except RecursionError:
            return Result(row, None, FieldError("DEPTH_LIMIT", path))
