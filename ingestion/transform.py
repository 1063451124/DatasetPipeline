"""Compile projections once per plan. One input produces one document or one located error."""

import math
import re
from decimal import Context, Decimal, Inexact, InvalidOperation, ROUND_DOWN, Rounded, getcontext
from functools import lru_cache
from threading import local
from uuid import UUID, uuid5

from .models import FieldError, KeyPreview, Result, canonical, digest
from .nested import Fallback, compile_nested, convert_nested, member_tree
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


class _Truncation(local):
    """Keep quantize flags private to the worker thread, outside the shared converter cache."""

    def __init__(self):
        self.context = Context(prec=320, rounding=ROUND_DOWN, Emin=-999999, Emax=999999, clamp=0, traps=[])


_TRUNCATION = _Truncation()


def _quantize(number, quantum):
    # A finite input with adjusted exponent <= 308 and 0..8 places needs
    # at most 317 digits. Only rounding/inexact traps can fire in this range.
    active = getcontext()
    if (
        active.Emin <= -8 and active.Emax >= 308 and not active.clamp
        and not active.traps[Inexact] and not active.traps[Rounded]
    ):
        return _TRUNCATION.context.quantize(number, quantum)
    ctx = active.copy()
    ctx.prec = 320
    ctx.rounding = ROUND_DOWN
    return ctx.quantize(number, quantum)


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
        number = _quantize(number, quantum)
    result = float(number)
    if not math.isfinite(result) or (not result and number):
        raise ValueError("Unrepresentable float")
    return 0.0 if result == 0 else result


_FLAG_VALUES = {0: False, 1: True, None: None}
_FLAG_TYPES = frozenset((bool, int, type(None)))


def _boolean(value):
    if type(value) is bool:
        return value
    if type(value) is int and value in _FLAG_VALUES:
        return _FLAG_VALUES[value]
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
        # The bound primitive list path is already the cheapest form; the
        # compiled tree only beats the walker for structured containers.
        fast = compile_nested(rule, pg, _primitive) if element is None else None

        def leaf(value, spec, where):
            return scalar(value, spec, where, pg)

        def convert(value):
            if element is _boolean and type(value) is list:
                # Python hashes 1.0 and Decimal(1) like 1. Check types before
                # bulk lookup, and keep the original list for other projections.
                try:
                    if set(map(type, value)) <= _FLAG_TYPES:
                        return list(map(_FLAG_VALUES.__getitem__, value))
                except (KeyError, TypeError):
                    pass  # The normal walker locates the offending index.
            # CSV and text storage pass strings; parse them on the general
            # path directly instead of failing the compiled tree per row.
            if fast is not None and type(value) is not str:
                try:
                    return fast(value)
                except Fallback:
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
    def __init__(self, rules, functions, run_id=None, *, trace_key=False):
        self.id = rules["id_rule"]
        self.pg = rules["target_identity"]["backend"] == "postgresql"
        self.fields = [
            _projection(f, self.pg) for f in [*rules["fields"], *rules["derived"]] if f.get("write", True)
        ]
        self.nulls = frozenset(rules["policies"]["null_tokens"])
        self.functions = functions
        self.run_id = run_id
        self.trace_key = bool(trace_key) and self.id.get("mode") == "smiles"

    def _null(self, value):
        return None if isinstance(value, str) and value.strip(SPACES) in self.nulls else value

    def _key(self, row, resolve, trace=None):
        if self.id["mode"] == "generated":
            return generated_key(self.run_id, row.pos)
        key = resolve(self.id, ("_id",))
        if self.id["mode"] == "smiles":
            value = digest(key)[:20]
            if trace is not None:
                trace.update(canonical_smiles=key, document_id=value)
            return value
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
        trace = (
            {"raw_smiles": (row.values or {}).get(self.id.get("source"))}
            if self.trace_key
            else None
        )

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
            doc = {"_id": self._key(row, resolve, trace), "run_id": self.run_id}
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
            return Result(row, doc, key_preview=self._key_preview(trace))
        except FieldError as exc:
            return Result(row, None, exc, self._key_preview(trace))
        except RecursionError:
            return Result(row, None, FieldError("DEPTH_LIMIT", path), self._key_preview(trace))

    @staticmethod
    def _key_preview(trace):
        if trace is None:
            return None
        return KeyPreview(
            trace.get("raw_smiles"), trace.get("canonical_smiles"), trace.get("document_id")
        )
