"""Compile projections once per plan. One input produces one document or one located error."""

import math
import re
from decimal import Decimal, InvalidOperation, ROUND_DOWN, localcontext
from uuid import UUID, uuid5

from .models import FieldError, Result, canonical, digest
from .nested import convert_nested, member_tree
from .temporal import TIME_TYPES, convert_time

GENERATED_V1 = UUID("762999dd-edca-5b3a-89fb-5193009cbd70")
SPACES = " \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u202f\u205f\u3000"
INTEGER = re.compile(r"[+-]?[0-9]+")
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


def generated_key(run_id, pos):
    if run_id is None:
        return "<generated-v1>"
    return uuid5(GENERATED_V1, canonical([run_id, *pos])).hex


def _integer(value, kind):
    if isinstance(value, str) and INTEGER.fullmatch(value.strip()):
        value = int(value)
    unsigned = kind.startswith("u")
    bits = int(kind.split("int")[1])
    bound = 1 << (bits if unsigned else bits - 1)
    if type(value) is not int or not (0 if unsigned else -bound) <= value < bound:
        raise ValueError("Integer range")
    return value


def _number(value, places):
    text = str(value).strip()
    if not NUMBER.fullmatch(text):
        raise ValueError("Invalid decimal")
    number = Decimal(text)
    if number.adjusted() > 308:
        raise ValueError("Overflow")
    if places is not None:
        with localcontext() as ctx:
            ctx.prec = 320
            number = number.quantize(Decimal(1).scaleb(-places), rounding=ROUND_DOWN)
    result = float(number)
    if not math.isfinite(result) or (not result and number):
        raise ValueError("Unrepresentable float")
    return 0.0 if result == 0 else result


def scalar(value, rule, path, pg):
    kind = rule["type"]
    try:
        if kind in TIME_TYPES:
            return convert_time(value, kind, pg, rule.get("time_policy"))
        if kind == "string" and type(value) in (str, int, bool, float, Decimal):
            if isinstance(value, (float, Decimal)) and not Decimal(str(value)).is_finite():
                raise ValueError
            text = str(value)
            if pg and "\0" in text:
                raise ValueError
            text.encode()
            return text
        if kind == "boolean":
            if type(value) is bool:
                return value
            if type(value) in (int, str):
                token = str(value).strip().lower()
                if token in ("0", "1", "true", "false"):
                    return token in ("1", "true")
        if kind.startswith(("int", "uint")):
            return _integer(value, kind)
        if kind == "float64":
            return _number(value, rule.get("truncate_places"))
        raise ValueError
    except (ValueError, InvalidOperation, OverflowError) as exc:
        raise FieldError("INVALID_" + kind.upper(), path) from exc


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
        self.fields = [
            (f, member_tree(f.get("members", ())))
            for f in [*rules["fields"], *rules["derived"]]
            if f.get("write", True)
        ]
        self.pg = rules["target_identity"]["backend"] == "postgresql"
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

        def leaf(value, rule, path):
            return scalar(value, rule, path, self.pg)

        path = ()
        try:
            if row.error:
                raise FieldError(row.error, ())
            doc = {"_id": self._key(row, resolve), "run_id": self.run_id}
            for rule, members in self.fields:
                path = tuple(rule["path"])
                value = self._null(resolve(rule, path))
                if value is None:
                    if not rule["nullable"]:
                        raise FieldError("NULL", path)
                elif rule["type"] in ("array", "object", "map", "json") or rule["type"].startswith("array<"):
                    value = convert_nested(value, rule, self.pg, leaf, members)
                else:
                    value = leaf(value, rule, path)
                target = doc
                for key in path[:-1]:
                    target = target.setdefault(key, {})
                target[path[-1]] = value
            return Result(row, doc)
        except FieldError as exc:
            return Result(row, None, exc)
        except RecursionError:
            return Result(row, None, FieldError("DEPTH_LIMIT", path))
