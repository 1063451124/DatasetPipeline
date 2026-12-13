"""Pure structural review. No target I/O or SQL execution."""

from dataclasses import asdict, dataclass, replace
from typing import Protocol

from ..temporal import validate_time
from ..models import Connection, Target, TargetReview, canonical, digest


@dataclass(frozen=True)
class Column:
    name: str
    physical: str
    nullable: bool = True
    semantics: str = ""
    omittable: bool = False


@dataclass(frozen=True)
class Index:
    name: str
    keys: tuple[tuple[str, int], ...]
    unique: bool = False
    method: str = "btree"
    condition: str | None = None


@dataclass(frozen=True)
class Snapshot:
    target: Target
    instance: str
    object_id: str | None = None
    columns: tuple[Column, ...] = ()
    indexes: tuple[Index, ...] = ()
    primary_key: tuple[str, ...] = ("_id",)
    nonempty: bool = False
    blockers: tuple[str, ...] = ()
    options_digest: str = ""
    evidence: str = ""
    validator_types: tuple[tuple[str, tuple[str, ...]], ...] = ()
    wire_version: int = 0


class TargetAdapter(Protocol):
    def inspect(self, target: Target, connection: Connection) -> Snapshot: ...

    def bind(self, connection, rules, options, recorded=None, *, apply=False, checkpoint=None): ...


INTEGERS = ("SMALLINT", "INTEGER", "BIGINT")
PG_TYPES = {
    "string": "TEXT",
    "boolean": "BOOLEAN",
    "float64": "DOUBLE PRECISION",
    "int8": "SMALLINT",
    "int16": "SMALLINT",
    "uint8": "SMALLINT",
    "uint16": "INTEGER",
    "int32": "INTEGER",
    "int64": "BIGINT",
    "date": "DATE",
    "time": "TIME",
    "timestamp": "TIMESTAMP",
    "timestamptz": "TIMESTAMPTZ",
    "interval": "INTERVAL",
}


CONTAINERS = {"array", "object", "map", "json"}
SYSTEM_COLUMNS = ("_id", "run_id")


def array_parts(kind):
    """Split only the array wrappers. Quoted object keys may themselves contain angle brackets."""
    if not isinstance(kind, str):
        raise ValueError("Missing field type")
    depth = 0
    while kind.startswith("array<") and kind.endswith(">"):
        depth += 1
        kind = kind[6:-1]
    return depth, kind


def type_parts(kind):
    """Return array depth and the leaf type of a normalized Plan field."""
    depth, kind = array_parts(kind)
    if kind not in PG_TYPES and kind not in CONTAINERS and kind != "datetime":
        raise ValueError(f"Invalid field type: {kind}")
    return depth, kind


def _physical(kind, pg, storage="preserve", time_policy=None):
    """Validate target-specific rules and resolve the physical type in one place."""
    depth, leaf = type_parts(kind)
    if storage == "item_json_text":
        if not depth or (depth == 1 and leaf not in CONTAINERS):
            raise ValueError("item_json_text requires an array of containers")
    elif storage != "preserve":
        raise ValueError("Invalid storage")
    validate_time(leaf, pg, time_policy)
    if not pg:
        if storage == "item_json_text":
            return "array<string>"
        if leaf == "date":
            return "array<" * depth + "datetime" + ">" * depth
        return kind
    if storage == "item_json_text":
        return "TEXT[]"
    if depth == 1 and leaf in PG_TYPES:
        return PG_TYPES[leaf] + "[]"
    if depth == 1 and leaf == "object":
        return "JSONB[]"
    if depth or leaf in CONTAINERS:
        return "JSONB"
    return PG_TYPES[leaf]


def projection_type(rule, pg):
    return _physical(rule["type"], pg, rule.get("storage", "preserve"), rule.get("time_policy"))


def projected(rules, before):
    pg = before.target.backend == "postgresql"
    key = "int64" if rules["id_rule"]["type"] == "integer" else "string"
    cols = {
        "_id": Column("_id", _physical(key, pg), False),
        "run_id": Column("run_id", _physical("string", pg), False),
    }
    for rule in [*rules["fields"], *rules["derived"]]:
        if not rule.get("write", True):
            continue
        name, *tail = rule["path"]
        kind = "object" if tail else rule["type"]
        storage = "preserve" if tail else rule.get("storage", "preserve")
        physical = _physical("object", pg) if tail else projection_type(rule, pg)
        semantics = kind + "/" + storage if kind in CONTAINERS or kind.startswith("array<") else ""
        cols[name] = Column(name, physical, True if tail else rule["nullable"], semantics)
    return cols


def _quote(name):
    return '"' + name.replace('"', '""') + '"'


def _describe(target, action):
    name = _quote(target.name)
    op = action["op"]
    if target.backend == "mongodb":
        return f"{op} {target.database}.{name} {canonical(action)}"
    table = _quote(target.schema) + "." + name
    if op == "create":
        definitions = []
        for c in action["columns"]:
            suffix = "" if c["nullable"] else " NOT NULL"
            if c["name"] == "_id":
                suffix = " PRIMARY KEY"
            definitions.append(_quote(c["name"]) + " " + c["physical"] + suffix)
        return f"CREATE TABLE {table} ({', '.join(definitions)})"
    if op == "index":
        idx = action["index"]
        keys = [_quote(k) + (" ASC" if d == 1 else " DESC") for k, d in idx["keys"]]
        return f"CREATE INDEX {_quote(idx['name'])} ON {table} ({', '.join(keys)})"
    col = action["column"]
    verb = "ADD COLUMN" if op == "add" else "ALTER COLUMN"
    return (
        f"ALTER TABLE {table} {verb} {_quote(col['name'])} "
        + ("TYPE " if op == "widen" else "")
        + col["physical"]
    )


def _wider(wide, narrow):
    return wide in INTEGERS and narrow in INTEGERS and INTEGERS.index(wide) > INTEGERS.index(narrow)


def _column_diff(old, new, pg, actions, errors):
    for name in sorted(old.keys() - new.keys()):
        errors.append(f"Drop or rename {name}")
    for name, col in new.items():
        prev = old.get(name)
        if prev is None:
            if not pg or name in SYSTEM_COLUMNS:
                continue
            if col.nullable:
                actions.append({"op": "add", "column": asdict(col)})
            else:
                errors.append(f"Required addition {name}")
            continue
        if not pg and name == "_id" and prev.physical == "dynamic":
            continue
        if name in SYSTEM_COLUMNS and prev.nullable:
            continue  # Diagnosed by the system-column check.
        # A PG catalog can describe JSONB but cannot infer the approved JSON shape.
        if pg and not prev.semantics:
            prev = replace(prev, semantics=col.semantics)
        if prev == col:
            continue
        if (
            pg
            and name not in SYSTEM_COLUMNS
            and _wider(col.physical, prev.physical)
            and replace(prev, physical=col.physical) == col
        ):
            actions.append({"op": "widen", "column": asdict(col)})
        else:
            errors.append(f"Incompatible column {name}")


def diff(before: Snapshot, after: Snapshot):
    """Both snapshots are complete. Missing old columns here are explicit drops."""
    errors, actions = list(before.blockers), []
    old = {c.name: c for c in before.columns}
    new = {c.name: c for c in after.columns}
    pg = before.target.backend == "postgresql"
    if (before.target, before.instance, before.object_id) != (
        after.target,
        after.instance,
        after.object_id,
    ):
        errors.append("Target identity changed")
    if (
        not before.instance
        or "://" in before.instance
        or before.object_id == ""
        or not pg
        and before.target.backend != "mongodb"
    ):
        errors.append("Unknown target")
    if before.nonempty != after.nonempty:
        errors.append("Unexpected data state change")
    if before.primary_key != ("_id",) or after.primary_key != before.primary_key:
        errors.append("Primary key change")
    if len(old) != len(before.columns) or len(new) != len(after.columns):
        errors.append("Duplicate column")
    required = new if before.object_id is None else old
    for name in SYSTEM_COLUMNS:
        if name not in required or required[name].nullable:
            errors.append(f"Missing or nullable system column {name}")
    if before.object_id is None:
        if old or before.indexes or before.nonempty:
            errors.append("Inconsistent absent target")
        actions.append({"op": "create", "columns": [asdict(c) for c in after.columns]})
    else:
        _column_diff(old, new, pg, actions, errors)
    existing = {i.name: i for i in before.indexes}
    for idx in before.indexes:
        if idx not in after.indexes or pg and idx.unique and idx.keys != (("_id", 1),):
            errors.append(f"Changed or unsupported index {idx.name}")
    for idx in after.indexes:
        if idx.name not in existing:
            if (
                not idx.keys
                or idx.unique
                or idx.condition is not None
                or idx.method != "btree"
                or any(
                    (k not in new and (pg or k.split(".")[0] not in new)) or d not in (-1, 1)
                    for k, d in idx.keys
                )
            ):
                errors.append(f"Unsupported index {idx.name}")
            else:
                actions.append({"op": "index", "index": asdict(idx)})
    if len({i.name.casefold() for i in after.indexes}) != len(after.indexes):
        errors.append("Duplicate index")
    return ([] if errors else actions), tuple(errors)


def review_snapshot(rules, target, before):
    if before.target != target:
        raise ValueError("Unexpected target namespace")
    desired = projected(rules, before)
    columns = {c.name: c for c in before.columns}
    errors = []
    for name, col in columns.items():
        if name not in desired and not (col.nullable or col.omittable):
            errors.append(f"Cannot omit {name}")
        if name in desired:
            requested = desired[name]
            if (
                target.backend == "postgresql"
                and name not in SYSTEM_COLUMNS
                and _wider(col.physical, requested.physical)
            ):
                requested = replace(requested, physical=col.physical)
            desired[name] = replace(requested, omittable=col.omittable)
    columns.update(desired)
    if len({k.casefold() for k in columns}) != len(columns):
        errors.append("Case collision with target")
    indexes = list(before.indexes)
    for index in rules["indexes"]:
        idx = Index(index["name"], tuple(map(tuple, index["keys"])))
        if idx not in indexes:
            indexes.append(idx)
    if target.backend == "mongodb" and before.wire_version:
        errors.extend(_mongo_projection(rules, before, desired, indexes))
    after = replace(before, columns=tuple(columns.values()), indexes=tuple(indexes))
    actions, blocked = diff(before, after)
    blockers = blocked + tuple(errors)
    impact = "no change"
    if blockers:
        impact = "blocked"
    elif actions:
        impact = "DDL locks required" if target.backend == "postgresql" else "collection or index change"
    changes = {
        "before": asdict(before),
        "after": asdict(after),
        "impact": impact,
        "ordered_actions": [] if blockers else actions,
    }
    identity = dict(asdict(target), instance=before.instance, object_id=before.object_id)
    revision = digest(canonical([rules, identity, changes, blockers]))
    ddl = tuple(_describe(target, a) for a in changes["ordered_actions"])
    return TargetReview(revision, canonical(identity), canonical(changes), blockers, ddl)


def _mongo_projection(rules, before, desired, indexes):
    paths = [r["path"] for r in rules["fields"] + rules["derived"] if r.get("write", True)]
    indexed = {k for idx in indexes for k, _ in idx.keys}
    for path in paths:
        if any("." in k or k.startswith("$") for k in path):
            if (
                before.wire_version < 13
                or ".".join(path) in indexed
                or any(k.count(".") >= 255 for k in path)
            ):
                yield f"Explicit alias required for {path}"
    for idx in rules["indexes"]:
        if any(i.name != idx["name"] and i.keys == tuple(map(tuple, idx["keys"])) for i in indexes):
            yield f"Index keys already bound under a different name: {idx['name']}"
        for key, _ in idx["keys"]:
            if key not in SYSTEM_COLUMNS and not any(
                key.split(".") == p[: len(key.split("."))] for p in paths
            ):
                yield f"Unapproved index path {key}"
    for key, types in before.validator_types:
        if key not in desired:
            if "required" in types:
                yield f"Validator requires {key}"
            continue
        kind = desired[key].physical
        physical = {
            "int64": "long",
            "float64": "double",
            "boolean": "bool",
            "datetime": "date",
            "map": "object",
        }.get(kind, kind)
        if kind.startswith(("int", "uint")) and kind != "int64":
            physical = "int"
        if kind.startswith("array<"):
            physical = "array"
        allowed = set(types) - {"required"}
        if allowed and physical != "json" and physical not in allowed:
            yield f"Validator type conflict {key}"
