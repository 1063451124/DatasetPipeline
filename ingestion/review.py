"""Normalize once for validation, read-only comparison and approval."""
import json
import os
import re
import tempfile
from collections import defaultdict
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Literal
from uuid import uuid4

from . import functions, probe_adapter
from .nested import RULE, child_type_policy, effective_type_policy, member_tree
from .models import Plan, PlanDraft, Target, Validation, canonical, digest
from .targets.common import array_parts, projection_type, review_snapshot, type_parts


def _suggested_type(fact):
    """Normalize Probe hints without treating sampled object keys as an exhaustive schema."""
    candidate = fact.get("candidate") or {}
    hint = candidate.get("recommended_logical_type")
    if not hint:
        return "string"
    depth, leaf = array_parts(hint)
    if leaf.startswith("object<") and leaf.endswith(">"):
        leaf = "object"
    elif leaf.startswith("map<") and leaf.endswith(">"):
        leaf = "map"
    elif re.fullmatch(r"decimal\(\d+,\s*\d+\)", leaf):
        leaf = "float64"
    else:
        leaf = {"float32": "float64", "timestamp with time zone": "timestamptz",
                "timestamp_ns": "timestamp", "timestamp_ms": "timestamp", "timestamp_s": "timestamp",
                "integer_text": "string", "numeric_text": "string"}.get(leaf, leaf)
    try:
        type_parts(leaf)
    except ValueError:
        leaf = "json" if depth else "string"
    return "array<" * depth + leaf + ">" * depth


def _draft_fields(inspection, previous):
    facts = inspection.fields
    by_source = defaultdict(list)
    for item in previous:
        by_source[item["source"]].append(item)
    fields = []
    for name in inspection.columns:
        if name not in by_source:
            by_source[name].append(dict(source=name, write=True, path=[name], nullable=True,
                                        type=_suggested_type(facts[name]), storage="preserve",
                                        description_mode="inherit"))
        for item in by_source[name]:
            if item["description_mode"] == "inherit":
                item["description"] = facts[name].get("description")
            fields.append(item)
    return fields


def build_draft(inspection, target, parent=None):
    if parent is None:
        csv = inspection.binding["partitions"][0]["parser"]["format"] == "csv"
        return PlanDraft(inspection, target, _draft_fields(inspection, []),
                         null_tokens=("", "\\N") if csv else ())
    data = parent.payload
    if Target.from_identity(data["target_identity"]) != target:
        raise ValueError("Incompatible parent target")
    policies = data["policies"]
    return PlanDraft(
        inspection, target, _draft_fields(inspection, data["fields"]),
        based_on_plan_id=parent.plan_id, id_rule=data["id_rule"], derived=data["derived"],
        indexes=data["indexes"], functions=(data["functions"] or {}).get("source", ""),
        null_tokens=tuple(policies["null_tokens"]), check_conflicts=policies["check_conflicts"],
        on_invalid=policies["on_invalid"], quarantine_write_errors=policies["quarantine_write_errors"],
    )


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _name(name, pg):
    _require(isinstance(name, str) and name.strip() and "\0" not in name and "://" not in name,
             "Invalid identifier")
    _require(not pg or len(name.encode()) <= 63, "PostgreSQL identifier truncation")


PathKind = Literal["duplicate", "case", "parent_child"]
_PATH_TITLES = {
    "duplicate": "路径重名（Duplicate path）",
    "case": "路径大小写冲突（Case collision）",
    "parent_child": "父子路径冲突（Parent path collision）",
}
_PATH_DETAILS = {
    "duplicate": "两处写出路径完全相同",
    "case": "两处写出路径仅大小写不同",
    "parent_child": "一条写出路径是另一条的前缀",
}
_PATH_CHOICE = (
    "；可将原始 SMILES 列的目标路径改名为 raw_smiles，或将该列设为不写出"
    "（write=false，跳过原列写入）。不会自动改名、删列或关闭冲突检查。"
)
_PATH_ADJUST = (
    "；请调整其中一条规则的目标路径，使写出路径不重名且互不为父子（不因大小写折叠而重复）。"
    "不会自动改名、删列或关闭冲突检查。"
)


@dataclass(frozen=True)
class PathRef:
    group: Literal["fields", "derived"]
    index: int
    path: tuple[str, ...]
    source: str | None
    molecule: str | None

    def to_dict(self):
        return {
            "group": self.group,
            "index": self.index,
            "path": list(self.path),
            "source": self.source,
            "molecule": self.molecule,
        }


@dataclass(frozen=True)
class PathConflict:
    kind: PathKind
    left: PathRef
    right: PathRef

    @property
    def message(self):
        return format_path_conflict(self)

    def to_dict(self):
        return {"kind": self.kind, "left": self.left.to_dict(), "right": self.right.to_dict()}


class PathConflictError(ValueError):
    def __init__(self, conflict: PathConflict):
        self.conflict = conflict
        super().__init__(format_path_conflict(conflict))

    @property
    def kind(self):
        return self.conflict.kind


@dataclass
class _Node:
    name: str
    first: PathRef | None
    children: dict[str, "_Node"] = field(default_factory=dict)
    leaf: PathRef | None = None


def _ref_text(ref):
    path = json.dumps(list(ref.path), ensure_ascii=False)
    if ref.group == "fields":
        return f"字段 {ref.source}（fields[{ref.index}]，目标路径 {path}）"
    if ref.molecule is not None:
        return (f"派生规则 {ref.molecule}（derived[{ref.index}]，来源列 {ref.source}，"
                f"目标路径 {path}）")
    return f"派生函数规则（derived[{ref.index}]，目标路径 {path}）"


def _suggests_raw_smiles(conflict):
    if conflict.kind not in ("duplicate", "case"):
        return False
    for field, derived in ((conflict.left, conflict.right), (conflict.right, conflict.left)):
        if (field.group == "fields" and derived.group == "derived"
                and derived.molecule == "SMILES"
                and field.source is not None and field.source == derived.source):
            return True
    return False


def format_path_conflict(conflict):
    suffix = _PATH_CHOICE if _suggests_raw_smiles(conflict) else _PATH_ADJUST
    return (f"{_PATH_TITLES[conflict.kind]}：{_ref_text(conflict.left)} 与 "
            f"{_ref_text(conflict.right)} {_PATH_DETAILS[conflict.kind]}{suffix}")


def _ref(group, index, item):
    path = item.get("path")
    return PathRef(group, index, tuple(path) if isinstance(path, (list, tuple)) else (),
                   item.get("source"), item.get("molecule"))


def _terminal(node):
    leaves = [node.leaf] if node.leaf is not None else []
    for child in node.children.values():
        leaves.append(_terminal(child))
    return min(leaves, key=lambda ref: (0 if ref.group == "fields" else 1, ref.index))


def _path(path, tree, pg, ref):
    _require(isinstance(path, (list, tuple)) and path, "Missing target path")
    node = tree
    for i, name in enumerate(path):
        _name(name, pg and i == 0)
        key = name.casefold()
        _require(i or key not in {"_id", "run_id"}, "Reserved system column")
        if node.leaf is not None:
            raise PathConflictError(PathConflict("parent_child", node.leaf, ref))
        entry = node.children.get(key)
        if entry is None:
            entry = node.children[key] = _Node(name, ref)
        elif entry.name != name:
            raise PathConflictError(PathConflict("case", entry.first, ref))
        node = entry
    if node.leaf is not None:
        raise PathConflictError(PathConflict("duplicate", node.leaf, ref))
    if node.children:
        raise PathConflictError(PathConflict("parent_child", ref, _terminal(node)))
    node.leaf = ref


def _diagnosable(item, pg):
    if not isinstance(item, dict) or not item.get("write", True):
        return False
    path = item.get("path")
    if not isinstance(path, (list, tuple)) or not path:
        return False
    for i, name in enumerate(path):
        try:
            _name(name, pg and i == 0)
        except ValueError:
            return False
        if not i and name.casefold() in {"_id", "run_id"}:
            return False
    return True


def diagnose_paths(fields, derived=(), *, pg=False):
    """Return the first path conflict for form drafts without normalizing or touching storage."""
    if not isinstance(fields, (list, tuple)) or not isinstance(derived, (list, tuple)):
        return ()
    tree = _Node("", None)
    for group, entries in (("fields", fields), ("derived", derived)):
        for index, item in enumerate(entries):
            if not _diagnosable(item, pg):
                continue
            try:
                _path(item["path"], tree, pg, _ref(group, index, item))
            except PathConflictError as exc:
                return (exc.conflict,)
    return ()


def _validate_members(item, pg):
    depth, leaf = type_parts(item["type"])
    _require(depth or leaf in ("array", "json", "map", "object"), "Member rules require a container")
    _require(
        type(item.get("list_literal", False)) is bool
        and (not item.get("list_literal") or depth or leaf == "array"),
        "Expected list literal opt-in",
    )
    members = item.get("members", [])
    _require(isinstance(members, list), "Invalid members")
    for m in members:
        _require(
            isinstance(m, dict) and m.keys() <= {"path", "type", "nullable", "missing", "time_policy"},
            "Invalid member rule",
        )
        _require(
            type(m.get("nullable", True)) is bool and m.get("missing", "error") in ("omit", "null", "error"),
            "Invalid member policy",
        )
        _require("time_policy" not in m or "type" in m, "Member time_policy requires an explicit type")
    tree = member_tree(members)

    root_type, root_policy = effective_type_policy(item, None, None)
    inherited_type, inherited_policy = child_type_policy(root_type, root_policy)

    def walk(node, inherited_type, inherited_policy):
        local = node.get(RULE, {})
        if local:
            kind, policy = effective_type_policy(local, inherited_type, inherited_policy)
            projection_type({"type": kind, "time_policy": policy}, pg)
        else:
            kind, policy = inherited_type, inherited_policy
        child_kind, child_policy = child_type_policy(kind, policy)
        for key, branch in node.items():
            if key != RULE:
                walk(branch, child_kind, child_policy)

    for branch in tree.values():
        walk(branch, inherited_type, inherited_policy)


def edit_fields(draft, indices, changes, parent=None):
    """Validate the entire projection set before returning a replacement draft."""
    if not isinstance(changes, dict) or parent is not None and not isinstance(parent, list):
        raise ValueError("Invalid field edit")
    if not indices or any(type(i) is not int or not 0 <= i < len(draft.fields) for i in indices):
        raise ValueError("Select fields")
    fields = list(draft.fields)
    for i in set(indices):
        field = fields[i] | changes
        if parent is not None:
            field["path"] = [*parent, field["path"][-1]]
        fields[i] = field
    candidate = replace(draft, fields=fields)
    _projections(candidate, draft.target.backend == "postgresql", [])
    return candidate


def _projections(draft, pg, calls):
    fields, derived = json.loads(canonical([draft.fields, draft.derived]))
    _require(isinstance(fields, list) and isinstance(derived, list)
             and all(isinstance(i, dict) for i in fields + derived), "Invalid projections")
    seen, tree = {}, _Node("", None)
    facts = draft.inspection.fields
    for item in fields:
        _require(not item.keys() & {"molecule", "function", "inputs"}, "Unexpected derivation")
        name, write = item["source"], item["write"]
        _require(name in facts and type(write) is bool, "Invalid source or write decision")
        _require(name not in seen or seen[name] and write, "Inconsistent source decisions")
        seen[name] = write
        mode = item["description_mode"]
        _require(mode in ("inherit", "manual", "clear"), "Invalid description mode")
        if mode == "inherit":
            item["description"] = facts[name].get("description")
        elif mode == "clear":
            item["description"] = None
        else:
            _require(isinstance(item["description"], str) and item["description"], "Missing description")
    _require(set(seen) == set(draft.inspection.columns), "Missing source decision")
    for item in derived:
        _require("write" not in item, "Derived fields must be written")
        if "function" in item:
            _require(not item.keys() & {"molecule", "source"}, "Ambiguous derivation")
            calls.append(item)
        else:
            _require(item["molecule"] in ("SMILES", "flat_smiles", "is_flat")
                     and item["source"] in facts, "Invalid molecule rule")
    allowed = {"source", "write", "path", "type", "nullable", "description", "description_mode",
               "storage", "members", "list_literal", "truncate_places", "time_policy", "missing", "function", "inputs", "molecule"}
    for group, entries in (("fields", fields), ("derived", derived)):
        for index, item in enumerate(entries):
            _require(item.keys() <= allowed, "Unknown projection rule")
            if not item.get("write", True):
                continue
            _path(item["path"], tree, pg, _ref(group, index, item))
            projection_type(item, pg)
            if pg and "source" in item and array_parts(item["type"])[1] == "timestamp":
                native = facts[item["source"]].get("native") or {}
                source_type = native.get("logical_type") or ""
                if array_parts(source_type)[1] in ("timestamp with time zone", "timestamptz"):
                    _require(item.get("time_policy") == "utc_naive", "Offset timestamp requires utc_naive")
            _require(type(item["nullable"]) is bool, "Expected nullable flag")
            _require(item.get("missing", "error") in ("error", "null", "omit"), "Invalid missing policy")
            if "members" in item or "list_literal" in item:
                _validate_members(item, pg)
            places = item.get("truncate_places")
            _require(places is None or item["type"] == "float64" and type(places) is int and 0 <= places <= 8,
                     "Invalid truncate_places")
    return fields, derived


def normalize(draft, python_file=None, *, namespace=None):
    target = draft.target
    pg = target.backend == "postgresql"
    _require(pg or target.backend == "mongodb" and target.schema is None, "Unsupported target")
    for name in ([target.schema] if pg else []) + [target.database, target.name]:
        _name(name, pg)
    rule = dict(draft.id_rule)
    mode = rule.get("mode")
    _require(mode in ("source", "generated", "smiles", "python"), "Select a primary key")
    rule.setdefault("type", "string")
    _require(rule["type"] in ("string", "integer") and
             (mode in ("python", "source") or rule["type"] == "string"), "Invalid key type")
    allowed = {"mode", "type"}
    if mode in ("source", "smiles"):
        allowed.add("source")
        _require(rule["source"] in draft.inspection.columns, "Unknown source for key")
    elif mode == "python":
        allowed.update(("function", "inputs"))
    _require(rule.keys() == allowed, "Unexpected key rule")
    calls = [rule] if mode == "python" else []
    fields, derived = _projections(draft, pg, calls)
    for call in calls:
        _require(isinstance(call["inputs"], (list, tuple)) and set(call["inputs"]) <= set(draft.inspection.columns),
                 "Unknown function inputs")
    names = set()
    for idx in draft.indexes:
        _name(idx["name"], pg)
        _require(idx["name"].casefold() not in names, "Duplicate index")
        names.add(idx["name"].casefold())
        _require(set(idx) == {"name", "keys"} and isinstance(idx["keys"], (list, tuple))
                 and idx["keys"], "Invalid index")
        _require(len({k for k, d in idx["keys"]}) == len(idx["keys"]), "Repeated index key")
        for name, direction in idx["keys"]:
            _name(name, pg)
            _require(type(direction) is int and direction in (-1, 1), "Invalid direction")
    _require(type(draft.check_conflicts) is bool and type(draft.quarantine_write_errors) is bool
             and draft.on_invalid in ("quarantine", "stop") and isinstance(draft.null_tokens, (list, tuple))
             and all(isinstance(t, str) for t in draft.null_tokens), "Invalid policies")
    policies = dict(check_conflicts=draft.check_conflicts, null_tokens=draft.null_tokens,
                    on_invalid=draft.on_invalid, on_duplicate="skip", compare="all_business_fields",
                    quarantine_write_errors=draft.quarantine_write_errors)
    frozen = functions.snapshot(draft, calls, python_file, namespace=namespace)
    rules = dict(format_version=2, source_binding=draft.inspection.binding, id_rule=rule,
                 fields=fields, derived=derived, indexes=draft.indexes, policies=policies, functions=frozen)
    return json.loads(canonical(rules))


def validate_draft(draft, *, python_file=None) -> Validation:
    # Probe warnings remain useful before the target and primary key have been filled in.
    facts = draft.inspection.fields
    warnings = [name for name, f in facts.items()
                if (f.get("candidate") or {}).get("status") != "candidate" or (f.get("nested") or {}).get("limited")
                or f.get("numeric") or any(f.get("risk_counts", {}).values())]
    try:
        rules = normalize(draft, python_file)
    except PathConflictError as exc:
        return Validation((format_path_conflict(exc.conflict),), warnings=tuple(warnings))
    except (ValueError, KeyError, TypeError, OSError) as exc:
        return Validation((str(exc),), warnings=tuple(warnings))
    draft.functions = (rules["functions"] or {}).get("source", "")
    return Validation(warnings=tuple(warnings))


def check_target(draft, adapter, connection, python_file=None):
    rules = normalize(draft, python_file)
    before = adapter.inspect(draft.target, connection)
    review = review_snapshot(rules, draft.target, before)
    revision = digest(canonical([review.review_id, draft.based_on_plan_id]))
    return rules, replace(review, review_id=revision)


def approve_plan(store, draft, adapter, connection, review_id, reviewer, request_id,
                 python_file=None, plan_path=None):
    _require(all(isinstance(x, str) and x.strip() for x in (reviewer, request_id)), "Missing approval ID")
    # A committed request replays against its original evidence, even after DDL or a T6 cache hit.
    previous = store.approval(request_id)
    if previous:
        payload = previous.payload
        identity = payload.pop("target_identity")
        changes = payload.pop("approved_changes")
        original = digest(canonical([payload, identity, changes, []]))
        same = (payload == normalize(draft, python_file)
                and draft.target == Target.from_identity(identity)
                and previous.based_on_plan_id == draft.based_on_plan_id
                and previous.reviewer == reviewer
                and digest(canonical([original, draft.based_on_plan_id])) == review_id)
        _require(same, "Approval request conflict")
        if plan_path is not None:
            export_plan(previous, plan_path)
        return previous
    probe_adapter.verify_inspection(store, draft.inspection)
    rules, review = check_target(draft, adapter, connection, python_file)
    _require(not review.blockers, f"Blocked target: {review.blockers}")
    _require(review_id == review.review_id, "Review expired")
    rules.update(target_identity=review.target_identity, approved_changes=review.changes)
    text = canonical(rules)
    plan = store.save_plan(Plan(uuid4().hex, draft.inspection.observation_id, draft.based_on_plan_id,
                                request_id, 2, text, digest(text), reviewer))
    if plan_path is not None:
        try:
            export_plan(plan, plan_path)
        except (OSError, ValueError) as exc:
            raise OSError(f"Plan {plan.plan_id} committed; retry export_plan") from exc
    return plan


def export_plan(plan, path):
    target = Path(path).expanduser().absolute()
    text = canonical(asdict(plan) | {"plan_json": plan.payload})
    target.parent.mkdir(parents=True, exist_ok=True)
    name = None
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, mode="w", encoding="utf-8", delete=False) as f:
            name = f.name
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        if target.is_symlink() or target.exists():
            if (not target.is_symlink() and target.is_file() and target.stat().st_size == len(text.encode())
                    and target.read_bytes() == text.encode()):
                return target
            raise FileExistsError("Choose a new export path")
        os.replace(name, target)
        return target
    finally:
        if name:
            Path(name).unlink(missing_ok=True)
