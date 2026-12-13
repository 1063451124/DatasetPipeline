"""Read source observations and freeze the field and target choices approved by a reviewer."""

import copy
import hashlib
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from . import source

DECIMAL_RECOMMENDATION = re.compile(r"decimal\(\s*\d+\s*,\s*\d+\s*\)")
FIELD_REVIEW_KEYS = {"description", "schema_review"}


def _report(raw):
    report = json.loads(raw)
    if not isinstance(report, dict) or report.get("report_schema_version") != 5:
        raise ValueError("Expected a standalone Probe v5 report")
    return report


def _default_null_tokens(report):
    return [] if report["scan"].get("source_format") == "parquet" else ["", "\\N"]


def open_report(path):
    """Read a single immutable observation and provide an editable starting draft."""
    path = Path(path).expanduser().resolve(strict=True)
    raw = path.read_bytes().decode("utf-8")
    report = _report(raw)
    fields = []
    for name in report["columns"]:
        observed = report["fields"][name]
        recommendation = (observed.get("candidate") or {}).get("recommended_logical_type")
        default_type = None
        if isinstance(recommendation, str):
            if recommendation in {"timestamp", "timestamp_ns"}:
                default_type = "datetime"
            elif recommendation in source.TYPES:
                default_type = recommendation
            elif DECIMAL_RECOMMENDATION.fullmatch(recommendation):
                default_type = "float64"
        field = {"source": name, "path": [name], "write": True, "type": default_type,
                 "nullable": bool(observed.get("confirmed_null_count", 0))}
        if "description" in observed:
            description = observed["description"]
            if not isinstance(description, str):
                raise ValueError(f"{name}: the Probe description must be text")
            if description.strip():
                field["description"] = description
        fields.append(field)
    return {"path": str(path), "raw": raw, "report": report,
            "draft": {"target": {}, "id": {}, "fields": fields, "indexes": [],
                      "null_tokens": _default_null_tokens(report), "on_invalid": "quarantine"}}


def same_observation(left, right):
    """Probe review copies may differ in field descriptions and human review notes."""
    if left == right:
        return True
    if ({k: v for k, v in left.items() if k != "fields"}
            != {k: v for k, v in right.items() if k != "fields"}):
        return False
    old, new = left["fields"], right["fields"]
    return old.keys() == new.keys() and all(
        {k: v for k, v in old[name].items() if k not in FIELD_REVIEW_KEYS}
        == {k: v for k, v in new[name].items() if k not in FIELD_REVIEW_KEYS}
        for name in old
    )


def inherit_rules(observation, approved):
    """Reuse approved choices and refresh descriptions that followed the previous report."""
    previous = _report(approved["report_raw"])
    if not same_observation(previous, observation["report"]):
        raise ValueError("所选任务和当前报告的探查内容不一致")
    rules = copy.deepcopy(approved["rules"])
    defaults = {field["source"]: field for field in observation["draft"]["fields"]}
    for field in rules["fields"]:
        name = field["source"]
        incoming = defaults[name]
        if "description" in incoming and (
                "description" not in field or field["description"] == previous["fields"][name].get("description")):
            field["description"] = incoming["description"]
    return rules


def _path(parts):
    if (not isinstance(parts, list) or not 1 <= len(parts) <= 32
            or any(not isinstance(p, str) or not p.strip() or p.startswith("$")
                   or "." in p or "\x00" in p for p in parts)):
        raise ValueError("A target path needs nonempty field names without a dot, leading $ or NUL")
    return tuple(parts)


def check_rules(report, draft):
    """Return the normalized approved rules or a path-specific validation error."""
    columns = set(report["columns"])
    rules = copy.deepcopy(draft)
    if not isinstance(rules, dict) or rules.keys() - {"target", "id", "fields", "derived", "indexes", "null_tokens", "on_duplicate", "on_invalid"}:
        raise ValueError("Unexpected write-plan options")
    target = rules.get("target")
    if not isinstance(target, dict):
        raise ValueError("Specify the pre-existing target")
    backend = target.get("backend", "mongodb")
    if backend in {"duckdb", "postgresql"}:
        names = ("schema", "table")
        if (target.keys() - {"backend", "schema", "table", "id_type", "description"}
                or target.get("id_type") not in ("string", "integer")):
            raise ValueError("Specify a SQL schema, table and string or integer id_type")
    elif backend == "mongodb":
        names = ("database", "collection")
        if target.keys() - {"backend", "database", "collection", "description"}:
            raise ValueError("Specify a MongoDB database and collection")
    else:
        raise ValueError("Target backend must be mongodb, duckdb or postgresql")
    if any(not isinstance(target.get(k), str) or not target[k].strip()
           or "\x00" in target[k] or backend == "mongodb" and "$" in target[k] for k in names):
        raise ValueError("Target names must be nonempty strings")
    if "description" in target and not isinstance(target["description"], str):
        raise ValueError("Target description must be text")
    identity = rules.get("id")
    mode = identity.get("mode") if isinstance(identity, dict) else None
    if mode == "python":
        if set(identity) != {"mode", "function", "inputs"}:
            raise ValueError("A Python ID needs a function and source inputs")
        _python_call(identity, columns)
    elif mode == "generated":
        if set(identity) != {"mode"}:
            raise ValueError("A generated ID takes no source column")
    elif (mode not in ("source", "smiles") or set(identity) != {"mode", "source"}
          or not isinstance(identity["source"], str) or identity["source"] not in columns):
        raise ValueError("Choose a source column, SMILES, a generated ID, or a Python function")
    if mode in {"smiles", "generated"} and target.get("id_type") == "integer":
        raise ValueError("The selected ID rule produces text; choose a string primary key")
    if rules.setdefault("on_duplicate", "skip") != "skip" or rules.setdefault("on_invalid", "quarantine") not in ("stop", "quarantine"):
        raise ValueError("Supported policies: skip an existing ID; stop or quarantine on an invalid source row")
    reserved = {"_id", "metadata_id", "submission_id"}
    allowed_types = source.target_types(backend)
    paths = {}
    fields = rules.get("fields")
    if not isinstance(fields, list) or not fields:
        raise ValueError("Specify write or skip for every source column")
    choices = {}
    for field in fields:
        if (not isinstance(field, dict)
                or field.keys() - {"source", "path", "write", "type", "nullable", "description", "truncate_places"}
                or not isinstance(field.get("source"), str) or field["source"] not in columns):
            raise ValueError("Invalid source field rule")
        name = field["source"]
        if type(field.get("write")) is not bool:
            raise ValueError(f"{name}: explicitly choose write true or false")
        if choices.setdefault(name, field["write"]) != field["write"]:
            raise ValueError(f"{name}: conflicting write and skip choices")
        if not field["write"]:
            continue
        _add_field(field, paths, reserved, allowed_types)
    missing = [name for name in report["columns"] if name not in choices]
    if missing:
        raise ValueError("Missing write or skip choices: " + ", ".join(missing))

    derived = rules.setdefault("derived", [])
    if not isinstance(derived, list):
        raise ValueError("Derived fields must be a list")
    for field in derived:
        if not isinstance(field, dict):
            raise ValueError("Invalid derived field")
        if "builtin" in field:
            if (field.keys() - {"builtin", "source", "path", "description", "type", "nullable"}
                    or not isinstance(field["builtin"], str) or field["builtin"] not in source.MOLECULE_FIELDS
                    or not isinstance(field.get("source"), str) or field["source"] not in columns):
                raise ValueError("A molecule field needs a supported builtin and a SMILES source column")
            field["type"], field["nullable"] = source.MOLECULE_FIELDS[field["builtin"]], False
        else:
            if field.keys() - {"function", "inputs", "path", "type", "nullable", "description", "truncate_places"}:
                raise ValueError("Invalid Python derived field")
            _python_call(field, columns)
        _add_field(field, paths, reserved, allowed_types)
    ordered = sorted(paths)
    for left, right in zip(ordered, ordered[1:]):
        if right[:len(left)] == left:
            raise ValueError(f"Field and nested path collide at {'.'.join(left)}")
    tokens = rules.setdefault("null_tokens", _default_null_tokens(report))
    if (not isinstance(tokens, list) or any(not isinstance(token, str) for token in tokens)
            or len(tokens) != len(set(tokens))):
        raise ValueError("Null tokens must be distinct strings")
    indexes = rules.setdefault("indexes", [])
    if not isinstance(indexes, list):
        raise ValueError("Indexes must be a list")
    if indexes and backend != "mongodb":
        raise ValueError("Create relational indexes in the existing database")
    names, patterns = set(), set()
    for index in indexes:
        if (not isinstance(index, dict) or index.keys() - {"name", "keys"}
                or not isinstance(index.get("name"), str) or not index["name"].strip()
                or "\x00" in index["name"] or index["name"] == "_id_"
                or not isinstance(index.get("keys"), list) or not index["keys"]):
            raise ValueError("Specify an ordinary compound or single-field index")
        keys = []
        for pair in index["keys"]:
            if (not isinstance(pair, list) or len(pair) != 2
                    or not isinstance(pair[0], str) or type(pair[1]) is not int or pair[1] not in (-1, 1)):
                raise ValueError("An index key is [dotted_path, 1 or -1]")
            path = _path(pair[0].split("."))
            if path not in paths and path not in {("metadata_id",), ("submission_id",)}:
                raise ValueError(f"Index key refers to an unwritten field: {pair[0]}")
            keys.append(tuple(pair))
        pattern = tuple(keys)
        if (index["name"] in names or pattern in patterns
                or len({k for k, _ in keys}) != len(keys)):
            raise ValueError(f"Duplicate index or key: {index['name']}")
        names.add(index["name"])
        patterns.add(pattern)
    return rules


def _add_field(field, paths, reserved, allowed_types):
    path = _path(field.get("path"))
    name = ".".join(path)
    if path[0] in reserved or path in paths:
        raise ValueError(f"Reserved or duplicate target path: {name}")
    kind = field.get("type")
    if not isinstance(kind, str) or kind not in allowed_types:
        raise ValueError(f"{name}: unsupported target type {kind!r}; select one of {', '.join(sorted(allowed_types))}")
    if type(field.get("nullable")) is not bool:
        raise ValueError(f"{name}: choose whether an empty source value can be written as null")
    if "description" in field and not isinstance(field["description"], str):
        raise ValueError(f"{name}: the approved description must be text")
    places = field.get("truncate_places")
    if places is not None and (kind != "float64" or type(places) is not int or not 0 <= places <= 8):
        raise ValueError(f"{name}: truncation requires float64 and 0–8 places")
    paths[path] = field


def _python_call(rule, columns):
    name, inputs = rule.get("function"), rule.get("inputs")
    if (not isinstance(name, str) or not name.isidentifier() or name.startswith("_")
            or not isinstance(inputs, list)
            or any(not isinstance(column, str) or column not in columns for column in inputs)):
        raise ValueError("A Python function needs a public name and a list of Probe source columns")


def _fingerprint(value):
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False).encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def _external_path(path):
    path = Path(path).expanduser().resolve()
    if path.is_relative_to(Path(__file__).resolve().parents[1]):
        raise ValueError("Use an output path outside the project directory")
    return path


def confirm(report_path, draft, reviewer, output_path, *, overrides=None, python_file=None, expected_report=None,
            based_on=None):
    observation = open_report(report_path)
    if expected_report is not None and observation["raw"] != expected_report:
        raise ValueError("Probe 报告内容在填写期间已变化，请重新载入后确认")
    previous = read_confirmed(based_on) if based_on is not None else None
    report = observation["report"]
    if previous and not same_observation(_report(previous["report_raw"]), report):
        raise ValueError("旧任务和当前报告的探查内容不一致")
    if report["scan"]["mode"] != "full":
        raise ValueError("Full Probe coverage is required for confirmation")
    if not isinstance(reviewer, str) or not reviewer.strip():
        raise ValueError("Specify a reviewer")
    rules = check_rules(report, draft)
    descriptions = {field["source"]: field["description"] for field in observation["draft"]["fields"]
                    if "description" in field}
    for field in rules["fields"]:
        if field["write"] and field["source"] in descriptions:
            field.setdefault("description", descriptions[field["source"]])
    python = None
    if "function" in rules["id"] or any("function" in f for f in rules["derived"]):
        if python_file is not None:
            script = Path(python_file).expanduser().resolve(strict=True)
            if script.suffix != ".py":
                raise ValueError("Select a local .py file")
            python = {"filename": str(script), "source": script.read_text(encoding="utf-8")}
        elif previous:
            python = previous.get("python")
        if python is None:
            raise ValueError("Select the trusted local Python file for these functions")
        compile(python["source"], python["filename"], "exec")
    elif python_file is not None:
        raise ValueError("The selected Python file has no function configured in this plan")
    inherited_paths = {b["partition_id"]: b["path"] for b in previous["inputs"]
                       if b["path"] != b["observed_path"]} if previous else {}
    reuse_inputs = previous and (overrides or {}) == inherited_paths
    inputs = previous["inputs"] if reuse_inputs else source.bind_inputs(report, overrides)
    confirmation = {"schema_version": 3, "confirmation_id": uuid4().hex,
                    "reviewer": reviewer, "confirmed_at": datetime.now(timezone.utc).isoformat(),
                    "report_path": observation["path"], "report_raw": observation["raw"],
                    "rules": rules, "python": python,
                    "inputs": inputs}
    if previous:
        confirmation["based_on_plan_id"] = previous["confirmation_id"]
    confirmation["digest"] = _fingerprint(confirmation)
    target = _external_path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=target.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(confirmation, stream, indent=2, ensure_ascii=False, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.link(temporary, target)
        finally:
            temporary.unlink()
    return target


def read_confirmed(path):
    confirmation = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(confirmation, dict) or confirmation.get("schema_version") != 3:
        raise ValueError("Use the original Ingestion release for this confirmation")
    checksum = confirmation.pop("digest", None)
    if not checksum or checksum != _fingerprint(confirmation):
        raise ValueError("The approved writing plan changed")
    report = _report(confirmation["report_raw"])
    if report["scan"]["mode"] != "full":
        raise ValueError("Full Probe coverage is required for execution")
    confirmation["rules"] = check_rules(report, confirmation["rules"])
    confirmation["digest"] = checksum
    return confirmation
