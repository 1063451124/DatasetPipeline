"""Offline read-only integrity verification and risk audit CLI for exported v2 plans."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

from .models import canonical, digest, sanitize_text

_REQUIRED_PAYLOAD_KEYS: dict[str, type] = {
    "source_binding": dict,
    "target_identity": dict,
    "id_rule": dict,
    "fields": list,
    "derived": list,
    "indexes": list,
    "policies": dict,
    "approved_changes": dict,
}
_RESERVED_TOP_FIELDS = frozenset({"_id", "run_id"})


def _load_plan_input(plan_input: str | Path | dict[str, Any]) -> dict[str, Any]:
    if isinstance(plan_input, dict):
        return plan_input
    if isinstance(plan_input, (str, Path)):
        path = Path(plan_input).expanduser()
        if not path.is_file():
            raise FileNotFoundError(f"Plan file not found: {path}")
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in plan file {path}: {exc}") from exc
        if not isinstance(loaded, dict):
            raise ValueError("Plan JSON root must be an object")
        return loaded
    raise ValueError(f"Unsupported plan_input type: {type(plan_input).__name__}")


def _unwrap_plan(raw: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any], list[str]]:
    errors: list[str] = []
    envelope_meta: dict[str, Any] = {
        "plan_id": raw.get("plan_id"),
        "plan_digest": raw.get("plan_digest"),
        "plan_version": raw.get("plan_version"),
        "observation_id": raw.get("observation_id"),
    }

    if "plan_json" in raw:
        inner = raw["plan_json"]
        if isinstance(inner, str):
            try:
                inner = json.loads(inner)
            except json.JSONDecodeError as exc:
                errors.append(f"Invalid JSON string in plan_json: {exc}")
                return None, envelope_meta, errors
        if not isinstance(inner, dict):
            errors.append("Envelope field 'plan_json' must decode to a JSON object")
            return None, envelope_meta, errors
        return inner, envelope_meta, errors

    if "payload" in raw and isinstance(raw["payload"], dict):
        return raw["payload"], envelope_meta, errors

    if "plan" in raw and isinstance(raw["plan"], dict):
        return raw["plan"], envelope_meta, errors

    return raw, envelope_meta, errors


def _validate_projection_paths(
    fields: list[Any],
    derived: list[Any],
    errors: list[str],
) -> None:
    tree: dict[str, Any] = {}
    for group_name, entries in (("fields", fields), ("derived", derived)):
        for idx, item in enumerate(entries):
            if not isinstance(item, dict):
                errors.append(f"{group_name}[{idx}] must be an object")
                continue
            write_flag = item.get("write", True)
            if not isinstance(write_flag, bool):
                errors.append(f"{group_name}[{idx}].write must be a boolean")
                continue
            if not write_flag:
                continue
            path = item.get("path")
            if not isinstance(path, list) or not path or not all(isinstance(seg, str) and seg.strip() for seg in path):
                errors.append(f"{group_name}[{idx}].path must be a non-empty list of strings")
                continue
            if path[0].casefold() in _RESERVED_TOP_FIELDS:
                errors.append(
                    f"Reserved top-level system field '{path[0]}' cannot be overwritten by {group_name}[{idx}]"
                )
                continue

            node = tree
            collision = False
            for seg in path:
                key = seg.casefold()
                if None in node:
                    errors.append(f"Parent/child path collision involving {path}")
                    collision = True
                    break
                if key not in node:
                    node[key] = (seg, {})
                original, child = node[key]
                if original != seg:
                    errors.append(f"Case collision on path segment '{seg}' vs '{original}' in {path}")
                    collision = True
                    break
                node = child
            if not collision:
                if node:
                    errors.append(f"Duplicate or parent/child path collision involving {path}")
                else:
                    node[None] = True


def _summarize_ddl_action(action: Any) -> str:
    if not isinstance(action, dict):
        return sanitize_text(action)
    op = str(action.get("op", "unknown"))
    if op == "create":
        return "create"
    if op == "add":
        col = action.get("column")
        name = col.get("name") if isinstance(col, dict) else action.get("name")
        return f"add_column:{sanitize_text(name)}" if name else "add_column"
    if op == "widen":
        col = action.get("column")
        name = col.get("name") if isinstance(col, dict) else action.get("name")
        return f"widen:{sanitize_text(name)}" if name else "widen"
    if op == "index":
        idx = action.get("index")
        name = idx.get("name") if isinstance(idx, dict) else action.get("name")
        return f"index:{sanitize_text(name)}" if name else "index"
    return sanitize_text(op)


def _check_functions(frozen, id_rule, derived, errors):
    """Check the approved source as data. Never bind or execute user functions."""
    if frozen is None:
        if any(isinstance(rule, dict) and (rule.get("function") or rule.get("mode") == "python")
               for rule in (id_rule, *derived)):
            errors.append("Missing frozen functions for Python mapping")
        return
    if not isinstance(frozen, dict) or not isinstance(frozen.get("source"), str):
        errors.append("Invalid frozen function source")
        return
    try:
        matches = digest(frozen["source"]) == frozen.get("sha256")
    except UnicodeError:
        matches = False
    if not matches:
        errors.append("Function digest mismatch")


def _summarize_id_rule(id_rule: Any) -> dict[str, Any]:
    if not isinstance(id_rule, dict):
        return {}
    summary: dict[str, Any] = {}
    if "mode" in id_rule:
        summary["mode"] = sanitize_text(id_rule["mode"])
    if "type" in id_rule:
        summary["type"] = sanitize_text(id_rule["type"])
    if "source" in id_rule:
        summary["source"] = sanitize_text(id_rule["source"])
    if "inputs" in id_rule and isinstance(id_rule["inputs"], list):
        summary["inputs"] = [sanitize_text(col) for col in id_rule["inputs"]]
    if "function" in id_rule:
        summary["function"] = sanitize_text(id_rule["function"])
    return summary


def inspect_exported_plan(plan_input: str | Path | dict[str, Any]) -> dict[str, Any]:
    """Verify integrity, structure, and operational risks of an exported Ingestion v2 plan."""
    raw = _load_plan_input(plan_input)
    payload, meta, errors = _unwrap_plan(raw)

    computed_digest = ""
    if payload is not None:
        try:
            computed_digest = digest(canonical(payload))
        except (TypeError, ValueError) as exc:
            errors.append(f"Plan payload is not canonically JSON-serializable: {exc}")

        if payload.get("format_version") != 2:
            errors.append(f"Expected format_version == 2, got {payload.get('format_version')!r}")

        if meta["plan_version"] is not None and meta["plan_version"] != 2:
            errors.append(f"Expected plan_version == 2, got {meta['plan_version']!r}")

        envelope = payload is not raw
        if envelope and meta["plan_digest"] is None:
            errors.append("Missing required plan_digest in exported plan")
        elif meta["plan_digest"] is not None:
            if not isinstance(meta["plan_digest"], str) or meta["plan_digest"] != computed_digest:
                errors.append(
                    f"Plan digest mismatch: expected {meta['plan_digest']!r}, computed {computed_digest!r}"
                )

        for key, expected_type in _REQUIRED_PAYLOAD_KEYS.items():
            if key not in payload:
                errors.append(f"Missing required top-level key: '{key}'")
            elif not isinstance(payload[key], expected_type):
                errors.append(
                    f"Invalid type for '{key}': expected {expected_type.__name__}, got {type(payload[key]).__name__}"
                )

        fields = payload.get("fields") if isinstance(payload.get("fields"), list) else []
        derived = payload.get("derived") if isinstance(payload.get("derived"), list) else []
        _validate_projection_paths(fields, derived, errors)
    else:
        fields = []
        derived = []

    source_binding = payload.get("source_binding") if isinstance(payload, dict) and isinstance(payload.get("source_binding"), dict) else {}
    target_identity = payload.get("target_identity") if isinstance(payload, dict) and isinstance(payload.get("target_identity"), dict) else {}
    policies = payload.get("policies") if isinstance(payload, dict) and isinstance(payload.get("policies"), dict) else {}
    approved_changes = payload.get("approved_changes") if isinstance(payload, dict) and isinstance(payload.get("approved_changes"), dict) else {}
    id_rule = payload.get("id_rule") if isinstance(payload, dict) else {}
    functions_value = payload.get("functions") if isinstance(payload, dict) else None

    partitions = source_binding.get("partitions") if isinstance(source_binding.get("partitions"), list) else []
    expected_rows = sum(
        int(p.get("expected_rows", 0))
        for p in partitions
        if isinstance(p, dict) and isinstance(p.get("expected_rows", 0), int) and not isinstance(p.get("expected_rows", 0), bool)
    )

    ordered_actions = approved_changes.get("ordered_actions") if isinstance(approved_changes.get("ordered_actions"), list) else []
    ddl_actions = [_summarize_ddl_action(action) for action in ordered_actions]

    warnings: list[str] = []
    if policies.get("check_conflicts") is False:
        warnings.append("CONFLICT_CHECK_DISABLED")
    if policies.get("on_invalid") == "stop":
        warnings.append("STOP_ON_FIRST_INVALID_ROW")
    if policies.get("quarantine_write_errors") is False:
        warnings.append("WRITE_ERROR_QUARANTINE_DISABLED")
    if ordered_actions:
        warnings.append("DDL_ACTIONS_APPROVED")
    _check_functions(functions_value, id_rule, derived, errors)
    if functions_value is not None:
        warnings.append("CUSTOM_PYTHON_FUNCTIONS_FROZEN")

    written_fields = sum(1 for item in fields if isinstance(item, dict) and item.get("write", True) is True)
    skipped_fields = sum(1 for item in fields if isinstance(item, dict) and item.get("write", True) is False)
    item_json_text_fields = sum(
        1
        for item in (*fields, *derived)
        if isinstance(item, dict) and item.get("write", True) is True and item.get("storage") == "item_json_text"
    )

    observation_id = source_binding.get("observation_id")
    if not isinstance(observation_id, str) or not observation_id.strip():
        errors.append("Missing source_binding.observation_id")
    elif ("plan_json" in raw or "observation_id" in raw) and meta["observation_id"] != observation_id:
        errors.append("Envelope observation_id does not match source_binding.observation_id")
    plan_id = meta.get("plan_id")

    return {
        "valid": len(errors) == 0,
        "errors": [sanitize_text(err) for err in errors],
        "warnings": warnings,
        "plan_id": None if plan_id is None else sanitize_text(plan_id),
        "plan_digest": computed_digest,
        "observation_id": None if observation_id is None else sanitize_text(observation_id),
        "source_partition_count": len(partitions),
        "expected_rows": expected_rows,
        "target": {
            "backend": target_identity.get("backend"),
            "database": target_identity.get("database"),
            "schema": target_identity.get("schema"),
            "name": target_identity.get("name"),
            "has_existing_object": target_identity.get("object_id") is not None,
        },
        "id_rule_summary": _summarize_id_rule(id_rule),
        "projection_summary": {
            "total_source_fields": len(fields),
            "written_fields": written_fields,
            "skipped_fields": skipped_fields,
            "derived_fields": len(derived),
            "item_json_text_fields": item_json_text_fields,
        },
        "ddl_actions": ddl_actions,
    }


def format_plan_audit_text(audit: dict[str, Any]) -> str:
    """Render a concise human-readable plan audit summary."""
    target = audit["target"]
    proj = audit["projection_summary"]
    target_ns = (
        f"{target['backend']}:{target['database']}.{target['schema']}.{target['name']}"
        if target.get("schema")
        else f"{target['backend']}:{target['database']}.{target['name']}"
    )
    lines = [
        f"Valid          : {audit['valid']}",
        f"Plan ID        : {audit['plan_id']}",
        f"Plan Digest    : {audit['plan_digest']}",
        f"Observation ID : {audit['observation_id']}",
        f"Source         : partitions={audit['source_partition_count']}, expected_rows={audit['expected_rows']}",
        f"Target         : {target_ns} (existing={target['has_existing_object']})",
        f"ID Rule        : {json.dumps(audit['id_rule_summary'], ensure_ascii=False, sort_keys=True)}",
        (
            f"Projections    : total={proj['total_source_fields']}, written={proj['written_fields']}, "
            f"skipped={proj['skipped_fields']}, derived={proj['derived_fields']}, "
            f"item_json_text={proj['item_json_text_fields']}"
        ),
        f"DDL Actions    : {', '.join(audit['ddl_actions']) or '(none)'}",
        f"Warnings       : {', '.join(audit['warnings']) or '(none)'}",
    ]
    if audit["errors"]:
        lines.append("Errors:")
        for err in audit["errors"]:
            lines.append(f"  - {err}")
    else:
        lines.append("Errors         : (none)")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.plan_lint",
        description="Offline integrity verification and risk audit for exported Ingestion v2 plans.",
    )
    parser.add_argument("plan_file", help="Path to exported plan JSON file")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output")
    parser.add_argument(
        "--strict-warnings",
        action="store_true",
        help="Return exit code 2 when the plan is valid but has risk warnings",
    )
    args = parser.parse_args(argv)
    try:
        audit = inspect_exported_plan(args.plan_file)
    except (FileNotFoundError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if args.as_json:
        print(json.dumps(audit, ensure_ascii=False, indent=2))
    else:
        print(format_plan_audit_text(audit))

    if not audit["valid"]:
        return 1
    if args.strict_warnings and audit["warnings"]:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
