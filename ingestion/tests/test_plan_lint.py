"""Tests for TASK-005 offline exported plan integrity and risk audit CLI."""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from ingestion.models import Plan, canonical, digest
from ingestion.plan_lint import format_plan_audit_text, inspect_exported_plan, main
from ingestion.review import export_plan


def _sample_payload(
    *,
    check_conflicts: bool = True,
    on_invalid: str = "quarantine",
    quarantine_write_errors: bool = True,
    ordered_actions: list[dict] | None = None,
    functions: dict | None = None,
    fields: list[dict] | None = None,
    derived: list[dict] | None = None,
) -> dict:
    return {
        "format_version": 2,
        "source_binding": {
            "observation_id": "obs-123",
            "source_id": "src-456",
            "content_fingerprint": "f" * 64,
            "partitions": [
                {"partition_id": "part-00001", "expected_rows": 100},
                {"partition_id": "part-00002", "expected_rows": 250},
            ],
        },
        "target_identity": {
            "backend": "postgresql",
            "database": "labdb",
            "schema": "public",
            "name": "samples",
            "instance": "pg-main",
            "object_id": "16384",
        },
        "id_rule": {"mode": "source", "type": "string", "source": "id"},
        "fields": fields
        if fields is not None
        else [
            {"source": "id", "write": True, "path": ["id"], "type": "string", "storage": "preserve"},
            {"source": "items", "write": True, "path": ["items"], "type": "array<object>", "storage": "item_json_text"},
            {"source": "drop_me", "write": False, "path": ["drop_me"], "type": "string", "storage": "preserve"},
        ],
        "derived": derived if derived is not None else [],
        "indexes": [{"name": "idx_id", "keys": [["id", 1]]}],
        "policies": {
            "check_conflicts": check_conflicts,
            "null_tokens": ["", "\\N"],
            "on_invalid": on_invalid,
            "on_duplicate": "skip",
            "compare": "all_business_fields",
            "quarantine_write_errors": quarantine_write_errors,
        },
        "functions": functions,
        "approved_changes": {
            "before": {},
            "after": {},
            "impact": "DDL locks required" if ordered_actions else "no change",
            "ordered_actions": ordered_actions if ordered_actions is not None else [],
        },
    }


def _export_real_plan(tmp_path: Path, filename: str, payload: dict) -> Path:
    plan_text = canonical(payload)
    plan = Plan(
        plan_id="plan-001",
        observation_id=payload["source_binding"]["observation_id"],
        based_on_plan_id=None,
        approval_request_id="req-001",
        plan_version=2,
        plan_json=plan_text,
        plan_digest=digest(plan_text),
        reviewer="reviewer-a",
    )
    out_path = tmp_path / filename
    return export_plan(plan, out_path)


def test_real_export_plan_roundtrip_and_direct_payload_support(tmp_path):
    payload = _sample_payload()
    exported_path = _export_real_plan(tmp_path, "valid_plan.json", payload)

    audit = inspect_exported_plan(exported_path)
    assert audit["valid"] is True
    assert audit["errors"] == []
    assert audit["warnings"] == []
    assert audit["plan_id"] == "plan-001"
    assert audit["plan_digest"] == digest(canonical(payload))
    assert audit["observation_id"] == "obs-123"
    assert audit["source_partition_count"] == 2
    assert audit["expected_rows"] == 350
    assert audit["target"] == {
        "backend": "postgresql",
        "database": "labdb",
        "schema": "public",
        "name": "samples",
        "has_existing_object": True,
    }
    assert audit["id_rule_summary"] == {"mode": "source", "type": "string", "source": "id"}
    assert audit["projection_summary"] == {
        "total_source_fields": 3,
        "written_fields": 2,
        "skipped_fields": 1,
        "derived_fields": 0,
        "item_json_text_fields": 1,
    }
    assert audit["ddl_actions"] == []
    assert "Valid          : True" in format_plan_audit_text(audit)

    direct_audit = inspect_exported_plan(payload)
    assert direct_audit["valid"] is True
    assert direct_audit["plan_id"] is None
    assert direct_audit["plan_digest"] == audit["plan_digest"]


def test_tampered_exported_plan_detected_by_digest_and_cli_exit_1(tmp_path):
    payload = _sample_payload(check_conflicts=True)
    exported_path = _export_real_plan(tmp_path, "tampered_plan.json", payload)

    data = json.loads(exported_path.read_text(encoding="utf-8"))
    data["plan_json"]["policies"]["check_conflicts"] = False
    exported_path.write_text(json.dumps(data), encoding="utf-8")

    audit = inspect_exported_plan(exported_path)
    assert audit["valid"] is False
    assert any("digest mismatch" in err.lower() for err in audit["errors"])

    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    proc = subprocess.run(
        [sys.executable, "-B", "-m", "ingestion.plan_lint", str(exported_path), "--json"],
        capture_output=True,
        text=True,
        env=env,
    )
    assert proc.returncode == 1
    parsed = json.loads(proc.stdout)
    assert parsed["valid"] is False


def test_reserved_fields_and_parent_child_path_collisions_rejected():
    reserved_payload = _sample_payload(
        fields=[
            {"source": "bad", "write": True, "path": ["_id"], "type": "string"},
            {"source": "bad2", "write": True, "path": ["run_id"], "type": "string"},
        ]
    )
    audit_reserved = inspect_exported_plan(reserved_payload)
    assert audit_reserved["valid"] is False
    assert any("_id" in err for err in audit_reserved["errors"])
    assert any("run_id" in err for err in audit_reserved["errors"])

    collision_payload = _sample_payload(
        fields=[
            {"source": "a", "write": True, "path": ["a"], "type": "object"},
            {"source": "b", "write": True, "path": ["a", "b"], "type": "string"},
        ]
    )
    audit_collision = inspect_exported_plan(collision_payload)
    assert audit_collision["valid"] is False
    assert any("collision" in err.lower() for err in audit_collision["errors"])


def test_risk_warnings_ddl_actions_and_strict_warnings_exit_code(tmp_path):
    payload = _sample_payload(
        check_conflicts=False,
        on_invalid="stop",
        quarantine_write_errors=False,
        ordered_actions=[
            {"op": "create"},
            {"op": "add", "column": {"name": "extra"}},
            {"op": "widen", "column": {"name": "v"}},
            {"op": "index", "index": {"name": "idx_v"}},
        ],
        functions={"source": "def compute(x):\n    return x\n", "sha256": digest("def compute(x):\n    return x\n")},
    )
    exported_path = _export_real_plan(tmp_path, "risky_plan.json", payload)

    audit = inspect_exported_plan(exported_path)
    assert audit["valid"] is True
    assert audit["warnings"] == [
        "CONFLICT_CHECK_DISABLED",
        "STOP_ON_FIRST_INVALID_ROW",
        "WRITE_ERROR_QUARANTINE_DISABLED",
        "DDL_ACTIONS_APPROVED",
        "CUSTOM_PYTHON_FUNCTIONS_FROZEN",
    ]
    assert audit["ddl_actions"] == ["create", "add_column:extra", "widen:v", "index:idx_v"]

    assert main([str(exported_path)]) == 0
    assert main([str(exported_path), "--strict-warnings"]) == 2


def test_missing_and_invalid_json_inputs_raise_errors(tmp_path):
    with pytest.raises(FileNotFoundError):
        inspect_exported_plan(tmp_path / "missing.json")

    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid JSON"):
        inspect_exported_plan(bad_json)

    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            "import sys, ingestion.plan_lint; "
            "assert not ({'duckdb', 'pyarrow', 'psycopg', 'pymongo'} & set(sys.modules))",
        ],
        env=env,
        check=True,
    )


@pytest.mark.parametrize("mutation", ["missing", "null", "binding", "inner", "inner_type", "missing_functions"])
def test_envelope_integrity_even_with_recomputed_outer_digest(tmp_path, mutation, capsys):
    text = "raise RuntimeError('offline lint must not execute source')"
    payload = _sample_payload(functions={"source": text, "sha256": digest(text)})
    path = _export_real_plan(tmp_path, "plan.json", payload)
    envelope = json.loads(path.read_text())
    assert inspect_exported_plan(envelope)["valid"]
    if mutation == "missing":
        del envelope["plan_digest"]
    elif mutation == "null":
        envelope["plan_digest"] = None
    elif mutation == "binding":
        envelope["observation_id"] = "other-observation"
    else:
        inner = envelope["plan_json"]
        if mutation == "missing_functions":
            inner["id_rule"] = {"mode": "python", "function": "f", "inputs": ["id"]}
            inner.pop("functions")
        else:
            inner["functions"]["source"] = "changed" if mutation == "inner" else 42
        envelope["plan_digest"] = digest(canonical(inner))
    path.write_text(json.dumps(envelope))
    assert main([str(path), "--json"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert not report["valid"] and report["errors"]
    assert text not in str(report)
