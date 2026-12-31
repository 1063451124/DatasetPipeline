"""Tests for TASK-004 Probe v5 report structural and distribution drift comparator."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from schema_probe.diff_reports import diff_probe_reports, format_diff_text, main
from schema_probe.models import read_report
from schema_probe.runner import run_probe


def _probe_csv(tmp_path: Path, name: str, content: str) -> Path:
    csv_path = tmp_path / f"{name}.csv"
    csv_path.write_text(content, encoding="utf-8")
    result = run_probe(
        str(csv_path),
        tmp_path / f"out_{name}",
        dataset_name=name,
        catalog=str(tmp_path / "catalog.duckdb"),
        mode="full",
        force_rescan=True,
    )
    return Path(result["report_path"])


def test_identical_schema_batches_have_no_drift(tmp_path):
    old_path = _probe_csv(tmp_path, "same_old", "id,score\n1,10\n2,20\n")
    new_path = _probe_csv(tmp_path, "same_new", "id,score\n3,30\n4,40\n")

    diff = diff_probe_reports(old_path, new_path)
    assert diff["schema_changes"]["added_columns"] == []
    assert diff["schema_changes"]["removed_columns"] == []
    assert diff["schema_changes"]["shared_columns"] == ["id", "score"]
    assert diff["schema_changes"]["reordered"] is False
    assert diff["type_drifts"] == []
    assert diff["null_rate_shifts"] == []
    assert diff["new_risks"] == []
    assert diff["breaking"] is False
    assert "Breaking Drift  : False" in format_diff_text(diff)


def test_non_breaking_evolution_widening_reordered_and_added_column(tmp_path):
    old_path = _probe_csv(tmp_path, "evo_old", "id,amount\n1,100\n2,200\n3,300\n4,400\n5,500\n6,600\n")
    new_path = _probe_csv(
        tmp_path,
        "evo_new",
        "amount,id,extra\n5000000000,1,a\n6000000000,2,b\n7000000000,3,c\n8000000000,4,d\n9000000000,5,e\n10000000000,6,f\n",
    )

    diff = diff_probe_reports(read_report(old_path), read_report(new_path))
    assert diff["schema_changes"]["added_columns"] == ["extra"]
    assert diff["schema_changes"]["removed_columns"] == []
    assert diff["schema_changes"]["reordered"] is True
    assert len(diff["type_drifts"]) == 1
    drift = diff["type_drifts"][0]
    assert drift["column"] == "amount"
    assert drift["classification"] == "widening"
    assert drift["new_logical_type"] == "int64"
    assert diff["breaking"] is False
    assert main([str(old_path), str(new_path), "--fail-on-breaking"]) == 0


def test_breaking_drift_removed_column_incompatible_type_and_became_nullable(tmp_path):
    old_path = _probe_csv(
        tmp_path,
        "brk_old",
        "id,metric,keep_nonnull,dropped\n1,10,a,x\n2,20,b,y\n3,30,c,z\n4,40,d,u\n5,50,e,v\n6,60,f,w\n",
    )
    new_path = _probe_csv(
        tmp_path,
        "brk_new",
        "id,metric,keep_nonnull\n1,not_a_number,a\n2,still_text,\n3,more_text,c\n4,alpha,d\n5,beta,e\n6,gamma,f\n",
    )

    diff = diff_probe_reports(old_path, new_path, null_rate_threshold=0.05)
    assert diff["schema_changes"]["removed_columns"] == ["dropped"]
    metric_drifts = [d for d in diff["type_drifts"] if d["column"] == "metric"]
    assert len(metric_drifts) == 1
    assert metric_drifts[0]["classification"] == "incompatible"
    null_shifts = [n for n in diff["null_rate_shifts"] if n["column"] == "keep_nonnull"]
    assert len(null_shifts) == 1
    assert null_shifts[0]["became_nullable"] is True
    assert diff["breaking"] is True

    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    proc = subprocess.run(
        [
            sys.executable,
            "-B",
            "-m",
            "schema_probe.diff_reports",
            str(old_path),
            str(new_path),
            "--json",
            "--fail-on-breaking",
        ],
        capture_output=True,
        text=True,
        env=env,
    )
    assert proc.returncode == 2
    parsed = json.loads(proc.stdout)
    assert parsed["breaking"] is True


def test_new_risks_captured_and_invalid_threshold_rejected(tmp_path):
    old_path = _probe_csv(tmp_path, "risk_old", "id,code\n1,123\n2,456\n")
    new_path = _probe_csv(tmp_path, "risk_new", "id,code\n1,00123\n2,456\n")

    diff = diff_probe_reports(old_path, new_path)
    code_risks = [r for r in diff["new_risks"] if r["column"] == "code"]
    assert len(code_risks) == 1
    assert len(code_risks[0]["risks"]) >= 1

    for bad_threshold in (-0.1, 1.5, True, False, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="null_rate_threshold"):
            diff_probe_reports(old_path, new_path, null_rate_threshold=bad_threshold)  # type: ignore[arg-type]


def test_one_new_null_always_explains_breaking_exit(tmp_path, capsys):
    rows = "".join(f"{i},x\n" for i in range(99))
    old = _probe_csv(tmp_path, "old", "id,v\n" + rows + "99,x\n")
    new = _probe_csv(tmp_path, "new", "id,v\n" + rows + "99,\n")
    assert main([str(old), str(new), "--fail-on-breaking", "--json"]) == 2
    change, = json.loads(capsys.readouterr().out)["null_rate_shifts"]
    assert change == dict(column="v", old_null_rate=0, new_null_rate=0.01,
                          delta=0.01, became_nullable=True)


def test_empty_batch_does_not_establish_nullability(tmp_path):
    empty = _probe_csv(tmp_path, "empty", "id,v\n")
    populated = _probe_csv(tmp_path, "populated", "id,v\n1,\n2,x\n")
    for left, right in [(empty, populated), (populated, empty)]:
        assert diff_probe_reports(left, right)["null_rate_shifts"] == []
