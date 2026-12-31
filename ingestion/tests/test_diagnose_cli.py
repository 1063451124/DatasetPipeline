"""Tests for TASK-002 offline read-only ingestion run diagnostics CLI."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.diagnose import format_summary_text, main, summarize_run_dir
from ingestion.rejects import schema as outcome_schema


def _write_rejects(run_dir: Path, rows: list[dict], *, integer_id: bool = False) -> None:
    table = pa.Table.from_pylist(rows, schema=outcome_schema("rejects", integer_id))
    pq.write_table(table, run_dir / "rejects.parquet")


def _write_skipped(run_dir: Path, rows: list[dict], *, integer_id: bool = False) -> None:
    table = pa.Table.from_pylist(rows, schema=outcome_schema("skipped", integer_id))
    pq.write_table(table, run_dir / "skipped.parquet")


def _write_selection(run_dir: Path, pairs: list[tuple[str, int]]) -> None:
    table = pa.Table.from_pydict(
        {
            "partition_id": [p for p, _ in pairs],
            "record_index": [i for _, i in pairs],
        },
        schema=pa.schema([("partition_id", pa.string()), ("record_index", pa.int64())]),
    )
    pq.write_table(table, run_dir / "selection.parquet")


def _make_reject_row(
    *,
    partition_id: str,
    record_index: int,
    document_id: str | int | None,
    reason_code: str,
    stage: str,
    source_column: str | None,
    path_json: str,
    reason: str,
    raw_excerpt: str = "raw",
    truncated: bool = False,
) -> dict:
    return {
        "partition_id": partition_id,
        "record_index": record_index,
        "document_id": document_id,
        "reason_code": reason_code,
        "run_id": "run-001",
        "line_start": record_index + 1,
        "line_end": record_index + 1,
        "row_group": 0,
        "row_in_group": record_index,
        "anchor_json": json.dumps({"partition_id": partition_id, "record_index": record_index}),
        "document_id_type": "integer" if type(document_id) is int else "string",
        "stage": stage,
        "source_column": source_column,
        "path_json": path_json,
        "reason": reason,
        "raw_excerpt": raw_excerpt,
        "truncated": truncated,
    }


def test_empty_run_dir_is_read_only_and_zeroed(tmp_path):
    run_dir = tmp_path / "run_empty"
    run_dir.mkdir()
    before = list(run_dir.iterdir())

    summary = summarize_run_dir(run_dir)

    assert list(run_dir.iterdir()) == before == []
    assert summary["is_repair_run"] is False
    assert summary["selected_total"] is None
    assert summary["files_present"] == {"rejects": False, "skipped": False, "selection": False}
    assert summary["rejected_total"] == 0
    assert summary["skipped_total"] == 0
    assert summary["unchecked_skipped"] == 0
    assert summary["by_stage"] == {}
    assert summary["by_reason_code"] == {}
    assert summary["by_source_column"] == {}
    assert summary["by_path"] == {}
    assert summary["by_partition"] == {}
    assert summary["samples"] == []
    assert summary["skipped_by_reason_code"] == {}


def test_mixed_rejects_skipped_selection_aggregation_and_truncation(tmp_path):
    run_dir = tmp_path / "run_mixed"
    run_dir.mkdir()

    mongo_121 = json.dumps(
        {"errmsg": "Document failed validation", "details": {"operatorName": "$jsonSchema"}}
    )
    long_excerpt = "x" * 260
    reject_rows = [
        _make_reject_row(
            partition_id="part-00001",
            record_index=1,
            document_id="doc-1",
            reason_code="INVALID_INT",
            stage="transform",
            source_column="age",
            path_json='["age"]',
            reason="INVALID_INT",
            raw_excerpt=long_excerpt,
            truncated=False,
        ),
        _make_reject_row(
            partition_id="part-00001",
            record_index=2,
            document_id="doc-2",
            reason_code="INVALID_INT",
            stage="transform",
            source_column="age",
            path_json='["age"]',
            reason="INVALID_INT",
        ),
        _make_reject_row(
            partition_id="part-00002",
            record_index=3,
            document_id="doc-3",
            reason_code="MONGO_121",
            stage="write",
            source_column=None,
            path_json="[]",
            reason=mongo_121,
            raw_excerpt="mongodb://user:secretpass@127.0.0.1:27017/db",
        ),
        _make_reject_row(
            partition_id="part-00002",
            record_index=4,
            document_id="doc-4",
            reason_code="CONFLICT_DIFF",
            stage="conflict",
            source_column=None,
            path_json="[]",
            reason="CONFLICT_DIFF",
        ),
        _make_reject_row(
            partition_id="part-00003",
            record_index=5,
            document_id="doc-5",
            reason_code="BAD_DATE",
            stage="transform",
            source_column="created_at",
            path_json='["meta","created_at"]',
            reason="BAD_DATE",
        ),
    ]
    skipped_rows = [
        {"partition_id": "part-00001", "record_index": 10, "document_id": "doc-10", "reason_code": "DUPLICATE_EQUAL"},
        {"partition_id": "part-00001", "record_index": 11, "document_id": "doc-11", "reason_code": "DUPLICATE_UNCHECKED"},
        {"partition_id": "part-00002", "record_index": 12, "document_id": "doc-12", "reason_code": "DUPLICATE_UNCHECKED"},
    ]
    _write_rejects(run_dir, reject_rows)
    _write_skipped(run_dir, skipped_rows)
    _write_selection(run_dir, [("part-00001", 1), ("part-00002", 3), ("part-00003", 5)])

    summary = summarize_run_dir(run_dir, top_k=2, sample_limit=3)

    assert summary["is_repair_run"] is True
    assert summary["selected_total"] == 3
    assert summary["files_present"] == {"rejects": True, "skipped": True, "selection": True}
    assert summary["rejected_total"] == 5
    assert list(summary["by_stage"].items()) == [("transform", 3), ("conflict", 1), ("write", 1)]
    assert list(summary["by_reason_code"].items()) == [("INVALID_INT", 2), ("BAD_DATE", 1)]
    assert list(summary["by_source_column"].items()) == [("<row>", 2), ("age", 2)]
    assert list(summary["by_path"].items()) == [('["age"]', 2), ("[]", 2)]
    assert list(summary["by_partition"].items()) == [("part-00001", 2), ("part-00002", 2)]
    assert len(summary["samples"]) == 3
    assert len(summary["samples"][0]["raw_excerpt"]) == 200
    assert "secretpass" not in summary["samples"][2]["raw_excerpt"]
    assert "***@" in summary["samples"][2]["raw_excerpt"]
    assert summary["skipped_total"] == 3
    assert summary["unchecked_skipped"] == 2
    assert list(summary["skipped_by_reason_code"].items()) == [
        ("DUPLICATE_UNCHECKED", 2),
        ("DUPLICATE_EQUAL", 1),
    ]


def test_partition_and_stage_filtering(tmp_path):
    run_dir = tmp_path / "run_filtered"
    run_dir.mkdir()
    _write_rejects(
        run_dir,
        [
            _make_reject_row(
                partition_id="p1",
                record_index=1,
                document_id="d1",
                reason_code="INVALID_INT",
                stage="transform",
                source_column="x",
                path_json='["x"]',
                reason="INVALID_INT",
            ),
            _make_reject_row(
                partition_id="p1",
                record_index=2,
                document_id="d2",
                reason_code="CONFLICT_DIFF",
                stage="conflict",
                source_column=None,
                path_json="[]",
                reason="CONFLICT_DIFF",
            ),
            _make_reject_row(
                partition_id="p2",
                record_index=3,
                document_id="d3",
                reason_code="INVALID_INT",
                stage="transform",
                source_column="x",
                path_json='["x"]',
                reason="INVALID_INT",
            ),
        ],
    )
    _write_skipped(
        run_dir,
        [
            {"partition_id": "p1", "record_index": 4, "document_id": "d4", "reason_code": "DUPLICATE_UNCHECKED"},
            {"partition_id": "p2", "record_index": 5, "document_id": "d5", "reason_code": "DUPLICATE_EQUAL"},
        ],
    )

    by_part = summarize_run_dir(run_dir, partition_id="p1")
    assert by_part["rejected_total"] == 2
    assert by_part["skipped_total"] == 1
    assert by_part["unchecked_skipped"] == 1

    by_both = summarize_run_dir(run_dir, partition_id="p1", stage="conflict")
    assert by_both["rejected_total"] == 1
    assert by_both["by_stage"] == {"conflict": 1}
    assert by_both["skipped_total"] == 0
    assert by_both["skipped_by_reason_code"] == {}
    assert by_both["unchecked_skipped"] == 0
    assert by_both["filters"] == {"partition_id": "p1", "stage": "conflict"}


def test_cli_main_subprocess_and_lazy_import_discipline(tmp_path, capsys):
    run_dir = tmp_path / "run_cli"
    run_dir.mkdir()
    _write_rejects(
        run_dir,
        [
            _make_reject_row(
                partition_id="part-00001",
                record_index=1,
                document_id="doc-1",
                reason_code="INVALID_INT",
                stage="transform",
                source_column="val",
                path_json='["val"]',
                reason="INVALID_INT",
            )
        ],
    )
    before_files = sorted(p.name for p in run_dir.iterdir())

    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    lazy_check = subprocess.run(
        [sys.executable, "-B", "-c", "import sys, ingestion.diagnose; assert 'pyarrow' not in sys.modules"],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    assert lazy_check.returncode == 0

    proc = subprocess.run(
        [sys.executable, "-B", "-m", "ingestion.diagnose", str(run_dir), "--json", "--top-k", "5"],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    parsed = json.loads(proc.stdout)
    assert parsed["rejected_total"] == 1
    assert parsed["by_reason_code"] == {"INVALID_INT": 1}

    rc = main([str(run_dir)])
    assert rc == 0
    out = capsys.readouterr().out
    assert "Rejected Total: 1" in out
    assert "INVALID_INT" in out
    assert "Run Dir" in format_summary_text(parsed)
    assert sorted(p.name for p in run_dir.iterdir()) == before_files


def test_invalid_arguments_raise_expected_errors(tmp_path):
    with pytest.raises(FileNotFoundError):
        summarize_run_dir(tmp_path / "does_not_exist")

    run_dir = tmp_path / "valid_dir"
    run_dir.mkdir()

    with pytest.raises(ValueError, match="top_k"):
        summarize_run_dir(run_dir, top_k=0)

    with pytest.raises(ValueError, match="top_k"):
        summarize_run_dir(run_dir, top_k=True)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="sample_limit"):
        summarize_run_dir(run_dir, sample_limit=False)  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="Invalid stage"):
        summarize_run_dir(run_dir, stage="unknown")


def test_projection_and_sample_io_bounded_by_selected_groups(tmp_path, monkeypatch):
    import ingestion.diagnose as diag

    def row(i):
        return _make_reject_row(partition_id="A" if i < 20 else "B", record_index=i + 1,
                                document_id=i, reason_code="INVALID", stage="write", source_column="c",
                                path_json="[]", reason="bad", raw_excerpt="x" * 1200)

    table = pa.Table.from_pylist([row(i) for i in range(100)], schema=outcome_schema("rejects", True))
    pq.write_table(table, tmp_path / "rejects.parquet", row_group_size=10)
    _write_skipped(tmp_path, [dict(partition_id="B", record_index=1, reason_code="DUPLICATE_UNCHECKED",
                                   document_id="1")])
    scans, calls = [], []
    batches, sanitize = pq.ParquetFile.iter_batches, diag.sanitize_text

    def watch(pf, **kwargs):
        scans.append(kwargs)
        yield from batches(pf, **kwargs)

    def trace(value, *args, **kwargs):
        calls.append(value)
        return sanitize(value, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", watch)
    monkeypatch.setattr(diag, "sanitize_text", trace)
    result = summarize_run_dir(tmp_path, partition_id="B", sample_limit=1)
    assert result["rejected_total"] == 80 and result["unchecked_skipped"] == 1
    assert result["samples"][0]["document_id"] == 20
    assert all(s.get("columns") and "anchor_json" not in s["columns"] for s in scans)
    assert [s["row_groups"] for s in scans if "raw_excerpt" in s["columns"]] == [[2]]
    assert calls.count("INVALID") <= 2
