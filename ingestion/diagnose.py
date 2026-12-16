"""Offline read-only diagnostic summary CLI for Ingestion v2 run directories."""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import sys
from typing import Any

from .models import sanitize_text

_VALID_STAGES = frozenset({"transform", "write", "conflict"})
_BATCH_SIZE = 4096
_EXCERPT_LIMIT = 200


def _validate_positive_int(name: str, value: Any) -> int:
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _top_counts(counter: Counter[str], limit: int | None = None) -> dict[str, int]:
    ordered = sorted(counter.items(), key=lambda item: (-item[1], item[0]))
    if limit is not None:
        ordered = ordered[:limit]
    return {key: count for key, count in ordered}


def _sanitize_doc_id(value: Any) -> int | str | None:
    if value is None or type(value) is int:
        return value
    return sanitize_text(value)


def summarize_run_dir(
    run_dir: str | Path,
    *,
    top_k: int = 10,
    sample_limit: int = 5,
    partition_id: str | None = None,
    stage: str | None = None,
) -> dict[str, Any]:
    """Stream-aggregate rejects, skipped, and selection artifacts from a run directory."""
    root = Path(run_dir).expanduser()
    if not root.is_dir():
        raise FileNotFoundError(f"Run directory not found: {root}")
    top_k = _validate_positive_int("top_k", top_k)
    sample_limit = _validate_positive_int("sample_limit", sample_limit)
    if stage is not None and stage not in _VALID_STAGES:
        raise ValueError(f"Invalid stage: {stage!r}; expected one of {sorted(_VALID_STAGES)}")
    if partition_id is not None and (not isinstance(partition_id, str) or not partition_id.strip()):
        raise ValueError("partition_id must be a non-empty string when provided")

    rejects_path = root / "rejects.parquet"
    skipped_path = root / "skipped.parquet"
    selection_path = root / "selection.parquet"

    files_present = {
        "rejects": rejects_path.is_file(),
        "skipped": skipped_path.is_file(),
        "selection": selection_path.is_file(),
    }

    selected_total: int | None = None
    if files_present["selection"]:
        import pyarrow.parquet as pq

        with pq.ParquetFile(selection_path) as sel_file:
            selected_total = int(sel_file.metadata.num_rows)

    rejected_total = 0
    by_stage: Counter[str] = Counter()
    by_reason_code: Counter[str] = Counter()
    by_source_column: Counter[str] = Counter()
    by_path: Counter[str] = Counter()
    by_partition: Counter[str] = Counter()
    samples: list[dict[str, Any]] = []

    if files_present["rejects"]:
        import pyarrow.parquet as pq

        with pq.ParquetFile(rejects_path) as rej_file:
            for batch in rej_file.iter_batches(batch_size=_BATCH_SIZE):
                for row in batch.to_pylist():
                    row_part = row.get("partition_id")
                    row_stage = row.get("stage")
                    if partition_id is not None and row_part != partition_id:
                        continue
                    if stage is not None and row_stage != stage:
                        continue
                    rejected_total += 1
                    stage_key = sanitize_text(row_stage) if row_stage is not None else "<unknown>"
                    reason_key = sanitize_text(row.get("reason_code")) if row.get("reason_code") is not None else "<unknown>"
                    raw_col = row.get("source_column")
                    col_key = "<row>" if raw_col is None else sanitize_text(raw_col)
                    raw_path = row.get("path_json")
                    path_key = "[]" if raw_path is None else sanitize_text(raw_path)
                    part_key = sanitize_text(row_part) if row_part is not None else "<unknown>"

                    by_stage[stage_key] += 1
                    by_reason_code[reason_key] += 1
                    by_source_column[col_key] += 1
                    by_path[path_key] += 1
                    by_partition[part_key] += 1

                    if len(samples) < sample_limit:
                        samples.append(
                            {
                                "partition_id": part_key,
                                "record_index": row.get("record_index"),
                                "document_id": _sanitize_doc_id(row.get("document_id")),
                                "stage": stage_key,
                                "reason_code": reason_key,
                                "source_column": None if raw_col is None else sanitize_text(raw_col),
                                "path_json": path_key,
                                "reason": sanitize_text(row.get("reason")),
                                "raw_excerpt": sanitize_text(row.get("raw_excerpt"), max_len=_EXCERPT_LIMIT),
                            }
                        )

    skipped_total = 0
    skipped_by_reason_code: Counter[str] = Counter()
    unchecked_skipped = 0

    if files_present["skipped"] and stage is None:
        import pyarrow.parquet as pq

        with pq.ParquetFile(skipped_path) as skip_file:
            for batch in skip_file.iter_batches(batch_size=_BATCH_SIZE):
                for row in batch.to_pylist():
                    if partition_id is not None and row.get("partition_id") != partition_id:
                        continue
                    skipped_total += 1
                    code = row.get("reason_code")
                    code_key = sanitize_text(code) if code is not None else "<unknown>"
                    skipped_by_reason_code[code_key] += 1
                    if code == "DUPLICATE_UNCHECKED":
                        unchecked_skipped += 1

    return {
        "run_dir": sanitize_text(str(root.resolve())),
        "is_repair_run": files_present["selection"],
        "selected_total": selected_total,
        "files_present": files_present,
        "filters": {
            "partition_id": None if partition_id is None else sanitize_text(partition_id),
            "stage": stage,
        },
        "rejected_total": rejected_total,
        "by_stage": _top_counts(by_stage),
        "by_reason_code": _top_counts(by_reason_code, top_k),
        "by_source_column": _top_counts(by_source_column, top_k),
        "by_path": _top_counts(by_path, top_k),
        "by_partition": _top_counts(by_partition, top_k),
        "samples": samples,
        "skipped_total": skipped_total,
        "skipped_by_reason_code": _top_counts(skipped_by_reason_code),
        "unchecked_skipped": unchecked_skipped,
    }


def _format_kv_section(title: str, mapping: dict[str, int]) -> list[str]:
    if not mapping:
        return [f"{title}: (none)"]
    lines = [f"{title}:"]
    for key, value in mapping.items():
        lines.append(f"  - {key}: {value}")
    return lines


def format_summary_text(summary: dict[str, Any]) -> str:
    """Render a human-readable diagnostic summary from summarize_run_dir output."""
    files = summary["files_present"]
    filters = summary["filters"]
    lines = [
        f"Run Dir       : {summary['run_dir']}",
        f"Repair Run    : {summary['is_repair_run']} (selected_total={summary['selected_total']})",
        f"Files Present : rejects={files['rejects']}, skipped={files['skipped']}, selection={files['selection']}",
        f"Filters       : partition_id={filters['partition_id']}, stage={filters['stage']}",
        f"Rejected Total: {summary['rejected_total']}",
        f"Skipped Total : {summary['skipped_total']} (unchecked_skipped={summary['unchecked_skipped']})",
    ]
    lines.extend(_format_kv_section("By Stage", summary["by_stage"]))
    lines.extend(_format_kv_section("By Reason Code", summary["by_reason_code"]))
    lines.extend(_format_kv_section("By Source Column", summary["by_source_column"]))
    lines.extend(_format_kv_section("By Path", summary["by_path"]))
    lines.extend(_format_kv_section("By Partition", summary["by_partition"]))
    lines.extend(_format_kv_section("Skipped By Reason Code", summary["skipped_by_reason_code"]))
    if summary["samples"]:
        lines.append("Samples:")
        for idx, sample in enumerate(summary["samples"], 1):
            lines.append(
                f"  [{idx}] {sample['partition_id']}#{sample['record_index']} "
                f"stage={sample['stage']} code={sample['reason_code']} "
                f"col={sample['source_column'] or '<row>'} path={sample['path_json']} "
                f"reason={sample['reason']}"
            )
    else:
        lines.append("Samples: (none)")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion.diagnose",
        description="Offline read-only diagnostic summary for an Ingestion v2 run directory.",
    )
    parser.add_argument("run_dir", help="Path to the ingestion run directory")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit UTF-8 JSON output")
    parser.add_argument("--top-k", type=int, default=10, help="Top-K entries for grouped distributions")
    parser.add_argument("--sample-limit", type=int, default=5, help="Maximum sample reject records to display")
    parser.add_argument("--partition-id", default=None, help="Filter diagnostics to a single partition_id")
    parser.add_argument(
        "--stage",
        choices=sorted(_VALID_STAGES),
        default=None,
        help="Filter rejects to a single stage (transform, write, conflict)",
    )
    args = parser.parse_args(argv)
    try:
        summary = summarize_run_dir(
            args.run_dir,
            top_k=args.top_k,
            sample_limit=args.sample_limit,
            partition_id=args.partition_id,
            stage=args.stage,
        )
    except (FileNotFoundError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if args.as_json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    else:
        print(format_summary_text(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
