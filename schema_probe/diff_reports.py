"""Read-only structural and distribution drift comparator for Probe v5 reports."""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys
from typing import Any

from .models import ProbeReport, read_report

_SIGNED_INT_WIDENING: dict[str, int] = {
    "int8": 1,
    "int16": 2,
    "int32": 3,
    "int64": 4,
    "int128": 5,
    "integer_text": 6,
}
_UNSIGNED_INT_WIDENING: dict[str, int] = {
    "uint8": 1,
    "uint16": 2,
    "uint32": 3,
    "uint64": 4,
    "uint128": 5,
}
_INT_WIDENING_ORDER: dict[str, int] = {
    **_SIGNED_INT_WIDENING,
    **_UNSIGNED_INT_WIDENING,
}


def _load_report(report: str | Path | ProbeReport) -> ProbeReport:
    if isinstance(report, ProbeReport):
        return report
    if isinstance(report, (str, Path)):
        return read_report(report)
    raise TypeError(f"Expected ProbeReport or path, got {type(report).__name__}")


def _report_summary(report: ProbeReport) -> dict[str, Any]:
    return {
        "observation_id": report.observation_id,
        "dataset_id": report.dataset_id,
        "source_id": report.source_id,
        "mode": report.scan.mode,
        "rows_profiled": report.scan.rows_profiled,
        "column_count": len(report.columns),
    }


def _null_count(field_dict: dict[str, Any]) -> int:
    if field_dict.get("confirmed_null_count") is not None:
        return int(field_dict["confirmed_null_count"])
    type_counts = field_dict.get("type_counts") or {}
    return int(type_counts.get("null", 0)) + int(type_counts.get("strong_null_marker", 0))


def _candidate_pair(field_dict: dict[str, Any]) -> tuple[str | None, str | None]:
    candidate = field_dict.get("candidate")
    if not isinstance(candidate, dict):
        return None, None
    status = candidate.get("status")
    logical_type = (
        candidate.get("recommended_logical_type")
        if "recommended_logical_type" in candidate
        else candidate.get("logical_type")
    )
    return status, logical_type


def _classify_type_drift(
    old_status: str | None,
    new_status: str | None,
    old_type: str | None,
    new_type: str | None,
) -> str:
    if old_status == "candidate" and new_status == "candidate":
        if old_type in _SIGNED_INT_WIDENING and new_type in _SIGNED_INT_WIDENING:
            return "widening" if _SIGNED_INT_WIDENING[new_type] > _SIGNED_INT_WIDENING[old_type] else "narrowing"
        if old_type in _UNSIGNED_INT_WIDENING and new_type in _UNSIGNED_INT_WIDENING:
            return "widening" if _UNSIGNED_INT_WIDENING[new_type] > _UNSIGNED_INT_WIDENING[old_type] else "narrowing"
    return "incompatible"


def diff_probe_reports(
    old_report: str | Path | ProbeReport,
    new_report: str | Path | ProbeReport,
    *,
    null_rate_threshold: float = 0.05,
) -> dict[str, Any]:
    """Compare two validated Probe v5 reports for schema, type, null-rate, and risk drift."""
    if (
        type(null_rate_threshold) not in (int, float)
        or not math.isfinite(null_rate_threshold)
        or not (0.0 <= float(null_rate_threshold) <= 1.0)
    ):
        raise ValueError("null_rate_threshold must be a finite number in [0.0, 1.0]")

    old_rep = _load_report(old_report)
    new_rep = _load_report(new_report)
    old_dict = old_rep.to_dict()
    new_dict = new_rep.to_dict()

    old_cols = list(old_rep.columns)
    new_cols = list(new_rep.columns)
    old_set = set(old_cols)
    new_set = set(new_cols)

    added_columns = [col for col in new_cols if col not in old_set]
    removed_columns = [col for col in old_cols if col not in new_set]
    shared_columns = [col for col in new_cols if col in old_set]
    shared_in_old = [col for col in old_cols if col in new_set]
    reordered = shared_in_old != shared_columns

    type_drifts: list[dict[str, Any]] = []
    null_rate_shifts: list[dict[str, Any]] = []
    new_risks: list[dict[str, Any]] = []
    any_became_nullable = False

    old_fields = old_dict.get("fields", {})
    new_fields = new_dict.get("fields", {})
    old_rows_total = int(old_rep.scan.rows_profiled)
    new_rows_total = int(new_rep.scan.rows_profiled)

    for col in shared_columns:
        old_f = old_fields.get(col, {})
        new_f = new_fields.get(col, {})

        old_status, old_lt = _candidate_pair(old_f)
        new_status, new_lt = _candidate_pair(new_f)
        if (old_status, old_lt) != (new_status, new_lt):
            classification = _classify_type_drift(old_status, new_status, old_lt, new_lt)
            type_drifts.append(
                {
                    "column": col,
                    "old_status": old_status,
                    "new_status": new_status,
                    "old_logical_type": old_lt,
                    "new_logical_type": new_lt,
                    "classification": classification,
                }
            )

        old_null = _null_count(old_f)
        new_null = _null_count(new_f)
        old_rate = (old_null / old_rows_total) if old_rows_total > 0 else 0.0
        new_rate = (new_null / new_rows_total) if new_rows_total > 0 else 0.0
        became_nullable = old_null == 0 and new_null > 0
        if became_nullable:
            any_became_nullable = True
        if abs(new_rate - old_rate) > float(null_rate_threshold):
            null_rate_shifts.append(
                {
                    "column": col,
                    "old_null_rate": round(old_rate, 6),
                    "new_null_rate": round(new_rate, 6),
                    "delta": round(new_rate - old_rate, 6),
                    "became_nullable": became_nullable,
                }
            )

        old_risk_map = old_f.get("risk_counts") or {}
        new_risk_map = new_f.get("risk_counts") or {}
        added_risk_names = [
            risk_name
            for risk_name, count in new_risk_map.items()
            if count > 0 and old_risk_map.get(risk_name, 0) == 0
        ]
        old_limited = bool((old_f.get("nested") or {}).get("limited", False))
        new_limited = bool((new_f.get("nested") or {}).get("limited", False))
        if not old_limited and new_limited:
            added_risk_names.append("nested_limited")
        if added_risk_names:
            new_risks.append({"column": col, "risks": sorted(set(added_risk_names))})

    breaking = bool(
        removed_columns
        or any(item["classification"] == "incompatible" for item in type_drifts)
        or any_became_nullable
    )

    return {
        "old_summary": _report_summary(old_rep),
        "new_summary": _report_summary(new_rep),
        "schema_changes": {
            "added_columns": added_columns,
            "removed_columns": removed_columns,
            "shared_columns": shared_columns,
            "reordered": reordered,
        },
        "type_drifts": type_drifts,
        "null_rate_shifts": null_rate_shifts,
        "new_risks": new_risks,
        "breaking": breaking,
    }


def format_diff_text(diff: dict[str, Any]) -> str:
    """Render a concise human-readable report drift summary."""
    old_s = diff["old_summary"]
    new_s = diff["new_summary"]
    schema = diff["schema_changes"]
    lines = [
        f"Old Observation : {old_s['observation_id']} (dataset={old_s['dataset_id']}, mode={old_s['mode']}, rows={old_s['rows_profiled']}, cols={old_s['column_count']})",
        f"New Observation : {new_s['observation_id']} (dataset={new_s['dataset_id']}, mode={new_s['mode']}, rows={new_s['rows_profiled']}, cols={new_s['column_count']})",
        f"Breaking Drift  : {diff['breaking']}",
        f"Added Columns   : {', '.join(schema['added_columns']) or '(none)'}",
        f"Removed Columns : {', '.join(schema['removed_columns']) or '(none)'}",
        f"Reordered       : {schema['reordered']}",
    ]
    if diff["type_drifts"]:
        lines.append("Type Drifts:")
        for item in diff["type_drifts"]:
            lines.append(
                f"  - {item['column']}: ({item['old_status']}, {item['old_logical_type']}) -> "
                f"({item['new_status']}, {item['new_logical_type']}) [{item['classification']}]"
            )
    else:
        lines.append("Type Drifts     : (none)")

    if diff["null_rate_shifts"]:
        lines.append("Null Rate Shifts:")
        for item in diff["null_rate_shifts"]:
            lines.append(
                f"  - {item['column']}: {item['old_null_rate']} -> {item['new_null_rate']} "
                f"(delta={item['delta']}, became_nullable={item['became_nullable']})"
            )
    else:
        lines.append("Null Rate Shifts: (none)")

    if diff["new_risks"]:
        lines.append("New Risks:")
        for item in diff["new_risks"]:
            lines.append(f"  - {item['column']}: {', '.join(item['risks'])}")
    else:
        lines.append("New Risks       : (none)")

    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m schema_probe.diff_reports",
        description="Compare two Probe v5 reports for structural and distribution drift.",
    )
    parser.add_argument("old_report", help="Path to baseline probe_report.json")
    parser.add_argument("new_report", help="Path to candidate probe_report.json")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output")
    parser.add_argument(
        "--null-threshold",
        type=float,
        default=0.05,
        help="Minimum absolute null-rate delta to report (default: 0.05)",
    )
    parser.add_argument(
        "--fail-on-breaking",
        action="store_true",
        help="Return exit code 2 if breaking drift is detected",
    )
    args = parser.parse_args(argv)
    try:
        result = diff_probe_reports(
            args.old_report,
            args.new_report,
            null_rate_threshold=args.null_threshold,
        )
    except (FileNotFoundError, ValueError, TypeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if args.as_json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print(format_diff_text(result))

    if args.fail_on_breaking and result["breaking"]:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
