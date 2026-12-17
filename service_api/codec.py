"""Conversion between service dataclasses and JSON-safe values.

The service layer returns frozen dataclasses, NamedTuples and occasional
``FieldError`` instances. FastAPI cannot encode those directly, so responses
are normalised here and emitted through ``canonical`` (no NaN, stable keys).
"""

from __future__ import annotations

import base64
import datetime
import decimal
import json
from dataclasses import fields, is_dataclass
from enum import Enum
from pathlib import Path
from typing import Any

from ingestion.models import FieldError, Inspection, Plan, PlanDraft, Reconciliation


def _key(key: Any) -> str:
    if isinstance(key, str):
        return key
    if isinstance(key, (int, float, bool)):
        return str(key)
    return json.dumps(jsonable(key), ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def jsonable(value: Any) -> Any:
    """Recursively convert service values into plain JSON-compatible data."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"base64": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, FieldError):
        return {"code": value.code, "path": list(value.path)}
    if isinstance(value, dict):
        return {_key(k): jsonable(v) for k, v in value.items()}
    if hasattr(value, "_asdict"):  # NamedTuple (SourcePos, Page, ArrowTime, ...)
        return jsonable(value._asdict())
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: jsonable(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, (list, tuple, set, frozenset)):
        return [jsonable(v) for v in value]
    raise TypeError(f"Unsupported value for JSON: {type(value).__name__}")


def inspection_out(inspection: Inspection) -> dict[str, Any]:
    return {
        "observation_id": inspection.observation_id,
        "source_id": inspection.source_id,
        "columns": list(inspection.columns),
        "binding": inspection.binding,
        "fields": inspection.fields,
        "binding_json": inspection.binding_json,
        "fields_json": inspection.fields_json,
        "registered": inspection.registered,
        "mode": inspection.mode,
        "dataset_id": inspection.dataset_id,
        "engine_version": inspection.engine_version,
        "rows_profiled": inspection.rows_profiled,
    }


def draft_out(draft: PlanDraft) -> dict[str, Any]:
    data = jsonable(draft)
    data["inspection"] = inspection_out(draft.inspection)
    return data


def plan_out(plan: Plan) -> dict[str, Any]:
    return {
        "plan_id": plan.plan_id,
        "observation_id": plan.observation_id,
        "based_on_plan_id": plan.based_on_plan_id,
        "approval_request_id": plan.approval_request_id,
        "plan_version": plan.plan_version,
        "plan_digest": plan.plan_digest,
        "reviewer": plan.reviewer,
        "payload": plan.payload,
    }


def validation_out(validation: Any) -> dict[str, Any]:
    return {
        "valid": validation.valid,
        "errors": list(validation.errors),
        "warnings": list(validation.warnings),
    }


def target_review_out(review: Any) -> dict[str, Any]:
    return {
        "review_id": review.review_id,
        "target_identity": review.target_identity,
        "changes": review.changes,
        "blockers": list(review.blockers),
        "ddl": list(review.ddl),
    }


def reconciliation_out(result: Reconciliation) -> dict[str, Any]:
    return {
        "outstanding": [
            {"partition_id": p.partition_id, "record_index": p.record_index}
            for p in result.outstanding
        ],
        "conflicts": [
            {
                "position": {"partition_id": p.partition_id, "record_index": p.record_index},
                "detail": jsonable(detail),
            }
            for p, detail in result.conflicts.items()
        ],
        "verified": result.verified,
        "unchecked": result.unchecked,
    }
