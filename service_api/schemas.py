"""Pydantic request models for the HTTP API layer.

These mirror the service dataclasses one-to-one; conversion helpers build the
frozen dataclasses the service layer expects.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ingestion.models import (
    Connection,
    Inspection,
    PlanDraft,
    Target,
    canonical,
)

Position = tuple[str, int]

_FORBID = ConfigDict(extra="forbid")


class TargetIn(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    backend: str
    database: str
    name: str
    schema_: str | None = Field(default=None, alias="schema")

    def to_target(self) -> Target:
        return Target(self.backend, self.database, self.name, self.schema_)


class ConnectionIn(BaseModel):
    model_config = _FORBID

    mode: Literal["direct", "alias"] = "direct"
    value: str

    def to_connection(self) -> Connection:
        return Connection(self.mode, self.value)


class InspectionIn(BaseModel):
    model_config = _FORBID

    observation_id: str
    source_id: str | None = None
    columns: list[str]
    binding_json: str | None = None
    fields_json: str | None = None
    binding: dict[str, Any] | None = None
    fields: dict[str, Any] | None = None
    registered: bool = False
    mode: str
    dataset_id: str = ""
    engine_version: str = ""
    rows_profiled: int = 0

    def to_inspection(self) -> Inspection:
        binding_json = self.binding_json
        if binding_json is None and self.binding is not None:
            binding_json = canonical(self.binding)
        fields_json = self.fields_json
        if fields_json is None and self.fields is not None:
            fields_json = canonical(self.fields)
        if binding_json is None or fields_json is None:
            raise ValueError(
                "Inspection requires binding_json/fields_json or binding/fields"
            )
        return Inspection(
            self.observation_id,
            self.source_id,
            tuple(self.columns),
            binding_json,
            fields_json,
            self.registered,
            self.mode,
            self.dataset_id,
            self.engine_version,
            self.rows_profiled,
        )


class PlanDraftIn(BaseModel):
    model_config = _FORBID

    inspection: InspectionIn
    target: TargetIn
    fields: list[dict[str, Any]]
    based_on_plan_id: str | None = None
    id_rule: dict[str, Any] = Field(default_factory=dict)
    derived: list[dict[str, Any]] = Field(default_factory=list)
    indexes: list[dict[str, Any]] = Field(default_factory=list)
    check_conflicts: bool = True
    null_tokens: list[str] = Field(default_factory=list)
    on_invalid: str = "quarantine"
    quarantine_write_errors: bool = True
    functions: str = ""

    def to_draft(self) -> PlanDraft:
        return PlanDraft(
            inspection=self.inspection.to_inspection(),
            target=self.target.to_target(),
            fields=[dict(item) for item in self.fields],
            based_on_plan_id=self.based_on_plan_id,
            id_rule=dict(self.id_rule),
            derived=[dict(item) for item in self.derived],
            indexes=[dict(item) for item in self.indexes],
            check_conflicts=self.check_conflicts,
            null_tokens=tuple(self.null_tokens),
            on_invalid=self.on_invalid,
            quarantine_write_errors=self.quarantine_write_errors,
            functions=self.functions,
        )


class InspectProbeIn(BaseModel):
    model_config = _FORBID

    report_path: str
    observation_id: str | None = None
    source_id: str | None = None
    input_binding: dict[str, str] | list[dict[str, str]] | None = None
    overrides: dict[str, str] | list[dict[str, str]] | None = None

    def report_arg(self) -> Any:
        if self.observation_id is None and self.source_id is None:
            return self.report_path
        if self.observation_id is None or self.source_id is None:
            raise ValueError("Probe result reference requires observation_id and source_id")
        return {
            "report_path": self.report_path,
            "observation_id": self.observation_id,
            "source_id": self.source_id,
            "input_binding": self.input_binding or [],
        }


class InspectObservationIn(BaseModel):
    model_config = _FORBID

    observation_id: str
    input_binding: dict[str, str] | list[dict[str, str]] | None = None
    overrides: dict[str, str] | list[dict[str, str]] | None = None


class BuildDraftIn(BaseModel):
    model_config = _FORBID

    inspection: InspectionIn
    target: TargetIn
    based_on_plan_id: str | None = None


class ValidateDraftIn(BaseModel):
    model_config = _FORBID

    draft: PlanDraftIn
    python_file: str | None = None


class EditFieldsIn(BaseModel):
    model_config = _FORBID

    draft: PlanDraftIn
    indices: list[int]
    changes: dict[str, Any]
    parent: PlanDraftIn | None = None


class PreviewDraftIn(BaseModel):
    model_config = _FORBID

    draft: PlanDraftIn
    python_file: str | None = None
    limit: int = 3
    positions: list[Position] | None = None


class CheckTargetIn(BaseModel):
    model_config = _FORBID

    draft: PlanDraftIn
    connection: ConnectionIn


class ApprovePlanIn(BaseModel):
    model_config = _FORBID

    draft: PlanDraftIn
    connection: ConnectionIn
    review_id: str
    reviewer: str
    request_id: str
    python_file: str | None = None
    plan_path: str | None = None


class CreateRunIn(BaseModel):
    model_config = _FORBID

    plan_id: str
    request_id: str
    options: dict[str, Any] | None = None


class StartRunIn(BaseModel):
    model_config = _FORBID

    connection: ConnectionIn
    request_id: str
    expected_revision: int
    max_records: int = 1000


class PreviewRunIn(BaseModel):
    model_config = _FORBID

    limit: int = 3
    positions: list[Position] | None = None


class ReadExamplesIn(BaseModel):
    model_config = _FORBID

    connection: ConnectionIn
    limit: int = 3


class ExportOutcomesIn(BaseModel):
    model_config = _FORBID

    path: str
    kind: str
    selection: list[Position] | None = None


class RepairRunIn(BaseModel):
    model_config = _FORBID

    plan_id: str | None = None
    request_id: str
    kinds: list[str] | str = Field(default_factory=list)
    kind: str | None = None
    positions: list[Position] | None = None
    selection: list[Position] | None = None
    corrections: dict[str, Any] | None = None
    connection: ConnectionIn | None = None
    verify_skipped: Literal["all"] | list[Position] | None = None
    applied: list[str] = Field(default_factory=list)
    options: dict[str, Any] | None = None


class ReconcileIn(BaseModel):
    model_config = _FORBID

    connection: ConnectionIn
    applied: list[str] = Field(default_factory=list)
    verify_skipped: Literal["all"] | list[Position] | None = None


class ExportResultIn(BaseModel):
    model_config = _FORBID

    path: str


class ExportPlanIn(BaseModel):
    model_config = _FORBID

    path: str


class ProbeReportIn(BaseModel):
    model_config = _FORBID

    report_path: str


class ProbeScanIn(BaseModel):
    model_config = _FORBID

    selection: str | list[str]
    output_root: str
    dataset_name: str
    catalog: str
    mode: Literal["full", "sample"] = "full"
    sample_percent: float = 1.0
    evidence_max_chars: int = 512
    id_inputs: list[list[str]] | None = None
    force_rescan: bool = False
    trusted_content_ids: dict[str, str] | None = None
    run_dir: str | None = None
    sniff_rows: int = 20480
    threads: int = 8


class PlanLintIn(BaseModel):
    model_config = _FORBID

    plan: dict[str, Any] | None = None
    path: str | None = None
