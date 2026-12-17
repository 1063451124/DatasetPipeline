"""FastAPI application wrapping ``IngestionService`` and the Probe runner.

Design constraints:
* The service layer is synchronous and blocking (DuckDB, parquet, DB drivers,
  subprocess workers). Every route is a plain ``def`` so FastAPI runs it in the
  threadpool, and all service calls are serialised by one re-entrant lock.
* ``IngestionService`` state lives in the control store; this layer is
  stateless between requests.
* No data-service module is imported for mutation; only public APIs are used.
"""

from __future__ import annotations

import json
import re
import secrets
import threading
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response

from ingestion import diagnose as diagnose_mod
from ingestion import plan_lint as plan_lint_mod
from ingestion.models import canonical, sanitize_text
from ingestion.service import IngestionService

from .codec import (
    draft_out,
    inspection_out,
    jsonable,
    plan_out,
    reconciliation_out,
    target_review_out,
    validation_out,
)
from .config import Settings, control_from_value
from .schemas import (
    ApprovePlanIn,
    BuildDraftIn,
    CheckTargetIn,
    CreateRunIn,
    EditFieldsIn,
    ExportOutcomesIn,
    ExportPlanIn,
    ExportResultIn,
    InspectObservationIn,
    InspectProbeIn,
    PlanLintIn,
    PreviewDraftIn,
    PreviewRunIn,
    ProbeReportIn,
    ProbeScanIn,
    ReadExamplesIn,
    ReconcileIn,
    RepairRunIn,
    StartRunIn,
    ValidateDraftIn,
)

_RUN_ID = re.compile(r"[0-9a-f]{32}")


def _ok(value: Any, status_code: int = 200) -> Response:
    return Response(
        content=canonical(jsonable(value)),
        media_type="application/json",
        status_code=status_code,
    )


def _error(status_code: int, kind: str, exc: BaseException) -> JSONResponse:
    message = exc.args[0] if isinstance(exc, KeyError) and exc.args else str(exc)
    return JSONResponse(
        status_code=status_code,
        content={"error": {"type": kind, "message": sanitize_text(message)}},
    )


def _run_dir(request: Request, run_id: str) -> Path:
    if not _RUN_ID.fullmatch(run_id):
        raise ValueError("Invalid run ID")
    return request.app.state.settings.work_root / "runs" / run_id


def _auth(
    request: Request,
    authorization: str | None = Header(default=None),
) -> None:
    token = request.app.state.settings.token
    if token is None:
        return
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    if not secrets.compare_digest(authorization[len("Bearer "):], token):
        raise HTTPException(status_code=401, detail="Invalid bearer token")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = Settings.from_env() if settings is None else settings

    app = FastAPI(
        title="DatasetPipeline API",
        version="0.1.0",
        description=(
            "HTTP wrapper over IngestionService / schema_probe. "
            "Long-running runs are started with POST /v1/runs/{id}/start and polled via GET /v1/runs/{id}."
        ),
        dependencies=[Depends(_auth)],
    )

    service = IngestionService(
        control=control_from_value(settings.control),
        work_root=settings.work_root,
        profiles_path=settings.profiles_path,
    )
    app.state.settings = settings
    app.state.service = service
    app.state.lock = threading.RLock()

    # ---- error mapping -------------------------------------------------
    @app.exception_handler(ValueError)
    async def _value_error(_: Request, exc: ValueError):
        return _error(400, "invalid_request", exc)

    @app.exception_handler(TypeError)
    async def _type_error(_: Request, exc: TypeError):
        return _error(400, "invalid_request", exc)

    @app.exception_handler(KeyError)
    async def _key_error(_: Request, exc: KeyError):
        return _error(404, "not_found", exc)

    @app.exception_handler(FileNotFoundError)
    async def _missing(_: Request, exc: FileNotFoundError):
        return _error(404, "not_found", exc)

    @app.exception_handler(FileExistsError)
    async def _exists(_: Request, exc: FileExistsError):
        return _error(409, "conflict", exc)

    @app.exception_handler(PermissionError)
    async def _denied(_: Request, exc: PermissionError):
        return _error(403, "forbidden", exc)

    @app.exception_handler(TimeoutError)
    async def _timeout(_: Request, exc: TimeoutError):
        return _error(503, "timeout", exc)

    @app.exception_handler(RuntimeError)
    async def _runtime(_: Request, exc: RuntimeError):
        return _error(503, "unavailable", exc)

    @app.exception_handler(OSError)
    async def _os_error(_: Request, exc: OSError):
        return _error(500, "io_error", exc)

    # ---- health --------------------------------------------------------
    @app.get("/healthz")
    def healthz():
        return _ok({"status": "ok"})

    # ---- probe ---------------------------------------------------------
    @app.post("/v1/probe/scan")
    def probe_scan(body: ProbeScanIn, request: Request):
        from schema_probe.runner import run_probe

        with request.app.state.lock:
            result = run_probe(
                body.selection,
                body.output_root,
                dataset_name=body.dataset_name,
                catalog=body.catalog,
                mode=body.mode,
                sample_percent=body.sample_percent,
                evidence_max_chars=body.evidence_max_chars,
                id_inputs=body.id_inputs,
                force_rescan=body.force_rescan,
                trusted_content_ids=body.trusted_content_ids,
                run_dir=body.run_dir,
                sniff_rows=body.sniff_rows,
                threads=body.threads,
            )
        return _ok(result)

    @app.post("/v1/probe/validate")
    def probe_validate(body: ProbeReportIn):
        from schema_probe.models import ProbeReport, validate_report

        data = json.loads(Path(body.report_path).expanduser().read_text(encoding="utf-8"))
        report = ProbeReport.from_dict(data)
        errors = validate_report(report)
        return _ok(
            {
                "valid": not errors,
                "errors": errors,
                "observation_id": report.observation_id,
                "source_id": report.source_id,
                "report_schema_version": report.report_schema_version,
                "mode": report.scan.mode,
            }
        )

    @app.get("/v1/probe/report")
    def probe_report(path: str = Query(...)):
        from schema_probe import read_report

        report = read_report(path)
        return _ok(report.to_dict())

    # ---- inspections ---------------------------------------------------
    @app.post("/v1/inspections/from-probe")
    def inspect_probe(body: InspectProbeIn, request: Request):
        with request.app.state.lock:
            result = request.app.state.service.inspect_probe(
                body.report_arg(),
                input_binding=body.input_binding,
                overrides=body.overrides,
            )
        return _ok(inspection_out(result))

    @app.post("/v1/inspections/from-observation")
    def inspect_observation(body: InspectObservationIn, request: Request):
        with request.app.state.lock:
            result = request.app.state.service.inspect_observation(
                body.observation_id,
                input_binding=body.input_binding,
                overrides=body.overrides,
            )
        return _ok(inspection_out(result))

    # ---- drafts --------------------------------------------------------
    @app.post("/v1/drafts")
    def build_draft(body: BuildDraftIn, request: Request):
        with request.app.state.lock:
            draft = request.app.state.service.build_draft(
                body.inspection.to_inspection(),
                body.target.to_target(),
                based_on_plan_id=body.based_on_plan_id,
            )
        return _ok(draft_out(draft))

    @app.post("/v1/drafts/validate")
    def validate_draft(body: ValidateDraftIn, request: Request):
        with request.app.state.lock:
            result = request.app.state.service.validate_draft(
                body.draft.to_draft(), python_file=body.python_file
            )
        return _ok(validation_out(result))

    @app.post("/v1/drafts/edit")
    def edit_fields(body: EditFieldsIn, request: Request):
        parent = body.parent.to_draft() if body.parent is not None else None
        with request.app.state.lock:
            draft = request.app.state.service.edit_fields(
                body.draft.to_draft(), body.indices, changes=body.changes, parent=parent
            )
        return _ok(draft_out(draft))

    @app.post("/v1/drafts/preview")
    def preview_draft(body: PreviewDraftIn, request: Request):
        with request.app.state.lock:
            preview = request.app.state.service.preview_draft(
                body.draft.to_draft(),
                python_file=body.python_file,
                limit=body.limit,
                positions=body.positions,
            )
        return _ok(preview)

    @app.post("/v1/drafts/check-target")
    def check_target(body: CheckTargetIn, request: Request):
        with request.app.state.lock:
            review = request.app.state.service.check_target(
                body.draft.to_draft(),
                connection=body.connection.to_connection(),
            )
        return _ok(target_review_out(review))

    # ---- plans ---------------------------------------------------------
    @app.post("/v1/plans/approve")
    def approve_plan(body: ApprovePlanIn, request: Request):
        with request.app.state.lock:
            plan = request.app.state.service.approve_plan(
                body.draft.to_draft(),
                connection=body.connection.to_connection(),
                review_id=body.review_id,
                reviewer=body.reviewer,
                request_id=body.request_id,
                python_file=body.python_file,
                plan_path=body.plan_path,
            )
        return _ok(plan_out(plan))

    @app.get("/v1/plans/{plan_id}")
    def get_plan(plan_id: str, request: Request):
        with request.app.state.lock:
            plan = request.app.state.service.get_plan(plan_id)
        return _ok(plan_out(plan))

    @app.post("/v1/plans/{plan_id}/export")
    def export_plan(plan_id: str, body: ExportPlanIn, request: Request):
        with request.app.state.lock:
            path = request.app.state.service.export_plan(plan_id, body.path)
        return _ok({"path": str(path)})

    @app.post("/v1/plans/lint")
    def lint_plan(body: PlanLintIn):
        if (body.plan is None) == (body.path is None):
            raise ValueError("Provide exactly one of plan or path")
        source: Any = body.path if body.path is not None else body.plan
        return _ok(plan_lint_mod.inspect_exported_plan(source))

    # ---- runs ----------------------------------------------------------
    @app.post("/v1/runs")
    def create_run(body: CreateRunIn, request: Request):
        with request.app.state.lock:
            summary = request.app.state.service.create_run(
                body.plan_id, request_id=body.request_id, options=body.options
            )
        return _ok(summary)

    @app.get("/v1/runs")
    def list_runs(
        request: Request,
        source_id: str | None = None,
        status: str | None = None,
        offset: int = 0,
        limit: int = 100,
    ):
        with request.app.state.lock:
            page = request.app.state.service.list_runs(
                source_id=source_id, status=status, offset=offset, limit=limit
            )
        return _ok(page)

    @app.get("/v1/runs/{run_id}")
    def get_run(run_id: str, request: Request):
        with request.app.state.lock:
            summary = request.app.state.service.get_run(run_id)
        return _ok(summary)

    @app.post("/v1/runs/{run_id}/start")
    def start_run(run_id: str, body: StartRunIn, request: Request):
        with request.app.state.lock:
            summary = request.app.state.service.start_run(
                run_id,
                connection=body.connection.to_connection(),
                request_id=body.request_id,
                expected_revision=body.expected_revision,
                max_records=body.max_records,
            )
        return _ok(summary)

    @app.post("/v1/runs/{run_id}/pause")
    def pause_run(run_id: str, request: Request):
        with request.app.state.lock:
            summary = request.app.state.service.request_pause(run_id)
        return _ok(summary)

    @app.post("/v1/runs/{run_id}/preview")
    def preview_run(run_id: str, body: PreviewRunIn, request: Request):
        with request.app.state.lock:
            preview = request.app.state.service.preview(
                run_id, limit=body.limit, positions=body.positions
            )
        return _ok(preview)

    @app.post("/v1/runs/{run_id}/examples")
    def read_examples(run_id: str, body: ReadExamplesIn, request: Request):
        with request.app.state.lock:
            preview = request.app.state.service.read_examples(
                run_id, connection=body.connection.to_connection(), limit=body.limit
            )
        return _ok(preview)

    @app.get("/v1/runs/{run_id}/outcomes")
    def list_outcomes(
        run_id: str,
        request: Request,
        kind: str = Query(...),
        partition_id: str | None = None,
        stage: str | None = None,
        offset: int = 0,
        limit: int = 100,
    ):
        with request.app.state.lock:
            page = request.app.state.service.list_outcomes(
                run_id,
                kind=kind,
                partition_id=partition_id,
                stage=stage,
                offset=offset,
                limit=limit,
            )
        return _ok(page)

    @app.post("/v1/runs/{run_id}/outcomes/export")
    def export_outcomes(run_id: str, body: ExportOutcomesIn, request: Request):
        with request.app.state.lock:
            path = request.app.state.service.export_outcomes(
                run_id, body.path, kind=body.kind, selection=body.selection
            )
        return _ok({"path": str(path)})

    @app.post("/v1/runs/{run_id}/repair-runs")
    def create_repair_run(run_id: str, body: RepairRunIn, request: Request):
        connection = body.connection.to_connection() if body.connection is not None else None
        with request.app.state.lock:
            summary = request.app.state.service.create_repair_run(
                run_id,
                body.plan_id,
                request_id=body.request_id,
                kinds=body.kinds,
                kind=body.kind,
                positions=body.positions,
                selection=body.selection,
                corrections=body.corrections,
                connection=connection,
                verify_skipped=body.verify_skipped,
                applied=tuple(body.applied),
                options=body.options,
            )
        return _ok(summary)

    @app.post("/v1/runs/{run_id}/reconcile")
    def reconcile(run_id: str, body: ReconcileIn, request: Request):
        with request.app.state.lock:
            result = request.app.state.service.reconcile(
                run_id,
                connection=body.connection.to_connection(),
                applied=tuple(body.applied),
                verify_skipped=body.verify_skipped,
            )
        return _ok(reconciliation_out(result))

    @app.post("/v1/runs/{run_id}/export-result")
    def export_result(run_id: str, body: ExportResultIn, request: Request):
        with request.app.state.lock:
            path = request.app.state.service.export_result(run_id, body.path)
        return _ok({"path": str(path)})

    @app.get("/v1/runs/{run_id}/diagnose")
    def diagnose_run(
        run_id: str,
        request: Request,
        top_k: int = 10,
        sample_limit: int = 5,
        partition_id: str | None = None,
        stage: str | None = None,
    ):
        summary = diagnose_mod.summarize_run_dir(
            _run_dir(request, run_id),
            top_k=top_k,
            sample_limit=sample_limit,
            partition_id=partition_id,
            stage=stage,
        )
        return _ok(summary)

    return app
