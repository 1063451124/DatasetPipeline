import json
import os
from pathlib import Path

from . import probe_adapter, review
from .metadata_store import MetadataStore
from .models import (Connection, Control, Inspection, Page, Plan, PlanDraft, RunSummary,
                     Target, TargetReview, Validation)
from .targets.common import TargetAdapter


class IngestionService:
    def __init__(self, *, control: Control, work_root: Path, profiles_path: Path | None = None):
        self.work_root = Path(work_root).expanduser().resolve()
        self.profiles_path = profiles_path
        if control.mode == "alias":
            value = self._profile("control", control.value)
            control = Control.postgres(value) if value.startswith(("postgres://", "postgresql://")) else Control.local(value)
        if control.mode not in {"postgres", "local"}:
            raise ValueError("Invalid control mode")
        self._store = MetadataStore(control)

    def _profile(self, section, name):
        path = self.profiles_path or os.getenv("DATASET_PIPELINE_PROFILES") or "~/.config/dataset-pipeline/profiles.json"
        path = Path(path).expanduser().resolve()
        if any(p.stat().st_mode & 0o077 or p.stat().st_uid != os.getuid() for p in (path, path.parent)):
            raise PermissionError("Require private profile directory and file")
        return json.loads(path.read_text(encoding="utf-8"))[section][name]

    def _connection(self, connection):
        if connection.mode == "alias":
            return Connection.direct(self._profile("targets", connection.value))
        if connection.mode != "direct" or not connection.value:
            raise ValueError("Invalid connection")
        return connection

    def _adapter(self, target: Target) -> TargetAdapter:
        raise NotImplementedError("No production target adapters in PR1")

    def inspect_probe(self, report_path, *, input_binding=None, overrides=None) -> Inspection:
        return probe_adapter.inspect_probe(self._store, report_path, input_binding=input_binding,
                                           overrides=overrides)

    def inspect_observation(self, observation_id, *, input_binding=None, overrides=None) -> Inspection:
        return probe_adapter.inspect_observation(self._store, observation_id, input_binding=input_binding,
                                                 overrides=overrides)

    def build_draft(self, inspection: Inspection, target: Target, *, based_on_plan_id=None) -> PlanDraft:
        parent = self.get_plan(based_on_plan_id) if based_on_plan_id is not None else None
        return review.build_draft(inspection, target, parent)

    def validate_draft(self, draft: PlanDraft, *, python_file=None) -> Validation:
        return review.validate_draft(draft, python_file=python_file)

    def check_target(self, draft: PlanDraft, *, connection: Connection) -> TargetReview:
        _, result = review.check_target(draft, self._adapter(draft.target), self._connection(connection))
        return result

    def approve_plan(self, draft: PlanDraft, *, connection: Connection, review_id, reviewer, request_id,
                     python_file=None, plan_path=None) -> Plan:
        if draft.inspection.mode != "full":
            raise ValueError("Approval requires a Full v5 observation")
        return review.approve_plan(self._store, draft, self._adapter(draft.target), self._connection(connection),
                                   review_id, reviewer, request_id, python_file, plan_path)

    def get_plan(self, plan_id) -> Plan:
        return self._store.get_plan(plan_id)

    def export_plan(self, plan_id, path) -> Path:
        return review.export_plan(self.get_plan(plan_id), path)

    def create_run(self, plan_id, *, request_id, options=None) -> RunSummary:
        return self._store.create_run(plan_id, request_id=request_id, options=options)

    def get_run(self, run_id) -> RunSummary:
        return self._store.get_run(run_id)

    def list_runs(self, *, source_id=None, status=None, offset=0, limit=100) -> Page:
        return self._store.list_runs(source_id=source_id, status=status, offset=offset, limit=limit)
