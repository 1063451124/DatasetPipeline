import json
import os
from dataclasses import asdict, replace
from .dispatch import launch
from .run_control import request_pause
from .rejects import Outcomes, atomic, position
from .models import Reconciliation, canonical
from .state import outstanding
from pathlib import Path

from . import functions, probe_adapter, repair, review
from .readers import SourceReader, projection
from .transform import Transform
from .metadata_store import MetadataStore
from .models import (
    Connection,
    Control,
    Inspection,
    Page,
    Plan,
    PlanDraft,
    RunSummary,
    Target,
    TargetReview,
    Validation,
    Preview,
    SourcePos,
)
from .targets.common import CONTAINERS, PG_TYPES, Snapshot, TargetAdapter, projected


def _samples(rules, run_id, namespace, physical_types, limit, positions, *, selection=None):
    if type(limit) is not int or limit < 1:
        raise ValueError("Expected positive preview limit")
    parts = rules["source_binding"]["partitions"]
    wanted = None
    if positions is None and selection is not None:
        positions = selection[:limit]
    if positions is not None:
        wanted = [SourcePos(*p) for p in positions]
        ids = {p["partition_id"] for p in parts}
        if any(
            p.partition_id not in ids or type(p.record_index) is not int or p.record_index < 1
            for p in wanted
        ):
            raise ValueError("Invalid preview position")
        if len(set(wanted)) != len(wanted) or len(wanted) > limit:
            raise ValueError("Duplicate positions or preview limit exceeded")
        if selection is not None and not set(wanted).issubset(selection):
            raise ValueError("Invalid repair preview position")
    transform = Transform(rules, namespace, run_id, trace_key=True)
    results = {}
    columns = projection(rules)
    for part in parts:
        pid = part["partition_id"]
        selected = None if wanted is None else sorted(p.record_index for p in wanted if p.partition_id == pid)
        if selected is not None and not selected:
            continue
        with SourceReader.open(part, None, columns, selection=selected) as reader:
            while not reader.eof:
                count = limit - len(results) if selected is None else len(selected)
                if count <= 0:
                    break
                for row in reader.read_batch(min(count, 1024)):
                    results[row.pos] = transform(row)
        if len(results) == limit:
            break
    if wanted is not None and set(wanted) != results.keys():
        raise ValueError("Position beyond EOF")
    order = results if wanted is None else wanted
    return Preview(tuple(results[pos] for pos in order), physical_types, run_id)


class IngestionService:
    def __init__(self, *, control: Control, work_root: Path, profiles_path: Path | None = None):
        self.work_root = Path(work_root).expanduser().resolve()
        self.profiles_path = profiles_path
        if control.mode == "alias":
            value = self._profile("control", control.value)
            control = (
                Control.postgres(value)
                if value.startswith(("postgres://", "postgresql://"))
                else Control.local(value)
            )
        if control.mode not in {"postgres", "local"}:
            raise ValueError("Invalid control mode")
        self._store = MetadataStore(control)

    def _profile(self, section, name):
        path = (
            self.profiles_path
            or os.getenv("DATASET_PIPELINE_PROFILES")
            or "~/.config/dataset-pipeline/profiles.json"
        )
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
        from .targets.router import adapter_for

        return adapter_for(target, self._store.known_target)

    def inspect_probe(self, report_path, *, input_binding=None, overrides=None) -> Inspection:
        return probe_adapter.inspect_probe(
            self._store, report_path, input_binding=input_binding, overrides=overrides
        )

    def inspect_observation(self, observation_id, *, input_binding=None, overrides=None) -> Inspection:
        return probe_adapter.inspect_observation(
            self._store, observation_id, input_binding=input_binding, overrides=overrides
        )

    def build_draft(self, inspection: Inspection, target: Target, *, based_on_plan_id=None) -> PlanDraft:
        parent = self.get_plan(based_on_plan_id) if based_on_plan_id is not None else None
        return review.build_draft(inspection, target, parent)

    def validate_draft(self, draft: PlanDraft, *, python_file=None) -> Validation:
        return review.validate_draft(draft, python_file=python_file)

    def diagnose_paths(self, fields, derived=(), *, pg=False):
        """Return path conflicts for the current form draft without normalizing or touching storage."""
        return review.diagnose_paths(fields, derived, pg=pg)

    @staticmethod
    def field_types():
        """Common choices for the form. Advanced rules can use arbitrary array depth."""
        kinds = (*PG_TYPES, "datetime", *sorted(CONTAINERS))
        return (*kinds, *(f"array<{k}>" for k in kinds))

    def edit_fields(self, draft, indices, *, changes, parent=None):
        return review.edit_fields(draft, indices, changes, parent)

    def preview_draft(self, draft, *, python_file=None, limit=3, positions=None) -> Preview:
        namespace = {}
        rules = review.normalize(draft, python_file, namespace=namespace)
        rules["target_identity"] = {"backend": draft.target.backend}
        columns = projected(rules, Snapshot(draft.target, "preview"))
        return _samples(
            rules, None, namespace, {k: c.physical for k, c in columns.items()}, limit, positions
        )

    def preview(self, run_id, *, limit=3, positions=None) -> Preview:
        record = self._store.load_run(run_id)
        plan = self.get_plan(record["summary"].plan_id)
        rules = plan.payload
        columns = rules["approved_changes"]["after"]["columns"]
        sel = (
            repair.load_selection(
                self.work_root,
                run_id,
                expected_digest=record["options"].get("selection_digest"),
            )
            if record["options"].get("repair") or repair.has_selection(self.work_root, run_id)
            else None
        )
        return _samples(
            rules,
            run_id,
            functions.reopen_functions(plan),
            {c["name"]: c["physical"] for c in columns},
            limit,
            positions,
            selection=sel,
        )

    def check_target(self, draft: PlanDraft, *, connection: Connection) -> TargetReview:
        _, result = review.check_target(draft, self._adapter(draft.target), self._connection(connection))
        return result

    def approve_plan(
        self,
        draft: PlanDraft,
        *,
        connection: Connection,
        review_id,
        reviewer,
        request_id,
        python_file=None,
        plan_path=None,
    ) -> Plan:
        if draft.inspection.mode != "full":
            raise ValueError("Approval requires a Full v5 observation")
        return review.approve_plan(
            self._store,
            draft,
            self._adapter(draft.target),
            self._connection(connection),
            review_id,
            reviewer,
            request_id,
            python_file,
            plan_path,
        )

    def get_plan(self, plan_id) -> Plan:
        return self._store.get_plan(plan_id)

    def export_plan(self, plan_id, path) -> Path:
        return review.export_plan(self.get_plan(plan_id), path)

    def create_run(self, plan_id, *, request_id, options=None) -> RunSummary:
        plan = self.get_plan(plan_id)
        adapter = self._adapter(Target.from_identity(plan.payload["target_identity"]))
        return self._store.create_run(
            plan_id, request_id=request_id, options=options,
            document_limit=getattr(adapter, "document_limit", None),
        )

    def get_run(self, run_id) -> RunSummary:
        return self._store.get_run(run_id)

    def list_runs(self, *, source_id=None, status=None, offset=0, limit=100) -> Page:
        return self._store.list_runs(source_id=source_id, status=status, offset=offset, limit=limit)

    def start_run(self, run_id, *, connection, request_id, expected_revision, max_records=1000):
        plan = self.get_plan(self.get_run(run_id).plan_id)
        self._adapter(Target.from_identity(plan.payload["target_identity"]))
        return launch(
            self._store,
            self.work_root,
            run_id,
            self._connection(connection),
            request_id,
            expected_revision,
            max_records,
        )

    def request_pause(self, run_id):
        return request_pause(self._store, run_id)

    def _results(self, run_id):
        record = self._store.load_run(run_id)
        rules = self.get_plan(record["summary"].plan_id).payload
        return record, rules, Outcomes(self.work_root, run_id, rules)

    def _bound(self, record, rules, connection):
        identity = record["cursor"].get("target_identity")
        if not identity:
            raise ValueError("Unverified run target")
        adapter = self._adapter(Target.from_identity(identity))
        return adapter.bind(self._connection(connection), rules, record["options"], identity, read_only=True)

    def read_examples(self, run_id, *, connection, limit=3) -> Preview:
        record, rules, _ = self._results(run_id)
        positions = record["stats"].get("examples", [])[:limit]
        view = self.preview(run_id, positions=positions, limit=limit)
        with self._bound(record, rules, connection) as writer:
            docs = writer.lookup(row.document["_id"] for row in view.rows)
            rows = tuple(
                replace(row, document=writer.projection.approved(docs[row.document["_id"]]))
                for row in view.rows
                if row.document["_id"] in docs
            )
        return replace(view, rows=rows)

    def list_outcomes(self, run_id, *, kind, partition_id=None, stage=None, offset=0, limit=100):
        return self._results(run_id)[2].page(kind, partition_id, stage, offset, limit)

    def export_outcomes(self, run_id, path, *, kind, selection=None):
        return self._results(run_id)[2].export(kind, path, selection)

    def _verify_applied(self, parent_run_id, parent_plan, parent_cursor, applied, connection):
        applied_ids = (applied,) if isinstance(applied, str) else tuple(applied or ())
        resolved = set()
        for rep_id in dict.fromkeys(applied_ids):
            rep_rec, rep_rules, rep_out = self._results(rep_id)
            if not (rep_rec["options"].get("repair") or repair.has_selection(self.work_root, rep_id)):
                raise ValueError("Not a repair run")
            repair.validate_run_settled(rep_rec)
            seen = {rep_id}
            cur_rec = rep_rec
            lineage_ok = False
            while cur_rec["summary"].parent_run_id:
                pid = cur_rec["summary"].parent_run_id
                if pid == parent_run_id:
                    lineage_ok = True
                    break
                if pid in seen:
                    raise ValueError("Cyclic repair lineage")
                seen.add(pid)
                cur_rec = self._store.load_run(pid)
            if not lineage_ok:
                raise ValueError("Repair run does not belong to parent run lineage")
            rep_plan = self.get_plan(rep_rec["summary"].plan_id)
            repair.compatible_plans(parent_plan, rep_plan, parent_cursor)
            rep_settled = repair.load_selection(
                self.work_root,
                rep_id,
                expected_digest=rep_rec["options"].get("selection_digest"),
            )[: rep_rec["summary"].read]
            rep_rejected = {position(r) for r in rep_out.rows("rejected")}
            candidates = [pos for pos in rep_settled if pos not in rep_rejected]
            if not candidates:
                continue
            rep_view = self.preview(rep_id, positions=candidates, limit=len(candidates))
            with self._bound(rep_rec, rep_rules, connection) as rep_writer:
                prepared = []
                for item in rep_view.rows:
                    res, _ = rep_writer.prepare(item)
                    if not res.error and res.document is not None:
                        prepared.append(res)
                found = rep_writer.lookup(res.document["_id"] for res in prepared)
                for res in prepared:
                    key = res.document["_id"]
                    actual = found.get(key)
                    if actual is not None and not rep_writer.projection.differences(res.document, actual):
                        resolved.add(res.source.pos)
        return resolved

    def create_repair_run(
        self,
        parent_run_id,
        plan_id=None,
        *,
        request_id,
        kinds=(),
        kind=None,
        positions=None,
        selection=None,
        corrections=None,
        connection=None,
        verify_skipped=None,
        applied=(),
        options=None,
    ) -> RunSummary:
        if corrections:
            raise ValueError("Apply corrections via a newly approved plan_id")
        req_kinds = [kinds] if isinstance(kinds, str) else list(kinds or ())
        if kind is not None:
            req_kinds.append(kind)
        if any(k not in {"rejected", "skipped", "outstanding"} for k in req_kinds):
            raise ValueError("Unknown repair kind")
        if positions is not None and selection is not None:
            raise ValueError("Specify either positions or selection")
        raw_positions = positions if positions is not None else selection
        parent_record = self._store.load_run(parent_run_id)
        repair.validate_run_settled(parent_record)
        parent_plan = self.get_plan(parent_record["summary"].plan_id)
        parent_rules = parent_plan.payload
        target_plan_id = parent_plan.plan_id if plan_id is None else plan_id
        repair_plan = self.get_plan(target_plan_id)
        repair.compatible_plans(parent_plan, repair_plan, parent_record["cursor"])
        selected = set(repair.read_selection_arg(raw_positions)) if raw_positions is not None else set()
        if "rejected" in req_kinds:
            selected.update(repair.published_positions(self.work_root, parent_run_id, parent_rules, "rejected"))
        if "skipped" in req_kinds:
            selected.update(repair.published_positions(self.work_root, parent_run_id, parent_rules, "skipped"))
        if "outstanding" in req_kinds:
            if verify_skipped is not None or applied or connection is not None:
                if connection is None:
                    raise ValueError("Connection required for reconciliation")
                rec = self.reconcile(
                    parent_run_id,
                    connection=connection,
                    applied=applied,
                    verify_skipped=verify_skipped,
                )
                selected.update(rec.outstanding)
            else:
                selected.update(
                    repair.published_positions(self.work_root, parent_run_id, parent_rules, "rejected")
                )
        if applied:
            if connection is None:
                raise ValueError("Connection required to verify applied repairs")
            selected.difference_update(
                self._verify_applied(parent_run_id, parent_plan, parent_record["cursor"], applied, connection)
            )
        is_settled = repair.settled_filter(self.work_root, parent_record, parent_rules)
        for pos in selected:
            if not is_settled(pos):
                raise ValueError(f"Position outside settled parent range: {pos}")
        if not selected:
            raise ValueError("Empty repair selection")
        part_order = {
            p["partition_id"]: i for i, p in enumerate(parent_rules["source_binding"]["partitions"])
        }
        ordered = tuple(sorted(selected, key=lambda p: (part_order[p.partition_id], p.record_index)))
        adapter = self._adapter(Target.from_identity(repair_plan.payload["target_identity"]))
        summary = self._store.create_run(
            target_plan_id,
            request_id=request_id,
            options=options,
            document_limit=getattr(adapter, "document_limit", None),
            parent_run_id=parent_run_id,
            selection=ordered,
        )
        repair.write_selection(self.work_root, summary.run_id, ordered)
        return summary

    def reconcile(self, run_id, *, connection, applied=(), verify_skipped=None):
        record, rules, out = self._results(run_id)
        repair.validate_run_settled(record)
        parent_plan = self.get_plan(record["summary"].plan_id)
        rejected = {position(r) for r in out.rows("rejected")}
        all_skipped = {position(r): r for r in out.rows("skipped")} if verify_skipped is not None else {}
        if verify_skipped == "all":
            selected = set(all_skipped)
        else:
            selected = {SourcePos(*p) for p in verify_skipped or ()}
            if not selected.issubset(all_skipped):
                raise ValueError("Not a published skipped position")
        conflicts = {}
        verified = checked = 0
        if selected:
            ordered_selected = sorted(selected, key=lambda p: (out.parts[p.partition_id], p.record_index))
            view = self.preview(run_id, positions=ordered_selected, limit=len(ordered_selected))
            with self._bound(record, rules, connection) as writer:
                found = writer.lookup(all_skipped[pos]["document_id"] for pos in ordered_selected)
                for item in view.rows:
                    pos = item.source.pos
                    key = all_skipped[pos]["document_id"]
                    result, _ = writer.prepare(item)
                    if result.error or result.document["_id"] != key:
                        continue
                    verified += 1
                    checked += all_skipped[pos]["reason_code"] == "DUPLICATE_UNCHECKED"
                    if key not in found:
                        conflicts[pos] = dict(stage="conflict", document_id=key, paths=[("_id",)], missing=True)
                        continue
                    diff = writer.projection.differences(result.document, found[key])
                    if diff:
                        conflicts[pos] = dict(stage="conflict", document_id=key, paths=diff)
        resolved = self._verify_applied(run_id, parent_plan, record["cursor"], applied, connection) if applied else set()
        unresolved = outstanding(rejected, conflicts, resolved)
        return Reconciliation(
            tuple(sorted(unresolved, key=lambda p: (out.parts[p.partition_id], p.record_index))),
            conflicts,
            verified,
            record["summary"].unchecked_skipped - checked,
        )

    def export_result(self, run_id, path):
        record, rules, out = self._results(run_id)
        data = dict(
            summary=asdict(record["summary"]),
            stats=record["stats"],
            observation_id=rules["source_binding"]["observation_id"],
            target=record["cursor"].get("target_identity"),
            published=record["cursor"].get("published", 0),
            pending_rows=(record["pending"] or {}).get("rows", 0),
        )
        with atomic(path) as temp:
            temp.write_text(canonical(data), encoding="utf-8")
        return Path(path)
