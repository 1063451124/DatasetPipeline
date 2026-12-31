"""Translate the persisted run row to pure state transitions and conditional updates."""

from contextlib import contextmanager
from dataclasses import replace
from time import perf_counter_ns
from datetime import datetime, timezone
from .state import Counts, State, ACTIVE
from .models import Status


_UNCHANGED = object()


class RunControl:
    def __init__(self, store, run_id):
        self.store = store
        self.run_id = run_id
        self.reload()

    def reload(self):
        record = self.store.load_run(self.run_id)
        self.cursor = c = record["cursor"]
        self.stats = t = record["stats"]
        self.options = record["options"]
        self.pending = record["pending"]
        r = record["summary"]
        self.plan_id = r.plan_id
        self.parent_run_id = r.parent_run_id
        counts = Counts(
            self.options["expected"],
            r.inserted,
            r.skipped,
            t.get("transform_rejected", 0),
            t.get("write_rejected", 0),
            t.get("conflict", 0),
            (self.pending or {}).get("rows", 0),
        )
        if counts.read != r.read or counts.rejected != r.rejected:
            raise ValueError("Invalid control counts")
        self.state = State(
            counts,
            r.status,
            r.reason_code,
            r.revision,
            c.get("request_id"),
            record["owner"],
            r.budget,
            c.get("end_record"),
            self.options.get("max_rejected"),
            record["pause"],
            t.get("retries", 0),
            t.get("consecutive", 0),
            datetime.fromisoformat(r.retry_at).timestamp() if r.retry_at else None,
            c.get("part", 0),
            bool(self.pending),
        )

    def register(self, request, expected, budget):
        s = self.state
        if request == s.request_id:
            if s.budget != budget:
                raise ValueError("Start request conflict")
            return s.status in ACTIVE
        if "registration" in self.cursor:
            if self.cursor["registration"] != dict(request=request, revision=expected, budget=budget):
                raise ValueError("Another request registered")
            return True
        s.start(request, expected, "registration", budget)
        c = self.cursor | dict(registration=dict(request=request, revision=expected, budget=budget))
        self.store.update_run(self.run_id, s.revision, s.owner_id, cursor_and_schema_json=c)
        return True

    def claim(self, request, owner):
        s = self.state
        reg = self.cursor.pop("registration", None)
        if reg:
            if reg["request"] != request or reg["revision"] + 1 != s.revision:
                raise ValueError("Invalid registration")
            new = s.start(request, s.revision, owner, reg["budget"])
            self.cursor["initial_read"] = s.counts.read
        else:
            new = s.reclaim(request, s.revision, s.owner_id, owner)
        self.save(new, "claim")

    def refresh_pause(self):
        record = self.store.load_run(self.run_id)
        if record["owner"] != self.state.owner_id:
            raise ValueError("Lost ownership")
        self.state = replace(
            self.state, pause_requested=record["pause"], revision=record["summary"].revision
        )

    @contextmanager
    def measure(self, stage):
        """Accumulate attempted work, including retries, on existing checkpoints only."""
        started = perf_counter_ns()
        try:
            yield
        finally:
            elapsed = perf_counter_ns() - started
            totals = self.stats.setdefault("stage_ns", {})
            totals[stage] = totals.get(stage, 0) + elapsed

    def admit(self, window, digest):
        state = self.state
        new = state.admit(state.revision, state.owner_id, len(window.rows))
        self.save(new, "write", pending=window.pending(digest))

    def settle(self, new, end, examples, unchecked):
        # A failed CAS must leave the last durable cursor and pending range intact.
        cursor = self.cursor.copy()
        for key in ("cookie", "runtime", "physical_line", "stream_record", "row_group", "row_in_group"):
            cursor.pop(key, None)
        cursor.update(end)
        stats = dict(self.stats, examples=examples)
        if unchecked:
            stats["unchecked_skipped"] = unchecked
        self.save(new, "settled", cursor=cursor, stats=stats, pending=None)

    def save(self, new, phase, *, cursor=None, stats=None, pending=_UNCHANGED):
        # Stage the full snapshot. Install it only after commit or verified readback.
        with self.measure("control"):
            self._save(
                new, phase,
                self.cursor.copy() if cursor is None else cursor,
                self.stats.copy() if stats is None else stats,
                self.pending if pending is _UNCHANGED else pending,
            )

    def _save(self, new, phase, cursor, stats, pending):
        counts = new.counts
        cursor.update(
            request_id=new.request_id,
            budget=new.budget,
            end_record=new.end_record,
            part=new.completed_parts,
            settled=counts.read,
        )
        stats.update(
            phase=phase,
            read=counts.read,
            inserted=counts.inserted,
            skipped=counts.skipped,
            rejected=counts.rejected,
            transform_rejected=counts.transform_rejected,
            write_rejected=counts.write_rejected,
            conflict=counts.conflict,
            retries=new.retries,
            consecutive=new.consecutive,
            retry_at=datetime.fromtimestamp(new.retry_at, timezone.utc).isoformat()
            if new.retry_at
            else None,
        )
        changes = dict(
            status=new.status,
            reason_code=new.reason,
            owner_id=new.owner_id,
            cursor_and_schema_json=cursor,
            pending_json=pending,
            stats_and_error_json=stats,
            finished_at=datetime.now(timezone.utc) if new.status == Status.COMPLETED else None,
        )
        while True:
            try:
                revision = self.store.update_run(
                    self.run_id,
                    self.state.revision,
                    self.state.owner_id,
                    pause_requested=new.pause_requested,
                    **changes,
                )
                break
            except Exception:
                record = self.store.load_run(self.run_id)
                if (
                    record["summary"].revision > self.state.revision
                    and record["summary"].reason_code == new.reason
                    and record["cursor"] == cursor
                    and record["pending"] == pending
                    and record["stats"] == stats
                    and record["owner"] == new.owner_id
                    and record["summary"].status == new.status
                ):
                    revision = record["summary"].revision
                    new = replace(new, pause_requested=record["pause"])
                    break
                if (
                    not record["pause"]
                    or self.state.pause_requested
                    or record["owner"] != self.state.owner_id
                ):
                    raise
                self.refresh_pause()
                if new.status in ACTIVE:
                    new = replace(new, pause_requested=True)
                elif new.status == Status.PAUSED:
                    new = replace(new, reason="USER")
                    changes["reason_code"] = "USER"
        self.cursor, self.stats, self.pending = cursor, stats, pending
        self.state = replace(new, revision=revision)


def request_pause(store, run_id):
    while True:
        control = RunControl(store, run_id)
        s = control.state
        if s.pause(s.revision) == s:
            break
        try:
            store.update_run(run_id, s.revision, s.owner_id, pause_requested=True)
            break
        except ValueError:
            continue
    return store.get_run(run_id)
