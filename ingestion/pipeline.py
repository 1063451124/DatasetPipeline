"""One provisional source range at a time. No control transaction spans external I/O."""

import shutil
import time
from time import perf_counter_ns
from collections import Counter
from dataclasses import replace
from uuid import uuid4

from .functions import reopen_functions
from .models import Outcome, Status
from .readers import SourceReader, SourceError, projection
from .rejects import Outcomes
from .repair import collect_anchors, group_selection_by_partition, has_selection, load_selection
from .state import ACTIVE, DELAYS
from .transform import Transform


class PublicationError(Exception):
    pass


def _position(part, index):
    return dict(partition_id=part["partition_id"], record_index=index)


def packages(reader, control, writer, transform, policies):
    """Split by actual encoded size before admission, retaining any reader lookahead."""
    pending = control.pending
    while pending or control.state.remaining() and not reader.eof:
        limit = pending["rows"] if pending else min(writer.max_rows, control.state.remaining())
        start = reader.cursor
        with control.measure("read"):
            source = reader.read_batch(limit)
        if pending and len(source) != limit:
            raise SourceError("PENDING_RANGE")
        batch = []
        size = 0
        totals = control.stats["stage_ns"]
        transform_ns = prepare_ns = 0
        for row in source:
            started = perf_counter_ns()
            result = transform(row)
            converted = perf_counter_ns()
            row_transform = converted - started
            transform_ns += row_transform
            if result.error and policies["on_invalid"] == "stop":
                if batch:
                    totals["transform"] = totals.get("transform", 0) + transform_ns
                    totals["prepare"] = totals.get("prepare", 0) + prepare_ns
                    yield start, _position(reader.binding, row.pos.record_index), batch, False
                raise SourceError("INVALID_ROW")
            result, length = writer.prepare(result)
            row_prepare = perf_counter_ns() - converted
            prepare_ns += row_prepare
            if batch and size + length > writer.max_bytes:
                if pending:
                    raise SourceError("PENDING_SIZE")
                end = _position(reader.binding, row.pos.record_index)
                totals["transform"] = totals.get("transform", 0) + transform_ns - row_transform
                totals["prepare"] = totals.get("prepare", 0) + prepare_ns - row_prepare
                transform_ns = row_transform
                prepare_ns = row_prepare
                yield start, end, batch, False
                if not control.state.remaining():
                    return
                start = end
                batch = []
                size = 0
            batch.append(result)
            size += length
        totals["transform"] = totals.get("transform", 0) + transform_ns
        totals["prepare"] = totals.get("prepare", 0) + prepare_ns
        if batch:
            yield start, reader.cursor, batch, reader.eof
        pending = None


class Pipeline:
    def __init__(self, control, root, adapter, connection):
        self.c = control
        self.root = root
        self.plan = control.store.get_plan(control.plan_id)
        self.rules = self.plan.payload
        self.parts = self.rules["source_binding"]["partitions"]
        self.out = Outcomes(root, control.run_id, self.rules)
        self.adapter = adapter
        self.connection = connection
        self.selection_by_part = None
        self.anchors_by_part = {}
        if control.options.get("repair") or has_selection(root, control.run_id):
            sel = load_selection(
                root,
                control.run_id,
                expected_digest=control.options.get("selection_digest"),
            )
            self.selection_by_part = group_selection_by_partition(sel, self.parts)
            csv_pids = {
                p["partition_id"]
                for i, p in enumerate(self.parts)
                if self.selection_by_part[i] and p["parser"]["format"] == "csv"
            }
            self.anchors_by_part = collect_anchors(root, control.parent_run_id, self.rules, csv_pids)

    def _identity(self, oid, n):
        c = self.c
        identity = dict(self.rules["target_identity"], object_id=oid)
        if c.cursor.get("target_identity") != identity or c.cursor.get("indexes") != n:
            c.cursor.update(target_identity=identity, indexes=n)
            c.save(c.state, "schema")

    def _publish(self):
        c = self.c
        if c.cursor.get("published", -1) == c.state.counts.read:
            return
        try:
            self.out.publish(c.state.counts)
        except Exception:
            raise PublicationError from None
        c.cursor["published"] = c.state.counts.read

    def _batch(self, writer, start, end, rows, eof):
        c = self.c
        s = c.state
        done = {}
        recover = bool(c.pending)
        if not recover:
            c.pending = dict(start=start, end=end, rows=len(rows), plan=self.plan.plan_digest)
            c.save(s.admit(s.revision, s.owner_id, len(rows)), "write")
        elif (
            c.pending["plan"] != self.plan.plan_digest
            or c.pending["start"]["record_index"] != start["record_index"]
            or c.pending["end"]["record_index"] != end["record_index"]
        ):
            raise SourceError("PENDING_MISMATCH")
        for entry in c.pending.get("confirmed", ()):
            first, last, kind, code = entry[:4]
            detail = entry[4] if len(entry) > 4 else ""
            for i in range(first, last):
                done[i] = Outcome(rows[i], kind, code, detail)
        for i, row in enumerate(rows):
            if row.error:
                done[i] = Outcome(row, "write" if row.document else "transform", row.error.code)
        stop = c.pending.get("stop")
        if not stop:
            stop = (len(rows), None)
            try:
                with c.measure("write"):
                    stop = writer.write_batch(rows, done, recover=recover)
            except ConnectionError:
                self._receipts(done)
                if recover:
                    raise
                # Discard provisional documents and regenerate from the frozen range and rules.
                return self._recover(writer)
            except Exception:
                self._receipts(done)
                raise
        length, reason = stop
        results = [done[i] for i in range(length)]
        if reason:
            c.pending["stop"] = stop
            eof = False
            next_rec = rows[length].source.pos.record_index if length < len(rows) else end["record_index"]
            end = _position(self.parts[s.completed_parts], next_rec)
        if any(out.kind != "inserted" for out in results):
            self._receipts(done)
            try:
                self.out.stage(results, start, s.counts.read)
            except Exception:
                raise PublicationError from None
        self._settle(results, end, eof, reason)
        if reason:
            raise RuntimeError(reason)

    def _recover(self, writer):
        c = self.c
        part_idx = c.state.completed_parts
        part = self.parts[part_idx]
        selected = self.selection_by_part[part_idx] if self.selection_by_part is not None else None
        anchors = self.anchors_by_part.get(part["partition_id"])
        transform = Transform(self.rules, reopen_functions(self.plan), c.run_id)
        with SourceReader.open(
            part, c.pending["start"], projection(self.rules), selection=selected, anchors=anchors
        ) as reader:
            batch = next(packages(reader, c, writer, transform, self.rules["policies"]))
            self._batch(writer, *batch)

    def _receipts(self, done):
        c = self.c
        ranges = []
        for i in sorted(done):
            out = done[i]
            if out.result.error:
                continue
            tag = [out.kind, out.code, out.detail] if out.detail else [out.kind, out.code]
            if ranges and ranges[-1][1] == i and ranges[-1][2:] == tag:
                ranges[-1][1] += 1
            else:
                ranges.append([i, i + 1, *tag])
        c.pending["confirmed"] = ranges
        c.save(c.state, "receipts")

    def _settle(self, results, end, eof, reason):
        c = self.c
        s = c.state
        increments = Counter()
        examples = c.stats.setdefault("examples", [])
        for out in results:
            increments[
                {"transform": "transform_rejected", "write": "write_rejected"}.get(out.kind, out.kind)
            ] += 1
            if out.code == "DUPLICATE_UNCHECKED":
                c.stats["unchecked_skipped"] = c.stats.get("unchecked_skipped", 0) + 1
            if out.kind == "inserted" and len(examples) < 10:
                examples.append(list(out.result.source.pos))
        if reason:
            s = replace(s, counts=replace(s.counts, pending_rows=len(results)))
        new = s.settle(s.revision, s.owner_id, part_finished=eof, **increments)
        if eof and new.completed_parts < len(self.parts):
            next_idx = (
                self.selection_by_part[new.completed_parts][0]
                if self.selection_by_part is not None and self.selection_by_part[new.completed_parts]
                else 1
            )
            end = _position(self.parts[new.completed_parts], next_idx)
        c.pending = None
        for key in ("cookie", "runtime", "physical_line", "stream_record", "row_group", "row_in_group"):
            c.cursor.pop(key, None)
        c.cursor.update(end)
        c.save(new, "settled")

    def _cleanup_parts(self):
        try:
            shutil.rmtree(self.root / "runs" / self.c.run_id / "parts", ignore_errors=True)
        except OSError:
            pass

    def _drive(self, writer):
        c = self.c
        transform = Transform(self.rules, reopen_functions(self.plan), c.run_id)
        columns = projection(self.rules)
        while c.state.completed_parts < len(self.parts):
            if not c.pending and not c.state.remaining() and c.state.counts.unsettled:
                break
            part_idx = c.state.completed_parts
            part = self.parts[part_idx]
            selected = self.selection_by_part[part_idx] if self.selection_by_part is not None else None
            if selected is not None and not selected:
                self._settle([], _position(part, 1), True, None)
                continue
            cursor = c.pending["start"] if c.pending else c.cursor
            anchors = self.anchors_by_part.get(part["partition_id"])
            with SourceReader.open(part, cursor, columns, selection=selected, anchors=anchors) as reader:
                if not part["expected_rows"]:
                    if reader.read_batch(1) or not reader.eof:
                        raise SourceError("INVALID_EMPTY")
                    self._settle([], reader.cursor, True, None)
                    continue
                for batch in packages(reader, c, writer, transform, self.rules["policies"]):
                    self._batch(writer, *batch)
                    if not c.state.remaining():
                        break
        self._publish()
        s = c.state
        new = s.boundary(s.revision, s.owner_id, published=True, eof=s.completed_parts == len(self.parts))
        c.save(new, "published")
        if new.status == Status.COMPLETED:
            self._cleanup_parts()

    def _attempt(self):
        c = self.c
        if c.state.reason == "PUBLISH_ERROR" or c.stats.get("publication_failed"):
            self._publish()
            c.stats.pop("publication_failed", None)
            c.save(c.state, "republished")
        if not c.pending and (c.state.pause_requested or c.state.completed_parts == len(self.parts)):
            self._publish()
            s = c.state
            new = s.boundary(
                s.revision, s.owner_id, published=True, eof=s.completed_parts == len(self.parts)
            )
            c.save(new, "published")
            if new.status == Status.COMPLETED:
                self._cleanup_parts()
            return
        previous = c.cursor.get("target_identity")
        if previous:
            previous = previous | {
                "complete": c.cursor.get("schema_ready", False),
                "indexes": c.cursor.get("indexes", 0),
            }
        with self.adapter.bind(
            self.connection, self.rules, c.options, previous, apply=not c.pending, checkpoint=self._identity
        ) as writer:
            c.cursor["schema_ready"] = True
            self._drive(writer)

    def _fail(self, reason):
        c = self.c
        s = c.state
        if reason == "TRANSIENT" and s.consecutive >= len(DELAYS) and c.pending:
            reason = "WRITE_OUTCOME_UNKNOWN"
        new = s.fail(s.revision, s.owner_id, reason, now=time.time())
        if new.status != Status.RETRY_WAIT:
            try:
                if reason != "PUBLISH_ERROR":
                    self._publish()
            except PublicationError:
                reason = "PUBLISH_ERROR"
                new = s.fail(s.revision, s.owner_id, reason, now=time.time())
        if reason == "PUBLISH_ERROR":
            c.stats["publication_failed"] = True
        c.save(new, "retry" if new.status == Status.RETRY_WAIT else "stopped")

    def execute(self, request):
        with self.c.store.worker_scope():
            self._execute(request)

    def _execute(self, request):
        c = self.c
        c.claim(request, uuid4().hex)
        while c.state.status in ACTIVE:
            if c.state.status == Status.RETRY_WAIT:
                while not c.state.pause_requested and time.time() < c.state.retry_at:
                    time.sleep(min(0.5, max(0, c.state.retry_at - time.time())))
                    c.refresh_pause()
                s = c.state
                c.save(s.wake(s.revision, s.owner_id, now=time.time()), "wake")
            try:
                self._attempt()
            except PublicationError:
                self._fail("PUBLISH_ERROR")
            except ConnectionError:
                self._fail("TRANSIENT")
            except SourceError as exc:
                msg = str(exc)
                self._fail(msg if msg in ("INVALID_ROW", "SELECTION_CHANGED") else "SOURCE_CHANGED")
            except Exception as exc:
                safe = {
                    "AUTH",
                    "MONGO_COMMAND",
                    "PG_COMMAND",
                    "INSTANCE_CHANGED",
                    "STRUCTURE_CHANGED",
                    "COLLECTION_CHANGED",
                    "INDEX_CHANGED",
                    "DOCUMENT_LIMIT",
                }
                reason = str(exc)
                self._fail(
                    reason
                    if reason in safe or reason.startswith("MONGO_") and reason[6:].isdigit()
                    else "EXECUTION_ERROR"
                )
