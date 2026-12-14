"""One provisional source range at a time. No control transaction spans external I/O."""

import time
from collections import Counter
from dataclasses import replace
from uuid import uuid4

from .functions import reopen_functions
from .models import Outcome, Status
from .readers import SourceReader, SourceError, projection
from .rejects import Outcomes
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
        source = reader.read_batch(limit)
        if pending and len(source) != limit:
            raise SourceError("PENDING_RANGE")
        batch = []
        size = 0
        for row in source:
            result = transform(row)
            if result.error and policies["on_invalid"] == "stop":
                if batch:
                    yield start, _position(reader.binding, row.pos.record_index), batch, False
                raise SourceError("INVALID_ROW")
            result, length = writer.prepare(result)
            if batch and size + length > writer.max_bytes:
                if pending:
                    raise SourceError("PENDING_SIZE")
                end = _position(reader.binding, row.pos.record_index)
                yield start, end, batch, False
                if not control.state.remaining():
                    return
                start = end
                batch = []
                size = 0
            batch.append(result)
            size += length
        if batch:
            yield start, reader.cursor, batch, reader.eof
        pending = None


class Pipeline:
    def __init__(self, control, root, adapter, connection):
        self.c = control
        self.plan = control.store.get_plan(control.plan_id)
        self.rules = self.plan.payload
        self.parts = self.rules["source_binding"]["partitions"]
        self.out = Outcomes(root, control.run_id, self.rules)
        self.adapter = adapter
        self.connection = connection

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
        for first, last, kind, code in c.pending.get("confirmed", ()):
            for i in range(first, last):
                done[i] = Outcome(rows[i], kind, code)
        for i, row in enumerate(rows):
            if row.error:
                done[i] = Outcome(row, "write" if row.document else "transform", row.error.code)
        stop = c.pending.get("stop")
        if not stop:
            stop = (len(rows), None)
            try:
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
            end = _position(self.parts[s.completed_parts], start["record_index"] + length)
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
        part = self.parts[c.state.completed_parts]
        transform = Transform(self.rules, reopen_functions(self.plan), c.run_id)
        with SourceReader.open(part, c.pending["start"], projection(self.rules)) as reader:
            batch = next(packages(reader, c, writer, transform, self.rules["policies"]))
            self._batch(writer, *batch)

    def _receipts(self, done):
        c = self.c
        ranges = []
        for i in sorted(done):
            out = done[i]
            if out.result.error:
                continue
            if ranges and ranges[-1][1:] == [i, out.kind, out.code]:
                ranges[-1][1] += 1
            else:
                ranges.append([i, i + 1, out.kind, out.code])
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
            end = _position(self.parts[new.completed_parts], 1)
        c.pending = None
        for key in ("cookie", "runtime", "physical_line", "row_group", "row_in_group"):
            c.cursor.pop(key, None)
        c.cursor.update(end)
        c.save(new, "settled")

    def _drive(self, writer):
        c = self.c
        transform = Transform(self.rules, reopen_functions(self.plan), c.run_id)
        columns = projection(self.rules)
        while c.state.completed_parts < len(self.parts):
            if not c.pending and not c.state.remaining() and c.state.counts.unsettled:
                break
            part = self.parts[c.state.completed_parts]
            cursor = c.pending["start"] if c.pending else c.cursor
            with SourceReader.open(part, cursor, columns) as reader:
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

    def _attempt(self):
        c = self.c
        if c.state.reason == "PUBLISH_ERROR" or c.stats.get("publication_failed"):
            self._publish()
            c.stats.pop("publication_failed", None)
            c.save(c.state, "republished")
        if not c.pending and (c.state.pause_requested or c.state.completed_parts == len(self.parts)):
            self._publish()
            s = c.state
            c.save(
                s.boundary(
                    s.revision, s.owner_id, published=True, eof=s.completed_parts == len(self.parts)
                ),
                "published",
            )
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
                self._fail("INVALID_ROW" if str(exc) == "INVALID_ROW" else "SOURCE_CHANGED")
            except Exception as exc:
                safe = {
                    "AUTH",
                    "MONGO_COMMAND",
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
