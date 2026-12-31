"""Build one recoverable range independently of reader chunks and transport calls."""

from dataclasses import dataclass
from sys import getsizeof
from time import perf_counter_ns

from .models import FieldError, Result
from .readers import SourceError


READ_CHUNK_ROWS = 4096


def position(part, index):
    return dict(partition_id=part["partition_id"], record_index=index)


@dataclass(frozen=True)
class CommitWindow:
    start: dict
    end: dict
    rows: list[Result]
    eof: bool

    def pending(self, digest):
        return dict(start=self.start, end=self.end, rows=len(self.rows), plan=digest)

    def verify(self, pending, digest):
        # A split within a reader chunk has a logical cursor, not a stream cookie.
        if pending["plan"] != digest or pending["rows"] != len(self.rows):
            raise SourceError("PENDING_MISMATCH")
        for key, cursor in (("start", self.start), ("end", self.end)):
            frozen = pending[key]
            if any(cursor[k] != frozen[k] for k in ("partition_id", "record_index")):
                raise SourceError("PENDING_MISMATCH")


def _rejection_bytes(result, limit):
    """Estimate retained payload without serializing it. Shared values may count twice."""
    source = result.source
    size = getsizeof(result) + getsizeof(source)
    stack = [iter((source.values, source.raw_fields, result.document))]
    while stack and size <= limit:
        try:
            value = next(stack[-1])
        except StopIteration:
            stack.pop()
            continue
        size += getsizeof(value)
        if isinstance(value, dict):
            stack.append(iter(value.items()))
        elif isinstance(value, (list, tuple)):
            stack.append(iter(value))
    return size


class WindowBuilder:
    """One reader per partition. Never use its lookahead as the committed cursor."""

    def __init__(self, control, writer, transform, policies):
        self.control = control
        self.writer = writer
        self.transform = transform
        self.stop_on_error = policies["on_invalid"] == "stop"

    def _rejected(self, result, *, replay):
        # A diagnostic is data. Holding a traceback would retain entire reader buffers.
        error = FieldError(result.error.code, result.error.path)
        rejected = Result(result.source, result.document, error, result.key_preview)
        # Old windows admitted rejections at zero encoded bytes. Keep their exact range.
        return rejected, 0 if replay else _rejection_bytes(rejected, self.writer.max_bytes)

    def windows(self, reader):
        transform = self.transform
        prepare = self.writer.prepare
        byte_limit = self.writer.max_bytes
        pending = self.control.pending
        start = reader.cursor
        rows = []
        size = 0
        while pending or self.control.state.remaining():
            limit = pending["rows"] if pending else min(self.writer.max_rows, self.control.state.remaining())
            if not 0 < limit <= self.writer.max_rows:
                raise SourceError("PENDING_RANGE")
            # Keep raw read-ahead bounded even when a run uses large settlements.
            count = min(READ_CHUNK_ROWS, limit - len(rows))
            with self.control.measure("read"):
                source = reader.read_batch(count)
            if pending and len(source) != count:
                raise SourceError("PENDING_RANGE")
            if not source:
                if not reader.eof:
                    raise SourceError("Early EOF")
                return
            totals = self.control.stats["stage_ns"]
            transform_ns = prepare_ns = 0
            try:
                for row in source:
                    started = perf_counter_ns()
                    result = transform(row)
                    converted = perf_counter_ns()
                    transform_ns += converted - started
                    if result.error and self.stop_on_error:
                        if rows and not pending:
                            end = position(reader.binding, row.pos.record_index)
                            yield CommitWindow(start, end, rows, False)
                        raise SourceError("INVALID_ROW")
                    result, length = prepare(result)
                    if result.error:
                        result, length = self._rejected(result, replay=pending is not None)
                    prepare_ns += perf_counter_ns() - converted
                    if rows and size + length > byte_limit:
                        if pending:
                            raise SourceError("PENDING_SIZE")
                        end = position(reader.binding, row.pos.record_index)
                        yield CommitWindow(start, end, rows, False)
                        if not self.control.state.remaining():
                            return
                        start, rows, size = end, [], 0
                        limit = min(self.writer.max_rows, self.control.state.remaining())
                    rows.append(result)
                    size += length
            finally:
                totals["transform"] = totals.get("transform", 0) + transform_ns
                totals["prepare"] = totals.get("prepare", 0) + prepare_ns
            if len(rows) == limit or reader.eof:
                end = reader.cursor
                yield CommitWindow(start, end, rows, reader.eof)
                if reader.eof:
                    return
                start, rows, size = end, [], 0
                pending = None
