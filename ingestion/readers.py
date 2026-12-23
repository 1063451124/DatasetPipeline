"""One open partition. Reader cursors are provisional until a caller settles a prefix."""

import csv
import os
import sys
from contextlib import contextmanager
from threading import RLock
from pathlib import Path

from .models import ArrowTime, MapEntries, SourcePos, SourceRow


_csv_lock = RLock()


@contextmanager
def _field_limit(maximum):
    # csv.field_size_limit is process-global. Never leave it changed between batches.
    with _csv_lock:
        old = csv.field_size_limit(maximum)
        try:
            yield
        finally:
            csv.field_size_limit(old)


class SourceError(ValueError):
    """The source or its record boundaries cannot be trusted."""


def projection(rules):
    names = {f["source"] for f in rules["fields"] if f["write"]}
    for call in [rules["id_rule"], *rules["derived"]]:
        if "source" in call:
            names.add(call["source"])
        names.update(call.get("inputs", ()))
    return names


def _protect(lines, delimiter, quote, escape):
    """Shield only unquoted escapes. csv.reader remains responsible for tokenization."""
    quoted = False
    for line in lines:
        if escape not in line and (not quote or quote not in line):
            yield line
            continue
        at_start = not quoted
        chars = []
        it = iter(line)
        for ch in it:
            chars.append(ch)
            if quoted:
                if ch == escape:
                    chars.append(next(it, ""))
                elif ch == quote:
                    quoted = False
            else:
                if ch == escape:
                    chars.append(ch)
                elif at_start and ch == quote:
                    quoted = True
                at_start = ch == delimiter
        yield "".join(chars)


class _CSV:
    """Count characters per logical record, including embedded physical newlines."""

    def __init__(self, stream, parser, maximum):
        self.maximum = maximum
        self.used = 0
        self.lines = iter(stream.readline, "")
        self.reader = _csv(self._limited(), parser)

    def _limited(self):
        for line in self.lines:
            self.used += len(line)
            if self.used > self.maximum:
                raise SourceError("CSV record exceeds character budget")
            yield line

    def __next__(self):
        self.used = 0
        try:
            return next(self.reader)
        except (UnicodeError, csv.Error) as exc:
            raise SourceError(f"Lost CSV boundary near line {self.line_num}") from exc

    @property
    def line_num(self):
        return self.reader.line_num


def _csv(lines, parser):
    quote, escape = parser["quote"], parser["escape"]
    params = dict(delimiter=parser["delimiter"], strict=True)
    if quote:
        params.update(quotechar=quote, doublequote=not escape or escape == quote)
    else:
        params.update(quoting=csv.QUOTE_NONE)
    if escape and escape != quote:
        params["escapechar"] = escape
        if quote:
            lines = _protect(lines, parser["delimiter"], quote, escape)
    return csv.reader(lines, **params)


def _arrow_value(scalar, pa):
    if not scalar.is_valid:
        return None
    dtype = scalar.type
    t = pa.types
    if t.is_timestamp(dtype):
        return ArrowTime("timestamp", scalar.value, dtype.unit, dtype.tz)
    if t.is_time(dtype) or t.is_duration(dtype):
        return ArrowTime("time" if t.is_time(dtype) else "duration", scalar.value, dtype.unit)
    if t.is_date(dtype):
        return ArrowTime("date", scalar.value, "d" if t.is_date32(dtype) else "ms")
    if t.is_interval(dtype):
        v = scalar.as_py()
        return dict(months=v.months, days=v.days, nanoseconds=v.nanoseconds)
    if t.is_map(dtype):
        return MapEntries((_arrow_value(x[0], pa), _arrow_value(x[1], pa)) for x in scalar.values)
    if t.is_struct(dtype):
        if len(set(dtype.names)) != len(dtype):
            raise SourceError("Duplicate STRUCT members")
        return {name: _arrow_value(scalar[name], pa) for name in dtype.names}
    if t.is_list(dtype) or t.is_large_list(dtype) or t.is_fixed_size_list(dtype):
        return [_arrow_value(x, pa) for x in scalar.values]
    return scalar.as_py()


def _requires_arrow_values(dtype, pa):
    """List wrappers inherit the leaf's precision and key handling requirements."""
    t = pa.types
    while t.is_list(dtype) or t.is_large_list(dtype) or t.is_fixed_size_list(dtype):
        dtype = dtype.value_type
    if t.is_struct(dtype):
        # Keep precise ArrowTime, ordered MAP pairs and duplicate-key validation at any depth.
        return len(set(dtype.names)) != len(dtype) or any(
            _requires_arrow_values(field.type, pa) for field in dtype
        )
    return t.is_temporal(dtype) or t.is_map(dtype)


def _materialize(batch, columns, simple=None):
    import pyarrow as pa

    if not columns:
        for _ in range(batch.num_rows):
            yield {}
        return
    if simple is None:
        simple = not any(_requires_arrow_values(batch.column(name).type, pa) for name in columns)
    schema = getattr(batch, "schema", None)
    if simple and schema is not None and list(schema.names) == list(columns):
        # pyarrow builds one dict per row in C; per-column to_pylist + zip is slower.
        # Only safe when the batch holds exactly the projected columns: a request
        # for a literal "a.b" can come back with an unrelated top-level struct.
        yield from batch.to_pylist()
        return
    arrays = []
    for name in columns:
        col = batch.column(name)
        if _requires_arrow_values(col.type, pa):
            arrays.append(_arrow_value(value, pa) for value in col)
        else:
            arrays.append(col.to_pylist())
    for values in zip(*arrays, strict=True):
        yield dict(zip(columns, values))


class SourceReader:
    @classmethod
    def open(cls, binding, cursor=None, projection=None, *, batch_size=65536, selection=None, anchors=None):
        reader = cls()
        try:
            reader._open(binding, cursor or {}, projection, batch_size, selection, anchors)
        except BaseException:
            reader.close()
            raise
        return reader

    def _open(self, binding, cursor, projection, batch_size, selection=None, anchors=None):
        self.binding = binding
        self.pid = binding["partition_id"]
        self.expected = binding["expected_rows"]
        self.parser = binding["parser"]
        self.fields = list(self.parser["columns"])
        wanted = set(self.fields if projection is None else projection)
        if not wanted.issubset(self.fields):
            raise SourceError("Unknown projection")
        self.columns = [name for name in self.fields if name in wanted]
        self.next_record = cursor.get("record_index", 1)
        if (
            cursor.get("partition_id", self.pid) != self.pid
            or type(self.next_record) is not int
            or self.next_record < 1
            or type(batch_size) is not int
            or batch_size < 1
        ):
            raise SourceError("Invalid reader cursor or batch size")
        if self.expected is not None and self.next_record > self.expected + 1:
            raise SourceError("Past expected EOF")
        self._targets = None
        self._target_idx = 0
        self._anchors = anchors or ()
        if selection is not None:
            sel = list(selection)
            prev = 0
            for idx in sel:
                if type(idx) is not int or idx <= prev or (self.expected is not None and idx > self.expected):
                    raise SourceError("Invalid repair selection")
                prev = idx
            self._targets = [idx for idx in sel if idx >= self.next_record]
            if self._targets:
                self.next_record = self._targets[0]
        self.eof = False
        self.anchors = []
        self.path = Path(binding["path"])
        self._verify()
        if self.parser["format"] == "csv":
            self.record_limit = binding.get("csv_max_record_chars", 8 * 1024**2)
            self.field_limit = binding.get("csv_max_field_chars", self.record_limit)
            with _field_limit(self.field_limit):
                self._open_csv(cursor)
        elif self.parser["format"] == "parquet":
            self._open_parquet(cursor, batch_size)
        else:
            raise SourceError("Unsupported source format")
        self._verify()

    def _verify(self):
        stat = self.path.stat()
        if (stat.st_size, stat.st_mtime_ns) != (self.binding["size_bytes"], self.binding["mtime_ns"]):
            raise SourceError("SOURCE_CHANGED")
        if hasattr(self, "stream") and not os.path.samestat(stat, os.fstat(self.stream.fileno())):
            raise SourceError("SOURCE_CHANGED")

    def _open_csv(self, cursor):
        self.stream = self.path.open(encoding=self.parser["encoding"], newline="")
        self.reader = _CSV(self.stream, self.parser, self.record_limit)
        if next(self.reader, None) != self.fields:
            raise SourceError("CSV header changed")
        self.base_line = 0
        self.indices = [(i, name) for i, name in enumerate(self.fields) if name in self.columns]
        self.runtime = sys.implementation.cache_tag
        start = self.stream.tell()
        if self._targets is not None:
            self._csv_pos = 1
            if not self._targets:
                self.eof = True
                return
            candidates = []
            if "cookie" in cursor:
                candidates.append(cursor)
            for a in self._anchors:
                if isinstance(a, dict) and "cookie" in a and a.get("record_index", 0) <= self._targets[0]:
                    candidates.append(a)
            for candidate in sorted(candidates, key=lambda c: c.get("record_index", 0), reverse=True):
                if candidate.get("runtime") != self.runtime:
                    continue
                try:
                    cookie = int(candidate["cookie"])
                    line = candidate["physical_line"]
                    srec = candidate.get("stream_record", candidate.get("record_index", 1))
                    if (
                        cookie < start
                        or type(line) is not int
                        or type(srec) is not int
                        or srec < 1
                        or srec > self._targets[0]
                    ):
                        raise ValueError
                    self.stream.seek(cookie)
                except (OSError, ValueError, KeyError, TypeError, OverflowError):
                    self.stream.seek(start)
                else:
                    self.reader = _CSV(self.stream, self.parser, self.record_limit)
                    self.base_line = line
                    self._csv_pos = srec
                    break
            return
        if self.next_record > 1 and cursor.get("runtime") == self.runtime:
            try:
                cookie = int(cursor["cookie"])
                line = cursor["physical_line"]
                if cookie < 0 or type(line) is not int or line < self.next_record:
                    raise ValueError
                self.stream.seek(cookie)
            except (OSError, ValueError, KeyError, TypeError, OverflowError):
                self.stream.seek(start)
            else:
                self.reader = _CSV(self.stream, self.parser, self.record_limit)
                self.base_line = line
                return
        # A nonportable cookie never becomes a byte offset. Replay only this partition.
        for _ in range(self.next_record - 1):
            if self._csv_record() is None:
                raise SourceError("Early EOF on resume")

    def _csv_record(self):
        while True:
            first = self.base_line + self.reader.line_num + 1
            values = next(self.reader, None)
            if values is None:
                return None
            if values or len(self.fields) == 1:
                return first, values or [""]

    def _read_csv_selected(self, limit):
        rows = []
        self.anchors = [self.cursor]
        while not self.eof and len(rows) < limit:
            target = self._targets[self._target_idx]
            while self._csv_pos < target:
                if self._csv_record() is None:
                    raise SourceError("Early EOF")
                self._csv_pos += 1
            record = self._csv_record()
            if record is None:
                raise SourceError("Early EOF")
            first, raw = record
            pos = SourcePos(self.pid, target)
            error = "COLUMN_COUNT" if len(raw) != len(self.fields) else None
            values = {name: raw[i] for i, name in self.indices if i < len(raw)}
            rows.append(
                SourceRow(
                    pos,
                    values,
                    first,
                    self.base_line + self.reader.line_num,
                    error=error,
                    raw_fields=tuple(raw) if error else None,
                )
            )
            self._csv_pos += 1
            self._target_idx += 1
            if self._target_idx == len(self._targets):
                self.eof = True
                self.next_record = self._targets[-1] + 1
            else:
                self.next_record = self._targets[self._target_idx]
        return rows

    def _read_csv(self, limit):
        if self._targets is not None:
            return self._read_csv_selected(limit)
        rows = []
        self.anchors = [self.cursor]
        while len(rows) < limit:
            record = self._csv_record()
            if record is None:
                self.eof = True
                break
            first, raw = record
            pos = SourcePos(self.pid, self.next_record)
            error = "COLUMN_COUNT" if len(raw) != len(self.fields) else None
            values = {name: raw[i] for i, name in self.indices if i < len(raw)}
            rows.append(
                SourceRow(
                    pos,
                    values,
                    first,
                    self.base_line + self.reader.line_num,
                    error=error,
                    raw_fields=tuple(raw) if error else None,
                )
            )
            self.next_record += 1
            if len(rows) % 1024 == 0:
                self.anchors.append(self.cursor)
            if self.expected is not None and self.next_record > self.expected:
                if self.next_record != self.expected + 1 or self._csv_record() is not None:
                    raise SourceError("Rows beyond expected EOF")
                self.eof = True
                break
        return rows

    def _open_parquet(self, cursor, batch_size):
        import pyarrow.parquet as pq

        self.stream = self.path.open("rb")
        self.file = pq.ParquetFile(self.stream)
        if self.file.schema_arrow.names != self.fields:
            raise SourceError("Arrow schema changed")
        if any(self.file.schema.column(i).physical_type == "INT96" for i in range(len(self.file.schema))):
            raise SourceError("Unverified INT96 timestamp unit")
        meta = self.file.metadata
        if self.expected is not None and meta.num_rows != self.expected:
            raise SourceError("Parquet footer count mismatch")
        self.sizes = [meta.row_group(i).num_rows for i in range(meta.num_row_groups)]
        self.batch_size = batch_size
        import pyarrow as pa
        self.simple_materialize = not any(
            _requires_arrow_values(self.file.schema_arrow.field(name).type, pa)
            for name in self.columns
        )
        self.batches = None
        self.buffer = None
        self._buffer_start_rec = None
        self._batch_cursor_rec = None
        if self._targets is not None:
            self._group_starts = []
            start_rec = 1
            for sz in self.sizes:
                self._group_starts.append(start_rec)
                start_rec += sz
            if not self._targets:
                self.group = len(self.sizes)
                self.offset = 0
                self.eof = True
                return
            self.group = 0
            self.offset = self._targets[0] - 1
            self._normalize_group()
            if (
                cursor.get("row_group", self.group) != self.group
                or cursor.get("row_in_group", self.offset) != self.offset
                or self.next_record > meta.num_rows + 1
            ):
                raise SourceError("Parquet cursor mismatch")
            return
        self.group = 0
        self.offset = self.next_record - 1
        self._normalize_group()
        if (
            cursor.get("row_group", self.group) != self.group
            or cursor.get("row_in_group", self.offset) != self.offset
            or self.next_record > meta.num_rows + 1
        ):
            raise SourceError("Parquet cursor mismatch")

    def _normalize_group(self):
        while self.group < len(self.sizes) and self.offset >= self.sizes[self.group]:
            self.offset -= self.sizes[self.group]
            self.group += 1
        self.eof = self.group == len(self.sizes)

    def _next_buffer(self):
        skip = 0
        if self.batches is None:
            self.batches = self.file.iter_batches(
                row_groups=[self.group], columns=self.columns, batch_size=self.batch_size, use_threads=True
            )
            skip = self.offset
        for batch in self.batches:
            if skip < batch.num_rows:
                return batch.slice(skip)
            skip -= batch.num_rows
        raise SourceError("Early Parquet EOF")

    def _read_parquet_selected(self, limit):
        rows = []
        while not self.eof and len(rows) < limit:
            target = self._targets[self._target_idx]
            while self.group < len(self.sizes) and target >= self._group_starts[self.group] + self.sizes[self.group]:
                self.group += 1
                self.batches = None
                self.buffer = None
            if self.group >= len(self.sizes):
                raise SourceError("Early Parquet EOF")
            if self.buffer is None:
                if self.batches is None:
                    self.batches = self.file.iter_batches(
                        row_groups=[self.group], columns=self.columns, batch_size=self.batch_size, use_threads=True
                    )
                    self._batch_cursor_rec = self._group_starts[self.group]
                for batch in self.batches:
                    b_start = self._batch_cursor_rec
                    b_end = b_start + batch.num_rows
                    self._batch_cursor_rec = b_end
                    if target < b_end:
                        self.buffer = batch
                        self._buffer_start_rec = b_start
                        break
                if self.buffer is None:
                    raise SourceError("Early Parquet EOF")
            b_start = self._buffer_start_rec
            b_end = b_start + self.buffer.num_rows
            chunk_targets = []
            idx = self._target_idx
            while idx < len(self._targets) and len(rows) + len(chunk_targets) < limit and self._targets[idx] < b_end:
                chunk_targets.append(self._targets[idx])
                idx += 1
            if self.columns:
                sub = self.buffer.take([t - b_start for t in chunk_targets])
                materialized = _materialize(sub, self.columns, self.simple_materialize)
            else:
                materialized = ({} for _ in chunk_targets)
            group_start = self._group_starts[self.group]
            for t, values in zip(chunk_targets, materialized):
                rows.append(
                    SourceRow(
                        SourcePos(self.pid, t),
                        values,
                        row_group=self.group,
                        row_in_group=t - group_start,
                    )
                )
            self._target_idx = idx
            if self._target_idx == len(self._targets):
                self.eof = True
                self.next_record = self._targets[-1] + 1
                self.group = len(self.sizes)
                self.offset = 0
                self.batches = self.buffer = None
            else:
                nxt = self._targets[self._target_idx]
                self.next_record = nxt
                if nxt >= b_end:
                    self.buffer = None
                while self.group < len(self.sizes) and nxt >= self._group_starts[self.group] + self.sizes[self.group]:
                    self.group += 1
                    self.batches = None
                    self.buffer = None
                if self.group < len(self.sizes):
                    self.offset = nxt - self._group_starts[self.group]
        return rows

    def _read_parquet(self, limit):
        if self._targets is not None:
            return self._read_parquet_selected(limit)
        rows = []
        while not self.eof and len(rows) < limit:
            if self.buffer is None or not self.buffer.num_rows:
                self.buffer = self._next_buffer()
            count = min(limit - len(rows), self.buffer.num_rows)
            block = self.buffer.slice(0, count)
            self.buffer = self.buffer.slice(count)
            for values in _materialize(block, self.columns, self.simple_materialize):
                rows.append(
                    SourceRow(
                        SourcePos(self.pid, self.next_record),
                        values,
                        row_group=self.group,
                        row_in_group=self.offset,
                    )
                )
                self.next_record += 1
                self.offset += 1
            if self.offset == self.sizes[self.group]:
                self._normalize_group()
                self.batches = self.buffer = None
        return rows

    @property
    def cursor(self):
        state = dict(partition_id=self.pid, record_index=self.next_record)
        if self.parser["format"] == "csv":
            state.update(
                cookie=str(self.stream.tell()),
                physical_line=self.base_line + self.reader.line_num,
                runtime=self.runtime,
            )
            if self._targets is not None:
                state["stream_record"] = self._csv_pos
        else:
            state.update(row_group=self.group, row_in_group=self.offset)
        return state

    def read_batch(self, limit):
        if type(limit) is not int or limit < 1:
            raise ValueError("Positive record limit required")
        self._verify()
        if self.eof:
            return []
        if self.parser["format"] == "csv":
            with _field_limit(self.field_limit):
                rows = self._read_csv(limit)
        else:
            rows = self._read_parquet(limit)
        if self._targets is None and self.eof and self.expected is not None and self.next_record != self.expected + 1:
            raise SourceError("Early EOF")
        self._verify()
        return rows

    def close(self):
        if hasattr(self, "file"):
            self.file.close()
        if hasattr(self, "stream"):
            self.stream.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
