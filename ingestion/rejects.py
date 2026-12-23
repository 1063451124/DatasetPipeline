"""One publication protocol for both outcome streams. Watermarks count source positions."""

import json
import os
import tempfile
from pathlib import Path
from contextlib import contextmanager
from .models import Page, SourcePos, canonical

KINDS = {"rejected": "rejects", "skipped": "skipped", "outstanding": "rejects"}


@contextmanager
def atomic(path, *, replace=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
    try:
        yield temp
        with temp.open("rb") as f:
            os.fsync(f.fileno())
        if not replace and os.path.lexists(path):
            raise FileExistsError(path)
        os.replace(temp, path)
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temp.unlink(missing_ok=True)


def schema(kind, integer):
    import pyarrow as pa

    s, n = pa.string(), pa.int64()
    fields = [
        ("partition_id", s),
        ("record_index", n),
        ("document_id", n if integer else s),
        ("reason_code", s),
    ]
    if kind == "rejects":
        fields.extend(
            [
                ("run_id", s),
                ("line_start", n),
                ("line_end", n),
                ("row_group", n),
                ("row_in_group", n),
                ("anchor_json", s),
                ("document_id_type", s),
                ("stage", s),
                ("source_column", s),
                ("path_json", s),
                ("reason", s),
                ("raw_excerpt", s),
                ("truncated", pa.bool_()),
            ]
        )
    return pa.schema(fields)


def position(row):
    return SourcePos(row["partition_id"], row["record_index"])


class Outcomes:
    def __init__(self, root, run_id, rules, *, selection=None):
        self.root = root / "runs" / run_id
        self.run_id = run_id
        self.integer = rules["id_rule"]["type"] == "integer"
        self.parts = {}
        self.offsets = {}
        offset = 0
        for i, p in enumerate(rules["source_binding"]["partitions"]):
            self.parts[p["partition_id"]] = i
            self.offsets[i] = offset
            offset += p["expected_rows"]
        self._selection = list(selection) if selection is not None else None
        self._ordinal_map = None
        self.sources = {
            tuple(r["path"]): r.get("source")
            for r in rules["fields"] + rules["derived"]
            if r.get("write", True)
        }
        self.sources[("_id",)] = rules["id_rule"].get("source")

    def _ordinals(self):
        if self._ordinal_map is not None:
            return self._ordinal_map
        if self._selection is None:
            path = self.root / "selection.parquet"
            if not path.exists():
                return None
            import pyarrow.parquet as pq

            table = pq.read_table(path, columns=["partition_id", "record_index"])
            self._selection = [
                SourcePos(pid, idx)
                for pid, idx in zip(table.column(0).to_pylist(), table.column(1).to_pylist())
            ]
        self._ordinal_map = {pos: i for i, pos in enumerate(self._selection, 1)}
        return self._ordinal_map

    def row(self, outcome, anchor):
        result = outcome.result
        src = result.source
        row = dict(
            partition_id=src.pos.partition_id,
            record_index=src.pos.record_index,
            document_id=(result.document or {}).get("_id"),
            reason_code=outcome.code,
        )
        if outcome.kind == "skipped":
            return row
        path = result.error.path if result.error else ()
        name = next((self.sources[p] for p in self.sources if path[: len(p)] == p), None)
        value = src.values.get(name) if name else src.raw_fields or src.values
        raw = json.dumps(value, ensure_ascii=False, default=str)
        return dict(
            row,
            run_id=self.run_id,
            line_start=src.line_start,
            line_end=src.line_end,
            row_group=src.row_group,
            row_in_group=src.row_in_group,
            anchor_json=canonical(anchor),
            document_id_type="integer" if self.integer else "string",
            stage=outcome.kind,
            source_column=name,
            path_json=canonical(path),
            reason=outcome.detail or outcome.code,
            raw_excerpt=raw[:1024],
            truncated=len(raw) > 1024,
        )

    def stage(self, results, anchor, start):
        import pyarrow as pa
        import pyarrow.parquet as pq

        grouped = {"rejects": [], "skipped": []}
        for out in results:
            if out.kind != "inserted":
                grouped["skipped" if out.kind == "skipped" else "rejects"].append(self.row(out, anchor))
        for kind, rows in grouped.items():
            if not rows:
                continue
            name = f"{start:020}-{start + len(results):020}-{self.parts[anchor['partition_id']]:08}.parquet"
            path = self.root / "parts" / kind / name
            table = pa.Table.from_pylist(rows, schema=schema(kind, self.integer))
            if path.exists():
                # Reused fragments must still match value-for-value: equal counts
                # and schema cannot distinguish swapped rows on a replay.
                if not pq.ParquetFile(path).read().equals(table):
                    raise ValueError("Outcome fragment mismatch")
                continue
            with atomic(path) as temp:
                pq.write_table(table, temp)
                # A freshly written fragment only needs footer verification here;
                # publish() re-reads and checks order/counts before consolidation.
                with pq.ParquetFile(temp) as fragment:
                    if fragment.metadata.num_rows != table.num_rows or fragment.schema_arrow != table.schema:
                        raise ValueError("Fragment verification failed")

    def _stream(self, kind, watermark, writer):
        import pyarrow.parquet as pq

        ordinals = self._ordinals()
        previous = None
        for path in sorted((self.root / "parts" / kind).glob("*.parquet")):
            start, end, part = map(int, path.stem.split("-"))
            if end > watermark:
                continue
            with pq.ParquetFile(path) as f:
                if f.schema_arrow != schema(kind, self.integer):
                    raise ValueError("Invalid outcome schema")
                for batch in f.iter_batches(batch_size=4096):
                    writer.write_batch(batch)
                    for pid, index in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist()):
                        spos = SourcePos(pid, index)
                        pos = (self.parts[pid], index)
                        if ordinals is not None:
                            ordinal = ordinals.get(spos)
                            bad = (
                                ordinal is None
                                or part != pos[0]
                                or previous is not None
                                and previous >= pos
                                or not start < ordinal <= end
                            )
                        else:
                            bad = (
                                part != pos[0]
                                or previous is not None
                                and previous >= pos
                                or not start < self.offsets[part] + index <= end
                            )
                        if bad:
                            raise ValueError("Invalid outcome order")
                        previous = pos
                        yield pos

    def publish(self, counts):
        from contextlib import ExitStack
        import pyarrow.parquet as pq

        expected = {"rejects": counts.rejected, "skipped": counts.skipped}
        for kind, total in expected.items():
            if not total:
                stale = self.root / (kind + ".parquet")
                if stale.is_file():
                    stale.unlink(missing_ok=True)
        with ExitStack() as files, ExitStack() as writers:
            streams = {}
            for kind, total in expected.items():
                if total:
                    temp = files.enter_context(atomic(self.root / (kind + ".parquet"), replace=True))
                    writer = writers.enter_context(pq.ParquetWriter(temp, schema(kind, self.integer)))
                    streams[kind] = self._stream(kind, counts.read, writer)
            heads = {k: next(it, None) for k, it in streams.items()}
            while any(heads.values()):
                keys = [k for k, pos in heads.items() if pos]
                kind = min(keys, key=heads.get)
                if len(keys) == 2 and heads[keys[0]] == heads[keys[1]]:
                    raise ValueError("Overlapping outcomes")
                expected[kind] -= 1
                heads[kind] = next(streams[kind], None)
            if any(expected.values()):
                raise ValueError("Outcome count mismatch")

    def rows(self, kind, partition_id=None, stage=None):
        import pyarrow.parquet as pq

        if kind not in KINDS:
            raise ValueError("Unknown outcome kind")
        path = self.root / (KINDS[kind] + ".parquet")
        if not path.exists():
            return
        with pq.ParquetFile(path) as f:
            for batch in f.iter_batches(batch_size=4096):
                for row in batch.to_pylist():
                    if (
                        partition_id
                        and row["partition_id"] != partition_id
                        or stage
                        and row.get("stage") != stage
                    ):
                        continue
                    yield row

    def page(self, kind, partition_id, stage, offset, limit):
        if limit < 1 or offset < 0:
            raise ValueError("Invalid outcome page")
        items = []
        total = 0
        for row in self.rows(kind, partition_id, stage):
            if offset <= total < offset + limit:
                items.append(row)
            total += 1
        return Page(tuple(items), total)

    def export(self, kind, path, selection):
        import pyarrow as pa
        import pyarrow.parquet as pq

        wanted = None if selection is None else {SourcePos(*p) for p in selection}
        fmt = schema(KINDS[kind], self.integer)
        with atomic(path) as temp, pq.ParquetWriter(temp, fmt) as writer:
            buffer = []
            for row in self.rows(kind):
                if wanted is not None:
                    if position(row) not in wanted:
                        continue
                    wanted.remove(position(row))
                buffer.append(row)
                if len(buffer) == 4096:
                    writer.write_table(pa.Table.from_pylist(buffer, schema=fmt))
                    buffer.clear()
            if wanted:
                raise ValueError("Unknown positions")
            if buffer:
                writer.write_table(pa.Table.from_pylist(buffer, schema=fmt))
        return Path(path)
