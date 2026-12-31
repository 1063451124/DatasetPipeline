import asyncio
import csv
import json
import math
from datetime import date, datetime, time, timezone
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rdkit import Chem

from ingestion import Control, Connection, IngestionService, SourcePos, Target, Status, readers
from ingestion.models import ArrowTime, MapEntries, SourceRow
from ingestion.readers import SourceError, SourceReader
from ingestion.state import Counts, State, outstanding, prefix
from ingestion.targets.common import Snapshot
from ingestion.temporal import convert_time, interval
from ingestion.transform import Transform, generated_key
from ingestion.ui_notebook import notebook_ui
from schema_probe import run_probe


def binding(path, columns, n, escape='"'):
    parser = dict(
        format=path.suffix[1:], columns=columns, delimiter=",", quote='"', escape=escape, encoding="utf-8-sig"
    )
    return dict(
        partition_id="part-00001",
        path=str(path),
        parser=parser,
        expected_rows=n,
        size_bytes=path.stat().st_size,
        mtime_ns=path.stat().st_mtime_ns,
    )


def test_f01_csv_resume_and_escape(tmp_path):
    p = tmp_path / "q.csv"
    p.write_bytes('id,v\r\n001,"a\r\nb\\"c"\r\n\r\n002,\\N\r\n003,C:\\file'.encode("utf-8-sig"))
    b = binding(p, ["id", "v"], 3, "\\")
    with SourceReader.open(b) as r:
        first = r.read_batch(1)[0]
        assert (first.line_start, first.line_end, first.values) == (2, 3, {"id": "001", "v": 'a\r\nb"c'})
        cursor = r.cursor
        assert cursor["cookie"].isdecimal()
        tail = r.read_batch(2)
        assert [x.values["v"] for x in tail] == ["\\N", "C:\\file"]
        assert [x.line_start for x in tail] == [5, 6]
        assert r.eof
    for resume in (cursor, dict(cursor, runtime="other"), dict(cursor, cookie="invalid")):
        with SourceReader.open(b, resume) as r:
            assert r.read_batch(100) == tail
    p.write_bytes(b"k\r\n\r\nz")
    with SourceReader.open(binding(p, ["k"], None)) as r:
        assert [x.values["k"] for x in r.read_batch(5)] == ["", "z"]
        assert r.eof


def test_f01_sparse_anchors(tmp_path):
    p = tmp_path / "many.csv"
    p.write_text("k\n" + "a\n" * 2050)
    b = binding(p, ["k"], 2050)
    with SourceReader.open(b) as r:
        rows = r.read_batch(2050)
        assert [a["record_index"] for a in r.anchors] == [1, 1025, 2049]
        anchor = r.anchors[-1]
    with SourceReader.open(b, anchor) as r:
        assert r.read_batch(2) == rows[-2:]


@pytest.mark.parametrize("packages", [1, 4, 16])
def test_f02_materialize_once(tmp_path, monkeypatch, packages):
    p = tmp_path / "one.parquet"
    n = 16384
    pq.write_table(pa.table({"i": range(n), "unused": range(n)}), p)
    b = binding(p, ["i", "unused"], n)
    real = readers._materialize
    counts = []

    def measure(block, names, *args):
        counts.append(block.num_rows)
        assert block.schema.names == ["i"]
        yield from real(block, names, *args)

    monkeypatch.setattr(readers, "_materialize", measure)
    with SourceReader.open(b, projection=["i"], batch_size=3000) as r:
        rows = [row for _ in range(packages) for row in r.read_batch(n // packages)]
        assert r.eof and r.cursor["row_group"] == 1 and r.cursor["row_in_group"] == 0
    assert sum(counts) == n
    assert all(
        (row.pos.record_index, row.row_group, row.row_in_group, row.values) == (i + 1, 0, i, {"i": i})
        for i, row in enumerate(rows)
    )
    counts.clear()
    with SourceReader.open(b, {"record_index": 12001}, ["i"], batch_size=2048) as r:
        assert r.read_batch(n) == rows[12000:]
    assert sum(counts) == n - 12000


def test_f02_projection_zero_and_resume(tmp_path):
    path = tmp_path / "t.parquet"
    table = pa.table(
        {
            "a.b": [1, 2, 3],
            "a": [{"b": 9, "other": "x"}] * 3,
            "t": pa.array([-1, 1, None], type=pa.timestamp("ns", "UTC")),
            "m": pa.array([[("a", 1), ("a", 2)], [], None], type=pa.map_(pa.string(), pa.int64())),
        }
    )
    pq.write_table(table, path, row_group_size=2)
    b = binding(path, table.schema.names, 3)
    with SourceReader.open(b, projection=[]) as r:
        assert [x.values for x in r.read_batch(3)] == [{}, {}, {}]
    with SourceReader.open(b, projection=["a.b", "a", "t", "m"]) as r:
        first, second = r.read_batch(2)
        assert first.values["a.b"] == 1 and first.values["a"] == {"b": 9, "other": "x"}
        assert first.values["t"] == ArrowTime("timestamp", -1, "ns", "UTC")
        assert isinstance(first.values["m"], MapEntries) and len(first.values["m"]) == 2
        cursor = r.cursor
        assert (cursor["row_group"], cursor["row_in_group"]) == (1, 0)
        last = r.read_batch(1)
    with SourceReader.open(b, cursor) as r:
        assert r.read_batch(4) == last
    with pytest.raises(SourceError):
        SourceReader.open(b | {"expected_rows": 4})
    with SourceReader.open(b | {"expected_rows": None}, projection=["a.b"]) as r:
        assert r.read_batch(1)[0].values == {"a.b": 1}


def field(kind="string", **kw):
    return dict(source="v", path=["items"], type=kind, nullable=True, write=True, storage="preserve") | kw


def transform(fields, key=None, *, pg=True, derived=(), funcs=None, run_id=None, nulls=("", "\\N")):
    return Transform(
        dict(
            fields=fields,
            id_rule=key or {"mode": "generated"},
            derived=derived,
            policies={"null_tokens": nulls},
            target_identity={"backend": "postgresql" if pg else "mongodb"},
        ),
        funcs or {},
        run_id,
    )


def row(value, i=1, **kwargs):
    return SourceRow(SourcePos("part-00001", i), dict(v=value, **kwargs))


def test_f03_scalars_and_keys():
    f = transform(
        [
            field("float64", truncate_places=2),
            field("string", path=["a.b"]),
            field("boolean", source="flag", path=["a", "b"]),
        ],
        dict(mode="source", type="string", source="id"),
    )
    x = f(row("-1.239", id="001", flag="TrUe"))
    assert x.document == {"_id": "001", "items": -1.23, "a.b": "-1.239", "a": {"b": True}, "run_id": None}
    zero = f(row("-0.001", id="001", flag="0")).document["items"]
    assert zero == 0.0 and math.copysign(1, zero) == 1
    assert f(row(" \u00a0\\N ", id="001", flag="0")).document["items"] is None
    assert f(row("0", id=" ", flag="false")).error.path == ("_id",)
    assert f(row("NaN", id="z", flag="false")).error
    assert f(row("0", id="z", flag=2)).error.path == ("a", "b")
    integer = transform([], dict(mode="source", source="v", type="integer"))
    for raw in (True, 1 << 63, "-9223372036854775809", "1.1"):
        assert integer(row(raw)).error
    assert integer(row("-9223372036854775808")).document["_id"] == -(1 << 63)
    assert transform([field()], nulls=())(row("")).document["items"] == ""
    python = transform(
        [], dict(mode="python", type="integer", function="f", inputs=["v"]), funcs={"f": lambda v: v}
    )
    assert python(row(8)).document["_id"] == 8
    assert python(row("8")).error


def test_f03_single_molecule_parse(monkeypatch):
    calls = []
    real = Chem.MolFromSmiles

    def parse(s):
        calls.append(s)
        return real(s)

    monkeypatch.setattr(Chem, "MolFromSmiles", parse)
    f = transform(
        [],
        dict(mode="smiles", source="v"),
        derived=[
            field("boolean" if k == "is_flat" else "string", path=[k], molecule=k)
            for k in ("SMILES", "flat_smiles", "is_flat")
        ],
    )
    a, b = (f(row(s)).document for s in ("F[C@H](Cl)Br", "F[C@@H](Cl)Br"))
    assert len(calls) == 2 and a["_id"] != b["_id"] and len(a["_id"]) == 20
    assert a["flat_smiles"] == b["flat_smiles"] and not a["is_flat"]
    assert f(row("invalid")).error.code == "INVALID_SMILES"


def test_f04_uuid():
    run = "0" * 31 + "1"
    pos = row(None).pos
    expected = "ae34a6f3b4ad5a8a80ea6efb128eac8d"
    assert generated_key(run, pos) == expected
    assert (
        len(
            {
                expected,
                generated_key("2" * 32, pos),
                generated_key(run, ("other", 1)),
                generated_key(run, ("part-00001", 2)),
            }
        )
        == 4
    )
    f = transform([], run_id=run)
    for limit in (1, 3, 12):
        assert [f(row(None, i)).document["_id"] for i in range(1, limit + 1)][0] == expected


def nested(raw, kind="array<json>", pg=True, **kw):
    return transform([field(kind, **kw)], pg=pg)(row(raw))


def test_f05_dual_storage():
    raw = '[null,[],{"中":"a\\"b","b":[1.0000000000000000001,-0.0,1e-20]},[[[2],[]],[3]]]'
    kept = nested(raw).document["items"]
    items = nested(raw, storage="item_json_text").document["items"]
    assert items[2] == '{"b":[1.0000000000000000001,0,0.00000000000000000001],"中":"a\\"b"}'
    assert [json.loads(x, parse_float=Decimal) if x else None for x in items] == kept
    assert nested('[1,[2],"[2]"]').document["items"] == [1, [2], "[2]"]
    err = nested("[1,[2]]", storage="item_json_text").error
    assert (err.code, err.path) == ("ITEM_NOT_CONTAINER", ("items", 0))
    assert nested('["[1]","null",""]', "array<string>").document["items"] == ["[1]", "null", ""]
    assert nested("['NH2','OH']", "array<string>", list_literal=True).document["items"] == ["NH2", "OH"]
    assert nested("[__import__('os')]", "array<string>", list_literal=True).error
    assert nested("[[[1],[2,3]],[],[[4]]]", "array<array<array<int16>>>").document["items"][0][1] == [2, 3]


def test_f06_member_checks():
    raw = '[{"atoms":[{"xy":[0,1]},{"xy":[1,"bad"]}]}]'
    m = [dict(path="$/[]/atoms/[]/xy/[]", type="int16", nullable=False)]
    assert nested(raw, members=m).error.path == ("items", 0, "atoms", 1, "xy", 1)
    assert nested('[{"z":1,"z":2}]').error.path == ("items", 0, "z")
    assert nested("[1,null,2]", "array<int8>").document["items"] == [1, None, 2]
    assert nested("[1,null,2]", "array<int8>", members=[dict(path="$/[]", nullable=False)]).error.path == (
        "items",
        1,
    )
    assert nested('[{"x":1.0000000000000000001}]', pg=False).error.path == ("items", 0, "x")
    assert nested("[1,NaN]").error.path == ("items", 1)
    assert nested("[1,1e999999]").error.path == ("items", 1)
    wide = str(2**127)
    assert nested(f"[1,{wide}]", "array<int64>").error.path == ("items", 1)
    assert nested(f"[1,{wide}]", "array<string>").document["items"] == ["1", wide]
    deep = "[" * 35 + "1" + "]" * 35
    assert nested(deep).document["items"] == json.loads(deep)
    entries = MapEntries([("x", 1), ("x", 2)])
    assert nested(entries, "map").error.code == "DUPLICATE_KEY"
    assert nested(MapEntries([(2, 1)]), "map").error.code == "INVALID_KEY"
    assert nested(MapEntries([("x", 2)]), "map").document["items"] == {"x": 2}
    for policy in ("omit", "null", "error"):
        result = nested('[{},{"x":null}]', members=[dict(path="$/[]/x", missing=policy)])
        if policy == "error":
            assert result.error.path == ("items", 0, "x")
        else:
            assert result.document["items"] == [{} if policy == "omit" else {"x": None}, {"x": None}]
    special = {"[]": "1", "a/b": "2", "~": "3", "a.b": 4, "a": {"b": 5}}
    rules = [dict(path="$/" + k, type="int16") for k in ("~2]", "a~1b", "~0")]
    assert nested(special, "object", members=rules).document["items"] == {
        "[]": 1,
        "a/b": 2,
        "~": 3,
        "a.b": 4,
        "a": {"b": 5},
    }


@pytest.mark.parametrize(
    "text",
    [
        "2026-12-11T09:02:03.123456789+08:00",
        "2026-12-11 01:02:03.123456789",
        "2026-12-11T01:02:03.123456789Z",
    ],
)
def test_f07_offsets(text):
    assert convert_time(text, "datetime", False) == datetime(2026, 12, 11, 1, 2, 3, 123000, timezone.utc)
    assert convert_time(text, "timestamptz", True) == datetime(2026, 12, 11, 1, 2, 3, 123456, timezone.utc)


@pytest.mark.parametrize(
    "raw",
    [
        "2023-02-29T00:00:00",
        "2020-01-01",
        "12:00:00",
        "null",
        "2019-01-01T00:00:60",
        "2019-01-01T00:00:00+01:60",
        "2019-01-01T00:00:00.1234567890",
        "NaT",
        1234,
    ],
)
def test_f07_invalid(raw):
    assert nested(raw, "datetime", pg=False).error.path == ("items",)


def test_f07_f08_precision():
    for raw in ("1969-12-31T23:59:59.999999999Z", ArrowTime("timestamp", -1, "ns", "UTC")):
        assert convert_time(raw, "datetime", False).microsecond == 999000
        assert convert_time(raw, "timestamptz", True) == datetime(
            1969, 12, 31, 23, 59, 59, 999999, timezone.utc
        )
        with pytest.raises(ValueError):
            convert_time(raw, "timestamp", True)
        assert convert_time(raw, "timestamp", True, "utc_naive") == datetime(1969, 12, 31, 23, 59, 59, 999999)
    assert convert_time("2024-02-29", "date", True) == date(2024, 2, 29)
    assert convert_time("23:59:59.999999999", "time", True) == time(23, 59, 59, 999999)
    assert convert_time("2024-02-29", "date", False, "utc_midnight") == datetime(
        2024, 2, 29, tzinfo=timezone.utc
    )
    assert convert_time(ArrowTime("time", 1001, "ns"), "time", True) == time(0, 0, 0, 1)
    assert convert_time(ArrowTime("date", 1, "d"), "date", True) == date(1970, 1, 2)
    for bad, kind in (
        ("2023-02-29", "date"),
        ("12:34", "time"),
        ("12:00:00+01:00", "time"),
        ("2026-01-01T00:00:00", "date"),
    ):
        with pytest.raises(ValueError):
            convert_time(bad, kind, True)


def test_f08_intervals():
    assert interval("P1Y2M3DT4H5M6.123456789S") == (14, 3, 14706123456)
    assert interval("P1M") != interval("P30D") and interval("P1D") != interval("PT24H")
    assert interval("-P2W") == (0, -14, 0)
    assert interval("-PT0.000001001S") == (0, 0, -1)
    assert interval(ArrowTime("duration", -1, "ns")) == (0, 0, 0)
    assert interval(dict(months=1, days=-4, nanoseconds=-1001)) == (1, -4, -1)
    for bad in ("PT", "P", "P1DT", "P1W2D", "P0.5M", "P1H", "P1D1Y", "P2147483648D", "PT999999999999999H"):
        with pytest.raises(ValueError):
            interval(bad)


def test_f09_boundaries(tmp_path):
    p = tmp_path / "data.csv"
    for data, n, ok in (
        ("a,b\n", 0, True),
        ("a,b\n1,x\n", 0, False),
        ("a,b\n", 1, False),
        ('a,b\n1,"x', 1, False),
        ("a,b\n1,2\n2,3", 1, False),
    ):
        p.write_text(data)
        with SourceReader.open(binding(p, ["a", "b"], n)) as r:
            if ok:
                assert r.read_batch(10) == [] and r.eof
            else:
                with pytest.raises(SourceError):
                    r.read_batch(2)
    p.write_text("id,v\n1,abc\n2\n3,k,extra\n4,z\n")
    with SourceReader.open(binding(p, ["id", "v"], 4)) as r:
        data = r.read_batch(4)
        assert data[1].raw_fields == ("2",)
        p.write_text("id,v\n")
        with pytest.raises(SourceError, match="SOURCE_CHANGED"):
            r.read_batch(1)
    f = transform([field()])
    valid, err = prefix(map(f, data), "stop")
    assert len(valid) == 1 and err.source.pos.record_index == 2
    all_rows, err = prefix(map(f, data), "quarantine")
    assert len(all_rows) == 4 and err is None and sum(x.error is not None for x in all_rows) == 2
    pq.write_table(pa.table({"id": pa.array([], type=pa.int64())}), p.with_suffix(".parquet"))
    with SourceReader.open(binding(p.with_suffix(".parquet"), ["id"], 0)) as r:
        assert not r.read_batch(1) and r.eof


def test_f09_rejected_limit():
    s = State(Counts(10), max_rejected=1).start("start", 0, "w")
    s = s.admit(1, "w", 2).settle(2, "w", inserted=1, transform_rejected=1)
    assert s.boundary(3, "w", published=True).remaining() == 8
    s = s.admit(3, "w", 3).settle(4, "w", conflict=1, write_rejected=1, skipped=1)
    assert s.counts.rejected == 3 and s.counts.read == 5
    assert s.remaining() == 0
    assert s.boundary(5, "w", published=True).reason == "REJECT_LIMIT"


def test_f10_budget_progress():
    s = State(Counts(1100)).start("start", 0, "w")
    assert s.budget == s.remaining() == 1000
    s = s.admit(1, "w", 500).settle(2, "w", inserted=500)
    assert s.start("start", 0, "w").remaining() == 500
    with pytest.raises(ValueError):
        s.admit(3, "w", 501)
    s = s.admit(3, "w", 500).settle(4, "w", inserted=500)
    s = s.boundary(5, "w", published=True)
    assert s.status == Status.PAUSED and s.reason == "LIMIT"
    assert s.start("start", 0, "w") == s
    s = s.start("another", 6, "v", 100)
    s = s.admit(7, "v", 100).settle(8, "v", skipped=100)
    assert s.boundary(9, "v", published=True, eof=True).status == Status.COMPLETED
    assert State(Counts(2000)).start("all", 0, "w", None).remaining() == 2000
    for bad in (False, True, 0, 1.1, -1):
        with pytest.raises(ValueError):
            State(Counts(10)).start("bad", 0, "w", bad)


def test_f10_backoff():
    s = State(Counts(2000)).start("start", 0, "w")
    now = 10
    for delay in (5, 15, 30, 60, 120):
        s = s.fail(s.revision, "w", "TRANSIENT", now=now)
        assert s.retry_at == now + delay and s.status == Status.RETRY_WAIT
        assert s.start("start", 0, "w") == s
        with pytest.raises(ValueError):
            s.wake(s.revision, "w", now=s.retry_at - 1)
        now = s.retry_at
        s = s.wake(s.revision, "w", now=now)
    assert s.fail(s.revision, "w", "TRANSIENT", now=now).reason == "RETRY_EXHAUSTED"
    progressed = s.admit(s.revision, "w", 2)
    progressed = progressed.settle(progressed.revision, "w", inserted=2)
    assert progressed.retries == 5 and progressed.consecutive == 0 and progressed.remaining() == 998
    retry = progressed.fail(progressed.revision, "w", "TRANSIENT", now=now)
    assert retry.retry_at == now + 5
    requested = retry.pause(retry.revision)
    assert requested.status == Status.RETRY_WAIT and requested.pause_requested
    assert requested.owner_id == "w" and requested.retry_at == retry.retry_at
    assert requested.boundary(requested.revision, "w", published=True) == requested
    with pytest.raises(ValueError):
        requested.wake(retry.revision, "w", now=now)
    with pytest.raises(ValueError):
        requested.wake(requested.revision, "other", now=now)
    awake = requested.wake(requested.revision, "w", now=now)
    assert awake.status == Status.RUNNING and awake.owner_id == "w" and awake.pause_requested
    assert awake.retry_at is None and awake.remaining() == 0
    assert (awake.retries, awake.consecutive) == (retry.retries, retry.consecutive)
    assert awake.boundary(awake.revision, "w", published=False) == awake
    paused = awake.boundary(awake.revision, "w", published=True)
    assert (paused.status, paused.reason, paused.owner_id) == (Status.PAUSED, "USER", None)
    assert s.settle(s.revision, "w", part_finished=True).consecutive == 0


def test_f11_races_and_conservation():
    a = State(Counts(10)).start("x", 0, "job")
    assert a.start("x", 0, "job") == a
    for req, rev in (("y", 0), ("y", 1)):
        with pytest.raises(ValueError):
            a.start(req, rev, "other")
    with pytest.raises(ValueError):
        a.admit(1, "other", 2)
    s = a.admit(1, "job", 5)
    paused = s.pause(s.revision)
    with pytest.raises(ValueError):
        paused.settle(s.revision, "job", inserted=5)
    unknown = paused.fail(paused.revision, "job", "WRITE_OUTCOME_UNKNOWN", now=2)
    assert unknown.status == Status.NEEDS_REVIEW and unknown.pause(unknown.revision) == unknown
    resumed = unknown.start("again", unknown.revision, "other", 1)
    assert resumed.verify_pending and not resumed.remaining()
    with pytest.raises(ValueError):
        resumed.admit(resumed.revision, "other", 1)
    s = paused.settle(paused.revision, "job", inserted=1, skipped=1, conflict=1)
    assert s.counts.read == 3 and s.counts.rows_extracted == 5 and s.counts.unread_records == 5
    assert s.counts.unsettled == 7 and s.boundary(s.revision, "job", published=True) == s
    s = s.settle(s.revision, "job", write_rejected=1, transform_rejected=1)
    assert s.boundary(s.revision, "job", published=False) == s
    assert s.boundary(s.revision, "job", published=True).reason == "USER"
    assert outstanding([3, 4, 5], [2, 3], [4]) == {2, 3, 5}
    with pytest.raises(ValueError):
        Counts(2, inserted=1, pending_rows=2)
    failed = a.fail(1, "job", "AUTH", now=1)
    assert failed.status == Status.FAILED and failed.start("new", 2, "j").status == Status.RUNNING
    done = State(Counts(0)).start("empty", 0, "w").boundary(1, "w", published=True, eof=True)
    with pytest.raises(ValueError):
        done.start("new", done.revision, "other")


class Controlled(IngestionService):
    def _adapter(self, target):
        return self

    def inspect(self, target, conn):
        return Snapshot(target, "fixture")


@pytest.fixture
def preview_case(tmp_path):
    paths = []
    db = tmp_path / "metadata.duckdb"
    for n in (0, 1):
        p = tmp_path / f"part{n}.csv"
        with p.open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["a.b", "v", "items"])
            for j in range(4):
                w.writerow(
                    [
                        str(n * 10 + j).zfill(4),
                        str(j),
                        '[{"n":170141183460469231731687303715884105728,"z":1.0000000000000000001}]',
                    ]
                )
        paths.append(str(p))
    result = run_probe(paths, tmp_path / "out", catalog=str(db), dataset_name="ui")
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    return svc, result


def test_f04_f12_preview_service(preview_case, tmp_path):
    svc, result = preview_case
    draft = svc.build_draft(svc.inspect_probe(result), Target.postgres("db", "public", "t"))
    draft.id_rule = dict(mode="generated")
    draft.fields[1]["write"] = False
    draft.fields[2].update(type="array<object>", storage="item_json_text")
    draft.derived = [dict(function="calc", inputs=["v"], type="int32", nullable=False, path=["a", "b"])]
    draft.functions = "def calc(v): return int(v)+10"
    positions = [("part-00002", 2), ("part-00001", 1)]
    p = svc.preview_draft(draft, positions=positions)
    assert [r.source.pos for r in p.rows] == positions
    assert p.rows[0].document["a"]["b"] == 11 and p.rows[0].document["_id"] == "<generated-v1>"
    assert p.physical_types["items"] == "TEXT[]" and p.physical_types["a"] == "JSONB"
    assert p.rows[0].document["a.b"] == "0011"
    assert "1.0000000000000000001" in p.rows[0].document["items"][0]
    assert not svc.list_runs().items
    conn = Connection.direct("fake")
    review = svc.check_target(draft, connection=conn)
    plan = svc.approve_plan(
        draft, connection=conn, review_id=review.review_id, reviewer="review", request_id="approve"
    )
    run = svc.create_run(plan.plan_id, request_id="create")
    draft.functions = "def calc(v): return 0"
    raw = IngestionService(control=svc._store.control, work_root=tmp_path)
    before = raw.get_run(run.run_id)
    a = raw.preview(run.run_id, positions=positions)
    assert a == raw.preview(run.run_id, positions=positions)
    assert a.rows[0].document == p.rows[0].document | {
        "_id": generated_key(run.run_id, positions[0]),
        "run_id": run.run_id,
    }
    assert raw.get_run(run.run_id) == before


def test_f12_panel_actions(preview_case, tmp_path):
    svc, result = preview_case
    box = notebook_ui(svc, probe_result=result)
    p = box.panel
    assert not p.draft and not p.secret.value
    p.backend.value = "postgresql"
    p.name.value = "records"
    p.database.value = "db"
    p.secret.value = "credential-never-echo"
    p.reviewer.value = "r"
    p.load.click()
    assert p.draft.fields[0]["path"] == ["a.b"]
    p.search.value = "items"
    assert len(p.selection.options) == 1
    p.selection.value = (2,)
    p.storage.value = "item_json_text"
    p.apply_storage.click()
    assert p.draft.fields[2]["storage"] == "item_json_text"
    p.search.value = ""
    p.selection.value = (0, 1)
    original = p.draft
    p.parent.value = '["items"]'
    p.move.click()
    assert p.draft is original
    p.parent.value = '["obj"]'
    p.move.click()
    assert [f["path"] for f in p.draft.fields[:2]] == [["obj", "a.b"], ["obj", "v"]]
    p.selection.value = (1,)
    p.skip.click()
    assert not p.draft.fields[1]["write"]
    p.selection.value = (1,)
    p.write.click()
    assert p.draft.fields[1]["write"]
    p.preview.click()
    assert (
        "预计写入" in p.output.value
        and str(2**127) in p.output.value
        and "1.0000000000000000001" in p.output.value
    )
    p.check.click()
    assert not p.approve.disabled and "ordered_actions" in p.output.value
    p.name.value = "other"
    assert not p.review and p.approve.disabled
    p.check.click()
    p.approve.click()
    assert p.plan and not svc.list_runs().items
    p.create.click()
    assert svc.get_run(p.run_id.value).status == Status.PREPARED
    p.reopen.click()
    assert "预计写入" in p.output.value
    assert p.secret.value not in p.output.value
    new = notebook_ui(svc, probe_result=result).panel
    assert not p.active and not p.listeners
    p.observation.value = "not active"
    assert p.draft
    new.input.value = "another"
    assert not new.draft


def test_f12_stale_and_sample(preview_case, tmp_path):
    svc, full = preview_case
    result = run_probe(
        [f["path"] for f in full["input_binding"]],
        tmp_path / "out",
        dataset_name="sample",
        mode="sample",
        sample_percent=100,
        catalog=str(tmp_path / "metadata.duckdb"),
    )
    p = notebook_ui(svc, probe_result=result, connection=Connection.alias("test")).panel
    p.connection_mode.value = "direct"
    p.name.value = "n"
    p.database.value = "db"
    p.load.click()
    assert "Sample" in p.summary.value
    p.preview.click()
    assert "预计写入" in p.output.value
    p.check.click()
    assert p.approve.disabled

    async def race():
        results = []
        p._dispatch(p.preview, lambda: "stale", results.append)
        p.backend.value = "postgresql"
        await asyncio.gather(*[t for t in asyncio.all_tasks() if t is not asyncio.current_task()])
        assert not results and not p.preview.disabled

    asyncio.run(race())
    p.observation.value = full["observation_id"]
    assert not p.draft and not p.output.value


def test_f01_bounded_records_restore_field_limit(tmp_path):
    p = tmp_path / "p.csv"
    p.write_text('k\n"a\nb\nc"\n')
    old = csv.field_size_limit()
    with SourceReader.open(
        binding(p, ["k"], 1) | {"csv_max_record_chars": 5, "csv_max_field_chars": 100}
    ) as r:
        with pytest.raises(SourceError):
            r.read_batch(3)
    assert csv.field_size_limit() == old


def test_f10_ownership_recovery():
    s = State(Counts(2000)).start("start", 0, "old")
    s = s.admit(1, "old", 700).settle(2, "old", inserted=700)
    waiting = s.fail(3, "old", "TRANSIENT", now=100)
    owned = waiting.reclaim("start", 4, "old", "new")
    assert owned.retry_at == 105 and owned.end_record == 1000 and owned.consecutive == 1
    with pytest.raises(ValueError):
        owned.wake(5, "old", now=105)
    assert owned.wake(5, "new", now=105).remaining() == 300


def test_f12_preview_rejects_invalid_inputs(preview_case):
    svc, result = preview_case
    draft = svc.build_draft(svc.inspect_probe(result), Target.mongo("db", "records"))
    draft.id_rule = {"mode": "generated"}
    for pos in [[("other", 1)], [("part-00001", 0)], [("part-00001", 10)], [("part-00001", 1)] * 2]:
        with pytest.raises(ValueError):
            svc.preview_draft(draft, positions=pos)
    draft.fields[2]["members"] = [{"path": "$/[]/n", "type": "int64"}]
    assert svc.preview_draft(draft, limit=1).rows[0].error.path == ("items", 0, "n")
    draft.fields[2]["members"] *= 2
    assert not svc.validate_draft(draft).valid


def test_f08_nested_temporal_policy():
    d = "2020-01-01T00:00:00.000000001+08:00"
    assert nested([d], "array<timestamp>").error.path == ("items", 0)
    assert nested([d], "array<timestamp>", time_policy="utc_naive").document["items"] == [
        datetime(2019, 12, 31, 16)
    ]
    assert (
        nested(["2020-01-01"], "array<date>", pg=False, time_policy="utc_midnight")
        .document["items"][0]
        .tzinfo
        == timezone.utc
    )
    assert nested([[d]], "array<array<timestamp>>", time_policy="utc_naive").error.path == ("items", 0, 0)


@pytest.mark.parametrize(
    "pg,kind,policy,value,expected,invalid,code",
    [
        (True, "array<timestamp>", "utc_naive", "2024-11-01T12:00:00+03:00",
         datetime(2024, 11, 1, 9), "not-a-timestamp", "INVALID_TIMESTAMP"),
        (False, "array<date>", "utc_midnight", "2024-11-01",
         datetime(2024, 11, 1, tzinfo=timezone.utc), "2024-13-01", "INVALID_DATE"),
    ],
    ids=["postgresql-timestamp", "mongodb-date"],
)
def test_f08_member_inherits_parent_time_policy(pg, kind, policy, value, expected, invalid, code):
    members = [{"path": "$/[]", "nullable": False}]
    convert = transform([field(kind, time_policy=policy, members=members)], pg=pg)
    for raw in (json.dumps([value]), [value]):
        result = convert(row(raw))
        assert not result.error
        assert result.document["items"] == [expected]
    for raw in (json.dumps([invalid]), [invalid]):
        result = convert(row(raw))
        assert (result.error.code, result.error.path) == (code, ("items", 0))
    for raw in (json.dumps([value, None]), [value, None]):
        result = convert(row(raw))
        assert (result.error.code, result.error.path) == ("NULL", ("items", 1))


def test_f08_member_time_policy_override():
    pg_rule = field(
        "array<timestamp>",
        members=[{"path": "$/[]", "type": "timestamp", "time_policy": "utc_naive"}],
    )
    for raw in (json.dumps(["2024-11-01T12:00:00+03:00"]), ["2024-11-01T12:00:00+03:00"]):
        result = transform([pg_rule])(row(raw))
        assert not result.error
        assert result.document["items"] == [datetime(2024, 11, 1, 9)]
    for raw in (json.dumps(["bad"]), ["bad"]):
        result = transform([pg_rule])(row(raw))
        assert (result.error.code, result.error.path) == ("INVALID_TIMESTAMP", ("items", 0))
    pg_null = field(
        "array<timestamp>",
        time_policy="utc_naive",
        members=[{"path": "$/[]", "type": "timestamp", "time_policy": None}],
    )
    for raw in (json.dumps(["2024-11-01T12:00:00+03:00"]), ["2024-11-01T12:00:00+03:00"]):
        result = transform([pg_null])(row(raw))
        assert (result.error.code, result.error.path) == ("INVALID_TIMESTAMP", ("items", 0))
    mongo_rule = field(
        "array<datetime>",
        members=[{"path": "$/[]", "type": "date", "time_policy": "utc_midnight"}],
    )
    for raw in (json.dumps(["2024-11-01"]), ["2024-11-01"]):
        result = transform([mongo_rule], pg=False)(row(raw))
        assert not result.error
        assert result.document["items"] == [datetime(2024, 11, 1, tzinfo=timezone.utc)]
    for raw in (json.dumps(["2024-13-01"]), ["2024-13-01"]):
        result = transform([mongo_rule], pg=False)(row(raw))
        assert (result.error.code, result.error.path) == ("INVALID_DATE", ("items", 0))


def test_f08_member_time_policy_validation(preview_case):
    service, report = preview_case
    draft = service.build_draft(service.inspect_probe(report), Target.postgres("db", "public", "t"))
    draft.id_rule = {"mode": "generated"}
    item = draft.fields[2]
    item.update(
        type="array<timestamp>",
        time_policy="utc_naive",
        members=[{"path": "$/[]", "type": "timestamp", "time_policy": "utc_naive"}],
    )
    assert service.validate_draft(draft).valid
    item["members"] = [{"path": "$/[]", "type": "timestamp", "time_policy": "utc_midnight"}]
    assert service.validate_draft(draft).errors == ("Invalid time_policy for target and field type",)
    with pytest.raises(ValueError, match="Invalid time_policy"):
        service.preview_draft(draft)
    draft = service.build_draft(service.inspect_probe(report), Target.mongo("db", "records"))
    draft.id_rule = {"mode": "generated"}
    draft.fields[2].update(
        type="array<date>",
        time_policy="utc_midnight",
        members=[{"path": "$/[]", "type": "date", "time_policy": "utc_midnight"}],
    )
    assert service.validate_draft(draft).valid


def test_f08_effective_type_policy_resolution():
    from ingestion.nested import child_type_policy, effective_type_policy

    assert effective_type_policy({}, "date", "utc_midnight") == ("date", "utc_midnight")
    assert effective_type_policy({"type": "date"}, "date", "utc_midnight") == ("date", "utc_midnight")
    assert effective_type_policy({"type": "datetime"}, "date", "utc_midnight") == ("datetime", None)
    assert effective_type_policy({"type": "date", "time_policy": None}, "date", "utc_midnight") == ("date", None)
    assert effective_type_policy(
        {"type": "timestamp", "time_policy": "utc_naive"}, "timestamp", "utc_naive"
    ) == ("timestamp", "utc_naive")
    assert effective_type_policy({"type": "timestamp"}, "timestamp", "utc_naive") == ("timestamp", "utc_naive")
    assert child_type_policy("array<date>", "utc_midnight") == ("date", "utc_midnight")
    assert child_type_policy("array", None) == ("json", None)
    assert child_type_policy("object", None) == ("json", None)
    assert child_type_policy("map", None) == ("json", None)
    assert child_type_policy("json", None) == ("json", None)
    assert child_type_policy("date", "utc_midnight") == (None, None)


@pytest.mark.parametrize(
    "pg,kind,policy,members,values,expected,invalid,code",
    [
        (
            False, "array<date>", "utc_midnight",
            [{"path": "$/[]", "type": "datetime", "nullable": False}],
            ["2024-11-01T12:00:00Z", "2024-11-02T13:00:00Z"],
            [datetime(2024, 11, 1, 12, tzinfo=timezone.utc), datetime(2024, 11, 2, 13, tzinfo=timezone.utc)],
            ["2024-11-01T12:00:00Z", "bad"], "INVALID_DATETIME",
        ),
        (
            False, "array<date>", "utc_midnight",
            [{"path": "$/[]", "type": "date", "nullable": False}],
            ["2024-11-01", "2024-11-02"],
            [datetime(2024, 11, 1, tzinfo=timezone.utc), datetime(2024, 11, 2, tzinfo=timezone.utc)],
            ["2024-11-01", "2024-13-01"], "INVALID_DATE",
        ),
        (
            True, "array<timestamp>", "utc_naive",
            [{"path": "$/[]", "type": "timestamp", "nullable": False}],
            ["2024-11-01T12:00:00Z", "2024-11-02T13:00:00+03:00"],
            [datetime(2024, 11, 1, 12), datetime(2024, 11, 2, 10)],
            ["2024-11-01T12:00:00Z", "not-a-timestamp"], "INVALID_TIMESTAMP",
        ),
    ],
    ids=["mongodb-type-change", "mongodb-same-type", "postgresql-utc-naive"],
)
def test_f08_member_declared_type_resolution(pg, kind, policy, members, values, expected, invalid, code):
    convert = transform([field(kind, time_policy=policy, members=members)], pg=pg)
    for raw in (json.dumps(values), values):
        result = convert(row(raw))
        assert not result.error
        assert result.document["items"] == expected
    for raw in (json.dumps(invalid), invalid):
        result = convert(row(raw))
        assert (result.error.code, result.error.path) == (code, ("items", 1))
    for raw in (json.dumps([values[0], None]), [values[0], None]):
        result = convert(row(raw))
        assert (result.error.code, result.error.path) == ("NULL", ("items", 1))


def test_f08_member_policy_override_null_and_nesting():
    pg_inherit = field(
        "array<timestamp>", time_policy="utc_naive", members=[{"path": "$/[]", "type": "timestamp"}]
    )
    pg_null = field(
        "array<timestamp>",
        time_policy="utc_naive",
        members=[{"path": "$/[]", "type": "timestamp", "time_policy": None}],
    )
    for raw in (json.dumps(["2024-11-01T12:00:00+03:00"]), ["2024-11-01T12:00:00+03:00"]):
        result = transform([pg_inherit])(row(raw))
        assert not result.error and result.document["items"] == [datetime(2024, 11, 1, 9)]
        result = transform([pg_null])(row(raw))
        assert (result.error.code, result.error.path) == ("INVALID_TIMESTAMP", ("items", 0))
    mongo_inherit = field(
        "array<date>", time_policy="utc_midnight", members=[{"path": "$/[]", "type": "date"}]
    )
    mongo_null = field(
        "array<date>",
        time_policy="utc_midnight",
        members=[{"path": "$/[]", "type": "date", "time_policy": None}],
    )
    for raw in (json.dumps(["2024-11-01"]), ["2024-11-01"]):
        result = transform([mongo_inherit], pg=False)(row(raw))
        assert not result.error
        assert result.document["items"] == [datetime(2024, 11, 1, tzinfo=timezone.utc)]
        result = transform([mongo_null], pg=False)(row(raw))
        assert (result.error.code, result.error.path) == ("INVALID_DATE", ("items", 0))
    intermediate = field(
        "array<json>",
        members=[
            {"path": "$/[]", "type": "array<date>", "time_policy": "utc_midnight"},
            {"path": "$/[]/[]", "nullable": False},
        ],
    )
    for raw in (json.dumps([["2024-11-01"]]), [["2024-11-01"]]):
        result = transform([intermediate], pg=False)(row(raw))
        assert not result.error
        assert result.document["items"] == [[datetime(2024, 11, 1, tzinfo=timezone.utc)]]
    multi = field(
        "array<array<date>>",
        time_policy="utc_midnight",
        members=[{"path": "$/[]/[]", "type": "date", "nullable": False}],
    )
    for raw in (json.dumps([["2024-11-01"]]), [["2024-11-01"]]):
        result = transform([multi], pg=False)(row(raw))
        assert not result.error
        assert result.document["items"] == [[datetime(2024, 11, 1, tzinfo=timezone.utc)]]
    changed = field(
        "array<array<date>>",
        time_policy="utc_midnight",
        members=[
            {"path": "$/[]", "type": "array<datetime>", "nullable": False},
            {"path": "$/[]/[]", "nullable": False},
        ],
    )
    for raw in (json.dumps([["2024-11-01T12:00:00Z"]]), [["2024-11-01T12:00:00Z"]]):
        result = transform([changed], pg=False)(row(raw))
        assert not result.error
        assert result.document["items"] == [[datetime(2024, 11, 1, 12, tzinfo=timezone.utc)]]


def _temporal_input(tmp_path, fmt, values):
    path = tmp_path / f"temporal.{fmt}"
    if fmt == "csv":
        with path.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(["key", "v"])
            for index, value in enumerate(values, 1):
                writer.writerow([f"{index:04d}", json.dumps(value)])
    else:
        pq.write_table(
            pa.table({
                "key": [f"{index:04d}" for index in range(1, len(values) + 1)],
                "v": pa.array(values, type=pa.list_(pa.string())),
            }),
            path,
        )
    return path


def _temporal_draft(tmp_path, fmt, values, target, name):
    path = _temporal_input(tmp_path, fmt, values)
    db = tmp_path / "metadata.duckdb"
    result = run_probe([str(path)], tmp_path / name, catalog=str(db), dataset_name=name)
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    draft = svc.build_draft(svc.inspect_probe(result), target)
    draft.id_rule = {"mode": "source", "source": "key"}
    draft.on_invalid = "quarantine"
    for item in draft.fields:
        if item["source"] == "key":
            item.update(type="string", nullable=True)
    return svc, draft


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
@pytest.mark.parametrize(
    "backend,kind,policy,value,expected,invalid,code,physical",
    [
        ("postgresql", "array<timestamp>", "utc_naive", "2024-11-01T12:00:00+03:00",
         datetime(2024, 11, 1, 9), "not-a-timestamp", "INVALID_TIMESTAMP", "TIMESTAMP[]"),
        ("mongodb", "array<date>", "utc_midnight", "2024-11-01",
         datetime(2024, 11, 1, tzinfo=timezone.utc), "2024-13-01", "INVALID_DATE", "array<datetime>"),
    ],
    ids=["postgresql-timestamp", "mongodb-date"],
)
def test_f08_preview_service_member_time_policy(
    tmp_path, fmt, backend, kind, policy, value, expected, invalid, code, physical
):
    path = _temporal_input(tmp_path, fmt, [[value], [invalid]])
    db = tmp_path / "metadata.duckdb"
    result = run_probe([str(path)], tmp_path / "probe", catalog=str(db), dataset_name=f"temporal_{fmt}")
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    target = Target.postgres("db", "public", "t") if backend == "postgresql" else Target.mongo("db", "records")
    draft = svc.build_draft(svc.inspect_probe(result), target)
    draft.id_rule = {"mode": "source", "source": "key"}
    for item in draft.fields:
        if item["source"] == "key":
            item.update(type="string", nullable=True)
        else:
            item.update(
                type=kind,
                nullable=True,
                time_policy=policy,
                members=[{"path": "$/[]", "nullable": False}],
            )
    assert svc.validate_draft(draft).valid
    preview = svc.preview_draft(draft)
    assert preview.physical_types["v"] == physical
    assert preview.rows[0].document["v"] == [expected]
    assert (preview.rows[1].error.code, preview.rows[1].error.path) == (code, ("v", 0))
    conn = Connection.direct("fake")
    review = svc.check_target(draft, connection=conn)
    plan = svc.approve_plan(
        draft, connection=conn, review_id=review.review_id, reviewer="review", request_id=f"approve-{fmt}"
    )
    run = svc.create_run(plan.plan_id, request_id=f"create-{fmt}")
    approved = IngestionService(control=svc._store.control, work_root=tmp_path).preview(run.run_id)
    assert approved.rows[0].document == preview.rows[0].document | {"run_id": run.run_id}
    assert (approved.rows[1].error.code, approved.rows[1].error.path) == (code, ("v", 0))


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_f08_member_type_change_preview_and_approval(tmp_path, fmt):
    values = [
        ["2024-11-01T12:00:00Z"],
        ["2024-11-02T13:00:00Z"],
        ["2024-11-01T12:00:00Z", "2024-11-02T13:00:00Z", "bad"],
    ]
    svc, draft = _temporal_draft(
        tmp_path, fmt, values, Target.mongo("db", "records"), f"member_type_change_{fmt}"
    )
    item = next(f for f in draft.fields if f["source"] == "v")
    members = [{"path": "$/[]", "type": "datetime", "nullable": False}]
    item.update(type="array<date>", nullable=True, time_policy="utc_midnight", members=members)
    assert svc.validate_draft(draft).valid
    preview = svc.preview_draft(draft)
    assert preview.physical_types["v"] == "array<datetime>"
    assert preview.rows[0].document["v"] == [datetime(2024, 11, 1, 12, tzinfo=timezone.utc)]
    assert preview.rows[1].document["v"] == [datetime(2024, 11, 2, 13, tzinfo=timezone.utc)]
    assert (preview.rows[2].error.code, preview.rows[2].error.path) == ("INVALID_DATETIME", ("v", 2))
    conn = Connection.direct("fake")
    review = svc.check_target(draft, connection=conn)
    assert not review.blockers
    plan = svc.approve_plan(
        draft,
        connection=conn,
        review_id=review.review_id,
        reviewer="review",
        request_id=f"approve-member-type-{fmt}",
    )
    approved_field = next(f for f in plan.payload["fields"] if f["source"] == "v")
    assert approved_field["time_policy"] == "utc_midnight"
    assert approved_field["members"] == members
    assert "time_policy" not in approved_field["members"][0]
    run = svc.create_run(plan.plan_id, request_id=f"create-member-type-{fmt}")
    approved = IngestionService(control=svc._store.control, work_root=tmp_path).preview(run.run_id)
    assert approved.rows[0].document == preview.rows[0].document | {"run_id": run.run_id}
    assert approved.rows[1].document == preview.rows[1].document | {"run_id": run.run_id}
    assert (approved.rows[2].error.code, approved.rows[2].error.path) == ("INVALID_DATETIME", ("v", 2))


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_f08_member_same_type_restated_and_explicit_null(tmp_path, fmt):
    svc, draft = _temporal_draft(
        tmp_path,
        fmt,
        [["2024-11-01"], ["2024-11-02"]],
        Target.mongo("db", "records"),
        f"member_same_type_{fmt}",
    )
    item = next(f for f in draft.fields if f["source"] == "v")
    item.update(
        type="array<date>",
        nullable=True,
        time_policy="utc_midnight",
        members=[{"path": "$/[]", "nullable": False}],
    )
    assert svc.validate_draft(draft).valid
    item["members"] = [{"path": "$/[]", "type": "date", "nullable": False}]
    assert svc.validate_draft(draft).valid
    preview = svc.preview_draft(draft)
    assert preview.physical_types["v"] == "array<datetime>"
    assert [row.document["v"] for row in preview.rows] == [
        [datetime(2024, 11, 1, tzinfo=timezone.utc)],
        [datetime(2024, 11, 2, tzinfo=timezone.utc)],
    ]
    item["members"] = [{"path": "$/[]", "type": "date", "nullable": False, "time_policy": None}]
    assert svc.validate_draft(draft).errors == ("Explicit BSON conversion required",)
    with pytest.raises(ValueError, match="Explicit BSON"):
        svc.preview_draft(draft)
    conn = Connection.direct("fake")
    with pytest.raises(ValueError, match="Explicit BSON"):
        svc.check_target(draft, connection=conn)
    item["members"] = [{"path": "$/[]", "type": "datetime", "nullable": False, "time_policy": "utc_midnight"}]
    assert svc.validate_draft(draft).errors == ("Invalid time_policy for target and field type",)
    with pytest.raises(ValueError, match="Invalid time_policy"):
        svc.preview_draft(draft)
    with pytest.raises(ValueError, match="Invalid time_policy"):
        svc.check_target(draft, connection=conn)
    with pytest.raises(ValueError, match="Invalid time_policy"):
        svc.approve_plan(
            draft,
            connection=conn,
            review_id="invalid",
            reviewer="review",
            request_id=f"blocked-member-policy-{fmt}",
        )
    item["members"] = [{"path": "$/[]", "type": "datetime", "nullable": False}]
    assert svc.validate_draft(draft).valid


def test_f03_frozen_function_single_bind(preview_case, tmp_path):
    svc, r = preview_case
    d = svc.build_draft(svc.inspect_probe(r), Target.postgres("db", "schema", "t"))
    d.id_rule = {"mode": "python", "function": "pk", "inputs": ["a.b"]}
    marker = tmp_path / "bind"
    d.functions = f"from pathlib import Path\nPath({str(marker)!r}).touch(exist_ok=False)\ndef pk(v):return v"
    assert svc.preview_draft(d, limit=1).rows[0].document["_id"] == "0000"


def test_f02_f07_arrow_temporal_and_dependencies(tmp_path):
    table = pa.table(
        {
            "key": ["0001"],
            "m": ["input"],
            "skip": [8],
            "ns": pa.array([-1], type=pa.timestamp("ns", "UTC")),
            "clock": pa.array([1999], type=pa.time64("ns")),
            "span": pa.array([-1001], type=pa.duration("ns")),
            "day": pa.array([1], type=pa.date32()),
        }
    )
    path = tmp_path / "time.parquet"
    pq.write_table(table, path)
    rules = dict(
        id_rule=dict(mode="source", type="string", source="key"),
        target_identity=dict(backend="postgresql"),
        policies=dict(null_tokens=[]),
        fields=[
            field(kind, source=k, path=[k])
            for k, kind in [("clock", "time"), ("ns", "timestamptz"), ("span", "interval"), ("day", "date")]
        ]
        + [field(source=k, write=False) for k in ("skip", "key", "m")],
        derived=[dict(path=["derived"], type="string", nullable=False, function="fn", inputs=["m"])],
    )
    names = readers.projection(rules)
    assert names == set(table.column_names) - {"skip"}
    with SourceReader.open(binding(path, table.column_names, 1), projection=names) as reader:
        data = reader.read_batch(1)[0]
    result = Transform(rules, {"fn": str.upper})(data)
    assert result.document == {
        "_id": "0001",
        "run_id": None,
        "derived": "INPUT",
        "span": (0, 0, -1),
        "day": date(1970, 1, 2),
        "ns": datetime(1969, 12, 31, 23, 59, 59, 999999, timezone.utc),
        "clock": time(0, 0, 0, 1),
    }


def test_f05_f06_item_text_exact_and_preserve_failure():
    v = '[{"x":170141183460469231731687303715884105728,"low":1e-20,"k":"汉"}]'
    encoded = nested(v, pg=False, storage="item_json_text")
    assert encoded.document["items"] == [
        '{"k":"汉","low":0.00000000000000000001,"x":170141183460469231731687303715884105728}'
    ]
    assert nested(v, pg=False).error.path == ("items", 0, "x")
    assert nested('["[1]"]', storage="item_json_text").error.code == "ITEM_NOT_CONTAINER"
    assert nested('[{"n":true,"n":false}]', storage="item_json_text").error.code == "DUPLICATE_KEY"
    assert nested('["{\\"n\\":1}"]', "array<object>").document["items"] == [{"n": 1}]


def test_f11_no_duplicate_suppression():
    f = transform([field()], dict(mode="source", type="string", source="id"))
    data = [row(value, index, id="A") for index, value in enumerate(["1", "1", "9"], 1)]
    results, err = prefix(map(f, data), "quarantine")
    assert not err
    assert [(r.source.pos.record_index, r.document["items"]) for r in results] == [
        (1, "1"),
        (2, "1"),
        (3, "9"),
    ]


def test_f12_invalid_form_and_credential_isolation(preview_case, monkeypatch):
    svc, full = preview_case
    panel = notebook_ui(svc, probe_result=full, connection=Connection.direct("do-not-render")).panel
    panel.database.value = "db"
    panel.name.value = "name"
    panel.load.click()
    panel.key.value = "{"
    panel.check.click()
    assert panel.status.value and not panel.review and panel.approve.disabled
    panel.key.value = '{"mode":"generated"}'

    def fail(*args, **kw):
        raise ValueError("do-not-render")

    monkeypatch.setattr(svc, "check_target", fail)
    panel.check.click()
    assert not panel.check.disabled and "do-not-render" not in panel.status.value + panel.output.value


def test_f11_pause_before_transient_requires_publication():
    running = State(Counts(10)).start("start", 0, "owner")
    requested = running.pause(running.revision)
    waiting = requested.fail(requested.revision, "owner", "TRANSIENT", now=100)
    assert waiting.status == Status.RETRY_WAIT and waiting.owner_id == "owner"
    assert waiting.pause_requested and waiting.retry_at == 105
    awake = waiting.wake(waiting.revision, "owner", now=100)
    assert awake.retries == waiting.retries and awake.consecutive == waiting.consecutive
    assert awake.boundary(awake.revision, "owner", published=False) == awake
    with pytest.raises(ValueError):
        awake.admit(awake.revision, "owner", 1)
    done = awake.boundary(awake.revision, "owner", published=True)
    assert done.status == Status.PAUSED and done.reason == "USER" and done.owner_id is None


def test_f01_quote_none_escape_delimiter_and_backslash(tmp_path):
    path = tmp_path / "unquoted.csv"
    path.write_bytes(b"id,a\\,b\r\n1,a\\,b\r\n2,C:\\\\data\\\\x\r\n3,\"quoted\"")
    b = binding(path, ["id", "a,b"], 3, "\\")
    b["parser"]["quote"] = ""
    with SourceReader.open(b) as reader:
        first, = reader.read_batch(1)
        assert first.values == {"id": "1", "a,b": "a,b"}
        cursor = reader.cursor
        tail = reader.read_batch(2)
    assert [r.values["a,b"] for r in tail] == [r"C:\data\x", '"quoted"']
    assert not any(r.error for r in [first, *tail])
    with SourceReader.open(b, cursor) as reader:
        assert reader.read_batch(2) == tail


def test_f02_column_materialization_routes():
    # Fail if a plain column is indexed at all, even if it bypasses _arrow_value.
    calls = []

    class BulkOnly:
        def __init__(self, values):
            self.values = values
            self.type = values.type

        def to_pylist(self):
            calls.append(self.type)
            return self.values.to_pylist()

    arrays = {
        "i": BulkOnly(pa.array([1, None])),
        "text": BulkOnly(pa.array(["a", "b"])),
        "decimal": BulkOnly(pa.array([Decimal("1.2300"), None])),
        "lists": BulkOnly(pa.array([[[1, None], []], None])),
        "fixed": BulkOnly(pa.array([[1, 2], None], type=pa.list_(pa.int32(), 2))),
        "ts": pa.array([[[-1]], None], type=pa.large_list(pa.list_(pa.timestamp("ns", "UTC")))),
        "map": pa.array([[[("k", 1), ("k", 2)]], None], type=pa.list_(pa.map_(pa.string(), pa.int64()))),
        "obj": pa.array([[{"d": 1}], None], type=pa.list_(pa.struct([("d", pa.date32())]))),
        "clock": pa.array([1001, None], type=pa.time64("ns")),
        "span": pa.array([-1, None], type=pa.duration("ns")),
        "interval": pa.array([(1, 2, 3), None], type=pa.month_day_nano_interval()),
    }

    class Batch:
        num_rows = 2
        column = staticmethod(arrays.__getitem__)

    a, b = readers._materialize(Batch(), list(arrays))
    assert calls == [col.type for col in arrays.values() if isinstance(col, BulkOnly)]
    assert a["i"] == 1 and a["lists"] == [[1, None], []] and a["fixed"] == [1, 2]
    assert a["decimal"] == Decimal("1.2300")
    assert a["ts"] == [[ArrowTime("timestamp", -1, "ns", "UTC")]]
    assert isinstance(a["map"][0], MapEntries) and a["map"][0] == [("k", 1), ("k", 2)]
    assert a["obj"] == [{"d": ArrowTime("date", 1, "d")}]
    assert a["clock"] == ArrowTime("time", 1001, "ns")
    assert a["span"] == ArrowTime("duration", -1, "ns")
    assert a["interval"] == {"months": 1, "days": 2, "nanoseconds": 3}
    assert b == dict.fromkeys(arrays) | {"text": "b"}


def test_f12_switch_target_before_field_edit(preview_case):
    service, report = preview_case
    panel = notebook_ui(service, probe_result=report).panel
    panel.database.value = "sample"
    panel.name.value = "records"
    panel.load.click()
    assert panel.draft.target.backend == "mongodb"
    warnings = service.validate_draft(panel._snapshot()).warnings
    assert warnings and all(name in panel.summary.value for name in warnings)

    def edit(kind):
        panel.selection.value = (1,)
        panel.editor.value = json.dumps(panel.draft.fields[1] | {"type": kind})
        panel.save.click()

    for kind in ("date", "timestamp"):
        panel.backend.value = "postgresql"
        edit(kind)
        assert panel.draft.target == Target.postgres("sample", "public", "records")
        assert panel.draft.fields[1]["type"] == kind
        panel.backend.value = "mongodb"
        previous = panel.draft
        edit("date")
        assert panel.draft is previous and "BSON" in panel.status.value
        edit("datetime")
        assert panel.draft.target == Target.mongo("sample", "records")
        assert panel.draft.fields[1]["type"] == "datetime"


def test_f08_member_policy_without_type(preview_case):
    service, report = preview_case
    draft = service.build_draft(service.inspect_probe(report), Target.postgres("db", "public", "t"))
    draft.id_rule = {"mode": "generated"}
    draft.fields[2]["members"] = [{"path": "$/[]/time", "time_policy": "utc_naive"}]
    assert service.validate_draft(draft).errors == ("Member time_policy requires an explicit type",)
    with pytest.raises(ValueError, match="time_policy requires an explicit type"):
        service.preview_draft(draft)


def test_parquet_long_array_source_key_and_dirty_suffix(tmp_path):
    path = tmp_path / "arrays.parquet"
    values = [0, 1] * 1024
    table = pa.table({
        "key": ["001", "002", "001", "003"],
        "v": pa.array([values, values + [2], [None, 1], []], type=pa.list_(pa.int8())),
    })
    pq.write_table(table, path, row_group_size=3)
    convert = transform([field("array<boolean>")], dict(mode="source", type="string", source="key"),
                        pg=False, nulls=())
    with SourceReader.open(binding(path, ["key", "v"], 4), batch_size=3) as reader:
        rows = reader.read_batch(2) + reader.read_batch(2)
        assert reader.eof
    a, b, c, d = map(convert, rows)
    assert a.document["_id"] == c.document["_id"] == "001"
    assert len(a.document["items"]) == 2048
    assert all(v is bool(i % 2) for i, v in enumerate(a.document["items"]))
    assert type(a.source.values["v"][0]) is int
    assert (b.error.code, b.error.path) == ("INVALID_BOOLEAN", ("items", 2048))
    assert c.document["items"] == [None, True] and d.document["items"] == []


@pytest.mark.parametrize("pg", [False, True])
@pytest.mark.parametrize("kind,values", [
    ("boolean", [[True, None, " 0 ", 1], ["false", 1.0], [2], '[{"x":1,"x":2}]']),
    ("int64", [[-(2**63), 2**63 - 1, None], [0, 2**63], [True], ["01", "-1"]]),
    ("float64", [[-0.0, 0.1, Decimal("0.123456789012345678901")], [float("inf")],
                 [None, float("nan")], ["1e-999"]]),
    ("string", [["", "test", None, "a\0b"], [{"x": 1}], ["\ud800"]]),
])
def test_flat_array_matches_member_walker(pg, kind, values):
    # An explicit nullable member invokes the general visitor with the same leaf semantics.
    rule = field(f"array<{kind}>")
    fast = transform([rule], pg=pg)
    reference = transform([dict(rule, members=[{"path": "$/[]", "type": kind, "nullable": True}])], pg=pg)
    for value in values:
        expected, actual = reference(row(value)), fast(row(value))
        if expected.error:
            assert (actual.error.code, actual.error.path) == (expected.error.code, expected.error.path)
        else:
            assert not actual.error
            assert repr(actual.document) == repr(expected.document)


def test_array_member_policy_and_pg_interval_preserved():
    convert = transform([field("array<int32>", members=[{"path": "$/[]", "nullable": False}])])
    error = convert(row([1, None])).error
    assert (error.code, error.path) == ("NULL", ("items", 1))
    convert = transform([field("array<interval>")])
    assert convert(row(["P1D"])).document["items"] == [interval("P1D")]


def test_struct_projection_batches_and_precision(tmp_path, monkeypatch):
    plain = [[{"a.b": [1, None], "v": {"n": 5}}, None], [], None, [{"a.b": [], "v": None}]]
    path = tmp_path / "structs.parquet"
    pq.write_table(pa.table({"v": plain}), path, row_group_size=3)
    with monkeypatch.context() as patch:
        patch.setattr(readers, "_arrow_value", lambda *args: pytest.fail("scalar walk on plain STRUCT"))
        with SourceReader.open(binding(path, ["v"], len(plain)), batch_size=3) as reader:
            rows = reader.read_batch(1) + reader.read_batch(3)
            assert [r.values["v"] for r in rows] == plain
    special = pa.array([[{"t": -1, "m": [("same", 1), ("same", 2)]}]],
                       type=pa.list_(pa.struct([("t", pa.timestamp("ns", "UTC")),
                                               ("m", pa.map_(pa.string(), pa.int32()))])))
    batch = pa.record_batch([special], names=["v"])
    item = next(readers._materialize(batch, ["v"]))["v"][0]
    assert item["t"] == ArrowTime("timestamp", -1, "ns", "UTC")
    assert isinstance(item["m"], MapEntries) and item["m"] == [("same", 1), ("same", 2)]
    dup = pa.StructArray.from_arrays([pa.array([1]), pa.array([2])], names=["x", "x"])
    with pytest.raises(SourceError, match="Duplicate STRUCT"):
        next(readers._materialize(pa.record_batch([dup], names=["v"]), ["v"]))


def test_f02_materialize_keeps_projection_boundary():
    # A literal "a.b" column and a STRUCT "a" can coexist; requesting only the
    # literal must never emit the struct, even when the caller pre-set simple.
    batch = pa.record_batch([pa.array([1, 2]), pa.array([{"b": 9}, {"b": 8}])], names=["a.b", "a"])
    assert list(readers._materialize(batch, ["a.b"])) == [{"a.b": 1}, {"a.b": 2}]
    assert list(readers._materialize(batch, ["a.b"], True)) == [{"a.b": 1}, {"a.b": 2}]
    assert list(readers._materialize(batch, ["a"], True)) == [{"a": {"b": 9}}, {"a": {"b": 8}}]


@pytest.mark.parametrize("pg", [False, True])
def test_compiled_nested_matches_general_walker(pg):
    from ingestion import transform as tf
    from ingestion.models import FieldError
    from ingestion.nested import Fallback, compile_nested, convert_nested, member_tree

    rule = field("array<object>", members=[
        {"path": "$/[]/x", "type": "int32", "nullable": False},
        {"path": "$/[]/y", "type": "string", "missing": "null"},
        {"path": "$/[]/z", "type": "json"},
    ])
    leaf = lambda v, spec, where: tf.scalar(v, spec, where, pg)
    members = member_tree(rule["members"])
    compiled = compile_nested(rule, pg, tf._primitive)
    values = [
        [{"x": 1, "z": {"a": [1, Decimal("1.5")]}}, {"x": 2, "y": "s", "z": None}],
        [{"x": "3"}],
        [{"x": None}],
        [{"x": 1, "y": 2, "z": {"k": "中"}}],
        [{"x": 1, "z": {"bad": float("nan")}}],
        "not a list",
        None,
        [1],
    ]
    for value in values:
        try:
            expected = convert_nested(value, rule, pg, leaf, members)
        except FieldError as exc:
            expected = ("error", exc.code, exc.path)
        try:
            actual = compiled(value)
        except Fallback:
            try:
                actual = convert_nested(value, rule, pg, leaf, members)
            except FieldError as exc:
                actual = ("error", exc.code, exc.path)
        assert actual == expected


@pytest.mark.parametrize(
    "pg, rule_kwargs, values, expected_or_error",
    [
        (
            False,
            {"kind": "array<date>", "time_policy": "utc_midnight",
             "members": [{"path": "$/[]", "type": "datetime", "nullable": False}]},
            ["2024-11-01T12:00:00Z", "2024-11-02T13:00:00Z"],
            [datetime(2024, 11, 1, 12, tzinfo=timezone.utc), datetime(2024, 11, 2, 13, tzinfo=timezone.utc)],
        ),
        (
            False,
            {"kind": "array<date>", "time_policy": "utc_midnight",
             "members": [{"path": "$/[]", "type": "datetime", "nullable": False}]},
            ["2024-11-01T12:00:00Z", "bad"],
            ("error", "INVALID_DATETIME", ("items", 1)),
        ),
        (
            False,
            {"kind": "array<date>", "time_policy": "utc_midnight",
             "members": [{"path": "$/[]", "type": "date", "nullable": False}]},
            ["2024-11-01", "2024-11-02"],
            [datetime(2024, 11, 1, tzinfo=timezone.utc), datetime(2024, 11, 2, tzinfo=timezone.utc)],
        ),
        (
            True,
            {"kind": "array<timestamp>", "time_policy": "utc_naive",
             "members": [{"path": "$/[]", "type": "timestamp", "nullable": False}]},
            ["2024-11-01T12:00:00Z", "2024-11-02T13:00:00+03:00"],
            [datetime(2024, 11, 1, 12), datetime(2024, 11, 2, 10)],
        ),
        (
            True,
            {"kind": "array<timestamp>", "time_policy": "utc_naive",
             "members": [{"path": "$/[]", "type": "timestamp", "nullable": False, "time_policy": None}]},
            ["2024-11-01T12:00:00+03:00"],
            ("error", "INVALID_TIMESTAMP", ("items", 0)),
        ),
        (
            False,
            {"kind": "array<date>", "time_policy": "utc_midnight",
             "members": [{"path": "$/[]", "type": "date", "nullable": False, "time_policy": None}]},
            ["2024-11-01"],
            ("error", "INVALID_DATE", ("items", 0)),
        ),
        (
            False,
            {"kind": "array<json>",
             "members": [{"path": "$/[]", "type": "array<date>", "time_policy": "utc_midnight"},
                         {"path": "$/[]/[]", "nullable": False}]},
            [["2024-11-01"]],
            [[datetime(2024, 11, 1, tzinfo=timezone.utc)]],
        ),
        (
            False,
            {"kind": "array<object>",
             "members": [{"path": "$/[]/x", "type": "string"},
                         {"path": "$/[]/at", "type": "date", "time_policy": "utc_midnight",
                          "missing": "null"}]},
            [{"x": "a"}],
            [{"x": "a", "at": None}],
        ),
    ],
    ids=[
        "mongodb-type-change",
        "mongodb-type-change-error",
        "mongodb-same-type",
        "postgresql-utc-naive",
        "postgresql-explicit-null",
        "mongodb-explicit-null",
        "intermediate-node",
        "object-missing-null",
    ],
)
def test_compiled_nested_matches_general_walker_temporal(pg, rule_kwargs, values, expected_or_error):
    from ingestion import transform as tf
    from ingestion.models import FieldError
    from ingestion.nested import Fallback, compile_nested, convert_nested, member_tree

    rule = field(**rule_kwargs)
    members = member_tree(rule["members"])
    leaf = lambda v, spec, where: tf.scalar(v, spec, where, pg)
    compiled = compile_nested(rule, pg, tf._primitive)
    for raw in (json.dumps(values), values):
        try:
            expected = convert_nested(raw, rule, pg, leaf, members)
        except FieldError as exc:
            expected = ("error", exc.code, exc.path)
        try:
            actual = compiled(raw)
        except Fallback:
            try:
                actual = convert_nested(raw, rule, pg, leaf, members)
            except FieldError as exc:
                actual = ("error", exc.code, exc.path)
        assert actual == expected
        assert expected == expected_or_error


@pytest.mark.parametrize("pg", [False, True])
def test_flag_projection_preserves_shared_input_and_member_rules(pg):
    original = [1, None, 0, 1] * 512
    convert = transform([
        field("array<boolean>"),
        field("array<int32>", path=["raw"]),
    ], pg=pg)
    result = convert(row(original))
    assert result.document["items"] is not original
    assert all(a is b for a, b in zip(result.document["items"], [True, None, False, True] * 512, strict=True))
    assert result.source.values["v"] is original
    assert all(type(x) is int for x in original if x is not None)
    assert all(type(x) is int for x in result.document["raw"] if x is not None)

    strict = transform([field("array<boolean>", members=[{"path": "$/[]", "nullable": False}])], pg=pg)
    error = strict(row(original)).error
    assert (error.code, error.path) == ("NULL", ("items", 1))


@pytest.mark.parametrize("invalid", [2, -1, 0.0, 1.0, Decimal("0"), Decimal("1"), {}])
def test_flag_projection_keeps_exact_invalid_index(invalid):
    convert = transform([field("array<boolean>")])
    result = convert(row([True, 0, None, invalid, 1]))
    assert (result.error.code, result.error.path) == ("INVALID_BOOLEAN", ("items", 3))
    assert convert(row([0, "true", None, False])).document["items"] == [False, True, None, False]


@pytest.mark.parametrize("places", range(9))
def test_truncation_matches_private_decimal_copy(places):
    from decimal import ROUND_DOWN, localcontext

    convert = transform([field("float64", truncate_places=places)])
    quantum = Decimal((0, (1,), -places))
    with localcontext() as active:
        active.prec = 3
        active.clear_flags()
        reference = active.copy()
        reference.prec = 320
        reference.rounding = ROUND_DOWN
        for value in (-0.0, -0.001, 1.005, "-1.239999999", 1e308, 5e-324, Decimal("9.999999999999999999")):
            expected = float(reference.quantize(Decimal(str(value)), quantum))
            actual = convert(row(value)).document["items"]
            assert actual.hex() == (expected or 0.0).hex()
        assert not any(active.flags.values())


def test_truncation_respects_live_context_after_binding():
    from decimal import Inexact, Rounded, localcontext

    convert = transform([field("float64", truncate_places=2)])
    assert convert(row(-1.239)).document["items"] == -1.23
    for signal in (Rounded, Inexact):
        with localcontext() as active:
            active.traps[signal] = True
            with pytest.raises(signal):
                convert(row(-1.239))
    with localcontext() as active:
        active.Emax = 2
        assert convert(row(1000)).error.code == "INVALID_FLOAT64"
    assert convert(row(1000)).document["items"] == 1000.0


@pytest.mark.parametrize("storage", ["csv", "parquet_text", "parquet_list"])
def test_flag_projection_after_source_decoding(tmp_path, storage, monkeypatch):
    from ingestion import nested

    values = [[1, 0, None] * 64, [0, 1, -1], []]
    text = [json.dumps(v) for v in values]
    path = tmp_path / ("input.csv" if storage == "csv" else "input.parquet")
    if storage == "csv":
        with path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["v", "n"])
            writer.writerows((v, "-1.239") for v in text)
    else:
        column = text if storage == "parquet_text" else values
        pq.write_table(pa.table({"v": column, "n": [-1.239] * 3}), path)

    observed = []
    original = nested._flag_list

    def measure(items):
        result = original(items)
        observed.append(result is not None)
        return result

    monkeypatch.setattr(nested, "_flag_list", measure)
    convert = transform([
        field("array<boolean>"),
        field("float64", source="n", path=["amount"], truncate_places=2),
    ], pg=False)
    with SourceReader.open(binding(path, ["v", "n"], 3)) as reader:
        good, bad, empty = map(convert, reader.read_batch(3))
    assert observed == [True, False, True]
    assert good.document["amount"] == -1.23 and empty.document["items"] == []
    assert good.document["items"][0] is True and good.document["items"][1] is False
    assert good.document["items"][2] is None
    assert good.source.values["v"] == (values[0] if storage == "parquet_list" else text[0])
    assert (bad.error.code, bad.error.path) == ("INVALID_BOOLEAN", ("items", 2))


@pytest.mark.parametrize("pg", [False, True])
def test_compiled_scalar_paths_and_nulls(pg):
    project = transform(
        [field("int32", path=["a.b"]), field("string", path=["a", "b"])],
        pg=pg, nulls=("NA", " 42 "),
    )
    result = project(row(" 42 ")).document
    assert result["a.b"] == 42 and result["a"]["b"] == " 42 "
    assert project(row(" +003 ")).document["a.b"] == 3
    assert project(row("\u00a0NA ")).document["a"]["b"] is None
    for invalid in ("１２", "1.1", 2**31, True):
        err = project(row(invalid)).error
        assert (err.code, err.path) == ("INVALID_INT32", ("a.b",))


def test_insert_encoding_reuse_is_bounded_and_preserves_python_values():
    from bson import BSON, Int64
    from ingestion.targets.bson_values import EncodedResult, Projection

    rules = dict(id_rule={"type": "string"}, fields=[field("array<int64>")], derived=[])
    project = transform(rules["fields"], pg=False)
    writer = Projection(rules, True, for_insert=True)
    large = row(list(range(1024)))
    prepared, size = writer.prepare(project(large), 65536)
    assert isinstance(prepared, EncodedResult)
    assert prepared.wire.raw == BSON.encode(prepared.document)
    assert size == len(prepared.wire.raw)
    assert type(prepared.document["items"][0]) is Int64
    assert writer.prepare(project(large), size - 1)[0].error.code == "BSON_SIZE"
    assert not isinstance(Projection(rules, True).prepare(project(large), size)[0], EncodedResult)
    small = project(row([1]))
    small.document["text"] = "a" * 8192
    assert writer.prepare(small, 65536)[0] is small


@pytest.mark.parametrize("pg", [False, True])
@pytest.mark.parametrize("kind", ["object", "json", "array<object>", "array<json>"])
def test_compiled_json_nulls_do_not_fall_back(kind, pg):
    from ingestion.nested import compile_nested, Fallback
    from ingestion.transform import _primitive

    doc = {"a": None, "b": [None, {"c": None}, 1]}
    value = [doc, None] if kind.startswith("array<") else doc
    convert = compile_nested(field(kind, nullable=False), pg, _primitive)
    assert convert(value) == value  # call directly so a Fallback would fail this test
    with pytest.raises(Fallback):
        convert(None)
    with pytest.raises(Fallback):
        convert([{"bad": float("nan")}] if isinstance(value, list) else {"bad": float("nan")})


def test_flag_list_declines_text_before_scanning_and_keeps_strict_types():
    from ingestion.nested import _flag_list
    from ingestion.transform import _boolean

    class NoScan(list):
        def __iter__(self):
            raise AssertionError("ineligible first element should short-circuit")

    assert _flag_list(NoScan(["true", "false"] * 2048)) is None
    assert _flag_list([0, 1, None]) == [False, True, None]
    assert _flag_list([True, 1.0]) is None
    for invalid in (None, 1.0, Decimal("1"), 2):
        with pytest.raises(ValueError):
            _boolean(invalid)
    assert _boolean(0) is False and _boolean(1) is True


@pytest.mark.parametrize("kind", ["object", "array<object>", "array<int32>"])
def test_wire_reuse_nested_paths_and_error_preview(kind):
    from bson import BSON
    from ingestion.models import KeyPreview, Result
    from ingestion.targets.bson_values import EncodedResult, Projection

    values = {
        "object": {str(i): "z" * 64 for i in range(128)},
        "array<object>": [{"name": "x" * 48} for _ in range(128)],
        "array<int32>": list(range(1024)),
    }
    rules = dict(id_rule={"type": "string"}, fields=[field(kind, path=["p", "a.b"])], derived=[])
    writer = Projection(rules, True, for_insert=True)
    preview = KeyPreview("C", "C", "sample")
    doc = {"_id": "sample", "p": {"a.b": values[kind]}, "ts": datetime.now(timezone.utc).replace(microsecond=0)}
    result = Result(row("C"), doc, key_preview=preview)
    encoded, size = writer.prepare(result, 65536)
    assert isinstance(encoded, EncodedResult) and encoded.wire.raw == BSON.encode(doc)
    assert encoded.key_preview is preview and encoded.wire["ts"] == doc["ts"]
    too_big, _ = writer.prepare(result, size - 1)
    assert too_big.error.code == "BSON_SIZE" and too_big.key_preview is preview
    bad = Result(result.source, dict(doc, invalid=2**80), key_preview=preview)
    failed, _ = writer.prepare(bad, 65536)
    assert failed.error.code == "BSON_ENCODING" and failed.key_preview is preview


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
@pytest.mark.parametrize("stage", ["transform", "prepare"])
def test_rejected_payload_budget_and_frozen_replay(tmp_path, fmt, stage):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from ingestion.targets.bson_values import Projection
    from ingestion.targets.mongo_write import OrderedWriter
    from ingestion.windows import WindowBuilder

    n = 17
    path = tmp_path / f"invalid.{fmt}"
    text = "x" * 4096
    if fmt == "csv":
        path.write_text("v\n" + (text + "\n") * n)
    else:
        pq.write_table(pa.table({"v": [text] * n}), path, row_group_size=3)
    part = binding(path, ["v"], n)
    fields = [field("int32" if stage == "transform" else "string")]
    key = dict(mode="generated", type="string")
    transform_row = transform(fields, key, pg=False, run_id="0" * 32)
    projection = Projection(dict(id_rule=key, fields=fields, derived=[]), modern=True)
    writer = OrderedWriter(
        None, projection, dict(check_conflicts=True, quarantine_write_errors=True),
        dict(maxWriteBatchSize=100000, maxMessageSizeBytes=48000000),
        dict(package_rows=n, max_bytes=16384, max_document_bytes=2048),
    )
    control = SimpleNamespace(
        state=State(Counts(n)).start("run", 0, "w", None), pending=None,
        stats={"stage_ns": {}}, measure=lambda stage: nullcontext(),
    )
    builder = WindowBuilder(control, writer, transform_row, {"on_invalid": "quarantine"})
    with SourceReader.open(part) as reader:
        batches = list(builder.windows(reader))
    assert all(1 <= len(batch.rows) < 4 for batch in batches)
    results = [r for batch in batches for r in batch.rows]
    assert [r.source.pos.record_index for r in results] == list(range(1, n + 1))
    assert all(r.error and r.error.__traceback__ is None for r in results)
    assert all((r.document is None) == (stage == "transform") for r in results)
    # Old pending windows counted failed rows as zero bytes. Their range is indivisible.
    control.pending = dict(start=batches[0].start, end=batches[-1].end, rows=n, plan="frozen")
    with SourceReader.open(part) as reader:
        replay, = builder.windows(reader)
    replay.verify(control.pending, "frozen")
    assert [r.error.code for r in replay.rows] == [r.error.code for r in results]


@pytest.mark.parametrize("pg", [False, True])
def test_later_function_cannot_change_projected_struct_members(pg):
    def normalize(objects):
        objects[0]["n"] = 123
        return "ok"

    derived = dict(function="normalize", inputs=["v"], path=["status"], type="string", nullable=False)
    project = transform(
        [field("array<object>")],
        {"mode": "source", "source": "id", "type": "string"},
        derived=[derived], funcs={"normalize": normalize}, pg=pg,
    )
    result = project(row([{"n": 1, "optional": None}], id="row"))
    assert result.document["status"] == "ok"
    assert result.document["items"] == [{"n": 1, "optional": None}]


@pytest.mark.parametrize("pg", [False, True])
@pytest.mark.parametrize("kind", ["map", "object", "json"])
def test_compiled_object_member_policies_and_error_paths(pg, kind):
    rule = field(kind, members=[
        {"path": "$/count", "type": "int32", "missing": "error"},
        {"path": "$/absent", "type": "string", "missing": "null", "nullable": True},
        {"path": "$/ignored", "type": "string", "missing": "omit"},
    ])
    project = transform([rule], pg=pg)
    item = {"count": "2", "描述": [None, 4.5, "ok"]}
    assert project(row(item)).document["items"] == {"count": 2, "描述": item["描述"], "absent": None}
    assert item == {"count": "2", "描述": [None, 4.5, "ok"]}
    missing = project(row({})).error
    assert (missing.code, missing.path) == ("MISSING", ("items", "count"))
    invalid = [("NON_FINITE", float("nan")), ("INVALID_UNICODE", "\udc00")]
    invalid.append(("NUL", "x\0y") if pg else ("INTEGER_OVERFLOW", 2**63))
    for code, value in invalid:
        bad = project(row({"count": 1, "nested": [None, value]})).error
        assert (bad.code, bad.path) == (code, ("items", "nested", 1))
