"""Shared business contract. The MongoDB parameter uses only real server operations."""

import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

import pytest
from schema_probe import run_probe
from ingestion import Connection, Control, IngestionService, Status, Target


def stats(r):
    return [r.read, r.inserted, r.skipped, r.rejected]


class MongoCase:
    backend = "mongodb"

    def __init__(self, root):
        import pymongo

        uri = os.environ.get("TEST_MONGODB_URI")
        if not uri:
            pytest.skip("Set TEST_MONGODB_URI for real MongoDB integration")
        self.client = pymongo.MongoClient(uri, tz_aware=True)
        self.db = self.client["test_ingestion_" + uuid4().hex]
        self.col = self.db.rows
        self.conn = Connection.direct(uri)
        self.target = Target.mongo(self.db.name, self.col.name)
        self.root = root
        self.control = Control.local(root / "metadata.duckdb")
        self.svc = IngestionService(control=self.control, work_root=root)

    def close(self):
        self.client.drop_database(self.db.name)
        self.client.close()

    def documents(self):
        return list(self.col.find().sort("_id"))

    def make_existing(self):
        self.db.create_collection(self.col.name)

    def index(self, name, keys):
        self.col.create_index(keys, name=name)

    def indexes(self):
        return {x["name"]: list(x["key"].items()) for x in self.col.list_indexes()}

    def reference(self, types):
        version = "1.3.9"
        from bson.json_util import dumps, CANONICAL_JSON_OPTIONS

        for name in ("old", "ingestion_metadata", "ingestion_submissions"):
            self.db.create_collection(name)
        folder = self.root / "reference"
        folder.mkdir()
        legacy = (
            Path(
                os.environ.get(
                    "INGESTION_REFERENCE_ROOT", Path(__file__).resolve().parents[2] / "legacy" / "ingestion"
                )
            )
            / version
        )
        env = dict(
            os.environ,
            PYTHONPATH=os.pathsep.join([str(legacy), os.environ.get("INGESTION_REFERENCE_DEPS", "")]),
            RUNTIME__DLTHUB_TELEMETRY="false",
        )
        data = dict(
            folder=str(folder),
            legacy=str(legacy),
            report=str(self.report),
            types=types,
            db=self.db.name,
            uri=self.conn.value,
            version=version,
        )
        subprocess.run(
            [sys.executable, Path(__file__).with_name("legacy_mongo_case.py").resolve()],
            input=json.dumps(data),
            cwd=folder,
            env=env,
            text=True,
            check=True,
            timeout=120,
        )
        old = list(self.db.old.find({}, {"metadata_id": 0, "submission_id": 0}).sort("_id"))
        new = list(self.col.find({}, {"run_id": 0}).sort("_id"))

        def typed(rows):
            return dumps(rows, sort_keys=True, json_options=CANONICAL_JSON_OPTIONS)

        assert typed(old) == typed(new)
        print(version, typed(new))
        return json.loads((folder / "reference.json").read_text())

    def failpoint(self, mode, **data):
        self.client.admin.command(
            "configureFailPoint", "failCommand", mode=mode, data=dict(appName="ingestion-v2", **data)
        )

    def other_endpoint(self):
        if not os.environ.get("TEST_MONGODB_OTHER_URI"):
            pytest.skip("Set TEST_MONGODB_OTHER_URI for instance drift")
        return Connection.direct(os.environ["TEST_MONGODB_OTHER_URI"])

    def exists(self):
        return self.col.name in self.db.list_collection_names()

    def replace_existing(self):
        indexes = self.indexes()
        self.drop()
        self.make_existing()
        for name, keys in indexes.items():
            if name != "_id_":
                self.index(name, keys)

    def inject(self, kind):
        if kind == "none":
            return
        if kind == "unknown":
            self.failpoint("alwaysOn", failCommands=["insert", "find"], closeConnection=True)
        elif kind == "missing":
            self.failpoint({"times": 1}, failCommands=["insert"], closeConnection=True)
        else:
            self.failpoint(
                {"skip": 1} if kind == "lost" else {"times": 1},
                failCommands=["insert"],
                writeConcernError={"code": 64, "errmsg": "test lost acknowledgement"},
            )

    def drop(self):
        self.col.drop()


class PostgresCase:
    backend = "postgresql"

    def __init__(self, root):
        import psycopg
        from psycopg import sql

        self.raw = os.environ["TEST_POSTGRES_TARGET_DSN"]
        self.client = psycopg.connect(self.raw, autocommit=True)
        self.schema = "test_" + uuid4().hex
        self.client.execute(sql.SQL("CREATE SCHEMA {} ").format(sql.Identifier(self.schema)))
        self.conn = Connection.direct(self.raw)
        self.target = Target.postgres("ingestion_target", self.schema, "rows")
        self.root = root
        self.control = Control.local(root / "metadata.duckdb")
        self.svc = IngestionService(control=self.control, work_root=root)
        self.fault = None

    def close(self):
        from psycopg import sql
        self.client.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))
        self.client.close()

    def documents(self):
        from psycopg import sql
        if not self.exists():
            return []
        cur = self.client.execute(sql.SQL("SELECT * FROM {}.rows ORDER BY _id").format(sql.Identifier(self.schema)))
        names = [col.name for col in cur.description]
        return [dict(zip(names, row)) for row in cur]

    def exists(self):
        return self.client.execute("SELECT to_regclass(%s)", (self.schema + ".rows",)).fetchone()[0] is not None

    def index(self, name, keys):
        from psycopg import sql
        fields = sql.SQL(", ").join(sql.SQL("{} {}").format(sql.Identifier(k), sql.SQL("ASC" if d == 1 else "DESC")) for k, d in keys)
        self.client.execute(sql.SQL("CREATE INDEX {} ON {}.rows ({})").format(sql.Identifier(name), sql.Identifier(self.schema), fields))

    def indexes(self):
        from ingestion.targets.postgres import PostgresAdapter
        snap = PostgresAdapter(None).inspect(self.target, self.conn)
        return {i.name: list(i.keys) for i in snap.indexes}

    def replace_existing(self):
        from psycopg import sql
        self.client.execute(sql.SQL("DROP TABLE {}.rows").format(sql.Identifier(self.schema)))
        self.client.execute(sql.SQL('CREATE TABLE {}.rows (_id text PRIMARY KEY, run_id text NOT NULL, key text, v integer)').format(sql.Identifier(self.schema)))

    def other_endpoint(self):
        return Connection.direct(os.environ["TEST_POSTGRES_OTHER_DSN"])

    def inject(self, kind):
        self.fault = kind

    def failpoint(self, mode, **data):
        assert mode == "off"
        self.fault = None

    def reference(self, types):
        from psycopg import sql
        folder = self.root / "reference"
        folder.mkdir()
        legacy = Path(os.environ.get("INGESTION_REFERENCE_ROOT", Path(__file__).resolve().parents[2] / "legacy" / "ingestion")) / "1.3.9"
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(legacy), os.environ.get("INGESTION_REFERENCE_DEPS", "")]),
                   RUNTIME__DLTHUB_TELEMETRY="false")
        data = dict(folder=str(folder), legacy=str(legacy), report=str(self.report), types=types,
                    schema=self.schema, uri=self.raw, version="1.3.9")
        subprocess.run([sys.executable, Path(__file__).with_name("legacy_postgres_case.py").resolve()],
                       input=json.dumps(data), cwd=folder, env=env, text=True, check=True, timeout=120)
        cur = self.client.execute(sql.SQL('SELECT * FROM {}.old ORDER BY _id').format(sql.Identifier(self.schema)))
        names = [d.name for d in cur.description]
        old = [{k: v for k, v in zip(names, row) if k not in ("metadata_id", "submission_id")} for row in cur]
        new = [{k: v for k, v in row.items() if k != "run_id"} for row in self.documents()]
        assert old == new
        return json.loads((folder / "reference.json").read_text())


class Case:
    def __init__(self, db):
        self.db = db
        self.svc = db.svc
        self.conn = db.conn
        self.root = db.root

    def draft(self, *parts, columns=("key", "v"), types=("string", "int32"), fmt="csv"):
        files = []
        for n, rows in enumerate(parts):
            path = self.root / f"{n}.{fmt}"
            if fmt == "csv":
                with path.open("w", newline="") as f:
                    writer = csv.writer(f)
                    writer.writerow(columns)
                    writer.writerows(rows)
            elif fmt == "parquet":
                import pyarrow as pa
                import pyarrow.parquet as pq

                table = pa.table(dict(zip(columns, zip(*rows), strict=True)))
                pq.write_table(table, path, row_group_size=2)
            else:
                raise ValueError(fmt)
            files.append(str(path))
        result = run_probe(
            files, self.root / "out", catalog=self.db.control.value, dataset_name="integration"
        )
        self.db.report = result["report_path"]
        draft = self.svc.build_draft(self.svc.inspect_probe(result), self.db.target)
        draft.id_rule = {"mode": "source", "source": columns[0]}
        for field, kind in zip(draft.fields, types, strict=True):
            field.update(type=kind, nullable=True)
        return draft

    def check(self, draft):
        return self.svc.check_target(draft, connection=self.conn)

    def prepare(self, draft, **options):
        check = self.check(draft)
        assert not check.blockers, check
        self.plan = self.svc.approve_plan(
            draft,
            connection=self.conn,
            review_id=check.review_id,
            reviewer="integration",
            request_id=uuid4().hex,
        )
        self.r = self.svc.create_run(self.plan.plan_id, request_id=uuid4().hex, options=options)
        self.rid = self.r.run_id
        self.path = self.root / "runs" / self.rid
        return self.r

    def execute(self, n=None, *, status="completed", connection=None):
        if isinstance(self.db, PostgresCase) and self.db.fault not in (None, "none"):
            return self._execute_pg_fault(n, status)
        request = uuid4().hex
        self.r = self.svc.start_run(
            self.rid,
            connection=connection or self.conn,
            request_id=request,
            expected_revision=self.r.revision,
            max_records=n,
        )
        deadline = time.monotonic() + 360
        while self.r.status in (Status.RUNNING, Status.RETRY_WAIT):
            assert time.monotonic() < deadline, self.r
            time.sleep(0.1)
            self.r = self.svc.get_run(self.rid)
        assert self.r.status == status, self.svc._store.load_run(self.rid)
        return self.r

    def _execute_pg_fault(self, n, status):
        from unittest.mock import patch
        from ingestion import state
        from ingestion.dispatch import run_lock
        from ingestion.pipeline import Pipeline
        from ingestion.run_control import RunControl
        from ingestion.targets.postgres_write import PostgresWriter

        fault = self.db.fault
        original = PostgresWriter.write_batch
        fired = False

        def disconnect(writer):
            import psycopg
            with psycopg.connect(self.db.raw, autocommit=True) as killer:
                assert killer.execute("SELECT pg_terminate_backend(%s)", (writer.conn.info.backend_pid,)).fetchone()[0]
            writer.conn.execute("SELECT 1")

        def inject(writer, rows, done, *, recover=False):
            nonlocal fired
            if fault == "unknown":
                disconnect(writer)
            if not fired and not recover:
                fired = True
                if fault == "lost":
                    previous = set(done)
                    original(writer, rows, done, recover=False)
                    for position in set(done) - previous:
                        del done[position]
                elif fault == "partial":
                    pending = [i for i in range(len(rows)) if i not in done]
                    first_new = next((i for i in pending if rows[i].document["_id"] == "C"), pending[0])
                    excluded = dict(done)
                    excluded.update({i: None for i in pending if i != first_new})
                    original(writer, rows, excluded, recover=False)
                disconnect(writer)
            return original(writer, rows, done, recover=recover)

        with run_lock(self.root, self.rid), patch.object(PostgresWriter, "write_batch", inject), patch.object(state, "DELAYS", (0, 0, 0, 0, 0)):
            control = RunControl(self.svc._store, self.rid)
            request = uuid4().hex
            control.register(request, control.state.revision, n)
            control.reload()
            Pipeline(control, self.root, self.svc._adapter(self.db.target), self.conn).execute(request)
        self.r = self.svc.get_run(self.rid)
        assert self.r.status == status, self.svc._store.load_run(self.rid)
        return self.r

    def outcomes(self, kind):
        return self.svc.list_outcomes(self.rid, kind=kind).items


def pytest_generate_tests(metafunc):
    if "target" in metafunc.fixturenames:
        cases = [MongoCase, PostgresCase] if metafunc.function.__name__.startswith("test_i") else [MongoCase]
        metafunc.parametrize("target", cases, indirect=True, ids=[c.backend for c in cases])


@pytest.fixture
def target(request, tmp_path):
    db = request.param(tmp_path)
    try:
        yield Case(db)
    finally:
        db.close()


def exercise_reference_rows(target, *, with_dates=False):
    types = ["string", "int64", "int32", "boolean", "float64", "array<int32>"]
    columns = ["key", "wide", "small", "flag", "f", "items"]
    rows = [
        ["001", 1, 42, "true", "1.25", "[2,1,2]"],
        ["002", 2, 0, "false", "0", "[]"],
        ["003", 3, -2, "true", "-2.25", "[3]"],
    ]
    if with_dates:
        columns.append("stamp")
        types.append("datetime")
        for row, t in zip(rows, ("1969-12-31T23:59:59.999999999Z", "2024-01-01T08:00:00.111999+08:00", "")):
            row.append(t)
    target.prepare(target.draft(rows, columns=columns, types=types))
    a = target.execute(2, status="paused")
    b = target.execute()
    counts = [stats(a), stats(b)]
    assert counts == [[2, 2, 0, 0], [3, 3, 0, 0]]
    documents = target.db.documents()
    assert all(row["run_id"] == target.rid for row in documents)
    assert target.svc.get_plan(b.plan_id).observation_id == target.plan.observation_id
    assert len(target.svc.read_examples(b.run_id, connection=target.conn).rows) == 3
    assert not (target.path / "skipped.parquet").exists()
    return types, counts, documents


def test_i01_reference(target):
    types, counts, _ = exercise_reference_rows(target)
    assert counts == target.db.reference(types)


@pytest.mark.parametrize("check", [True, False])
def test_i02_positions(target, check):
    initial = target.draft([("A", 1)])
    target.prepare(initial)
    target.execute()
    prior = target.rid
    draft = target.draft([("A", 1), ("B", 2), ("B", 3), ("A", 9), ("B", 2)], [("B", 2), ("B", 8), ("C", 4)])
    draft.check_conflicts = check
    target.prepare(draft, package_rows=3)
    r = target.execute()
    assert stats(r) == ([8, 2, 3, 3] if check else [8, 2, 6, 0])
    stages = dict(r.stage_ns)
    assert stages.keys() == {"read", "transform", "prepare", "write", "control"}
    assert all(type(ns) is int and ns > 0 for ns in stages.values())
    assert r.outstanding == r.rejected
    assert r.unchecked_skipped == (0 if check else 6)
    docs = target.db.documents()
    assert [d["v"] for d in docs] == [1, 2, 4] and docs[0]["run_id"] == prior
    skipped = target.outcomes("skipped")
    assert len(skipped) == r.skipped
    assert list(skipped[0]) == ["partition_id", "record_index", "document_id", "reason_code"]
    assert {r["reason_code"] for r in skipped} == {"DUPLICATE_EQUAL" if check else "DUPLICATE_UNCHECKED"}
    assert len(target.outcomes("outstanding")) == r.rejected
    verify = [(row["partition_id"], row["record_index"]) for row in skipped]
    quality = target.svc.reconcile(target.rid, connection=target.conn, verify_skipped=verify)
    assert quality.unchecked == 0
    assert quality.outstanding == (("part-00001", 3), ("part-00001", 4), ("part-00002", 2))
    assert target.svc.get_run(target.rid) == r
    dest = target.svc.export_outcomes(
        r.run_id, target.root / "events.parquet", kind="skipped", selection=verify[:1]
    )
    import pyarrow.parquet as pq

    assert pq.read_table(dest).to_pylist() == list(skipped[:1])
    path = target.svc.export_result(r.run_id, target.root / "result.json")
    assert json.loads(path.read_bytes())["published"] == 8


@pytest.mark.parametrize("fault", ["none", "lost", "missing", "partial", "unknown"])
def test_i03_recovery(target, fault):
    target.prepare(target.draft([("A", 1), ("B", 2), ("B", 2), ("C", 3), ("C", 3), ("A", 9), ("D", "bad")]))
    assert stats(target.execute(2, status="paused")) == [2, 2, 0, 0]
    target.db.inject(fault)
    try:
        r = target.execute(status="needs_review" if fault == "unknown" else "completed")
    finally:
        target.db.failpoint("off")
    record = target.svc._store.load_run(r.run_id)
    print(fault, stats(r), record["cursor"], record["stats"])
    if fault == "unknown":
        assert r.reason_code == "WRITE_OUTCOME_UNKNOWN"
        assert r.read == 2 and r.unsettled == record["pending"]["rows"] == 5
        assert record["stats"]["retries"] == 5
        r = target.execute()
    assert stats(r) == ([7, 2, 3, 2] if fault == "lost" or fault == "partial" and isinstance(target.db, PostgresCase) else [7, 3, 2, 2])
    assert r.unsettled == 0 and r.outstanding == 2
    assert [(d["_id"], d["v"]) for d in target.db.documents()] == [("A", 1), ("B", 2), ("C", 3)]
    assert [(d["record_index"], d["stage"]) for d in target.outcomes("rejected")] == [
        (6, "conflict"),
        (7, "transform"),
    ]
    if fault == "lost":
        recovered = [d["reason_code"] for d in target.outcomes("skipped")].count("RECOVERED_EQUAL")
        assert recovered == (3 if isinstance(target.db, PostgresCase) else 2)


def test_i04_evolution(target):
    d = target.draft([("A", 1), ("B", 2)])
    keys = [("v", -1), ("key", 1)]
    d.indexes = [dict(name="by_val", keys=keys)]
    target.prepare(d)
    assert not target.db.exists()
    target.execute(1, status="paused")
    assert target.db.indexes()["by_val"] == keys
    target.db.index("drift", [("key", 1)])
    assert target.execute(status="failed").read == 1
    assert len(target.db.documents()) == 1
    d.indexes[0]["keys"] = [("v", 1)]
    assert target.check(d).blockers
    d.indexes[0]["keys"] = keys
    target.prepare(d)
    target.db.replace_existing()
    target.execute(status="failed")
    assert not target.db.documents()


@pytest.mark.parametrize("storage", ["preserve", "item_json_text"])
def test_i05_nested(target, storage):
    value = [{"a": 1, "b": None}, {"a": 2}]
    d = target.draft([("001", json.dumps(value))], types=["string", "array<object>"])
    d.fields[0]["path"] = ["plan_id"]
    d.fields[1]["storage"] = storage
    target.prepare(d)
    assert target.execute().inserted == 1
    expected = value if storage == "preserve" else ['{"a":1,"b":null}', '{"a":2}']
    assert target.db.documents() == [dict(_id="001", run_id=target.rid, plan_id="001", v=expected)]


def _temporal_file(root, name, fmt, rows):
    import pyarrow as pa
    import pyarrow.parquet as pq

    path = root / f"{name}.{fmt}"
    if fmt == "csv":
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(["key", "v"])
            writer.writerows((key, json.dumps(value)) for key, value in rows)
    else:
        pq.write_table(
            pa.table({
                "key": [key for key, _ in rows],
                "v": pa.array([value for _, value in rows], type=pa.list_(pa.string())),
            }),
            path,
        )
    return path


def test_i05_member_time_policy_dual_format(target):
    from datetime import datetime, timezone

    pg = target.db.backend == "postgresql"
    kind, policy, valid, invalid, expected, code = (
        ("array<timestamp>", "utc_naive", "2024-11-01T12:00:00+03:00", "not-a-timestamp",
         datetime(2024, 11, 1, 9), "INVALID_TIMESTAMP")
        if pg else
        ("array<date>", "utc_midnight", "2024-11-01", "2024-13-01",
         datetime(2024, 11, 1, tzinfo=timezone.utc), "INVALID_DATE")
    )
    values, failures, previews = {}, {}, {}
    for fmt in ("csv", "parquet"):
        key_ok, key_bad = f"{fmt}-ok", f"{fmt}-bad"
        path = _temporal_file(
            target.root, f"temporal_{fmt}", fmt, [(key_ok, [valid]), (key_bad, [invalid])]
        )
        result = run_probe(
            [str(path)], target.root / f"probe_temporal_{fmt}",
            catalog=target.db.control.value, dataset_name=f"temporal_{fmt}",
        )
        svc = target.svc
        draft = svc.build_draft(svc.inspect_probe(result), target.db.target)
        draft.id_rule = {"mode": "source", "source": "key"}
        draft.on_invalid = "quarantine"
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
        assert preview.rows[0].document["v"] == [expected]
        assert (preview.rows[1].error.code, preview.rows[1].error.path) == (code, ("v", 0))
        target.prepare(draft)
        approved = svc.preview(target.rid)
        assert approved.rows[0].document["v"] == [expected]
        assert (approved.rows[1].error.code, approved.rows[1].error.path) == (code, ("v", 0))
        previews[fmt] = (preview.rows[0].document["v"], preview.rows[1].error.code, preview.rows[1].error.path)
        done = target.execute()
        assert stats(done) == [2, 1, 0, 1]
        documents = {d["_id"]: d["v"] for d in target.db.documents()}
        assert key_bad not in documents and key_ok in documents
        values[fmt] = documents[key_ok]
        rejected = target.outcomes("rejected")
        assert len(rejected) == 1
        failures[fmt] = (rejected[0]["reason_code"], json.loads(rejected[0]["path_json"]))
        assert failures[fmt] == (code, ["v", 0])
    assert values["csv"] == values["parquet"] == [expected]
    assert previews["csv"] == previews["parquet"]
    assert failures["csv"] == failures["parquet"]


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_i05_member_time_policy_replay_dual_format(target, fmt):
    from datetime import datetime, timezone

    pg = target.db.backend == "postgresql"
    kind, policy, member_type, values, expected, physical = (
        ("array<timestamp>", "utc_naive", "timestamp",
         ["2024-11-01T12:00:00Z", "2024-11-02T13:00:00Z"],
         [datetime(2024, 11, 1, 12), datetime(2024, 11, 2, 13)], "TIMESTAMP[]")
        if pg else
        ("array<date>", "utc_midnight", "datetime",
         ["2024-11-01T12:00:00Z", "2024-11-02T13:00:00Z"],
         [datetime(2024, 11, 1, 12, tzinfo=timezone.utc),
          datetime(2024, 11, 2, 13, tzinfo=timezone.utc)], "array<datetime>")
    )
    keys = [f"{fmt}-a", f"{fmt}-b"]
    path = _temporal_file(
        target.root, f"replay_{fmt}", fmt, [(keys[0], [values[0]]), (keys[1], [values[1]])]
    )
    result = run_probe(
        [str(path)], target.root / f"probe_replay_{fmt}",
        catalog=target.db.control.value, dataset_name=f"replay_{fmt}",
    )
    svc = target.svc
    draft = svc.build_draft(svc.inspect_probe(result), target.db.target)
    draft.id_rule = {"mode": "source", "source": "key"}
    draft.on_invalid = "quarantine"
    members = [{"path": "$/[]", "type": member_type, "nullable": False}]
    for item in draft.fields:
        if item["source"] == "key":
            item.update(type="string", nullable=True)
        else:
            item.update(type=kind, nullable=True, time_policy=policy, members=members)
    assert svc.validate_draft(draft).valid
    preview = svc.preview_draft(draft)
    assert preview.physical_types["v"] == physical
    assert [row.document["v"] for row in preview.rows] == [[expected[0]], [expected[1]]]
    target.prepare(draft)
    plan_id = target.plan.plan_id
    plan_payload = target.plan.payload
    assert next(f for f in plan_payload["fields"] if f["source"] == "v")["members"] == members
    done1 = target.execute()
    assert stats(done1) == [2, 2, 0, 0] and done1.outstanding == 0
    before_docs = target.db.documents()
    assert {d["_id"]: d["v"] for d in before_docs} == {
        keys[0]: [expected[0]], keys[1]: [expected[1]],
    }
    assert all(d["run_id"] == done1.run_id for d in before_docs)
    second = svc.create_run(plan_id, request_id=uuid4().hex)
    target.r, target.rid = second, second.run_id
    target.path = target.root / "runs" / second.run_id
    done2 = target.execute()
    assert done2.plan_id == plan_id == done1.plan_id
    assert stats(done2) == [2, 0, 2, 0] and done2.outstanding == 0
    assert not target.outcomes("rejected")
    assert [o["reason_code"] for o in target.outcomes("skipped")] == [
        "DUPLICATE_EQUAL", "DUPLICATE_EQUAL",
    ]
    assert target.db.documents() == before_docs
    assert svc.get_plan(plan_id).payload == plan_payload


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_m05_member_date_restated_replay_dual_format(target, fmt):
    from datetime import datetime, timezone

    keys = [f"{fmt}-a", f"{fmt}-b"]
    path = _temporal_file(
        target.root, f"restated_{fmt}", fmt,
        [(keys[0], ["2024-11-01"]), (keys[1], ["2024-11-02"])],
    )
    result = run_probe(
        [str(path)], target.root / f"probe_restated_{fmt}",
        catalog=target.db.control.value, dataset_name=f"restated_{fmt}",
    )
    svc = target.svc
    draft = svc.build_draft(svc.inspect_probe(result), target.db.target)
    draft.id_rule = {"mode": "source", "source": "key"}
    draft.on_invalid = "quarantine"
    for field in draft.fields:
        if field["source"] == "key":
            field.update(type="string", nullable=True)
    item = next(f for f in draft.fields if f["source"] == "v")
    expected = [
        [datetime(2024, 11, 1, tzinfo=timezone.utc)],
        [datetime(2024, 11, 2, tzinfo=timezone.utc)],
    ]
    item.update(
        type="array<date>", nullable=True, time_policy="utc_midnight",
        members=[{"path": "$/[]", "nullable": False}],
    )
    assert svc.validate_draft(draft).valid
    assert [row.document["v"] for row in svc.preview_draft(draft).rows] == expected
    restated = [{"path": "$/[]", "type": "date", "nullable": False}]
    item["members"] = restated
    assert svc.validate_draft(draft).valid
    preview = svc.preview_draft(draft)
    assert preview.physical_types["v"] == "array<datetime>"
    assert [row.document["v"] for row in preview.rows] == expected
    target.prepare(draft)
    plan_id = target.plan.plan_id
    plan_payload = target.plan.payload
    assert next(f for f in plan_payload["fields"] if f["source"] == "v")["members"] == restated
    done1 = target.execute()
    assert stats(done1) == [2, 2, 0, 0] and done1.outstanding == 0
    before_docs = target.db.documents()
    assert {d["_id"]: d["v"] for d in before_docs} == {keys[0]: expected[0], keys[1]: expected[1]}
    assert all(d["run_id"] == done1.run_id for d in before_docs)
    second = svc.create_run(plan_id, request_id=uuid4().hex)
    target.r, target.rid = second, second.run_id
    target.path = target.root / "runs" / second.run_id
    done2 = target.execute()
    assert done2.plan_id == plan_id == done1.plan_id
    assert stats(done2) == [2, 0, 2, 0] and done2.outstanding == 0
    assert not target.outcomes("rejected")
    assert [o["reason_code"] for o in target.outcomes("skipped")] == [
        "DUPLICATE_EQUAL", "DUPLICATE_EQUAL",
    ]
    assert target.db.documents() == before_docs
    assert svc.get_plan(plan_id).payload == plan_payload


def test_m01_bson_dates(target):
    from bson import Int64
    from datetime import datetime, timezone

    from bson.json_util import CANONICAL_JSON_OPTIONS, dumps

    # PR3a recorded the date comparison in canonical Extended JSON (pytest.txt L365–366).
    expected = json.loads(Path(__file__).with_name("m01_bson_dates.json").read_text(encoding="utf-8"))
    _, counts, documents = exercise_reference_rows(target, with_dates=True)
    business = [{k: v for k, v in row.items() if k != "run_id"} for row in documents]
    assert counts == expected["counts"]
    assert json.loads(dumps(business, json_options=CANONICAL_JSON_OPTIONS)) == expected["documents"]
    a, b, c = documents
    assert type(a["wide"]) is Int64 and type(a["small"]) is int
    assert type(a["flag"]) is bool and type(a["f"]) is float
    assert a["stamp"] == datetime(1969, 12, 31, 23, 59, 59, 999000, tzinfo=timezone.utc)
    assert b["stamp"] == datetime(2024, 1, 1, 0, 0, 0, 111000, tzinfo=timezone.utc)
    assert c["stamp"] is None


def test_m01_size_depth_and_suffix(target):
    from bson import BSON, Int64

    limit = 240
    template = {"_id": "A", "key": "A", "run_id": "a" * 32, "v": {}}
    room = limit - len(BSON.encode(dict(template, v={"x": ""})))
    rows = [("A", json.dumps({"x": "x" * room})), ("B", json.dumps({"x": "x" * (room + 1)})), ("C", "{}")]
    target.prepare(
        target.draft(rows, types=["string", "object"]), max_document_bytes=limit, max_bytes=limit
    )
    assert stats(target.execute()) == [3, 2, 0, 1]
    assert len(BSON.encode(target.db.documents()[0])) == limit
    assert target.outcomes("rejected")[0]["reason_code"] == "BSON_SIZE"
    rows = [("D", "[" * 100 + "1" + "]" * 100), ("E", "[1]")]
    target.prepare(target.draft(rows, types=["string", "json"]))
    assert stats(target.execute()) == [2, 1, 0, 1]
    assert target.outcomes("rejected")[0]["reason_code"] == "BSON_DEPTH"
    assert target.db.col.find_one({"_id": "E"})["v"] == [1]
    d = target.draft([("4", "[1,2]")], types=["string", "array<int64>"])
    d.id_rule["type"] = "integer"
    target.prepare(d)
    assert target.execute().inserted == 1
    doc = target.db.col.find_one({"_id": 4})
    assert type(doc["_id"]) is Int64 and all(type(v) is Int64 for v in doc["v"])
    with pytest.raises(ValueError):
        target.svc.create_run(
            target.plan.plan_id, request_id="xx", options={"max_document_bytes": (16 << 20) + 1}
        )


def monitor(db):
    from pymongo import monitoring

    class Commands(monitoring.CommandListener):
        def __init__(self):
            self.name = db.db.name
            self.events = []

        def started(self, event):
            if event.database_name == self.name and event.command_name in (
                "insert",
                "find",
                "count",
                "aggregate",
            ):
                self.events.append(event.command)

        def succeeded(self, event):
            pass

        def failed(self, event):
            pass

    commands = Commands()
    monitoring.register(commands)
    return commands.events


def direct(target, max_records=None):
    from ingestion.pipeline import Pipeline
    from ingestion.run_control import RunControl
    from ingestion.dispatch import run_lock

    svc = target.svc
    with run_lock(target.root, target.rid):
        c = RunControl(svc._store, target.rid)
        request = uuid4().hex
        c.register(request, c.state.revision, max_records)
        c.reload()
        Pipeline(c, target.root, svc._adapter(target.db.target), target.conn).execute(request)
    return svc.get_run(target.rid)


@pytest.mark.parametrize("scenario", ["clean", "group", "replacement", "stop"])
def test_m02_commands(target, scenario):
    rows = [("A", 1), ("B", 2), ("B", 3), ("C", 4), ("B", 2)]
    if scenario == "clean":
        rows = [("A", 1), ("B", 2)]
    else:
        target.db.col.insert_one(dict(_id="A", key="A", v=1, run_id="prior"))
    if scenario in ("replacement", "stop"):
        target.db.col.insert_one(dict(_id="X", key="X", v=2, run_id="prior"))
        target.db.col.create_index("v", unique=True)
    draft = target.draft(rows)
    draft.quarantine_write_errors = scenario != "stop"
    target.prepare(draft)
    commands = monitor(target.db)
    r = direct(target)
    inserts = [x for x in commands if "insert" in x]
    sent = [[(d["_id"], int(d["v"])) for d in x["documents"]] for x in inserts]
    print(scenario, sent, stats(r))
    assert "insert" in commands[0] and sent[0] == rows
    assert all(x["ordered"] and x["writeConcern"]["w"] == "majority" for x in inserts)
    if scenario == "clean":
        assert len(commands) == 1 and stats(r) == [2, 2, 0, 0]
    elif scenario == "group":
        assert sent[1:] == [[rows[1], rows[3]]]
        assert stats(r) == [5, 2, 2, 1]
        assert [e["record_index"] for e in target.outcomes("skipped")] == [1, 5]
        assert target.outcomes("rejected")[0]["stage"] == "conflict"
    elif scenario == "replacement":
        assert sent[1:] == [[rows[1], rows[3]], [rows[2], rows[3]]]
        assert target.db.col.find_one({"_id": "B"})["v"] == 3
        assert [(d["record_index"], d["stage"]) for d in target.outcomes("rejected")] == [
            (2, "write"),
            (5, "conflict"),
        ]
    else:
        assert r.status == "failed" and stats(r) == [1, 0, 1, 0]
        assert not target.db.col.find_one({"_id": {"$in": ["B", "C"]}})


def test_m03_sample_and_identity(target):
    draft = target.draft([("A", 1)])
    target.db.make_existing()
    events = monitor(target.db)
    assert "空集合" in target.check(draft).changes["before"]["evidence"]
    target.db.col.insert_many(
        [dict(_id=i, run_id="old") for i in range(999)] + [dict(_id=999), dict(_id=1000)]
    )
    review = target.check(draft)
    assert review.blockers and "1000" in review.changes["before"]["evidence"]
    target.db.col.update_one({"_id": 999}, {"$set": {"run_id": "ok"}})
    review = target.check(draft)
    assert not review.blockers and "1000" in review.changes["before"]["evidence"]
    reads = [c for c in events if c.get("find")]
    assert len(reads) == 3 and all(
        c["filter"] == {} and c["limit"] == 1000 and c["projection"] == {"_id": 1, "run_id": 1}
        for c in reads
    )
    target.prepare(draft)
    events.clear()
    checked = target.check(draft)
    assert not events and "读取 0" in checked.changes["before"]["evidence"]
    print("plan", checked.target_identity, checked.changes["before"]["evidence"])
    target.db.drop()
    target.db.col.insert_one({"_id": "no-run"})
    fresh = target.check(draft)
    assert fresh.blockers and fresh.target_identity != checked.target_identity and len(events) == 1
    target.db.drop()
    target.db.db.create_collection(
        "rows",
        validator={
            "$jsonSchema": {"required": ["run_id"], "properties": {"run_id": {"bsonType": "string"}}}
        },
    )
    events.clear()
    checked = target.check(draft)
    assert not events and not checked.blockers and "校验器" in checked.changes["before"]["evidence"]
    target.prepare(draft)
    target.db.db.command("collMod", "rows", validator={"run_id": {"$exists": True}})
    assert target.execute(status="failed").read == 0


def test_m03_keys_and_reopen(target):
    d = target.draft([("A", 1)])
    d.fields[0]["path"] = ["$name"]
    d.fields[1]["path"] = ["a.b"]
    d.indexes = [{"name": "ix", "keys": [["a.b", 1]]}]
    assert target.check(d).blockers
    d.indexes = []
    target.prepare(d)
    target.execute()
    actual = target.db.documents()[0]
    assert actual["a.b"] == 1 and actual["$name"] == "A"
    reads = monitor(target.db)
    review = target.check(d)
    assert not reads and "读取 0" in review.changes["before"]["evidence"]
    print("run", review.target_identity, review.changes["before"]["evidence"])
    assert target.svc.read_examples(target.rid, connection=target.conn).rows[0].document["a.b"] == 1
    with pytest.raises(ValueError, match="Unacknowledged"):
        target.svc.check_target(d, connection=Connection.direct(target.conn.value + "/?w=0"))


def test_i04_instance(target):
    other = target.db.other_endpoint()
    target.prepare(target.draft([("x", 1)]))
    r = target.execute(connection=other, status="failed")
    assert r.reason_code == "INSTANCE_CHANGED" and r.read == 0
    assert not target.db.exists()


def test_i01_generated_and_request(target):
    d = target.draft([("x", 1)])
    d.id_rule = {"mode": "generated"}
    target.prepare(d)
    expected = target.svc.preview(target.rid).rows[0].document
    target.execute()
    rec = target.svc._store.load_run(target.rid)
    assert (
        target.svc.start_run(
            target.rid,
            connection=target.conn,
            request_id=rec["cursor"]["request_id"],
            expected_revision=0,
            max_records=None,
        )
        == target.r
    )
    assert target.db.documents() == [expected]
    target.prepare(d)
    target.execute()
    assert len(target.db.documents()) == 2 and {x["v"] for x in target.db.documents()} == {1}


def test_i03_publish_retry(target):
    target.prepare(target.draft([("x", 1), ("x", 1), ("d", "bad")]))
    target.path.mkdir(parents=True)
    path = target.path / "skipped.parquet"
    path.mkdir()
    r = target.execute(status="failed")
    assert r.reason_code == "PUBLISH_ERROR" and stats(r) == [3, 1, 1, 1]
    path.rmdir()
    assert stats(target.execute()) == stats(r)
    assert len(target.outcomes("rejected")) == len(target.outcomes("skipped")) == 1
    assert len(target.db.documents()) == 1


def test_m02_pause_at_boundary(target):
    target.prepare(target.draft([(str(i), i) for i in range(12)]), package_rows=1)
    target.db.failpoint({"times": 1}, failCommands=["insert"], blockConnection=True, blockTimeMS=1400)
    try:
        r = target.svc.start_run(
            target.rid, connection=target.conn, request_id="active", expected_revision=0, max_records=None
        )
        assert r.status == "running"
        target.svc.request_pause(target.rid)
        deadline = time.monotonic() + 12
        while r.status == "running":
            assert time.monotonic() < deadline
            time.sleep(0.05)
            r = target.svc.get_run(target.rid)
        assert r.status == "paused" and r.reason_code == "USER"
        assert r.read == len(target.db.documents()) < 12
    finally:
        target.db.failpoint("off")


def test_m03_control_postgres(target):
    """The target remains MongoDB. Only the shared control schema is PostgreSQL."""
    if not os.getenv("TEST_POSTGRES_DSN"):
        pytest.skip("Requires TEST_POSTGRES_DSN")
    import psycopg

    dsn = os.environ["TEST_POSTGRES_DSN"]
    if os.environ.get("PGPASSWORD") and "@" in dsn and "password" not in dsn:
        from urllib.parse import urlsplit, urlunsplit, quote

        parsed = urlsplit(dsn)
        if parsed.password is None:
            dsn = urlunsplit(
                parsed._replace(
                    netloc=parsed.netloc.replace("@", ":" + quote(os.environ["PGPASSWORD"], safe="") + "@")
                )
            )
    target.db.control = Control.postgres(dsn)
    target.db.svc = target.svc = IngestionService(control=target.db.control, work_root=target.root)
    d = target.draft([("A", 1), ("A", 1)])
    d.fields[0].update(description_mode="manual", description="NUL\0evidence")
    target.prepare(d)
    assert stats(target.execute()) == [2, 1, 1, 0]
    assert "读取 0" in target.check(d).changes["before"]["evidence"]
    assert dsn not in target.plan.plan_json
    with psycopg.connect(dsn) as con:
        assert (
            con.execute(
                "select count(*) from metadata.ingestion_runs where run_id=%s", (target.rid,)
            ).fetchone()[0]
            == 1
        )


@pytest.mark.parametrize(
    "scenario, expected",
    [
        ("sparse", [["A"]]),
        ("dense", [["A"], ["C", "D"]]),
        ("first", [["A", "B", "C", "D"]]),
        ("first_dense", [["A", "B", "C", "D"]]),
        ("indexed", [["A", "B", "C", "D"]]),
        ("stop", [["A", "B", "C", "D"]]),
    ],
)
def test_m02_suffix_lookup_commands(target, scenario, expected):
    col = target.db.col
    col.insert_one(dict(_id="A", key="A", v=1, run_id="prior"))
    dense = scenario in ("dense", "first_dense")
    if dense:
        col.insert_one(dict(_id="C", key="C", v=3, run_id="prior"))
    if scenario == "indexed":
        col.create_index("v")
    rows = [("A", 1), ("B", 2), ("C", 3), ("D", 4), ("A", 9), ("C", 3)]
    if scenario in ("sparse", "dense"):
        rows[0], rows[1] = rows[1], rows[0]  # first physical send makes progress
    draft = target.draft(rows)
    draft.quarantine_write_errors = scenario != "stop"
    target.prepare(draft)
    commands = monitor(target.db)
    r = direct(target)
    assert "insert" in commands[0]
    assert [doc["_id"] for doc in commands[0]["documents"]] == [k for k, _ in rows]
    assert [cmd["filter"]["_id"]["$in"] for cmd in commands if "find" in cmd] == expected
    assert stats(r) == ([6, 2, 3, 1] if dense else [6, 3, 2, 1])
    assert [e["record_index"] for e in target.outcomes("rejected")] == [5]
    first = 2 if scenario in ("sparse", "dense") else 1
    skipped = [first, 3, 6] if dense else [first, 6]
    assert [e["record_index"] for e in target.outcomes("skipped")] == skipped


def test_m01_mixed_encoded_batch_across_packages(target):
    large = json.dumps([0, 1] * 1024)
    changed = json.dumps([1, 0] * 1024)
    rows = [("A", large), ("B", "[1]"), ("A", large), ("A", changed), ("C", large)]
    draft = target.draft(rows, columns=("key", "flags"), types=("string", "array<boolean>"))
    target.prepare(draft, package_rows=2)
    r = direct(target)
    assert stats(r) == [5, 3, 1, 1]
    assert [x["record_index"] for x in target.outcomes("skipped")] == [3]
    assert [(x["record_index"], x["stage"]) for x in target.outcomes("rejected")] == [(4, "conflict")]
    assert target.db.col.find_one({"_id": "B"})["flags"] == [True]
    for key in ("A", "C"):
        flags = target.db.col.find_one({"_id": key})["flags"]
        assert flags == [False, True] * 1024
        assert all(type(flag) is bool for flag in flags)


def test_mongo_transport_is_independent_of_window(target, monkeypatch):
    import ingestion.windows as windows

    monkeypatch.setattr(windows, "READ_CHUNK_ROWS", 3)
    target.prepare(target.draft([(str(i), i) for i in range(19)]), package_rows=8, mongo_write_rows=2)
    commands = monitor(target.db)
    events = []
    original = target.svc._store.update_run

    def trace(*args, **changes):
        stats = changes.get("stats_and_error_json", {})
        if stats.get("phase") in {"write", "settled"}:
            events.append((stats["phase"], stats["read"], (changes["pending_json"] or {}).get("rows")))
        return original(*args, **changes)

    monkeypatch.setattr(target.svc._store, "update_run", trace)
    assert stats(direct(target)) == [19, 19, 0, 0]
    assert events == [
        ("write", 0, 8), ("settled", 8, None),
        ("write", 8, 8), ("settled", 16, None),
        ("write", 16, 3), ("settled", 19, None),
    ]
    assert [len(e["documents"]) for e in commands if "insert" in e] == [2] * 9 + [1]
    assert not any("find" in e for e in commands)


def test_mongo_second_send_lost_reply_keeps_confirmed_prefix(target, monkeypatch):
    from ingestion.targets.mongo_write import OrderedWriter

    target.prepare(target.draft([(str(i), i) for i in range(6)]), package_rows=6, mongo_write_rows=2)
    commands = monitor(target.db)
    send = OrderedWriter._insert

    def arm_after_first(writer, docs):
        reply = send(writer, docs)
        if len(commands) == 1:
            # A skip-only failpoint would also fail every later insert.
            target.db.failpoint(
                {"times": 1}, failCommands=["insert"],
                writeConcernError={"code": 64, "errmsg": "test lost acknowledgement"},
            )
        return reply

    monkeypatch.setattr(OrderedWriter, "_insert", arm_after_first)
    try:
        result = direct(target)
    finally:
        target.db.failpoint("off")
    assert stats(result) == [6, 4, 2, 0]
    assert [d["_id"] for e in commands if "insert" in e for d in e["documents"]] == list("012345")
    assert [(x["record_index"], x["reason_code"]) for x in target.outcomes("skipped")] == [
        (3, "RECOVERED_EQUAL"), (4, "RECOVERED_EQUAL")
    ]
    assert len(target.db.documents()) == 6


def test_mongo_duplicate_in_later_send_and_across_windows(target):
    target.prepare(target.draft([
        ("A", 1), ("B", 2), ("C", 3), ("A", 1), ("D", 4), ("D", 9),
        ("B", 9), ("C", 3), ("E", 5),
    ]), package_rows=6, mongo_write_rows=2)
    assert stats(direct(target)) == [9, 5, 2, 2]
    assert [d["record_index"] for d in target.outcomes("skipped")] == [4, 8]
    assert [d["record_index"] for d in target.outcomes("rejected")] == [6, 7]
    assert [d["v"] for d in target.db.documents()] == [1, 2, 3, 4, 5]


def interrupt_settlement(store, row):
    update = store.update_run

    def interrupt(*args, **changes):
        state = changes.get("stats_and_error_json", {})
        if state.get("phase") == "settled" and state["read"] == row:
            raise RuntimeError("interrupted before settlement")
        return update(*args, **changes)

    return interrupt


def test_i_commit_failure_preserves_replay_boundary(target, monkeypatch):
    target.prepare(target.draft([("A", 1), ("B", 2), ("C", 3)]), package_rows=2)
    store = target.svc._store
    with monkeypatch.context() as m:
        m.setattr(store, "update_run", interrupt_settlement(store, 2))
        result = direct(target)
    assert result.status == "failed" and result.read == 0
    record = target.svc._store.load_run(target.rid)
    assert record["pending"]["rows"] == 2
    assert record["cursor"]["record_index"] == 1
    assert not record["stats"].get("examples")
    assert stats(direct(target)) == [3, 1, 2, 0]
    assert [d["v"] for d in target.db.documents()] == [1, 2, 3]


def test_i_window_byte_cut_and_quota(target):
    rows = [(str(i) + "x" * 200, i) for i in range(7)]
    target.prepare(target.draft(rows), package_rows=5, max_bytes=800, max_document_bytes=800)
    assert stats(target.execute(5, status="paused")) == [5, 5, 0, 0]
    assert stats(target.execute()) == [7, 7, 0, 0]
    assert [d["v"] for d in target.db.documents()] == list(range(7))


def test_i_window_options(target):
    target.prepare(target.draft([("A", 1)]))
    for n in (0, True, -1, 3, 1.2):
        with pytest.raises(ValueError):
            target.svc.create_run(target.plan.plan_id, request_id=uuid4().hex,
                                  options={"package_rows": 2, "mongo_write_rows": n})
    if isinstance(target.db, PostgresCase):
        with pytest.raises(ValueError, match="MongoDB"):
            target.svc.create_run(target.plan.plan_id, request_id=uuid4().hex, options={"mongo_write_rows": 2})


def test_mongo_process_exit_between_sends(target):
    """Hard exit after the first acknowledged write, before its reply can be logged."""
    target.prepare(target.draft([(str(i), i) for i in range(8)]), package_rows=6, mongo_write_rows=2)
    request = uuid4().hex
    child = r"""
import json, os, sys
from pathlib import Path
from ingestion import Connection, Control, IngestionService, Target
from ingestion.dispatch import run_lock
from ingestion.pipeline import Pipeline
from ingestion.run_control import RunControl
from ingestion.targets.mongo_write import OrderedWriter

root, rid, request, uri = json.load(sys.stdin)
root = Path(root)
svc = IngestionService(control=Control.local(root / "metadata.duckdb"), work_root=root)
send = OrderedWriter._insert
def terminate(writer, documents):
    assert send(writer, documents)[0] == 2
    os._exit(79)
OrderedWriter._insert = terminate
with run_lock(root, rid):
    c = RunControl(svc._store, rid)
    c.register(request, c.state.revision, 7)
    c.reload()
    target = Target.from_identity(svc.get_plan(c.plan_id).payload["target_identity"])
    Pipeline(c, root, svc._adapter(target), Connection.direct(uri)).execute(request)
"""
    process = subprocess.run(
        [sys.executable, "-c", child], cwd=Path(__file__).resolve().parents[2],
        input=json.dumps([str(target.root), target.rid, request, target.conn.value]),
        text=True, timeout=45,
    )
    assert process.returncode == 79
    rec = target.svc._store.load_run(target.rid)
    assert rec["pending"]["rows"] == 6 and rec["cursor"]["settled"] == 0
    assert len(target.db.documents()) == 2
    r = target.svc.start_run(target.rid, connection=target.conn, request_id=request,
                             expected_revision=0, max_records=7)
    deadline = time.monotonic() + 30
    while r.status == "running":
        assert time.monotonic() < deadline
        time.sleep(0.1)
        r = target.svc.get_run(target.rid)
    assert stats(r) == [7, 5, 2, 0] and r.status == "paused"
    assert target.svc._store.load_run(target.rid)["pending"] is None
    target.r = r
    assert stats(target.execute()) == [8, 6, 2, 0]
    assert [d["v"] for d in target.db.documents()] == list(range(8))


@pytest.mark.parametrize("check", [False, True])
@pytest.mark.parametrize("prefix", [0, 3])
def test_mongo_replay_never_resends_a_dense_suffix(target, prefix, check):
    rows = [(str(i), i) for i in range(prefix + 7)]
    target.db.col.insert_many([
        dict(_id=k, key=k, v=v, run_id="prior") for k, v in rows[prefix:]
    ])
    draft = target.draft(rows)
    draft.check_conflicts = check
    target.prepare(draft, package_rows=len(rows), mongo_write_rows=3)
    commands = monitor(target.db)
    result = direct(target)
    sends = [[doc["_id"] for doc in cmd["documents"]] for cmd in commands if "insert" in cmd]
    assert sends == [[k for k, _ in rows[i:i + 3]] for i in range(0, prefix + 1, 3)]
    queries = [cmd for cmd in commands if "find" in cmd]
    assert len(queries) == 1
    assert queries[0]["filter"] == {"_id": {"$in": [k for k, _ in rows[prefix:]]}}
    if not check:
        assert queries[0]["projection"] == {"_id": 1}
    assert stats(result) == [len(rows), prefix, 7, 0]
    code = "DUPLICATE_EQUAL" if check else "DUPLICATE_UNCHECKED"
    assert [(x["record_index"], x["reason_code"]) for x in target.outcomes("skipped")] == [
        (i + 1, code) for i in range(prefix, len(rows))
    ]


def test_mongo_struct_wire_preserves_utc_and_conflicts(target):
    from datetime import datetime, timezone

    items = [{"i": i, "metadata": {"note": None, "label": "x" * 40}} for i in range(128)]
    stamp = "2026-01-01T04:05:06.007Z"
    values = [items, items, list(reversed(items))]
    draft = target.draft(
        [("A", json.dumps(v), stamp) for v in values],
        columns=["key", "v", "ts"], types=["string", "array<object>", "datetime"],
    )
    draft.fields[1]["path"] = ["fold", "items"]
    target.prepare(draft, package_rows=2)
    commands = monitor(target.db)
    assert stats(direct(target)) == [3, 1, 1, 1]
    expected = datetime(2026, 1, 1, 4, 5, 6, 7000, tzinfo=timezone.utc)
    assert commands[0]["documents"][0]["ts"] == expected
    doc = target.db.col.find_one({"_id": "A"})
    assert doc["ts"] == expected and doc["fold"]["items"] == items
    assert target.outcomes("rejected")[0]["record_index"] == 3


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_mongo_split_replay_preserves_anchor_and_reject_integrity(target, monkeypatch, fmt):
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = [(key + "x" * 250, i) for i, key in enumerate("ABC")]
    key = rows[1][0]
    target.db.col.insert_one(dict(_id=key, key=key, v=78, run_id="prior"))
    target.prepare(target.draft(rows, fmt=fmt), package_rows=3, max_bytes=800, max_document_bytes=800)
    store = target.svc._store
    with monkeypatch.context() as m:
        m.setattr(store, "update_run", interrupt_settlement(store, 2))
        interrupted = direct(target)
    assert interrupted.status == "failed" and interrupted.read == 1
    anchor = store.load_run(target.rid)["pending"]["start"]
    assert set(anchor) == {"partition_id", "record_index"} and anchor["record_index"] == 2
    fragment, = (target.path / "parts" / "rejects").glob("*.parquet")
    intact = fragment.read_bytes()
    table = pq.read_table(fragment)
    assert json.loads(table["anchor_json"][0].as_py()) == anchor
    altered = table.set_column(table.schema.get_field_index("reason"), "reason", pa.array(["changed"]))
    pq.write_table(altered, fragment)
    corrupt = fragment.read_bytes()
    assert direct(target).reason_code == "PUBLISH_ERROR"
    assert fragment.read_bytes() == corrupt
    fragment.write_bytes(intact)
    assert stats(direct(target)) == [3, 2, 0, 1]
    assert [d["v"] for d in target.db.documents()] == [0, 78, 2]
    assert [(r["record_index"], r["stage"]) for r in target.outcomes("rejected")] == [(2, "conflict")]


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
@pytest.mark.parametrize("sent", [0, 6])
def test_i_pending_budget_reconciles_without_sending(target, monkeypatch, fmt, sent):
    from ingestion.targets.mongo_write import OrderedWriter
    from ingestion.targets.postgres_write import PostgresWriter

    rows = [(str(i), i) for i in range(9)]
    target.prepare(target.draft(rows, fmt=fmt), package_rows=6)
    store = target.svc._store
    writer = OrderedWriter if target.db.backend == "mongodb" else PostgresWriter

    def no_write(*args, **kwargs):
        pytest.fail("a short recovery request must never enter the write path")

    def before_send(*args, **kwargs):
        raise RuntimeError("interrupted before send")

    with monkeypatch.context() as m:
        if sent:
            m.setattr(store, "update_run", interrupt_settlement(store, 6))
        else:
            m.setattr(writer, "write_batch", before_send)
        assert direct(target).status == "failed"
    frozen = store.load_run(target.rid)["pending"]
    assert frozen["rows"] == 6 and len(target.db.documents()) == sent
    with monkeypatch.context() as m:
        m.setattr(writer, "write_batch", no_write)
        paused = direct(target, 1)
    assert paused.status == "paused" and stats(paused) == [sent, 0, sent, 0]
    assert len(target.db.documents()) == sent
    rec = store.load_run(target.rid)
    assert rec["owner"] is None and rec["cursor"]["end_record"] == 1
    if sent:
        assert paused.reason_code == "LIMIT" and rec["pending"] is None
        assert [r["reason_code"] for r in target.outcomes("skipped")] == ["RECOVERED_EQUAL"] * sent
    else:
        assert paused.reason_code == "PENDING_BUDGET" and paused.pending_rows == 6
        assert rec["pending"] == frozen and rec["cursor"]["record_index"] == 1
    assert stats(direct(target)) == [9, 9 - sent, sent, 0]
    assert [d["v"] for d in target.db.documents()] == list(range(9))


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_mongo_partial_pending_respects_new_budget(target, fmt, monkeypatch):
    from ingestion.targets.mongo_write import OrderedWriter

    rows = [(str(i), i) for i in range(9)]
    target.prepare(target.draft(rows, fmt=fmt), package_rows=6, mongo_write_rows=2)
    commands = monitor(target.db)
    send = OrderedWriter._insert

    def before_second(writer, docs):
        if any("insert" in cmd for cmd in commands):
            raise RuntimeError("interrupted before second send")
        return send(writer, docs)

    with monkeypatch.context() as m:
        m.setattr(OrderedWriter, "_insert", before_second)
        assert direct(target).status == "failed"
    store = target.svc._store
    frozen = store.load_run(target.rid)["pending"]
    assert frozen["confirmed"] == [[0, 2, "inserted", ""]]
    commands.clear()
    paused = direct(target, 1)
    assert paused.reason_code == "PENDING_BUDGET" and paused.pending_rows == 6
    assert paused.status == "paused" and paused.read == 0
    assert not any("insert" in cmd for cmd in commands)
    assert [cmd["filter"] for cmd in commands if "find" in cmd] == [
        {"_id": {"$in": ["2", "3", "4", "5"]}}
    ]
    assert len(target.db.documents()) == 2
    assert store.load_run(target.rid)["pending"] == frozen
    assert stats(direct(target, 6)) == [6, 6, 0, 0]
    assert stats(direct(target)) == [9, 9, 0, 0]
    assert [d["_id"] for cmd in commands if "insert" in cmd for d in cmd["documents"]] == list("2345678")


def test_mongo_stop_receipt_committed_without_reply(target, monkeypatch):
    target.db.col.insert_many([dict(_id=k, key=k, v=v, run_id="prior") for k, v in [("A", 1), ("X", 3)]])
    target.db.col.create_index("v", unique=True)
    draft = target.draft([("A", 1), ("B", 2), ("C", 3), ("D", 4)])
    draft.quarantine_write_errors = False
    target.prepare(draft)
    store = target.svc._store
    update = store.update_run
    stops = []

    def lose_reply(*args, **changes):
        revision = update(*args, **changes)
        if changes.get("stats_and_error_json", {}).get("phase") == "receipts":
            stops.append(changes["pending_json"]["stop"])
            raise ConnectionError("reply lost after commit")
        return revision

    monkeypatch.setattr(store, "update_run", lose_reply)
    result = direct(target)
    assert stops == [[2, "MONGO_11000"]]
    assert result.status == "failed" and result.reason_code == "MONGO_11000"
    assert stats(result) == [2, 1, 1, 0]
    rec = store.load_run(target.rid)
    assert rec["owner"] is None and rec["pending"] is None and rec["cursor"]["record_index"] == 3
    assert [r["_id"] for r in target.db.documents()] == ["A", "B", "X"]


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_i_rejection_budget_preserves_every_position_and_suffix(target, fmt, monkeypatch):
    invalid = [(str(i), "x" * 4096) for i in range(9)]
    draft = target.draft(invalid + [("ok", "42")], fmt=fmt)
    target.prepare(draft, package_rows=10, max_bytes=16384, max_document_bytes=2048)
    store = target.svc._store
    update = store.update_run
    admitted = []

    def trace(*args, **changes):
        if changes.get("stats_and_error_json", {}).get("phase") == "write":
            admitted.append(changes["pending_json"]["rows"])
        return update(*args, **changes)

    monkeypatch.setattr(store, "update_run", trace)
    assert stats(direct(target)) == [10, 1, 0, 9]
    assert sum(admitted) == 10 and max(admitted) <= 4
    assert [(doc["_id"], doc["v"]) for doc in target.db.documents()] == [("ok", 42)]
    assert [(r["record_index"], r["stage"], r["truncated"]) for r in target.outcomes("rejected")] == [
        (i, "transform", True) for i in range(1, 10)
    ]
