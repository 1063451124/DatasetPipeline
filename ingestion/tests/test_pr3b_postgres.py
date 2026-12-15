"""Real PostgreSQL coverage for the session-local batch writer."""

import os
from uuid import uuid4

import pytest

from ingestion.models import Result, SourcePos, SourceRow, Target
from ingestion.targets.postgres_values import Projection
from ingestion.targets.postgres_write import PostgresWriter, quote


@pytest.fixture
def writer():
    import psycopg

    dsn = os.environ["TEST_POSTGRES_TARGET_DSN"]
    table = "test_" + uuid4().hex
    target = Target.postgres("ingestion_target", "public", table)
    rules = {"id_rule": {"type": "string"}, "fields": [
        {"path": ["v"], "type": "int32", "nullable": True},
        {"path": ["text"], "type": "string", "nullable": True},
    ], "derived": []}
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE " + quote(table) + ' ("_id" text primary key, run_id text not null, v integer, text text)')
        try:
            projection = Projection(rules, target)
            yield conn, PostgresWriter(conn, target, projection, {"check_conflicts": True},
                                       {"package_rows": 100, "max_bytes": 100000, "max_document_bytes": 100000})
        finally:
            conn.execute("DROP TABLE " + quote(table))


def make_row(key, value, text="x"):
    return Result(SourceRow(SourcePos("p", 1), {}), {"_id": key, "run_id": "run", "v": value, "text": text})


def test_b01_b02_copy_and_set_branches(writer):
    conn, target = writer
    rows = [make_row("a", 1, "\\\t\n"), make_row("b", 2, None)]
    done = {}
    target.write_batch(rows, done)
    assert [done[i].kind for i in range(2)] == ["inserted", "inserted"]
    assert target.statement_two_calls == []
    assert conn.execute("SELECT count(*) FROM ingestion_stage").fetchone()[0] == 0
    rows = [make_row("a", 1, "\\\t\n"), make_row("a", 8), make_row("c", 3)]
    done = {}
    target.write_batch(rows, done)
    assert [done[i].kind for i in range(3)] == ["skipped", "conflict", "inserted"]
    assert target.statement_two_calls == [(0, 1)]
    target.compare = False
    target.write_batch(rows, {})
    assert target.statement_two_calls == [(0, 1)]


def test_b02_empty_and_all_duplicates(writer):
    _, target = writer
    target.write_batch([], {})
    assert target.statement_two_calls == []
    target.write_batch([make_row("a", 1)], {})
    done = {}
    target.write_batch([make_row("a", 1), make_row("a", 2)], done)
    assert [done[i].kind for i in range(2)] == ["skipped", "conflict"]
    assert target.statement_two_calls == [(0, 1)]


def test_b01_copy_budget_counts_text_escaping(writer):
    from psycopg import adapters, pq
    from psycopg._copy_base import format_row_text
    from psycopg.adapt import Transformer
    from ingestion.targets.postgres_values import copy_type

    _, target = writer
    row = make_row("a", 1, "\\\t\n\r\b\f\v")
    prepared, size = target.prepare(row)
    assert prepared.error is None
    transformer = Transformer()
    transformer.set_dumper_types(
        [adapters.types.get_oid("int8")] + [adapters.types.get_oid(copy_type(target.projection.columns[n].physical)) for n in target.names],
        pq.Format.TEXT,
    )
    encoded = bytearray()
    format_row_text((0, *target.projection.values(row.document)), transformer, encoded)
    assert size == len(encoded) + len(str(target.max_rows - 1)) - 1
    assert b"0\t" + target.projection.encode_copy_tail(row.document) == bytes(encoded)
    assert target._prepared_tails[id(prepared)][0] is prepared
    target.write_batch([prepared], {})
    assert target._prepared_tails == {}


def test_b01_encode_copy_tail_matches_psycopg_bytes():
    from psycopg import adapters, pq
    from psycopg._copy_base import format_row_text
    from psycopg.adapt import Transformer
    from ingestion.targets.postgres_values import copy_type
    from ingestion.temporal import Interval

    target = Target.postgres("ingestion_target", "public", "unused")
    rules = {
        "id_rule": {"type": "string"},
        "fields": [
            {"path": ["txt"], "type": "string", "nullable": True},
            {"path": ["empty_arr"], "type": "array<int32>", "nullable": True},
            {"path": ["nullable"], "type": "string", "nullable": True},
            {"path": ["data"], "type": "object", "nullable": True},
            {"path": ["iv"], "type": "interval", "nullable": True},
            {"path": ["ivs"], "type": "array<interval>", "nullable": True},
        ],
        "derived": [],
    }
    projection = Projection(rules, target)
    doc = {
        "_id": "k\\1\t2",
        "run_id": "run",
        "txt": "中文\\\b\f\n\r\t\v\"'",
        "empty_arr": [],
        "nullable": None,
        "data": {"k": "a\\b\nc\t中文", "n": [1, None, True]},
        "iv": Interval(14, 3, 14706123456),
        "ivs": [Interval(1, 0, 0), None, Interval(0, -1, -500)],
    }
    transformer = Transformer()
    transformer.set_dumper_types(
        [adapters.types.get_oid("int8")]
        + [adapters.types.get_oid(copy_type(projection.columns[n].physical)) for n in projection.names],
        pq.Format.TEXT,
    )
    encoded = bytearray()
    format_row_text((42, *projection.values(doc)), transformer, encoded)
    assert b"42\t" + projection.encode_copy_tail(doc) == bytes(encoded)


def test_b04_create_and_reopen():
    from ingestion import Connection
    from ingestion.targets.common import review_snapshot
    from ingestion.targets.postgres import PostgresAdapter
    import psycopg
    dsn = os.environ["TEST_POSTGRES_TARGET_DSN"]
    name = "test_" + uuid4().hex
    target = Target.postgres("ingestion_target", "public", name)
    connection = Connection.direct(dsn)
    adapter = PostgresAdapter(lambda *_: False)
    rules = {"id_rule": {"type": "string"}, "fields": [
        {"path": ["v"], "type": "int16", "nullable": True},
    ], "derived": [], "indexes": []}
    before = adapter.inspect(target, connection)
    review = review_snapshot(rules, target, before)
    assert not review.blockers
    rules.update(target_identity=review.target_identity, approved_changes=review.changes,
                 policies={"check_conflicts": True})
    options = {"package_rows": 100, "max_bytes": 100000, "max_document_bytes": 100000}
    try:
        with adapter.bind(connection, rules, options, apply=True) as actual:
            assert actual.lookup(["absent"]) == {}
        with adapter.bind(connection, rules, options, apply=True):
            pass
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS " + quote(name))


def test_b04_ddl_failure_leaves_no_partial_table():
    from ingestion import Connection
    from ingestion.targets.common import review_snapshot
    from ingestion.targets.postgres import PostgresAdapter
    target = Target.postgres("ingestion_target", "public", "test_" + uuid4().hex)
    connection = Connection.direct(os.environ["TEST_POSTGRES_TARGET_DSN"])
    adapter = PostgresAdapter(lambda *_: False)
    rules = {"id_rule": {"type": "string"}, "fields": [{"path": ["v"], "type": "int16", "nullable": True}],
             "derived": [], "indexes": []}
    review = review_snapshot(rules, target, adapter.inspect(target, connection))
    changes = review.changes
    changes["ordered_actions"].append({"op": "index", "index": {"name": "bad_index", "keys": [["missing", 1]]}})
    rules.update(target_identity=review.target_identity, approved_changes=changes, policies={"check_conflicts": True})
    with pytest.raises(RuntimeError, match="PG_COMMAND"):
        with adapter.bind(connection, rules, {"package_rows": 10, "max_bytes": 10000, "max_document_bytes": 10000}, apply=True):
            pass
    assert adapter.inspect(target, connection).object_id is None


def test_b05_interval_components_and_timezone():
    from datetime import date, datetime, time, timezone
    from ingestion.temporal import Interval
    import psycopg

    target = Target.postgres("ingestion_target", "public", "test_" + uuid4().hex)
    types = {"d": "date", "t": "time", "ts": "timestamp", "tz": "timestamptz", "iv": "interval", "ivs": "array<interval>"}
    rules = {"id_rule": {"type": "string"}, "fields": [
        {"path": [name], "type": kind, "nullable": True} for name, kind in types.items()
    ], "derived": []}
    doc = {"_id": "a", "run_id": "run", "d": date(2024, 1, 2), "t": time(12, 34, 56),
           "ts": datetime(2024, 1, 2, 12, 34), "tz": datetime(2024, 1, 2, 12, 34, tzinfo=timezone.utc),
           "iv": Interval(1, 1, 86400000000), "ivs": [Interval(1, 0, 0), Interval(0, 30, 0), None]}
    with psycopg.connect(os.environ["TEST_POSTGRES_TARGET_DSN"], autocommit=True) as conn:
        conn.execute("CREATE TABLE " + quote(target.name) + ' (_id text primary key, run_id text not null, d date, t time, ts timestamp, tz timestamptz, iv interval, ivs interval[])')
        try:
            projection = Projection(rules, target)
            writer = PostgresWriter(conn, target, projection, {"check_conflicts": True},
                                    {"package_rows": 100, "max_bytes": 100000, "max_document_bytes": 100000})
            row = Result(SourceRow(SourcePos("p", 1), {}), doc)
            assert writer.prepare(row)[0].error is None
            writer.write_batch([row], {})
            for zone in ("UTC", "Asia/Shanghai", "America/New_York"):
                conn.execute("SELECT set_config('TimeZone', %s, false)", (zone,))
                assert not projection.differences(doc, writer.lookup(["a"])["a"])
            for interval in (Interval(0, 30, 0), Interval(0, 1, 0), Interval(0, 0, 86400000000)):
                changed = Result(row.source, dict(doc, iv=interval))
                outcomes = {}
                writer.write_batch([changed], outcomes)
                assert outcomes[0].kind == "conflict"
            for key, original, different in (("month", Interval(1, 0, 0), Interval(0, 30, 0)),
                                             ("day", Interval(0, 1, 0), Interval(0, 0, 86400000000))):
                writer.write_batch([Result(row.source, dict(doc, _id=key, iv=original))], {})
                outcomes = {}
                writer.write_batch([Result(row.source, dict(doc, _id=key, iv=different))], outcomes)
                assert outcomes[0].kind == "conflict"
        finally:
            conn.execute("DROP TABLE " + quote(target.name))


def test_b03_copy_failure_rolls_back_all_rows(writer):
    conn, target = writer
    conn.execute("ALTER TABLE " + target.target + " ADD CONSTRAINT valid_v CHECK (v < 10)")
    with pytest.raises(Exception):
        target.write_batch([make_row("ok", 1), make_row("bad", 11)], {})
    assert conn.execute("SELECT count(*) FROM " + target.target).fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM ingestion_stage").fetchone()[0] == 0


def test_b03_malformed_copy_rolls_back(writer):
    conn, target = writer
    with pytest.raises(Exception):
        target.write_batch([make_row("ok", 1), make_row("bad", "not-an-integer")], {})
    assert conn.execute("SELECT count(*) FROM " + target.target).fetchone()[0] == 0
    assert conn.execute("SELECT count(*) FROM ingestion_stage").fetchone()[0] == 0


def test_b03_projection_rejects_invalid_values(writer):
    _, target = writer
    invalid, size = target.prepare(make_row("bad", 1 << 40))
    assert invalid.error.code == "PG_ENCODING" and size == 0
    invalid, _ = target.prepare(make_row("bad", 1, "bad\0text"))
    assert invalid.error.code == "PG_ENCODING"


def test_b01_staging_is_session_local(writer):
    import psycopg
    conn, target = writer
    assert conn.execute("SELECT relpersistence FROM pg_class WHERE oid='ingestion_stage'::regclass").fetchone()[0] == "t"
    with psycopg.connect(os.environ["TEST_POSTGRES_TARGET_DSN"], autocommit=True) as other:
        assert other.execute("SELECT to_regclass('pg_temp.ingestion_stage')").fetchone()[0] is None
        assert other.execute("SELECT count(*) FROM pg_class WHERE relname='ingestion_stage' AND relpersistence <> 't'").fetchone()[0] == 0


def test_b01_arrays_and_jsonb():
    import psycopg
    target = Target.postgres("ingestion_target", "public", "test_" + uuid4().hex)
    fields = [{"path": ["items"], "type": "array<int32>", "nullable": True},
              {"path": ["objects"], "type": "array<object>", "nullable": True},
              {"path": ["data"], "type": "json", "nullable": True}]
    rules = {"id_rule": {"type": "string"}, "fields": fields, "derived": []}
    doc = {"_id": "a", "run_id": "run", "items": [], "objects": [{"a": None}, {"x": "\\\t\n"}],
           "data": {"nested": [1, None]}}
    with psycopg.connect(os.environ["TEST_POSTGRES_TARGET_DSN"], autocommit=True) as conn:
        conn.execute("CREATE TABLE " + quote(target.name) + ' (_id text primary key, run_id text not null, items integer[], objects jsonb[], data jsonb)')
        try:
            projection = Projection(rules, target)
            writer = PostgresWriter(conn, target, projection, {"check_conflicts": True},
                                    {"package_rows": 100, "max_bytes": 100000, "max_document_bytes": 100000})
            row = Result(SourceRow(SourcePos("p", 1), {}), doc)
            assert writer.prepare(row)[0].error is None
            writer.write_batch([row], {})
            assert writer.lookup(["a"])["a"] == doc
            equivalent = dict(doc, data={"nested": [1.0, None]})
            done = {}
            writer.write_batch([Result(SourceRow(SourcePos("p", 2), {}), equivalent)], done)
            assert done[0].kind == "skipped"
        finally:
            conn.execute("DROP TABLE " + quote(target.name))


def test_b04_widen_add_and_index():
    from ingestion import Connection
    from ingestion.targets.common import review_snapshot
    from ingestion.targets.postgres import PostgresAdapter
    import psycopg
    dsn = os.environ["TEST_POSTGRES_TARGET_DSN"]
    name = "test_" + uuid4().hex
    target = Target.postgres("ingestion_target", "public", name)
    connection = Connection.direct(dsn)
    adapter = PostgresAdapter(lambda *_: True)
    options = {"package_rows": 100, "max_bytes": 100000, "max_document_bytes": 100000}
    rules = {"id_rule": {"type": "string"}, "fields": [
        {"path": ["v"], "type": "int16", "nullable": True}], "derived": [], "indexes": []}
    def approve():
        review = review_snapshot(rules, target, adapter.inspect(target, connection))
        assert not review.blockers
        rules.update(target_identity=review.target_identity, approved_changes=review.changes,
                     policies={"check_conflicts": True})
    try:
        approve()
        with adapter.bind(connection, rules, options, apply=True) as writer:
            row = Result(SourceRow(SourcePos("p", 1), {}), {"_id": "a", "run_id": "run", "v": 1})
            writer.write_batch([row], {})
        rules["fields"][0]["type"] = "int32"
        rules["fields"].append({"path": ["extra"], "type": "string", "nullable": True})
        rules["indexes"] = [{"name": name + "_idx", "keys": [["v", 1]]}]
        approve()
        with adapter.bind(connection, rules, options, apply=True) as writer:
            row = Result(SourceRow(SourcePos("p", 2), {}), {"_id": "b", "run_id": "run", "v": 40000, "extra": "x"})
            writer.write_batch([row], {})
            assert writer.lookup(["a", "b"])["b"]["v"] == 40000
        rules["fields"][0]["type"] = "int16"
        approve()
        assert rules["approved_changes"]["ordered_actions"] == []
        with adapter.bind(connection, rules, options, apply=True) as writer:
            row = Result(SourceRow(SourcePos("p", 3), {}), {"_id": "c", "run_id": "run", "v": 2, "extra": None})
            writer.write_batch([row], {})
            assert writer.lookup(["c"])["c"]["v"] == 2
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS " + quote(name))


def test_interface_postgresql_real_check_and_reopen(tmp_path):
    from ingestion.tests.test_integration_targets import Case, PostgresCase
    from ingestion.ui_notebook import notebook_ui

    db = PostgresCase(tmp_path)
    try:
        case = Case(db)
        case.draft([("a", 1), ("b", 2)])
        panel = notebook_ui(db.svc, probe_result=db.report, connection=db.conn).panel
        panel.backend.value = "postgresql"
        panel.database.value = db.target.database
        panel.schema.value = db.target.schema
        panel.name.value = db.target.name
        panel.reviewer.value = "reviewer"
        panel.load.click()
        assert panel.draft is not None, panel.status.value
        panel.preview.click()
        assert "预计写入" in panel.output.value
        panel.check.click()
        assert panel.review and not panel.review.blockers, panel.status.value
        assert "CREATE TABLE" in panel.output.value
        panel.approve.click()
        assert panel.plan, panel.status.value
        large_budget = db.svc.create_run(panel.plan.plan_id, request_id=uuid4().hex,
                                         options={"max_bytes": 20 << 20, "max_document_bytes": 17 << 20})
        assert large_budget.status == "prepared"
        panel.create.click()
        assert panel.run_id.value, panel.status.value
        panel.reopen.click()
        assert "预计写入" in panel.output.value
        assert db.raw not in panel.output.value
        assert db.raw not in panel.plan.plan_json
        panel.detach()
    finally:
        db.close()


@pytest.mark.parametrize("commit", [True, False])
def test_b02_concurrent_writer_commit_and_rollback(writer, commit):
    import threading
    import psycopg

    conn, target = writer
    done = {}
    errors = []
    started = threading.Event()
    finished = threading.Event()
    with psycopg.connect(os.environ["TEST_POSTGRES_TARGET_DSN"]) as other:
        other.execute("INSERT INTO " + target.target + ' (_id, run_id, v, text) VALUES (%s,%s,%s,%s)',
                      ("race", "other", 1, "x"))
        def work():
            started.set()
            try:
                target.write_batch([make_row("race", 1)], done)
            except Exception as exc:
                errors.append(exc)
            finally:
                finished.set()
        thread = threading.Thread(target=work)
        thread.start()
        assert started.wait(5)
        assert not finished.wait(0.2)
        other.commit() if commit else other.rollback()
        assert finished.wait(10)
        thread.join()
    assert not errors
    assert done[0].kind == ("skipped" if commit else "inserted")
    assert target.statement_two_calls == ([(0,)] if commit else [])


def test_i03_real_connection_loss_is_transient():
    import psycopg
    from ingestion import Connection
    from ingestion.targets.postgres import PostgresAdapter

    dsn = os.environ["TEST_POSTGRES_TARGET_DSN"]
    target = Target.postgres("ingestion_target", "public", "unused")
    with pytest.raises(ConnectionError, match="TRANSIENT"):
        with PostgresAdapter(None)._connect(target, Connection.direct(dsn)) as (conn, _):
            pid = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
            with psycopg.connect(dsn, autocommit=True) as killer:
                assert killer.execute("SELECT pg_terminate_backend(%s)", (pid,)).fetchone()[0]
            conn.execute("SELECT 1")


def test_b02_unordered_returning_positions(writer):
    conn, target = writer
    class ReversedReturning:
        def __getattr__(self, name):
            return getattr(conn, name)

        def execute(self, query, *args, **kwargs):
            result = conn.execute(query, *args, **kwargs)
            return list(reversed(result.fetchall())) if query.startswith("WITH firsts") else result

    target.conn = ReversedReturning()
    done = {}
    target.write_batch([make_row("c", 3), make_row("a", 1), make_row("b", 2)], done)
    assert [done[i].kind for i in range(3)] == ["inserted"] * 3
    assert target.statement_two_calls == []


def test_b03_unique_constraint_rolls_back_without_savepoints(writer):
    import tempfile

    conn, target = writer
    conn.execute("ALTER TABLE " + target.target + " ADD UNIQUE (v)")
    with tempfile.TemporaryFile() as trace:
        conn.pgconn.trace(trace.fileno())
        try:
            with pytest.raises(Exception):
                target.write_batch([make_row("a", 1), make_row("b", 1)], {})
        finally:
            conn.pgconn.untrace()
        trace.seek(0)
        assert b"SAVEPOINT" not in trace.read().upper()
    assert conn.execute("SELECT count(*) FROM " + target.target).fetchone()[0] == 0


def test_b04_lost_ddl_response_reopens_approved_structure():
    import psycopg
    from ingestion import Connection
    from ingestion.targets.common import review_snapshot
    from ingestion.targets.postgres import PostgresAdapter

    dsn = os.environ["TEST_POSTGRES_TARGET_DSN"]
    target = Target.postgres("ingestion_target", "public", "test_" + uuid4().hex)
    connection = Connection.direct(dsn)
    adapter = PostgresAdapter(lambda *_: False)
    rules = {"id_rule": {"type": "string"}, "fields": [{"path": ["v"], "type": "int16", "nullable": True}],
             "derived": [], "indexes": []}
    review = review_snapshot(rules, target, adapter.inspect(target, connection))
    rules.update(target_identity=review.target_identity, approved_changes=review.changes,
                 policies={"check_conflicts": True})
    options = {"package_rows": 10, "max_bytes": 10000, "max_document_bytes": 10000}

    class LostReplyAdapter(PostgresAdapter):
        def _apply(self, target, conn, instance, changes, recorded, apply):
            super()._apply(target, conn, instance, changes, recorded, apply)
            with psycopg.connect(dsn, autocommit=True) as killer:
                assert killer.execute("SELECT pg_terminate_backend(%s)", (conn.info.backend_pid,)).fetchone()[0]
            conn.execute("SELECT 1")

    try:
        with pytest.raises(ConnectionError, match="TRANSIENT"):
            with LostReplyAdapter(lambda *_: False).bind(connection, rules, options, apply=True):
                pass
        with adapter.bind(connection, rules, options, apply=True) as writer:
            assert writer.lookup(["missing"]) == {}
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS " + quote(target.name))
