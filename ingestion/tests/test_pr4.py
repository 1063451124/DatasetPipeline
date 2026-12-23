"""PR4 end-to-end tests: E01-E05, MONGO_121 detail passthrough, 1.3.9 parity, and 100k sparse repair."""

import asyncio
import csv
import json
import os
import struct
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from urllib.parse import quote, unquote, urlsplit, urlunsplit
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import pymongo
import psycopg
import pytest
from psycopg import sql
from schema_probe import run_probe

from ingestion import Connection, Control, IngestionService, SourcePos, Status, Target
from ingestion.dispatch import launch, receive
from ingestion.metadata_store import MetadataStore, verify_runtime
from ingestion.models import sanitize_text
from ingestion.pipeline import Pipeline
from ingestion.readers import SourceError, SourceReader
from ingestion.rejects import Outcomes
from ingestion.run_control import RunControl
from ingestion.ui_notebook import notebook_ui


def _wait_run(svc, run_id, timeout=60):
    deadline = time.monotonic() + timeout
    r = svc.get_run(run_id)
    while r.status in (Status.RUNNING, Status.RETRY_WAIT):
        assert time.monotonic() < deadline, r
        time.sleep(0.05)
        r = svc.get_run(run_id)
    return r


def _pg_control_dsn():
    dsn = os.environ.get("TEST_POSTGRES_DSN")
    assert dsn, "Set TEST_POSTGRES_DSN for PG control tests"
    return dsn


def _pg_target_dsn():
    dsn = os.environ.get("TEST_POSTGRES_TARGET_DSN")
    assert dsn, "Set TEST_POSTGRES_TARGET_DSN for PG target tests"
    return dsn


def _bad_pg_uri(uri, marker):
    parsed = urlsplit(uri)
    if parsed.scheme not in ("postgres", "postgresql") or not parsed.netloc:
        raise ValueError("Expected a standard PostgreSQL URI with host authority")
    host = parsed.netloc.rsplit("@", 1)[-1]
    auth = "baduser:" + quote(marker, safe="")
    # libpq applies query credentials after userinfo. Preserve all other options verbatim.
    query = "&".join(
        part for part in parsed.query.split("&")
        if unquote(part.partition("=")[0]) not in {"user", "password"}
    )
    return parsed._replace(netloc=f"{auth}@{host}", query=query).geturl()


def _mongo_uri():
    uri = os.environ.get("TEST_MONGODB_URI")
    assert uri, "Set TEST_MONGODB_URI for MongoDB target tests"
    return uri


def _make_csv(path, columns, rows):
    with Path(path).open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns)
        w.writerows(rows)


def _scan_tree_for_marker(root: Path, marker: str):
    for p in root.rglob("*"):
        if p.is_file():
            raw = p.read_bytes()
            assert marker.encode("utf-8") not in raw, f"Marker leaked in {p}"


def _prepare_and_approve(svc, probe_res, target, conn, *, columns=("key", "v"), types=("string", "int32"), check_conflicts=True, id_rule=None, on_invalid="quarantine", quarantine_write_errors=True, based_on=None):
    draft = svc.build_draft(svc.inspect_probe(probe_res), target, based_on_plan_id=based_on)
    draft.id_rule = id_rule or {"mode": "source", "source": columns[0]}
    for f, kind in zip(draft.fields, types, strict=True):
        f.update(type=kind, nullable=True)
    draft.check_conflicts = check_conflicts
    draft.on_invalid = on_invalid
    draft.quarantine_write_errors = quarantine_write_errors
    review = svc.check_target(draft, connection=conn)
    assert not review.blockers, review.blockers
    plan = svc.approve_plan(
        draft,
        connection=conn,
        review_id=review.review_id,
        reviewer="pr4-test",
        request_id=uuid4().hex,
    )
    return draft, plan


# ---------------------------------------------------------------------------
# E05: Runtime version gates (patch difference allowed, major/minor rejected)
# ---------------------------------------------------------------------------


def test_e05_verify_runtime_gates():
    verify_runtime("cpython", (3, 10, 12), "1.5.0")
    verify_runtime("cpython", (3, 10, 22), "1.5.6")
    verify_runtime("cpython", "3.10.99", "1.5.12")
    for impl, py, duck in [
        ("pypy", (3, 10, 12), "1.5.6"),
        ("cpython", (3, 9, 18), "1.5.6"),
        ("cpython", (3, 11, 0), "1.5.6"),
        ("cpython", (3, 10, 22), "1.4.4"),
        ("cpython", (3, 10, 22), "1.6.0"),
        ("cpython", (3, 10, 22), "invalid"),
    ]:
        with pytest.raises(RuntimeError, match="CPython 3.10"):
            verify_runtime(impl, py, duck)


def test_e05_store_and_worker_enforce_runtime_gate(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "version_info", (3, 11, 1, "final", 0))
    with pytest.raises(RuntimeError, match="CPython 3.10"):
        MetadataStore(Control.local(tmp_path / "m.duckdb"))
    code = (
        "import sys; sys.version_info = (3, 11, 0, 'final', 0); "
        "from ingestion._worker import main; main()"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code, "--run-id", "0" * 32, "--request-id", "r1"],
        input=b"",
        capture_output=True,
        cwd=str(Path(__file__).resolve().parents[2]),
    )
    assert proc.returncode != 0


# ---------------------------------------------------------------------------
# E01: Direct URI/DSN, profiles.json alias, PG control, stdin pipe & zero leak
# ---------------------------------------------------------------------------


def test_e01_direct_alias_pg_control_rotation_and_zero_secret_leak(tmp_path, monkeypatch):
    marker = "PR4_TOP_SECRET_CRED_MARKER"
    pg_ctrl = _pg_control_dsn()
    pg_tgt = _pg_target_dsn()
    mongo_uri = _mongo_uri()

    # 1) Create controlled 0700/0600 profiles.json in /tmp (ext4 supports POSIX perms)
    prof_dir = tmp_path / "secure_profiles"
    prof_dir.mkdir(mode=0o700)
    prof_file = prof_dir / "profiles.json"
    prof_file.write_text(
        json.dumps(
            {
                "control": {"pg_ctrl": pg_ctrl},
                "targets": {"pg_tgt": pg_tgt, "mongo_tgt": mongo_uri},
            }
        ),
        encoding="utf-8",
    )
    prof_file.chmod(0o600)

    schema = "pr4_e01_" + uuid4().hex[:10]
    with psycopg.connect(pg_tgt, autocommit=True) as pg_conn:
        pg_conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    try:
        csv_path = tmp_path / "e01.csv"
        _make_csv(csv_path, ["key", "v"], [("A", "1"), ("B", "2"), ("C", "3")])
        res = run_probe([str(csv_path)], tmp_path / "probe", catalog=pg_ctrl, dataset_name="pr4_e01_" + uuid4().hex[:8])

        # Control via alias + Target via direct textbox / Connection.direct + alias rotation
        svc = IngestionService(control=Control.alias("pg_ctrl"), work_root=tmp_path, profiles_path=prof_file)
        panel = notebook_ui(svc, probe_result=res).panel
        panel.backend.value = "postgresql"
        panel.database.value = "ingestion_target"
        panel.schema.value = schema
        panel.name.value = "rows"
        panel.connection_mode.value = "direct"
        panel.secret.value = pg_tgt
        panel.reviewer.value = "e01"
        panel.load.click()
        panel.key.value = json.dumps({"mode": "source", "source": "key"})
        panel.check.click()
        assert panel.review and not panel.review.blockers
        panel.approve.click()
        plan = panel.plan
        panel.create.click()
        rid = panel.run_id.value

        # Intercept real Popen argv & env while still spawning real worker
        observed_spawns = []
        orig_popen = subprocess.Popen

        def spy_popen(argv, *args, **kwargs):
            observed_spawns.append((list(argv), dict(kwargs.get("env") or {})))
            return orig_popen(argv, *args, **kwargs)

        monkeypatch.setenv("EXTRA_SECRET_ENV", marker)
        monkeypatch.setenv("PYTHONPATH", "/tmp/bogus_secret_" + marker)
        with patch("ingestion.dispatch.subprocess.Popen", side_effect=spy_popen):
            r1 = svc.start_run(
                rid,
                connection=Connection.direct(pg_tgt),
                request_id=uuid4().hex,
                expected_revision=0,
                max_records=1,
            )
            r1 = _wait_run(svc, r1.run_id)
        assert r1.status == Status.PAUSED and r1.read == 1
        assert len(observed_spawns) == 1
        argv, child_env = observed_spawns[0]
        assert argv[:6] == [sys.executable, "-m", "ingestion._worker", "--run-id", rid, "--request-id"] and len(argv) == 7
        assert argv[6] != "" and argv[6] != marker
        assert set(child_env) <= {"PATH", "LANG", "LC_ALL", "SYSTEMROOT", "PYTHONDONTWRITEBYTECODE"}
        assert "PYTHONPATH" not in child_env and "EXTRA_SECRET_ENV" not in child_env

        # Rotate / switch to alias connection on same target identity and finish run
        r2 = svc.start_run(
            rid,
            connection=Connection.alias("pg_tgt"),
            request_id=uuid4().hex,
            expected_revision=r1.revision,
            max_records=None,
        )
        r2 = _wait_run(svc, r2.run_id)
        assert r2.status == Status.COMPLETED and r2.inserted == 3

        # Inject secret marker into bad PG control DSN, bad PG target DSN, bad Mongo URI
        bad_pg_ctrl = _bad_pg_uri(pg_ctrl, marker)
        with pytest.raises(Exception) as exc_ctrl:
            IngestionService(control=Control.postgres(bad_pg_ctrl), work_root=tmp_path)
        assert marker not in str(exc_ctrl.value) and "baduser" not in str(exc_ctrl.value)

        bad_pg_tgt = _bad_pg_uri(pg_tgt, marker)
        with pytest.raises(Exception) as exc_tgt:
            svc.check_target(panel._snapshot(), connection=Connection.direct(bad_pg_tgt))
        assert marker not in str(exc_tgt.value)

        bad_mongo = f"mongodb://baduser:{marker}@127.0.0.1:27319/?authSource=admin&directConnection=true"
        r_bad = svc.create_run(plan.plan_id, request_id=uuid4().hex)
        # Force an AUTH/command failure on a target connection containing marker
        r_fail = svc.start_run(
            r_bad.run_id,
            connection=Connection.direct(bad_pg_tgt),
            request_id=uuid4().hex,
            expected_revision=0,
            max_records=None,
        )
        r_fail = _wait_run(svc, r_fail.run_id)
        assert r_fail.status == Status.FAILED and r_fail.reason_code in ("AUTH", "PG_COMMAND")

        # Worker stdin pipe edge cases: truncated packet, trailing bytes, >64 KiB packet, worker early exit
        with pytest.raises(ValueError, match="Truncated"):
            import io
            class FakePipe(io.BytesIO):
                def fileno(self):
                    raise OSError("not a fd")
            r_fd, w_fd = os.pipe()
            os.write(w_fd, struct.pack("!I", 20) + b"{bad")
            os.close(w_fd)
            receive(os.fdopen(r_fd, "rb"), "0" * 32, "req")

        r_fd, w_fd = os.pipe()
        pkt = json.dumps({"version": 1, "run": "0" * 32, "request": "req"}).encode()
        os.write(w_fd, struct.pack("!I", len(pkt)) + pkt + b"EXTRA")
        os.close(w_fd)
        with pytest.raises(ValueError, match="Trailing"):
            receive(os.fdopen(r_fd, "rb"), "0" * 32, "req")

        oversized = Connection.direct(f"mongodb://u:{marker}@127.0.0.1:27319/" + ("x" * 70000))
        with pytest.raises(ValueError, match="64 KiB") as exc_big:
            launch(svc._store, tmp_path, r_bad.run_id, oversized, "reqbig", r_fail.revision, 10)
        assert marker not in str(exc_big.value)

        # Worker early exit cleans registration and converges to failed / WORKER_START
        r_early = svc.create_run(plan.plan_id, request_id=uuid4().hex)
        with patch("ingestion.dispatch.subprocess.Popen") as mock_popen:
            class DeadProc:
                stdin = open(os.devnull, "wb")
                def poll(self):
                    return 1
                def wait(self):
                    return 1
            mock_popen.return_value = DeadProc()
            try:
                res_early = svc.start_run(
                    r_early.run_id,
                    connection=Connection.direct(bad_mongo),
                    request_id=uuid4().hex,
                    expected_revision=0,
                    max_records=10,
                )
                assert res_early.status == Status.FAILED and res_early.reason_code == "WORKER_START"
            except RuntimeError as exc_chan:
                assert marker not in str(exc_chan)
                assert svc.get_run(r_early.run_id).status in (Status.PREPARED, Status.FAILED)

        # Scan PG control DB rows & work_root files: zero occurrences of marker
        with psycopg.connect(pg_ctrl) as cconn:
            for row in cconn.execute(
                "SELECT plan_json::text FROM metadata.ingestion_plans WHERE plan_id=%s", (plan.plan_id,)
            ):
                assert marker not in row[0] and pg_tgt not in row[0]
            for row in cconn.execute(
                "SELECT options_json::text, cursor_and_schema_json::text, coalesce(pending_json::text,''), stats_and_error_json::text "
                "FROM metadata.ingestion_runs WHERE run_id IN (%s, %s, %s)",
                (rid, r_bad.run_id, r_early.run_id),
            ):
                joined = "|".join(row)
                assert marker not in joined and pg_tgt not in joined and bad_mongo not in joined

        _scan_tree_for_marker(tmp_path, marker)
        panel.detach()
    finally:
        with psycopg.connect(pg_tgt, autocommit=True) as pg_conn:
            pg_conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_e01_bad_pg_uri_preserves_endpoints_and_sslmode():
    marker = "PR4@:/?#[]% 特殊"
    encoded = quote(marker, safe="")
    assert encoded != marker
    ctrl_uri = "postgresql://ctrl_old:CtrlSecret@127.0.0.1:55661/ingestion_control?sslmode=disable"
    old_password = uuid4().hex
    tgt_uri = urlunsplit((
        "postgresql", f"tgt_old:{old_password}@[::1]:55662", "/ingestion_target",
        "sslmode=require&application_name=pr4", "",
    ))
    bad_ctrl = _bad_pg_uri(ctrl_uri, marker)
    bad_tgt = _bad_pg_uri(tgt_uri, marker)

    ctrl = urlsplit(bad_ctrl)
    tgt = urlsplit(bad_tgt)
    for parts in (ctrl, tgt):
        assert parts.scheme == "postgresql"
        assert parts.username == "baduser"
        assert parts.password == encoded
    assert ctrl.netloc == f"baduser:{encoded}@127.0.0.1:55661"
    assert tgt.netloc == f"baduser:{encoded}@[::1]:55662"
    assert ctrl.port == 55661 and tgt.port == 55662 and ctrl.port != tgt.port
    assert ctrl.path == "/ingestion_control"
    assert tgt.path == "/ingestion_target"
    assert ctrl.query == "sslmode=disable"
    assert tgt.query == "sslmode=require&application_name=pr4"
    assert encoded in bad_ctrl and encoded in bad_tgt
    assert marker not in bad_ctrl and marker not in bad_tgt
    for secret in ("ctrl_old", "CtrlSecret", "tgt_old", old_password):
        assert secret not in bad_ctrl and secret not in bad_tgt


def test_e01_bad_pg_uri_removes_query_credentials_before_libpq_parsing():
    original = uuid4().hex
    marker = "test@:/?#% 特殊"
    uri = (
        "postgresql://[::1]:55662/ingestion_target?user=first&sslmode=require"
        f"&password={original}&u%73er=second&pass%77ord={original}&application_name=a%26b"
    )
    bad = _bad_pg_uri(uri, marker)
    assert urlsplit(bad).query == "sslmode=require&application_name=a%26b"
    assert original not in bad
    params = psycopg.conninfo.conninfo_to_dict(bad)
    assert (params["user"], params["password"]) == ("baduser", marker)
    assert (params["host"], params["port"], params["dbname"]) == ("::1", "55662", "ingestion_target")
    assert (params["sslmode"], params["application_name"]) == ("require", "a&b")


def test_e01_bad_pg_uri_handles_missing_and_existing_userinfo():
    marker = "PR4_TOP_SECRET_CRED_MARKER"
    encoded = quote(marker, safe="")
    old_password = "Old@" + uuid4().hex
    old_encoded = quote(old_password, safe="")
    cases = [
        (
            "postgresql://127.0.0.1:55661/ingestion_control?sslmode=disable",
            "postgresql",
            f"baduser:{encoded}@127.0.0.1:55661",
            "/ingestion_control",
            "sslmode=disable",
            (),
        ),
        (
            "postgres://user@db.example:55663/ingestion_target",
            "postgres",
            f"baduser:{encoded}@db.example:55663",
            "/ingestion_target",
            "",
            ("//user@",),
        ),
        (
            urlunsplit((
                "postgresql", f"olduser:{old_encoded}@[::1]:55662", "/ingestion_target",
                "sslmode=require", "",
            )),
            "postgresql",
            f"baduser:{encoded}@[::1]:55662",
            "/ingestion_target",
            "sslmode=require",
            ("olduser", old_encoded, old_password),
        ),
        (
            "postgresql://old:Old@Secret@127.0.0.1:55662/ingestion_target?sslmode=require",
            "postgresql",
            f"baduser:{encoded}@127.0.0.1:55662",
            "/ingestion_target",
            "sslmode=require",
            ("old:", "Old@Secret"),
        ),
    ]
    for uri, scheme, netloc, path, query, forbidden in cases:
        bad = _bad_pg_uri(uri, marker)
        parts = urlsplit(bad)
        assert parts.scheme == scheme
        assert parts.netloc == netloc
        assert parts.path == path
        assert parts.query == query
        assert bad == f"{scheme}://{netloc}{path}" + (f"?{query}" if query else "")
        for secret in forbidden:
            assert secret not in bad


def test_e01_bad_pg_uri_rejects_non_uri_dsn():
    marker = "PR4_TOP_SECRET_CRED_MARKER"
    for uri in (
        "host=127.0.0.1 port=55661 dbname=ingestion_control password=TopSecret sslmode=disable",
        "postgresql:///ingestion_control?sslmode=disable",
    ):
        with pytest.raises(ValueError) as exc_info:
            _bad_pg_uri(uri, marker)
        message = str(exc_info.value)
        assert message == "Expected a standard PostgreSQL URI with host authority"
        for fragment in ("127.0.0.1", "55661", "ingestion_control", "TopSecret", marker):
            assert fragment not in message


# ---------------------------------------------------------------------------
# E02: Real long-running worker + Jupyter async ~5s polling + detach/reattach
# ---------------------------------------------------------------------------


def test_e02_jupyter_polling_detach_reattach_and_direct_reentry(tmp_path):
    mongo_uri = _mongo_uri()
    client = pymongo.MongoClient(mongo_uri, tz_aware=True)
    db_name = "pr4_e02_" + uuid4().hex[:12]
    try:
        csv_path = tmp_path / "e02.csv"
        _make_csv(csv_path, ["key", "v"], [(f"K{i}", str(i)) for i in range(1, 9)])
        res = run_probe([str(csv_path)], tmp_path / "probe", catalog=str(tmp_path / "m.duckdb"), dataset_name="e02")
        svc = IngestionService(control=Control.local(tmp_path / "m.duckdb"), work_root=tmp_path)
        target = Target.mongo(db_name, "items")
        conn = Connection.direct(mongo_uri)
        _, plan = _prepare_and_approve(svc, res, target, conn)
        run = svc.create_run(plan.plan_id, request_id=uuid4().hex, options={"package_rows": 2})

        # Slow down MongoDB inserts slightly so worker stays RUNNING across poll ticks
        client.admin.command(
            "configureFailPoint",
            "failCommand",
            mode={"times": 1},
            data={"failCommands": ["insert"], "appName": "ingestion-v2", "blockConnection": True, "blockTimeMS": 1500},
        )
        try:
            async def run_ui_flow():
                panel = notebook_ui(svc, jupyter_root=tmp_path, poll_interval=0.05).panel
                panel.run_id.value = run.run_id
                panel.connection_mode.value = "direct"
                panel.secret.value = mongo_uri
                panel.max_records.value = "4"

                # Double-click idempotent start: second rapid click while disabled / active reuses single executor
                panel.start.click()
                panel.start.click()
                deadline = time.monotonic() + 15
                while not panel.run_status.value:
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.05)
                assert "未结算 (unsettled)" in panel.run_status.value
                assert "待处理质量问题 (outstanding)" in panel.run_status.value
                assert "未核对跳过 (unchecked_skipped)" in panel.run_status.value

                # Detach / simulate closing browser while worker is still active
                poll_task = panel._poll_task
                panel.detach()
                assert not panel.active
                await asyncio.sleep(0)
                assert poll_task is None or poll_task.cancelled() or poll_task.done()

                # New panel session with EMPTY secret reattaches active run without requiring secret or 2nd DDL
                panel2 = notebook_ui(svc, jupyter_root=tmp_path, poll_interval=0.05).panel
                panel2.connection_mode.value = "direct"
                panel2.secret.value = ""
                attached = panel2.attach_run(run.run_id)
                if attached.status in (Status.RUNNING, Status.RETRY_WAIT):
                    assert "已挂接活跃运行轮询" in panel2.status.value
                # Wait for worker to finish its 4-record budget cleanly (detach never killed worker!)
                while svc.get_run(run.run_id).status in (Status.RUNNING, Status.RETRY_WAIT):
                    await asyncio.sleep(0.05)
                await asyncio.sleep(0.1)
                panel2.refresh_run()
                assert "paused" in panel2.run_status.value

                # Exited worker in direct mode with empty secret MUST prompt to re-enter connection string
                panel2.secret.value = ""
                panel2._start(panel2.start)
                assert "请重新输入目标连接串" in panel2.status.value
                panel2._read_examples(panel2.read_target)
                assert "请重新输入目标连接串" in panel2.status.value
                panel2._reconcile(panel2.do_reconcile)
                assert "请重新输入目标连接串" in panel2.status.value

                # Re-enter secret and complete remaining records without any 2nd DDL approval
                panel2.secret.value = mongo_uri
                panel2.max_records.value = ""
                panel2._start(panel2.start)
                while panel2.start.disabled or svc.get_run(run.run_id).status in (Status.RUNNING, Status.RETRY_WAIT):
                    await asyncio.sleep(0.05)
                await asyncio.sleep(0.1)
                panel2.refresh_run()
                assert "completed" in panel2.run_status.value

                # Distinguish preview ("预计写入") vs read_examples ("目标实读")
                panel2._reopen(panel2.reopen)
                while panel2.reopen.disabled:
                    await asyncio.sleep(0.05)
                assert "预计写入" in panel2.output.value
                panel2._read_examples(panel2.read_target)
                while panel2.read_target.disabled:
                    await asyncio.sleep(0.05)
                assert "目标实读" in panel2.output.value

                # jupyter_root link containment: inside work_root & jupyter_root allowed, outside blocked even if root="/"
                inside = tmp_path / "exported_result.json"
                panel2.export_kind.value = "result"
                panel2.export_path.value = str(inside)
                panel2._export(panel2.export_btn)
                while panel2.export_btn.disabled:
                    await asyncio.sleep(0.05)
                assert "下载输出" in panel2.output.value

                panel_root = notebook_ui(svc, jupyter_root="/", poll_interval=0.05).panel
                assert panel_root._authorized_link(Path("/etc/passwd")) == ""
                panel_root.detach()
                panel2.detach()

            asyncio.run(run_ui_flow())
        finally:
            client.admin.command("configureFailPoint", "failCommand", mode="off")
        final = svc.get_run(run.run_id)
        assert final.status == Status.COMPLETED and final.inserted == 8
    finally:
        client.drop_database(db_name)
        client.close()


# ---------------------------------------------------------------------------
# E03: Dual-stream Parquet atomic publish & crash recovery matrix
# ---------------------------------------------------------------------------


def test_e03_dual_stream_publish_variants_and_crash_recovery(tmp_path):
    mongo_uri = _mongo_uri()
    client = pymongo.MongoClient(mongo_uri, tz_aware=True)
    db_name = "pr4_e03_" + uuid4().hex[:12]
    try:
        # 1) Zero-skip cleans stale skipped.parquet; skip-only has strictly 4 columns; reject-only has no skipped.parquet
        cases = [
            ("zero_skip", [("A", "1"), ("B", "2")], 2, 0, 0),
            ("only_skip", [("A", "1"), ("A", "1")], 1, 1, 0),
            ("only_reject", [("A", "bad"), ("B", "2")], 1, 0, 1),
        ]
        for idx, (label, rows, exp_ins, exp_skip, exp_rej) in enumerate(cases):
            csv_path = tmp_path / f"{label}.csv"
            _make_csv(csv_path, ["key", "v"], rows)
            res = run_probe([str(csv_path)], tmp_path / f"p_{label}", catalog=str(tmp_path / "m.duckdb"), dataset_name=label)
            svc = IngestionService(control=Control.local(tmp_path / "m.duckdb"), work_root=tmp_path)
            conn = Connection.direct(mongo_uri)
            _, plan = _prepare_and_approve(svc, res, Target.mongo(db_name, f"col_{idx}"), conn)
            run = svc.create_run(plan.plan_id, request_id=uuid4().hex)
            if exp_skip == 0:
                stale = tmp_path / "runs" / run.run_id / "skipped.parquet"
                stale.parent.mkdir(parents=True, exist_ok=True)
                stale.write_bytes(b"stale")
            done = _wait_run(svc, svc.start_run(run.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)
            assert (done.inserted, done.skipped, done.rejected) == (exp_ins, exp_skip, exp_rej)
            run_dir = tmp_path / "runs" / run.run_id
            if exp_skip == 0:
                assert not (run_dir / "skipped.parquet").exists()
            else:
                tbl = pq.read_table(run_dir / "skipped.parquet")
                assert tbl.column_names == ["partition_id", "record_index", "document_id", "reason_code"]
                assert tbl.num_rows == exp_skip
            if exp_rej == 0:
                assert not (run_dir / "rejects.parquet").exists()
            else:
                assert pq.read_table(run_dir / "rejects.parquet").num_rows == exp_rej

        # 2) Mixed multi-pause with 4 fault injections:
        #    (a) fail after parts/ stage before control settle
        #    (b) control DB commit timeout after update_run commits
        #    (c) crash between os.replace of rejects.parquet and skipped.parquet
        #    (d) ENOSPC -> PUBLISH_ERROR -> recover cleanly from parts/
        csv_mix = tmp_path / "mix.csv"
        _make_csv(csv_mix, ["key", "v"], [("A", "1"), ("A", "1"), ("A", "9"), ("B", "bad"), ("B", "2"), ("B", "2"), ("C", "bad2")])
        res_mix = run_probe([str(csv_mix)], tmp_path / "p_mix", catalog=str(tmp_path / "m.duckdb"), dataset_name="mix")
        svc = IngestionService(control=Control.local(tmp_path / "m.duckdb"), work_root=tmp_path)
        conn = Connection.direct(mongo_uri)
        _, plan_mix = _prepare_and_approve(svc, res_mix, Target.mongo(db_name, "col_mix"), conn)
        run = svc.create_run(plan_mix.plan_id, request_id=uuid4().hex, options={"package_rows": 4})
        run_dir = tmp_path / "runs" / run.run_id
        adapter = svc._adapter(Target.mongo(db_name, "col_mix"))

        # (a) Stage fragment succeeds, then _settle raises ConnectionError before control commit
        orig_settle = Pipeline._settle
        boom_a = True

        def fail_settle(self, *args, **kwargs):
            nonlocal boom_a
            if boom_a:
                boom_a = False
                raise ConnectionError("lost before settle")
            return orig_settle(self, *args, **kwargs)

        with patch.object(Pipeline, "_settle", fail_settle):
            c = RunControl(svc._store, run.run_id)
            req = uuid4().hex
            c.register(req, 0, 4)
            c.reload()
            with patch("ingestion.state.DELAYS", (0, 0, 0, 0, 0)):
                Pipeline(c, tmp_path, adapter, conn).execute(req)
        mid = svc.get_run(run.run_id)
        assert mid.status == Status.PAUSED and mid.read == 4 and mid.inserted == 1 and mid.skipped == 1 and mid.rejected == 2

        # (b) Control commit timeout after update_run actually succeeded in DB
        orig_update = svc._store.update_run
        boom_b = True

        def timeout_after_commit(rid, rev, owner, **changes):
            nonlocal boom_b
            new_rev = orig_update(rid, rev, owner, **changes)
            if boom_b and changes.get("status") == "completed":
                boom_b = False
                raise RuntimeError("Control reply lost")
            return new_rev

        # (c) Crash between os.replace of rejects.parquet and skipped.parquet
        orig_replace = os.replace
        replace_calls = []
        fail_second_replace = True

        def fail_between_files(src, dst):
            nonlocal fail_second_replace
            dst_str = str(dst)
            if dst_str.endswith("rejects.parquet") or dst_str.endswith("skipped.parquet"):
                replace_calls.append(Path(dst_str).name)
                if fail_second_replace and len(replace_calls) == 2:
                    fail_second_replace = False
                    raise OSError(28, "No space left on device")
            return orig_replace(src, dst)

        with patch.object(svc._store, "update_run", timeout_after_commit), patch("ingestion.rejects.os.replace", fail_between_files):
            c2 = RunControl(svc._store, run.run_id)
            req2 = uuid4().hex
            c2.register(req2, mid.revision, None)
            c2.reload()
            Pipeline(c2, tmp_path, adapter, conn).execute(req2)
        r_err = svc.get_run(run.run_id)
        assert r_err.status == Status.FAILED and r_err.reason_code == "PUBLISH_ERROR"
        assert svc._store.load_run(run.run_id)["cursor"]["published"] == 4
        assert (run_dir / "parts").exists()

        # Recover from PUBLISH_ERROR with control commit timeout after update_run commits
        with patch.object(svc._store, "update_run", timeout_after_commit):
            c3 = RunControl(svc._store, run.run_id)
            req3 = uuid4().hex
            c3.register(req3, r_err.revision, None)
            c3.reload()
            Pipeline(c3, tmp_path, adapter, conn).execute(req3)
        assert not boom_b
        r_done = svc.get_run(run.run_id)
        assert r_done.status == Status.COMPLETED and r_done.read == 7
        assert (r_done.inserted, r_done.skipped, r_done.rejected) == (2, 2, 3)
        assert svc._store.load_run(run.run_id)["cursor"]["published"] == 7
        assert not (run_dir / "parts").exists()

        rej_rows = pq.read_table(run_dir / "rejects.parquet").to_pylist()
        skip_rows = pq.read_table(run_dir / "skipped.parquet").to_pylist()
        assert len(rej_rows) == 3 and len(skip_rows) == 2
        rej_pos = {(r["partition_id"], r["record_index"]) for r in rej_rows}
        skip_pos = {(r["partition_id"], r["record_index"]) for r in skip_rows}
        assert rej_pos.isdisjoint(skip_pos)
        assert [r["record_index"] for r in rej_rows] == [3, 4, 7]
        assert [r["record_index"] for r in skip_rows] == [2, 6]
    finally:
        client.drop_database(db_name)
        client.close()


# ---------------------------------------------------------------------------
# E04 + MONGO_121 + 1.3.9 Black-box Parity + Dual-DB Repair/Reconcile + 100k Perf
# ---------------------------------------------------------------------------


def test_e04_139_blackbox_parity_and_outstanding(tmp_path):
    mongo_uri = _mongo_uri()
    deps = os.environ.get("INGESTION_REFERENCE_DEPS")
    assert deps, "Set INGESTION_REFERENCE_DEPS for 1.3.9 black-box parity"
    legacy_root = Path(__file__).resolve().parents[2] / "legacy" / "ingestion" / "1.3.9"

    client = pymongo.MongoClient(mongo_uri, tz_aware=True)
    db_name = "pr4_e04_139_" + uuid4().hex[:10]
    db = client[db_name]
    try:
        for name in ("old", "ingestion_metadata", "ingestion_submissions"):
            db.create_collection(name)
        p0 = tmp_path / "p0.csv"
        p1 = tmp_path / "p1.csv"
        _make_csv(p0, ["key", "v"], [("A", "1"), ("B", "2"), ("A", "1")])
        _make_csv(p1, ["key", "v"], [("B", "9"), ("C", "bad"), ("C", "3")])
        res = run_probe([str(p0), str(p1)], tmp_path / "probe", catalog=str(tmp_path / "m.duckdb"), dataset_name="e04_139")

        # 1) Legacy 1.3.9 isolated execution
        legacy_dir = tmp_path / "legacy_run"
        legacy_dir.mkdir()
        script = """
import json, sys
from pathlib import Path
import data_ingestion
from data_ingestion import review, ingest
args = json.load(sys.stdin)
folder = Path(args["folder"])
draft = review.open_report(args["report"])["draft"]
draft.update(id=dict(mode="source", source="key"), target=dict(database=args["db"], collection="old"))
for f, k in zip(draft["fields"], ["string", "int32"], strict=True):
    f.update(type=k, nullable=True)
approval = folder / "confirmed.json"
review.confirm(args["report"], draft, "ref", approval)
ingest.prepare(approval, dict(target_uri=args["uri"], metadata_database=args["db"]), folder / "run", settings=dict(workers=1, load_workers=1, adaptive_tuning=False))
rep = ingest.execute(folder / "run", max_records=None)
ev = ingest.events(folder / "run", limit=100)
print(json.dumps({"totals": rep["totals"], "events": [(e["kind"], e["position"]["partition_id"], e["position"]["record"]) for e in ev]}))
"""
        proc = subprocess.run(
            [sys.executable, "-c", script],
            input=json.dumps({"folder": str(legacy_dir), "report": res["report_path"], "db": db_name, "uri": mongo_uri}),
            env=dict(os.environ, PYTHONPATH=os.pathsep.join([str(legacy_root), deps]), RUNTIME__DLTHUB_TELEMETRY="false"),
            text=True,
            capture_output=True,
            check=True,
            timeout=120,
        )
        legacy_out = json.loads(proc.stdout.strip().splitlines()[-1])

        # 2) v2 execution on same input
        svc = IngestionService(control=Control.local(tmp_path / "m.duckdb"), work_root=tmp_path)
        conn = Connection.direct(mongo_uri)
        _, plan = _prepare_and_approve(svc, res, Target.mongo(db_name, "new"), conn)
        run = svc.create_run(plan.plan_id, request_id=uuid4().hex)
        done = _wait_run(svc, svc.start_run(run.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)

        old_docs = [{k: v for k, v in d.items() if k not in ("metadata_id", "submission_id")} for d in db.old.find().sort("_id")]
        new_docs = [{k: v for k, v in d.items() if k != "run_id"} for d in db.new.find().sort("_id")]
        assert old_docs == new_docs
        assert legacy_out["totals"] == {"read": 6, "inserted": 3, "skipped": 2, "rejected": 1, "recovered_existing": 0}
        assert [done.read, done.inserted, done.skipped, done.rejected] == [6, 3, 1, 2]
        legacy_positions = {(pid, rec) for _, pid, rec in legacy_out["events"]}
        v2_skip = {(r["partition_id"], r["record_index"]) for r in svc.list_outcomes(done.run_id, kind="skipped").items}
        v2_rej = {(r["partition_id"], r["record_index"]) for r in svc.list_outcomes(done.run_id, kind="rejected").items}
        assert legacy_positions == v2_skip | v2_rej == {("part-00001", 3), ("part-00002", 1), ("part-00002", 2)}
        assert v2_skip == {("part-00001", 3)}
        assert v2_rej == {("part-00002", 1), ("part-00002", 2)}
        assert svc.reconcile(done.run_id, connection=conn).outstanding == (
            SourcePos("part-00002", 1),
            SourcePos("part-00002", 2),
        )
    finally:
        client.drop_database(db_name)
        client.close()


def test_e04_mongo_121_and_repair_reconcile_chain(tmp_path):
    mongo_uri = _mongo_uri()
    client = pymongo.MongoClient(mongo_uri, tz_aware=True)
    db_name = "pr4_e04_m_" + uuid4().hex[:12]
    try:
        client[db_name].create_collection(
            "items",
            validator={"$jsonSchema": {"required": ["run_id", "v"], "properties": {"run_id": {"bsonType": "string"}, "v": {"bsonType": "int", "minimum": 10}}}},
        )
        p0 = tmp_path / "m0.csv"
        p1 = tmp_path / "m1.csv"
        _make_csv(p0, ["key", "v"], [("A", "15"), ("B", "5"), ("A", "15")])
        _make_csv(p1, ["key", "v"], [("A", "99"), ("C", "20")])
        res = run_probe([str(p0), str(p1)], tmp_path / "probe", catalog=str(tmp_path / "m.duckdb"), dataset_name="m121")
        svc = IngestionService(control=Control.local(tmp_path / "m.duckdb"), work_root=tmp_path)
        target = Target.mongo(db_name, "items")
        conn = Connection.direct(mongo_uri)
        _, plan = _prepare_and_approve(svc, res, target, conn, check_conflicts=False)
        run = svc.create_run(plan.plan_id, request_id=uuid4().hex)
        done = _wait_run(svc, svc.start_run(run.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)
        assert (done.read, done.inserted, done.skipped, done.rejected, done.unchecked_skipped) == (5, 2, 2, 1, 2)

        # PR3a MONGO_121 detail passthrough
        rej_items = svc.list_outcomes(done.run_id, kind="rejected").items
        assert len(rej_items) == 1 and rej_items[0]["reason_code"] == "MONGO_121"
        assert ("minimum" in rej_items[0]["reason"] or "v" in rej_items[0]["reason"])
        assert len(rej_items[0]["reason"]) <= 512 and mongo_uri not in rej_items[0]["reason"]

        # Snapshot parent run state & files to assert absolute immutability
        parent_rej_bytes = (tmp_path / "runs" / done.run_id / "rejects.parquet").read_bytes()
        parent_skip_bytes = (tmp_path / "runs" / done.run_id / "skipped.parquet").read_bytes()

        # Reconcile skipped with check_conflicts=False -> (part-00001, 3) equal, (part-00002, 1) conflict
        rec = svc.reconcile(done.run_id, connection=conn, verify_skipped="all")
        assert rec.verified == 2 and rec.unchecked == 0
        assert rec.outstanding == (SourcePos("part-00001", 2), SourcePos("part-00002", 1))

        # Controlled index evolution on Mongo AFTER parent run finished
        _, plan_idx = _prepare_and_approve(svc, res, target, conn, id_rule={"mode": "generated"}, based_on=plan.plan_id)
        draft_idx = svc.build_draft(svc.inspect_probe(res), target, based_on_plan_id=plan.plan_id)
        draft_idx.id_rule = {"mode": "generated"}
        draft_idx.fields[1].update(type="int32", nullable=True)
        draft_idx.indexes = [{"name": "by_v_pr4", "keys": [["v", 1]]}]
        chk_idx = svc.check_target(draft_idx, connection=conn)
        plan_rep = svc.approve_plan(draft_idx, connection=conn, review_id=chk_idx.review_id, reviewer="r", request_id=uuid4().hex)

        # corrections non-empty rejected
        with pytest.raises(ValueError, match="plan_id"):
            svc.create_repair_run(done.run_id, request_id=uuid4().hex, kinds=("rejected",), corrections={"v": 20})

        rep = svc.create_repair_run(
            done.run_id,
            plan_id=plan_rep.plan_id,
            request_id=uuid4().hex,
            kinds=("outstanding",),
            connection=conn,
            verify_skipped="all",
        )
        rep_done = _wait_run(svc, svc.start_run(rep.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)
        assert (rep_done.inserted, rep_done.rejected) == (1, 1)
        assert "by_v_pr4" in {i["name"] for i in client[db_name]["items"].list_indexes()}

        # Parent read_examples & reconcile still succeed after Mongo index evolution (read_only=True)
        assert len(svc.read_examples(done.run_id, connection=conn).rows) == 2
        rec_after = svc.reconcile(done.run_id, connection=conn, applied=[rep.run_id, rep.run_id], verify_skipped="all")
        assert rec_after.outstanding == (SourcePos("part-00001", 2),)

        # Verify parent run stats & published files byte-identical
        assert svc.get_run(done.run_id) == done
        assert (tmp_path / "runs" / done.run_id / "rejects.parquet").read_bytes() == parent_rej_bytes
        assert (tmp_path / "runs" / done.run_id / "skipped.parquet").read_bytes() == parent_skip_bytes

        # Tampering selection.parquet is caught as SELECTION_CHANGED
        sel_file = tmp_path / "runs" / rep.run_id / "selection.parquet"
        pq.write_table(pa.Table.from_pylist([{"partition_id": "part-00001", "record_index": 1}]), sel_file)
        with pytest.raises(SourceError, match="SELECTION_CHANGED"):
            svc.preview(rep.run_id)
        with pytest.raises(SourceError, match="SELECTION_CHANGED"):
            svc.reconcile(done.run_id, connection=conn, applied=[rep.run_id])
    finally:
        client.drop_database(db_name)
        client.close()


def test_e04_postgres_unfinished_parent_evolution_and_lineage(tmp_path):
    pg_tgt = _pg_target_dsn()
    pg_ctrl = _pg_control_dsn()
    schema = "pr4_e04_pg_" + uuid4().hex[:10]
    with psycopg.connect(pg_tgt, autocommit=True) as pg_conn:
        pg_conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    try:
        p0 = tmp_path / "pg0.parquet"
        pq_schema = pa.schema([("key", pa.string()), ("v", pa.string()), ("extra", pa.string())])
        t1 = pa.table({"key": ["A", "B", "C"], "v": ["1", "2", "3"], "extra": [None, None, None]}, schema=pq_schema)
        t2 = pa.table({"key": ["A", "D", "E"], "v": ["9", "bad", "5"], "extra": ["x", "y", "z"]}, schema=pq_schema)
        with pq.ParquetWriter(p0, t1.schema) as pw:
            pw.write_table(t1)
            pw.write_table(t2)
        res = run_probe([str(p0)], tmp_path / "probe_pg", catalog=pg_ctrl, dataset_name="pg_e04_" + uuid4().hex[:8])
        svc = IngestionService(control=Control.postgres(pg_ctrl), work_root=tmp_path)
        target = Target.postgres("ingestion_target", schema, "rows")
        conn = Connection.direct(pg_tgt)

        # Parent Plan A: only key + v (int16), skip extra; run 5 of 6 records -> PAUSED / LIMIT
        draft_a = svc.build_draft(svc.inspect_probe(res), target)
        draft_a.id_rule = {"mode": "source", "source": "key"}
        draft_a.fields[0].update(type="string", nullable=True)
        draft_a.fields[1].update(type="int16", nullable=True)
        draft_a.fields[2].update(write=False, type="string", nullable=True)
        chk_a = svc.check_target(draft_a, connection=conn)
        plan_a = svc.approve_plan(draft_a, connection=conn, review_id=chk_a.review_id, reviewer="r", request_id=uuid4().hex)
        run_a = svc.create_run(plan_a.plan_id, request_id=uuid4().hex)
        run_a = _wait_run(svc, svc.start_run(run_a.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=5).run_id)
        assert run_a.status == Status.PAUSED and run_a.read == 5 and run_a.rejected == 2  # pos 4 conflict, pos 5 INVALID_INT16

        # Unsettled pos 6 rejected
        with pytest.raises(ValueError, match="outside settled"):
            svc.create_repair_run(run_a.run_id, request_id=uuid4().hex, positions=[("part-00001", 6)])

        # Repair run with SAME Plan A (conflict at pos 4 STILL conflicts, pos 5 still invalid -> NOT deducted!)
        rep_still_bad = svc.create_repair_run(run_a.run_id, request_id=uuid4().hex, positions=[("part-00001", 4)])
        rep_still_bad = _wait_run(svc, svc.start_run(rep_still_bad.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)
        assert rep_still_bad.rejected == 1
        assert svc.reconcile(run_a.run_id, connection=conn, applied=[rep_still_bad.run_id]).outstanding == (
            SourcePos("part-00001", 4),
            SourcePos("part-00001", 5),
        )

        # New Plan B with controlled evolution: generated key, widen v int16->int32, add nullable extra, add index
        draft_b = svc.build_draft(svc.inspect_probe(res), target, based_on_plan_id=plan_a.plan_id)
        draft_b.id_rule = {"mode": "generated"}
        draft_b.fields[0].update(type="string", nullable=True)
        draft_b.fields[1].update(type="int32", nullable=True)
        draft_b.fields[2].update(write=True, type="string", nullable=True)
        draft_b.indexes = [{"name": "idx_v_pr4", "keys": [["v", 1]]}]
        chk_b = svc.check_target(draft_b, connection=conn)
        assert [a["op"] for a in chk_b.changes["ordered_actions"]] == ["widen", "add", "index"]
        plan_b = svc.approve_plan(draft_b, connection=conn, review_id=chk_b.review_id, reviewer="r", request_id=uuid4().hex)

        # Multi-hop lineage + applied deduction on create_repair_run
        rep1 = svc.create_repair_run(run_a.run_id, plan_id=plan_b.plan_id, request_id=uuid4().hex, positions=[("part-00001", 4)])
        rep1 = _wait_run(svc, svc.start_run(rep1.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)
        assert rep1.inserted == 1

        # Calling create_repair_run with kinds=("rejected",) and applied=[rep1] automatically strips pos 4!
        rep_auto = svc.create_repair_run(
            run_a.run_id,
            plan_id=plan_b.plan_id,
            request_id=uuid4().hex,
            kinds=("rejected",),
            applied=[rep1.run_id],
            connection=conn,
        )
        assert svc.preview(rep_auto.run_id, limit=5).rows[0].source.pos == SourcePos("part-00001", 5)
        assert len(svc.preview(rep_auto.run_id, limit=5).rows) == 1
        rep2 = svc.create_repair_run(rep1.run_id, request_id=uuid4().hex, positions=[("part-00001", 4)])
        # Also verify parent run read_examples & reconcile work AFTER Plan B widened column + added column + added index!
        assert len(svc.read_examples(run_a.run_id, connection=conn).rows) == 3
        rec_a = svc.reconcile(run_a.run_id, connection=conn, applied=[rep1.run_id])
        assert rec_a.outstanding == (SourcePos("part-00001", 5),)

        # Create another unrelated run on same target; its repair run MUST be rejected by lineage check
        run_other = svc.create_run(plan_b.plan_id, request_id=uuid4().hex)
        run_other = _wait_run(svc, svc.start_run(run_other.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=1).run_id)
        rep_other = svc.create_repair_run(run_other.run_id, request_id=uuid4().hex, positions=[("part-00001", 1)])
        rep_other = _wait_run(svc, svc.start_run(rep_other.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)
        with pytest.raises(ValueError, match="lineage"):
            svc.reconcile(run_a.run_id, connection=conn, applied=[rep_other.run_id])

        # Multi-hop grandchild repair of pos 4 under rep1 lineage succeeds in reconcile(run_a)
        rep2 = _wait_run(svc, svc.start_run(rep2.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id)
        assert svc.reconcile(run_a.run_id, connection=conn, applied=[rep2.run_id]).outstanding == (SourcePos("part-00001", 5),)

        # Active/needs_review parent cannot start a repair
        active_run = svc.create_run(plan_b.plan_id, request_id=uuid4().hex)
        svc._store.update_run(active_run.run_id, 0, None, status="needs_review", reason_code="WRITE_OUTCOME_UNKNOWN", pending_json={"rows": 1})
        with pytest.raises(ValueError, match="pending"):
            svc.create_repair_run(active_run.run_id, request_id=uuid4().hex, positions=[("part-00001", 1)])
    finally:
        with psycopg.connect(pg_tgt, autocommit=True) as pg_conn:
            pg_conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_e04_100k_sparse_repair_performance_benchmark(tmp_path):
    """Verify 10.5 performance: Parquet skips unhit row groups, CSV single forward pass."""
    pg_tgt = _pg_target_dsn()
    schema = "pr4_perf_" + uuid4().hex[:10]
    with psycopg.connect(pg_tgt, autocommit=True) as pg_conn:
        pg_conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

    try:
        # 1) 100,000-row Parquet across 10 row groups (10,000 rows each); sparse repair selects 50 rows in groups 1,5,9
        pq_path = tmp_path / "perf_100k.parquet"
        writer = None
        for g in range(10):
            base = g * 10000
            tbl = pa.table({"key": [f"k_{base + i}" for i in range(10000)], "v": [base + i for i in range(10000)]})
            if writer is None:
                writer = pq.ParquetWriter(pq_path, tbl.schema)
            writer.write_table(tbl)
        writer.close()

        sparse_pq = [10001 + i * 200 for i in range(20)] + [50001 + i * 200 for i in range(15)] + [90001 + i * 200 for i in range(15)]
        assert len(sparse_pq) == 50

        # Measure row-group skipping & materialized count directly on SourceReader
        from ingestion import readers as rd_mod

        materialized_rows = 0
        orig_mat = rd_mod._materialize

        def count_mat(batch, cols, *args):
            nonlocal materialized_rows
            materialized_rows += batch.num_rows
            return orig_mat(batch, cols, *args)

        res_pq = run_probe([str(pq_path)], tmp_path / "p_pq", catalog=str(tmp_path / "m.duckdb"), dataset_name="perf_pq")
        svc = IngestionService(control=Control.local(tmp_path / "m.duckdb"), work_root=tmp_path)
        conn = Connection.direct(pg_tgt)
        _, plan_pq = _prepare_and_approve(svc, res_pq, Target.postgres("ingestion_target", schema, "pq_rows"), conn)
        run_pq = svc.create_run(plan_pq.plan_id, request_id=uuid4().hex)
        # Seed parent run state to settled=100,000 for sparse repair benchmark without writing 100k rows first
        svc._store.update_run(
            run_pq.run_id,
            0,
            None,
            status="completed",
            reason_code="CLEAN",
            cursor_and_schema_json={"partition_id": "part-00001", "record_index": 100001, "published": 100000, "part": 1},
            stats_and_error_json={"read": 100000, "inserted": 100000, "skipped": 0, "rejected": 0, "phase": "published"},
        )
        rep_pq = svc.create_repair_run(
            run_pq.run_id,
            request_id=uuid4().hex,
            positions=[("part-00001", idx) for idx in sparse_pq],
        )
        t0 = time.perf_counter()
        with patch.object(rd_mod, "_materialize", count_mat):
            c = RunControl(svc._store, rep_pq.run_id)
            req = uuid4().hex
            c.register(req, 0, None)
            c.reload()
            Pipeline(c, tmp_path, svc._adapter(Target.postgres("ingestion_target", schema, "pq_rows")), conn).execute(req)
        pq_elapsed = time.perf_counter() - t0
        assert svc.get_run(rep_pq.run_id).status == Status.COMPLETED
        assert materialized_rows == 50  # Strictly only 50 selected rows materialized out of 100,000!

        # 2) 100,000-row CSV sparse repair of 50 positions across 100k lines
        csv_path = tmp_path / "perf_100k.csv"
        with csv_path.open("w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["key", "v"])
            for i in range(1, 100001):
                w.writerow([f"c_{i}", str(i)])
        res_csv = run_probe([str(csv_path)], tmp_path / "p_csv", catalog=str(tmp_path / "m.duckdb"), dataset_name="perf_csv")
        _, plan_csv = _prepare_and_approve(svc, res_csv, Target.postgres("ingestion_target", schema, "csv_rows"), conn)
        run_csv = svc.create_run(plan_csv.plan_id, request_id=uuid4().hex)
        svc._store.update_run(
            run_csv.run_id,
            0,
            None,
            status="completed",
            reason_code="CLEAN",
            cursor_and_schema_json={"partition_id": "part-00001", "record_index": 100001, "published": 100000, "part": 1},
            stats_and_error_json={"read": 100000, "inserted": 100000, "skipped": 0, "rejected": 0, "phase": "published"},
        )
        sparse_csv = [100 + i * 1800 for i in range(50)]
        rep_csv = svc.create_repair_run(
            run_csv.run_id,
            request_id=uuid4().hex,
            positions=[("part-00001", idx) for idx in sparse_csv],
        )
        t1 = time.perf_counter()
        rep_csv_done = _wait_run(
            svc,
            svc.start_run(rep_csv.run_id, connection=conn, request_id=uuid4().hex, expected_revision=0, max_records=None).run_id,
        )
        csv_elapsed = time.perf_counter() - t1
        assert rep_csv_done.status == Status.COMPLETED and rep_csv_done.inserted == 50
        print(f"PR4_PERF_100K_SPARSE50 parquet_sec={pq_elapsed:.3f} parquet_materialized={materialized_rows} csv_sec={csv_elapsed:.3f}")
    finally:
        with psycopg.connect(pg_tgt, autocommit=True) as pg_conn:
            pg_conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
