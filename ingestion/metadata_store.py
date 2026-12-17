"""Short control transactions. Catalog owns all source and observation SQL."""

import json
import sys
import threading
import time
from dataclasses import replace
from contextlib import contextmanager, nullcontext
from pathlib import Path
from uuid import uuid4

from .models import Page, Plan, RunSummary, Status, Target, canonical, digest, sanitize_text

DDL = """
CREATE TABLE IF NOT EXISTS metadata.ingestion_plans (
 plan_id VARCHAR PRIMARY KEY,
 observation_id VARCHAR NOT NULL REFERENCES metadata.probe_observations(observation_id),
 based_on_plan_id VARCHAR, approval_request_id VARCHAR NOT NULL UNIQUE,
 plan_version INTEGER NOT NULL, plan_json {J} NOT NULL, plan_digest VARCHAR NOT NULL,
 reviewer VARCHAR NOT NULL, created_at TIMESTAMPTZ NOT NULL);
CREATE INDEX IF NOT EXISTS idx_ingestion_plan_obs ON metadata.ingestion_plans(observation_id, created_at);
CREATE TABLE IF NOT EXISTS metadata.ingestion_runs (
 run_id VARCHAR PRIMARY KEY, plan_id VARCHAR NOT NULL REFERENCES metadata.ingestion_plans(plan_id),
 parent_run_id VARCHAR, create_request_id VARCHAR NOT NULL UNIQUE,
 status VARCHAR NOT NULL CHECK(status IN
 ('prepared','running','retry_wait','paused','needs_review','failed','completed')),
 reason_code VARCHAR, revision BIGINT NOT NULL DEFAULT 0, owner_id VARCHAR,
 pause_requested BOOLEAN NOT NULL DEFAULT FALSE,
 options_json {J} NOT NULL, cursor_and_schema_json {J} NOT NULL, pending_json {J},
 stats_and_error_json {J} NOT NULL, created_at TIMESTAMPTZ NOT NULL,
 updated_at TIMESTAMPTZ NOT NULL, finished_at TIMESTAMPTZ);
CREATE INDEX IF NOT EXISTS idx_ingestion_run_plan ON metadata.ingestion_runs(plan_id, created_at);
"""
PLAN = """plan_id, observation_id, based_on_plan_id, approval_request_id, plan_version,
          plan_json, plan_digest, reviewer"""
RUN = """r.run_id,r.plan_id,r.revision,r.status,r.reason_code,r.options_json,
         r.cursor_and_schema_json,r.pending_json,r.stats_and_error_json,r.owner_id,r.pause_requested,
         r.parent_run_id"""
TAG = "__ingestion_jsonb_v1__"


def _major_minor(value):
    if isinstance(value, (tuple, list)):
        if len(value) < 2 or not all(type(x) is int for x in value[:2]):
            raise RuntimeError("Requires CPython 3.10 and DuckDB 1.5.x")
        return (value[0], value[1])
    if isinstance(value, str):
        parts = value.strip().split(".")
        if len(parts) < 2:
            raise RuntimeError("Requires CPython 3.10 and DuckDB 1.5.x")
        try:
            major = int(parts[0])
            digits = ""
            for ch in parts[1]:
                if ch.isdigit():
                    digits += ch
                else:
                    break
            if not digits:
                raise ValueError
            return (major, int(digits))
        except ValueError:
            raise RuntimeError("Requires CPython 3.10 and DuckDB 1.5.x") from None
    raise RuntimeError("Requires CPython 3.10 and DuckDB 1.5.x")


def verify_runtime(impl=None, python_version=None, duckdb_version=None):
    actual_impl = sys.implementation.name if impl is None else impl
    actual_py = sys.version_info[:2] if python_version is None else _major_minor(python_version)
    if duckdb_version is None:
        import duckdb

        duckdb_version = duckdb.__version__
    actual_duckdb = _major_minor(duckdb_version)
    if actual_impl != "cpython" or actual_py != (3, 10) or actual_duckdb != (1, 5):
        raise RuntimeError("Requires CPython 3.10 and DuckDB 1.5.x")


def _encode(value, pg):
    raw = canonical(value)
    if pg and ("\\u0000" in raw or TAG in raw):
        return canonical({TAG: raw})
    return raw


def _decode(value, pg):
    if not pg:
        return json.loads(value)
    if isinstance(value, dict) and set(value) == {TAG}:
        return json.loads(value[TAG])
    return value


def _plan(row, pg):
    if not row:
        raise KeyError("Unknown plan")
    payload = _decode(row[5], pg)
    plan = Plan(*row[:5], canonical(payload), *row[6:])
    if (
        plan.plan_digest != digest(plan.plan_json)
        or payload["format_version"] != plan.plan_version
        or plan.plan_version != 2
        or payload["source_binding"]["observation_id"] != plan.observation_id
    ):
        raise ValueError("Invalid stored plan")
    return plan


class MetadataStore:
    def __init__(self, control):
        verify_runtime()
        from dataset_catalog import open_catalog

        self.pg = control.mode == "postgres"
        self.control = control
        # The worker issues two short control updates per package; reconnecting
        # each time adds TCP/auth round trips to every batch. Reuse one
        # connection per store, serialized because the service shares the store.
        self._pg_conn = None
        self._pg_lock = threading.RLock()
        if not self.pg:
            Path(control.value).parent.mkdir(parents=True, exist_ok=True)
        try:
            if self.pg and not control.value.startswith(("postgres://", "postgresql://")):
                from dataset_catalog.postgres_store import PostgresCatalog

                self.catalog = PostgresCatalog(control.value)
            else:
                self.catalog = open_catalog(control.value)
        except Exception as exc:
            raise RuntimeError(
                sanitize_text(f"Catalog init failed ({type(exc).__name__})", (control.value,))
            ) from None
        self.catalog_call("ensure_schema")
        with self._session(write=True) as query:
            if self.pg:
                query("SELECT pg_advisory_xact_lock(718293645102938476)")
            for sql in DDL.format(J="JSONB" if self.pg else "JSON").split(";"):
                if sql.strip():
                    query(sql)
            query(f"SELECT {PLAN},created_at FROM metadata.ingestion_plans LIMIT 0")
            query(f"""SELECT {RUN},create_request_id,created_at,updated_at,finished_at
                      FROM metadata.ingestion_runs r LIMIT 0""")

    def _lock(self):
        from filelock import FileLock

        return nullcontext() if self.pg else FileLock(self.control.value + ".probe.lock", timeout=30)

    def catalog_call(self, method, *args):
        try:
            with self._lock():
                return getattr(self.catalog, method)(*args)
        except Exception as exc:
            if not self.pg:
                raise
            if getattr(exc, "sqlstate", "") and str(exc.sqlstate).startswith("28") or "authentication failed" in str(exc).lower():
                raise RuntimeError("AUTH") from None
            raise RuntimeError(f"Catalog {method} failed ({type(exc).__name__})") from None

    @contextmanager
    def _session(self, write=False):
        if self.pg:
            import psycopg

            with self._pg_lock:
                try:
                    conn = self._pg_conn
                    if conn is None or conn.closed or conn.broken:
                        conn = psycopg.connect(self.control.value)
                        self._pg_conn = conn
                except psycopg.Error as exc:
                    state = exc.sqlstate or ""
                    msg = str(exc).lower()
                    if (
                        state.startswith("28")
                        or "authentication failed" in msg
                        or ("role " in msg and "does not exist" in msg)
                        or "no pg_hba.conf" in msg
                    ):
                        raise RuntimeError("AUTH") from None
                    raise RuntimeError(f"Control connection failed ({type(exc).__name__})") from None
                except Exception as exc:
                    raise RuntimeError(f"Control connection failed ({type(exc).__name__})") from None
                try:
                    with conn as con:
                        yield lambda sql, args=(): con.execute(sql.replace("?", "%s"), args)
                except psycopg.Error:
                    # Drop the connection so a broken socket or aborted session
                    # cannot poison the next short transaction.
                    self._pg_conn = None
                    try:
                        conn.close()
                    except Exception:
                        pass
                    raise
            return
        import duckdb

        path = self.control.value.replace("'", "''")
        mode = "" if write else " (READ_ONLY)"
        with self._lock(), duckdb.connect(":memory:") as con:
            for attempt in range(10):
                try:
                    con.execute(f"ATTACH '{path}' AS catalog_db{mode}")
                    break
                except duckdb.IOException as exc:
                    if "lock" not in str(exc).lower() or attempt == 9:
                        raise
                    time.sleep(0.1 * (attempt + 1))
            con.execute("USE catalog_db")
            con.execute("BEGIN")
            yield con.execute
            con.execute("COMMIT")

    def get_plan(self, plan_id):
        with self._session() as q:
            row = q(f"SELECT {PLAN} FROM metadata.ingestion_plans WHERE plan_id=?", [plan_id]).fetchone()
        return _plan(row, self.pg)

    def save_plan(self, plan):
        payload = plan.payload
        if plan.based_on_plan_id:
            parent = self.get_plan(plan.based_on_plan_id).payload["target_identity"]
            target = payload["target_identity"]
            if (
                Target.from_identity(parent) != Target.from_identity(target)
                or parent["instance"] != target["instance"]
                or (
                    parent["object_id"]
                    and target["object_id"]
                    and parent["object_id"] != target["object_id"]
                )
            ):
                raise ValueError("Incompatible parent plan target")
        args = (
            plan.plan_id,
            plan.observation_id,
            plan.based_on_plan_id,
            plan.approval_request_id,
            plan.plan_version,
            _encode(payload, self.pg),
            plan.plan_digest,
            plan.reviewer,
        )
        with self._session(write=True) as q:
            q(
                f"""INSERT INTO metadata.ingestion_plans ({PLAN},created_at)
                  VALUES (?,?,?,?,?,?,?,?,now()) ON CONFLICT DO NOTHING""",
                args,
            )
            rows = q(
                f"""SELECT {PLAN} FROM metadata.ingestion_plans
                         WHERE approval_request_id=? OR plan_id=?""",
                [args[3], args[0]],
            ).fetchall()
            if len(rows) != 1:
                raise ValueError("Plan identity conflict")
            saved = _plan(rows[0], self.pg)
            if saved != replace(plan, plan_id=saved.plan_id):
                raise ValueError("Approval request conflict")
        return saved

    def create_run(
        self,
        plan_id,
        *,
        request_id,
        options=None,
        document_limit=None,
        parent_run_id=None,
        selection=None,
    ):
        parts = self.get_plan(plan_id).payload["source_binding"]["partitions"]
        options = {} if options is None else dict(options)
        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("Missing create request ID")
        if options.keys() - {"package_rows", "max_bytes", "workers", "max_rejected", "max_document_bytes"}:
            raise ValueError("Unknown run option")
        for name, value in options.items():
            if type(value) is not int or value < (0 if name == "max_rejected" else 1):
                raise ValueError("Invalid run option")
        explicit = set(options)
        with self._session(write=True) as q:
            existing = q(
                f"SELECT {RUN} FROM metadata.ingestion_runs r WHERE create_request_id=?", [request_id]
            ).fetchone()
            stored = _decode(existing[5], self.pg) if existing is not None else {}
            # Idempotent replay: omitted options inherit the frozen run's values
            # so a changed default never turns the same request into a conflict.
            for name in ("package_rows", "max_bytes", "max_document_bytes"):
                if name not in explicit and name in stored:
                    options[name] = stored[name]
            # Bytes are the real limit (max_bytes / max_document_bytes); the row cap
            # only needs to stay above one target write batch for small documents.
            # Each package pays fixed costs (control-store commit, outcome fragment,
            # one insert_many / COPY), but read_batch materializes up to package_rows
            # Python source rows before transform, so a very large row cap multiplies
            # worker memory on nested columns (and ordered-insert retry suffix length).
            # 8192 is 2x the old default while staying bounded for 32 GiB hosts.
            options.setdefault("package_rows", 8192)
            options.setdefault("max_bytes", 32 << 20)
            options.setdefault("max_document_bytes", 8 << 20)
            if options["max_document_bytes"] > options["max_bytes"] or (
                document_limit is not None and options["max_document_bytes"] > document_limit
            ):
                raise ValueError("Invalid document budget")
            if selection is not None:
                if not selection or not parent_run_id:
                    raise ValueError("Repair run requires parent_run_id and non-empty selection")
                options.update(
                    expected=len(selection),
                    format_version=2,
                    repair=True,
                    selection_digest=digest(canonical([list(p) for p in selection])),
                )
                cursor = {"partition_id": selection[0].partition_id, "record_index": selection[0].record_index}
                reason = "REPAIR"
            else:
                options.update(expected=sum(p["expected_rows"] for p in parts), format_version=2)
                cursor = {"partition_id": parts[0]["partition_id"], "record_index": 1}
                reason = "NEW"
            if existing is None:
                q(
                    """INSERT INTO metadata.ingestion_runs (run_id,plan_id,parent_run_id,create_request_id,status,
                     reason_code,options_json,cursor_and_schema_json,stats_and_error_json,created_at,updated_at)
                     VALUES (?,?,?,?,'prepared',?,?,?,?,now(),now()) ON CONFLICT DO NOTHING""",
                    (
                        uuid4().hex,
                        plan_id,
                        parent_run_id,
                        request_id,
                        reason,
                        _encode(options, self.pg),
                        _encode(cursor, self.pg),
                        "{}",
                    ),
                )
                row = q(
                    f"SELECT {RUN} FROM metadata.ingestion_runs r WHERE create_request_id=?", [request_id]
                ).fetchone()
            else:
                row = existing
            if (
                not row
                or row[1] != plan_id
                or row[11] != parent_run_id
                or _decode(row[5], self.pg) != options
            ):
                raise ValueError("Run request conflict")
        return self._summary(row)

    def _summary(self, row):
        options, cursor, stats = (_decode(row[i], self.pg) for i in (5, 6, 8))
        budget = None if row[3] == Status.PREPARED else cursor.get("budget")
        counts = [stats.get(k, 0) for k in ("read", "inserted", "skipped", "rejected")]
        return RunSummary(
            *row[:3],
            Status(row[3]),
            row[4],
            stats.get("phase", "prepared"),
            *counts,
            options["expected"] - counts[0],
            stats.get("outstanding", counts[3]),
            stats.get("unchecked_skipped", 0),
            budget,
            stats.get("retry_at"),
            row[11],
            tuple(sorted(stats.get("stage_ns", {}).items())),
        )

    def get_run(self, run_id):
        with self._session() as q:
            row = q(f"SELECT {RUN} FROM metadata.ingestion_runs r WHERE run_id=?", [run_id]).fetchone()
        if not row:
            raise KeyError("Unknown run")
        return self._summary(row)

    def list_runs(self, *, source_id=None, status=None, offset=0, limit=100):
        if offset < 0 or limit < 1:
            raise ValueError("Invalid page")
        sql = """FROM metadata.ingestion_runs r JOIN metadata.ingestion_plans p USING(plan_id)
                 JOIN metadata.probe_observations o USING(observation_id) WHERE TRUE"""
        args = []
        for column, value in (("o.source_id", source_id), ("r.status", status)):
            if value is not None:
                sql += f" AND {column}=?"
                args.append(value.value if isinstance(value, Status) else value)
        with self._session() as q:
            count = q("SELECT count(*) " + sql, args).fetchone()[0]
            rows = q(
                f"SELECT {RUN} {sql} ORDER BY r.created_at DESC,r.run_id LIMIT ? OFFSET ?",
                [*args, limit, offset],
            ).fetchall()
        return Page(tuple(self._summary(row) for row in rows), count)

    def update_run(self, run_id, revision, expected_owner, **changes):
        allowed = {
            "status",
            "reason_code",
            "owner_id",
            "pause_requested",
            "cursor_and_schema_json",
            "pending_json",
            "stats_and_error_json",
            "finished_at",
        }
        if "status" in changes:
            changes["status"] = Status(changes["status"]).value
        if not changes or changes.keys() - allowed:
            raise ValueError("Invalid run patch")
        sets = ", ".join(f"{k}=?" for k in changes)
        args = [
            _encode(v, self.pg) if k.endswith("_json") and v is not None else v for k, v in changes.items()
        ]
        with self._session(write=True) as q:
            row = q(
                f"""UPDATE metadata.ingestion_runs SET {sets}, revision=revision+1, updated_at=now()
                        WHERE run_id=? AND revision=? AND owner_id IS NOT DISTINCT FROM ?
                          AND status <> 'completed'
                        RETURNING revision""",
                [*args, run_id, revision, expected_owner],
            ).fetchone()
        if not row:
            raise ValueError("Stale revision or owner")
        return row[0]

    def load_run(self, run_id):
        with self._session() as q:
            row = q(f"SELECT {RUN} FROM metadata.ingestion_runs r WHERE run_id=?", [run_id]).fetchone()
        if not row:
            raise KeyError("Unknown run")
        return dict(
            summary=self._summary(row),
            owner=row[9],
            pause=row[10],
            **{
                name: _decode(row[i], self.pg) if row[i] is not None else None
                for i, name in enumerate(("options", "cursor", "pending", "stats"), 5)
            },
        )

    def known_target(self, instance, object_id):
        """Match only an observed UUID. An approved create action carries no such UUID."""
        if not object_id:
            return False
        with self._session() as q:
            for table, column in (
                ("ingestion_runs", "cursor_and_schema_json"),
                ("ingestion_plans", "plan_json"),
            ):
                if self.pg:
                    doc = f"coalesce(({column}->>'{TAG}')::json,{column}::json)"

                    def field(key):
                        return f"({doc})->'target_identity'->>'{key}'"
                else:

                    def field(key):
                        return f"json_extract_string({column}, '$.target_identity.{key}')"

                if q(
                    f"""SELECT 1 FROM metadata.{table}
                         WHERE {field("instance")}=? AND {field("object_id")}=? LIMIT 1""",
                    [instance, object_id],
                ).fetchone():
                    return True
        return False

    def approval(self, request):
        with self._session() as q:
            row = q(
                f"SELECT {PLAN} FROM metadata.ingestion_plans WHERE approval_request_id=?", [request]
            ).fetchone()
        return _plan(row, self.pg) if row else None
