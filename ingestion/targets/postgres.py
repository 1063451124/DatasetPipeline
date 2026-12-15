"""PostgreSQL catalog inspection and approved transactional DDL."""

from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256

from ..models import Target, canonical
from .common import Column, Index, Snapshot, _describe, _wider
from .postgres_values import Projection
from .postgres_write import PostgresWriter


class PostgresAdapter:
    def __init__(self, known_target):
        self.known_target = known_target

    @contextmanager
    def _connect(self, target, connection):
        import psycopg

        try:
            with psycopg.connect(connection.value, autocommit=True) as conn:
                conn.execute("SET client_encoding TO 'UTF8'")
                conn.execute("SET DateStyle TO 'ISO, YMD'")
                db, system = conn.execute("SELECT current_database(), (pg_control_system()).system_identifier::text").fetchone()
                if db != target.database:
                    raise ValueError("INSTANCE_CHANGED")
                yield conn, canonical([db, system])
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
            if state.startswith(("08", "57P")) or state in ("40001", "40P01") or isinstance(exc, psycopg.OperationalError):
                raise ConnectionError("TRANSIENT") from None
            raise RuntimeError("PG_COMMAND") from None

    def inspect(self, target, connection):
        with self._connect(target, connection) as session:
            return self._snapshot(target, *session)

    def _snapshot(self, target, conn, instance):
        row = conn.execute(
            "SELECT c.oid::text, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname=%s AND c.relname=%s", (target.schema, target.name)
        ).fetchone()
        if not row:
            return Snapshot(target, instance)
        oid, kind = row
        blockers = [] if kind in ("r", "p") else ["Unsupported relation"]
        cols = conn.execute(
            "SELECT a.attname, pg_catalog.format_type(a.atttypid,a.atttypmod), NOT a.attnotnull, "
            "a.atthasdef, a.attgenerated, a.attidentity FROM pg_attribute a "
            "WHERE a.attrelid=%s::oid AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum", (oid,)
        ).fetchall()
        aliases = {"smallint": "SMALLINT", "integer": "INTEGER", "bigint": "BIGINT", "text": "TEXT",
                   "boolean": "BOOLEAN", "double precision": "DOUBLE PRECISION", "date": "DATE",
                   "time without time zone": "TIME", "timestamp without time zone": "TIMESTAMP",
                   "timestamp with time zone": "TIMESTAMPTZ", "interval": "INTERVAL", "jsonb": "JSONB"}
        def physical(name):
            return physical(name[:-2]) + "[]" if name.endswith("[]") else aliases.get(name, name.upper())
        columns = tuple(Column(name, physical(typ), nullable, omittable=hasdef or bool(identity))
                        for name, typ, nullable, hasdef, generated, identity in cols)
        if any(c[4] for c in cols):
            blockers.append("Generated columns unsupported")
        constraints = conn.execute(
            "SELECT contype, condeferrable, pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid=%s::oid ORDER BY conname", (oid,)
        ).fetchall()
        pk = conn.execute(
            "SELECT a.attname FROM pg_index i JOIN unnest(i.indkey) WITH ORDINALITY k(attnum,n) ON true "
            "JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum "
            "WHERE i.indrelid=%s::oid AND i.indisprimary ORDER BY k.n", (oid,)
        ).fetchall()
        if any(typ == "p" and deferred for typ, deferred, definition in constraints):
            blockers.append("Deferrable primary key unsupported")
        indexes = []
        idxrows = conn.execute(
            "SELECT ci.relname, i.indisunique, am.amname, i.indpred IS NOT NULL OR i.indexprs IS NOT NULL, "
            "ARRAY(SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY k(attnum,n) "
            "LEFT JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum ORDER BY k.n), "
            "i.indoption::text, i.indisvalid, i.indisready, i.indnkeyatts <> i.indnatts, "
            "EXISTS (SELECT 1 FROM unnest(i.indclass) x(oid) JOIN pg_opclass o ON o.oid=x.oid WHERE NOT o.opcdefault), "
            "pg_get_indexdef(i.indexrelid) "
            "FROM pg_index i JOIN pg_class ci ON ci.oid=i.indexrelid "
            "JOIN pg_am am ON am.oid=ci.relam WHERE i.indrelid=%s::oid AND NOT i.indisprimary ORDER BY ci.relname", (oid,)
        ).fetchall()
        for name, unique, method, complex_index, keys, options, valid, ready, includes, custom_opclass, definition in idxrows:
            opts = [int(x) for x in options.split()]
            pairs = tuple((key or "<expression>", -1 if n < len(opts) and opts[n] & 1 else 1) for n, key in enumerate(keys))
            unsupported = complex_index or not valid or not ready or includes or custom_opclass or any(n not in (0, 3) for n in opts)
            fingerprint = sha256(canonical([definition, valid, ready]).encode()).hexdigest() if unsupported else None
            indexes.append(Index(name, pairs, unique, method, fingerprint))
        triggers = conn.execute("SELECT tgname, pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid=%s::oid AND NOT tgisinternal ORDER BY tgname", (oid,)).fetchall()
        if triggers:
            blockers.append("Triggers unsupported")
        extra = [x for x in constraints if x[0] != "p"]
        if extra:
            blockers.append("Additional constraints unsupported")
        defaults = conn.execute(
            "SELECT a.attname, pg_get_expr(d.adbin, d.adrelid), a.attgenerated, a.attidentity "
            "FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum "
            "WHERE a.attrelid=%s::oid AND a.attnum>0 AND NOT a.attisdropped "
            "AND (d.oid IS NOT NULL OR a.attgenerated <> '' OR a.attidentity <> '') ORDER BY a.attname", (oid,)
        ).fetchall()
        collations = conn.execute(
            "SELECT a.attname, a.attcollation::text FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid "
            "WHERE a.attrelid=%s::oid AND a.attnum>0 AND NOT a.attisdropped "
            "AND a.attcollation <> t.typcollation ORDER BY a.attname", (oid,)
        ).fetchall()
        options = sha256(canonical([constraints, triggers, defaults, collations]).encode()).hexdigest()
        return Snapshot(target, instance, oid, columns, tuple(indexes), tuple(x[0] for x in pk),
                        blockers=tuple(blockers), options_digest=options)

    @contextmanager
    def bind(self, connection, rules, options, recorded=None, *, apply=False, checkpoint=None, read_only=False):
        identity = rules["target_identity"]
        target = Target.from_identity(identity)
        with self._connect(target, connection) as (conn, instance):
            if identity["instance"] != instance:
                raise ValueError("INSTANCE_CHANGED")
            if read_only:
                snap = self._read_only_snapshot(target, conn, instance, rules["approved_changes"], recorded)
                yield PostgresWriter(conn, target, Projection(rules, target), rules["policies"], options, read_only=True)
                return
            snap = self._apply(target, conn, instance, rules["approved_changes"], recorded, apply)
            if checkpoint:
                checkpoint(snap.object_id, len(snap.indexes))
            def validate():
                if self._snapshot(target, conn, instance) != snap:
                    raise ValueError("STRUCTURE_CHANGED")
            yield PostgresWriter(conn, target, Projection(rules, target), rules["policies"], options, validate)

    def _read_only_snapshot(self, target, conn, instance, changes, recorded):
        before = changes["before"]
        after = changes["after"]
        snap = self._snapshot(target, conn, instance)
        expected_oid = (recorded or {}).get("object_id") or before["object_id"]
        if not snap.object_id or (expected_oid and snap.object_id != expected_oid):
            raise ValueError("STRUCTURE_CHANGED")
        if snap.blockers or list(snap.primary_key) != list(after["primary_key"]):
            raise ValueError("STRUCTURE_CHANGED")
        actual_cols = {c.name: c for c in snap.columns}
        for exp in after["columns"]:
            act = actual_cols.get(exp["name"])
            if act is None:
                raise ValueError("STRUCTURE_CHANGED")
            if exp["name"] in ("_id", "run_id"):
                if act.nullable != exp["nullable"] or act.physical != exp["physical"]:
                    raise ValueError("STRUCTURE_CHANGED")
                continue
            if act.physical != exp["physical"] and not _wider(act.physical, exp["physical"]):
                raise ValueError("STRUCTURE_CHANGED")
            if not exp["nullable"] and act.nullable:
                raise ValueError("STRUCTURE_CHANGED")
        return snap

    def _apply(self, target, conn, instance, changes, recorded, apply):
        before = changes["before"]
        after = changes["after"]
        actions = changes["ordered_actions"]
        snap = self._snapshot(target, conn, instance)
        expected_oid = (recorded or {}).get("object_id") or before["object_id"]
        if expected_oid and snap.object_id != expected_oid:
            raise ValueError("STRUCTURE_CHANGED")
        def matches(snapshot, expected):
            actual = asdict(snapshot)
            expected_columns = [{**col, "semantics": ""} for col in expected["columns"]]
            return (canonical(actual["columns"]) == canonical(expected_columns)
                    and canonical(sorted(actual["indexes"], key=lambda i: i["name"]))
                    == canonical(sorted(expected["indexes"], key=lambda i: i["name"]))
                    and list(actual["primary_key"]) == list(expected["primary_key"])
                    and not snapshot.blockers)
        if snap.object_id and matches(snap, after) and (not before["object_id"] or snap.options_digest == before["options_digest"]):
            return snap
        if not apply or not matches(snap, before) or snap.options_digest != before["options_digest"]:
            raise ValueError("STRUCTURE_CHANGED")
        with conn.transaction():
            for action in actions:
                conn.execute(_describe(target, action))
            snap = self._snapshot(target, conn, instance)
            if not matches(snap, after) or before["object_id"] and snap.options_digest != before["options_digest"]:
                raise ValueError("STRUCTURE_CHANGED")
        return snap
