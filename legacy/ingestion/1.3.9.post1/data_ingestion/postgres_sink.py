"""Write approved rows to existing PostgreSQL tables, using transactional batches."""

import json
from contextlib import contextmanager, nullcontext

from .sink import METADATA_TABLES, WriteFailure, metadata_entry, same_molecule

SQL_TYPES = {
    "string": ("TEXT", "CHARACTER VARYING"),
    "boolean": ("BOOLEAN",),
    "float64": ("DOUBLE PRECISION",),
    "int8": ("SMALLINT", "INTEGER", "BIGINT"),
    "uint8": ("SMALLINT", "INTEGER", "BIGINT"),
    "int16": ("SMALLINT", "INTEGER", "BIGINT"),
    "uint16": ("INTEGER", "BIGINT"),
    "int32": ("INTEGER", "BIGINT"),
    "int64": ("BIGINT",),
    "object": ("JSONB",),
}
COPY_MIN_ROWS = 128

SUBMISSION_FIELDS = ("submission_id", "run_id", "unit", "plan_id", "source_id",
                     "source_location", "probe_partition_id", "run_directory")


def _identifier(name):
    if len(name.encode()) > 63:
        raise ValueError(f"PostgreSQL identifier exceeds 63 UTF-8 bytes: {name}")
    return '"' + name.replace('"', '""') + '"'


def _table(schema, table):
    return f"{_identifier(schema)}.{_identifier(table)}"


def _business_columns(rules):
    primary = SQL_TYPES["string" if rules["target"]["id_type"] == "string" else "int64"]
    columns = {"_id": (primary, False, None), "submission_id": (SQL_TYPES["string"], False, None),
               "metadata_id": (SQL_TYPES["string"], False, None)}
    for field in [*rules["fields"], *rules["derived"]]:
        if not field.get("write", True):
            continue
        name, *children = field["path"]
        if children:
            columns[name] = (SQL_TYPES["object"], False, None)
        else:
            kind = field["type"]
            types = tuple(f"{sql}[]" for sql in SQL_TYPES[kind[6:-1]]) if kind.startswith("array<") else SQL_TYPES[kind]
            columns[name] = (types, field["nullable"], field.get("description"))
    return columns


def business_ddl(rules):
    target = rules["target"]
    table = _table(target["schema"], target["table"])
    columns = []
    descriptions = [(f"TABLE {table}", target.get("description"))]
    for name, (types, nullable, description) in _business_columns(rules).items():
        col = _identifier(name)
        constraint = " PRIMARY KEY" if name == "_id" else "" if nullable else " NOT NULL"
        columns.append(f"    {col} {types[0]}{constraint}")
        descriptions.append((f"COLUMN {table}.{col}", description))
    statements = [f"CREATE TABLE {table} (\n" + ",\n".join(columns) + "\n);"]
    for location, description in descriptions:
        if description:
            if "\x00" in description:
                raise ValueError(f"PostgreSQL comments cannot contain NUL: {location}")
            literal = description.replace("\\", "\\\\").replace("'", "''")
            statements.append(f"COMMENT ON {location} IS E'{literal}';")
    return "\n".join(statements)


def _inspect_table(database, schema, name, columns, primary):
    relation = database.execute(
        "SELECT c.oid, c.relfilenode FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relname = %s AND c.relkind = 'r' AND c.relpersistence = 'p'",
        [schema, name],
    ).fetchone()
    qualified = _table(schema, name)
    if relation is None:
        raise ValueError(f"Create PostgreSQL table {qualified} before ingestion")
    oid, _ = relation
    attributes = database.execute(
        "SELECT a.attname, upper(pg_catalog.format_type(a.atttypid, NULL)), a.attnotnull, "
        "a.atthasdef, a.attidentity, a.attgenerated, "
        "pg_catalog.format_type(a.atttypid, a.atttypmod), a.attcollation "
        "FROM pg_catalog.pg_attribute a WHERE a.attrelid = %s AND a.attnum > 0 "
        "AND NOT a.attisdropped ORDER BY a.attnum", [oid],
    ).fetchall()
    actual = {row[0]: row for row in attributes}
    for column, (types, nullable, _) in columns.items():
        _identifier(column)
        if column not in actual:
            raise ValueError(f"{qualified} missing column: {column}")
        _, kind, required, _, identity, generated, _, _ = actual[column]
        if kind not in types:
            raise ValueError(f"{qualified}.{column} has type {kind}; expected {' or '.join(types)}")
        if nullable and required:
            raise ValueError(f"{qualified}.{column} must allow NULL for this plan")
        if identity == "a" or generated:
            raise ValueError(f"{qualified}.{column} must allow explicitly written values")
    for column, _, required, default, identity, generated, _, _ in attributes:
        if column not in columns and required and not (default or identity or generated):
            raise ValueError(f"{qualified}.{column} requires a value; the approved plan omits it")
    key = database.execute(
        "SELECT c.condeferrable, a.attname FROM pg_catalog.pg_constraint c "
        "JOIN pg_catalog.pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1] "
        "WHERE c.conrelid = %s AND c.contype = 'p' AND cardinality(c.conkey) = 1", [oid],
    ).fetchone()
    if key != (False, primary):
        raise ValueError(f"{qualified} requires a single-column, nondeferrable {primary} primary key")
    constraints = database.execute(
        "SELECT conname, pg_catalog.pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint "
        "WHERE conrelid = %s ORDER BY conname", [oid],
    ).fetchall()
    unique_indexes = database.execute(
        "SELECT pg_catalog.pg_get_indexdef(indexrelid) FROM pg_catalog.pg_index "
        "WHERE indrelid = %s AND indisunique AND indisvalid ORDER BY indexrelid", [oid],
    ).fetchall()
    return qualified, (relation, attributes, constraints, unique_indexes)


def _write_mode(database, requested):
    if requested == "values":
        return "values"
    can_copy = database.execute(
        "SELECT has_database_privilege(current_database(), 'TEMP')"
    ).fetchone()[0]
    if not can_copy and requested == "copy":
        raise ValueError("PostgreSQL COPY mode requires TEMP on the database")
    return "copy" if can_copy else "values"


@contextmanager
def open_run(run, *, target_identity, read_only=False, settled_sources=()):
    import psycopg

    rules = run["approval"]["rules"]
    target, connection = rules["target"], run["connection"]
    meta = connection["metadata_schema"]
    if target["schema"] == meta and target["table"] in METADATA_TABLES:
        raise ValueError("Choose a business table outside the metadata tables")
    business_columns = _business_columns(rules)
    metadata_columns = {name: (SQL_TYPES["object" if name == "details" else "string"], False, None)
                        for name in ("metadata_id", "kind", "dataset_id", "details")}
    submission_columns = {name: (SQL_TYPES["int32" if name == "unit" else "string"], False, None)
                          for name in (*SUBMISSION_FIELDS, "status")}
    for column in ("started_at", "completed_at"):
        submission_columns[column] = (("TIMESTAMP WITH TIME ZONE",), column == "completed_at", None)
    with psycopg.connect(connection["postgres_dsn"], autocommit=True, connect_timeout=5,
                         application_name="data-ingestion") as database:
        if read_only:
            database.read_only = True
        (table, business), (metadata, metadata_def), (submissions, submissions_def) = [
            _inspect_table(database, schema, name, fields, primary) for schema, name, fields, primary in (
                (target["schema"], target["table"], business_columns, "_id"),
                (meta, "ingestion_metadata", metadata_columns, "metadata_id"),
                (meta, "ingestion_submissions", submission_columns, "submission_id"),
            )
        ]
        server = database.execute(
            "SELECT current_database(), oid, inet_server_addr()::text, inet_server_port() "
            "FROM pg_catalog.pg_database WHERE datname = current_database()"
        ).fetchone()
        identity = json.dumps({"database": server, "tables": [business, metadata_def, submissions_def]},
                              ensure_ascii=False, sort_keys=True)
        if target_identity is not None and target_identity != identity:
            raise ValueError("The original PostgreSQL database or table definition changed")
        if settled_sources:
            saved = dict(database.execute(
                f"SELECT submission_id, source_id FROM {submissions} WHERE run_id = %s AND plan_id = %s",
                [run["run_id"], run["approval"]["confirmation_id"]],
            ).fetchall())
            for item in settled_sources:
                if saved.get(item["submission_id"]) != item["source_id"]:
                    raise ValueError(f"Original submission is missing or changed: {item['submission_id']}")
        mode = "values" if read_only else _write_mode(database, run["settings"].get("postgres_write_mode", "values"))
        yield {"database": database, "table": table, "metadata": metadata, "submissions": submissions,
               "columns": tuple(business_columns), "business_columns": business_columns, "run": run,
               "target_identity": identity, "source_ids": {}, "postgres_write_mode": mode,
               "actual_types": {row[0]: row[6] for row in business[1]}}


def inspect_target(run):
    with open_run(run, target_identity=None, read_only=True) as session:
        mode = _write_mode(session["database"], run["settings"].get("postgres_write_mode", "values"))
        return {"status": "present", "table": session["table"], "columns": list(session["columns"]),
                "write_strategy": "postgresql-" + mode}


def _ids_for_query(ids):
    # BSON staging decodes large integers as bson.Int64. Psycopg arrays need
    # elements of a single Python type, including when the values fit different widths.
    return [int(key) for key in ids] if ids and isinstance(ids[0], int) else ids


def existing_in_submission(session, ids, submission_id):
    return {row[0] for row in session["database"].execute(
        f'SELECT "_id" FROM {session["table"]} WHERE "_id" = ANY(%s) AND submission_id = %s',
        [_ids_for_query(ids), submission_id],
    ).fetchall()}


def _create_copy_stage(session):
    database, columns, types = session["database"], session["columns"], session["actual_types"]
    names = [f"c{i}" for i in range(len(columns))]
    definitions = ", ".join(f"{name} {types[column]}" for name, column in zip(names, columns))
    database.execute(
        f"CREATE TEMP TABLE ingestion_batch (ordinal BIGINT, {definitions}) ON COMMIT DELETE ROWS"
    )
    cursor = database.execute("SELECT * FROM pg_temp.ingestion_batch LIMIT 0")
    return ", ".join(names), [column.type_code for column in cursor.description]


def write_documents(session, documents, canonical_path, *, recovering, raw_molecule=False):
    from psycopg import DataError, IntegrityError
    from psycopg.types.json import Jsonb

    if not documents:
        return set(), set()
    database, table, columns = session["database"], session["table"], session["columns"]
    measure = session.get("measure", nullcontext)
    primary = session["run"]["approval"]["rules"]["target"]["id_type"]
    casts = [session["business_columns"][name][0][0] for name in columns]
    rows = []
    for offset, doc in enumerate(documents):
        key = doc["_id"]
        if not (isinstance(key, str) if primary == "string" else isinstance(key, int) and not isinstance(key, bool)):
            reason = f"Approved PostgreSQL _id type is {primary}"
            raise WriteFailure(reason, [{"offset": offset, "kind": "write_rejected", "reason": reason}], acknowledged=0)
        row = {**doc, "metadata_id": session["source_ids"][doc["submission_id"]]}
        values = []
        for name, kind in zip(columns, casts):
            value = row.get(name)
            if value is not None:
                if kind == "JSONB":
                    value = Jsonb(value)
                elif kind == "JSONB[]":
                    value = [Jsonb(item) for item in value]
                elif kind in {"SMALLINT[]", "INTEGER[]", "BIGINT[]"}:
                    value = [int(item) for item in value]
                elif kind in {"SMALLINT", "INTEGER", "BIGINT"}:
                    value = int(value)
            values.append(value)
        rows.append(values)

    names = ", ".join(map(_identifier, columns))
    use_copy = session.get("postgres_write_mode") == "copy" and len(rows) >= COPY_MIN_ROWS
    if use_copy and "copy_stage" not in session:
        session["copy_stage"] = _create_copy_stage(session)
    conflict = ' ON CONFLICT ("_id") DO NOTHING RETURNING "_id"'
    # PostgreSQL needs an explicit element type for empty lists. Use the column type
    # for all list placeholders and let the destination enforce its own constraints.
    pattern = "(" + ", ".join(f"%s::{kind}" if kind.endswith("[]") else "%s" for kind in casts) + ")"

    def insert(group):
        values = ", ".join([pattern] * len(group))
        return database.execute(
            f"INSERT INTO {table} ({names}) VALUES {values}" + conflict,
            [value for row in group for value in row],
        ).fetchall()

    duplicates, recovered = set(), set()
    try:
        with measure("postgres_insert_confirm"), database.transaction():
            database.execute("SET CONSTRAINTS ALL IMMEDIATE")
            if use_copy:
                staged_columns, type_oids = session["copy_stage"]
                with measure("postgres_copy_to_stage"), database.cursor().copy(
                    "COPY pg_temp.ingestion_batch FROM STDIN"
                ) as stream:
                    stream.set_types(type_oids)
                    for ordinal, row in enumerate(rows):
                        stream.write_row((ordinal, *row))
                with measure("postgres_merge"):
                    inserted = {key for key, in database.execute(
                        f"INSERT INTO {table} ({names}) "
                        f"SELECT {staged_columns} FROM pg_temp.ingestion_batch ORDER BY ordinal" + conflict
                    ).fetchall()}
            else:
                with measure("postgres_values_insert"):
                    inserted = set()
                    step = max(1, 8192 // len(columns))
                    for start in range(0, len(rows), step):
                        inserted.update(key for key, in insert(rows[start:start + step]))
            duplicates = {i for i, doc in enumerate(documents) if doc["_id"] not in inserted}
            ids = [documents[i]["_id"] for i in sorted(duplicates)]
            if recovering and ids:
                owned = existing_in_submission(session, ids, documents[0]["submission_id"])
                recovered = {i for i in duplicates if documents[i]["_id"] in owned}
            if canonical_path and ids:
                field = _identifier(canonical_path[0])
                retained = dict(database.execute(
                    f'SELECT "_id", {field} FROM {table} WHERE "_id" = ANY(%s)', [_ids_for_query(ids)],
                ).fetchall())
                for i in sorted(duplicates):
                    doc = documents[i]
                    if not same_molecule({canonical_path[0]: retained.get(doc["_id"])}, doc, canonical_path,
                                         raw=raw_molecule):
                        reason = "Different canonical molecules share an _id"
                        raise WriteFailure(reason, [{"offset": i, "kind": "conflict", "reason": reason}], acknowledged=0)
    except (DataError, IntegrityError) as error:
        if len(rows) == 1:
            raise _row_failure(0, error) from error
        if session["run"]["settings"].get("quarantine_write_errors"):
            # The transaction rolled back. Splitting the batch locates the failing rows.
            raise WriteFailure(str(error), [], acknowledged=0) from error
        # Strict mode reports the first failing input and rolls back the diagnostic write.
        with database.transaction(force_rollback=True):
            database.execute("SET CONSTRAINTS ALL IMMEDIATE")
            for offset, row in enumerate(rows):
                try:
                    insert([row])
                except (DataError, IntegrityError) as row_error:
                    raise _row_failure(offset, row_error) from error
        raise
    return duplicates, recovered


def write_isolated(session, documents, canonical_path, *, raw_molecule):
    """Replay the smaller parts in source order. Commit any part that succeeds."""
    duplicates, recovered, rejected = set(), set(), {}
    count = len(documents)
    middle = count // 2
    blocks = [(middle, count), (0, middle)] if count > 1 else [(0, count)]
    measure = session.get("measure", nullcontext)
    with measure("postgres_isolate"):
        while blocks:
            start, stop = blocks.pop()
            try:
                repeated, owned = write_documents(session, documents[start:stop], canonical_path,
                                                   recovering=True, raw_molecule=raw_molecule)
            except WriteFailure as error:
                if not error.row_rejected:
                    for item in error.failures:
                        item["offset"] += start
                    raise
                if stop - start == 1:
                    rejected[start], = error.failures
                else:
                    middle = start + (stop - start) // 2
                    blocks.extend(((middle, stop), (start, middle)))
            else:
                duplicates.update(start + i for i in repeated)
                recovered.update(start + i for i in owned)
    return duplicates, recovered, rejected


def _row_failure(offset, error):
    reason = str(error)
    return WriteFailure(reason, [{"offset": offset, "kind": "write_rejected", "reason": reason,
                                  "code": error.sqlstate}], acknowledged=0)


def register_plan(session, plan):
    _register_metadata(session, metadata_entry("plan", plan))


def register_source(session, source):
    _register_metadata(session, metadata_entry("source", source))


def _register_metadata(session, entry):
    from psycopg.types.json import Jsonb

    session["database"].execute(
        f'INSERT INTO {session["metadata"]} (metadata_id, kind, dataset_id, details) VALUES (%s, %s, %s, %s) '
        'ON CONFLICT (metadata_id) DO NOTHING',
        [entry["metadata_id"], entry["kind"], entry["dataset_id"], Jsonb(entry["details"])],
    )


def register_submission(session, submission):
    names = ", ".join(SUBMISSION_FIELDS)
    values = ", ".join(["%s"] * len(SUBMISSION_FIELDS))
    session["database"].execute(
        f"INSERT INTO {session['submissions']} ({names}, status, started_at) "
        f"VALUES ({values}, 'open', now()) ON CONFLICT (submission_id) DO NOTHING",
        [submission[k] for k in SUBMISSION_FIELDS],
    )


def link_source(session, source, submission_id):
    table = session["submissions"]
    affected = session["database"].execute(
        f"UPDATE {table} SET status = 'completed', completed_at = coalesce(completed_at, now()) "
        "WHERE submission_id = %s AND source_id = %s AND plan_id = %s AND run_id = %s "
        "AND status IN ('open', 'completed') RETURNING submission_id",
        [submission_id, source["source_id"], session["run"]["approval"]["confirmation_id"], session["run"]["run_id"]],
    ).fetchone()
    if affected is None:
        raise ValueError(f"Original submission is missing or changed: {submission_id}")


def submission_counts(session, ids):
    rows = session["database"].execute(
        f'SELECT submission_id, metadata_id, count(*) FROM {session["table"]} '
        'WHERE submission_id = ANY(%s::text[]) GROUP BY submission_id, metadata_id', [ids],
    ).fetchall()
    return {(submission, source): count for submission, source, count in rows}


def read_examples(session, keys):
    result = []
    columns = session["columns"]
    names = ", ".join(map(_identifier, columns))
    for key in keys:
        row = session["database"].execute(
            f'SELECT {names} FROM {session["table"]} WHERE "_id" = %s AND submission_id = %s',
            [key["document_id"], key["submission_id"]],
        ).fetchone()
        if row is not None:
            result.append({**key, "document": dict(zip(columns, row))})
    return result


def retryable(error):
    from psycopg import OperationalError

    seen = set()
    while error is not None and id(error) not in seen:
        seen.add(id(error))
        if isinstance(error, OperationalError):
            code = error.sqlstate
            if code is None or code.startswith("08") or code in {"40001", "40P01", "57P01", "57P02", "57P03"}:
                return True
        error = error.__cause__ or error.__context__
    return False
