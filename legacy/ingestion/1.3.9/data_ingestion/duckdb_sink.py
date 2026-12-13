"""Write approved rows to existing DuckDB tables in one transaction per batch."""

import json
from contextlib import closing, contextmanager
from pathlib import Path

from .sink import METADATA_TABLES, WriteFailure, metadata_entry, same_molecule

SQL_TYPES = {
    "string": ("VARCHAR",), "boolean": ("BOOLEAN",), "float64": ("DOUBLE",),
    "int8": ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"),
    "uint8": ("UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
              "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"),
    "int16": ("SMALLINT", "INTEGER", "BIGINT", "HUGEINT"),
    "uint16": ("USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT", "INTEGER", "BIGINT", "HUGEINT"),
    "int32": ("INTEGER", "BIGINT", "HUGEINT"),
    "int64": ("BIGINT", "HUGEINT"),
    "object": ("JSON",),
}


def _identifier(name):
    return '"' + name.replace('"', '""') + '"'


def _business_columns(rules):
    target = rules["target"]
    primary_type = "VARCHAR" if target["id_type"] == "string" else "BIGINT"
    columns = {"_id": ((primary_type,), False, None),
               "submission_id": (("VARCHAR",), False, None), "metadata_id": (("VARCHAR",), True, None)}
    for field in [*rules["fields"], *rules["derived"]]:
        if field.get("write", True):
            name, *children = field["path"]
            if children:
                # Leaf descriptions are preserved separately in the approved plan.
                columns[name] = (("JSON",), False, None)
            else:
                kind = field["type"]
                if kind.startswith("array<"):
                    sql_types = tuple(f"{sql}[]" for sql in SQL_TYPES[kind[6:-1]]
                                      if sql not in {"HUGEINT", "UHUGEINT"})
                else:
                    sql_types = SQL_TYPES[kind]
                columns[name] = (sql_types, field["nullable"], field.get("description"))
    if len({name.lower() for name in columns}) != len(columns):
        raise ValueError("DuckDB column names must be distinct without regard to case")
    return columns


def business_ddl(rules):
    """Render SQL for the human who creates the table. This function opens no connection."""
    target = rules["target"]
    if target.get("backend") != "duckdb":
        raise ValueError("生成业务建表 SQL 适用于 DuckDB 目标")
    table = f"{_identifier(target['schema'])}.{_identifier(target['table'])}"
    definitions = []
    comments = []
    if target.get("description"):
        comments.append((f"TABLE {table}", target["description"]))
    for name, (kinds, nullable, description) in _business_columns(rules).items():
        col = _identifier(name)
        definition = f"    {col} {kinds[0]}"
        if name == "_id":
            definition += " PRIMARY KEY"
        elif not nullable:
            definition += " NOT NULL"
        definitions.append(definition)
        if description:
            comments.append((f"COLUMN {table}.{col}", description))
    statements = ["CREATE TABLE " + table + " (\n" + ",\n".join(definitions) + "\n);"]
    for location, description in comments:
        literal = description.replace("'", "''")
        statements.append(f"COMMENT ON {location} IS '{literal}';")
    return "\n".join(statements)


def _tables(run, database):
    rules = run["approval"]["rules"]
    target = rules["target"]
    columns = _business_columns(rules)
    types = {name: kinds for name, (kinds, _, _) in columns.items()}
    nullable_business = {name for name, (_, nullable, _) in columns.items() if nullable}
    nested = {name for name, kinds in types.items() if kinds == ("JSON",)}
    object_arrays = {name for name, kinds in types.items() if kinds == ("JSON[]",)}
    names = []
    definitions = []
    for schema, table, expected, expected_key in (
        (target["schema"], target["table"], types, "_id"),
        (run["connection"]["metadata_schema"], "ingestion_metadata",
         {"metadata_id": {"VARCHAR"}, "kind": {"VARCHAR"}, "dataset_id": {"VARCHAR"},
          "details": {"JSON"}}, "metadata_id"),
        (run["connection"]["metadata_schema"], "ingestion_submissions",
         {"submission_id": {"VARCHAR"}, "run_id": {"VARCHAR"}, "unit": {"INTEGER", "BIGINT"},
          "plan_id": {"VARCHAR"}, "source_id": {"VARCHAR"}, "source_location": {"VARCHAR"},
          "probe_partition_id": {"VARCHAR"}, "run_directory": {"VARCHAR"}, "status": {"VARCHAR"},
          "started_at": {"TIMESTAMP WITH TIME ZONE"}, "completed_at": {"TIMESTAMP WITH TIME ZONE"}}, "submission_id"),
    ):
        qualified = f"{_identifier(schema)}.{_identifier(table)}"
        definition = database.execute(
            "SELECT sql FROM duckdb_tables() WHERE database_name = current_database() AND schema_name = ? AND table_name = ?",
            [schema, table],
        ).fetchone()
        if definition is None:
            raise ValueError(f"Create DuckDB table {qualified} before ingestion")
        fields = database.execute(
            "SELECT column_name, data_type, is_nullable, column_default FROM duckdb_columns() "
            "WHERE database_name = current_database() AND schema_name = ? AND table_name = ?",
            [schema, table],
        ).fetchall()
        actual = {name: kind for name, kind, _, _ in fields}
        may_be_null = {"_id": nullable_business, "submission_id": {"completed_at"}}.get(expected_key, set())
        for name, _, nullable, default in fields:
            if not nullable and name in may_be_null:
                raise ValueError(f"{qualified} requires nullable {name}")
            if name not in expected and not nullable and default is None:
                raise ValueError(f"{qualified}.{name} requires a value; the approved plan omits it")
        for name, allowed in expected.items():
            if name not in actual:
                raise ValueError(f"{qualified} missing column: {name}")
            if actual[name] not in allowed:
                raise ValueError(f"{qualified}.{name} has type {actual[name]}; "
                                 f"expected {' or '.join(sorted(allowed))}")
        primary = database.execute(
            "SELECT constraint_column_names FROM duckdb_constraints() WHERE database_name = current_database() "
            "AND schema_name = ? AND table_name = ? AND constraint_type = 'PRIMARY KEY'",
            [schema, table],
        ).fetchone()
        if primary is None or primary[0] != [expected_key]:
            raise ValueError(f"{qualified} requires a single-column {expected_key} primary key")
        names.append(qualified)
        definitions.append(definition[0])
    return names, definitions, sorted(types), nested, object_arrays


@contextmanager
def open_run(run, *, target_identity, read_only=False, settled_sources=()):
    import duckdb

    target = run["approval"]["rules"]["target"]
    if target["schema"] == run["connection"]["metadata_schema"] and target["table"] in METADATA_TABLES:
        raise ValueError("Choose a business table outside the metadata tables")
    path = Path(run["connection"]["duckdb_path"]).resolve(strict=True)
    if not path.is_file():
        raise ValueError(f"Expected an existing DuckDB database file: {path}")
    with closing(duckdb.connect(str(path), read_only=read_only)) as database:
        stat = path.stat()
        (table, metadata, submissions), definitions, columns, nested, object_arrays = _tables(run, database)
        target_uuid = f"{stat.st_dev}:{stat.st_ino}:{table}"
        identity = json.dumps({"uuid": target_uuid, "definitions": definitions},
                              ensure_ascii=False, sort_keys=True)
        if target_identity is not None and target_identity != identity:
            raise ValueError("The original DuckDB file identity or table definitions changed")
        if settled_sources:
            # A table can be recreated with identical DDL in the same database file.
            # Only require rows already confirmed on disk. A pending batch may have written more.
            ids = [source["submission_id"] for source in settled_sources]
            params = ", ".join("?" for _ in ids)
            actual = dict(database.execute(
                f"SELECT submission_id, count(*) FROM {table} WHERE submission_id IN ({params}) GROUP BY submission_id",
                ids).fetchall())
            submissions_found = dict(database.execute(
                f"SELECT submission_id, source_id FROM {submissions} WHERE run_id = ? AND plan_id = ?",
                [run["run_id"], run["approval"]["confirmation_id"]]).fetchall())
            for source in settled_sources:
                submission_id, counts = source["submission_id"], source["counts"]
                if submissions_found.get(submission_id) != source["source_id"]:
                    raise ValueError(f"Original submission is missing or changed: {submission_id}")
                if actual.get(submission_id, 0) < counts["inserted"] + counts["recovered_existing"]:
                    raise ValueError(f"Previously confirmed rows are missing from {table}, submission {submission_id}")
        yield {"database": database, "table": table, "metadata": metadata, "submissions": submissions,
               "columns": columns, "nested": nested, "object_arrays": object_arrays, "run": run, "target_identity": identity}


def inspect_target(run):
    with open_run(run, target_identity=None, read_only=True) as session:
        return {"status": "present", "table": session["table"], "columns": session["columns"]}


def existing_in_submission(session, ids, submission_id):
    params = ", ".join("?" for _ in ids)
    return {row[0] for row in session["database"].execute(
        f'SELECT "_id" FROM {session["table"]} WHERE submission_id = ? AND "_id" IN ({params})',
        [submission_id, *ids]).fetchall()}


def write_documents(session, documents, canonical_path, *, recovering, raw_molecule=False):
    import duckdb

    database = session["database"]
    columns = session["columns"]
    nested = session["nested"]
    object_arrays = session["object_arrays"]
    table = session["table"]
    column_sql = ", ".join(map(_identifier, columns))
    values_sql = "(" + ", ".join("?" for _ in columns) + ")"
    id_type = session["run"]["approval"]["rules"]["target"]["id_type"]
    statement = f'INSERT INTO {table} ({column_sql}) VALUES '
    conflict = ' ON CONFLICT ("_id") DO NOTHING RETURNING "_id"'
    rows = []
    for index, doc in enumerate(documents):
        if type(doc["_id"]) is not (str if id_type == "string" else int):
            reason = f"Approved DuckDB _id type is {id_type}"
            raise WriteFailure(reason, [{"offset": index, "kind": "write_rejected", "reason": reason}],
                               acknowledged=0)
        row = dict(doc)
        for key in nested:
            row[key] = json.dumps(row[key], ensure_ascii=False, allow_nan=False)
        for key in object_arrays:
            if row[key] is not None:
                row[key] = [json.dumps(item, ensure_ascii=False, allow_nan=False) for item in row[key]]
        rows.append([row.get(key) for key in columns])
    database.execute("BEGIN")
    try:
        inserted = set()
        # Bound the number of placeholders even for wide tables.
        step = max(1, 8192 // len(columns))
        for start in range(0, len(rows), step):
            group = rows[start:start + step]
            returned = database.execute(statement + ", ".join([values_sql] * len(group)) + conflict,
                                        [value for row in group for value in row]).fetchall()
            inserted.update(row[0] for row in returned)
        duplicates = {i for i, doc in enumerate(documents) if doc["_id"] not in inserted}
        recovered = set()
        if recovering and duplicates:
            owners = existing_in_submission(session, [documents[i]["_id"] for i in duplicates], documents[0]["submission_id"])
            recovered = {i for i in duplicates if documents[i]["_id"] in owners}
        if canonical_path and duplicates:
            names = ", ".join("?" for _ in duplicates)
            retained = dict(database.execute(
                f'SELECT "_id", {_identifier(canonical_path[0])} FROM {table} WHERE "_id" IN ({names})',
                [documents[i]["_id"] for i in duplicates],
            ).fetchall())
            for i in sorted(duplicates):
                doc = documents[i]
                saved = retained.get(doc["_id"])
                if len(canonical_path) > 1 and saved is not None:
                    saved = json.loads(saved)
                if not same_molecule({canonical_path[0]: saved}, doc, canonical_path, raw=raw_molecule):
                    reason = "Different canonical molecules share an _id"
                    raise WriteFailure(reason, [{"offset": i, "kind": "conflict", "reason": reason}],
                                       acknowledged=0)
        database.execute("COMMIT")
    except (duckdb.ConstraintException, duckdb.ConversionException) as error:
        database.execute("ROLLBACK")
        # Replay for diagnosis only, then roll back the diagnostic transaction as well.
        database.execute("BEGIN")
        try:
            for offset, row in enumerate(rows):
                try:
                    database.execute(statement + values_sql + conflict, row).fetchall()
                except (duckdb.ConstraintException, duckdb.ConversionException) as row_error:
                    kind = "conflict" if isinstance(row_error, duckdb.ConstraintException) else "write_rejected"
                    raise WriteFailure(str(row_error), [{"offset": offset, "kind": kind, "reason": str(row_error)}],
                                       acknowledged=0) from error
        finally:
            database.execute("ROLLBACK")
        raise
    except Exception:
        database.execute("ROLLBACK")
        raise
    return duplicates, recovered


def submission_counts(session, ids):
    rows = session["database"].execute(
        f'SELECT submission_id, metadata_id, count(*) FROM {session["table"]} '
        'WHERE submission_id IN (SELECT unnest(?::VARCHAR[])) GROUP BY submission_id, metadata_id', [ids]
    ).fetchall()
    return {(submission, source): count for submission, source, count in rows}


def read_examples(session, keys):
    result = []
    columns = session["columns"]
    select_columns = ", ".join(map(_identifier, columns))
    for key in keys:
        cursor = session["database"].execute(
            f'SELECT {select_columns} FROM {session["table"]} WHERE "_id" = ? AND submission_id = ?',
            [key["document_id"], key["submission_id"]],
        )
        row = cursor.fetchone()
        if row is not None:
            document = dict(zip(columns, row))
            for name in session["nested"]:
                document[name] = json.loads(document[name])
            for name in session["object_arrays"]:
                if document[name] is not None:
                    document[name] = [json.loads(item) for item in document[name]]
            result.append({**key, "document": document})
    return result


def _register_metadata(session, entry):
    session["database"].execute(
        f'INSERT INTO {session["metadata"]} (metadata_id, kind, dataset_id, details) VALUES (?, ?, ?, ?) '
        'ON CONFLICT (metadata_id) DO NOTHING',
        [entry["metadata_id"], entry["kind"], entry["dataset_id"],
         json.dumps(entry["details"], ensure_ascii=False, allow_nan=False)],
    )


def register_plan(session, plan):
    _register_metadata(session, metadata_entry("plan", plan))


def register_submission(session, submission):
    session["database"].execute(
        f'INSERT INTO {session["submissions"]} (submission_id, run_id, unit, plan_id, source_id, source_location, '
        'probe_partition_id, run_directory, status, started_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, \'open\', now()) '
        'ON CONFLICT (submission_id) DO NOTHING',
        [submission[k] for k in ("submission_id", "run_id", "unit", "plan_id", "source_id", "source_location",
                                 "probe_partition_id", "run_directory")],
    )


def link_source(session, source, submission_id):
    database = session["database"]
    source_id = source["source_id"]
    database.execute("BEGIN")
    try:
        row = database.execute(
            f'SELECT status FROM {session["submissions"]} WHERE submission_id = ? AND source_id = ? AND plan_id = ? AND run_id = ?',
            [submission_id, source_id, session["run"]["approval"]["confirmation_id"], session["run"]["run_id"]]).fetchone()
        if row not in (("open",), ("completed",)):
            raise ValueError(f"Original submission is missing or changed: {submission_id}")
        _register_metadata(session, metadata_entry("source", source))
        database.execute(
            f'UPDATE {session["table"]} SET metadata_id = ? WHERE submission_id = ? AND metadata_id IS NULL',
            [source_id, submission_id],
        )
        database.execute(
            f'UPDATE {session["submissions"]} SET status = \'completed\', completed_at = now() '
            'WHERE submission_id = ? AND status = \'open\'', [submission_id],
        )
        database.execute("COMMIT")
    except Exception:
        database.execute("ROLLBACK")
        raise
