"""Cross-partition duplicate statistics for configured source ID columns."""
from .models import IdDuplicateCheck, PreparedInputs
from .source import source_id_key, source_relation, verify_file_snapshots


def _identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _query(connection, view: str, group: tuple[str, ...], aliases: dict[str, str],
           partitions: PreparedInputs, evidence_max_chars: int) -> dict:
    keys = [aliases[name] for name in group]
    key_sql = ", ".join(keys)
    present = " AND ".join(f"{key} IS NOT NULL" for key in keys)
    examples = ", ".join(
        f"struct_pack(value := left(CAST({key} AS VARCHAR), {evidence_max_chars}), "
        f"original_length := length(CAST({key} AS VARCHAR)))"
        for key in keys
    )
    total, eligible, repeated, duplicate_rows, samples = connection.execute(f"""
        WITH frequency AS (
            SELECT {key_sql}, ({present}) IS TRUE AS eligible,
                   count(*) AS n, min(part) AS first_part, max(part) AS last_part
            FROM {view} GROUP BY {key_sql}
        )
        SELECT coalesce(sum(n), 0),
               coalesce(sum(n) FILTER (WHERE eligible), 0),
               count(*) FILTER (WHERE eligible AND n > 1),
               coalesce(sum(n) FILTER (WHERE eligible AND n > 1), 0),
               arg_max(struct_pack("values" := list_value({examples}), frequency := n,
                       first_part := first_part, last_part := last_part), n, 3)
                   FILTER (WHERE eligible AND n > 1)
        FROM frequency
    """).fetchone()
    for sample in samples or ():
        for key in ("first_part", "last_part"):
            sample[key] = partitions.snapshots[sample[key]].partition_id
    return {
        "columns": list(group), "eligible_rows": eligible, "missing_input_rows": total - eligible,
        "duplicate_values": repeated, "duplicate_rows": duplicate_rows,
        "excess_rows": duplicate_rows - repeated, "examples": samples or [],
    }


def check_duplicates(connection, inputs: PreparedInputs, id_inputs: list[list[str]],
                     *, mode: str = "full", evidence_max_chars: int = 512) -> IdDuplicateCheck:
    if mode != "full":
        raise ValueError("ID duplicate checking requires a full scan")
    if not id_inputs or any(not group or len(set(group)) != len(group) for group in id_inputs):
        raise ValueError("ID inputs must contain nonempty groups of distinct columns")
    if not 1 <= evidence_max_chars <= 512:
        raise ValueError("evidence_max_chars must be between 1 and 512")
    groups = list(dict.fromkeys(tuple(group) for group in id_inputs))
    names = list(dict.fromkeys(name for group in groups for name in group))
    if set(names) - set(inputs.columns):
        raise ValueError("ID input columns are absent from source")
    if len(inputs.snapshots) != len(inputs.parsers):
        raise ValueError("Partition snapshots and parsers differ")
    aliases = {name: f"key_{index}" for index, name in enumerate(names)}
    sources = []
    for index, (snapshot, parser) in enumerate(zip(inputs.snapshots, inputs.parsers, strict=True)):
        projections = ", ".join(
            f"{source_id_key(_identifier(name), parser)} AS {aliases[name]}" for name in names
        )
        sources.append(f"SELECT {projections}, {index} AS part FROM {source_relation(snapshot.path, parser)}")
    verify_file_snapshots(inputs.snapshots)
    connection.execute("CREATE OR REPLACE TEMP VIEW id_input_rows AS " + " UNION ALL ".join(sources))
    try:
        checks = list(dict.fromkeys([(name,) for name in names] + groups))
        results = [_query(connection, "id_input_rows", group, aliases, inputs, evidence_max_chars)
                   for group in checks]
    finally:
        connection.execute("DROP VIEW id_input_rows")
    verify_file_snapshots(inputs.snapshots)
    return IdDuplicateCheck([list(group) for group in groups], results)
