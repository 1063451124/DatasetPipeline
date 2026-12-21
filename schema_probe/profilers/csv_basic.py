"""DuckDB token and exact numeric aggregates for CSV sources."""
from time import perf_counter

from schema_probe.models import NestedObservation
from schema_probe.profilers.nested import observe_json

from schema_probe.source import _literal
from schema_probe.profilers.csv_arrays import array_width_sql

INTEGER_PATTERN = r"^[+-]?[0-9]+$"
NUMBER_PATTERN = r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$"
VALUE_KINDS = ("integer", "decimal", "boolean", "json_array", "json_object", "text", "float", "typed", "map", "json")
NESTED_CELL_LIMIT = 65_536
BOUNDARIES = {"text_length_min", "text_length_max", "exact_integer_digits_max", "exact_fraction_digits_max"}
NATIVE_EXTREMA = {"native_min", "native_max", "array_length_min", "array_length_max"}


def _ident(value):
    return '"' + value.replace('"', '""') + '"'


def _array_width_sql():
    return array_width_sql()


def _classification(declarations):
    marker = chr(92) + "N"
    # A declaration describes the token's semantics, including genuine text null markers.
    declared_kinds = {}
    for name, spec in declarations.items():
        kind = {"array": "json_array", "object": "json_object"}.get(spec["kind"], spec["kind"])
        declared_kinds[name] = kind if kind in VALUE_KINDS else "typed"
    choices = " ".join(
        f"WHEN {_literal(name)} THEN {_literal(kind)}" for name, kind in declared_kinds.items()
    )
    typed = f"CASE __probe_field {choices} END" if choices else "NULL::VARCHAR"
    json_kind = """
        WHEN declared_kind = 'json' THEN CASE WHEN left(v, 1) = '[' THEN 'json_array'
                                             WHEN left(v, 1) = '{' THEN 'json_object'
                                             ELSE 'json' END
    """ if "json" in declared_kinds.values() else ""
    classification = f"""
        CASE WHEN raw IS NULL THEN 'strong_null_marker'
             WHEN declared_kind <> 'json' THEN declared_kind
             {json_kind}
             WHEN v IN ('', '{marker}') THEN 'strong_null_marker'
             WHEN lower(v) IN ('na', 'n/a', 'null', 'none') THEN 'weak_null_marker'
             WHEN lower(v) IN ('true', 'false') THEN 'boolean'
             WHEN regexp_full_match(v, '{INTEGER_PATTERN}') THEN 'integer'
             WHEN regexp_full_match(v, '{NUMBER_PATTERN}') THEN 'decimal'
             WHEN left(v, 1) = '[' AND json_valid(v) THEN 'json_array'
             WHEN left(v, 1) = '{{' AND json_valid(v) THEN 'json_object'
             ELSE 'text' END
    """
    return declared_kinds, typed, classification


def _predicates():
    # Only numeric tokens reach the numeric checks, including their regexes and casts.
    significant = "length(ltrim(translate(split_part(lower(num), 'e', 1), '+-.', ''), '0'))"
    exponent = "try_cast(split_part(lower(num), 'e', 2) AS BIGINT)"
    return {
        "nonfinite_float": "NOT isfinite(fp)",
        "weak_null": "kind = 'weak_null_marker'",
        "precision_gt15": f"{significant} > 15",
        "precision_gt38": f"{significant} > 38",
        "leading_zero": "kind = 'integer' AND regexp_full_match(num, '[+-]?0[0-9]+')",
        "double_nonfinite": "num IS NOT NULL AND (try_cast(num AS DOUBLE) IS NULL OR NOT isfinite(try_cast(num AS DOUBLE)))",
        "int64_overflow": "kind = 'integer' AND try_cast(num AS BIGINT) IS NULL",
        "int128_overflow": "kind = 'integer' AND try_cast(num AS HUGEINT) IS NULL",
        "exponent_out_of_range": (
            "strpos(lower(num), 'e') > 0 "
            f"AND ({exponent} IS NULL OR {exponent} NOT BETWEEN -10000 AND 10000)"
        ),
    }


def _aggregates(evidence_max_chars, declared_kinds, predicates):
    record = f"struct_pack(value := left(raw, {int(evidence_max_chars)}), lexical_type := kind, original_length := length(raw))"
    aggregates = [
        "count(*) AS rows_profiled", "histogram(kind) AS type_counts",
        "sum(length(raw)) FILTER (WHERE kind = 'text') AS text_length_sum",
        "min(length(raw)) FILTER (WHERE kind = 'text') AS text_length_min",
        "max(length(raw)) FILTER (WHERE kind = 'text') AS text_length_max",
        "count(*) FILTER (WHERE CASE WHEN kind = 'boolean' THEN lower(v) = 'true' END) AS bool_true_count",
        "count(array_size) AS array_count",
        "count(*) FILTER (WHERE array_size = 0) AS array_empty_count",
        "min(array_size) AS array_length_min", "max(array_size) AS array_length_max",
        "sum(array_size) AS array_length_sum",
        "count(*) FILTER (WHERE array_width > 0) AS arrays_with_integers",
        "count(*) FILTER (WHERE array_width = -1) AS other_arrays",
        "max(array_width) FILTER (WHERE array_width > 0) AS max_array_width",
        f"arg_max({record}, array_width) FILTER (WHERE array_width > 0) AS cell_array_integer_width",
        f"first({record}) FILTER (WHERE array_width = -1) AS cell_array_non_integer",
        f"first(CASE WHEN length(v) <= {NESTED_CELL_LIMIT} THEN v END)"
        " FILTER (WHERE array_width > 0) AS nested_integer_array",
        f"first(CASE WHEN length(v) <= {NESTED_CELL_LIMIT} THEN v END)"
        " FILTER (WHERE array_width = -1) AS nested_other_array",
    ]
    if "float" in declared_kinds.values():
        for selector in ("min", "max"):
            aggregates.extend((f"{selector}(fp) FILTER (WHERE isfinite(fp)) AS native_{selector}",
                               f"arg_{selector}({record}, fp) FILTER (WHERE isfinite(fp)) AS cell_native_{selector}"))
    for selector in ("min", "max"):
        aggregates.append(f"arg_{selector}({record}, array_size) AS cell_array_length_{selector}")
    for kind in VALUE_KINDS:
        aggregates.append(f"first({record}) FILTER (WHERE kind = '{kind}') AS cell_{kind}")
    for reason, predicate in predicates.items():
        if reason != "weak_null":  # Its count is already in the lexical histogram.
            aggregates.append(f"count(*) FILTER (WHERE {predicate}) AS count_{reason}")
        aggregates.append(f"first({record}) FILTER (WHERE {predicate}) AS cell_{reason}")
    for selector in ("min", "max"):
        aggregates.append(f"arg_{selector}({record}, length(raw)) FILTER (WHERE kind = 'text') AS cell_text_length_{selector}")
    for kind in ("json_array", "json_object"):
        aggregates.append(
            f"first(CASE WHEN length(v) <= {NESTED_CELL_LIMIT} THEN v END) "
            f"FILTER (WHERE kind = '{kind}') AS nested_{kind}"
        )

    return aggregates


def _query_basic(connection, relation, columns, typed, classification, aggregates):
    fields = ", ".join(map(_ident, columns))
    cursor = connection.execute(f"""
        WITH vertical AS (
            FROM (SELECT {fields} FROM {relation})
            UNPIVOT INCLUDE NULLS (__probe_raw FOR __probe_field IN ({fields}))
        ), source_tokens AS (
            SELECT __probe_field AS field, __probe_raw AS raw, {typed} AS declared_kind FROM vertical
        ), tokens AS (
            SELECT *, CASE WHEN declared_kind IS NULL OR declared_kind = 'json' THEN trim(raw) ELSE raw END AS v
            FROM source_tokens
        ), classified AS (
            SELECT *, {classification} AS kind FROM tokens
        ), measured AS (
            SELECT *, CASE WHEN kind IN ('integer', 'decimal') THEN v END AS num,
                   CASE WHEN kind = 'float' THEN try_cast(v AS DOUBLE) END AS fp,
                   CASE WHEN kind = 'json_array' THEN json_array_length(v) END AS array_size,
                   {_array_width_sql()} AS array_width
            FROM classified
        )
        SELECT field, {", ".join(aggregates)} FROM measured GROUP BY field
    """)
    return cursor


def _field_result(name, row, predicates, declarations, detail=None):
    counts = row.get("type_counts") or {}
    if counts.get("weak_null_marker"):
        row["count_weak_null"] = counts["weak_null_marker"]
    true = row.get("bool_true_count", 0)
    evidence = []
    metrics = row | {"array_integer_width": row.get("max_array_width")}
    for reason in (*VALUE_KINDS, *predicates, *sorted(BOUNDARIES | NATIVE_EXTREMA),
                   "array_integer_width", "array_non_integer"):
        cell = row.get("cell_" + reason)
        if cell is not None:
            cell.update(
                truncated=cell["original_length"] > len(cell["value"]),
                metric=metrics.get(reason),
                reason=reason,
            )
            evidence.append(cell)
    nested = {"observed_cells": 0, "skipped_cells": 0, "limited": False, "path_types": {},
              **{key: row.get(key) or 0 for key in (
                  "array_count", "array_empty_count", "array_length_sum", "arrays_with_integers", "other_arrays",
              )},
              **{key: row.get(key) for key in ("array_length_min", "array_length_max", "max_array_width")}}
    examples = []
    if counts.get("json_array"):
        if nested["arrays_with_integers"]:
            examples.append(row["nested_integer_array"])
        if nested["other_arrays"]:
            examples.append(row["nested_other_array"])
        if not examples:
            examples.append(row["nested_json_array"])
    if counts.get("json_object"):
        examples.append(row["nested_json_object"])
    structure = NestedObservation()
    started = perf_counter()
    for raw in examples:
        if raw is None:
            structure.skipped_cells += 1
            structure.limited = True
        else:
            observe_json(raw, structure)
    if detail is not None:
        detail["nested_observe"] = detail.get("nested_observe", 0.0) + perf_counter() - started
    nested.update(
        observed_cells=structure.observed_cells,
        skipped_cells=structure.skipped_cells,
        limited=structure.limited,
        path_types=structure.path_types,
    )
    output = {
        "type_counts": counts,
        "text_length_sum": row.get("text_length_sum") or 0,
        "text_length_min": row.get("text_length_min"),
        "text_length_max": row.get("text_length_max"),
        "bool_true_count": true,
        "bool_false_count": counts.get("boolean", 0) - true,
        "risk_counts": {k: row["count_" + k] for k in predicates if row.get("count_" + k)},
        "numeric": None, "nested": nested, "evidence": evidence,
    }
    if name in declarations:
        output["native"] = declarations[name] | {"minimum": None, "maximum": None}
    return output


def measure_basic(connection, relation, columns, *, evidence_max_chars, declarations, detail=None):
    declared_kinds, typed, classification = _classification(declarations)
    predicates = _predicates()
    aggregates = _aggregates(evidence_max_chars, declared_kinds, predicates)
    started = perf_counter()
    cursor = _query_basic(connection, relation, columns, typed, classification, aggregates)
    names = [col[0] for col in cursor.description]
    rows = {row[0]: dict(zip(names, row)) for row in cursor.fetchall()}
    total = next(iter(rows.values()))["rows_profiled"] if rows else 0
    if detail is not None:
        detail["basic_query"] = detail.get("basic_query", 0.0) + perf_counter() - started
    output = {}
    for name in columns:
        started = perf_counter()
        output[name] = _field_result(name, rows.get(name, {}), predicates, declarations, detail)
        if detail is not None:
            elapsed = perf_counter() - started
            detail["basic_result"] = detail.get("basic_result", 0.0) + elapsed
            # Per-column figure covers result assembly only; shared SQL is basic_query.
            detail[f"column_result.{name}"] = detail.get(f"column_result.{name}", 0.0) + elapsed
    return {"rows_profiled": total, "fields": output}
