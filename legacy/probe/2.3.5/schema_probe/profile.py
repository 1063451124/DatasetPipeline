"""DuckDB field measurements and mergeable source evidence."""
from collections import Counter
from collections.abc import Iterable
from contextlib import contextmanager
from decimal import Decimal
from itertools import islice
import json
import re
import threading
from time import perf_counter
from typing import TYPE_CHECKING

from .source import _literal

if TYPE_CHECKING:
    import duckdb

INTEGER_PATTERN = r"^[+-]?[0-9]+$"
NUMBER_PATTERN = r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$"
NULL_KINDS = {"strong_null_marker", "weak_null_marker"}
TYPE_FAMILIES = {
    "number": ("integer", "decimal"), "text": ("text",), "boolean": ("boolean",),
    "array": ("json_array",), "object": ("json_object",),
    "float": ("float",), "typed": ("typed",), "map": ("map",), "json": ("json",),
}
DOMINANT_PERCENT = 80
VALUE_KINDS = ("integer", "decimal", "boolean", "json_array", "json_object", "text", "float", "typed", "map", "json")
NESTED_CELL_LIMIT = 65_536
NESTED_MEMBER_LIMIT = 128
NESTED_DEPTH_LIMIT = 8
NESTED_PATH_LIMIT = 4096
NUMERIC_TOTALS = (
    "observed_numeric", "scientific_notation_count", "unbounded_exponent_count",
    "int128_overflow_count", "binary_zero_count", "binary_one_count", "other_integer_count",
)
NUMERIC_MINIMA = ("integer_min128", "numeric_min_approx")
NUMERIC_MAXIMA = (
    "integer_max128", "numeric_max_approx", "significant_digits_max", "fraction_digits_max",
    "exact_integer_digits_max", "exact_fraction_digits_max",
)
BOUNDARIES = {"text_length_min", "text_length_max", "exact_integer_digits_max", "exact_fraction_digits_max"}
NATIVE_EXTREMA = {"native_min", "native_max", "array_length_min", "array_length_max"}


SIGNED_WIDTHS = (8, 16, 32, 64, 128)
WIDER_THAN_INT128 = 129
INTEGER_KINDS = {f"int{bits}" for bits in SIGNED_WIDTHS} | {"integer"}


def _signed_bits(low: int | None, high: int | None) -> int | None:
    return next((bits for bits in SIGNED_WIDTHS
                 if low is not None and -(1 << (bits - 1)) <= low <= high < (1 << (bits - 1))), None)


def _up_to(limit: int) -> str:
    """Match the decimal spellings from zero through the inclusive bound."""
    digits = str(limit)
    alternatives = ["0"]
    if len(digits) > 1:
        alternatives.append(r"[1-9][0-9]{0," + str(len(digits) - 2) + "}")
    for index, char in enumerate(digits):
        start, stop = int(index == 0), int(char) - 1
        if start > stop:
            continue
        head = str(start) if start == stop else f"[{start}-{stop}]"
        tail = len(digits) - index - 1
        alternatives.append(digits[:index] + head + (f"[0-9]{{{tail}}}" if tail else ""))
    return "(?:" + "|".join([*alternatives, digits]) + ")"


def _array_pattern(member: str) -> str:
    token = f"(?:null|{member})" if member else "null"
    return rf"\[\s*(?:{token}(?:\s*,\s*{token})*)?\s*\]"


def _array_width_sql() -> str:
    # Only flat JSON integer/null arrays qualify. Check the narrowest fitting width first.
    any_integer = _array_pattern(r"-?(?:0|[1-9][0-9]*)")
    checks = []
    for bits in SIGNED_WIDTHS:
        negative_limit = 1 << (bits - 1)
        integers = _up_to(negative_limit - 1) + "|-" + _up_to(negative_limit)
        checks.append(f"WHEN regexp_full_match(v, '{_array_pattern(integers)}') THEN {bits}")
    return (f"CASE WHEN kind <> 'json_array' THEN NULL "
            f"WHEN regexp_full_match(v, '{_array_pattern('')}') THEN 0 "
            + " ".join(checks)
            + f" WHEN regexp_full_match(v, '{any_integer}') THEN {WIDER_THAN_INT128} ELSE -1 END")


def _nested_kind(value: int) -> str:
    bits = _signed_bits(value, value)
    return f"int{bits}" if bits is not None else "integer"


def _ident(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


@contextmanager
def _timed_stage(timings: dict, stage: str):
    start = perf_counter()
    stop = threading.Event()

    def heartbeat():
        while not stop.wait(30):
            print(f"RUNNING {stage} {perf_counter() - start:.1f}s", flush=True)

    print(f"START {stage}", flush=True)
    worker = threading.Thread(target=heartbeat, daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()
        timings[stage] = round(perf_counter() - start, 6)
        print(f"STOP {stage} {timings[stage]:.3f}s", flush=True)


def profile_partition(
    connection: "duckdb.DuckDBPyConnection",
    relation: str,
    columns: list[str],
    *,
    sample_percent: float | None,
    evidence_max_chars: int,
    declarations: dict[str, dict],
) -> dict:
    times = {}
    sample = sample_percent is not None
    if sample:
        if not 0 < sample_percent <= 100:
            raise ValueError("Sample percent must be in (0, 100]")
        with _timed_stage(times, "sample_materialize"):
            connection.execute(
                f"CREATE TEMP TABLE probe_sample AS SELECT * FROM {relation} "
                f"USING SAMPLE {float(sample_percent)} PERCENT (bernoulli)"
            )
        relation = "probe_sample"

    try:
        with _timed_stage(times, "basic_profile"):
            observation = measure_basic(connection, relation, columns, evidence_max_chars=evidence_max_chars,
                                        declarations=declarations)
        numeric_columns = []
        for name, field in observation["fields"].items():
            counts = field["type_counts"]
            numeric = counts.get("integer", 0) + counts.get("decimal", 0)
            nonnull = sum(n for kind, n in counts.items() if kind not in NULL_KINDS)
            if nonnull and 100 * numeric >= DOMINANT_PERCENT * nonnull:
                numeric_columns.append(name)
        with _timed_stage(times, "numeric_profile"):
            numeric_results = measure_numeric(
                connection, relation, numeric_columns, evidence_max_chars=evidence_max_chars,
                declarations=declarations,
            )
        for name, result in numeric_results.items():
            field = observation["fields"][name]
            counts = field["type_counts"]
            if result["observed_numeric"] != counts.get("integer", 0) + counts.get("decimal", 0):
                raise RuntimeError(f"Numeric scan and basic scan disagree for {name}")
            field["evidence"].extend(result.pop("evidence"))
            field["numeric"] = result
        observation["stages_seconds"] = times
        return observation
    finally:
        if sample:
            connection.execute("DROP TABLE probe_sample")


def measure_basic(
    connection: "duckdb.DuckDBPyConnection",
    relation: str,
    columns: list[str],
    *,
    evidence_max_chars: int,
    declarations: dict[str, dict],
) -> dict:
    fields = ", ".join(map(_ident, columns))
    marker = chr(92) + "N"
    # A declaration describes the token's semantics, including genuine text null markers.
    declared_kinds = {}
    for name, spec in declarations.items():
        kind = {"array": "json_array", "object": "json_object"}.get(spec["kind"], spec["kind"])
        declared_kinds[name] = kind if kind in VALUE_KINDS else "typed"
    choices = " ".join(
        f"WHEN {_literal(name)} THEN {_literal(kind)}" for name, kind in declared_kinds.items()
    )
    typed = f"CASE field {choices} END" if choices else "NULL::VARCHAR"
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
    # Only numeric tokens reach the numeric checks, including their regexes and casts.
    significant = "length(ltrim(translate(split_part(lower(num), 'e', 1), '+-.', ''), '0'))"
    exponent = "try_cast(split_part(lower(num), 'e', 2) AS BIGINT)"
    predicates = {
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

    cursor = connection.execute(f"""
        WITH vertical AS (
            FROM {relation} UNPIVOT INCLUDE NULLS (raw FOR field IN ({fields}))
        ), source_tokens AS (
            SELECT field, raw, {typed} AS declared_kind FROM vertical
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
    names = [col[0] for col in cursor.description]
    rows = {row[0]: dict(zip(names, row)) for row in cursor.fetchall()}
    total = next(iter(rows.values()))["rows_profiled"] if rows else 0
    output = {}
    for name in columns:
        row = rows.get(name, {})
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
        for raw in examples:
            try:
                if raw is None:
                    raise ValueError("Source cell exceeds size limit")
                value = json.loads(raw)
            except (ValueError, RecursionError):
                nested["skipped_cells"] += 1
                continue
            nested["observed_cells"] += 1
            todo = [(value, "$", 0)]
            while todo:
                value, path, depth = todo.pop()
                types = nested["path_types"]
                if path not in types and len(types) >= NESTED_PATH_LIMIT:
                    nested["limited"] = True
                    break
                if depth > NESTED_DEPTH_LIMIT:
                    nested["limited"] = True
                    continue
                if isinstance(value, list):
                    kind = "array"
                    todo.extend((x, path + "/[]", depth + 1) for x in value[:NESTED_MEMBER_LIMIT])
                elif isinstance(value, dict):
                    kind = "object"
                    todo.extend((v, path + "/" + k.replace("~", "~0").replace("/", "~1").replace("[", "~2"), depth + 1)
                                for k, v in islice(value.items(), NESTED_MEMBER_LIMIT))
                elif type(value) is int:
                    kind = _nested_kind(value)
                else:
                    kind = {type(None): "null", str: "string", bool: "boolean", float: "decimal"}[type(value)]
                if isinstance(value, (list, dict)) and len(value) > NESTED_MEMBER_LIMIT:
                    nested["limited"] = True
                types[path] = sorted(set(types.get(path, ())) | {kind})
        output[name] = {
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
            output[name]["native"] = declarations[name] | {"minimum": None, "maximum": None}
    return {"rows_profiled": total, "fields": output}


def measure_numeric(
    connection: "duckdb.DuckDBPyConnection",
    relation: str,
    columns: list[str],
    *,
    evidence_max_chars: int,
    declarations: dict[str, dict],
) -> dict:
    if not columns:
        return {}
    cols = ", ".join(map(_ident, columns))
    numeric_regex = "'" + NUMBER_PATTERN + "'"
    integer_regex = "'" + INTEGER_PATTERN + "'"
    declared_decimals = ", ".join(
        _literal(name) for name in columns
        if declarations.get(name, {}).get("kind") == "decimal"
    )
    is_integer = f"regexp_full_match(value, {integer_regex})"
    if declared_decimals:
        is_integer += f" AND field NOT IN ({declared_decimals})"
    # Order normalized decimal tokens as (sign, magnitude, digits) without a lossy double cast.
    exact_extrema = ""
    if declarations:
        first_exponent = "(left_digit_count + exponent - first_nonzero)"
        significant = "substr(digit_sequence, first_nonzero, greatest(0, last_nonzero - first_nonzero + 1))"
        negative = "starts_with(value, '-')"
        sort_key = (
            f"struct_pack(s := CASE WHEN zero_mantissa THEN 0 WHEN {negative} THEN -1 ELSE 1 END, "
            f"mag := CASE WHEN zero_mantissa THEN 0 WHEN {negative} THEN -{first_exponent} ELSE {first_exponent} END, "
            f"digits := CASE WHEN {negative} THEN translate({significant}, '0123456789', '9876543210') || ':' "
            f"ELSE {significant} END)"
        )
        exact_extrema = ", " + ", ".join(
            f"arg_{selector}(raw, {sort_key}) AS source_native_{selector}" for selector in ("min", "max")
        )
    cursor = connection.execute(f"""
WITH vertical AS (
    UNPIVOT (SELECT {cols} FROM {relation})
    ON {cols} INTO NAME field VALUE raw
), numeric_tokens AS (
    SELECT field, raw, trim(raw) AS value
    FROM vertical
    WHERE regexp_full_match(trim(raw), {numeric_regex})
), components AS (
    SELECT field, raw, value,
           split_part(lower(value), 'e', 1) AS mantissa,
           CASE WHEN strpos(lower(value), 'e') > 0
                THEN try_cast(split_part(lower(value), 'e', 2) AS BIGINT)
                ELSE 0::BIGINT END AS exponent,
           {is_integer} AS is_integer
    FROM numeric_tokens
), digits AS (
    SELECT field, raw, value, mantissa, exponent, is_integer,
           translate(mantissa, '+-.', '') AS digit_sequence,
           length(ltrim(split_part(mantissa, '.', 1), '+-'))
               AS left_digit_count,
           length(split_part(mantissa, '.', 2)) AS mantissa_fraction_count
    FROM components
), positions AS (
    SELECT field, raw, value, exponent, is_integer, digit_sequence,
           left_digit_count, mantissa_fraction_count,
           length(digit_sequence)-length(ltrim(digit_sequence, '0'))+1
               AS first_nonzero,
           length(rtrim(digit_sequence, '0')) AS last_nonzero
    FROM digits
), envelopes AS (
    SELECT field, raw, value, exponent, is_integer, digit_sequence,
           mantissa_fraction_count, left_digit_count, first_nonzero, last_nonzero,
           (last_nonzero = 0) AS zero_mantissa,
           CASE WHEN last_nonzero = 0 THEN 0
                WHEN exponent BETWEEN -10000 AND 10000
                THEN greatest(0, left_digit_count + exponent - first_nonzero + 1)
                END AS integer_digits_required,
           CASE WHEN last_nonzero = 0 THEN 0
                WHEN exponent BETWEEN -10000 AND 10000
                THEN greatest(0, last_nonzero - left_digit_count - exponent)
                END AS fraction_digits_required
    FROM positions
)
SELECT field,
       count(*) AS observed_numeric,
       max(integer_digits_required) AS exact_integer_digits_max,
       arg_max(raw, integer_digits_required) AS source_max_integer_digits,
       max(fraction_digits_required) AS exact_fraction_digits_max,
       arg_max(raw, fraction_digits_required) AS source_max_fraction_digits,
       max(length(ltrim(digit_sequence, '0'))) AS significant_digits_max,
       max(mantissa_fraction_count) AS fraction_digits_max,
       count(*) FILTER (WHERE NOT zero_mantissa
                         AND (exponent IS NULL OR exponent NOT BETWEEN -10000 AND 10000))
           AS unbounded_exponent_count,
       count(*) FILTER (WHERE strpos(lower(value), 'e') > 0)
           AS scientific_notation_count,
       min(try_cast(value AS DOUBLE)) FILTER (
           WHERE isfinite(try_cast(value AS DOUBLE))) AS numeric_min_approx,
       max(try_cast(value AS DOUBLE)) FILTER (
           WHERE isfinite(try_cast(value AS DOUBLE))) AS numeric_max_approx,
       min(try_cast(value AS HUGEINT)) FILTER (WHERE is_integer)
           AS integer_min128,
       max(try_cast(value AS HUGEINT)) FILTER (WHERE is_integer)
           AS integer_max128,
       count(*) FILTER (WHERE is_integer AND try_cast(value AS HUGEINT) IS NULL)
           AS int128_overflow_count,
       count(*) FILTER (WHERE is_integer AND value = '0') AS binary_zero_count,
       count(*) FILTER (WHERE is_integer AND value = '1') AS binary_one_count,
       count(*) FILTER (WHERE is_integer AND value NOT IN ('0','1')) AS other_integer_count
       {exact_extrema}
FROM envelopes
GROUP BY field
""")
    names = [column[0] for column in cursor.description]
    results = {}
    for row in cursor.fetchall():
        result = dict(zip(names, row))
        name = result.pop("field")
        evidence = []
        sources = {
            "exact_integer_digits_max": result.pop("source_max_integer_digits"),
            "exact_fraction_digits_max": result.pop("source_max_fraction_digits"),
        }
        metrics = dict(result)
        declared = declarations.get(name, {}).get("kind")
        for selector in ("min", "max"):
            reason = f"native_{selector}"
            value = result.pop("source_" + reason, None)
            if value is not None:
                sources[reason] = value
                metrics[reason] = int(value) if declared == "integer" else value
        for reason, value in sources.items():
            if value is not None:
                kind = declared or ("integer" if re.fullmatch(INTEGER_PATTERN, value.strip(" ")) else "decimal")
                evidence.append({
                    "value": value[:evidence_max_chars], "lexical_type": kind,
                    "original_length": len(value), "truncated": len(value) > evidence_max_chars,
                    "metric": metrics[reason], "reason": reason,
                })
        results[name] = {**result, "evidence": evidence}
    return results


def merge_partitions(partitions: "Iterable[dict]") -> tuple[list[dict], dict]:
    summaries = []
    fields = {}
    for partition in partitions:
        part_id = partition["partition_id"]
        summary = {k: partition[k] for k in ("partition_id", "rows_profiled", "stages_seconds")}
        summary["type_counts"] = {name: value["type_counts"] for name, value in partition["fields"].items()}
        summary["fields"] = {name: {key: dict(value) if key == "risk_counts" else value for key, value in part.items()
                                    if key not in ("type_counts", "evidence")}
                             for name, part in partition["fields"].items()}
        summaries.append(summary)
        for name, part in partition["fields"].items():
            if name not in fields:
                fields[name] = {
                    "type_counts": Counter(), "risk_counts": Counter(), "text_length_sum": 0,
                    "text_length_min": None, "text_length_max": None, "bool_true_count": 0,
                    "bool_false_count": 0, "numeric": {**dict.fromkeys(NUMERIC_TOTALS, 0),
                                                      **dict.fromkeys((*NUMERIC_MINIMA, *NUMERIC_MAXIMA))},
                    "nested": {**dict.fromkeys(("observed_cells", "skipped_cells", "array_count",
                                               "array_empty_count", "array_length_sum", "arrays_with_integers", "other_arrays"), 0),
                               "limited": False, "path_types": {}, "array_length_min": None,
                               "array_length_max": None, "max_array_width": None},
                    "evidence": {}, "additional_examples": {},
                }
            field = fields[name]
            if "native" in part and "native" not in field:
                field["native"] = dict(part["native"])
            for key in ("type_counts", "risk_counts"):
                field[key].update(part[key])
            for key in ("text_length_sum", "bool_true_count", "bool_false_count"):
                field[key] += part[key]
            for key, op in (("text_length_min", min), ("text_length_max", max)):
                if part[key] is not None:
                    field[key] = part[key] if field[key] is None else op(field[key], part[key])
            if part["numeric"] is not None:
                totals = field["numeric"]
                for key in NUMERIC_TOTALS:
                    totals[key] += part["numeric"][key]
                for keys, op in ((NUMERIC_MINIMA, min), (NUMERIC_MAXIMA, max)):
                    for key in keys:
                        value = part["numeric"][key]
                        if value is not None:
                            totals[key] = value if totals[key] is None else op(value, totals[key])
            target, observed = field["nested"], part["nested"]
            for key in ("observed_cells", "skipped_cells", "array_count", "array_empty_count", "array_length_sum",
                        "arrays_with_integers", "other_arrays"):
                target[key] += observed[key]
            for key, op in (("array_length_min", min), ("array_length_max", max), ("max_array_width", max)):
                if observed[key] is not None:
                    target[key] = observed[key] if target[key] is None else op(target[key], observed[key])
            target["limited"] |= observed["limited"]
            for path, kinds in observed["path_types"].items():
                paths = target["path_types"]
                if path not in paths and len(paths) >= NESTED_PATH_LIMIT:
                    target["limited"] = True
                    continue
                paths[path] = sorted(set(paths.get(path, ())) | set(kinds))
            for cell in part["evidence"]:
                reason = cell["reason"]
                previous = field["evidence"].get(reason)
                replaces = previous is None
                if previous and reason in (BOUNDARIES | NATIVE_EXTREMA | {"array_integer_width"}):
                    current_metric, previous_metric = cell["metric"], previous["metric"]
                    if reason in ("native_min", "native_max") and isinstance(current_metric, str):
                        current_metric, previous_metric = Decimal(current_metric), Decimal(previous_metric)
                    replaces = (current_metric < previous_metric if reason.endswith("_min")
                                else current_metric > previous_metric)
                if replaces:
                    field["evidence"][reason] = {**cell, "partition_id": part_id}
                elif reason in VALUE_KINDS and reason not in field["additional_examples"] and (
                    cell["value"], cell["original_length"]
                ) != (previous["value"], previous["original_length"]):
                    field["additional_examples"][reason] = {**cell, "partition_id": part_id}

    for name, field in fields.items():
        counts = field["type_counts"]
        native = field.get("native")
        exact = field["numeric"]
        selected = exact["observed_numeric"]
        seen = counts.get("integer", 0) + counts.get("decimal", 0)
        complete = selected == seen and seen > 0 and exact["unbounded_exponent_count"] == 0
        exact["coverage"] = {"observed": seen, "measured": selected, "complete": complete}
        # Each pair of extrema may come from different records.
        if not complete:
            for key in ("exact_integer_digits_max", "exact_fraction_digits_max"):
                exact[key] = None
        if selected != seen or exact["int128_overflow_count"]:
            exact["integer_min128"] = exact["integer_max128"] = None
        low, high = exact["integer_min128"], exact["integer_max128"]
        exact["integer_signed_bits"] = _signed_bits(low, high)
        left, right = exact["exact_integer_digits_max"], exact["exact_fraction_digits_max"]
        exact["decimal_precision"] = max(1, left + right) if left is not None and right is not None else None
        exact["decimal_scale"] = right
        for key in NUMERIC_TOTALS:
            if key != "observed_numeric" and not selected:
                exact[key] = None

        field["confirmed_null_count"] = counts.get("strong_null_marker", 0)
        field["suspected_null_count"] = counts.get("weak_null_marker", 0)
        field["non_null_count"] = sum(counts.values()) - field["confirmed_null_count"] - field["suspected_null_count"]
        text_count = counts.get("text", 0)
        field["text_length_avg"] = field["text_length_sum"] / text_count if text_count else None
        nested = field["nested"]
        nested["array_length_mean"] = (round(nested["array_length_sum"] / nested["array_count"], 2)
                                       if nested["array_count"] else None)
        nested_types = nested["path_types"]
        nested["scope"] = "bounded_structure_and_full_flat_integer_array_scan"
        if native is not None:
            native["minimum"] = field["evidence"].get("native_min", {}).get("metric")
            native["maximum"] = field["evidence"].get("native_max", {}).get("metric")
        nested["limits"] = {"max_cell_chars": NESTED_CELL_LIMIT, "max_members_per_container": NESTED_MEMBER_LIMIT,
                            "max_depth": NESTED_DEPTH_LIMIT, "max_distinct_paths": NESTED_PATH_LIMIT}
        present = {kind for kind in VALUE_KINDS if counts.get(kind)}
        mixed = len({"number" if k in ("integer", "decimal") else k for k in present}) > 1
        for path, kinds in nested_types.items():
            integer_kinds = set(kinds) & INTEGER_KINDS
            if integer_kinds:
                widest = "integer" if "integer" in integer_kinds else max(integer_kinds, key=lambda kind: int(kind[3:]))
                nested_types[path] = sorted((set(kinds) - integer_kinds) | {widest})
        if nested["max_array_width"] and not nested["other_arrays"]:
            width = nested["max_array_width"]
            nested_types["$"] = sorted(set(nested_types.get("$", ())) | {"array"})
            nested_types["$/[]"] = sorted((set(nested_types.get("$/[]", ())) - INTEGER_KINDS)
                                          | {"integer" if width == WIDER_THAN_INT128 else f"int{width}"})
        nested_mixed = any(len(set(kinds) - {"null"}) > 1 for kinds in nested_types.values())
        field["mixed_lexical_types"] = mixed
        # Derive a source recommendation once, from the merged dataset observations.
        group_counts = {
            family: sum(counts[kind] for kind in kinds) for family, kinds in TYPE_FAMILIES.items()
        }
        family = max(group_counts, key=group_counts.get)
        dominant_count = group_counts[family]
        nonnull = field["non_null_count"]
        weak = field["suspected_null_count"]
        risks = field["risk_counts"]
        leading_zero = risks.get("leading_zero", 0)
        if dominant_count and family == "text":
            mixed_scalar_count = group_counts["number"] + group_counts["boolean"]
            if mixed_scalar_count:
                risks["mixed_scalar_lexemes"] = mixed_scalar_count
                for summary in summaries:
                    observed = summary["type_counts"][name]
                    scalar_count = sum(observed.get(kind, 0) for kind in ("integer", "decimal", "boolean"))
                    if scalar_count:
                        part_risks = summary["fields"][name]["risk_counts"]
                        part_risks["mixed_scalar_lexemes"] = scalar_count
        dtype, reason, incompatible = None, None, 0
        nested_uncertain = False
        if not nonnull:
            if weak:
                status, reason = "ambiguous", "only_weak_null_candidates"
            elif field["confirmed_null_count"]:
                status, reason = "unknown", "only_null_markers"
            else:
                status, reason = "unknown", "no_observed_rows"
        elif 100 * dominant_count < DOMINANT_PERCENT * nonnull:
            status, reason = "ambiguous", "no_dominant_type"
        else:
            incompatible = (counts["json_array"] + counts["json_object"]
                            if family == "text" else nonnull - dominant_count)
            status = "candidate"
            if incompatible:
                status, reason = "conflict", "incompatible_type_families"
            elif nonnull < 5:
                status, reason = "ambiguous", "insufficient_nonnull"
            elif family == "text" and weak:
                status, reason = "ambiguous", "text_with_weak_null_candidates"
            elif family == "number":
                if risks.get("precision_gt38") or risks.get("int64_overflow"):
                    status, reason = "ambiguous", "wide_numeric_values"
                elif counts["decimal"] and risks.get("double_nonfinite"):
                    status, reason = "ambiguous", "double_conversion_failed"
                elif not counts["decimal"] and leading_zero:
                    status, reason = "ambiguous", "leading_zero"

            if family == "number":
                if selected != seen:
                    if status == "candidate":
                        status = "ambiguous"
                    reason = reason or "incomplete_numeric_coverage"
                elif leading_zero:
                    dtype = "string"
                elif counts["decimal"]:
                    if exact["unbounded_exponent_count"] or (exact["decimal_precision"] or 0) > 38:
                        dtype = "numeric_text"
                        reason = reason or "decimal_precision_or_exponent_limit"
                    elif exact["decimal_precision"] is not None:
                        dtype = f"decimal({exact['decimal_precision']},{exact['decimal_scale']})"
                elif exact["int128_overflow_count"]:
                    dtype = "integer_text"
                elif (exact["binary_zero_count"] and exact["binary_one_count"]
                      and not exact["other_integer_count"]
                      and exact["binary_zero_count"] + exact["binary_one_count"] == dominant_count
                      and name.lower().startswith(("is_", "has_", "flag_", "can_"))):
                    dtype = "boolean"
                elif exact["integer_signed_bits"] is not None:
                    dtype = f"int{exact['integer_signed_bits']}"
            elif family in ("array", "object"):
                # Resolve children before parents. Ignore null when a concrete kind was observed.
                children = {}
                for path in sorted(nested_types, key=lambda path: (-path.count("/"), path)):
                    kinds = set(nested_types[path]) - {"null"}
                    if not kinds:
                        hint = "unknown"
                    elif kinds <= INTEGER_KINDS | {"decimal"}:
                        if "integer" in kinds:
                            hint = "json" if "decimal" in kinds else "integer_text"
                        elif "decimal" in kinds:
                            hint = "float64"
                        else:
                            hint = max(kinds, key=lambda kind: int(kind[3:]))
                    elif kinds == {"array"}:
                        member = children.get(path, {}).get("[]")
                        nested_uncertain |= member is None
                        hint = f"array<{member or 'unknown'}>"
                    elif kinds == {"object"}:
                        members = children.get(path, {})
                        nested_uncertain |= not members
                        hint = "object<" + (",".join(f"{key}:{value}" for key, value in sorted(members.items()))
                                            or "unknown") + ">"
                    elif len(kinds) == 1:
                        hint = next(iter(kinds))
                    else:
                        hint = "json"
                    nested_uncertain |= hint in ("unknown", "json")
                    if path == "$":
                        if hint.startswith(family + "<"):
                            dtype = hint
                    else:
                        parent, key = path.rsplit("/", 1)
                        if key != "[]":
                            key = key.replace("~2", "[").replace("~1", "/").replace("~0", "~")
                            if not key or re.search(r'[,<>:"\\\x00-\x1f]', key) or key == "[]":
                                key = json.dumps(key, ensure_ascii=False)
                        children.setdefault(parent, {})[key] = hint
                if family == "array" and nested["other_arrays"] and re.fullmatch(
                    r"array<(?:int(?:8|16|32|64|128)|integer_text)>", dtype or ""
                ):
                    dtype, nested_uncertain = "array<json>", True
                nested_uncertain |= dtype is None
                dtype = dtype or f"{family}<unknown>"
                if nested_uncertain:
                    reason = reason or "nested_structure_uncertain"
            elif family in ("float", "typed", "map", "json"):
                dtype = native["logical_type"]
            else:
                dtype = "boolean" if family == "boolean" else "string"

        field["candidate"] = {
            "recommended_logical_type": dtype, "status": status, "reason": reason,
            "dominant_family": family if nonnull else None,
            "dominant_share": round(dominant_count / nonnull, 8) if nonnull else None,
            "incompatible_count": incompatible,
        }
        nested["has_approximate_numeric_hint"] = bool(dtype and dtype.startswith(("array<", "object<"))
                                                      and re.search(r"[<:]float64[,>]", dtype))
        evidence = []
        for reason, cell in (*field["evidence"].items(), *field.pop("additional_examples").items()):
            if reason == "array_non_integer" and not nested["arrays_with_integers"]:
                continue
            if reason in VALUE_KINDS:
                if mixed:
                    label = "mixed_lexical_types"
                elif reason in ("json_array", "json_object") and (
                    nested_mixed or nested_uncertain or nested["limited"] or nested["skipped_cells"]
                    or nested["has_approximate_numeric_hint"]
                ):
                    label = "bounded_nested_structure"
                elif reason in {"typed", "map", "json"} or (reason == "json_object" and native):
                    label = "native_example"
                else:
                    continue
            else:
                label = reason
            evidence.append({k: v for k, v in cell.items() if k != "reason"} | {
                "reasons": [label],
                "severity": "boundary" if (reason in (BOUNDARIES | NATIVE_EXTREMA)
                                           or label in {"array_integer_width", "native_example"}) else "observation",
            } | ({"representation": "native_value_as_text"} if native is not None else {}))
        field["evidence"] = evidence
    return summaries, fields
