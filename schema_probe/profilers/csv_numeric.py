"""Exact numeric statistics for CSV tokens."""
from time import perf_counter

from schema_probe.source import _literal

INTEGER_PATTERN = r"^[+-]?[0-9]+$"
NUMBER_PATTERN = r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$"


def _ident(value):
    return '"' + value.replace('"', '""') + '"'


NUMERIC_QUERY = """
WITH vertical AS (
    UNPIVOT (SELECT {cols} FROM {relation})
    ON {cols} INTO NAME __probe_field VALUE __probe_raw
), numeric_tokens AS (
    SELECT __probe_field AS field, __probe_raw AS raw, trim(__probe_raw) AS value
    FROM vertical
    WHERE regexp_full_match(trim(__probe_raw), {numeric_regex})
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
       arg_max(struct_pack(raw := raw, is_integer := is_integer), integer_digits_required) AS source_max_integer_digits,
       max(fraction_digits_required) AS exact_fraction_digits_max,
       arg_max(struct_pack(raw := raw, is_integer := is_integer), fraction_digits_required) AS source_max_fraction_digits,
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
"""


def measure_numeric(
    connection: "duckdb.DuckDBPyConnection",
    relation: str,
    columns: list[str],
    *,
    evidence_max_chars: int,
    declarations: dict[str, dict],
    timings: dict[str, float] | None = None,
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
            f"arg_{selector}(struct_pack(raw := raw, is_integer := is_integer), {sort_key}) AS source_native_{selector}" for selector in ("min", "max")
        )
    started = perf_counter()
    cursor = connection.execute(NUMERIC_QUERY.format(
        cols=cols, relation=relation, numeric_regex=numeric_regex,
        is_integer=is_integer, exact_extrema=exact_extrema,
    ))
    if timings is not None:
        timings["numeric_query"] = timings.get("numeric_query", 0.0) + perf_counter() - started
    started = perf_counter()
    results = _numeric_results(cursor, evidence_max_chars, declarations)
    if timings is not None:
        timings["numeric_result"] = timings.get("numeric_result", 0.0) + perf_counter() - started
    return results


def _numeric_results(cursor, evidence_max_chars, declarations):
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
            cell = result.pop("source_" + reason, None)
            if cell is not None:
                sources[reason] = cell
                metrics[reason] = int(cell["raw"]) if declared == "integer" else cell["raw"]
        for reason, cell in sources.items():
            if cell is not None:
                value = cell["raw"]
                kind = declared or ("integer" if cell["is_integer"] else "decimal")
                evidence.append({
                    "value": value[:evidence_max_chars], "lexical_type": kind,
                    "original_length": len(value), "truncated": len(value) > evidence_max_chars,
                    "metric": metrics[reason], "reason": reason,
                })
        results[name] = {**result, "evidence": evidence}
    return results
