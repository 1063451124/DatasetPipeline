"""Native Parquet partition profiling."""
from datetime import date, datetime, time
from decimal import Decimal
import math
from uuid import uuid4
from time import perf_counter

import duckdb

from schema_probe.models import EvidenceItem, FieldObservation, NestedObservation, NumericEnvelope, PartitionSummary
from schema_probe.profilers.common import evidence, ident, validate_args
from schema_probe.profilers.csv import _profile_fields
from schema_probe.profilers.nested import MAX_CELL_CHARS, observe_json


def _logical(dtype) -> str:
    mapping = {
        "tinyint": "int8", "smallint": "int16", "integer": "int32", "bigint": "int64",
        "hugeint": "int128", "utinyint": "uint8", "usmallint": "uint16",
        "uinteger": "uint32", "ubigint": "uint64", "uhugeint": "uint128",
        "float": "float32", "double": "float64", "boolean": "boolean", "varchar": "string",
    }
    if dtype.id in {"list", "array"}:
        return f"array<{_logical(dtype.children[0][1])}>"
    if dtype.id == "struct":
        return "object<" + ",".join(f"{key}:{_logical(child)}" for key, child in dtype.children) + ">"
    if dtype.id == "map":
        return f"map<{_logical(dtype.children[0][1])},{_logical(dtype.children[1][1])}>"
    return mapping.get(dtype.id, str(dtype).lower())


def _kind(dtype) -> str:
    if dtype.id in {"tinyint", "smallint", "integer", "bigint", "hugeint", "utinyint",
                    "usmallint", "uinteger", "ubigint", "uhugeint"}:
        return "integer"
    if dtype.id == "decimal":
        return "decimal"
    if dtype.id in {"float", "double"}:
        return "float"
    if dtype.id in {"list", "array"}:
        return "json_array"
    if dtype.id == "struct":
        return "json_object"
    if dtype.id == "map":
        return "map"
    if dtype.id == "boolean":
        return "boolean"
    if str(dtype).upper() == "JSON":
        return "json"
    if dtype.id == "varchar":
        return "text"
    return "typed"


def _add(detail, key, started):
    if detail is not None:
        detail[key] = detail.get(key, 0.0) + perf_counter() - started


def _scalar(connection, relation: str, column: str, dtype, partition_id: str, limit: int,
            detail: dict[str, float] | None = None) -> FieldObservation:
    name = ident(column)
    kind = _kind(dtype)
    finite = f" AND isfinite({name})" if kind == "float" else ""
    is_blob = dtype.id in {"blob", "interval"} or kind in {"json_object", "map"}
    started = perf_counter()
    if is_blob:
        row = connection.execute(f"SELECT count(*), count({name}) FROM {relation}").fetchone()
        rows, present = row
        low = high = low_text = high_text = None
    elif kind == "typed" and dtype.id == "timestamp_ns":
        rows, present, low, high, low_text, high_text = connection.execute(
            f"SELECT count(*), count({name}), epoch_ns(min({name})), epoch_ns(max({name})), "
            f"CAST(min({name}) AS VARCHAR), CAST(max({name}) AS VARCHAR) FROM {relation}"
        ).fetchone()
    else:
        minimum = f"min({name}) FILTER (WHERE {name} IS NOT NULL{finite})"
        maximum = f"max({name}) FILTER (WHERE {name} IS NOT NULL{finite})"
        if kind == "typed":
            minimum = f"CAST({minimum} AS VARCHAR)"
            maximum = f"CAST({maximum} AS VARCHAR)"
        rows, present, low, high = connection.execute(
            f"SELECT count(*), count({name}), {minimum}, {maximum} FROM {relation}"
        ).fetchone()
        low_text, high_text = low, high
    _add(detail, "scalar_base", started)
    counts = {kind: present} if present else {}
    if rows - present:
        counts["strong_null_marker"] = rows - present
    obs = FieldObservation(type_counts=counts, numeric=NumericEnvelope(), nested=NestedObservation(),
                           native={"type": str(dtype), "kind": kind, "logical_type": _logical(dtype),
                                   "minimum": None, "maximum": None})
    if kind in {"integer", "decimal", "float", "typed"}:
        for label, value, text in (("native_min", low, low_text), ("native_max", high, high_text)):
            if value is not None:
                metric = str(value) if isinstance(value, (Decimal, date, datetime, time)) else value
                obs.evidence.append(evidence(text, kind, partition_id, label, metric, limit, native=True))
    if kind == "float":
        started = perf_counter()
        nonfinite = connection.execute(
            f"SELECT count(*) FROM {relation} WHERE {name} IS NOT NULL AND NOT isfinite({name})"
        ).fetchone()[0]
        if nonfinite:
            obs.risk_counts["nonfinite_float"] = nonfinite
            value = connection.execute(
                f"SELECT {name} FROM {relation} WHERE {name} IS NOT NULL "
                f"AND NOT isfinite({name}) LIMIT 1"
            ).fetchone()[0]
            item = evidence(value, kind, partition_id, "nonfinite_float", None, limit, native=True)
            item.severity = "observation"
            obs.evidence.append(item)
        _add(detail, "float_nonfinite", started)
    if kind in {"json_object", "map"} and present:
        started = perf_counter()
        raw = connection.execute(
            f"SELECT CASE WHEN length(to_json({name})) <= {MAX_CELL_CHARS} "
            f"THEN to_json({name}) END FROM {relation} WHERE {name} IS NOT NULL LIMIT 1"
        ).fetchone()[0]
        if raw is None:
            obs.nested.skipped_cells += 1
            obs.nested.limited = True
        else:
            obs.nested = observe_json(raw)
        _add(detail, "nested_observe", started)
    if kind == "boolean":
        started = perf_counter()
        obs.bool_true_count = connection.execute(f"SELECT count(*) FROM {relation} WHERE {name}").fetchone()[0]
        obs.bool_false_count = present - obs.bool_true_count
        _add(detail, "bool_counts", started)
    if kind in {"integer", "decimal"}:
        started = perf_counter()
        # Only signed/unsigned integer types that are provably within signed 128-bit
        # range can reuse the base aggregate extrema; UHUGEINT may exceed 2^127 - 1
        # and must go through try_cast so overflow is reported instead of leaked.
        extrema = ({"low": low, "high": high}
                   if kind == "integer" and dtype.id in _NATIVE_INT128_TYPES else {})
        obs.numeric, numeric_evidence = _numeric(
            connection, relation, name, kind, partition_id, limit, **extrema
        )
        obs.evidence.extend(numeric_evidence)
        _add(detail, "numeric_envelope", started)
    return obs


_NATIVE_INT128_TYPES = frozenset({
    "tinyint", "smallint", "integer", "bigint", "hugeint",
    "utinyint", "usmallint", "uinteger", "ubigint",
})


def _numeric(connection, relation: str, name: str, kind: str,
             partition_id: str, limit: int, *, low=None, high=None) -> tuple[NumericEnvelope, list]:
    # Integer extrema are reusable only when the caller supplies native min/max from
    # a type known to fit in signed 128-bit; decimal, UHUGEINT and direct calls must
    # try_cast so out-of-range values are counted as overflow. Hoist the casts into
    # tokens so each token is cast once instead of once per aggregate.
    native_extrema = kind == "integer" and low is not None and high is not None
    if native_extrema:
        cast_columns = "NULL::HUGEINT AS huge, try_cast({0} AS DOUBLE) AS dbl".format(name)
        extrema_select = "NULL, NULL, 0::BIGINT"
    else:
        cast_columns = "try_cast({0} AS HUGEINT) AS huge, try_cast({0} AS DOUBLE) AS dbl".format(name)
        extrema_select = "min(huge), max(huge), count(*) FILTER (WHERE huge IS NULL)"
    query = f"""
        WITH tokens AS (
            SELECT {name} AS value, ltrim(CAST({name} AS VARCHAR), '-') AS digits, {cast_columns}
            FROM {relation} WHERE {name} IS NOT NULL
        ), metrics AS (
            SELECT value, huge, dbl,
                   length(ltrim(split_part(digits, '.', 1), '0')) AS integer_digits,
                   length(rtrim(split_part(digits, '.', 2), '0')) AS fraction_digits,
                   length(ltrim(replace(digits, '.', ''), '0')) AS significant_digits,
                   length(split_part(digits, '.', 2)) AS raw_fraction_digits
            FROM tokens
        )
        SELECT count(*), {extrema_select},
               max(integer_digits), max(fraction_digits),
               count(*) FILTER (WHERE value = 0), count(*) FILTER (WHERE value = 1),
               arg_max(value, integer_digits), arg_max(value, fraction_digits),
               max(significant_digits), max(raw_fraction_digits),
               min(dbl) FILTER (WHERE isfinite(dbl)),
               max(dbl) FILTER (WHERE isfinite(dbl))
        FROM metrics
    """
    (count, cast_low, cast_high, overflow, left, right, zeros, ones, left_value, right_value,
     significant, fraction, approximate_min, approximate_max) = connection.execute(query).fetchone()
    if native_extrema:
        cast_low, cast_high, overflow = low, high, 0
    numeric = NumericEnvelope(
        observed_numeric=count, integer_min128=cast_low if kind == "integer" else None,
        integer_max128=cast_high if kind == "integer" else None,
        int128_overflow_count=overflow if kind == "integer" else 0,
        exact_integer_digits_max=left, exact_fraction_digits_max=right,
        significant_digits_max=significant, fraction_digits_max=fraction,
        numeric_min_approx=approximate_min, numeric_max_approx=approximate_max,
        binary_zero_count=zeros if kind == "integer" else 0,
        binary_one_count=ones if kind == "integer" else 0,
        other_integer_count=count - zeros - ones if kind == "integer" else 0,
    )
    cells = []
    for label, value, metric in (("exact_integer_digits_max", left_value, left),
                                  ("exact_fraction_digits_max", right_value, right)):
        if value is not None:
            cells.append(evidence(value, kind, partition_id, label, metric, limit, native=True))
    return numeric, cells


def _array(connection, relation: str, column: str, dtype, partition_id: str, limit: int,
           detail: dict[str, float] | None = None) -> FieldObservation:
    name = ident(column)
    started = perf_counter()
    rows, count, empty, lengths, low, high = connection.execute(f"""
        SELECT count(*), count({name}), count(*) FILTER (WHERE len({name}) = 0),
               coalesce(sum(len({name})), 0), min(len({name})), max(len({name})) FROM {relation}
    """).fetchone()
    _add(detail, "array_lengths", started)
    counts = {"json_array": count} if count else {}
    if rows - count:
        counts["strong_null_marker"] = rows - count
    nested = NestedObservation(array_count=count, array_empty_count=empty, array_length_sum=lengths,
                               array_length_min=low, array_length_max=high)
    result = FieldObservation(type_counts=counts, numeric=NumericEnvelope(), nested=nested,
                              native={"type": str(dtype), "kind": "array", "logical_type": _logical(dtype),
                                      "minimum": None, "maximum": None})
    element_type = dtype.children[0][1]
    if count:
        started = perf_counter()
        raw = connection.execute(
            f"SELECT CASE WHEN length(to_json({name})) <= {MAX_CELL_CHARS} "
            f"THEN to_json({name}) END FROM {relation} WHERE {name} IS NOT NULL LIMIT 1"
        ).fetchone()[0]
        if raw is None:
            result.nested.skipped_cells += 1
            result.nested.limited = True
        else:
            observe_json(raw, result.nested)
        _add(detail, "array_observe_json", started)
    if _kind(element_type) == "integer":
        started = perf_counter()
        _integer_array(connection, relation, name, result, partition_id, limit)
        _add(detail, "array_integer_width", started)
    started = perf_counter()
    for selector, length in (("min", low), ("max", high)):
        if length is not None:
            text, original_length = connection.execute(
                f"SELECT left(CAST({name} AS VARCHAR), ?), length(CAST({name} AS VARCHAR)) "
                f"FROM {relation} WHERE len({name}) = ? LIMIT 1", [limit, length]
            ).fetchone()
            result.evidence.append(EvidenceItem(
                text, "json_array", partition_id, original_length, len(text) < original_length,
                [f"array_length_{selector}"], "boundary", length, "native_value_as_text",
            ))
    _add(detail, "array_boundary_evidence", started)
    return result



def _integer_array(connection, relation: str, name: str, result: FieldObservation,
                   partition_id: str, limit: int) -> None:
    low, high, measured = connection.execute(f"""
        SELECT min(list_min({name})), max(list_max({name})),
               count(*) FILTER (WHERE list_min({name}) IS NOT NULL)
        FROM {relation}
    """).fetchone()
    if measured:
        width = next((bits for bits in (8, 16, 32, 64, 128)
                      if -(1 << (bits - 1)) <= low <= high < (1 << (bits - 1))), 129)
        low_width = next((bits for bits in (8, 16, 32, 64, 128)
                          if -(1 << (bits - 1)) <= low < (1 << (bits - 1))), 129)
        use_min = low_width == width
        # Cast only the single witness row instead of every row in the column.
        selector = "list_min" if use_min else "list_max"
        value, original_length = connection.execute(
            f"SELECT left(CAST({name} AS VARCHAR), ?), length(CAST({name} AS VARCHAR)) "
            f"FROM {relation} WHERE {selector}({name}) = ? LIMIT 1",
            [limit, low if use_min else high],
        ).fetchone()
        result.nested.arrays_with_integers = measured
        result.nested.max_array_width = width
        result.evidence.append(EvidenceItem(
            value, "json_array", partition_id, original_length,
            len(value) < original_length, ["array_integer_width"],
            "boundary", width, "native_value_as_text",
        ))


def profile_parquet_partition(connection, relation: str, columns: list[str], partition_id: str,
                              *, sample_percent: float | None = None,
                              evidence_max_chars: int = 512, progress=None,
                              detail: dict[str, float] | None = None) -> PartitionSummary:
    validate_args(sample_percent, evidence_max_chars)
    temporary = f"probe_parquet_{uuid4().hex}"
    timings = {"sample_materialize": 0.0, "scalar_profile": 0.0, "array_profile": 0.0, "text_profile": 0.0}
    if sample_percent is not None:
        started = perf_counter()
        connection.execute(f'CREATE TEMP TABLE "{temporary}" AS SELECT * FROM {relation} '
                           f'USING SAMPLE {float(sample_percent)} PERCENT (bernoulli)')
        relation = f'"{temporary}"'
        timings["sample_materialize"] = perf_counter() - started
    try:
        if progress:
            progress(phase='scan')
        started = perf_counter()
        described = connection.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
        types = {row[0]: duckdb.sqltype(row[1]) for row in described}
        _add(detail, "describe_schema", started)
        started = perf_counter()
        rows = connection.execute(f"SELECT count(*) FROM {relation}").fetchone()[0]
        _add(detail, "row_count", started)
        fields = {}
        text_columns = [name for name in columns if _kind(types[name]) in {"text", "json"}]
        if text_columns:
            started = perf_counter()
            _, text_fields = _profile_fields(connection, relation, text_columns, partition_id, evidence_max_chars,
                                             detail=detail)
            timings["text_profile"] += perf_counter() - started
        for name in columns:
            dtype = types[name]
            kind = _kind(dtype)
            started = perf_counter()
            if kind in {"text", "json"}:
                fields[name] = text_fields[name]
                for item in fields[name].evidence:
                    item.representation = "native_value_as_text"
                fields[name].native = {"type": str(dtype), "kind": kind, "logical_type": _logical(dtype),
                                       "minimum": None, "maximum": None}
            elif kind == "json_array":
                fields[name] = _array(connection, relation, name, dtype, partition_id, evidence_max_chars, detail)
                timings["array_profile"] += perf_counter() - started
                _add(detail, f"column_total.{name}", started)
            else:
                fields[name] = _scalar(connection, relation, name, dtype, partition_id, evidence_max_chars, detail)
                timings["scalar_profile"] += perf_counter() - started
                _add(detail, f"column_total.{name}", started)
            if kind in {"text", "json"}:
                # Text SQL runs in text_profile above; this is result assembly only.
                _add(detail, f"column_result.{name}", started)
        return PartitionSummary(partition_id, rows, fields, stages_seconds=timings,
                                type_counts={n: f.type_counts for n, f in fields.items()})
    finally:
        if sample_percent is not None:
            started = perf_counter()
            connection.execute(f'DROP TABLE "{temporary}"')
            _add(detail, "cleanup", started)
