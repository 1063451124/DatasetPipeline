"""CSV source-token profiling."""
from uuid import uuid4
from time import perf_counter

from schema_probe.models import EvidenceItem, FieldObservation, NestedObservation, NumericEnvelope, PartitionSummary
from schema_probe.profilers.common import validate_args
from schema_probe.profilers.csv_arrays import ARRAY_PATTERN
from schema_probe.profilers.csv_basic import measure_basic
from schema_probe.profilers.csv_numeric import measure_numeric


def _evidence(cells: list[dict], partition_id: str) -> list[EvidenceItem]:
    items = []
    kinds = {"integer", "decimal", "boolean", "json_array", "json_object", "text", "float", "typed", "map", "json"}
    boundaries = {"text_length_min", "text_length_max", "exact_integer_digits_max",
                  "exact_fraction_digits_max", "array_length_min", "array_length_max",
                  "array_integer_width", "native_min", "native_max"}
    for cell in cells:
        reason = cell["reason"]
        label = "mixed_lexical_types" if reason in kinds else reason
        items.append(EvidenceItem(
            value=cell["value"], lexical_type=cell["lexical_type"], partition_id=partition_id,
            original_length=cell["original_length"], truncated=cell["truncated"],
            reasons=[label], severity="boundary" if reason in boundaries else "observation",
            metric=cell.get("metric"),
        ))
    return items


def _profile_fields(connection, relation: str, columns: list[str], partition_id: str,
                    evidence_max_chars: int, timings: dict[str, float] | None = None,
                    detail: dict[str, float] | None = None) -> tuple[int, dict[str, FieldObservation]]:
    started = perf_counter()
    measured = measure_basic(connection, relation, columns, evidence_max_chars=evidence_max_chars,
                             declarations={}, detail=detail)
    if timings is not None:
        timings["basic_profile"] += perf_counter() - started
    numeric_columns = []
    for name in columns:
        counts = measured["fields"][name]["type_counts"]
        number = counts.get("integer", 0) + counts.get("decimal", 0)
        nonnull = sum(count for kind, count in counts.items()
                      if kind not in {"strong_null_marker", "weak_null_marker"})
        if nonnull and 100 * number >= 80 * nonnull:
            numeric_columns.append(name)
    started = perf_counter()
    numeric = measure_numeric(connection, relation, numeric_columns,
                              evidence_max_chars=evidence_max_chars, declarations={}, detail=detail)
    if timings is not None:
        timings["numeric_profile"] += perf_counter() - started
    fields = {}
    for name in columns:
        value = measured["fields"][name]
        number = numeric.get(name)
        numeric_cells = number.pop("evidence") if number is not None else []
        fields[name] = FieldObservation(
            type_counts=value["type_counts"], risk_counts=value["risk_counts"],
            numeric=NumericEnvelope(**number) if number is not None else None,
            nested=NestedObservation(**value["nested"]),
            evidence=_evidence(value["evidence"] + numeric_cells, partition_id),
            text_length_sum=value["text_length_sum"], text_length_min=value["text_length_min"],
            text_length_max=value["text_length_max"], bool_true_count=value["bool_true_count"],
            bool_false_count=value["bool_false_count"],
        )
    return measured["rows_profiled"], fields


def profile_csv_partition(connection, relation: str, columns: list[str], partition_id: str,
                          *, sample_percent: float | None = None,
                          evidence_max_chars: int = 512, progress=None,
                          detail: dict[str, float] | None = None) -> PartitionSummary:
    validate_args(sample_percent, evidence_max_chars)
    temporary = f"probe_sample_{uuid4().hex}"
    timings = {"sample_materialize": 0.0, "basic_profile": 0.0, "numeric_profile": 0.0}
    if sample_percent is not None:
        started = perf_counter()
        connection.execute(
            f'CREATE TEMP TABLE "{temporary}" AS SELECT * FROM {relation} '
            f'USING SAMPLE {float(sample_percent)} PERCENT (bernoulli)'
        )
        relation = f'"{temporary}"'
        timings["sample_materialize"] = perf_counter() - started
    try:
        if progress:
            progress(phase='scan')
        rows, fields = _profile_fields(connection, relation, columns, partition_id, evidence_max_chars,
                                       timings, detail)
    finally:
        if sample_percent is not None:
            started = perf_counter()
            connection.execute(f'DROP TABLE "{temporary}"')
            if detail is not None:
                detail["cleanup"] = detail.get("cleanup", 0.0) + perf_counter() - started
    return PartitionSummary(partition_id, rows, fields, stages_seconds=timings, type_counts={
        name: field.type_counts for name, field in fields.items()
    })


def integer_array_widths(connection, relation: str, column: str):
    from schema_probe.profilers.common import ident
    from schema_probe.profilers.csv_arrays import array_width_sql

    name = ident(column)
    query = f"""
        WITH classified AS (
            SELECT trim({name}) AS v, 'json_array' AS kind
            FROM {relation} WHERE regexp_full_match(trim({name}), '{ARRAY_PATTERN}')
        ), measured AS (
            SELECT v, {array_width_sql()} AS width FROM classified
        )
        SELECT count(*), max(width) FILTER (WHERE width > 0),
               arg_max(v, width) FILTER (WHERE width > 0)
        FROM measured
    """
    return connection.execute(query).fetchone()
