"""Validate cross-field invariants in schema-probe v5 reports."""
from .models import FieldObservation, ProbeReport


def _review(name: str, field: FieldObservation) -> list[str]:
    errors = []
    if field.description is not None and (not isinstance(field.description, str) or not field.description.strip()):
        errors.append(f"{name}: description must be nonempty")
    review = field.schema_review
    if review is None:
        return errors
    if not isinstance(review, dict) or set(review) - {"status", "logical_type", "comment"}:
        return errors + [f"{name}: invalid schema_review"]
    if review.get("status") not in {"approved", "changes_requested", "pending"}:
        errors.append(f"{name}: invalid schema_review status")
    for key in ("logical_type", "comment"):
        if key in review and (not isinstance(review[key], str) or not review[key].strip()):
            errors.append(f"{name}: invalid schema_review {key}")
    if review.get("status") == "approved" and "logical_type" not in review:
        errors.append(f"{name}: approved review requires logical_type")
    return errors


def _numeric(name: str, item: FieldObservation) -> list[str]:
    errors = []
    numeric = item.numeric
    if numeric is None or numeric.coverage is None:
        return [f"{name}: numeric coverage missing"]
    coverage = numeric.coverage
    expected = item.type_counts.get("integer", 0) + item.type_counts.get("decimal", 0)
    measured = coverage.get("measured")
    if type(measured) is not int or not 0 <= measured <= expected or coverage.get("observed") != expected:
        errors.append(f"{name}: invalid numeric coverage")
    complete = expected > 0 and measured == expected and numeric.unbounded_exponent_count == 0
    if measured != numeric.observed_numeric or coverage.get("complete") != complete:
        errors.append(f"{name}: inconsistent numeric coverage")
    if not complete and (numeric.exact_integer_digits_max is not None or numeric.exact_fraction_digits_max is not None):
        errors.append(f"{name}: exact precision requires complete coverage")
    return errors


def _evidence(name: str, item: FieldObservation, report: ProbeReport) -> list[str]:
    errors, matched, marked = [], set(), set()
    parts = {part.partition_id: part for part in report.partitions}
    nested, numeric = item.nested, item.numeric
    boundary = {
        "text_length_min": item.text_length_min,
        "text_length_max": item.text_length_max,
        "array_length_min": nested.array_length_min,
        "array_length_max": nested.array_length_max,
        "array_integer_width": nested.max_array_width,
        "exact_integer_digits_max": numeric.exact_integer_digits_max,
        "exact_fraction_digits_max": numeric.exact_fraction_digits_max,
    }
    if item.native is not None:
        boundary.update(native_min=item.native.get("minimum"), native_max=item.native.get("maximum"))
    for evidence in item.evidence:
        part = parts.get(evidence.partition_id)
        count = part.type_counts.get(name, {}).get(evidence.lexical_type, 0) if part else 0
        if (not isinstance(evidence.value, str) or len(evidence.value) > report.scan.evidence_max_chars
                or not count or evidence.original_length < len(evidence.value)
                or evidence.truncated != (len(evidence.value) < evidence.original_length)):
            errors.append(f"{name}: invalid evidence length or source")
        for reason in evidence.reasons:
            if reason == "mixed_lexical_types":
                marked.add(evidence.lexical_type)
            if reason in boundary:
                if evidence.severity != "boundary":
                    errors.append(f"{name}: boundary evidence has wrong severity")
                elif evidence.metric == boundary[reason]:
                    matched.add(reason)
                elif boundary[reason] is not None:
                    errors.append(f"{name}: boundary evidence disagrees for {reason}")
    kinds = set(item.type_counts) - {"strong_null_marker", "weak_null_marker"}
    mixed = len({"number" if k in {"integer", "decimal"} else k for k in kinds}) > 1
    if item.mixed_lexical_types != mixed or (mixed and marked != kinds):
        errors.append(f"{name}: inconsistent mixed lexical type evidence")
    if any(value is not None and key not in matched for key, value in boundary.items()):
        errors.append(f"{name}: missing boundary evidence")
    return errors


def _candidate(name: str, item: FieldObservation) -> list[str]:
    candidate = item.candidate
    if candidate is None:
        return [f"{name}: missing candidate"]
    status, count = candidate.status, candidate.incompatible_count
    dtype, reason = candidate.recommended_logical_type, candidate.reason
    errors = []
    if (status not in {"candidate", "conflict", "ambiguous", "unknown"}
            or (dtype is not None and (not isinstance(dtype, str) or not dtype.strip()))
            or (reason is not None and (not isinstance(reason, str) or not reason.strip()))
            or (status != "candidate" and reason is None)
            or (status == "candidate" and dtype is None)
            or type(count) is not int or not 0 <= count <= item.non_null_count
            or (status == "conflict") != bool(count)):
        errors.append(f"{name}: invalid candidate status")
    if item.non_null_count:
        if candidate.dominant_family not in {"number", "text", "boolean", "array", "object", "float", "typed", "map", "json"}:
            errors.append(f"{name}: invalid dominant family")
        if type(candidate.dominant_share) not in (int, float) or not 0 < candidate.dominant_share <= 1:
            errors.append(f"{name}: invalid dominant share")
    elif candidate.dominant_family is not None or candidate.dominant_share is not None or dtype is not None:
        errors.append(f"{name}: candidate given for empty field")
    numeric = item.numeric
    if dtype in {"int8", "int16", "int32", "int64", "int128"} and numeric is not None:
        bits = int(dtype[3:])
        low, high = numeric.integer_min128, numeric.integer_max128
        if (not numeric.coverage or not numeric.coverage.get("complete")
                or numeric.int128_overflow_count or type(low) is not int or type(high) is not int
                or not -(1 << (bits - 1)) <= low <= high < (1 << (bits - 1))):
            errors.append(f"{name}: recommended integer width differs from observed range")
    if isinstance(dtype, str) and dtype.startswith("decimal(") and numeric is not None:
        if dtype != f"decimal({numeric.decimal_precision},{numeric.decimal_scale})":
            errors.append(f"{name}: decimal candidate differs from numeric precision")
    if (candidate.dominant_family == "array" and item.non_null_count
            and 100 * item.type_counts.get("json_array", 0) >= 80 * item.non_null_count
            and item.nested.arrays_with_integers and not item.nested.other_arrays):
        width = item.nested.max_array_width
        expected = "integer_text" if width == 129 else f"int{width}"
        if dtype != f"array<{expected}>":
            errors.append(f"{name}: array candidate differs from observed width")
    return errors


def _field(name: str, item: FieldObservation, report: ProbeReport) -> list[str]:
    errors = _review(name, item)
    counts = item.type_counts
    rows = report.scan.rows_profiled
    if any(type(n) is not int or n <= 0 for n in counts.values()) or sum(counts.values()) != rows:
        errors.append(f"{name}: lexical counts do not match rows")
    strong, weak = counts.get("strong_null_marker", 0), counts.get("weak_null_marker", 0)
    if (item.confirmed_null_count, item.suspected_null_count, item.non_null_count) != (strong, weak, rows - strong - weak):
        errors.append(f"{name}: null counts differ from lexical counts")
    for kind in set(counts) | {k for p in report.partitions for k in p.type_counts.get(name, {})}:
        if counts.get(kind, 0) != sum(p.type_counts.get(name, {}).get(kind, 0) for p in report.partitions):
            errors.append(f"{name}: partition counts differ for {kind}")
    errors.extend(_numeric(name, item))
    if item.numeric is not None:
        errors.extend(_evidence(name, item, report))
    errors.extend(_candidate(name, item))
    return errors


def validate_report(report: ProbeReport) -> list[str]:
    errors = []
    if report.report_schema_version != 5 or report.scan.profile_model != "shared_tokens":
        errors.append("Expected a shared_tokens v5 report")
    if report.scan.mode not in {"full", "sample"} or not report.observation_id or not report.dataset_id:
        errors.append("Invalid scan mode or identity")
    if len(set(report.columns)) != len(report.columns) or set(report.columns) != set(report.fields):
        errors.append("Column names and report fields differ")
    ids = [item.partition_id for item in report.source_files]
    if not ids or len(ids) != len(set(ids)) or ids != [p.partition_id for p in report.partitions]:
        errors.append("Partition identity or order differs")
    if any(type(p.rows_profiled) is not int or p.rows_profiled < 0 for p in report.partitions):
        errors.append("Invalid partition row count")
    elif sum(p.rows_profiled for p in report.partitions) != report.scan.rows_profiled:
        errors.append("Partition rows do not sum to report rows")
    for name, item in report.fields.items():
        errors.extend(_field(name, item, report))
    return errors
