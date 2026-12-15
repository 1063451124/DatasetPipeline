"""Validate cross-field invariants in schema-probe v5 reports."""
import math
import re
import types
import typing
from dataclasses import fields, is_dataclass
from .models import FieldObservation, ProbeReport
from .array_types import integer_array_type


def _object(value, path, required=()):
    if not isinstance(value, dict):
        raise ValueError(f"{path} must be an object")
    missing = set(required) - value.keys()
    if missing:
        raise ValueError(f"{path} missing required keys: {', '.join(sorted(missing))}")


def _typed(value, kind, path):
    if not isinstance(value, kind):
        raise ValueError(f"{path} must be {kind.__name__}")


def _matches(value, expected):
    if expected is typing.Any:
        return True
    origin = typing.get_origin(expected)
    args = typing.get_args(expected)
    if origin in (types.UnionType, typing.Union):
        return any(_matches(value, item) for item in args)
    if origin is list:
        return isinstance(value, list) and all(_matches(item, args[0]) for item in value)
    if origin is dict:
        return isinstance(value, dict) and all(_matches(k, args[0]) and _matches(v, args[1]) for k, v in value.items())
    if expected is float:
        return type(value) in (int, float)
    if expected is int:
        return type(value) is int
    return isinstance(value, expected)


def _dataclass_scalars(value, model, path):
    hints = typing.get_type_hints(model)
    def contains_model(expected):
        return (isinstance(expected, type) and is_dataclass(expected)) or any(
            contains_model(child) for child in typing.get_args(expected)
        )
    for item in fields(model):
        if item.name not in value:
            continue
        if model.__name__ == "NumericEnvelope" and value[item.name] is None and value.get("observed_numeric") == 0:
            continue
        expected = hints[item.name]
        # Nested dataclasses are inspected separately before construction.
        if contains_model(expected):
            continue
        if not _matches(value[item.name], expected):
            raise ValueError(f"{path}.{item.name} has invalid type")


def _raw_field(value, path, partition=False):
    from .models import CandidateType, EvidenceItem, FieldObservation, NestedObservation, NumericEnvelope
    _object(value, path, ("nested", "numeric", "risk_counts") if partition else
            ("type_counts", "risk_counts", "numeric", "nested", "evidence", "candidate"))
    for key in ("type_counts", "risk_counts"):
        if key in value:
            _object(value[key], f"{path}.{key}")
            if any(type(v) is not int for v in value[key].values()):
                raise ValueError(f"{path}.{key} values must be integers")
    _object(value["nested"], f"{path}.nested", ("path_types",))
    _dataclass_scalars(value, FieldObservation, path)
    _dataclass_scalars(value["nested"], NestedObservation, f"{path}.nested")
    _object(value["nested"]["path_types"], f"{path}.nested.path_types")
    if value["numeric"] is not None:
        _object(value["numeric"], f"{path}.numeric")
        _dataclass_scalars(value["numeric"], NumericEnvelope, f"{path}.numeric")
        if value["numeric"].get("coverage") is not None:
            _object(value["numeric"]["coverage"], f"{path}.numeric.coverage", ("observed", "measured", "complete"))
            if type(value["numeric"]["coverage"]["complete"]) is not bool:
                raise ValueError(f"{path}.numeric.coverage.complete must be boolean")
    if not partition:
        _typed(value["evidence"], list, f"{path}.evidence")
        for evidence in value["evidence"]:
            _object(evidence, f"{path}.evidence item", ("value", "lexical_type", "partition_id", "original_length", "truncated", "reasons", "severity"))
            _dataclass_scalars(evidence, EvidenceItem, f"{path}.evidence item")
            _typed(evidence["reasons"], list, f"{path}.evidence.reasons")
        _object(value["candidate"], f"{path}.candidate", (
            "recommended_logical_type", "status", "reason", "dominant_family",
            "dominant_share", "incompatible_count",
        ))
        _dataclass_scalars(value["candidate"], CandidateType, f"{path}.candidate")


def validate_raw_report(data):
    from .models import ProbeReport, ScanInfo, SourceFile
    _object(data, "report", ("report_schema_version", "observation_id", "dataset_id", "source_refs", "source_files", "columns", "scan", "partitions", "fields"))
    _dataclass_scalars(data, ProbeReport, "report")
    for key in ("source_refs", "source_files", "columns", "partitions"):
        _typed(data[key], list, key)
    if any(not isinstance(name, str) for name in data["columns"]):
        raise ValueError("columns must contain strings")
    _object(data["scan"], "scan", ("mode", "rows_profiled", "engine_version", "duckdb_version", "attempt_seconds", "stages_seconds"))
    _dataclass_scalars(data["scan"], ScanInfo, "scan")
    _object(data["scan"]["stages_seconds"], "scan.stages_seconds")
    for source in data["source_files"]:
        _object(source, "source file", ("partition_id", "path", "size_bytes", "mtime_ns", "content_identity", "parser"))
        _dataclass_scalars(source, SourceFile, "source file")
        _object(source["parser"], "source file parser")
    _object(data["fields"], "fields")
    for name, value in data["fields"].items():
        _raw_field(value, f"fields.{name}")
    for part in data["partitions"]:
        _object(part, "partition", ("partition_id", "rows_profiled", "stages_seconds", "type_counts", "fields"))
        for key in ("stages_seconds", "type_counts", "fields"):
            _object(part[key], f"partition.{key}")
        if not isinstance(part["partition_id"], str) or type(part["rows_profiled"]) is not int:
            raise ValueError("partition identity or row count has invalid type")
        for counts in part["type_counts"].values():
            _object(counts, "partition.type_counts entry")
            if any(type(value) is not int for value in counts.values()):
                raise ValueError("partition.type_counts values must be integers")
        if set(part["fields"]) != set(part["type_counts"]):
            raise ValueError("partition fields and type_counts differ")
        for name, value in part["fields"].items():
            _raw_field(value, f"partition.fields.{name}", True)
    if data.get("id_duplicate_check") is not None:
        check = data["id_duplicate_check"]
        _object(check, "id_duplicate_check", ("input_groups", "checks"))
        _typed(check["input_groups"], list, "id_duplicate_check.input_groups")
        _typed(check["checks"], list, "id_duplicate_check.checks")
        for group in check["input_groups"]:
            _typed(group, list, "id_duplicate_check group")
            if any(not isinstance(x, str) for x in group):
                raise ValueError("ID columns must be strings")
        for item in check["checks"]:
            _object(item, "duplicate check", ("columns", "eligible_rows", "missing_input_rows", "duplicate_values", "duplicate_rows", "excess_rows", "examples"))
            _typed(item["columns"], list, "duplicate check columns")
            _typed(item["examples"], list, "duplicate check examples")
            for example in item["examples"]:
                _object(example, "duplicate example", ("values", "frequency", "first_part", "last_part"))
                _typed(example["values"], list, "duplicate example values")
                if len(example["values"]) != len(item["columns"]) or type(example["frequency"]) is not int or example["frequency"] < 2:
                    raise ValueError("Invalid duplicate example")
                if not isinstance(example["first_part"], str) or not isinstance(example["last_part"], str):
                    raise ValueError("Invalid duplicate example partition")
                for sample in example["values"]:
                    _object(sample, "duplicate example value", ("value", "original_length"))
                    if not isinstance(sample["value"], str) or type(sample["original_length"]) is not int or sample["original_length"] < len(sample["value"]):
                        raise ValueError("Invalid duplicate example value")
            if any(not isinstance(name, str) for name in item["columns"]):
                raise ValueError("duplicate check columns must be strings")


def _duplicate_checks(report):
    item = report.id_duplicate_check
    if item is None:
        return []
    groups = item.input_groups
    if not groups or any(not group or len(set(group)) != len(group) or set(group) - set(report.columns) for group in groups):
        return ["Invalid ID input groups"]
    expected = {tuple(group) for group in groups} | {(name,) for group in groups for name in group}
    actual = []
    errors = []
    for check in item.checks:
        try:
            actual.append(tuple(check["columns"]))
            e, m, v, d, x = (check[k] for k in ("eligible_rows", "missing_input_rows", "duplicate_values", "duplicate_rows", "excess_rows"))
            if (any(type(n) is not int for n in (e, m, v, d, x)) or
                min(e, m, v, d, x) < 0 or e + m != report.scan.rows_profiled or
                not v <= d <= e or x != d - v or (v and d < 2 * v) or (not v and d)):
                errors.append("Invalid ID duplicate counts")
            examples = check["examples"]
            if not isinstance(examples, list) or len(examples) > min(3, v):
                errors.append("Invalid ID duplicate examples")
        except (KeyError, TypeError, ValueError):
            errors.append("Invalid ID duplicate check")
    if len(actual) != len(expected) or set(actual) != expected:
        errors.append("ID checks do not cover configured groups")
    return errors


def _timings(report):
    values = [report.scan.attempt_seconds, *report.scan.stages_seconds.values()]
    for part in report.partitions:
        values.extend(part.stages_seconds.values())
    return all(type(value) in (int, float) and 0 <= value <= 1e100 and math.isfinite(value) for value in values)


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
    if measured != numeric.observed_numeric or type(coverage.get("complete")) is not bool or coverage.get("complete") != complete:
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
    if isinstance(dtype, str):
        type_syntax = re.sub(r'"(?:\\.|[^"\\])*"', '""', dtype)
        widths = re.findall(r'(?<![\w])(?:u?int|float)(\d+)(?=[,>]|$)', type_syntax)
        if any(width not in {"8", "16", "32", "64", "128"} for width in widths):
            errors.append(f"{name}: invalid candidate type")
        primitives = {"string", "boolean", "json", "integer_text", "numeric_text", "unknown", "date", "time", "timestamp", "uuid", "interval", "blob"}
        scalar_number = re.fullmatch(r'(?:u?int(?:8|16|32|64|128)|float(?:32|64))', dtype)
        nested = type_syntax.startswith(("array<", "object<", "map<")) and type_syntax.endswith(">") and type_syntax.count("<") == type_syntax.count(">")
        decimal_type = re.fullmatch(r'decimal\([1-9]\d*,\d+\)', dtype)
        if (not scalar_number and dtype not in primitives and not nested and not decimal_type
                and not (item.native and dtype == item.native.get("logical_type"))):
            errors.append(f"{name}: invalid candidate type")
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
    expected_array = integer_array_type(item.type_counts, item.nested)
    if candidate.dominant_family == "array" and expected_array and dtype != expected_array:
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
    if not _timings(report):
        errors.append("Timings must be finite nonnegative numbers")
    errors.extend(_duplicate_checks(report))
    if report.scan.mode == "sample" and report.id_duplicate_check is not None:
        errors.append("Sample reports cannot include ID duplicate checks")
    for part in report.partitions:
        if set(part.type_counts) != set(report.columns) or any(
            any(type(count) is not int or count <= 0 for count in counts.values()) or sum(counts.values()) != part.rows_profiled
            for counts in part.type_counts.values()
        ):
            errors.append(f"{part.partition_id}: partition counts do not match rows")
    if any(set(part.fields) != set(report.columns) for part in report.partitions):
        errors.append("Partition fields differ from columns")
    if report.report_schema_version != 5 or report.scan.profile_model != "shared_tokens":
        errors.append("Expected a shared_tokens v5 report")
    if report.scan.mode not in {"full", "sample"} or not report.observation_id or not report.dataset_id:
        errors.append("Invalid scan mode or identity")
    for source in report.source_files:
        if source.content_identity is None and report.source_id is None and report.scan.mode == "full":
            continue  # Historical unregistered reports can be audited but cannot be approved.
        identity = source.content_identity or ""
        if report.scan.mode == "sample" and report.source_id is None:
            valid_identity = re.fullmatch(r"snapshot:[0-9a-f]{64}", identity)
        else:
            valid_identity = re.fullmatch(r"(?:sha256:)?[0-9a-fA-F]{64}", identity)
        if not valid_identity:
            errors.append(f"{source.partition_id}: invalid source identity")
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
