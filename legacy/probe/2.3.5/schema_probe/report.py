"""Read and check the standalone observation report using only the standard library."""
import json
from collections import Counter
from contextlib import contextmanager
import os
from pathlib import Path
import tempfile
import zlib

REPORT_SCHEMA_VERSION = 5
SCHEMA_REVIEW_STATUSES = frozenset(("approved", "changes_requested", "pending"))
REPORT_KEYS = {
    "report_schema_version", "observation_id", "dataset_id", "source_refs",
    "source_files", "columns", "scan", "partitions", "fields",
}


@contextmanager
def _atomic_file(path: Path, *, exclusive=False):
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".probe-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            yield stream
            stream.flush()
            os.fsync(stream.fileno())
            if exclusive:
                os.link(temporary, path)
            else:
                os.replace(temporary, path)
            _sync_directory(path.parent)
        finally:
            temporary.unlink(missing_ok=True)


def _atomic_json(path: Path, value: dict, *, exclusive=False, checksum=False):
    with _atomic_file(path, exclusive=exclusive) as stream:
        if checksum:
            payload = json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
            stream.write(f"{zlib.crc32(payload):08x}\n".encode("ascii"))
            stream.write(payload)
        else:
            with os.fdopen(os.dup(stream.fileno()), "w", encoding="utf-8") as writer:
                json.dump(value, writer, ensure_ascii=False, allow_nan=False, indent=2)
                writer.write("\n")


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_report(path: str) -> dict:
    with open(path, encoding="utf-8") as stream:
        report = json.load(stream)
    if (not isinstance(report, dict) or type(report.get("report_schema_version")) is not int
            or report["report_schema_version"] != REPORT_SCHEMA_VERSION
            or not REPORT_KEYS <= report.keys()):
        raise ValueError("Unsupported or incomplete Schema Probe report (expected report schema v5)")
    return report


def validate_report(report: dict) -> list[str]:
    if (not isinstance(report, dict) or type(report.get("report_schema_version")) is not int
            or report["report_schema_version"] != REPORT_SCHEMA_VERSION
            or not REPORT_KEYS <= report.keys()):
        return ["Unsupported or incomplete Schema Probe report (expected report schema v5)"]
    errors = []
    try:
        columns = report["columns"]
        fields = report["fields"]
        partitions = report["partitions"]
        source_ids = [item["partition_id"] for item in report["source_files"]]
        parquet = report["scan"].get("source_format") == "parquet"
        shared = report["scan"].get("profile_model") == "shared_tokens"
        if parquet and any(item["parser"].get("format") != "parquet"
                           or item["parser"]["columns"] != columns for item in report["source_files"]):
            errors.append("Parquet source schema differs from report columns")
        if not isinstance(columns, list) or len(set(columns)) != len(columns) or set(columns) != fields.keys():
            errors.append("Column names and report fields differ")
        if not source_ids or len(set(source_ids)) != len(source_ids) or [p["partition_id"] for p in partitions] != source_ids:
            errors.append("Partition order or identity differs from source files")
        by_part = {p["partition_id"]: p for p in partitions}
        rows = [part["rows_profiled"] for part in partitions]
        total = sum(rows)
        if "id_duplicate_check" in report:
            id_check = report["id_duplicate_check"]
            configured = [tuple(group) for group in id_check["input_groups"]]
            expected_checks = set(configured) | {(name,) for group in configured for name in group}
            groups = [tuple(check["columns"]) for check in id_check["checks"]]
            if (report["scan"]["mode"] != "full" or not configured or len(set(configured)) != len(configured)
                    or any(not group or len(set(group)) != len(group) or not set(group) <= set(columns)
                           for group in configured)
                    or len(groups) != len(expected_checks) or set(groups) != expected_checks):
                errors.append("ID duplicate check groups or scan mode are invalid")
            for check in id_check["checks"]:
                eligible, missing, values, duplicated, excess = (
                    check[key] for key in ("eligible_rows", "missing_input_rows", "duplicate_values", "duplicate_rows", "excess_rows")
                )
                if (any(type(value) is not int or value < 0 for value in (eligible, missing, values, duplicated, excess))
                        or eligible + missing != total or not 2 * values <= duplicated <= eligible
                        or duplicated - values != excess or (values == 0) != (duplicated == 0)
                        or len(check["examples"]) != min(values, 3)):
                    errors.append("ID duplicate check counts are inconsistent")
                for example in check["examples"]:
                    if (not 2 <= example["frequency"] <= duplicated or len(example["values"]) != len(check["columns"])
                            or not {example["first_part"], example["last_part"]} <= set(source_ids)
                            or any(not isinstance(value["value"], str)
                                   or len(value["value"]) > min(value["original_length"], report["scan"]["evidence_max_chars"])
                                   for value in example["values"])):
                        errors.append("ID duplicate check evidence is invalid")
        has_partition_fields = any("fields" in part for part in partitions)
        if has_partition_fields and any(part["fields"].keys() != fields.keys() for part in partitions):
            errors.append("Partition metric fields differ from report columns")
        if any(type(n) is not int or n < 0 for n in rows) or total != report["scan"]["rows_profiled"]:
            errors.append("Partition rows do not sum to report rows")
        for name, field in fields.items():
            if "description" in field and (
                not isinstance(field["description"], str) or not field["description"].strip()
            ):
                errors.append(f"{name}: description must be a nonempty string")
            if "schema_review" in field:
                error = _schema_review_error(field["schema_review"])
                if error:
                    errors.append(f"{name}: {error}")
            counts = field["type_counts"]
            native = field["native"] if parquet else None
            if any(type(n) is not int or n <= 0 for n in counts.values()) or sum(counts.values()) != total:
                errors.append(f"{name}: lexical counts do not match rows")
            for kind in set(counts) | {k for p in partitions for k in p["type_counts"][name]}:
                if counts.get(kind, 0) != sum(p["type_counts"][name].get(kind, 0) for p in partitions):
                    errors.append(f"{name}: partition type counts differ for {kind}")
            nulls = counts.get("strong_null_marker", 0)
            suspected = counts.get("weak_null_marker", 0)
            if (field["confirmed_null_count"], field["suspected_null_count"], field["non_null_count"]) != (
                nulls, suspected, total - nulls - suspected
            ):
                errors.append(f"{name}: null counts differ from lexical counts")
            numeric = field["numeric"]
            coverage = numeric["coverage"]
            expected = 0 if parquet and not shared else counts.get("integer", 0) + counts.get("decimal", 0)
            limit = report["scan"]["evidence_max_chars"]
            if not 0 <= coverage["measured"] <= coverage["observed"] == expected:
                errors.append(f"{name}: invalid numeric coverage")
            if coverage["measured"] != numeric["observed_numeric"] or coverage["complete"] != (
                expected > 0 and coverage["measured"] == expected and numeric["unbounded_exponent_count"] == 0
            ):
                errors.append(f"{name}: inconsistent numeric coverage")
            if has_partition_fields:
                parts = [part["fields"][name] for part in partitions]
                risks = Counter()
                for part in parts:
                    risks.update(part["risk_counts"])
                if dict(risks) != field["risk_counts"]:
                    errors.append(f"{name}: risk counts differ from partitions")
                if sum((part["numeric"] or {}).get("observed_numeric", 0) for part in parts) != coverage["measured"]:
                    errors.append(f"{name}: numeric measurement counts differ from partitions")
                for key in ("bool_true_count", "bool_false_count", "text_length_sum"):
                    if sum(part[key] for part in parts) != field[key]:
                        errors.append(f"{name}: {key} differs from partitions")
            boundary = {"text_length_min": field["text_length_min"], "text_length_max": field["text_length_max"]}
            if shared:
                nested = field["nested"]
                array_count = counts.get("json_array", 0)
                integer_arrays, other_arrays = nested["arrays_with_integers"], nested["other_arrays"]
                width = nested["max_array_width"]
                boundary.update(array_length_min=nested["array_length_min"], array_length_max=nested["array_length_max"],
                                array_integer_width=width)
                if (nested["array_count"] != array_count or not 0 <= nested["array_empty_count"] <= array_count
                        or not 0 <= integer_arrays <= array_count or not 0 <= other_arrays <= array_count - integer_arrays
                        or (width is not None and width not in (8, 16, 32, 64, 128, 129))
                        or (integer_arrays > 0) != (width is not None)):
                    errors.append(f"{name}: array counts or measured width differ from the observation")
                if has_partition_fields and (
                    any(sum(part["nested"][key] for part in parts) != nested[key] for key in (
                        "array_count", "array_empty_count", "array_length_sum", "arrays_with_integers", "other_arrays",
                    )) or max((part["nested"]["max_array_width"] or 0 for part in parts), default=0) != (width or 0)
                ):
                    errors.append(f"{name}: array measurements differ from partitions")
            if parquet:
                boundary.update(native_min=native["minimum"], native_max=native["maximum"])
                if not shared and native["kind"] == "array":
                    nested = field["nested"]
                    boundary.update(array_length_min=nested["array_length_min"], array_length_max=nested["array_length_max"])
                    if (nested["scope"] != "native_array_lengths"
                            or nested["array_count"] != field["non_null_count"]
                            or not 0 <= nested["array_empty_count"] <= nested["array_count"]):
                        errors.append(f"{name}: native array counts do not match the observation")
            for key in ("exact_integer_digits_max", "exact_fraction_digits_max"):
                boundary[key] = numeric[key]
                if not coverage["complete"] and numeric[key] is not None:
                    errors.append(f"{name}: {key} requires complete numeric coverage")
            marked = set()
            matched = set()
            witnessed = set()
            for cell in field["evidence"]:
                value = cell["value"]
                kind = cell["lexical_type"]
                part = by_part.get(cell["partition_id"])
                if (not isinstance(value, str) or len(value) > limit or not part
                        or not part["type_counts"][name].get(kind)
                        or cell["original_length"] < len(value)
                        or cell["truncated"] != (len(value) < cell["original_length"])):
                    errors.append(f"{name}: invalid evidence length or source")
                for reason in cell["reasons"]:
                    witnessed.add(reason)
                    if reason == "mixed_lexical_types":
                        marked.add(kind)
                    if reason in boundary:
                        if cell["severity"] != "boundary":
                            errors.append(f"{name}: boundary evidence has wrong severity")
                        if cell["metric"] == boundary[reason]:
                            matched.add(reason)
                        elif boundary[reason] is not None:
                            errors.append(f"{name}: boundary evidence disagrees for {reason}")
            non_null_kinds = counts.keys() - {"strong_null_marker", "weak_null_marker"}
            mixed = len({"number" if k in ("integer", "decimal") else k for k in non_null_kinds}) > 1
            if field["mixed_lexical_types"] != mixed:
                errors.append(f"{name}: mixed-type flag differs from lexical counts")
            if mixed and marked != non_null_kinds:
                errors.append(f"{name}: missing mixed-type evidence")
            if (field["risk_counts"].keys() - {"mixed_scalar_lexemes"}) - witnessed:
                errors.append(f"{name}: missing source evidence for recorded risks")
            if parquet and (
                any(item["parser"]["native_types"][name] != native["type"] for item in report["source_files"])
                or any(part["fields"][name]["native"]["type"] != native["type"] for part in partitions)
            ):
                errors.append(f"{name}: native declaration differs from source files")
            if shared and "candidate" not in field:
                errors.append(f"{name}: missing source type recommendation")
            if parquet and not shared:
                candidate = field["candidate"]
                nonnull = field["non_null_count"]
                kind = native["kind"]
                family = "number" if kind in ("integer", "decimal", "float") else kind
                if (suspected or not non_null_kinds <= {kind}
                        or candidate["recommended_logical_type"] != native["logical_type"]
                        or candidate["reason"] != "declared_parquet_type"
                        or candidate["status"] != "candidate" or candidate["incompatible_count"] != 0
                        or candidate["dominant_family"] != (family if nonnull else None)
                        or candidate["dominant_share"] != (1.0 if nonnull else None)):
                    errors.append(f"{name}: invalid native source observation")
            elif "candidate" in field:
                candidate = field["candidate"]
                status = candidate["status"]
                dtype = candidate["recommended_logical_type"]
                reason = candidate["reason"]
                dominant = candidate["dominant_family"]
                share = candidate["dominant_share"]
                incompatible = candidate["incompatible_count"]
                nonnull = field["non_null_count"]
                if (status not in {"candidate", "conflict", "ambiguous", "unknown"}
                        or (dtype is not None and (not isinstance(dtype, str) or not dtype.strip()))
                        or (reason is not None and (not isinstance(reason, str) or not reason.strip()))
                        or (status != "candidate" and reason is None)
                        or (nonnull and (dominant not in {"number", "text", "boolean", "array", "object", "float", "typed", "map", "json"}
                                        or type(share) not in (float, int) or not 0 < share <= 1))
                        or (not nonnull and (dominant is not None or share is not None or dtype is not None))
                        or type(incompatible) is not int or not 0 <= incompatible <= nonnull
                        or (status == "conflict") != bool(incompatible)
                        or (status == "conflict" and not mixed)
                        or (status == "candidate" and dtype is None)
                        or (status == "unknown" and (nonnull or suspected))):
                    errors.append(f"{name}: invalid source type recommendation")
                if dtype in ("int8", "int16", "int32", "int64", "int128"):
                    bits = int(dtype[3:])
                    low, high = numeric["integer_min128"], numeric["integer_max128"]
                    if (not coverage["complete"] or not counts.get("integer") or counts.get("decimal")
                            or numeric["int128_overflow_count"] or type(low) is not int or type(high) is not int
                            or not -(1 << (bits - 1)) <= low <= high < (1 << (bits - 1))):
                        errors.append(f"{name}: recommended integer width does not fit the observed range")
                if (shared and dominant == "array" and 100 * array_count >= 80 * nonnull
                        and integer_arrays and not other_arrays):
                    expected_array_type = "integer_text" if width == 129 else f"int{width}"
                    if dtype != f"array<{expected_array_type}>":
                        errors.append(f"{name}: recommended array width differs from scanned values")
                if isinstance(dtype, str) and dtype.startswith("decimal("):
                    integer_digits = numeric["exact_integer_digits_max"]
                    fractional_digits = numeric["exact_fraction_digits_max"]
                    if (not coverage["complete"] or not counts.get("decimal")
                            or type(integer_digits) is not int or integer_digits < 0
                            or type(fractional_digits) is not int or fractional_digits < 0):
                        errors.append(f"{name}: decimal recommendation requires complete measured precision")
                    else:
                        precision = max(1, integer_digits + fractional_digits)
                        if (precision > 38 or dtype != f"decimal({precision},{fractional_digits})"
                                or (numeric["decimal_precision"], numeric["decimal_scale"]) != (precision, fractional_digits)):
                            errors.append(f"{name}: decimal recommendation differs from the measured precision")
            if any(value is not None and key not in matched for key, value in boundary.items()):
                errors.append(f"{name}: missing evidence for measured extrema")
    except (KeyError, TypeError, AttributeError, ValueError) as error:
        errors.append(f"Malformed report data: {error}")
    return errors


def _schema_review_error(review: object) -> str | None:
    if not isinstance(review, dict) or review.keys() - {"status", "logical_type", "comment"}:
        return "字段审批格式无效"
    if not isinstance(review.get("status"), str) or review["status"] not in SCHEMA_REVIEW_STATUSES:
        return "字段审批结论无效"
    for key in ("logical_type", "comment"):
        if key in review and (not isinstance(review[key], str) or not review[key].strip()):
            return f"字段审批的 {key} 必须是非空文本"
    if review["status"] == "approved" and "logical_type" not in review:
        return "已通过的字段必须有审批类型"
    return None


def write_descriptions(
    report_path: str | Path,
    observation_id: str,
    descriptions: dict[str, str],
    output_path: str | Path | None = None,
) -> tuple[Path, int]:
    source = Path(report_path).expanduser()
    output = Path(output_path).expanduser() if output_path is not None else source.parent / "reviewed" / "probe_report.json"
    if output.resolve() == source.resolve():
        raise ValueError("回填后的报告路径必须与原报告不同")
    report = read_report(str(source))
    issues = validate_report(report)
    if issues:
        raise ValueError("原报告校验失败：" + "；".join(issues[:12]))
    if observation_id != report["observation_id"]:
        raise ValueError("填写文件与所选报告的观察编号不匹配")
    if descriptions.keys() != report["fields"].keys():
        raise ValueError("填写文件与报告字段清单不一致")

    count = 0
    for name, value in descriptions.items():
        description = value.strip()
        if description:
            report["fields"][name]["description"] = description
            count += 1
        else:
            report["fields"][name].pop("description", None)
    output.parent.mkdir(parents=True, exist_ok=True)
    _atomic_json(output, report)
    return output.resolve(), count
