"""Combine independent partition observations without database dependencies."""
from collections import Counter
from decimal import Decimal, InvalidOperation
import json
import re

from .array_types import integer_array_type
from .models import (
    CandidateType, EvidenceItem, FieldObservation, NestedObservation,
    NumericEnvelope, PartitionSummary,
)


def _signed_width(low: int, high: int) -> int | None:
    return next((bits for bits in (8, 16, 32, 64, 128)
                 if -(1 << (bits - 1)) <= low <= high < (1 << (bits - 1))), None)


def _numeric(parts: list[FieldObservation], counts: Counter) -> NumericEnvelope:
    measured = [part.numeric for part in parts if part.numeric is not None]
    result = NumericEnvelope()
    result.observed_numeric = sum(item.observed_numeric for item in measured)
    for key in ("scientific_notation_count", "binary_zero_count", "binary_one_count", "other_integer_count"):
        setattr(result, key, sum(getattr(item, key) for item in measured))
    result.int128_overflow_count = sum(item.int128_overflow_count for item in measured)
    result.unbounded_exponent_count = sum(item.unbounded_exponent_count for item in measured)
    observed = counts["integer"] + counts["decimal"]
    complete = observed > 0 and result.observed_numeric == observed and not result.unbounded_exponent_count
    result.coverage = {"observed": observed, "measured": result.observed_numeric, "complete": complete}
    for key, op in (("numeric_min_approx", min), ("numeric_max_approx", max),
                    ("significant_digits_max", max), ("fraction_digits_max", max)):
        values = [getattr(item, key) for item in measured if getattr(item, key) is not None]
        setattr(result, key, op(values) if values else None)
    if complete:
        for name in ("exact_integer_digits_max", "exact_fraction_digits_max"):
            values = [getattr(item, name) for item in measured if getattr(item, name) is not None]
            setattr(result, name, max(values) if values else None)
        left, right = result.exact_integer_digits_max, result.exact_fraction_digits_max
        if left is not None and right is not None:
            result.decimal_precision = max(1, left + right)
            result.decimal_scale = right
    if complete and not result.int128_overflow_count:
        lows = [item.integer_min128 for item in measured if item.integer_min128 is not None]
        highs = [item.integer_max128 for item in measured if item.integer_max128 is not None]
        if lows and highs:
            result.integer_min128, result.integer_max128 = min(lows), max(highs)
            result.integer_signed_bits = _signed_width(result.integer_min128, result.integer_max128)
    if not result.observed_numeric:
        for key in ("scientific_notation_count", "binary_zero_count", "binary_one_count",
                    "other_integer_count", "int128_overflow_count", "unbounded_exponent_count"):
            setattr(result, key, None)
    return result


def _nested(parts: list[FieldObservation]) -> NestedObservation:
    result = NestedObservation()
    for part in parts:
        nested = part.nested
        for key in ("observed_cells", "skipped_cells", "array_count", "array_empty_count", "array_length_sum"):
            setattr(result, key, getattr(result, key) + getattr(nested, key))
        for key, op in (("array_length_min", min), ("array_length_max", max)):
            value = getattr(nested, key)
            current = getattr(result, key)
            if value is not None:
                setattr(result, key, value if current is None else op(current, value))
        result.arrays_with_integers += nested.arrays_with_integers
        result.other_arrays += nested.other_arrays
        result.limited |= nested.limited
        if nested.max_array_width is not None:
            result.max_array_width = max(result.max_array_width or 0, nested.max_array_width)
        for path, kinds in nested.path_types.items():
            if path not in result.path_types and len(result.path_types) >= 4096:
                result.limited = True
                continue
            result.path_types[path] = sorted(set(result.path_types.get(path, [])) | set(kinds))
    for path, kinds in result.path_types.items():
        integers = {kind for kind in kinds if kind in {"integer", "int8", "int16", "int32", "int64", "int128"}}
        if integers:
            widest = "integer" if "integer" in integers else max(integers, key=lambda x: int(x[3:]))
            result.path_types[path] = sorted((set(kinds) - integers) | {widest})
    if result.max_array_width and not result.other_arrays:
        integer_types = {"integer", "int8", "int16", "int32", "int64", "int128"}
        result.path_types["$"] = sorted(set(result.path_types.get("$", ())) | {"array"})
        member = "integer" if result.max_array_width == 129 else f"int{result.max_array_width}"
        result.path_types["$/[]"] = sorted((set(result.path_types.get("$/[]", ())) - integer_types) | {member})
    result.array_length_mean = (round(result.array_length_sum / result.array_count, 2)
                                if result.array_count else None)
    result.scope = "bounded_structure_and_full_flat_integer_array_scan"
    result.limits = {"max_cell_chars": 65536, "max_members_per_container": 128,
                     "max_depth": 8, "max_distinct_paths": 4096}
    return result


def _nested_type(nested: NestedObservation, family: str) -> tuple[str, bool]:
    paths = {path: set(kinds) for path, kinds in nested.path_types.items()}
    if nested.max_array_width and not nested.other_arrays:
        width = nested.max_array_width
        paths.setdefault("$", set()).add("array")
        paths["$/[]"] = {"integer" if width == 129 else f"int{width}"}
    children = {}
    uncertain = False
    for path in sorted(paths, key=lambda value: (-value.count("/"), value)):
        kinds = paths[path] - {"null"}
        if not kinds:
            hint = "unknown"
        elif kinds <= {"integer", "int8", "int16", "int32", "int64", "int128", "decimal"}:
            if "integer" in kinds:
                hint = "json" if "decimal" in kinds else "integer_text"
            elif "decimal" in kinds:
                hint = "float64"
            else:
                hint = max(kinds, key=lambda kind: int(kind[3:]))
        elif kinds == {"array"}:
            member = children.get(path, {}).get("[]")
            uncertain |= member is None
            hint = f"array<{member or 'unknown'}>"
        elif kinds == {"object"}:
            members = children.get(path, {})
            uncertain |= not members
            hint = "object<" + (",".join(f"{k}:{v}" for k, v in sorted(members.items())) or "unknown") + ">"
        else:
            hint = next(iter(kinds)) if len(kinds) == 1 else "json"
        uncertain |= hint in ("unknown", "json")
        if path == "$":
            if hint.startswith(family + "<"):
                return hint, uncertain
            return f"{family}<unknown>", True
        parent, key = path.rsplit("/", 1)
        if key != "[]":
            key = key.replace("~2", "[").replace("~1", "/").replace("~0", "~")
            if not key or re.search(r'[,<>:"\\\x00-\x1f]', key) or key == "[]":
                key = json.dumps(key, ensure_ascii=False)
        children.setdefault(parent, {})[key] = hint
    return f"{family}<unknown>", True


def _number_type(name: str, counts: Counter, numeric: NumericEnvelope, leading_zero: int) -> str | None:
    if not numeric.coverage or not numeric.coverage["complete"]:
        return None
    if leading_zero:
        return "string"
    if counts["decimal"]:
        precision = numeric.decimal_precision
        if numeric.unbounded_exponent_count or (precision or 0) > 38:
            return "numeric_text"
        return f"decimal({precision},{numeric.decimal_scale})" if precision is not None else None
    if numeric.int128_overflow_count:
        return "integer_text"
    if (numeric.binary_zero_count and numeric.binary_one_count and not numeric.other_integer_count
            and numeric.binary_zero_count + numeric.binary_one_count == counts["integer"]
            and name.lower().startswith(("is_", "has_", "flag_", "can_"))):
        return "boolean"
    return f"int{numeric.integer_signed_bits}" if numeric.integer_signed_bits is not None else None


def _recommend(name: str, counts: Counter, risks: Counter, numeric: NumericEnvelope,
               nested: NestedObservation, native: dict | None) -> CandidateType:
    families = {"number": ("integer", "decimal"), "text": ("text",), "boolean": ("boolean",),
                "array": ("json_array",), "object": ("json_object",), "float": ("float",),
                "typed": ("typed",), "map": ("map",), "json": ("json",)}
    groups = {key: sum(counts[k] for k in kinds) for key, kinds in families.items()}
    total = sum(groups.values())
    if not total:
        reason = ("only_weak_null_candidates" if counts["weak_null_marker"] else
                  "only_null_markers" if counts["strong_null_marker"] else "no_observed_rows")
        return CandidateType(None, "ambiguous" if counts["weak_null_marker"] else "unknown", reason, None, None, 0)
    family = max(groups, key=groups.get)
    dominant = groups[family]
    share = round(dominant / total, 8)
    if family == "text" and (scalar := groups["number"] + groups["boolean"]):
        risks["mixed_scalar_lexemes"] = scalar
    if 100 * dominant < 80 * total:
        return CandidateType(None, "ambiguous", "no_dominant_type", family, share, 0)
    incompatible = counts["json_array"] + counts["json_object"] if family == "text" else total - dominant
    status = "conflict" if incompatible else "candidate"
    reason = "incompatible_type_families" if incompatible else None
    if not incompatible and total < 5:
        status, reason = "ambiguous", "insufficient_nonnull"
    elif not incompatible and family == "text" and counts["weak_null_marker"]:
        status, reason = "ambiguous", "text_with_weak_null_candidates"
    elif not incompatible and family == "number":
        if risks["precision_gt38"] or risks["int64_overflow"]:
            status, reason = "ambiguous", "wide_numeric_values"
        elif counts["decimal"] and risks["double_nonfinite"]:
            status, reason = "ambiguous", "double_conversion_failed"
        elif not counts["decimal"] and risks["leading_zero"]:
            status, reason = "ambiguous", "leading_zero"
    if family == "number":
        dtype = _number_type(name, counts, numeric, risks["leading_zero"])
        if not dtype:
            reason = reason or "incomplete_numeric_coverage"
            if status == "candidate":
                status = "ambiguous"
    elif family in {"array", "object"}:
        array_type = integer_array_type(counts, nested) if family == "array" else None
        uncertain = False
        if array_type:
            dtype = array_type
        elif native and native.get("kind") == {"object": "json_object", "array": "array"}[family]:
            dtype = native["logical_type"]
        else:
            dtype, uncertain = _nested_type(nested, family)
        if family == "array" and nested.other_arrays and dtype.startswith("array<int"):
            dtype, uncertain = "array<json>", True
        if uncertain:
            reason = reason or "nested_structure_uncertain"
    elif family in {"float", "typed", "map", "json"}:
        dtype = native["logical_type"] if native else None
        if dtype is None and status == "candidate":
            status, reason = "ambiguous", "missing_native_type"
    else:
        dtype = "boolean" if family == "boolean" else "string"
    return CandidateType(dtype, status, reason, family, share, incompatible)


def _evidence(parts: list[FieldObservation]) -> list[EvidenceItem]:
    selected = {}
    for part in parts:
        for evidence in part.evidence:
            for reason in evidence.reasons:
                key = (reason, evidence.lexical_type) if reason == "mixed_lexical_types" else (reason, "")
                old = selected.get(key)
                replace = old is None
                if old is not None and reason in {"text_length_min", "text_length_max", "native_min", "native_max",
                                                  "array_length_min", "array_length_max", "array_integer_width",
                                                  "exact_integer_digits_max", "exact_fraction_digits_max"}:
                    left, right = evidence.metric, old.metric
                    if reason in {"native_min", "native_max"} and isinstance(left, str):
                        try:
                            left, right = Decimal(left), Decimal(right)
                        except InvalidOperation:
                            left, right = evidence.metric, old.metric
                    replace = left < right if reason.endswith("_min") else left > right
                if replace:
                    selected[key] = evidence
    result = []
    for (reason, _), item in selected.items():
        result.append(EvidenceItem(item.value, item.lexical_type, item.partition_id,
                                   item.original_length, item.truncated, [reason], item.severity,
                                   item.metric, item.representation))
    return result


def merge_partitions(partitions: list[PartitionSummary]) -> dict[str, FieldObservation]:
    if not partitions:
        return {}
    names = set(partitions[0].fields)
    if any(set(part.fields) != names for part in partitions):
        raise ValueError("Partition fields differ")
    merged = {}
    for name in partitions[0].fields:
        fields = [part.fields[name] for part in partitions]
        counts, risks = Counter(), Counter()
        for field in fields:
            counts.update(field.type_counts)
            risks.update(field.risk_counts)
        numeric, nested = _numeric(fields, counts), _nested(fields)
        candidate = _recommend(name, counts, risks, numeric, nested, fields[0].native)
        nested.has_approximate_numeric_hint = bool(
            candidate.recommended_logical_type
            and candidate.recommended_logical_type.startswith(("array<", "object<"))
            and re.search(r"[<:]float64[,>]", candidate.recommended_logical_type)
        )
        evidence = _evidence(fields)
        native = dict(fields[0].native) if fields[0].native is not None else None
        if native is not None:
            for cell in evidence:
                if "native_min" in cell.reasons:
                    native["minimum"] = cell.metric
                if "native_max" in cell.reasons:
                    native["maximum"] = cell.metric
        strong, weak = counts["strong_null_marker"], counts["weak_null_marker"]
        total = sum(counts.values())
        kinds = counts.keys() - {"strong_null_marker", "weak_null_marker"}
        mixed = len({"number" if k in {"integer", "decimal"} else k for k in kinds}) > 1
        if not mixed:
            evidence = [item for item in evidence if "mixed_lexical_types" not in item.reasons]
        lengths = [field.text_length_min for field in fields if field.text_length_min is not None]
        maxima = [field.text_length_max for field in fields if field.text_length_max is not None]
        text_sum = sum(field.text_length_sum for field in fields)
        merged[name] = FieldObservation(
            dict(counts), dict(risks), numeric, nested, evidence, candidate,
            native=native, text_length_sum=text_sum,
            text_length_min=min(lengths) if lengths else None,
            text_length_max=max(maxima) if maxima else None,
            bool_true_count=sum(field.bool_true_count for field in fields),
            bool_false_count=sum(field.bool_false_count for field in fields),
            confirmed_null_count=strong, suspected_null_count=weak,
            non_null_count=total - strong - weak,
            text_length_avg=text_sum / counts["text"] if counts["text"] else None,
            mixed_lexical_types=mixed,
        )
    return merged
