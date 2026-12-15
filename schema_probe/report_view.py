"""Common report presentation data for HTML, CSV, and Excel exports."""
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any


_LABELS = {
    "integer": "整数", "decimal": "小数", "boolean": "布尔",
    "json_array": "JSON 数组", "json_object": "JSON 对象", "text": "文本",
    "mixed_lexical_types": "类型混用", "weak_null": "疑似空值",
    "strong_null_marker": "确认空值", "weak_null_marker": "疑似空值",
    "precision_gt15": "有效位数超过 15", "precision_gt38": "有效位数超过 38",
    "leading_zero": "整数有前导零", "double_nonfinite": "Double 转换异常",
    "int64_overflow": "超出 Int64", "int128_overflow": "超出 Int128",
    "exponent_out_of_range": "指数超出测量范围", "bounded_nested_structure": "结构观察样例",
    "text_length_min": "最短文本", "text_length_max": "最长文本",
    "exact_integer_digits_max": "最大整数位数", "exact_fraction_digits_max": "最大小数位数",
    "only_weak_null_candidates": "只有疑似空值", "no_dominant_type": "无类型达到 80%",
    "insufficient_nonnull": "少于 5 个非空值", "text_with_weak_null_candidates": "文本含疑似空值",
    "wide_numeric_values": "超出常规整数或小数范围", "double_conversion_failed": "Double 转换异常",
    "incomplete_numeric_coverage": "数字测量覆盖不足",
    "mixed_scalar_lexemes": "文本主导列中的数值或布尔词法",
    "float": "浮点", "array": "数组", "object": "结构体", "map": "映射", "json": "JSON",
    "binary": "二进制", "date": "日期", "typed": "已声明类型", "nonfinite_float": "非有限浮点值",
    "native_min": "实测最小值", "native_max": "实测最大值",
    "array_length_min": "最短数组", "array_length_max": "最长数组", "native_example": "原生值样例",
    "array_integer_width": "决定数组整数位宽的样例", "array_non_integer": "含非整数成员的数组",
}


@dataclass(frozen=True)
class FieldEvidence:
    label: str
    length: str
    value: str
    source: str


@dataclass(frozen=True)
class FieldReview:
    name: str
    suggested: str
    value_types: str
    nonnull: int
    confirmed: int
    suspected: int
    bounds: list[str]
    flags: list[str]
    attention: list[FieldEvidence]
    boundaries: list[FieldEvidence]
    description: str


@dataclass(frozen=True)
class IDReview:
    fields: tuple[str, ...]
    caption: str
    counts: tuple[int, int, int, int]
    samples: list[tuple[str, str]]
    highlight_duplicate: bool


def as_report_dict(report: Any) -> dict:
    """Normalize a ProbeReport dataclass or raw report dict into a plain dict."""
    return report.to_dict() if hasattr(report, "to_dict") else report


def scan_caption(scan: dict) -> str:
    if scan["mode"] == "full":
        return "Full · 全量"
    return f"Sample · 抽样概率 {scan['sample_percent']:g}%"


def id_reviews(report: Any) -> Iterator[IDReview]:
    report = as_report_dict(report)
    check = report.get("id_duplicate_check")
    if not check:
        return
    sources = {item["partition_id"]: item["path"] for item in report.get("source_files", [])}
    input_groups = {tuple(group) for group in check["input_groups"]}
    for item in check["checks"]:
        columns = tuple(item["columns"])
        caption = "联合 ID 输入" if len(columns) > 1 else ("单列 ID 输入" if columns in input_groups else "依赖字段")
        counts = (item["duplicate_values"], item["duplicate_rows"], item["excess_rows"], item["missing_input_rows"])
        samples = []
        for example in item.get("examples", []):
            values = " · ".join(
                value["value"] + ("…" if len(value["value"]) < value["original_length"] else "")
                for value in example["values"]
            )
            parts = " / ".join(dict.fromkeys(sources.get(example[key], example[key]) for key in ("first_part", "last_part")))
            samples.append((f"{values} × {example['frequency']:,}", parts))
        yield IDReview(columns, caption, counts, samples, columns in input_groups and counts[0] > 0)


def field_reviews(report: Any) -> Iterator[FieldReview]:
    report = as_report_dict(report)
    rows_profiled = report["scan"]["rows_profiled"]
    sources = {item["partition_id"]: item["path"] for item in report.get("source_files", [])}
    for name in report["columns"]:
        field = report["fields"][name]
        numeric = field.get("numeric") or {}
        nested = field.get("nested") or {}
        coverage = numeric.get("coverage") or {"observed": 0, "measured": 0, "complete": False}
        counts = field.get("type_counts") or {}
        nonnull, confirmed, suspected = (
            field[key] for key in ("non_null_count", "confirmed_null_count", "suspected_null_count")
        )
        bounds, flags = [], []
        native = field.get("native")
        if native is not None:
            bounds.append(f"源类型 {native['type']}")
            if native.get("minimum") is not None:
                bounds.append(f"实测范围 {native['minimum']}–{native['maximum']}")
            if (native.get("kind") == "array" and nested.get("scope") == "native_array_lengths"
                    and nested.get("array_length_max") is not None):
                bounds.append(f"实测数组长度 {nested['array_length_min']:,}–{nested['array_length_max']:,}")
        candidate = field.get("candidate")
        suggested = "未记录推荐"
        if candidate is not None:
            suggested = candidate["recommended_logical_type"] or "暂无推荐"
            status = candidate["status"]
            if status == "conflict":
                flags.append(f"类型冲突 {candidate['incompatible_count']:,} 条")
            elif status == "ambiguous":
                reason = _LABELS.get(candidate.get("reason"))
                flags.append(f"推荐待确认（{reason}）" if reason else "推荐待确认")
            if suggested == "numeric_text":
                flags.append("超出 Decimal 精度或指数范围")
        if not rows_profiled:
            bounds.append("本次无观测行")
        elif confirmed == rows_profiled:
            flags.append("全空")
        if rows_profiled and 0 < nonnull * 1000 < rows_profiled:
            flags.append("非空值稀疏")
        if field.get("mixed_lexical_types") and (candidate is None or candidate["status"] != "conflict"):
            flags.append("类型混用")
        for reason, count in (field.get("risk_counts") or {}).items():
            flags.append(f"{_LABELS.get(reason, reason)} {count:,} 条")
        if field.get("text_length_max") is not None:
            bounds.append(f"文本长度 {field['text_length_min']}–{field['text_length_max']}")
        if numeric.get("integer_min128") is not None and numeric.get("integer_max128") is not None:
            bounds.append(f"整数范围 {numeric['integer_min128']}–{numeric['integer_max128']}")
        if numeric.get("integer_signed_bits") is not None:
            bounds.append(f"整数位宽 {numeric['integer_signed_bits']} 位")
        if numeric.get("decimal_precision") is not None:
            bounds.append(
                f"整数 {numeric['exact_integer_digits_max']} 位 / 小数 {numeric['exact_fraction_digits_max']} 位"
            )
            bounds.append(f"precision={numeric['decimal_precision']} / scale={numeric['decimal_scale']}")
        if coverage.get("observed") and not coverage.get("complete"):
            flags.append(f"精度覆盖不足（已测 {coverage['measured']:,}/{coverage['observed']:,}）")
        nested_total = counts.get("json_array", 0) + counts.get("json_object", 0)
        width = nested.get("max_array_width")
        other_arrays = nested.get("other_arrays", 0)
        exact_array = bool(width and not other_arrays and not counts.get("json_object"))
        if exact_array:
            width_label = "超出 int128" if width == 129 else f"int{width}"
            bounds.append(f"整数数组位宽 {width_label}（覆盖本次扫描的全部数组）")
        elif nested_total:
            bounds.append(f"有界结构观察 {nested.get('observed_cells', 0):,}/{nested_total:,} 个单元格")
        path_types = nested.get("path_types") or {}
        if counts.get("json_array"):
            members = path_types.get("$/[]", ())
            if members and not exact_array:
                bounds.append(f"已观察数组元素 {', '.join(members)}")
            if not set(members) - {"null"}:
                flags.append("数组非空元素类型未知")
            if nested.get("array_length_max") is not None:
                bounds.append(f"已观察数组长度 {nested['array_length_min']:,}–{nested['array_length_max']:,}")
        if nested.get("skipped_cells") and not exact_array:
            flags.append(f"跳过 {nested['skipped_cells']:,} 个结构样本")
        if nested.get("limited") and not exact_array:
            flags.append("结构观察达到成员、深度或路径上限")
        if nested.get("has_approximate_numeric_hint"):
            flags.append("嵌套 float64 为观察提示，成员精度待确认")
        if any(len(set(kinds) - {"null"}) > 1 for path, kinds in path_types.items() if path != "$"):
            flags.append("嵌套元素类型混用")
        if candidate and candidate.get("reason") == "nested_structure_uncertain":
            flags.append("部分嵌套类型未知或混用")
        value_types = "；".join(
            f"{_LABELS.get(kind, kind)} {count:,}"
            for kind, count in counts.items() if kind not in ("strong_null_marker", "weak_null_marker")
        )
        attention, boundaries = [], []
        for cell in field.get("evidence", []):
            reasons = "、".join(_LABELS.get(reason, reason) for reason in cell["reasons"])
            metric = cell.get("metric")
            if metric is not None:
                rendered_metric = f"{metric:,}" if isinstance(metric, (int, float)) else str(metric)
                reasons += f" {rendered_metric}"
            kind = _LABELS.get(cell["lexical_type"], cell["lexical_type"])
            partition = cell["partition_id"]
            source = f"{partition} · {sources.get(partition, partition)}"
            length = f"原长 {cell['original_length']:,} 字符"
            if cell["truncated"]:
                length += "，已截断"
            evidence_column = boundaries if cell["severity"] == "boundary" else attention
            evidence_column.append(FieldEvidence(f"{reasons} · {kind}", length, cell["value"], source))
        yield FieldReview(
            name, suggested, value_types, nonnull, confirmed, suspected, bounds, flags,
            attention, boundaries, field.get("description") or "",
        )
