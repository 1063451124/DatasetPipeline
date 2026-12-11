"""Excel export and field-description import."""
from io import BytesIO
from pathlib import Path
import os
import tempfile

from openpyxl import Workbook, load_workbook
from openpyxl.styles import PatternFill

from .models import read_report, validate_report
from .runner import _atomic_json


def _xml_text(value: str) -> str:
    result = []
    for char in value:
        code = ord(char)
        if char == "\\":
            result.append("\\\\")
        elif code in (9, 10, 13) or 0x20 <= code <= 0xD7FF or 0xE000 <= code <= 0xFFFD or 0x10000 <= code <= 0x10FFFF:
            result.append(char)
        else:
            result.append(f"\\u{code:04x}")
    return "".join(result)


def _append(sheet, values):
    sheet.append([_xml_text(value) if isinstance(value, str) else value for value in values])
    for cell, value in zip(sheet[sheet.max_row], values):
        if isinstance(value, str):
            cell.data_type = "s"


def export_review_xlsx(report_path: str | Path, output_path: str | Path | None = None) -> Path:
    report = read_report(report_path)
    output = Path(output_path) if output_path else Path(report_path).with_name("probe_report_fields.xlsx")
    if output.resolve() == Path(report_path).resolve():
        raise ValueError("Excel output must differ from the report path")
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "字段报告"
    _append(sheet, ["字段", "推荐类型", "字段描述", "类型统计", "非空", "确认空值", "疑似空值"])
    for name in report.columns:
        field = report.fields[name]
        candidate = field.candidate.recommended_logical_type if field.candidate else None
        _append(sheet, [name, candidate, field.description or "", str(field.type_counts),
                      field.non_null_count, field.confirmed_null_count, field.suspected_null_count])
        sheet.cell(sheet.max_row, 3).fill = PatternFill("solid", fgColor="DCEFFF")
    sheet.freeze_panes = "A2"
    for column, width in {"A": 28, "B": 24, "C": 45, "D": 42, "E": 14, "F": 14, "G": 14}.items():
        sheet.column_dimensions[column].width = width
    evidence_sheet = workbook.create_sheet("证据")
    _append(evidence_sheet, ["字段", "原因", "级别", "原长度", "值", "分片", "截断"])
    for name in report.columns:
        for cell in report.fields[name].evidence:
            _append(evidence_sheet, [name, ", ".join(cell.reasons), cell.severity, cell.original_length,
                                   cell.value, cell.partition_id, cell.truncated])
    checks = workbook.create_sheet("ID 重复检查")
    _append(checks, ["字段", "有效行数", "缺失行数", "重复值数", "重复行数", "超出唯一行数", "样例"])
    if report.id_duplicate_check:
        for item in report.id_duplicate_check.checks:
            _append(checks, [", ".join(item["columns"]), item["eligible_rows"], item["missing_input_rows"],
                           item["duplicate_values"], item["duplicate_rows"], item["excess_rows"],
                           str(item["examples"])])
    info = workbook.create_sheet("报告信息")
    _append(info, ["项目", "内容"])
    _append(info, ["观察编号", report.observation_id])
    _append(info, ["数据集", report.dataset_id])
    _append(info, ["字符提示", "XML 不支持的字符使用 \\uXXXX 转义，反斜杠显示为双反斜杠。"])
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=output.parent, prefix=".xlsx-", suffix=".xlsx", delete=False) as stream:
            temporary = stream.name
        workbook.save(temporary)
        os.replace(temporary, output)
    finally:
        if temporary and os.path.exists(temporary):
            os.unlink(temporary)
        workbook.close()
    return output.resolve()


def import_review_xlsx(report_path: str | Path, content: bytes,
                       output_path: str | Path | None = None) -> tuple[Path, int]:
    report = read_report(report_path)
    workbook = load_workbook(BytesIO(content), read_only=True, data_only=False)
    try:
        info = dict(workbook["报告信息"].iter_rows(min_row=2, max_col=2, values_only=True))
        if info.get("观察编号") != report.observation_id:
            raise ValueError("Excel observation ID differs from report")
        sheet = workbook["字段报告"]
        headers = [cell.value for cell in next(sheet.iter_rows(max_row=1))]
        if headers.count("字段") != 1 or headers.count("字段描述") != 1:
            raise ValueError("Missing or duplicate field headers")
        name_index, description_index = headers.index("字段"), headers.index("字段描述")
        descriptions = {}
        original_names = {_xml_text(name): name for name in report.columns}
        for row in sheet.iter_rows(min_row=2):
            name, description = row[name_index], row[description_index]
            if name.value is None and description.value is None:
                continue
            if name.data_type in {"f", "e"} or description.data_type in {"f", "e"}:
                raise ValueError("Field names and descriptions must be plain text")
            original_name = original_names.get(name.value)
            if not isinstance(name.value, str) or original_name is None or original_name in descriptions:
                raise ValueError("Invalid or duplicate field name")
            if description.value is not None and not isinstance(description.value, str):
                raise ValueError("Description must be text")
            entered = (description.value or "").strip()
            previous = report.fields[original_name].description or ""
            descriptions[original_name] = previous if entered == _xml_text(previous).strip() else entered
    finally:
        workbook.close()
    if set(descriptions) != set(report.columns):
        raise ValueError("Workbook fields differ from report")
    for name, value in descriptions.items():
        report.fields[name].description = value or None
    errors = validate_report(report)
    if errors:
        raise ValueError("; ".join(errors))
    output = Path(output_path) if output_path else Path(report_path).parent / "reviewed" / "probe_report.json"
    if output.resolve() == Path(report_path).resolve():
        raise ValueError("Output must differ from source report")
    _atomic_json(output, report.to_dict())
    return output.resolve(), sum(bool(value) for value in descriptions.values())
