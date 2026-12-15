"""Excel export and field-description import reusing shared report presentation."""
from io import BytesIO
import os
from pathlib import Path
import tempfile

from openpyxl import Workbook, load_workbook
from openpyxl.styles import Alignment, Font, PatternFill

from .descriptions import write_descriptions
from .models import read_report
from .report_view import field_reviews, id_reviews, scan_caption

_INFO_SHEET = "报告信息"
_FIELD_SHEET = "字段报告"
_DESCRIPTION = "字段描述"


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


def _append(sheet, values, *, header: bool = False):
    sheet.append([_xml_text(value) if isinstance(value, str) else value for value in values])
    header_fill = PatternFill("solid", fgColor="234160")
    header_font = Font(bold=True, color="FFFFFF")
    wrap_top = Alignment(vertical="top", wrap_text=True)
    wrap_center = Alignment(vertical="center", wrap_text=True)
    for cell, value in zip(sheet[sheet.max_row], values):
        if isinstance(value, str):
            cell.data_type = "s"
        if header:
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = wrap_center
        else:
            cell.alignment = wrap_top
    if header:
        sheet.row_dimensions[sheet.max_row].height = 25


def export_review_xlsx(report_path: str | Path, output_path: str | Path | None = None) -> Path:
    report = read_report(report_path)
    report_dict = report.to_dict()
    output = Path(output_path) if output_path else Path(report_path).with_name("probe_report_fields.xlsx")
    if output.resolve() == Path(report_path).resolve():
        raise ValueError("Excel output must differ from the report path")

    workbook = Workbook()
    sheet = workbook.active
    sheet.title = _FIELD_SHEET
    _append(sheet, ["字段", "推荐类型", _DESCRIPTION, "观察类型及条数", "非空", "确认空值", "疑似空值", "边界及覆盖", "关注项"], header=True)
    edit_fill = PatternFill("solid", fgColor="DCEFFF")

    evidence_rows = []
    for row in field_reviews(report_dict):
        _append(sheet, [
            row.name, row.suggested, row.description, row.value_types,
            row.nonnull, row.confirmed, row.suspected, "\n".join(row.bounds), "\n".join(row.flags),
        ])
        desc_cell = sheet.cell(sheet.max_row, 3)
        desc_cell.fill = edit_fill
        desc_cell.number_format = "@"
        for kind, samples in (("源值样例", row.attention), ("边界样例", row.boundaries)):
            evidence_rows.extend((row.name, kind, cell.label, cell.length, cell.value, cell.source) for cell in samples)

    sheet.freeze_panes = "B2"
    if sheet.max_row > 1:
        sheet.auto_filter.ref = f"A1:I{sheet.max_row}"
    for column, width in {"A": 25, "B": 23, "C": 44, "D": 26, "E": 13, "F": 13, "G": 13, "H": 35, "I": 33}.items():
        sheet.column_dimensions[column].width = width

    evidence_sheet = workbook.create_sheet("证据")
    _append(evidence_sheet, ["字段", "类别", "证据原因", "长度", "值", "来源"], header=True)
    for item in evidence_rows:
        _append(evidence_sheet, item)
    evidence_sheet.freeze_panes = "B2"
    for column, width in {"A": 24, "B": 15, "C": 33, "D": 23, "E": 58, "F": 46}.items():
        evidence_sheet.column_dimensions[column].width = width

    checks = workbook.create_sheet("ID 重复检查")
    _append(checks, ["源字段", "检查", "重复值组", "涉及行", "超出唯一的行", "缺少输入", "重复样例"], header=True)
    for check in id_reviews(report_dict):
        examples = "\n\n".join(f"{value}\n{path}" for value, path in check.samples)
        _append(checks, [" + ".join(check.fields), check.caption, *check.counts, examples])
    checks.freeze_panes = "B2"
    for column, width in {"A": 28, "B": 22, "C": 14, "D": 14, "E": 17, "F": 14, "G": 62}.items():
        checks.column_dimensions[column].width = width

    info = workbook.create_sheet(_INFO_SHEET)
    _append(info, ["项目", "内容"], header=True)
    scan = report_dict["scan"]
    for item in (
        ("数据集", report.dataset_id),
        ("观察编号", report.observation_id),
        ("源格式", (scan.get("source_format") or "csv").upper()),
        ("扫描模式", scan_caption(scan)),
        ("扫描行数", scan["rows_profiled"]),
        ("填写方法", "只填写「字段报告」中浅蓝色的「字段描述」列。"),
        ("字符提示", "XML 不支持的字符使用 \\uXXXX 转义，反斜杠显示为双反斜杠。"),
    ):
        _append(info, item)
    for column, width in {"A": 18, "B": 74}.items():
        info.column_dimensions[column].width = width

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
        if _INFO_SHEET not in workbook.sheetnames:
            raise ValueError(f"Excel 缺少「{_INFO_SHEET}」工作表")
        info = dict(workbook[_INFO_SHEET].iter_rows(min_row=2, max_col=2, values_only=True))
        observation_id = info.get("观察编号")
        if not observation_id:
            raise ValueError("Excel 缺少观察编号")
        sheet_name = _FIELD_SHEET if _FIELD_SHEET in workbook.sheetnames else ("字段审批" if "字段审批" in workbook.sheetnames else None)
        if sheet_name is None:
            raise ValueError(f"Excel 缺少「{_FIELD_SHEET}」工作表")
        sheet = workbook[sheet_name]
        headers = [cell.value for cell in next(sheet.iter_rows(max_row=1))]
        if headers.count("字段") != 1 or headers.count(_DESCRIPTION) != 1:
            raise ValueError("Missing or duplicate field headers")
        name_index, description_index = headers.index("字段"), headers.index(_DESCRIPTION)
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
    return write_descriptions(report_path, observation_id, descriptions, output_path)
