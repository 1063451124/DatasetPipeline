"""Excel report for collecting field descriptions."""
from pathlib import Path

from .report import _atomic_file, read_report, write_descriptions
from .report_view import field_reviews, id_reviews, scan_caption
from .xlsx import _sheet_xml, read_sheets, workbook_bytes

_INFO_SHEET = "报告信息"
_FIELD_SHEET = "字段报告"
_DESCRIPTION = "字段描述"


def export_review_xlsx(report_path: str | Path, output_path: str | Path | None = None) -> Path:
    source = Path(report_path).expanduser()
    output = Path(output_path).expanduser() if output_path is not None else source.with_name(f"{source.stem}_fields.xlsx")
    if output.resolve() == source.resolve():
        raise ValueError("Excel 输出路径必须与原报告不同")
    report = read_report(str(source))
    scan = report["scan"]
    fields, evidence, checks = [], [], []
    for row in field_reviews(report):
        fields.append((
            row.name, row.suggested, row.description, row.value_types,
            row.nonnull, row.confirmed, row.suspected, "\n".join(row.bounds), "\n".join(row.flags),
        ))
        for kind, samples in (("源值样例", row.attention), ("边界样例", row.boundaries)):
            evidence.extend((row.name, kind, cell.label, cell.length, cell.value, cell.source) for cell in samples)
    for check in id_reviews(report):
        examples = "\n\n".join(f"{value}\n{path}" for value, path in check.samples)
        checks.append((" + ".join(check.fields), check.caption, *check.counts, examples))
    summary = [
        ("数据集", report["dataset_id"]),
        ("观察编号", report["observation_id"]),
        ("源格式", scan.get("source_format", "csv").upper()),
        ("扫描模式", scan_caption(scan)),
        ("扫描行数", scan["rows_profiled"]),
        ("填写方法", "只填写「字段报告」中浅蓝色的「字段描述」列。"),
    ]
    sheets = [
        (_FIELD_SHEET, _sheet_xml(
            ("字段", "推荐类型", _DESCRIPTION, "观察类型及条数", "非空", "确认空值", "疑似空值", "边界及覆盖", "关注项"),
            fields, (25, 23, 44, 24, 13, 13, 13, 35, 33), editable=(3,),
        )),
        ("证据", _sheet_xml(("字段", "类别", "证据原因", "长度", "值", "来源"), evidence, (24, 15, 33, 23, 58, 46))),
        ("ID 重复检查", _sheet_xml(
            ("源字段", "检查", "重复值组", "涉及行", "超出唯一的行", "缺少输入", "重复样例"),
            checks, (28, 22, 14, 14, 17, 14, 62),
        )),
        (_INFO_SHEET, _sheet_xml(("项目", "内容"), summary, (18, 74))),
    ]
    payload = workbook_bytes(sheets)
    try:
        with _atomic_file(output, exclusive=True) as stream:
            stream.write(payload)
    except FileExistsError as error:
        if output.read_bytes() != payload:
            raise ValueError(f"Excel 已存在且内容不同，请使用新的输出路径：{output}") from error
    return output.resolve()


def import_review_xlsx(
    report_path: str | Path, content: bytes, output_path: str | Path | None = None,
) -> tuple[Path, int]:
    info_rows, field_rows = read_sheets(content, (_INFO_SHEET, _FIELD_SHEET), aliases={_FIELD_SHEET: "字段审批"})
    ids = [row.get("B") for row in info_rows if row.get("A") == "观察编号"]
    if len(ids) != 1 or not ids[0]:
        raise ValueError("Excel 缺少唯一的观察编号")
    header = field_rows[0] if field_rows else {}
    names = ("字段", _DESCRIPTION)
    if any(list(header.values()).count(name) != 1 for name in names):
        raise ValueError("Excel 表缺少「字段」或「字段描述」列，请保留表头")
    positions = {value: column for column, value in header.items() if value in names}
    descriptions = {}
    for index, row in enumerate(field_rows[1:], 2):
        values = [row.get(positions[key], "") for key in names]
        if all(value == "" for value in values):
            continue
        if None in values:
            raise ValueError(f"Excel 第 {index} 行的字段名或字段描述含公式或错误值")
        name, description = values
        if not name or name in descriptions:
            raise ValueError(f"Excel 第 {index} 行缺少字段名或字段重复")
        descriptions[name] = description
    return write_descriptions(report_path, ids[0], descriptions, output_path)
