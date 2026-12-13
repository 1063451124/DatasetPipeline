"""Export and read a spreadsheet template for reviewing field descriptions."""
import csv
import io
from collections import defaultdict
from pathlib import Path

from .report import _atomic_file, read_report, write_descriptions
from .report_view import FieldEvidence, field_reviews, id_reviews, scan_caption

_IMPORT_COLUMNS = ("field", "description", "observation_id")
_HEADERS = (
    "field", "recommended_logical_type", "观察类型及条数", "非空", "确认空值", "疑似空值",
    "边界及覆盖", "关注项", "源值样例", "ID 源字段重复检查", "description",
    "数据集", "源格式", "扫描模式", "扫描行数", "observation_id", "边界样例",
)
_OBSERVATION_PREFIX = "probe:"


def _spreadsheet_text(description: str) -> str:
    # Force any pre-filled formula-like description to remain text in spreadsheets.
    if description.startswith("'") or description.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + description
    return description


def _format_evidence(samples: list[FieldEvidence]) -> str:
    return "\n\n".join(f"{cell.label} · {cell.length}\n源值 {cell.value}\n来源 {cell.source}"
                       for cell in samples)


def export_description_csv(report_path: str | Path, output_path: str | Path | None = None) -> Path:
    source = Path(report_path).expanduser()
    output = Path(output_path).expanduser() if output_path is not None else source.with_suffix(".csv")
    if output.resolve() == source.resolve():
        raise ValueError("CSV 输出路径必须与原报告不同")
    report = read_report(str(source))
    rows = io.StringIO(newline="")
    writer = csv.writer(rows)
    writer.writerow(_HEADERS)
    observation = _OBSERVATION_PREFIX + report["observation_id"]
    scan = report["scan"]
    metadata = (_spreadsheet_text(report["dataset_id"]), scan.get("source_format", "csv").upper(),
                scan_caption(scan), scan["rows_profiled"], observation)
    checks = defaultdict(list)
    for check in id_reviews(report):
        counts = "；".join(f"{label} {value:,}" for label, value in zip(
            ("重复值组", "涉及行", "超出唯一的行", "缺少输入"), check.counts,
        ))
        title = f"{check.caption} · {' + '.join(check.fields)}\n{counts}"
        samples = [f"{value} · {source_path}" for value, source_path in check.samples]
        checks[check.fields[0]].append("\n".join([title, *samples]))
    for row in field_reviews(report):
        # Brackets protect field names such as "001" from spreadsheet auto-typing.
        writer.writerow([
            f"[{row.name}]", row.suggested, row.value_types, row.nonnull, row.confirmed, row.suspected,
            "\n".join(row.bounds), "\n".join(row.flags), _format_evidence(row.attention),
            "\n\n".join(checks[row.name]), _spreadsheet_text(row.description), *metadata,
            _format_evidence(row.boundaries),
        ])
    payload = rows.getvalue().encode("utf-8-sig")
    try:
        with _atomic_file(output, exclusive=True) as stream:
            stream.write(payload)
    except FileExistsError as error:
        if output.read_bytes() != payload:
            raise ValueError(f"CSV 已存在且内容不同，请先移开旧文件或指定新的输出路径：{output}") from error
    return output.resolve()


def import_description_csv(
    report_path: str | Path,
    template: str,
    output_path: str | Path | None = None,
) -> tuple[Path, int]:
    text = template.lstrip("\ufeff")
    for delimiter in (",", ";", "\t"):
        reader = csv.reader(io.StringIO(text, newline=""), delimiter=delimiter, strict=True)
        try:
            header = next(reader, [])
        except csv.Error:
            continue
        if len(header) == len(set(header)) and set(_IMPORT_COLUMNS) <= set(header):
            break
    else:
        raise ValueError("CSV 表头不匹配。请用导出的字段描述模板，并保留表头。")

    field_index, description_index, observation_index = (
        header.index(column) for column in _IMPORT_COLUMNS
    )
    descriptions = {}
    observations = set()
    try:
        for row in reader:
            if not row or all(not item.strip() for item in row):
                continue
            if len(row) != len(header):
                raise ValueError(f"CSV 第 {reader.line_num} 行列数与表头不一致")
            field = row[field_index]
            if not field.startswith("[") or not field.endswith("]") or field[1:-1] in descriptions:
                raise ValueError(f"CSV 第 {reader.line_num} 行字段标识无效或重复")
            value = row[description_index]
            if value.startswith("'") and _spreadsheet_text(value[1:]) == value:
                value = value[1:]
            descriptions[field[1:-1]] = value
            observations.add(row[observation_index])
    except csv.Error as error:
        raise ValueError(f"CSV 第 {reader.line_num} 行格式有误：{error}") from error

    if len(observations) != 1:
        raise ValueError("CSV 缺少唯一的观察编号")
    observation = observations.pop()
    if not observation.startswith(_OBSERVATION_PREFIX):
        raise ValueError("CSV 的观察编号格式有误")
    return write_descriptions(report_path, observation.removeprefix(_OBSERVATION_PREFIX), descriptions, output_path)


def import_description_file(
    report_path: str | Path,
    filename: str,
    content: bytes,
    output_path: str | Path | None = None,
) -> tuple[Path, int]:
    suffix = Path(filename).suffix.lower()
    if suffix in (".html", ".htm"):
        from .report_html import import_descriptions

        return import_descriptions(report_path, content.decode("utf-8-sig"), output_path)
    if suffix == ".xlsx":
        from .report_xlsx import import_review_xlsx

        return import_review_xlsx(report_path, content, output_path)
    if suffix != ".csv":
        raise ValueError("请选择已填写的 .xlsx、.csv 或 .html 文件")
    try:
        encoding = "utf-16" if content.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
        template = content.decode(encoding)
    except UnicodeError as error:
        raise ValueError("无法读取 CSV 编码。请在 Excel 中另存为 CSV UTF-8。") from error
    return import_description_csv(report_path, template, output_path)
