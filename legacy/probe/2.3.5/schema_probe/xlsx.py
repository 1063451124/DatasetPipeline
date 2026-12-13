"""Small OOXML reader and writer for plain-text review workbooks."""
from collections.abc import Iterable, Iterator
from io import BytesIO
from itertools import chain
import posixpath
import re
from xml.etree import ElementTree as ET
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile, ZipInfo

_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_DOC = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_PKG = "http://schemas.openxmlformats.org/package/2006/relationships"
_CONTENT = "http://schemas.openxmlformats.org/package/2006/content-types"
_BOOK_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml"
_ESCAPE_TOKEN = re.compile(r"_x([0-9A-Fa-f]{4})_")
_ESCAPED_TEXT = re.compile(r"_x[0-9A-Fa-f]{4}_|[\x00-\x08\x0b-\x0d\x0e-\x1f\ufffe\uffff]")
_CELL_REF = re.compile(r"([A-Z]+)[1-9][0-9]*")


def _column(index: int) -> str:
    name = ""
    while index:
        index, remainder = divmod(index - 1, 26)
        name = chr(65 + remainder) + name
    return name


def _xml(tag: str, namespace: str) -> ET.Element:
    return ET.Element(tag, {"xmlns": namespace})


def _stylesheet() -> bytes:
    return f"""<styleSheet xmlns="{_MAIN}">
<fonts count="2"><font><sz val="11"/><name val="Calibri"/></font>
<font><b/><color rgb="FFFFFFFF"/><sz val="11"/><name val="Calibri"/></font></fonts>
<fills count="4"><fill><patternFill patternType="none"/></fill>
<fill><patternFill patternType="gray125"/></fill>
<fill><patternFill patternType="solid"><fgColor rgb="FF234160"/><bgColor indexed="64"/></patternFill></fill>
<fill><patternFill patternType="solid"><fgColor rgb="FFEBF4FF"/><bgColor indexed="64"/></patternFill></fill></fills>
<borders count="1"><border><left/><right/><top/><bottom/><diagonal/></border></borders>
<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>
<cellXfs count="3">
<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0" applyAlignment="1"><alignment vertical="top" wrapText="1"/></xf>
<xf numFmtId="0" fontId="1" fillId="2" borderId="0" xfId="0" applyFont="1" applyFill="1" applyAlignment="1"><alignment vertical="center" wrapText="1"/></xf>
<xf numFmtId="49" fontId="0" fillId="3" borderId="0" xfId="0" applyNumberFormat="1" applyFill="1" applyAlignment="1"><alignment vertical="top" wrapText="1"/></xf>
</cellXfs><cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>
</styleSheet>""".encode()


def _sheet_xml(headers, rows, widths, *, editable=()) -> ET.Element:
    sheet = _xml("worksheet", _MAIN)
    views = ET.SubElement(sheet, "sheetViews")
    view = ET.SubElement(views, "sheetView", workbookViewId="0")
    ET.SubElement(view, "pane", xSplit="1", ySplit="1", topLeftCell="B2", activePane="bottomRight", state="frozen")
    ET.SubElement(sheet, "sheetFormatPr", defaultRowHeight="16")
    cols = ET.SubElement(sheet, "cols")
    for index, width in enumerate(widths, 1):
        ET.SubElement(cols, "col", min=str(index), max=str(index), width=str(width), customWidth="1")
    data = ET.SubElement(sheet, "sheetData")
    row_num = 1
    for row_num, values in enumerate(chain((headers,), rows), 1):
        row = ET.SubElement(data, "row", r=str(row_num))
        if row_num == 1:
            row.set("ht", "25")
            row.set("customHeight", "1")
        for index, value in enumerate(values, 1):
            ref = f"{_column(index)}{row_num}"
            style = "1" if row_num == 1 else "2" if index in editable else "0"
            if isinstance(value, int) and len(str(value)) <= 15 and style == "0":
                ET.SubElement(ET.SubElement(row, "c", r=ref, s=style), "v").text = str(value)
            else:
                text = str(value)
                if len(text.encode("utf-16-le")) > 65_534:
                    raise ValueError(f"单元格 {ref} 超过 Excel 文本长度限制")
                cell = ET.SubElement(row, "c", r=ref, s=style, t="inlineStr")
                node = ET.SubElement(ET.SubElement(cell, "is"), "t", {"xml:space": "preserve"})
                node.text = _ESCAPED_TEXT.sub(
                    lambda m: "_x005F_" + m[0][1:] if len(m[0]) > 1 else f"_x{ord(m[0]):04X}_", text,
                )
    if row_num > 1:
        ET.SubElement(sheet, "autoFilter", ref=f"A1:{_column(len(headers))}{row_num}")
    return sheet


def workbook_bytes(sheets: Iterable[tuple[str, ET.Element]]) -> bytes:
    workbook = _xml("workbook", _MAIN)
    workbook.set("xmlns:r", _DOC)
    ET.SubElement(ET.SubElement(workbook, "bookViews"), "workbookView", activeTab="0")
    sheet_list = ET.SubElement(workbook, "sheets")
    root_rels = _xml("Relationships", _PKG)
    ET.SubElement(root_rels, "Relationship", Id="rId1", Type=_DOC + "/officeDocument", Target="xl/workbook.xml")
    rels = _xml("Relationships", _PKG)
    ET.SubElement(rels, "Relationship", Id="styles", Type=_DOC + "/styles", Target="styles.xml")
    content = _xml("Types", _CONTENT)
    ET.SubElement(content, "Default", Extension="rels", ContentType="application/vnd.openxmlformats-package.relationships+xml")
    ET.SubElement(content, "Default", Extension="xml", ContentType="application/xml")
    ET.SubElement(content, "Override", PartName="/xl/workbook.xml", ContentType=_BOOK_TYPE + ".sheet.main+xml")
    ET.SubElement(content, "Override", PartName="/xl/styles.xml", ContentType=_BOOK_TYPE + ".styles+xml")
    buffer = BytesIO()
    with ZipFile(buffer, "w", ZIP_DEFLATED) as archive:
        def write(filename, contents):
            archive.writestr(ZipInfo(filename), contents, compress_type=ZIP_DEFLATED)

        for index, (name, sheet) in enumerate(sheets, 1):
            target = f"worksheets/sheet{index}.xml"
            identifier = f"rId{index}"
            ET.SubElement(sheet_list, "sheet", {"name": name, "sheetId": str(index), "r:id": identifier})
            ET.SubElement(rels, "Relationship", Id=identifier, Type=_DOC + "/worksheet", Target=target)
            ET.SubElement(content, "Override", PartName="/xl/" + target, ContentType=_BOOK_TYPE + ".worksheet+xml")
            write("xl/" + target, ET.tostring(sheet, encoding="utf-8"))
        for filename, element in (("[Content_Types].xml", content), ("_rels/.rels", root_rels),
                                  ("xl/workbook.xml", workbook), ("xl/_rels/workbook.xml.rels", rels)):
            write(filename, ET.tostring(element, encoding="utf-8"))
        write("xl/styles.xml", _stylesheet())
    return buffer.getvalue()


def read_sheets(
    content: bytes, sheet_names: tuple[str, ...], *, aliases: dict[str, str] | None = None,
) -> Iterator[list[dict[str, str | None]]]:
    namespaces = {"s": _MAIN, "p": _PKG}

    def xml_at(archive, name):
        if archive.getinfo(name).file_size > 64 * 1024**2:
            raise ValueError("Excel 组件超过 64 MiB")
        return ET.fromstring(archive.read(name))

    def text_in(element):
        if element is None:
            return ""
        nodes = element.findall("s:t", namespaces) + element.findall("s:r/s:t", namespaces)
        return _ESCAPE_TOKEN.sub(lambda m: chr(int(m[1], 16)), "".join(node.text or "" for node in nodes))

    try:
        with ZipFile(BytesIO(content)) as archive:
            workbook = xml_at(archive, "xl/workbook.xml")
            rels = xml_at(archive, "xl/_rels/workbook.xml.rels")
            targets = {}
            shared = []
            for rel in rels.findall("p:Relationship", namespaces):
                if rel.get("TargetMode") == "External":
                    continue
                target = rel.attrib["Target"]
                path = posixpath.normpath(target.lstrip("/") if target.startswith("/") else "xl/" + target)
                targets[rel.attrib["Id"]] = path
                if rel.attrib["Type"].endswith("/sharedStrings"):
                    strings = xml_at(archive, path)
                    shared = [text_in(item) for item in strings.findall("s:si", namespaces)]
            sheets = {item.attrib["name"]: item.attrib[f"{{{_DOC}}}id"]
                      for item in workbook.findall("s:sheets/s:sheet", namespaces)}
            for name in sheet_names:
                sheet_id = sheets.get(name)
                if sheet_id is None and aliases is not None:
                    sheet_id = sheets.get(aliases.get(name, ""))
                if sheet_id is None:
                    raise ValueError(f"Excel 文件缺少「{name}」工作表")
                sheet = xml_at(archive, targets[sheet_id])
                rows = []
                for row in sheet.findall("s:sheetData/s:row", namespaces):
                    values = {}
                    for cell in row.findall("s:c", namespaces):
                        match = _CELL_REF.fullmatch(cell.attrib["r"])
                        if not match or match[1] in values:
                            raise ValueError(f"Excel 单元格坐标无效或重复：{cell.attrib['r']}")
                        value = cell.findtext("s:v", default="", namespaces=namespaces)
                        kind = cell.get("t")
                        if cell.find("s:f", namespaces) is not None or kind == "e":
                            value = None
                        elif kind == "s":
                            index = int(value)
                            if not 0 <= index < len(shared):
                                raise ValueError("Excel 共享文本索引无效")
                            value = shared[index]
                        elif kind == "inlineStr":
                            value = text_in(cell.find("s:is", namespaces))
                        values[match[1]] = value
                    rows.append(values)
                yield rows
    except (BadZipFile, OSError, ET.ParseError, KeyError, RuntimeError) as error:
        raise ValueError("无法读取 Excel 字段报告，请使用导出的 .xlsx 文件") from error
