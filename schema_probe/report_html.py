"""Offline report rendering and field-description round trip."""
from html import escape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

from .descriptions import atomic_write_bytes, write_descriptions
from .models import read_report
from .report_view import as_report_dict, field_reviews, id_reviews, scan_caption


STYLES = """
.probe-report {color:#182230; font:14px/1.55 system-ui,sans-serif}
.probe-report * {box-sizing:border-box}
.probe-report .probe-scroll {overflow:auto; max-height:75vh; border:1px solid #d5deea;
  border-radius:8px; background:white}
.probe-report table {border-spacing:0; table-layout:auto; width:100%; min-width:740px}
.probe-report .probe-fields tr > :nth-child(1) {min-width:140px; max-width:240px}
.probe-report .probe-fields tr > :nth-child(2) {min-width:112px; max-width:220px}
.probe-report .probe-fields tr > :nth-child(3) {min-width:112px; max-width:230px}
.probe-report .probe-fields tr > :nth-child(4) {min-width:120px; max-width:200px}
.probe-report .probe-fields tr > :nth-child(5) {min-width:190px; max-width:330px}
.probe-report .probe-fields tr > :nth-child(6) {min-width:210px; max-width:350px}
.probe-report .probe-fields .probe-description {min-width:210px; max-width:400px}
.probe-report .probe-fields tr > :last-child {min-width:190px; max-width:330px}
.probe-report th,.probe-report td {text-align:left; vertical-align:top; padding:9px 10px;
  border-bottom:1px solid #e2e8f0; overflow-wrap:anywhere}
.probe-report thead th {position:sticky; top:0; z-index:2; background:#e9eff8}
.probe-report .probe-fields tr>:first-child {position:sticky; left:0;
  background:#f1f5f9; z-index:1; font-weight:650; box-shadow:1px 0 #d5deea}
.probe-report .probe-fields thead th:first-child {z-index:3}
.probe-report tbody tr:nth-child(even) {background:#fafbfd}
.probe-report code {white-space:pre-wrap; overflow-wrap:anywhere; background:#f1f5f9}
.probe-report small {color:#526174; overflow-wrap:anywhere}
.probe-report details {margin-top:6px}
.probe-report summary {color:#1e40af; cursor:pointer}
.probe-report .probe-description {white-space:pre-wrap}
.probe-report textarea {width:100%; min-height:60px; resize:vertical; padding:6px;
  border:1px solid #cbd5e1; border-radius:4px; font:inherit}
"""

_DOWNLOAD_SCRIPT = r"""
document.querySelector("#save").onclick = () => {
  const copy = document.documentElement.cloneNode(true);
  const fields = [...document.querySelectorAll("textarea[data-probe-field]")];
  copy.querySelectorAll("textarea[data-probe-field]").forEach((note, i) => {
    note.textContent = fields[i].value;
  });
  const blob = new Blob(["<!doctype html>\n", copy.outerHTML], {type:"text/html;charset=utf-8"});
  const url = URL.createObjectURL(blob);
  const download = document.createElement("a");
  download.href = url;
  download.download = "probe_report_reviewed.html";
  download.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
};
"""


def _fold_samples(samples: list[str]) -> str:
    if not samples:
        return "—"
    return f"<details><summary>展开 {len(samples)} 条</summary>{''.join(samples)}</details>"


def render_report_body(report: Any, *, editable: bool = False) -> str:
    report = as_report_dict(report)
    scan = report["scan"]
    highlight = 'style="color:var(--jp-error-color1,#b91c1c)"'
    rows = scan["rows_profiled"]
    mode = scan_caption(scan)
    source_label = " · Parquet" if scan.get("source_format") == "parquet" else ""
    table = [
        "<p>" + escape(f"{report['dataset_id']}{source_label} · {mode} · {rows:,} 行") + "</p>",
    ]
    if report.get("id_duplicate_check"):
        table.extend((
            "<h4>ID 源字段重复检查</h4>",
            "<p>单列和联合输入按原始值比较。缺少输入的记录单独计数。例子列出首次和末次出现的分片。</p>",
            "<div class='probe-scroll'><table><thead><tr><th>源字段</th><th>检查</th><th>重复值组</th><th>涉及行</th>"
            "<th>超出唯一的行</th><th>缺少输入</th><th>重复样例</th></tr></thead><tbody>",
        ))
        for check in id_reviews(report):
            samples = [f"<div>{escape(value)} <small>{escape(parts)}</small></div>"
                       for value, parts in check.samples]
            counts = [f"{count:,}" for count in check.counts]
            if check.highlight_duplicate:
                counts[0] = f"<strong {highlight}>{counts[0]}</strong>"
            row = (escape(" + ".join(check.fields)), check.caption, *counts, _fold_samples(samples))
            table.append("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>")
        table.append("</tbody></table></div>")
    headers = ["字段", "推荐类型", "观察类型及条数", "行数", "边界及覆盖", "关注项及源值样例"]
    show_descriptions = editable or any(bool(field.get("description")) for field in report["fields"].values())
    if show_descriptions:
        headers.append("字段描述")
    headers.append("边界样例")
    headings = "".join(f'<th scope="col">{label}</th>' for label in headers)
    table.append(f'<div class="probe-scroll"><table class="probe-fields">'
                 f'<thead><tr>{headings}</tr></thead><tbody>')
    for row in field_reviews(report):
        counts_display = "".join(f"<div>{label} {value:,}</div>" for label, value in (
            ("非空", row.nonnull), ("确认空值", row.confirmed), ("疑似空值", row.suspected),
        ))
        table.append(f'<tr><th scope="row">{escape(row.name)}</th><td>{escape(row.suggested)}</td>'
                     f'<td>{escape(row.value_types or "—")}</td><td>{counts_display}</td>'
                     f'<td>{"<br>".join(map(escape, row.bounds)) or "—"}</td>')
        attention, boundaries = [], []
        for evidence, boundary in ((row.attention, False), (row.boundaries, True)):
            for cell in evidence:
                if boundary:
                    label = f"<span>{escape(cell.label)}</span>"
                else:
                    label = f"<strong {highlight}>{escape(cell.label)}</strong>"
                rendered = (
                    f'<div style="margin:0.35em 0">{label} · {escape(cell.length)}'
                    f'<br><code style="white-space:pre-wrap;overflow-wrap:anywhere">{escape(cell.value)}</code>'
                    f'<br><small>{escape(cell.source)}</small></div>'
                )
                (boundaries if boundary else attention).append(rendered)
        warning = f"<div><strong {highlight}>{escape('；'.join(row.flags))}</strong></div>" if row.flags else ""
        table.append(f"<td>{warning}{_fold_samples(attention) if attention else ('' if warning else '—')}</td>")
        if editable:
            key = escape(row.name)
            value = escape(row.description)
            table.append(f'<td class="probe-description"><textarea data-probe-field="{key}" aria-label="{key} 字段描述">{value}</textarea></td>')
        elif show_descriptions:
            value = escape(row.description or "—")
            table.append(f'<td class="probe-description">{value}</td>')
        table.append(f"<td>{_fold_samples(boundaries)}</td></tr>")
    table.append("</tbody></table></div>")
    return "".join(table)


def render_report_html(report: Any) -> str:
    """Render styled HTML fragment suitable for inline Notebook display."""
    return "<style>" + STYLES + '</style><div class="probe-report">' + render_report_body(report) + "</div>"


def export_html(report_path: str | Path, output_path: str | Path | None = None) -> Path:
    source = Path(report_path).expanduser()
    output = Path(output_path).expanduser() if output_path is not None else source.with_suffix(".html")
    if output.resolve() == source.resolve():
        raise ValueError("HTML 输出路径必须与原报告不同")
    report = read_report(source).to_dict()
    body = render_report_body(report, editable=True)
    observation_id = escape(report["observation_id"])
    title = escape(report["dataset_id"])
    page = f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="probe-observation-id" content="{observation_id}">
<title>{title} · Probe 字段报告</title>
<style>{STYLES}
body {{margin:0; padding:24px; background:#f4f6fa}}
header {{display:flex; flex-wrap:wrap; align-items:center; gap:12px}}
h1 {{margin:0; font-size:22px}}
button {{padding:8px 12px; border:0; border-radius:6px; color:white;
  background:#1e40af; cursor:pointer; font:inherit}}
</style>
</head>
<body class="probe-report">
<header><h1>Probe 字段报告</h1><button id="save">下载已填写的 HTML</button></header>
<main>{body}</main>
<script>{_DOWNLOAD_SCRIPT}</script>
</body>
</html>
"""
    atomic_write_bytes(output, page.encode("utf-8"))
    return output.resolve()


class _ReviewParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.observation_ids = []
        self.fields = {}
        self.field = None

    def handle_starttag(self, tag, attrs):
        if self.field is not None:
            raise ValueError("字段描述包含未转义的 HTML 标签")
        attrs = dict(attrs)
        if tag == "meta" and attrs.get("name") == "probe-observation-id":
            self.observation_ids.append(attrs.get("content"))
        if tag == "textarea" and "data-probe-field" in attrs:
            name = attrs["data-probe-field"]
            if not name or name in self.fields:
                raise ValueError(f"HTML 中的字段为空或重复：{name!r}")
            self.field = name
            self.fields[name] = []

    def handle_data(self, data):
        if self.field is not None:
            self.fields[self.field].append(data)

    def handle_endtag(self, tag):
        if self.field is not None:
            if tag != "textarea":
                raise ValueError("字段描述包含未转义的 HTML 标签")
            self.field = None


def import_descriptions(
    report_path: str | Path,
    reviewed_html: str,
    output_path: str | Path | None = None,
) -> tuple[Path, int]:
    review = _ReviewParser()
    review.feed(reviewed_html)
    review.close()
    if len(review.observation_ids) != 1 or not review.observation_ids[0]:
        raise ValueError("HTML 缺少唯一的观察编号。请使用从报告导出的 HTML。")
    if review.field is not None:
        raise ValueError("HTML 中的字段描述未正确结束")
    descriptions = {name: "".join(parts) for name, parts in review.fields.items()}
    return write_descriptions(report_path, review.observation_ids[0], descriptions, output_path)
