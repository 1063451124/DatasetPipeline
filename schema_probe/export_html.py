"""Read-only HTML display for a probe report."""
import html
import json
import os
from pathlib import Path
import tempfile

from .models import read_report


def export_html(report_path: str | Path, output_path: str | Path | None = None) -> Path:
    report = read_report(report_path)
    output = Path(output_path) if output_path else Path(report_path).with_name("probe_report.html")
    rows = []
    for name in report.columns:
        field = report.fields[name]
        dtype = field.candidate.recommended_logical_type if field.candidate else ""
        cells = [name, dtype or "", field.description or "", str(field.type_counts),
                 str(field.non_null_count), str(field.confirmed_null_count), str(field.suspected_null_count)]
        rows.append("<tr>" + "".join(f"<td>{html.escape(value)}</td>" for value in cells) + "</tr>")
    evidence = []
    for name in report.columns:
        for item in report.fields[name].evidence:
            cells = [name, ", ".join(item.reasons), item.severity, item.value,
                     item.partition_id, str(item.original_length), str(item.truncated)]
            evidence.append("<tr>" + "".join(f"<td>{html.escape(str(value))}</td>" for value in cells) + "</tr>")
    checks = []
    if report.id_duplicate_check:
        for item in report.id_duplicate_check.checks:
            cells = [", ".join(item["columns"]), item["eligible_rows"], item["missing_input_rows"],
                     item["duplicate_values"], item["duplicate_rows"], item["excess_rows"],
                     json.dumps(item["examples"], ensure_ascii=False)]
            checks.append("<tr>" + "".join(f"<td>{html.escape(str(value))}</td>" for value in cells) + "</tr>")
    title = html.escape(report.dataset_id)
    document = f"""<!doctype html><html lang="zh"><meta charset="utf-8">
<title>{title}</title><style>body{{font:14px system-ui;margin:2em}}table{{border-collapse:collapse}}
td,th{{border:1px solid #ddd;padding:.5em;text-align:left}}th{{background:#eee}}</style>
<h1>{title}</h1><p>{report.scan.mode} · {report.scan.rows_profiled} 行</p>
<table><thead><tr><th>字段</th><th>推荐类型</th><th>字段描述</th><th>类型统计</th>
<th>非空</th><th>确认空值</th><th>疑似空值</th></tr></thead><tbody>{''.join(rows)}</tbody></table>
<h2>证据</h2><table><thead><tr><th>字段</th><th>原因</th><th>级别</th><th>值</th>
<th>分片</th><th>原长度</th><th>截断</th></tr></thead><tbody>{''.join(evidence)}</tbody></table>
<h2>ID 重复检查</h2><table><thead><tr><th>字段</th><th>有效行数</th><th>缺失行数</th><th>重复值数</th>
<th>重复行数</th><th>超出唯一行数</th><th>样例</th></tr></thead><tbody>{''.join(checks)}</tbody></table></html>"""
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent,
                                         prefix=".html-", delete=False) as stream:
            temporary = stream.name
            stream.write(document)
        os.replace(temporary, output)
    finally:
        if temporary and os.path.exists(temporary):
            os.unlink(temporary)
    return output.resolve()
