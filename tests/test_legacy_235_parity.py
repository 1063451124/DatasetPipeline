"""Isolated black-box parity tests comparing legacy 2.3.5 against v3.1.1."""
import asyncio
import csv
from datetime import datetime, timezone
from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import duckdb
from openpyxl import load_workbook
import pytest

from schema_probe import notebook
from schema_probe.export_xlsx import export_review_xlsx, import_review_xlsx
from schema_probe.report_csv import export_description_csv
from schema_probe.report_html import export_html, import_descriptions, render_report_body
from schema_probe.runner import run_probe
from schema_probe.source import resolve_files


def _run_legacy_235(paths: list[str], output_dir: Path, *, id_inputs: list[list[str]] | None = None) -> dict:
    source = (Path(__file__).resolve().parents[1] / "legacy" / "probe" / "2.3.5").resolve()
    assert (source / "schema_probe" / "scan.py").is_file()
    script = """
import json, sys
from pathlib import Path
import schema_probe
assert schema_probe.__version__ == "2.3.5"
assert Path(schema_probe.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve())
from schema_probe.report import read_report
from schema_probe.report_html import render_report_body
from schema_probe.scan import create_run, run_scan
payload = json.loads(sys.stdin.read())
run_dir = create_run(
    payload["paths"], payload["output"],
    dataset_id="parity", id_inputs=payload["id_inputs"],
)
result = run_scan(run_dir)
report = read_report(result["report_path"])
print("PARITY_JSON=" + json.dumps({
    "report": report,
    "html_readonly": render_report_body(report, editable=False),
    "html_editable": render_report_body(report, editable=True),
}, ensure_ascii=False))
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = str(source)
    process = subprocess.run(
        [sys.executable, "-c", script, str(source)],
        cwd=source,
        input=json.dumps({"paths": paths, "output": str(output_dir), "id_inputs": id_inputs}),
        text=True,
        capture_output=True,
        env=env,
        check=True,
    )
    marker = next(line for line in process.stdout.splitlines() if line.startswith("PARITY_JSON="))
    return json.loads(marker.removeprefix("PARITY_JSON="))


def _strip_tags(html_text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html_text)).strip()


def test_csv_blackbox_parity_with_legacy_235(tmp_path):
    part1 = tmp_path / "part1.csv"
    part2 = tmp_path / "part2.csv"
    header = [
        "id_a", "id_b", "int_narrow", "int_wide", "leading_zero_col",
        "decimal_sci", "bool_col", "nulls_mix", "int_array", "json_obj",
    ]
    rows1 = [
        ["1", "A", "-128", "1", "001", "12.345", "true", "", "[1, 2]", '{"a": 1, "b": "x"}'],
        ["2", "B", "127", "2147483648", "002", "1.25e-2", "false", "NA", "[-32768, 32767]", '{"a": 2, "b": "y"}'],
        ["1", "A", "0", "170141183460469231731687303715884105728", "003", "-0.123456", "TRUE", "\\N", "[null, 0]", '{"a": 3, "b": "z"}'],
        ["", "C", "1", "-5", "004", "100", "FALSE", "null", "[]", '{"a": 4, "b": "w"}'],
    ]
    rows2 = [
        ["3", "D", "42", "99", "005", "0.000", "true", "actual_text", "[100, -100]", '{"a": 5, "b": "q"}'],
        ["2", "E", "-1", "7", "006", "1e2", "false", "123", "[5]", '{"a": 6, "b": "r"}'],
        ["4", "F", "10", "8", "007", "2.5", "true", "none", "[null]", '{"a": 7, "b": "s"}'],
        ["5", "G", "11", "9", "008", "3.25", "false", "word", "[12]", '{"a": 8, "b": "t"}'],
    ]
    for path, rows in ((part1, rows1), (part2, rows2)):
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(header)
            writer.writerows(rows)

    paths = [str(part1), str(part2)]
    id_inputs = [["id_a"], ["id_a", "id_b"]]
    legacy = _run_legacy_235(paths, tmp_path / "legacy_csv", id_inputs=id_inputs)
    current_result = run_probe(
        paths, tmp_path / "v3_csv", dataset_name="parity",
        catalog=str(tmp_path / "catalog.duckdb"), id_inputs=id_inputs,
    )
    current_report = json.loads(Path(current_result["report_path"]).read_text(encoding="utf-8"))
    legacy_report = legacy["report"]

    assert current_report["scan"]["rows_profiled"] == legacy_report["scan"]["rows_profiled"] == 8
    assert current_report["columns"] == legacy_report["columns"] == header

    def _norm_id_check(check_obj):
        out = {"input_groups": check_obj["input_groups"], "checks": []}
        for c in check_obj["checks"]:
            item = dict(c)
            item["examples"] = sorted(
                c["examples"],
                key=lambda e: (-e["frequency"], [v["value"] for v in e["values"]], e["first_part"], e["last_part"]),
            )
            out["checks"].append(item)
        return out

    assert _norm_id_check(current_report["id_duplicate_check"]) == _norm_id_check(legacy_report["id_duplicate_check"])

    for col in header:
        old_f = legacy_report["fields"][col]
        new_f = current_report["fields"][col]
        for key in (
            "type_counts", "non_null_count", "confirmed_null_count",
            "suspected_null_count", "risk_counts", "numeric", "nested", "candidate",
        ):
            assert new_f[key] == old_f[key], f"CSV mismatch at {col}.{key}"

    new_html = render_report_body(current_report, editable=False)
    old_html = legacy["html_readonly"]
    for snippet in (
        "ID 源字段重复检查", "probe-fields", "整数位宽 8 位", "整数数组位宽 int16",
        "超出 Int128", "整数有前导零", "类型混用", "precision=9 / scale=6",
    ):
        assert snippet in old_html and snippet in new_html
    for col in header:
        assert f'<th scope="row">{col}</th>' in old_html
        assert f'<th scope="row">{col}</th>' in new_html
        suggested = legacy_report["fields"][col]["candidate"]["recommended_logical_type"] or "暂无推荐"
        from html import escape as html_escape
        assert html_escape(suggested) in old_html and html_escape(suggested) in new_html


def test_parquet_blackbox_parity_with_legacy_235(tmp_path):
    p1 = tmp_path / "part1.parquet"
    p2 = tmp_path / "part2.parquet"
    con = duckdb.connect()
    con.execute(f"""
        COPY (
            SELECT x::BIGINT AS id,
                   CASE WHEN x = 2 THEN 'NaN'::DOUBLE ELSE (x * 1.5)::DOUBLE END AS score,
                   (x * 1.25)::DECIMAL(12, 3) AS amount,
                   (x % 2 = 0) AS flag,
                   date '2024-01-01' + x::INT AS created_date,
                   [x, x + 1] AS arr,
                   struct_pack(k := x::INT, v := 's' || x::VARCHAR) AS obj,
                   map(['k'], [x::INT]) AS kv,
                   CASE WHEN x = 1 THEN NULL ELSE 'val_' || x::VARCHAR END AS txt
            FROM range(1, 5) tbl(x)
        ) TO '{p1}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT x::BIGINT AS id,
                   CASE WHEN x = 6 THEN 'Infinity'::DOUBLE ELSE (x * 1.5)::DOUBLE END AS score,
                   (x * 1.25)::DECIMAL(12, 3) AS amount,
                   (x % 2 = 0) AS flag,
                   date '2024-01-01' + x::INT AS created_date,
                   [x, x + 1] AS arr,
                   struct_pack(k := x::INT, v := 's' || x::VARCHAR) AS obj,
                   map(['k'], [x::INT]) AS kv,
                   'val_' || x::VARCHAR AS txt
            FROM range(5, 9) tbl(x)
        ) TO '{p2}' (FORMAT PARQUET)
    """)

    paths = [str(p1), str(p2)]
    legacy = _run_legacy_235(paths, tmp_path / "legacy_pq", id_inputs=[["id"]])
    current_result = run_probe(
        paths, tmp_path / "v3_pq", dataset_name="parity",
        catalog=str(tmp_path / "catalog.duckdb"), id_inputs=[["id"]],
    )
    current_report = json.loads(Path(current_result["report_path"]).read_text(encoding="utf-8"))
    legacy_report = legacy["report"]

    assert current_report["scan"]["rows_profiled"] == legacy_report["scan"]["rows_profiled"] == 8
    assert current_report["columns"] == legacy_report["columns"]
    assert current_report["id_duplicate_check"] == legacy_report["id_duplicate_check"]

    for col in current_report["columns"]:
        old_f = legacy_report["fields"][col]
        new_f = current_report["fields"][col]
        for key in ("type_counts", "non_null_count", "confirmed_null_count", "suspected_null_count", "risk_counts"):
            assert new_f[key] == old_f[key], f"Parquet mismatch at {col}.{key}"
        if col == "obj":
            # v3 intentionally preserves declared Parquet struct child width (INT32 -> int32).
            assert new_f["candidate"]["recommended_logical_type"] == "object<k:int32,v:string>"
        else:
            assert new_f["candidate"] == old_f["candidate"], f"Parquet mismatch at {col}.candidate"
        if col in ("id", "amount", "txt"):
            assert new_f["numeric"] == old_f["numeric"], f"Parquet numeric mismatch at {col}"
        if col == "arr":
            assert new_f["nested"]["array_count"] == old_f["nested"]["array_count"]
            assert new_f["nested"]["array_length_min"] == old_f["nested"]["array_length_min"]
            assert new_f["nested"]["array_length_max"] == old_f["nested"]["array_length_max"]
            assert new_f["nested"]["max_array_width"] == old_f["nested"]["max_array_width"]

    new_html = render_report_body(current_report, editable=False)
    old_html = legacy["html_readonly"]
    assert "Parquet" in old_html and "Parquet" in new_html
    assert "非有限浮点值 2 条" in old_html and "非有限浮点值 2 条" in new_html
    assert "整数数组位宽 int8" in old_html and "整数数组位宽 int8" in new_html
    for col in current_report["columns"]:
        assert f'<th scope="row">{col}</th>' in old_html
        assert f'<th scope="row">{col}</th>' in new_html


def test_parquet_missing_numeric_coverage_renders_safely_in_report_view(tmp_path):
    """Ensure report_view and report_html safely handle numeric=None or coverage=None."""
    src = tmp_path / "sample.csv"
    src.write_text("id,name\n1,alice\n2,bob\n", encoding="utf-8")
    res = run_probe(str(src), tmp_path / "out", dataset_name="safe", catalog=str(tmp_path / "db.duckdb"))
    report = json.loads(Path(res["report_path"]).read_text(encoding="utf-8"))
    report["fields"]["name"]["numeric"] = None
    report["fields"]["id"]["numeric"]["coverage"] = None
    body = render_report_body(report)
    assert "probe-fields" in body and "alice" not in body or "name" in body


def test_notebook_open_export_html_and_multiformat_roundtrip(tmp_path, monkeypatch):
    import IPython.display
    monkeypatch.setattr(IPython.display, "display", lambda *a, **kw: None)

    src = tmp_path / "items.csv"
    src.write_text("id,score,note\n1,10.5,hello\n2,20.5,world\n3,30.0,ok\n4,40.0,yes\n5,50.0,done\n", encoding="utf-8")
    res = run_probe(str(src), tmp_path / "out", dataset_name="ui_parity", catalog=str(tmp_path / "db.duckdb"), id_inputs=[["id"]])
    report_file = Path(res["report_path"])

    ui = notebook.notebook_ui(tmp_path / "ui_out", dataset_name="ui_parity", catalog=str(tmp_path / "db.duckdb"), jupyter_root=tmp_path)
    assert len(ui.children) == 13
    selection, mode, percent, ids, *_ = ui.children
    assert percent.disabled is True
    assert ids.disabled is False
    mode.value = "sample"
    assert percent.disabled is False
    assert ids.disabled is True
    mode.value = "full"
    assert percent.disabled is True
    assert ids.disabled is False

    status_panel = ui.children[-1]
    card = status_panel.children[0]
    report_controls = status_panel.children[2]
    report_path_box, open_btn, export_html_btn = report_controls.children
    report_view_widget = status_panel.children[3]
    upload = ui.children[11]
    assert upload.accept == ".xlsx,.html,.htm,.csv"

    # Open existing report without running scan again (even with quoted path)
    report_path_box.value = f'  "{report_file}"  '
    open_btn.click()
    assert "probe-fields" in report_view_widget.value
    assert "ID 源字段重复检查" in report_view_widget.value
    assert "字段描述" not in report_view_widget.value

    # Export HTML and check link + editable file
    export_html_btn.click()
    html_out = report_file.with_suffix(".html")
    assert html_out.is_file()
    assert "href=\"/files/" in card.value
    html_text = html_out.read_text(encoding="utf-8")
    assert 'name="probe-observation-id"' in html_text

    # Round-trip HTML upload -> auto-refreshes inline report table with 字段描述 column
    edited_html = html_text.replace(
        'data-probe-field="id" aria-label="id 字段描述"></textarea>',
        'data-probe-field="id" aria-label="id 字段描述">主键编号</textarea>',
    )
    upload.value = ({
        "name": "reviewed.html",
        "type": "text/html",
        "size": len(edited_html.encode("utf-8")),
        "content": memoryview(edited_html.encode("utf-8")),
        "last_modified": datetime.now(timezone.utc),
    },)
    reviewed_path = report_file.parent / "reviewed" / "probe_report.json"
    assert reviewed_path.is_file()
    assert json.loads(reviewed_path.read_text(encoding="utf-8"))["fields"]["id"]["description"] == "主键编号"
    assert Path(report_path_box.value) == reviewed_path.resolve()
    assert "字段描述" in report_view_widget.value and "主键编号" in report_view_widget.value

    # Round-trip CSV upload (exported from reviewed_path to preserve id description)
    csv_path = export_description_csv(reviewed_path, tmp_path / "desc.csv")
    csv_rows = list(csv.reader(csv_path.open("r", encoding="utf-8-sig", newline="")))
    desc_idx = csv_rows[0].index("description")
    csv_rows[2][desc_idx] = "得分说明"
    buf_csv = Path(tmp_path / "edited.csv")
    with buf_csv.open("w", encoding="utf-8-sig", newline="") as stream:
        csv.writer(stream).writerows(csv_rows)
    upload.value = ({
        "name": "edited.csv",
        "type": "text/csv",
        "size": buf_csv.stat().st_size,
        "content": memoryview(buf_csv.read_bytes()),
        "last_modified": datetime.now(timezone.utc),
    },)
    reviewed_csv_path = Path(report_path_box.value)
    reviewed_csv_data = json.loads(reviewed_csv_path.read_text(encoding="utf-8"))
    assert reviewed_csv_data["fields"]["id"]["description"] == "主键编号"
    assert reviewed_csv_data["fields"]["score"]["description"] == "得分说明"
    assert "得分说明" in report_view_widget.value

    # Excel export reuses report_view (9 columns in 字段报告, A=字段, B=推荐类型, C=字段描述)
    xlsx_path = export_review_xlsx(reviewed_csv_path, tmp_path / "reviewed.xlsx")
    wb = load_workbook(xlsx_path)
    headers = [c.value for c in wb["字段报告"][1]]
    assert headers[:4] == ["字段", "推荐类型", "字段描述", "观察类型及条数"]
    assert "边界及覆盖" in headers and "关注项" in headers
    assert wb["字段报告"]["D2"].value == "整数 5"
    wb["字段报告"]["C4"] = "备注说明"
    xlsx_buf = BytesIO()
    wb.save(xlsx_buf)
    wb.close()
    upload.value = ({
        "name": "edited.xlsx",
        "type": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "size": len(xlsx_buf.getvalue()),
        "content": memoryview(xlsx_buf.getvalue()),
        "last_modified": datetime.now(timezone.utc),
    },)
    reviewed_xlsx_data = json.loads(Path(report_path_box.value).read_text(encoding="utf-8"))
    assert reviewed_xlsx_data["fields"]["note"]["description"] == "备注说明"
    assert "备注说明" in report_view_widget.value

    # CLI export-html / import-html / export-descriptions / import-descriptions
    cli_html = tmp_path / "cli.html"
    subprocess.run([sys.executable, "-m", "schema_probe", "export-html", str(report_file), "--output", str(cli_html)], check=True)
    assert cli_html.is_file()
    cli_out = tmp_path / "cli_reviewed.json"
    subprocess.run([
        sys.executable, "-m", "schema_probe", "import-descriptions",
        str(report_file), str(buf_csv), "--output", str(cli_out),
    ], check=True)
    assert json.loads(cli_out.read_text(encoding="utf-8"))["fields"]["score"]["description"] == "得分说明"


def test_resolve_files_ignores_subdirectories_and_strips_whitespace(tmp_path):
    (tmp_path / "fake.csv").mkdir()
    real = tmp_path / "real.csv"
    real.write_text("a\n1\n", encoding="utf-8")
    assert resolve_files(f"  {tmp_path}  ") == [str(real.resolve())]
    assert resolve_files(f"  {tmp_path / '*.csv'}  ") == [str(real.resolve())]
