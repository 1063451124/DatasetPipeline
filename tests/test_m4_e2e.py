from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from schema_probe.runner import run_probe


@pytest.fixture
def options(tmp_path):
    path = tmp_path / "part.csv"
    path.write_text("id,value\n1,1.0\n2,2.5\n3,3.0\n4,4.0\n5,5.0\n")
    return dict(selection=str(path), output_root=tmp_path / "output", dataset_name="sample",
                catalog=str(tmp_path / "catalog.duckdb"))


def test_reuse_force_and_canonical_id(options):
    first = run_probe(**options)
    reused = run_probe(**options)
    fresh = run_probe(**options, force_rescan=True)
    assert reused["reused"] and reused["observation_id"] == first["observation_id"]
    assert fresh["observation_id"] != first["observation_id"]
    assert fresh["source_id"] == first["source_id"]


def test_resume_checkpoint(options, monkeypatch):
    from schema_probe import runner
    source = Path(options["selection"])
    another = source.with_name("part2.csv")
    another.write_text(source.read_text())
    options["selection"] = [str(source), str(another)]
    run_dir = Path(options["output_root"]) / "resume"
    original = runner._scan_partition
    def fail_second(connection, inputs, index, *args):
        if index == 1:
            raise RuntimeError("interrupted")
        return original(connection, inputs, index, *args)
    monkeypatch.setattr(runner, "_scan_partition", fail_second)
    with pytest.raises(RuntimeError, match="interrupted"):
        run_probe(**options, run_dir=run_dir)
    assert (run_dir / "part-00001.json").exists()
    def check_resumed(connection, inputs, index, *args):
        assert index == 1
        return original(connection, inputs, index, *args)
    monkeypatch.setattr(runner, "_scan_partition", check_resumed)
    assert Path(run_probe(**options, run_dir=run_dir)["report_path"]).is_file()


def test_excel_and_cli_audit(options, tmp_path):
    from openpyxl import load_workbook
    from schema_probe.export_xlsx import export_review_xlsx, import_review_xlsx
    result = run_probe(**options)
    excel = export_review_xlsx(result["report_path"], tmp_path / "report.xlsx")
    workbook = load_workbook(excel)
    workbook["字段报告"]["C2"] = "字段描述测试"
    workbook.save(excel)
    reviewed, count = import_review_xlsx(result["report_path"], excel.read_bytes())
    assert count == 1
    assert json.loads(reviewed.read_text())["fields"]["id"]["description"] == "字段描述测试"
    process = subprocess.run([sys.executable, "-m", "schema_probe", "audit", str(reviewed)],
                             capture_output=True, text=True)
    assert process.returncode == 0, process.stderr
    assert json.loads(process.stdout)["valid"]


def test_concurrent_registration(options):
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run_probe(**options, force_rescan=True), range(2)))
    assert results[0]["source_id"] == results[1]["source_id"]


def _old_probe(paths, output):
    source = Path(__file__).resolve().parents[1] / "repo-review" / "probe"
    if not (source / "schema_probe" / "scan.py").is_file():
        pytest.fail("v2.3.5 checkout required at repo-review/probe for the shadow test")
    script = """
import json,sys
from schema_probe.scan import create_run,run_scan
a=json.loads(sys.stdin.read())
result=run_scan(create_run(a["paths"],a["output"],dataset_id="sample",id_inputs=[["id"]]))
print("RESULT="+result["report_path"])
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = str(source)
    process = subprocess.run([sys.executable, "-c", script],
                             input=json.dumps({"paths": paths, "output": str(output)}),
                             text=True, capture_output=True, env=env, check=True)
    path = next(line[7:] for line in process.stdout.splitlines() if line.startswith("RESULT="))
    return json.loads(Path(path).read_text())


def _compare_reports(old, new):
    for name, field in old["fields"].items():
        for metric in ("type_counts", "risk_counts", "numeric", "nested", "candidate"):
            assert field[metric] == new["fields"][name][metric], f"{name}.{metric}"
    assert old.get("id_duplicate_check") == new.get("id_duplicate_check")


def test_csv_and_parquet_shadow_comparison(tmp_path):
    import duckdb

    contents = (
        'id,amount,nested\n1,0.001,"[1,2]"\n2,001,"[1,170141183460469231731687303715884105728]"\n3,bad,"{""a"":1}"\n',
        'id,amount,nested\n1,1.23e2,"[1,2]"\n4,,null\n5,170141183460469231731687303715884105727,"{""a"":2}"\n',
    )
    csv_paths = []
    for index, content in enumerate(contents):
        path = tmp_path / f"data{index}.csv"
        path.write_text(content)
        csv_paths.append(str(path))
    old = _old_probe(csv_paths, tmp_path / "old_csv")
    new = run_probe(csv_paths, tmp_path / "new_csv", dataset_name="sample",
                    catalog=str(tmp_path / "catalog.duckdb"), id_inputs=[["id"]])
    _compare_reports(old, json.loads(Path(new["report_path"]).read_text()))
    paths = []
    connection = duckdb.connect()
    for index in (1, 2):
        path = tmp_path / f"data{index}.parquet"
        connection.execute(f"""
            COPY (SELECT x::BIGINT AS id, (x*1.25)::DECIMAL(12,2) AS amount,
                         (x*1.25)::DOUBLE AS floating, [x,x+1] AS arr,
                         CASE WHEN x=2 THEN NULL ELSE 'v' || x::VARCHAR END AS label
                  FROM range({(index-1)*3+1},{index*3+1}) tbl(x))
            TO '{path}' (FORMAT PARQUET)
        """)
        paths.append(str(path))
    old = _old_probe(paths, tmp_path / "old_parquet")
    new = run_probe(paths, tmp_path / "new_parquet", dataset_name="sample",
                    catalog=str(tmp_path / "catalog.duckdb"), id_inputs=[["id"]])
    _compare_reports(old, json.loads(Path(new["report_path"]).read_text()))


def test_native_integer_overflow_and_single_aggregation():
    import duckdb
    from schema_probe.profilers.parquet import _numeric

    class Counter:
        def __init__(self, connection):
            self.connection = connection
            self.calls = 0

        def execute(self, sql):
            self.calls += 1
            return self.connection.execute(sql)

    connection = duckdb.connect()
    connection.execute("CREATE TABLE huge (x UHUGEINT)")
    connection.execute("INSERT INTO huge VALUES (1), ('170141183460469231731687303715884105728'::UHUGEINT)")
    counter = Counter(connection)
    numeric, evidence = _numeric(counter, "huge", '"x"', "integer", "part-1", 512)
    assert numeric.int128_overflow_count == 1
    assert counter.calls == 1
    assert {item.reasons[0] for item in evidence} == {"exact_integer_digits_max", "exact_fraction_digits_max"}


def test_published_report_recovers_after_catalog_error(options, monkeypatch):
    from schema_probe import runner

    original = runner._save_observation
    def fail_once(*args, **kwargs):
        raise RuntimeError("simulated catalog failure")
    monkeypatch.setattr(runner, "_save_observation", fail_once)
    run_dir = Path(options["output_root"]) / "resume-publish"
    with pytest.raises(RuntimeError, match="simulated"):
        run_probe(**options, run_dir=run_dir)
    report_path = run_dir / "probe_report.json"
    original_id = json.loads(report_path.read_text())["observation_id"]
    monkeypatch.setattr(runner, "_save_observation", original)
    result = run_probe(**options, run_dir=run_dir)
    assert result["observation_id"] == original_id


def test_report_restored_from_catalog_when_deleted(options):
    first = run_probe(**options)
    Path(first["report_path"]).unlink()
    recovered = run_probe(**options)
    assert recovered["reused"]
    assert recovered["observation_id"] == first["observation_id"]
    assert Path(recovered["report_path"]).is_file()


def test_trusted_ids_skip_file_hashing(options, monkeypatch):
    from schema_probe import runner
    source = str(Path(options["selection"]).resolve())
    def reject_hash(*args, **kwargs):
        raise AssertionError("trusted source should not be hashed")
    monkeypatch.setattr(runner, "compute_sha256", reject_hash)
    monkeypatch.setattr(runner, "compute_edge_sha256", reject_hash)
    result = run_probe(**options, trusted_content_ids={source: "ab" * 32})
    assert Path(result["report_path"]).is_file()


def test_notebook_selection_and_background_task(options, tmp_path):
    import time
    from schema_probe.notebook import inspect_selection, notebook_ui, poll_scan, start_scan

    first = run_probe(**options)
    match = inspect_selection([options["selection"]], catalog=options["catalog"])
    assert match.observation_id == first["observation_id"]
    ui = notebook_ui(options["output_root"], dataset_name=options["dataset_name"], catalog=options["catalog"])
    assert ui.children[1].description == "强制重新扫描"
    ui.children[0].value = options["selection"]
    task = start_scan([options["selection"]], options["output_root"],
                      dataset_name=options["dataset_name"], catalog=options["catalog"])
    deadline = time.monotonic() + 20
    while poll_scan(task)["running"] and time.monotonic() < deadline:
        time.sleep(0.05)
    state = poll_scan(task)
    assert not state["running"]
    assert first["observation_id"] in state["log"]


def test_cli_scan_and_readonly_html(options):
    from schema_probe.export_html import export_html

    command = [sys.executable, "-m", "schema_probe", "scan", options["selection"],
               "--output", str(options["output_root"]), "--dataset-name", options["dataset_name"],
               "--catalog", options["catalog"], "--id-input", "id", "--force-rescan"]
    process = subprocess.run(command, text=True, capture_output=True)
    assert process.returncode == 0, process.stderr
    result = json.loads(process.stdout)
    report = json.loads(Path(result["report_path"]).read_text())
    assert report["id_duplicate_check"]["input_groups"] == [["id"]]
    page = export_html(result["report_path"])
    html = page.read_text()
    assert "<script" not in html.lower()
    assert "ID 重复检查" in html and "证据" in html
