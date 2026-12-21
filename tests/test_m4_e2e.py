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


def _two_partition_options(options):
    source = Path(options["selection"])
    another = source.with_name("part2.csv")
    another.write_text(source.read_text())
    options["selection"] = [str(source), str(another)]
    return source, another


def test_resume_checkpoint_preserves_partition_timings(options, monkeypatch):
    from schema_probe import runner

    _two_partition_options(options)
    run_dir = Path(options["output_root"]) / "resume-timings"
    writes = []
    atomic = runner._atomic_json
    def record_write(path, payload):
        writes.append(path.name)
        return atomic(path, payload)
    monkeypatch.setattr(runner, "_atomic_json", record_write)

    def interrupt(**event):
        if event.get("shards_done") == 1:
            raise InterruptedError("interrupted after first shard")
    with pytest.raises(InterruptedError, match="first shard"):
        run_probe(**options, run_dir=run_dir, progress=interrupt)

    checkpoint_path = run_dir / "part-00001.json"
    assert checkpoint_path.exists()
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    assert checkpoint["partition_id"] == "part-00001"
    assert checkpoint["timings"]
    assert "timings" not in checkpoint["partition"]
    assert "probe_timings.json" not in writes

    (run_dir / "probe_timings.json").write_text(
        json.dumps({"partitions": {"part-00001": {"stale": 1.0}}}), encoding="utf-8")
    writes.clear()
    scanned = []
    original = runner._scan_partition
    def record_scan(connection, inputs, index, *args, **kwargs):
        scanned.append(index)
        return original(connection, inputs, index, *args, **kwargs)
    monkeypatch.setattr(runner, "_scan_partition", record_scan)
    result = run_probe(**options, run_dir=run_dir)

    assert scanned == [1]
    assert writes.count("probe_timings.json") == 1
    report = json.loads(Path(result["report_path"]).read_text(encoding="utf-8"))
    assert [part["partition_id"] for part in report["partitions"]] == ["part-00001", "part-00002"]
    assert set(report["scan"]["stages_seconds"]) == {
        "prepare_files", "fingerprint", "partitions", "id_check", "merge_and_validate", "register_dataset"}
    report_text = json.dumps(report, ensure_ascii=False)
    assert "probe_timings" not in report_text and "basic_query" not in report_text

    timings = json.loads((run_dir / "probe_timings.json").read_text(encoding="utf-8"))["partitions"]
    assert set(timings) == {"part-00001", "part-00002"}
    assert len(timings) == 2
    assert timings["part-00001"] == checkpoint["timings"]
    assert timings["part-00002"]


def test_resume_legacy_checkpoint_without_timings(options, monkeypatch):
    from schema_probe import runner

    _two_partition_options(options)
    run_dir = Path(options["output_root"]) / "resume-legacy-timings"
    def interrupt(**event):
        if event.get("shards_done") == 1:
            raise InterruptedError("interrupted after first shard")
    with pytest.raises(InterruptedError, match="first shard"):
        run_probe(**options, run_dir=run_dir, progress=interrupt)

    checkpoint_path = run_dir / "part-00001.json"
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    checkpoint.pop("timings")
    checkpoint_path.write_text(json.dumps(checkpoint), encoding="utf-8")
    (run_dir / "probe_timings.json").write_text(
        json.dumps({"partitions": {"part-00001": {"legacy_timing": 1.5}}}), encoding="utf-8")

    scanned = []
    original = runner._scan_partition
    def record_scan(connection, inputs, index, *args, **kwargs):
        scanned.append(index)
        return original(connection, inputs, index, *args, **kwargs)
    monkeypatch.setattr(runner, "_scan_partition", record_scan)
    result = run_probe(**options, run_dir=run_dir)

    assert scanned == [1]
    report = json.loads(Path(result["report_path"]).read_text(encoding="utf-8"))
    assert [part["partition_id"] for part in report["partitions"]] == ["part-00001", "part-00002"]
    timings = json.loads((run_dir / "probe_timings.json").read_text(encoding="utf-8"))["partitions"]
    assert set(timings) == {"part-00001", "part-00002"}
    assert timings["part-00001"] == {"legacy_timing": 1.5}
    assert timings["part-00002"]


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
    default = Path(__file__).resolve().parents[1] / "legacy" / "probe" / "2.3.5"
    source = Path(os.environ.get("SCHEMA_PROBE_V2_PATH", default)).resolve()
    if not (source / "schema_probe" / "scan.py").is_file():
        pytest.fail(f"v2.3.5 checkout required at {source}")
    script = """
import json,sys
from pathlib import Path
import schema_probe
assert schema_probe.__version__ == "2.3.5"
assert Path(schema_probe.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve())
from schema_probe.scan import create_run,run_scan
a=json.loads(sys.stdin.read())
result=run_scan(create_run(a["paths"],a["output"],dataset_id="sample",id_inputs=[["id"]]))
print("RESULT="+result["report_path"])
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = str(source)
    process = subprocess.run([sys.executable, "-c", script, str(source)], cwd=source,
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


def test_uhugeint_empty_and_all_overflow_never_leak_into_int128_bounds():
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
    connection.execute("CREATE TABLE huge_empty (x UHUGEINT)")
    counter = Counter(connection)
    numeric, _ = _numeric(counter, "huge_empty", '"x"', "integer", "part-1", 512)
    assert numeric.observed_numeric == 0
    assert numeric.integer_min128 is None
    assert numeric.integer_max128 is None
    assert numeric.int128_overflow_count == 0
    assert counter.calls == 1

    connection.execute("CREATE TABLE huge_overflow (x UHUGEINT)")
    connection.execute(
        "INSERT INTO huge_overflow VALUES "
        "('170141183460469231731687303715884105728'::UHUGEINT), "
        "('170141183460469231731687303715884105729'::UHUGEINT)"
    )
    counter = Counter(connection)
    numeric, _ = _numeric(counter, "huge_overflow", '"x"', "integer", "part-2", 512)
    assert numeric.observed_numeric == 2
    assert numeric.integer_min128 is None
    assert numeric.integer_max128 is None
    assert numeric.int128_overflow_count == 2
    assert counter.calls == 1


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
    assert ui.children[7].description == "强制重新扫描"
    ui.children[0].value = options["selection"]
    task = start_scan([options["selection"]], options["output_root"],
                      dataset_name=options["dataset_name"], catalog=options["catalog"])
    deadline = time.monotonic() + 20
    while poll_scan(task)["running"] and time.monotonic() < deadline:
        time.sleep(0.05)
    state = poll_scan(task)
    assert not state["running"]
    assert first["observation_id"] == state["result"]["observation_id"]


def test_cli_scan(options):
    command = [sys.executable, "-m", "schema_probe", "scan", options["selection"],
               "--output", str(options["output_root"]), "--dataset-name", options["dataset_name"],
               "--catalog", options["catalog"], "--id-input", "id", "--force-rescan"]
    process = subprocess.run(command, text=True, capture_output=True)
    assert process.returncode == 0, process.stderr
    result = json.loads(process.stdout)
    report = json.loads(Path(result["report_path"]).read_text())
    assert report["id_duplicate_check"]["input_groups"] == [["id"]]


def test_reuse_creates_no_run_directory(options):
    run_probe(**options)
    root = Path(options["output_root"])
    before = {path.name for path in root.glob("run-*")}
    result = run_probe(**options)
    assert result["reused"]
    assert {path.name for path in root.glob("run-*")} == before


@pytest.mark.parametrize("source_format", ["csv", "parquet"])
def test_scan_and_partition_timings(options, tmp_path, source_format):
    import duckdb
    if source_format == "parquet":
        path = tmp_path / "input.parquet"
        duckdb.sql(f"COPY (SELECT 1 AS id, 'x' AS value, [1,2] AS arr) TO '{path}' (FORMAT PARQUET)")
        options["selection"] = str(path)
    result = run_probe(**options, sniff_rows=257)
    assert result["publish_seconds"] > 0
    assert result["total_seconds"] >= result["publish_seconds"]
    data = json.loads(Path(result["report_path"]).read_text())
    scan = data["scan"]
    assert scan["attempt_seconds"] > 0
    assert scan["python_version"]
    assert scan["sniff_rows"] == 257
    assert set(scan["stages_seconds"]) == {"prepare_files", "fingerprint", "partitions", "id_check",
                                            "merge_and_validate", "register_dataset"}
    expected = ({"sample_materialize", "basic_profile", "numeric_profile"}
                if source_format == "csv" else
                {"sample_materialize", "scalar_profile", "array_profile", "text_profile"})
    assert set(data["partitions"][0]["stages_seconds"]) == expected
    assert all(value >= 0 for value in scan["stages_seconds"].values())


def test_notebook_report_links(options, capsys, monkeypatch):
    from schema_probe import notebook
    import IPython.display

    result = run_probe(**options)
    report = Path(result["report_path"])
    rendered = []
    monkeypatch.setattr(IPython.display, "display", lambda item: rendered.append(item.data))
    notebook._report_display(report, None)
    output = capsys.readouterr().out
    assert str(report) in output and "探查行数" in output
    assert rendered == []
    notebook._report_display(report, report.parent.parent)
    assert len(rendered) == 1 and "/files/" in rendered[0]
    assert report.parent.name in rendered[0]
    rendered.clear()
    notebook._report_display(report, report.parent / "other")
    assert rendered == [] and str(report) in capsys.readouterr().out


def test_notebook_parameters_and_excel_callbacks(options, tmp_path, monkeypatch):
    from io import BytesIO
    from openpyxl import load_workbook
    from schema_probe import notebook

    result = run_probe(**options)
    report = Path(result["report_path"])
    calls = []
    original_inspect = notebook.inspect_selection
    def spy_inspect(selection, **kwargs):
        calls.append((selection, kwargs))
        return original_inspect(selection, **kwargs)
    monkeypatch.setattr(notebook, "inspect_selection", spy_inspect)
    ui = notebook.notebook_ui(options["output_root"], dataset_name="sample",
                              catalog=options["catalog"], jupyter_root=tmp_path)
    selection, mode, percent, ids, threads, sniff, limit, force, check, run, export, upload, status = ui.children
    threads.value = 2
    sniff.value = 111
    limit.value = 123
    ids.value = "id"
    selection.value = options["selection"]
    assert calls == []
    check.click()
    assert calls[-1][1] == {"catalog": options["catalog"], "mode": "full", "sample_percent": 1.0,
                            "id_inputs": [["id"]], "threads": 2, "sniff_rows": 111,
                            "evidence_max_chars": 123, "force_rescan": False}
    # Obtain a matching report for the configured form before invoking review controls.
    matching = run_probe(**options, threads=2, sniff_rows=111, evidence_max_chars=123, id_inputs=[["id"]])
    check.click()
    export.click()
    xlsx = Path(matching["report_path"]).with_name("probe_report_fields.xlsx")
    assert xlsx.exists()
    book = load_workbook(xlsx)
    book["字段报告"]["C2"] = "界面回填"
    output = BytesIO()
    book.save(output)
    book.close()
    upload.value = ({"name": "review.xlsx", "type": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                     "size": len(output.getvalue()), "content": memoryview(output.getvalue()),
                     "last_modified": __import__("datetime").datetime.now(__import__("datetime").timezone.utc)},)
    reviewed = Path(matching["report_path"]).parent / "reviewed" / "probe_report.json"
    assert json.loads(reviewed.read_text())["fields"]["id"]["description"] == "界面回填"


def test_notebook_start_scan_forwards_form(monkeypatch, tmp_path):
    from schema_probe import notebook
    calls = []
    monkeypatch.setattr(notebook, "start_task", lambda args, log: calls.append((args, log)) or "task")
    task = notebook.start_scan(["/a.csv"], tmp_path, dataset_name="d", catalog="db",
                               force_rescan=True, mode="full", sample_percent=17.5,
                               id_inputs=[["a", "b"], ["c"]], threads=4,
                               sniff_rows=100, evidence_max_chars=200)
    assert task == "task"
    args = calls[0][0]
    assert args == ["scan", "/a.csv", "--output", str(tmp_path), "--dataset-name", "d",
                    "--catalog", "db", "--mode", "full", "--sample-percent", "17.5",
                    "--threads", "4", "--sniff-rows", "100", "--evidence-max-chars", "200",
                    "--id-input", '["a", "b"]', "--id-input", '["c"]', "--force-rescan"]


def test_missing_cached_report_writes_recovery_marker(options):
    original = run_probe(**options)
    Path(original["report_path"]).unlink()
    recovered = run_probe(**options)
    assert recovered["reused"]
    recovery = Path(recovered["report_path"]).parent
    assert (recovery / "inputs.json").is_file()


def test_notebook_run_button_forwards_every_form_value(options, monkeypatch):
    import asyncio
    from schema_probe import notebook

    captured = []
    monkeypatch.setattr(notebook, "inspect_selection", lambda *args, **kwargs: None)
    monkeypatch.setattr(notebook, "start_scan", lambda *args, **kwargs: captured.append((args, kwargs)) or "task")
    def discard(coroutine):
        coroutine.close()
    monkeypatch.setattr(asyncio, "create_task", discard)
    ui = notebook.notebook_ui(options["output_root"], dataset_name="sample", catalog=options["catalog"])
    selection, mode, percent, ids, threads, sniff, limit, force, check, run, export, upload, status = ui.children
    selection.value = options["selection"]
    mode.value = "sample"
    percent.value = 23.5
    ids.value = "id,value"
    threads.value = 3
    sniff.value = 321
    limit.value = 250
    force.value = True
    run.click()
    assert captured[0][0] == ([options["selection"]], options["output_root"])
    assert captured[0][1] == {
        "dataset_name": "sample", "catalog": options["catalog"], "mode": "sample",
        "sample_percent": 23.5, "id_inputs": [["id", "value"]], "threads": 3,
        "sniff_rows": 321, "evidence_max_chars": 250, "force_rescan": True,
    }


def test_sample_materialization_timing(options):
    result = run_probe(**options, mode="sample", sample_percent=100, sniff_rows=333)
    report = json.loads(Path(result["report_path"]).read_text())
    assert report["scan"]["mode"] == "sample"
    assert report["scan"]["sniff_rows"] == 333
    assert report["partitions"][0]["stages_seconds"]["sample_materialize"] > 0


def test_single_report_write_and_complete_publish_timing(options, monkeypatch):
    import time
    from schema_probe import runner

    writes = []
    atomic = runner._atomic_json
    save = runner._save_observation

    def record_write(path, payload):
        writes.append(path.name)
        return atomic(path, payload)

    def slow_save(*args, **kwargs):
        time.sleep(0.05)
        return save(*args, **kwargs)

    monkeypatch.setattr(runner, "_atomic_json", record_write)
    monkeypatch.setattr(runner, "_save_observation", slow_save)
    result = run_probe(**options)
    report = json.loads(Path(result["report_path"]).read_text())
    assert writes.count("probe_report.json") == 1
    assert ".report-draft.json" not in writes
    assert report["scan"]["stages_seconds"]["register_dataset"] >= 0
    assert "publish" not in report["scan"]["stages_seconds"]
    assert result["publish_seconds"] >= 0.05
    assert result["total_seconds"] >= result["publish_seconds"]
    assert result["total_seconds"] >= report["scan"]["attempt_seconds"]


def test_cache_and_resume_return_timing(options):
    first = run_probe(**options)
    cached = run_probe(**options)
    assert cached["reused"] and cached["publish_seconds"] == 0
    assert cached["total_seconds"] > 0
    run_dir = Path(first["report_path"]).parent
    resumed = run_probe(**options, run_dir=run_dir)
    assert resumed["publish_seconds"] >= 0
    assert resumed["total_seconds"] >= resumed["publish_seconds"]
