import json
import os
from pathlib import Path

import duckdb
import pytest

from dataset_catalog import open_catalog
from schema_probe.models import ProbeReport, validate_report
from schema_probe.runner import run_probe


@pytest.fixture
def options(tmp_path):
    source = tmp_path / "source.csv"
    source.write_text("id,value\n1,10\n2,20\n3,30\n4,40\n5,50\n")
    return dict(selection=str(source), output_root=tmp_path / "runs",
                dataset_name="sample", catalog=str(tmp_path / "catalog.duckdb"))


def load(result):
    return json.loads(Path(result["report_path"]).read_text())


def test_column_names_raw_field_and_unicode(tmp_path):
    path = tmp_path / "source.parquet"
    connection = duckdb.connect()
    connection.execute(f"""COPY (SELECT 123 AS raw, 'abcd' AS field, '123' AS t
        FROM range(5)) TO '{path}' (FORMAT PARQUET)""")
    result = run_probe(str(path), tmp_path / "runs", dataset_name="p",
                       catalog=str(tmp_path / "db.duckdb"))
    fields = load(result)["fields"]
    assert fields["raw"]["type_counts"] == {"integer": 5}
    assert fields["raw"]["candidate"]["recommended_logical_type"] == "int8"
    assert fields["field"]["type_counts"] == {"text": 5}
    assert fields["t"]["type_counts"] == {"integer": 5}
    assert any(e["value"] == "123" for e in fields["t"]["evidence"])
    source = tmp_path / "unicode.csv"
    source.write_text("n\n" + "\u00a0123\u00a0\n" * 5)
    report = load(run_probe(str(source), tmp_path / "u", dataset_name="u",
                            catalog=str(tmp_path / "db.duckdb")))
    assert not validate_report(ProbeReport.from_dict(report))
    assert report["fields"]["n"]["type_counts"] == {"integer": 5}
    assert all(e["lexical_type"] == "integer" for e in report["fields"]["n"]["evidence"])


def test_force_rescan_rehashes_and_validates(options):
    source = Path(options["selection"])
    source.write_text("id,value\n" + "1,10\n" * 40000)
    first = run_probe(**options)
    stat = source.stat()
    with source.open("r+b") as file:
        file.seek(100001)
        file.write(b"9")
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    fresh = run_probe(**options, force_rescan=True)
    assert fresh["source_id"] != first["source_id"]
    from schema_probe.source import compute_sha256
    assert load(fresh)["source_files"][0]["content_identity"] == "sha256:" + compute_sha256(source)
    with pytest.raises(ValueError):
        run_probe(**options, force_rescan=True, run_dir=Path(options["output_root"]) / "x")
    with pytest.raises(ValueError):
        run_probe(**options, trusted_content_ids={str(source): "bad"})


@pytest.mark.parametrize("leftover", ["part-00001.json", "probe_report.json"])
def test_rejects_orphan_run_files(options, tmp_path, leftover):
    run_dir = tmp_path / "orphan"
    run_dir.mkdir()
    (run_dir / leftover).write_text("{}")
    with pytest.raises(ValueError, match="inputs.json"):
        run_probe(**options, run_dir=run_dir)
    assert not (run_dir / "inputs.json").exists()


def test_checkpoint_signature_and_resume_structure(options, monkeypatch, tmp_path):
    from schema_probe import runner
    source = Path(options["selection"])
    other = tmp_path / "part2.csv"
    other.write_text(source.read_text())
    options["selection"] = [str(source), str(other)]
    baseline = run_probe(**options, force_rescan=True)
    run_dir = tmp_path / "resume"
    old = runner._scan_partition
    def interrupt(connection, inputs, index, *args):
        if index == 1:
            raise RuntimeError("interrupt")
        return old(connection, inputs, index, *args)
    monkeypatch.setattr(runner, "_scan_partition", interrupt)
    with pytest.raises(RuntimeError):
        run_probe(**options, run_dir=run_dir)
    checkpoint = run_dir / "part-00001.json"
    data = json.loads(checkpoint.read_text())
    data["content_fingerprint"] = "bad"
    checkpoint.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="signature"):
        run_probe(**options, run_dir=run_dir)
    data["content_fingerprint"] = json.loads((run_dir / "inputs.json").read_text())["content_fingerprint"]
    checkpoint.write_text(json.dumps(data))
    monkeypatch.setattr(runner, "_scan_partition", old)
    resumed = run_probe(**options, run_dir=run_dir)
    original, recovered = load(baseline), load(resumed)
    for document in (original, recovered):
        document.pop("observation_id")
        document.pop("source_id")
        document.pop("scan")
        for part in document["partitions"]:
            part.pop("stages_seconds")
    assert original == recovered


def test_cache_recovery_is_stable_and_xlsx_refuses_source(options):
    from schema_probe.export_xlsx import export_review_xlsx
    first = run_probe(**options)
    path = Path(first["report_path"])
    with pytest.raises(ValueError):
        export_review_xlsx(path, path)
    path.write_text("{bad")
    second = run_probe(**options)
    third = run_probe(**options)
    expected = Path(options["output_root"]) / "restored" / first["observation_id"] / "probe_report.json"
    assert Path(second["report_path"]) == Path(third["report_path"]) == expected
    assert load(second) == load(third)


def test_replay_older_observation_and_empty_catalog(options, tmp_path):
    first = run_probe(**options)
    run_probe(**options, force_rescan=True)
    replay = run_probe(**options, run_dir=Path(first["report_path"]).parent)
    assert replay["observation_id"] == first["observation_id"]
    new_options = options | {"catalog": str(tmp_path / "empty.duckdb")}
    replay = run_probe(**new_options, run_dir=Path(first["report_path"]).parent)
    assert replay["observation_id"] == first["observation_id"]
    store = open_catalog(new_options["catalog"])
    assert store.get_observation(first["observation_id"]).source_id == first["source_id"]


def test_invalid_options_before_hashing_or_profiling(options, monkeypatch):
    from schema_probe import runner
    def forbidden(*args, **kwargs):
        pytest.fail("hashing or profiling was reached")
    monkeypatch.setattr(runner, "compute_sha256", forbidden)
    monkeypatch.setattr(runner, "compute_edge_sha256", forbidden)
    monkeypatch.setattr(runner, "_scan_partition", forbidden)
    for extra in ({"sample_percent": float("nan")}, {"id_inputs": [["unknown"]]}):
        with pytest.raises(ValueError):
            run_probe(**options, **extra)
        assert not Path(options["output_root"]).exists()


def test_native_struct_timestamp_ns_and_serialization(tmp_path):
    path = tmp_path / "native.parquet"
    connection = duckdb.connect()
    connection.execute(f"""
        COPY (
          SELECT struct_pack(a := CASE WHEN i=4 THEN 1000000 ELSE i::INT END) AS obj,
                 make_timestamp_ns(1700000000000000000 + i) AS ts,
                 'hello'::BLOB AS payload,
                 '550e8400-e29b-41d4-a716-446655440000'::UUID AS uid,
                 INTERVAL '2 days' AS duration
          FROM range(5) t(i)
        ) TO '{path}' (FORMAT PARQUET)
    """)
    result = run_probe(str(path), tmp_path / "runs", dataset_name="native",
                       catalog=str(tmp_path / "db.duckdb"))
    report = load(result)
    assert not validate_report(ProbeReport.from_dict(report))
    fields = report["fields"]
    assert fields["obj"]["candidate"]["recommended_logical_type"] == "object<a:int32>"
    assert fields["payload"]["native"]["minimum"] is None
    assert fields["ts"]["native"]["maximum"] - fields["ts"]["native"]["minimum"] == 4
    assert any(e["value"].endswith("000000004") for e in fields["ts"]["evidence"])


@pytest.mark.parametrize("array_count,status", [(79, "ambiguous"), (80, "conflict"), (81, "conflict")])
def test_array_object_conflict_threshold(tmp_path, array_count, status):
    import csv
    path = tmp_path / f"mixed{array_count}.csv"
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["data"])
        for _ in range(array_count):
            writer.writerow(["[1,2]"])
        for _ in range(100 - array_count):
            writer.writerow(['{"x":1}'])
    result = run_probe(str(path), tmp_path / "runs", dataset_name="mixed",
                       catalog=str(tmp_path / "db.duckdb"))
    report = ProbeReport.from_dict(load(result))
    assert not validate_report(report)
    candidate = report.fields["data"].candidate
    assert candidate.status == status
    if array_count >= 80:
        assert candidate.recommended_logical_type == "array<int8>"


def test_array_evidence_truncated_in_query(tmp_path):
    path = tmp_path / "arrays.parquet"
    c = duckdb.connect()
    c.execute(f"COPY (SELECT list(range::BIGINT) AS data FROM range(20000)) TO '{path}' (FORMAT PARQUET)")
    result = run_probe(str(path), tmp_path / "runs", dataset_name="large",
                       catalog=str(tmp_path / "db.duckdb"), evidence_max_chars=80)
    report = load(result)
    evidence = report["fields"]["data"]["evidence"]
    assert any(e["truncated"] and len(e["value"]) == 80 and e["original_length"] > 80 for e in evidence)
    assert report["fields"]["data"]["nested"]["skipped_cells"] == 1
    assert not validate_report(ProbeReport.from_dict(report))


def test_committed_observation_lost_ack_is_idempotent(options, monkeypatch):
    from dataset_catalog.duckdb_store import DuckDBCatalog

    original = DuckDBCatalog.save_observation
    def save_then_fail(self, observation):
        original(self, observation)
        raise RuntimeError("ack lost after commit")
    monkeypatch.setattr(DuckDBCatalog, "save_observation", save_then_fail)
    result = run_probe(**options)
    record = open_catalog(options["catalog"]).get_observation(result["observation_id"])
    assert record is not None
    assert record.report_json == load(result)


def test_cross_partition_nanoseconds_and_struct_order(tmp_path):
    paths = []
    c = duckdb.connect()
    for index in range(2):
        path = tmp_path / f"part{index}.parquet"
        c.execute(f"""COPY (SELECT make_timestamp_ns(1700000000000000000 + {index} * 4) AS ts,
             struct_pack(a := CASE WHEN {index} = 0 THEN 1 ELSE 1000000 END::INTEGER) AS obj
             FROM range(5)) TO '{path}' (FORMAT PARQUET)""")
        paths.append(str(path))
    for order, label in ((paths, "normal"), (paths[::-1], "reverse")):
        result = run_probe(order, tmp_path / label, dataset_name=label,
                           catalog=str(tmp_path / "db.duckdb"))
        report = load(result)
        assert not validate_report(ProbeReport.from_dict(report))
        fields = report["fields"]
        assert fields["obj"]["candidate"]["recommended_logical_type"] == "object<a:int32>"
        assert fields["ts"]["native"]["maximum"] - fields["ts"]["native"]["minimum"] == 4
        assert {e["metric"] for e in fields["ts"]["evidence"] if e["reasons"][0] in {"native_min", "native_max"}} == {
            1700000000000000000, 1700000000000000004
        }


@pytest.mark.parametrize("bad", [
    {"sample_percent": float("inf")}, {"sample_percent": 0}, {"sample_percent": 101},
    {"threads": 0}, {"sniff_rows": 0}, {"evidence_max_chars": 513},
    {"id_inputs": [[]]}, {"id_inputs": [["id", "id"]]},
])
def test_invalid_inputs_never_hash_or_create_run(options, monkeypatch, bad):
    from schema_probe import runner
    def forbidden(*args, **kwargs):
        pytest.fail("expensive operation should not run")
    monkeypatch.setattr(runner, "compute_sha256", forbidden)
    monkeypatch.setattr(runner, "compute_edge_sha256", forbidden)
    monkeypatch.setattr(runner, "_scan_partition", forbidden)
    with pytest.raises(ValueError):
        run_probe(**options, **bad)
    assert not Path(options["output_root"]).exists()


def test_full_trusted_ids_and_partial_force_rescan(options, tmp_path, monkeypatch):
    from schema_probe import runner
    source = Path(options["selection"])
    second = tmp_path / "part2.csv"
    second.write_text(source.read_text())
    options["selection"] = [str(source), str(second)]
    calls = []
    real_hash = runner.compute_sha256
    def record(path):
        calls.append(path)
        return real_hash(path)
    monkeypatch.setattr(runner, "compute_sha256", record)
    result = run_probe(**options, force_rescan=True, trusted_content_ids={str(source): "a" * 64})
    assert set(calls) == {str(source), str(second)}
    assert load(result)["source_files"][0]["content_identity"] == "sha256:" + real_hash(source)


def test_invalid_options_do_not_prepare_files(options, monkeypatch):
    from schema_probe import runner
    def forbidden(*args, **kwargs):
        pytest.fail("prepare_files must not run")
    monkeypatch.setattr(runner, "prepare_files", forbidden)
    for bad in ({"mode": "broken"}, {"sample_percent": float("nan")}, {"threads": 0},
                {"sniff_rows": 0}, {"evidence_max_chars": 0},
                {"force_rescan": True, "run_dir": Path(options["output_root"]) / "r"}):
        with pytest.raises(ValueError):
            run_probe(**options, **bad)


def test_valid_but_different_cached_report_is_restored(options):
    first = run_probe(**options)
    report_path = Path(first["report_path"])
    changed = json.loads(report_path.read_text())
    changed["dataset_id"] = "different-but-valid"
    assert not validate_report(ProbeReport.from_dict(changed))
    report_path.write_text(json.dumps(changed))
    recovered = run_probe(**options)
    assert recovered["reused"] and recovered["report_path"] != first["report_path"]
    assert load(recovered)["dataset_id"] == "sample"
    assert run_probe(**options)["report_path"] == recovered["report_path"]


def test_json_payload_has_no_tuples(options):
    result = run_probe(**options)
    report = ProbeReport.from_dict(load(result))
    report.source_files[0].parser["columns"] = ("id", "value")
    payload = report.to_dict()
    assert payload["source_files"][0]["parser"]["columns"] == ["id", "value"]
    assert json.loads(json.dumps(payload)) == payload


def test_postgres_observation_lookup_contract(monkeypatch):
    from datetime import datetime, timezone
    from dataset_catalog.postgres_store import PostgresCatalog

    now = datetime.now(timezone.utc)
    row = ("observation", "source", "full", "params", "3", 3, "/report",
           {"columns": ["value"]}, now)

    class FakeConnection:
        def execute(self, sql, params):
            assert "WHERE observation_id = %s" in sql
            assert params == ["observation"]
            return self

        def fetchone(self):
            return row

    store = PostgresCatalog("postgresql://example")
    monkeypatch.setattr(store, "_run", lambda callback: callback(FakeConnection()))
    result = store.get_observation("observation")
    assert result.observation_id == "observation"
    assert result.report_json == {"columns": ["value"]}


def test_duplicate_id_groups_share_replay_parameters(options):
    options["id_inputs"] = [["id"], ["id"]]
    result = run_probe(**options)
    replay = run_probe(**options, run_dir=Path(result["report_path"]).parent)
    assert replay["observation_id"] == result["observation_id"]


def test_force_rescan_with_complete_trusted_digest_skips_hash(options, monkeypatch):
    import hashlib
    from schema_probe import runner
    path = Path(options["selection"])
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    def forbidden(*args, **kwargs):
        pytest.fail("complete trusted hashes should avoid reading the input for hashing")
    monkeypatch.setattr(runner, "compute_sha256", forbidden)
    monkeypatch.setattr(runner, "compute_edge_sha256", forbidden)
    result = run_probe(**options, force_rescan=True, trusted_content_ids={str(path): digest})
    assert load(result)["source_files"][0]["content_identity"] == "sha256:" + digest
