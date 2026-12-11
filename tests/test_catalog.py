from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from dataset_catalog import PartitionSpec, ProbeObservation, SourceDataset, open_catalog


@pytest.fixture
def catalog(tmp_path):
    store = open_catalog(str(tmp_path / "catalog.duckdb"))
    store.ensure_schema()
    return store


@pytest.fixture
def dataset():
    return SourceDataset(
        source_id="source-1",
        content_fingerprint="content-1",
        snapshot_fingerprint="snapshot-1",
        dataset_name="dataset",
        source_format="csv",
        shard_count=1,
        partitions=(PartitionSpec("part-1", "sha", 10, 123, "edge", "/a.csv"),),
        origin_uri=None,
        created_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )


@pytest.fixture
def observation(dataset):
    return ProbeObservation(
        observation_id="obs-1",
        source_id=dataset.source_id,
        mode="full",
        params_fingerprint="params-1",
        engine_version="3",
        rows_profiled=10,
        report_path="/report.json",
        report_json={"source_id": dataset.source_id, "fields": {"name": "值"}},
        created_at=dataset.created_at,
    )


def test_ensure_schema_is_idempotent(catalog):
    catalog.ensure_schema()
    catalog.ensure_schema()
    assert catalog.find_dataset("missing") is None


def test_registration_returns_original_record(catalog, dataset):
    assert catalog.register_dataset(dataset) == dataset
    duplicate = replace(dataset, source_id="source-2", dataset_name="other")
    assert catalog.register_dataset(duplicate) == dataset
    assert catalog.find_dataset(dataset.content_fingerprint) == dataset


def test_snapshot_lookup_rejects_ambiguous_content(catalog, dataset):
    catalog.register_dataset(dataset)
    assert catalog.find_dataset_by_snapshot("snapshot-1") == dataset
    latest = replace(
        dataset,
        source_id="source-2",
        content_fingerprint="content-2",
        created_at=dataset.created_at + timedelta(seconds=1),
    )
    catalog.register_dataset(latest)
    assert catalog.find_dataset_by_snapshot("snapshot-1") is None
    assert catalog.find_dataset_by_snapshot("missing") is None


def test_observation_params_are_isolated(catalog, dataset, observation):
    catalog.register_dataset(dataset)
    other = replace(observation, observation_id="obs-2", params_fingerprint="params-2")
    catalog.save_observation(observation)
    catalog.save_observation(other)
    assert catalog.find_latest_observation("content-1", "params-1") == observation
    assert catalog.find_latest_observation("content-1", "params-2") == other
    assert catalog.find_latest_observation("content-1", "missing") is None


def test_latest_observation_by_created_at(catalog, dataset, observation):
    catalog.register_dataset(dataset)
    latest = replace(
        observation,
        observation_id="obs-2",
        created_at=observation.created_at + timedelta(seconds=1),
    )
    catalog.save_observation(latest)
    catalog.save_observation(observation)
    assert catalog.find_latest_observation("content-1", "params-1") == latest


def test_metadata_filename_and_escaped_path(tmp_path, dataset):
    directory = tmp_path / "owner's data"
    directory.mkdir()
    store = open_catalog(str(directory / "metadata.duckdb"))
    store.ensure_schema()
    assert store.register_dataset(dataset) == dataset
    assert store.find_dataset(dataset.content_fingerprint) == dataset
    assert store.find_dataset_by_snapshot(dataset.snapshot_fingerprint) == dataset


def test_attach_read_retries_when_another_process_holds_lock(tmp_path, dataset):
    import subprocess
    import sys
    import threading
    import time

    path = tmp_path / "metadata.duckdb"
    store = open_catalog(str(path))
    store.ensure_schema()
    store.register_dataset(dataset)
    script = """
import duckdb,sys
connection = duckdb.connect(sys.argv[1])
print("locked", flush=True)
sys.stdin.readline()
connection.close()
"""
    process = subprocess.Popen([sys.executable, "-u", "-c", script, str(path)],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               text=True)
    try:
        assert process.stdout.readline().strip() == "locked"
        def release():
            time.sleep(0.25)
            process.stdin.write("\n")
            process.stdin.flush()
        thread = threading.Thread(target=release)
        thread.start()
        assert store.find_dataset(dataset.content_fingerprint) == dataset
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert process.wait(timeout=5) == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
