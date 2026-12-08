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


def test_snapshot_lookup_selects_latest(catalog, dataset):
    catalog.register_dataset(dataset)
    latest = replace(
        dataset,
        source_id="source-2",
        content_fingerprint="content-2",
        created_at=dataset.created_at + timedelta(seconds=1),
    )
    catalog.register_dataset(latest)
    assert catalog.find_dataset_by_snapshot("snapshot-1") == latest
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
