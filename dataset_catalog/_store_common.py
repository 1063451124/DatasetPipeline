import json
from dataclasses import asdict
from typing import Any

from .models import PartitionSpec, ProbeObservation, SourceDataset


SOURCE_COLUMNS = """
    source_id, content_fingerprint, snapshot_fingerprint, dataset_name,
    source_format, shard_count, partitions_json, origin_uri, created_at
"""

OBSERVATION_COLUMNS = """
    observation_id, source_id, mode, params_fingerprint, engine_version,
    rows_profiled, report_path, report_json, created_at
"""

SCHEMA = """
CREATE SCHEMA IF NOT EXISTS metadata
"""

SOURCE_TABLE = """
CREATE TABLE IF NOT EXISTS metadata.source_datasets (
    source_id VARCHAR PRIMARY KEY,
    content_fingerprint VARCHAR NOT NULL UNIQUE,
    snapshot_fingerprint VARCHAR,
    dataset_name VARCHAR NOT NULL,
    source_format VARCHAR NOT NULL,
    shard_count INTEGER NOT NULL,
    partitions_json {json_type} NOT NULL,
    origin_uri VARCHAR,
    created_at TIMESTAMPTZ NOT NULL
)
"""

OBSERVATION_TABLE = """
CREATE TABLE IF NOT EXISTS metadata.probe_observations (
    observation_id VARCHAR PRIMARY KEY,
    source_id VARCHAR NOT NULL REFERENCES metadata.source_datasets(source_id),
    mode VARCHAR NOT NULL,
    params_fingerprint VARCHAR NOT NULL,
    engine_version VARCHAR NOT NULL,
    rows_profiled BIGINT NOT NULL,
    report_path VARCHAR NOT NULL,
    report_json {json_type} NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
)
"""

INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_source_datasets_snapshot "
    "ON metadata.source_datasets (snapshot_fingerprint)",
    "CREATE INDEX IF NOT EXISTS idx_probe_obs_lookup "
    "ON metadata.probe_observations "
    "(source_id, params_fingerprint, created_at DESC)",
)


def _json_load(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def _source(row: tuple[Any, ...] | None) -> SourceDataset | None:
    if row is None:
        return None
    return SourceDataset(
        source_id=row[0],
        content_fingerprint=row[1],
        snapshot_fingerprint=row[2],
        dataset_name=row[3],
        source_format=row[4],
        shard_count=row[5],
        partitions=tuple(PartitionSpec(**item) for item in _json_load(row[6])),
        origin_uri=row[7],
        created_at=row[8],
    )


def _observation(row: tuple[Any, ...] | None) -> ProbeObservation | None:
    if row is None:
        return None
    return ProbeObservation(
        observation_id=row[0],
        source_id=row[1],
        mode=row[2],
        params_fingerprint=row[3],
        engine_version=row[4],
        rows_profiled=row[5],
        report_path=row[6],
        report_json=_json_load(row[7]),
        created_at=row[8],
    )


def _source_values(dataset: SourceDataset) -> tuple[Any, ...]:
    return (
        dataset.source_id,
        dataset.content_fingerprint,
        dataset.snapshot_fingerprint,
        dataset.dataset_name,
        dataset.source_format,
        dataset.shard_count,
        json.dumps(
            [asdict(partition) for partition in dataset.partitions],
            ensure_ascii=False, allow_nan=False,
        ),
        dataset.origin_uri,
        dataset.created_at,
    )


def _observation_values(obs: ProbeObservation) -> tuple[Any, ...]:
    return (
        obs.observation_id,
        obs.source_id,
        obs.mode,
        obs.params_fingerprint,
        obs.engine_version,
        obs.rows_profiled,
        obs.report_path,
        json.dumps(obs.report_json, ensure_ascii=False, allow_nan=False),
        obs.created_at,
    )

