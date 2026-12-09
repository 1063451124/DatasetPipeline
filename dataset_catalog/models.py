from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal


@dataclass(frozen=True)
class PartitionSpec:
    partition_id: str
    sha256: str
    size_bytes: int
    mtime_ns: int
    edge_sha256: str
    observed_path: str


@dataclass(frozen=True)
class SourceDataset:
    source_id: str
    content_fingerprint: str
    snapshot_fingerprint: str | None
    dataset_name: str
    source_format: Literal["csv", "parquet"]
    shard_count: int
    partitions: tuple[PartitionSpec, ...]
    origin_uri: str | None
    created_at: datetime


@dataclass(frozen=True)
class ProbeObservation:
    observation_id: str
    source_id: str
    mode: Literal["full", "sample"]
    params_fingerprint: str
    engine_version: str
    rows_profiled: int
    report_path: str
    report_json: dict[str, Any]
    created_at: datetime
