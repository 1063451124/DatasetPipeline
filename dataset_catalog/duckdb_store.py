import json
import time
from dataclasses import asdict
from typing import Any, Callable, TypeVar

from .models import PartitionSpec, ProbeObservation, SourceDataset


T = TypeVar("T")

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


class DuckDBCatalog:
    def __init__(self, path: str):
        self._path = path

    def _run(self, operation: Callable[..., T], *, write: bool) -> T:
        import duckdb

        for attempt in range(10):
            try:
                with duckdb.connect(":memory:") as connection:
                    escaped = self._path.replace("'", "''")
                    mode = "" if write else " (READ_ONLY)"
                    connection.execute(f"ATTACH '{escaped}' AS catalog_db{mode}")
                    connection.execute("USE catalog_db")
                    return operation(connection)
            except duckdb.IOException as error:
                if "lock" not in str(error).lower() or attempt == 9:
                    raise
                time.sleep(0.1 * (attempt + 1))
        raise RuntimeError("DuckDB connection retry exhausted")

    def ensure_schema(self) -> None:
        def create(connection: Any) -> None:
            connection.execute(SCHEMA)
            connection.execute(SOURCE_TABLE.format(json_type="JSON"))
            connection.execute(OBSERVATION_TABLE.format(json_type="JSON"))
            for statement in INDEXES:
                connection.execute(statement)

        self._run(create, write=True)

    def register_dataset(self, dataset: SourceDataset) -> SourceDataset:
        def register(connection: Any) -> SourceDataset:
            connection.execute(
                f"INSERT INTO metadata.source_datasets ({SOURCE_COLUMNS}) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT (content_fingerprint) DO NOTHING",
                _source_values(dataset),
            )
            row = connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE content_fingerprint = ?",
                [dataset.content_fingerprint],
            ).fetchone()
            result = _source(row)
            if result is None:
                raise RuntimeError("Dataset registration did not return a row")
            return result

        return self._run(register, write=True)

    def find_dataset(self, content_fingerprint: str) -> SourceDataset | None:
        return self._run(
            lambda connection: _source(connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE content_fingerprint = ?",
                [content_fingerprint],
            ).fetchone()),
            write=False,
        )

    def find_dataset_by_snapshot(self, snapshot_fingerprint: str) -> SourceDataset | None:
        def find(connection):
            rows = connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE snapshot_fingerprint = ? "
                "ORDER BY created_at DESC, source_id DESC LIMIT 2",
                [snapshot_fingerprint],
            ).fetchall()
            return _source(rows[0]) if len(rows) == 1 else None
        return self._run(find, write=False)

    def save_observation(self, obs: ProbeObservation) -> None:
        def save(connection: Any) -> None:
            connection.execute(
                f"INSERT INTO metadata.probe_observations ({OBSERVATION_COLUMNS}) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                _observation_values(obs),
            )

        self._run(save, write=True)

    def get_observation(self, observation_id: str) -> ProbeObservation | None:
        def find(connection: Any) -> ProbeObservation | None:
            row = connection.execute(
                f"SELECT {OBSERVATION_COLUMNS} FROM metadata.probe_observations "
                "WHERE observation_id = ?", [observation_id],
            ).fetchone()
            return _observation(row)

        return self._run(find, write=False)

    def find_latest_observation(
        self, content_fingerprint: str, params_fingerprint: str
    ) -> ProbeObservation | None:
        def find(connection: Any) -> ProbeObservation | None:
            columns = ", ".join(
                f"o.{column.strip()}" for column in OBSERVATION_COLUMNS.split(",")
            )
            row = connection.execute(
                f"SELECT {columns} FROM metadata.probe_observations o "
                "JOIN metadata.source_datasets s ON s.source_id = o.source_id "
                "WHERE s.content_fingerprint = ? AND o.params_fingerprint = ? "
                "ORDER BY o.created_at DESC, o.observation_id DESC LIMIT 1",
                [content_fingerprint, params_fingerprint],
            ).fetchone()
            return _observation(row)

        return self._run(find, write=False)
