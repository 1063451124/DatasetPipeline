from typing import Any, Callable, TypeVar

from .duckdb_store import (
    INDEXES,
    OBSERVATION_COLUMNS,
    OBSERVATION_TABLE,
    SCHEMA,
    SOURCE_COLUMNS,
    SOURCE_TABLE,
    _observation,
    _observation_values,
    _source,
    _source_values,
)
from .models import ProbeObservation, SourceDataset


T = TypeVar("T")


class PostgresCatalog:
    def __init__(self, dsn: str):
        self._dsn = dsn

    def _run(self, operation: Callable[..., T]) -> T:
        import psycopg

        with psycopg.connect(self._dsn) as connection:
            return operation(connection)

    def ensure_schema(self) -> None:
        def create(connection: Any) -> None:
            connection.execute(SCHEMA)
            connection.execute(SOURCE_TABLE.format(json_type="JSONB"))
            connection.execute(OBSERVATION_TABLE.format(json_type="JSONB"))
            for statement in INDEXES:
                connection.execute(statement)

        self._run(create)

    def register_dataset(self, dataset: SourceDataset) -> SourceDataset:
        def register(connection: Any) -> SourceDataset:
            connection.execute(
                f"INSERT INTO metadata.source_datasets ({SOURCE_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s) "
                "ON CONFLICT (content_fingerprint) DO NOTHING",
                _source_values(dataset),
            )
            row = connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE content_fingerprint = %s",
                [dataset.content_fingerprint],
            ).fetchone()
            result = _source(row)
            if result is None:
                raise RuntimeError("Dataset registration did not return a row")
            return result

        return self._run(register)

    def find_dataset(self, content_fingerprint: str) -> SourceDataset | None:
        def find(connection: Any) -> SourceDataset | None:
            row = connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE content_fingerprint = %s",
                [content_fingerprint],
            ).fetchone()
            return _source(row)

        return self._run(find)

    def find_dataset_by_snapshot(self, snapshot_fingerprint: str) -> SourceDataset | None:
        def find(connection: Any) -> SourceDataset | None:
            row = connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE snapshot_fingerprint = %s "
                "ORDER BY created_at DESC, source_id DESC LIMIT 1",
                [snapshot_fingerprint],
            ).fetchone()
            return _source(row)

        return self._run(find)

    def save_observation(self, obs: ProbeObservation) -> None:
        def save(connection: Any) -> None:
            connection.execute(
                f"INSERT INTO metadata.probe_observations ({OBSERVATION_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s)",
                _observation_values(obs),
            )

        self._run(save)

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
                "WHERE s.content_fingerprint = %s AND o.params_fingerprint = %s "
                "ORDER BY o.created_at DESC, o.observation_id DESC LIMIT 1",
                [content_fingerprint, params_fingerprint],
            ).fetchone()
            return _observation(row)

        return self._run(find)
