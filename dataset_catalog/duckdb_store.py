import time
from typing import Any, Callable, TypeVar

from ._store_common import (
    INDEXES, OBSERVATION_COLUMNS, OBSERVATION_TABLE, SCHEMA,
    SOURCE_COLUMNS, SOURCE_TABLE, _observation, _observation_values, _source, _source_values,
)
from .models import ProbeObservation, SourceDataset


T = TypeVar("T")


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
