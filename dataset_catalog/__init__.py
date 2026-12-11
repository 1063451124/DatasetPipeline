from typing import Protocol

from .models import PartitionSpec, ProbeObservation, SourceDataset


class Catalog(Protocol):
    def ensure_schema(self) -> None: ...

    def register_dataset(self, dataset: SourceDataset) -> SourceDataset: ...

    def find_dataset(self, content_fingerprint: str) -> SourceDataset | None: ...

    def find_dataset_by_snapshot(self, snapshot_fingerprint: str) -> SourceDataset | None:
        """Return the source only when the snapshot identifies exactly one content fingerprint."""
        ...

    def save_observation(self, obs: ProbeObservation) -> None: ...

    def get_observation(self, observation_id: str) -> ProbeObservation | None: ...

    def find_latest_observation(
        self, content_fingerprint: str, params_fingerprint: str
    ) -> ProbeObservation | None: ...


def open_catalog(dsn_or_path: str) -> Catalog:
    if dsn_or_path.startswith(("postgresql://", "postgres://")):
        from .postgres_store import PostgresCatalog

        return PostgresCatalog(dsn_or_path)

    from .duckdb_store import DuckDBCatalog

    return DuckDBCatalog(dsn_or_path)


__all__ = [
    "open_catalog",
    "Catalog",
    "PartitionSpec",
    "SourceDataset",
    "ProbeObservation",
]
