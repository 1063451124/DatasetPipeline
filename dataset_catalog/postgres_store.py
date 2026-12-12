from typing import Any, Callable, TypeVar
import base64
import json

from ._store_common import (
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
_TAG = "__dataset_catalog_jsonb__"
_ENVELOPE = "__dataset_catalog_jsonb_envelope__"


def _encode_inner(value: Any) -> Any:
    if isinstance(value, str):
        if "\x00" in value:
            return {_TAG: ["string", base64.b64encode(value.encode("utf-8")).decode("ascii")]}
        return value
    if isinstance(value, list):
        return [_encode_inner(item) for item in value]
    if isinstance(value, dict):
        if _TAG in value or any("\x00" in key for key in value):
            return {_TAG: ["dict", [[_encode_inner(k), _encode_inner(v)] for k, v in value.items()]]}
        return {key: _encode_inner(item) for key, item in value.items()}
    return value


def _decode_inner(value: Any) -> Any:
    if isinstance(value, list):
        return [_decode_inner(item) for item in value]
    if isinstance(value, dict):
        if set(value) == {_TAG}:
            kind, data = value[_TAG]
            if kind == "string":
                return base64.b64decode(data).decode("utf-8")
            if kind == "dict":
                return {_decode_inner(k): _decode_inner(v) for k, v in data}
            raise ValueError("Unknown JSONB encoding tag")
        return {key: _decode_inner(item) for key, item in value.items()}
    return value


def _encode_jsonb(value: Any) -> Any:
    encoded = _encode_inner(value)
    if encoded != value or (isinstance(value, dict) and _ENVELOPE in value):
        return {_ENVELOPE: 1, "payload": encoded}
    return value


def _decode_jsonb(value: Any) -> Any:
    if (isinstance(value, dict) and set(value) == {_ENVELOPE, "payload"}
            and type(value[_ENVELOPE]) is int and value[_ENVELOPE] == 1):
        return _decode_inner(value["payload"])
    return value


def _encode_values(values: tuple, index: int) -> tuple:
    result = list(values)
    result[index] = json.dumps(_encode_jsonb(json.loads(result[index])), ensure_ascii=False, allow_nan=False)
    return tuple(result)


def _decode_row(row, index):
    if row is None:
        return None
    result = list(row)
    value = json.loads(result[index]) if isinstance(result[index], str) else result[index]
    result[index] = _decode_jsonb(value)
    return tuple(result)


class PostgresCatalog:
    def __init__(self, dsn: str):
        self._dsn = dsn

    def _run(self, operation: Callable[..., T]) -> T:
        import psycopg

        with psycopg.connect(self._dsn) as connection:
            return operation(connection)

    def ensure_schema(self) -> None:
        def create(connection: Any) -> None:
            connection.execute("SELECT pg_advisory_xact_lock(718293645102938475)")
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
                _encode_values(_source_values(dataset), 6),
            )
            row = connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE content_fingerprint = %s",
                [dataset.content_fingerprint],
            ).fetchone()
            result = _source(_decode_row(row, 6))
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
            return _source(_decode_row(row, 6))

        return self._run(find)

    def find_dataset_by_snapshot(self, snapshot_fingerprint: str) -> SourceDataset | None:
        def find(connection: Any) -> SourceDataset | None:
            rows = connection.execute(
                f"SELECT {SOURCE_COLUMNS} FROM metadata.source_datasets "
                "WHERE snapshot_fingerprint = %s "
                "ORDER BY created_at DESC, source_id DESC LIMIT 2",
                [snapshot_fingerprint],
            ).fetchall()
            return _source(_decode_row(rows[0], 6)) if len(rows) == 1 else None

        return self._run(find)

    def save_observation(self, obs: ProbeObservation) -> None:
        def save(connection: Any) -> None:
            connection.execute(
                f"INSERT INTO metadata.probe_observations ({OBSERVATION_COLUMNS}) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s)",
                _encode_values(_observation_values(obs), 7),
            )

        self._run(save)

    def get_observation(self, observation_id: str) -> ProbeObservation | None:
        def find(connection: Any) -> ProbeObservation | None:
            row = connection.execute(
                f"SELECT {OBSERVATION_COLUMNS} FROM metadata.probe_observations "
                "WHERE observation_id = %s", [observation_id],
            ).fetchone()
            return _observation(_decode_row(row, 7))

        return self._run(find)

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
            return _observation(_decode_row(row, 7))

        return self._run(find)
