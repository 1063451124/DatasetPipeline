from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal, TypeAlias

JsonValue: TypeAlias = (
    str | int | float | bool | None
    | list["JsonValue"] | tuple["JsonValue", ...] | Mapping[str, "JsonValue"]
)
ScalarType: TypeAlias = Literal[
    "string", "boolean", "int8", "int16", "int32", "int64",
    "uint8", "uint16", "float64",
]
FieldType: TypeAlias = Literal[
    ScalarType,
    "array<string>", "array<boolean>", "array<int8>", "array<int16>",
    "array<int32>", "array<int64>", "array<uint8>", "array<uint16>",
    "array<float64>", "array<object>",
]
Backend: TypeAlias = Literal["mongodb", "duckdb", "postgresql"]
KeyMode: TypeAlias = Literal["source", "smiles", "generated", "python"]


def _freeze_json(value: JsonValue) -> JsonValue:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze_json(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_json(item) for item in value)
    return value


def _json_value(value: object) -> JsonValue:
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: _json_value(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, Mapping):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise TypeError(f"Cannot serialize {type(value).__name__} to plan JSON")


@dataclass(frozen=True)
class SourcePartition:
    partition_id: str
    path: Path
    size_bytes: int
    mtime_ns: int
    content_identity: str | None
    parser: Mapping[str, JsonValue]
    expected_rows: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "parser", _freeze_json(self.parser))


@dataclass(frozen=True)
class ProbeInspection:
    report_path: Path
    dataset_id: str
    columns: tuple[str, ...]
    fields: Mapping[str, Mapping[str, JsonValue]]
    partitions: tuple[SourcePartition, ...]


@dataclass(frozen=True)
class TargetConfig:
    backend: Backend
    database: str | None = None
    schema: str | None = None
    table: str | None = None
    collection: str | None = None


@dataclass(frozen=True)
class PythonCall:
    function: str
    inputs: tuple[str, ...]


@dataclass(frozen=True)
class PrimaryKeyRule:
    mode: KeyMode
    source: str | None = None
    call: PythonCall | None = None


@dataclass(frozen=True)
class FieldMapping:
    source: str
    write: bool
    path: tuple[str, ...]
    nullable: bool
    type: FieldType | None = None
    truncate_places: int | None = None


@dataclass(frozen=True)
class MoleculeField:
    builtin: Literal["SMILES", "flat_smiles", "is_flat"]
    source: str
    path: tuple[str, ...]


@dataclass(frozen=True)
class PythonField:
    call: PythonCall
    path: tuple[str, ...]
    type: FieldType
    nullable: bool
    truncate_places: int | None = None


@dataclass(frozen=True)
class PlanRules:
    primary_key: PrimaryKeyRule
    fields: tuple[FieldMapping, ...]
    derived_fields: tuple[MoleculeField | PythonField, ...]
    check_conflicts: bool


@dataclass(frozen=True)
class PlanDraft:
    target: TargetConfig
    rules: PlanRules


@dataclass(frozen=True)
class PythonSource:
    filename: str
    source: str


@dataclass(frozen=True)
class Plan:
    plan_id: str
    dataset_id: str
    probe_report_path: Path
    target: TargetConfig
    rules: PlanRules
    partitions: tuple[SourcePartition, ...]
    python_source: PythonSource | None
    reviewer: str
    created_at: datetime
