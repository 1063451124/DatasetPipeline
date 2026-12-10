"""Data models for the v5 schema-probe report and partition observations."""
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
import json


@dataclass(frozen=True)
class ParserConfig:
    format: str
    columns: tuple[str, ...]
    delimiter: str
    quote: str
    escape: str
    encoding: str
    native_types: dict[str, str]
    sniff_dtypes: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class PartitionSnapshot:
    partition_id: str
    path: str
    size_bytes: int
    mtime_ns: int
    content_identity: str | None = None
    edge_sha256: str | None = None


@dataclass(frozen=True)
class PreparedInputs:
    columns: tuple[str, ...]
    parsers: tuple[ParserConfig, ...]
    snapshots: tuple[PartitionSnapshot, ...]


@dataclass
class NumericEnvelope:
    observed_numeric: int = 0
    scientific_notation_count: int = 0
    unbounded_exponent_count: int = 0
    int128_overflow_count: int = 0
    binary_zero_count: int = 0
    binary_one_count: int = 0
    other_integer_count: int = 0
    integer_min128: int | None = None
    numeric_min_approx: float | None = None
    integer_max128: int | None = None
    numeric_max_approx: float | None = None
    significant_digits_max: int | None = None
    fraction_digits_max: int | None = None
    exact_integer_digits_max: int | None = None
    exact_fraction_digits_max: int | None = None
    coverage: dict[str, Any] | None = None
    integer_signed_bits: int | None = None
    decimal_precision: int | None = None
    decimal_scale: int | None = None


@dataclass
class NestedObservation:
    observed_cells: int = 0
    skipped_cells: int = 0
    array_count: int = 0
    array_empty_count: int = 0
    array_length_sum: int = 0
    arrays_with_integers: int = 0
    other_arrays: int = 0
    limited: bool = False
    path_types: dict[str, list[str]] = field(default_factory=dict)
    array_length_min: int | None = None
    array_length_max: int | None = None
    max_array_width: int | None = None
    array_length_mean: float | None = None
    scope: str | None = None
    limits: dict[str, int] | None = None
    has_approximate_numeric_hint: bool | None = None


@dataclass
class CandidateType:
    recommended_logical_type: str | None
    status: str
    reason: str | None
    dominant_family: str | None
    dominant_share: float | None
    incompatible_count: int


@dataclass
class EvidenceItem:
    value: str
    lexical_type: str
    partition_id: str
    original_length: int
    truncated: bool
    reasons: list[str]
    severity: str
    metric: Any = None
    representation: str | None = None


@dataclass
class FieldObservation:
    type_counts: dict[str, int] = field(default_factory=dict)
    risk_counts: dict[str, int] = field(default_factory=dict)
    numeric: NumericEnvelope | None = None
    nested: NestedObservation = field(default_factory=NestedObservation)
    evidence: list[EvidenceItem] = field(default_factory=list)
    candidate: CandidateType | None = None
    description: str | None = None
    schema_review: dict[str, Any] | None = None
    native: dict[str, Any] | None = None
    text_length_sum: int = 0
    text_length_min: int | None = None
    text_length_max: int | None = None
    bool_true_count: int = 0
    bool_false_count: int = 0
    confirmed_null_count: int = 0
    suspected_null_count: int = 0
    non_null_count: int = 0
    text_length_avg: float | None = None
    mixed_lexical_types: bool = False


@dataclass
class PartitionSummary:
    partition_id: str
    rows_profiled: int
    fields: dict[str, FieldObservation]
    stages_seconds: dict[str, float] = field(default_factory=dict)
    type_counts: dict[str, dict[str, int]] = field(default_factory=dict)


@dataclass
class ScanInfo:
    mode: str
    rows_profiled: int
    engine_version: str
    duckdb_version: str
    sample_percent: float | None = None
    evidence_max_chars: int = 512
    profile_model: str = "shared_tokens"
    inclusion_probability: float = 1.0
    python_version: str = ""
    threads: int = 1
    sniff_rows: int = 20480
    started_at: str = ""
    finished_at: str = ""
    attempt_seconds: float = 0.0
    stages_seconds: dict[str, float] = field(default_factory=dict)
    source_format: str | None = None


@dataclass
class SourceFile:
    partition_id: str
    path: str
    size_bytes: int
    mtime_ns: int
    content_identity: str | None
    parser: dict[str, Any]


@dataclass
class IdDuplicateCheck:
    input_groups: list[list[str]]
    checks: list[dict[str, Any]]


def _field_from_dict(data: dict[str, Any], counts: dict[str, int] | None = None) -> FieldObservation:
    value = dict(data)
    value["type_counts"] = value.get("type_counts", counts or {})
    if value.get("numeric") is not None:
        value["numeric"] = NumericEnvelope(**value["numeric"])
    value["nested"] = NestedObservation(**value["nested"])
    value["evidence"] = [EvidenceItem(**item) for item in value.get("evidence", [])]
    if value.get("candidate") is not None:
        value["candidate"] = CandidateType(**value["candidate"])
    result = FieldObservation(**value)
    result._present = set(data)
    return result


def _field_dict(item: FieldObservation, partition: bool = False) -> dict[str, Any]:
    result = asdict(item)
    if partition:
        keys = getattr(item, "_present", {
            "risk_counts", "numeric", "nested", "text_length_sum", "text_length_min",
            "text_length_max", "bool_true_count", "bool_false_count", "native",
        })
        result = {k: v for k, v in result.items() if k in keys}
    for key in ("description", "schema_review", "candidate", "native"):
        if result.get(key) is None:
            result.pop(key, None)
    for evidence in result.get("evidence", []):
        if evidence.get("representation") is None:
            evidence.pop("representation", None)
    for section, keys in {
        "numeric": ("coverage", "integer_signed_bits", "decimal_precision", "decimal_scale"),
        "nested": ("array_length_mean", "scope", "limits", "has_approximate_numeric_hint"),
    }.items():
        obj = getattr(item, section)
        if obj is not None and result.get(section) is not None and hasattr(obj, "_present"):
            result[section] = {k: v for k, v in result[section].items() if k in obj._present}
    return result


@dataclass
class ProbeReport:
    observation_id: str
    dataset_id: str
    source_refs: list[Any]
    source_files: list[SourceFile]
    columns: list[str]
    scan: ScanInfo
    partitions: list[PartitionSummary]
    fields: dict[str, FieldObservation]
    source_id: str | None = None
    report_schema_version: int = 5
    id_duplicate_check: IdDuplicateCheck | None = None

    def to_dict(self) -> dict[str, Any]:
        result = asdict(self)
        if self.scan.source_format is None:
            result["scan"].pop("source_format")
        if self.id_duplicate_check is None:
            result.pop("id_duplicate_check")
        result["fields"] = {name: _field_dict(item) for name, item in self.fields.items()}
        for index, partition in enumerate(self.partitions):
            result["partitions"][index]["fields"] = {
                name: _field_dict(item, partition=True) for name, item in partition.fields.items()
            }
        return _json_native(result)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ProbeReport":
        from .validation import validate_raw_report
        validate_raw_report(data)
        value = dict(data)
        value["scan"] = ScanInfo(**value["scan"])
        value["source_files"] = [SourceFile(**item) for item in value["source_files"]]
        value["fields"] = {name: _parse_field(item) for name, item in value["fields"].items()}
        value["partitions"] = [_parse_partition(item) for item in value["partitions"]]
        if value.get("id_duplicate_check") is not None:
            value["id_duplicate_check"] = IdDuplicateCheck(**value["id_duplicate_check"])
        return cls(**value)


def _parse_field(data: dict[str, Any], counts: dict[str, int] | None = None) -> FieldObservation:
    result = _field_from_dict(data, counts)
    for key in ("numeric", "nested"):
        obj = getattr(result, key)
        if obj is not None:
            obj._present = set(data[key])
    return result


def _parse_partition(data: dict[str, Any]) -> PartitionSummary:
    counts = data["type_counts"]
    return PartitionSummary(
        partition_id=data["partition_id"], rows_profiled=data["rows_profiled"],
        stages_seconds=data["stages_seconds"], type_counts=counts,
        fields={name: _parse_field(value, counts[name]) for name, value in data["fields"].items()},
    )



def _json_native(value):
    if isinstance(value, (tuple, list)):
        return [_json_native(item) for item in value]
    if isinstance(value, dict):
        return {key: _json_native(item) for key, item in value.items()}
    return value


def parse_checkpoint_partition(data: dict[str, Any]) -> PartitionSummary:
    fields = {}
    for name, field_data in data["fields"].items():
        value = dict(field_data)
        if value.get("numeric") is not None:
            value["numeric"] = NumericEnvelope(**value["numeric"])
        value["nested"] = NestedObservation(**value["nested"])
        value["evidence"] = [EvidenceItem(**item) for item in value.get("evidence", [])]
        if value.get("candidate") is not None:
            value["candidate"] = CandidateType(**value["candidate"])
        fields[name] = FieldObservation(**value)
    return PartitionSummary(
        partition_id=data["partition_id"], rows_profiled=data["rows_profiled"],
        fields=fields, stages_seconds=data["stages_seconds"], type_counts=data["type_counts"],
    )


def validate_report(report: ProbeReport) -> list[str]:
    from .validation import validate_report as validate

    return validate(report)


def read_report(path: str | Path) -> ProbeReport:
    def reject_constant(value):
        raise ValueError(f"Invalid JSON constant: {value}")

    with open(path, encoding="utf-8") as stream:
        report = ProbeReport.from_dict(json.load(stream, parse_constant=reject_constant))
    errors = validate_report(report)
    if errors:
        raise ValueError("; ".join(errors))
    return report
