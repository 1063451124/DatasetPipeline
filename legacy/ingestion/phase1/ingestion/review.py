import hashlib
import json
import os
import re
from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import get_args
from uuid import uuid4

from .functions import load_and_validate_python
from .metadata_store import MetadataStore
from .models import (
    FieldMapping, FieldType, MoleculeField, Plan, PlanDraft, ProbeInspection,
    PythonCall, PythonField, SourcePartition, TargetConfig, _json_value,
)

_FIELD_TYPES = frozenset(get_args(FieldType))
_RESERVED_PATHS = {("_id",), ("run_id",), ("plan_id",)}
_MOLECULE_FIELDS = {"SMILES", "flat_smiles", "is_flat"}


def inspect_probe(report_path: Path) -> ProbeInspection:
    path = report_path.resolve(strict=True)
    report = json.loads(path.read_text(encoding="utf-8"))
    if (not isinstance(report, dict) or type(report.get("report_schema_version")) is not int
            or report["report_schema_version"] != 5):
        raise ValueError("Expected a Schema Probe v5 report")
    scan = report.get("scan")
    if not isinstance(scan, dict) or scan.get("mode") != "full":
        raise ValueError("Expected a full Schema Probe scan")
    try:
        dataset_id, columns, fields = report["dataset_id"], report["columns"], report["fields"]
        if not isinstance(dataset_id, str) or not dataset_id.strip():
            raise ValueError("Missing Probe dataset_id")
        if (not isinstance(columns, list) or not columns
                or not all(isinstance(name, str) and name.strip() for name in columns)
                or len(set(columns)) != len(columns) or not isinstance(fields, dict)
                or set(fields) != set(columns) or not all(isinstance(v, dict) for v in fields.values())):
            raise ValueError("Probe columns and fields are inconsistent")
        partitions = tuple(_reported_partition(path, source, part, columns)
                           for source, part in zip(report["source_files"], report["partitions"], strict=True))
        ids = {partition.partition_id for partition in partitions}
        if (not partitions or len(ids) != len(partitions)
                or sum(p.expected_rows for p in partitions) != scan["rows_profiled"]):
            raise ValueError("Probe partition IDs or row totals are inconsistent")
    except (KeyError, TypeError) as error:
        raise ValueError(f"Malformed Probe report: {error}") from error
    return ProbeInspection(path, dataset_id, tuple(columns), fields, partitions)


def _reported_partition(report_path: Path, source: dict, part: dict, columns: list[str]) -> SourcePartition:
    identifier = source["partition_id"]
    parser, rows = source["parser"], part["rows_profiled"]
    size, mtime = source["size_bytes"], source["mtime_ns"]
    content_id = source.get("content_identity")
    if (not isinstance(identifier, str) or not identifier or part["partition_id"] != identifier
            or type(rows) is not int or rows < 0 or type(size) is not int or size < 0
            or type(mtime) is not int or not isinstance(parser, dict)
            or parser.get("columns") != columns
            or (content_id is not None and not isinstance(content_id, str))):
        raise ValueError(f"Invalid Probe partition: {identifier!r}")
    return SourcePartition(
        identifier, report_path.parent / source["path"], size, mtime, content_id, parser, rows,
    )


def _bind_source(partition: SourcePartition, override: Path | None) -> SourcePartition:
    requested = partition.path if override is None else override
    path = requested.resolve()
    if not path.is_file():
        raise ValueError(f"{partition.partition_id}: source file not found: {path}")
    snapshot = path.stat()
    digest = re.fullmatch(r"sha256:([0-9a-f]{64})", partition.content_identity or "", re.IGNORECASE)
    if snapshot.st_size != partition.size_bytes:
        raise ValueError(f"{partition.partition_id}: source size differs from Probe: {path}")
    if digest:
        computed = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                computed.update(chunk)
        current = path.stat()
        if (computed.hexdigest() != digest[1].lower()
                or (current.st_size, current.st_mtime_ns) != (snapshot.st_size, snapshot.st_mtime_ns)):
            raise ValueError(f"{partition.partition_id}: source SHA256 differs from Probe: {path}")
    elif snapshot.st_mtime_ns != partition.mtime_ns:
        raise ValueError(f"{partition.partition_id}: source modification time differs from Probe: {path}")
    return replace(partition, path=path, mtime_ns=snapshot.st_mtime_ns)


def _validate_target(target: TargetConfig) -> None:
    if target.backend == "mongodb":
        names, unused = (target.database, target.collection), (target.schema, target.table)
    elif target.backend in ("duckdb", "postgresql"):
        names, unused = (target.schema, target.table), (target.collection,)
        if target.database is not None:
            names += (target.database,)
    else:
        raise ValueError(f"Unknown target backend: {target.backend!r}")
    if any(not isinstance(name, str) or not name.strip() or "\0" in name for name in names):
        raise ValueError(f"Incomplete or invalid target names for {target.backend}")
    if any(name is not None for name in unused):
        raise ValueError(f"Unexpected target names for {target.backend}")


def _validate_value(field: FieldMapping | PythonField) -> None:
    if field.type not in _FIELD_TYPES:
        raise ValueError(f"{field.path!r}: a supported field type is required")
    if type(field.nullable) is not bool:
        raise ValueError(f"{field.path!r}: nullable must be a boolean")
    places = field.truncate_places
    if places is not None and (field.type != "float64" or type(places) is not int or not 0 <= places <= 8):
        raise ValueError(f"{field.path!r}: truncate_places requires float64 and an integer from 0 to 8")


def _validate_path(path: tuple[str, ...], paths: set[tuple[str, ...]]) -> None:
    if not isinstance(path, tuple) or not path or not all(isinstance(p, str) and p.strip() for p in path):
        raise ValueError(f"Invalid target path: {path!r}")
    if any(p[:len(path)] == path or path[:len(p)] == p for p in paths):
        raise ValueError(f"Reserved or conflicting target path: {path!r}")
    paths.add(path)


def _validate_draft(draft: PlanDraft, columns: set[str]) -> list[PythonCall]:
    _validate_target(draft.target)
    rules = draft.rules
    key = rules.primary_key
    calls: list[PythonCall] = []
    if key.mode in ("source", "smiles"):
        if key.source not in columns or key.call is not None:
            raise ValueError(f"{key.mode} primary key requires a source column")
    elif key.mode == "python":
        if key.call is None or key.source is not None:
            raise ValueError("Python primary key requires a function and its inputs")
        calls.append(key.call)
    elif key.mode != "generated" or key.source is not None or key.call is not None:
        raise ValueError(f"Invalid primary key rule: {key.mode!r}")

    if type(rules.check_conflicts) is not bool:
        raise ValueError("check_conflicts must be a boolean")
    sources = [field.source for field in rules.fields]
    if set(sources) != columns or len(sources) != len(columns):
        raise ValueError("The plan must specify one mapping per Probe column")
    paths = set(_RESERVED_PATHS)
    for field in rules.fields:
        if type(field.write) is not bool:
            raise ValueError(f"{field.source}: write must be a boolean")
        if field.write:
            _validate_path(field.path, paths)
            _validate_value(field)

    for derived in rules.derived_fields:
        _validate_path(derived.path, paths)
        if isinstance(derived, MoleculeField):
            if derived.builtin not in _MOLECULE_FIELDS or derived.source not in columns:
                raise ValueError(f"Invalid molecule field: {derived.path!r}")
        else:
            _validate_value(derived)
            calls.append(derived.call)
    for call in calls:
        if not call.function.strip() or set(call.inputs) - columns:
            raise ValueError(f"{call.function!r}: Python function inputs must be Probe columns")
    return calls


def _write_plan(plan: Plan, path: Path) -> None:
    data = json.dumps(_json_value(plan), ensure_ascii=False, indent=2, allow_nan=False)
    temp_path: Path | None = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
            temp_path = Path(stream.name)
            stream.write(data + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_path, path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


def confirm_plan(
    report_path: Path,
    draft: PlanDraft,
    reviewer: str,
    *,
    plan_path: Path | None = None,
    metadata_store: MetadataStore,
    python_file: Path | None = None,
    overrides: Mapping[str, Path] | None = None,
) -> Plan:
    if not isinstance(reviewer, str) or not reviewer.strip():
        raise ValueError("A reviewer is required")
    inspection = inspect_probe(report_path)
    calls = _validate_draft(draft, set(inspection.columns))
    paths = {} if overrides is None else overrides
    if unknown := set(paths) - {p.partition_id for p in inspection.partitions}:
        raise ValueError(f"Unknown partition overrides: {', '.join(sorted(unknown))}")
    partitions = tuple(_bind_source(partition, paths.get(partition.partition_id))
                       for partition in inspection.partitions)
    python_source = None
    if calls:
        if python_file is None:
            raise ValueError("Python rules require a local .py file")
        python_source = load_and_validate_python(python_file, calls)
    if plan_path is not None:
        inputs = {inspection.report_path, *(p.path for p in partitions)}
        if python_source is not None:
            inputs.add(Path(python_source.filename))
        if plan_path.resolve() in inputs:
            raise ValueError("Plan output would overwrite a confirmed input")
    plan = Plan(
        plan_id=uuid4().hex,
        dataset_id=inspection.dataset_id,
        probe_report_path=inspection.report_path,
        target=draft.target,
        rules=draft.rules,
        partitions=partitions,
        python_source=python_source,
        reviewer=reviewer,
        created_at=datetime.now(timezone.utc),
    )
    metadata_store.save_plan(plan)
    if plan_path is not None:
        try:
            _write_plan(plan, plan_path)
        except OSError as error:
            raise OSError(f"Plan {plan.plan_id} was saved to metadata; unable to write {plan_path}: {error}") from error
    return plan
