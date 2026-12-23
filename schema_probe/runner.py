"""Run and resume dataset observations."""
from dataclasses import asdict, replace
from datetime import datetime, timezone
import hashlib
import json
import math
import re
import os
import platform
from time import perf_counter
from pathlib import Path
import tempfile
import sys
from uuid import UUID, uuid4
from contextlib import contextmanager

import duckdb
from filelock import FileLock

from dataset_catalog import PartitionSpec, ProbeObservation, SourceDataset, open_catalog
from .id_check import check_duplicates
from .inference import merge_partitions
from .models import ProbeReport, ScanInfo, SourceFile, parse_checkpoint_partition, validate_report
from .profilers.csv import profile_csv_partition
from .profilers.parquet import profile_parquet_partition
from .source import (PreparedInputs, compute_edge_sha256, compute_sha256, content_fingerprint,
                     prepare_files, resolve_files, snapshot_fingerprint, source_relation,
                     verify_file_snapshots)

ENGINE_VERSION = "3.1.0"


def _recovery_path(root: Path, observation_id: str) -> Path:
    try:
        if str(UUID(observation_id)) != observation_id:
            raise ValueError("non-canonical UUID")
    except (ValueError, TypeError, AttributeError) as error:
        raise ValueError("Invalid observation ID for recovery") from error
    restore_root = root / "restored"
    path = restore_root / observation_id / "probe_report.json"
    if (restore_root.resolve() != restore_root or path.parent.resolve() != path.parent
            or not path.resolve().is_relative_to(restore_root)):
        raise ValueError("Recovery path escapes output directory")
    return path



class _LockedCatalog:
    def __init__(self, catalog, path):
        self._catalog = catalog
        self._lock_path = str(Path(path).expanduser().resolve()) + ".probe.lock"

    def __getattr__(self, name):
        operation = getattr(self._catalog, name)

        def call(*args, **kwargs):
            with FileLock(self._lock_path, timeout=30):
                return operation(*args, **kwargs)

        return call

def _now():
    return datetime.now(timezone.utc)


def _atomic_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    name = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".probe-", delete=False) as stream:
            name = stream.name
            json.dump(value, stream, ensure_ascii=False, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        if name and os.path.exists(name):
            os.unlink(name)


def _fingerprint(value) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(payload.encode()).hexdigest()




def params_fingerprint(mode, sample_percent, evidence_max_chars, id_inputs,
                       engine_version, duckdb_version, parsers):
    groups = list(dict.fromkeys(tuple(group) for group in (id_inputs or [])))
    return _fingerprint({
        "mode": mode, "sample_percent": sample_percent if mode == "sample" else None,
        "evidence_max_chars": evidence_max_chars, "id_inputs": groups,
        "engine_version": engine_version, "duckdb_version": duckdb_version, "parsers": parsers,
    })


def validate_run_options(mode, sample_percent, threads, sniff_rows, evidence_max_chars,
                         force_rescan, run_dir, trusted_content_ids, paths):
    if mode not in {"full", "sample"}:
        raise ValueError("Invalid scan mode")
    if (type(sample_percent) not in (int, float) or not math.isfinite(sample_percent)
            or not 0 < sample_percent <= 100):
        raise ValueError("sample_percent must be finite and in (0, 100]")
    for name, value in (("threads", threads), ("sniff_rows", sniff_rows)):
        if type(value) is not int or value < 1:
            raise ValueError(f"{name} must be a positive integer")
    if type(evidence_max_chars) is not int or not 1 <= evidence_max_chars <= 512:
        raise ValueError("evidence_max_chars must be in [1, 512]")
    if force_rescan and run_dir is not None:
        raise ValueError("force_rescan and run_dir are mutually exclusive")
    if trusted_content_ids is not None:
        if not isinstance(trusted_content_ids, dict) or set(trusted_content_ids) - set(paths):
            raise ValueError("trusted_content_ids keys must be resolved input paths")
        if any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", value)
               for value in trusted_content_ids.values()):
            raise ValueError("trusted_content_ids values must be 64 hexadecimal SHA-256 characters")


def validate_id_inputs(id_inputs, columns):
    if id_inputs is None:
        return
    if not isinstance(id_inputs, list):
        raise ValueError("id_inputs must be a list of nonempty column groups")
    for group in id_inputs:
        if (not isinstance(group, list) or not group
                or any(not isinstance(name, str) or not name.strip() for name in group)
                or len(set(group)) != len(group) or not set(group) <= set(columns)):
            raise ValueError("Invalid ID input group")


def _identity(inputs: PreparedInputs, catalog, trusted: dict[str, str] | None, *, force_rescan: bool = False,
              hash_progress=None):
    trusted = trusted or {}
    unknown = set(trusted) - {s.path for s in inputs.snapshots}
    if unknown:
        raise ValueError("trusted_content_ids contains unknown paths")
    if trusted and all(s.path in trusted for s in inputs.snapshots):
        snapshots = tuple(replace(s, edge_sha256="", content_identity=trusted[s.path].lower())
                          for s in inputs.snapshots)
        verify_file_snapshots(snapshots)
        return PreparedInputs(inputs.columns, inputs.parsers, snapshots), None
    snapshots = tuple(replace(s, edge_sha256=compute_edge_sha256(s.path)) for s in inputs.snapshots)
    verify_file_snapshots(snapshots)
    snap_id = snapshot_fingerprint(snapshots)
    existing = catalog.find_dataset_by_snapshot(snap_id) if not trusted and not force_rescan else None
    if existing is not None:
        hashes = [p.sha256 for p in existing.partitions]
    elif force_rescan:
        hashes = [compute_sha256(s.path, hash_progress) if hash_progress else compute_sha256(s.path) for s in snapshots]
    else:
        hashes = [trusted[s.path] if s.path in trusted else
                  (compute_sha256(s.path, hash_progress) if hash_progress else compute_sha256(s.path)) for s in snapshots]
    verify_file_snapshots(snapshots)
    snapshots = tuple(replace(s, content_identity=sha.lower())
                      for s, sha in zip(snapshots, hashes, strict=True))
    return PreparedInputs(inputs.columns, inputs.parsers, snapshots), snap_id


def _source(inputs: PreparedInputs, name: str, snapshot_id: str, content_id: str) -> SourceDataset:
    partitions = tuple(
        PartitionSpec(s.partition_id, s.content_identity, s.size_bytes, s.mtime_ns, s.edge_sha256, s.path)
        for s in inputs.snapshots
    )
    return SourceDataset(str(uuid4()), content_id, snapshot_id, name, inputs.parsers[0].format,
                         len(partitions), partitions, None, _now())


def _checkpoint(path: Path, signature: dict, partition_id: str):
    data = json.loads(path.read_text(encoding="utf-8"))
    expected = {"checkpoint_version": 1, "partition_id": partition_id,
                "content_fingerprint": signature["content_fingerprint"],
                "params_fingerprint": signature["params_fingerprint"], "engine_version": ENGINE_VERSION}
    if any(data.get(key) != value for key, value in expected.items()):
        raise ValueError(f"Checkpoint signature differs: {path}")
    partition = parse_checkpoint_partition(data["partition"])
    if partition.partition_id != partition_id:
        raise ValueError(f"Checkpoint partition ID differs: {path}")
    timings = data.get("timings")
    if not isinstance(timings, dict):
        timings = None
    return partition, timings


def _scan_partition(connection, inputs: PreparedInputs, index: int, mode: str,
                    sample_percent: float | None, evidence_max_chars: int, progress=None, detail=None):
    snapshot = inputs.snapshots[index]
    parser = inputs.parsers[index]
    profile = profile_csv_partition if parser.format == "csv" else profile_parquet_partition
    return profile(connection, source_relation(snapshot.path, parser), list(inputs.columns),
                   snapshot.partition_id, sample_percent=sample_percent if mode == "sample" else None,
                   evidence_max_chars=evidence_max_chars, progress=progress, detail=detail)


def _observation(report: ProbeReport, content_id: str, params_id: str, path: Path, payload: dict) -> ProbeObservation:
    return ProbeObservation(report.observation_id, report.source_id, report.scan.mode, params_id,
                            ENGINE_VERSION, report.scan.rows_profiled, str(path),
                            payload, datetime.fromisoformat(report.scan.finished_at))


def _save_observation(catalog, obs: ProbeObservation, content_id: str) -> None:
    try:
        catalog.save_observation(obs)
    except Exception:
        existing = catalog.get_observation(obs.observation_id)
        if (existing is None or existing.source_id != obs.source_id
                or existing.params_fingerprint != obs.params_fingerprint
                or existing.report_json != obs.report_json):
            raise


def _resume_published(path: Path, catalog, inputs, name, snapshot_id, content_id, params_id):
    payload = json.loads(path.read_text(encoding="utf-8"))
    report = ProbeReport.from_dict(payload)
    errors = validate_report(report)
    if errors:
        raise ValueError("; ".join(errors))
    recorded = [(s.content_identity, s.size_bytes) for s in report.source_files]
    current = [("sha256:" + s.content_identity, s.size_bytes) for s in inputs.snapshots]
    check_params = params_fingerprint(
        report.scan.mode, report.scan.sample_percent, report.scan.evidence_max_chars,
        report.id_duplicate_check.input_groups if report.id_duplicate_check else [],
        report.scan.engine_version, report.scan.duckdb_version, [s.parser for s in report.source_files],
    )
    if recorded != current or check_params != params_id or not report.source_id:
        raise ValueError("Published report does not match the current inputs and parameters")
    source = replace(_source(inputs, name, snapshot_id, content_id), source_id=report.source_id)
    canonical = catalog.register_dataset(source)
    if canonical.source_id != report.source_id:
        raise ValueError("Published report source ID conflicts with catalog")
    _save_observation(catalog, _observation(report, content_id, params_id, path, payload), content_id)
    return report


def _valid_cached_file(path: Path, obs: ProbeObservation) -> bool:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        report = ProbeReport.from_dict(data)
        return report.observation_id == obs.observation_id and data == obs.report_json and not validate_report(report)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return False


def run_probe(selection: str | list[str], output_root: str | Path, *,
              dataset_name: str, catalog: str, mode: str = "full",
              sample_percent: float = 1.0, evidence_max_chars: int = 512,
              id_inputs: list[list[str]] | None = None, force_rescan: bool = False,
              trusted_content_ids: dict[str, str] | None = None,
              run_dir: str | Path | None = None, sniff_rows: int = 20480, threads: int = 8,
              progress=None) -> dict:
    def emit(**event):
        if progress:
            progress(**event)
    emit(phase="prepare")
    paths = resolve_files(selection)
    validate_run_options(mode, sample_percent, threads, sniff_rows, evidence_max_chars,
                         force_rescan, run_dir, trusted_content_ids, paths)
    if mode == "sample" and id_inputs:
        raise ValueError("ID duplicate checking requires a full scan")
    started_perf = perf_counter()
    started_at = _now()
    timings = {"prepare_files": 0.0, "fingerprint": 0.0, "partitions": 0.0,
               "id_check": 0.0, "merge_and_validate": 0.0, "register_dataset": 0.0}
    root = Path(output_root).expanduser().resolve()
    started = perf_counter()
    inputs = prepare_files(paths, sniff_rows=sniff_rows, threads=threads)
    validate_id_inputs(id_inputs, inputs.columns)
    timings["prepare_files"] = perf_counter() - started
    emit(phase="fingerprint", shards_total=len(inputs.snapshots))
    store = open_catalog(catalog)
    if not catalog.startswith(("postgres://", "postgresql://")):
        store = _LockedCatalog(store, catalog)
    store.ensure_schema()
    started = perf_counter()
    if mode == "sample":
        snapshots = tuple(replace(s, edge_sha256=compute_edge_sha256(s.path)) for s in inputs.snapshots)
        verify_file_snapshots(snapshots)
        inputs = PreparedInputs(inputs.columns, inputs.parsers, snapshots)
        snapshot_id = snapshot_fingerprint(snapshots)
        content_id = "snapshot:" + snapshot_id
    else:
        bytes_read = 0
        def hash_progress(count):
            nonlocal bytes_read
            bytes_read += count
            emit(bytes_read=bytes_read)
        inputs, snapshot_id = _identity(inputs, store, trusted_content_ids, force_rescan=force_rescan,
                                        hash_progress=hash_progress if progress else None)
        content_id = content_fingerprint(inputs.snapshots)
    params_id = params_fingerprint(
        mode, sample_percent, evidence_max_chars, id_inputs, ENGINE_VERSION,
        duckdb.__version__, [asdict(parser) for parser in inputs.parsers],
    )
    timings["fingerprint"] = perf_counter() - started
    binding = [{"partition_id": item.partition_id, "path": item.path} for item in inputs.snapshots]
    if mode == "full" and run_dir is None and not force_rescan:
        previous = store.find_latest_observation(content_id, params_id)
        if previous is not None:
            report = ProbeReport.from_dict(previous.report_json)
            errors = validate_report(report)
            if errors:
                raise ValueError("; ".join(errors))
            path = Path(previous.report_path)
            if _valid_cached_file(path, previous):
                return {"report_path": str(path), "observation_id": report.observation_id,
                        "source_id": report.source_id, "reused": True, "input_binding": binding,
                        "publish_seconds": 0.0, "total_seconds": perf_counter() - started_perf}
            restore_started = perf_counter()
            path = _recovery_path(root, previous.observation_id)
            if not _valid_cached_file(path, previous):
                _atomic_json(path.parent / "inputs.json",
                             {"content_fingerprint": content_id, "params_fingerprint": params_id})
                _atomic_json(path, previous.report_json)
            return {"report_path": str(path), "observation_id": report.observation_id,
                    "source_id": report.source_id, "reused": True, "input_binding": binding,
                    "publish_seconds": perf_counter() - restore_started,
                    "total_seconds": perf_counter() - started_perf}
    run = Path(run_dir).expanduser().resolve() if run_dir else root / ("run-" + uuid4().hex)
    run.mkdir(parents=True, exist_ok=True)
    with FileLock(str(run / ".scan.lock"), timeout=0):
        marker = run / "inputs.json"
        signature = {"content_fingerprint": content_id, "params_fingerprint": params_id}
        if not marker.exists() and (any(run.glob("part-*.json")) or (run / "probe_report.json").exists()):
            raise ValueError("Run contains checkpoints or a report but has no inputs.json")
        if marker.exists() and json.loads(marker.read_text()) != signature:
            raise ValueError("Run inputs or parameters changed")
        _atomic_json(marker, signature)
        report_path = run / "probe_report.json"
        if report_path.exists():
            publish_started = perf_counter()
            if mode == "sample":
                report = ProbeReport.from_dict(json.loads(report_path.read_text(encoding="utf-8")))
                errors = validate_report(report)
                recorded = [(s.partition_id, s.size_bytes, s.mtime_ns, s.content_identity, s.parser)
                            for s in report.source_files]
                expected = [(s.partition_id, s.size_bytes, s.mtime_ns, "snapshot:" + s.edge_sha256, asdict(p))
                            for s, p in zip(inputs.snapshots, inputs.parsers, strict=True)]
                recorded_params = params_fingerprint(
                    report.scan.mode, report.scan.sample_percent, report.scan.evidence_max_chars, [],
                    report.scan.engine_version, report.scan.duckdb_version, [s.parser for s in report.source_files])
                if (errors or report.scan.mode != "sample" or report.source_id is not None
                        or recorded != expected or recorded_params != params_id):
                    raise ValueError("Invalid published sample report")
                return {"report_path": str(report_path), "observation_id": report.observation_id,
                        "source_id": None, "reused": False, "input_binding": binding,
                        "publish_seconds": perf_counter() - publish_started,
                        "total_seconds": perf_counter() - started_perf}
            report = _resume_published(report_path, store, inputs, dataset_name, snapshot_id, content_id, params_id)
            return {"report_path": str(report_path), "observation_id": report.observation_id,
                    "source_id": report.source_id, "reused": False, "input_binding": binding,
                    "publish_seconds": perf_counter() - publish_started,
                    "total_seconds": perf_counter() - started_perf}
        return _execute(inputs, store, run, dataset_name, mode, sample_percent, evidence_max_chars,
                        id_inputs or [], threads, snapshot_id, content_id, params_id, binding,
                        sniff_rows, started_perf, started_at, timings, progress)


@contextmanager
def _scan_connection(run, threads):
    with tempfile.TemporaryDirectory(prefix=".probe-duckdb-", dir=run) as temp_dir, duckdb.connect(
        config={"threads": threads, "preserve_insertion_order": False, "temp_directory": temp_dir}
    ) as connection:
        connection.execute('SET enable_progress_bar = false')
        yield connection


def _execute(inputs, store, run, name, mode, percent, limit, id_inputs, threads,
             snapshot_id, content_id, params_id, binding, sniff_rows, started_perf, started_at, timings, progress=None):
    started = started_at
    partitions = []
    partition_details = {}
    stage_started = perf_counter()
    for index, snapshot in enumerate(inputs.snapshots):
        if progress:
            progress(phase="sample" if mode == "sample" else "scan")
        path = run / f"{snapshot.partition_id}.json"
        if path.exists():
            print(f"RESUME {snapshot.partition_id}", file=sys.stderr, flush=True)
            part, detail = _checkpoint(path, {"content_fingerprint": content_id,
                                              "params_fingerprint": params_id},
                                       snapshot.partition_id)
            if detail is not None:
                partition_details[snapshot.partition_id] = detail
        else:
            print(f"START {snapshot.partition_id}", file=sys.stderr, flush=True)
            verify_file_snapshots((snapshot,))
            detail = {}
            with _scan_connection(run, threads) as connection:
                if progress:
                    part = _scan_partition(connection, inputs, index, mode, percent, limit, progress, detail)
                else:
                    part = _scan_partition(connection, inputs, index, mode, percent, limit, None, detail)
            partition_details[snapshot.partition_id] = detail
            verify_file_snapshots((snapshot,))
            _atomic_json(path, {"checkpoint_version": 1, "partition_id": snapshot.partition_id,
                                "content_fingerprint": content_id, "params_fingerprint": params_id,
                                "engine_version": ENGINE_VERSION, "partition": asdict(part),
                                "timings": detail})
            print(f"FINISH {snapshot.partition_id} rows={part.rows_profiled}", file=sys.stderr, flush=True)
        partitions.append(part)
        if progress:
            progress(shards_done=len(partitions), rows_scanned=sum(p.rows_profiled for p in partitions))
    timings["partitions"] = perf_counter() - stage_started
    # Fine-grained profiler timings stay out of the v5 report contract; each
    # fresh partition stores them in its checkpoint envelope so resumed runs can
    # collect them, and the side file is written once at the end. Legacy
    # checkpoints without timings keep any entries an earlier attempt wrote.
    if partition_details:
        timing_path = run / "probe_timings.json"
        try:
            stored = json.loads(timing_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            stored = None
        merged = stored.get("partitions") if isinstance(stored, dict) else None
        merged = dict(merged) if isinstance(merged, dict) else {}
        merged.update(partition_details)
        _atomic_json(timing_path, {"partitions": merged})
    stage_started = perf_counter()
    if progress:
        progress(phase="id_check")
    duplicates = None
    if id_inputs:
        with _scan_connection(run, threads) as connection:
            duplicates = check_duplicates(connection, inputs, id_inputs, mode=mode, evidence_max_chars=limit)
    timings["id_check"] = perf_counter() - stage_started
    verify_file_snapshots(inputs.snapshots)
    if progress:
        progress(phase="finalize")
    stage_started = perf_counter()
    sources = [SourceFile(s.partition_id, s.path, s.size_bytes, s.mtime_ns,
                          ("snapshot:" + s.edge_sha256 if mode == "sample" else "sha256:" + s.content_identity), asdict(parser))
               for s, parser in zip(inputs.snapshots, inputs.parsers, strict=True)]
    scan = ScanInfo(mode, sum(p.rows_profiled for p in partitions), ENGINE_VERSION, duckdb.__version__,
                    sample_percent=percent if mode == "sample" else None, evidence_max_chars=limit,
                    inclusion_probability=percent / 100 if mode == "sample" else 1.0, threads=threads,
                    started_at=started.isoformat(), finished_at=_now().isoformat(),
                    python_version=platform.python_version(), sniff_rows=sniff_rows,
                    stages_seconds=timings,
                    source_format="parquet" if inputs.parsers[0].format == "parquet" else None)
    report = ProbeReport(str(uuid4()), name, [], sources, list(inputs.columns), scan, partitions,
                         merge_partitions(partitions), None, id_duplicate_check=duplicates)
    errors = validate_report(report)
    if errors:
        raise ValueError("; ".join(errors))
    timings["merge_and_validate"] = perf_counter() - stage_started
    stage_started = perf_counter()
    if mode == "full":
        source = _source(inputs, name, snapshot_id, content_id)
        canonical = store.register_dataset(source)
        report.source_id = canonical.source_id
    timings["register_dataset"] = perf_counter() - stage_started
    path = run / "probe_report.json"
    report.scan.attempt_seconds = perf_counter() - started_perf
    report.scan.finished_at = _now().isoformat()
    payload = report.to_dict()
    _atomic_json(path, payload)
    if mode == "full":
        _save_observation(store, _observation(report, content_id, params_id, path, payload), content_id)
    publish_seconds = perf_counter() - stage_started
    total_seconds = perf_counter() - started_perf
    return {"report_path": str(path), "observation_id": report.observation_id,
            "source_id": report.source_id, "reused": False, "input_binding": binding,
            "publish_seconds": publish_seconds, "total_seconds": total_seconds}
