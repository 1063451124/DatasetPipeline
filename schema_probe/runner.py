"""Run and resume dataset observations."""
from dataclasses import asdict, replace
from datetime import datetime, timezone
import hashlib
import json
import os
import platform
from time import perf_counter
from pathlib import Path
import tempfile
import sys
from uuid import uuid4

import duckdb
from filelock import FileLock

from dataset_catalog import PartitionSpec, ProbeObservation, SourceDataset, open_catalog
from .id_check import check_duplicates
from .inference import merge_partitions
from .models import ProbeReport, ScanInfo, SourceFile, _parse_partition, validate_report
from .profilers.csv import profile_csv_partition
from .profilers.parquet import profile_parquet_partition
from .source import (PreparedInputs, compute_edge_sha256, compute_sha256, content_fingerprint,
                     prepare_files, resolve_files, snapshot_fingerprint, source_relation,
                     verify_file_snapshots)

ENGINE_VERSION = "3.0.0"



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


def _identity(inputs: PreparedInputs, catalog, trusted: dict[str, str] | None):
    trusted = trusted or {}
    unknown = set(trusted) - {s.path for s in inputs.snapshots}
    if unknown:
        raise ValueError("trusted_content_ids contains unknown paths")
    if trusted and all(s.path in trusted for s in inputs.snapshots):
        snapshots = tuple(replace(s, edge_sha256="", content_identity=trusted[s.path].removeprefix("sha256:"))
                          for s in inputs.snapshots)
        verify_file_snapshots(snapshots)
        return PreparedInputs(inputs.columns, inputs.parsers, snapshots), None
    snapshots = tuple(replace(s, edge_sha256=compute_edge_sha256(s.path)) for s in inputs.snapshots)
    verify_file_snapshots(snapshots)
    snap_id = snapshot_fingerprint(snapshots)
    existing = catalog.find_dataset_by_snapshot(snap_id) if not trusted else None
    if existing is not None:
        hashes = [p.sha256 for p in existing.partitions]
    else:
        hashes = [trusted[s.path] if s.path in trusted else compute_sha256(s.path) for s in snapshots]
    verify_file_snapshots(snapshots)
    snapshots = tuple(replace(s, content_identity=sha.removeprefix("sha256:"))
                      for s, sha in zip(snapshots, hashes, strict=True))
    return PreparedInputs(inputs.columns, inputs.parsers, snapshots), snap_id


def _source(inputs: PreparedInputs, name: str, snapshot_id: str, content_id: str) -> SourceDataset:
    partitions = tuple(
        PartitionSpec(s.partition_id, s.content_identity, s.size_bytes, s.mtime_ns, s.edge_sha256, s.path)
        for s in inputs.snapshots
    )
    return SourceDataset(str(uuid4()), content_id, snapshot_id, name, inputs.parsers[0].format,
                         len(partitions), partitions, None, _now())


def _checkpoint(path: Path):
    data = json.loads(path.read_text(encoding="utf-8"))
    return _parse_partition(data)


def _scan_partition(connection, inputs: PreparedInputs, index: int, mode: str,
                    sample_percent: float | None, evidence_max_chars: int):
    snapshot = inputs.snapshots[index]
    parser = inputs.parsers[index]
    profile = profile_csv_partition if parser.format == "csv" else profile_parquet_partition
    return profile(connection, source_relation(snapshot.path, parser), list(inputs.columns),
                   snapshot.partition_id, sample_percent=sample_percent if mode == "sample" else None,
                   evidence_max_chars=evidence_max_chars)


def _observation(report: ProbeReport, content_id: str, params_id: str, path: Path) -> ProbeObservation:
    return ProbeObservation(report.observation_id, report.source_id, report.scan.mode, params_id,
                            ENGINE_VERSION, report.scan.rows_profiled, str(path),
                            report.to_dict(), datetime.fromisoformat(report.scan.finished_at))


def _save_observation(catalog, obs: ProbeObservation, content_id: str) -> None:
    try:
        catalog.save_observation(obs)
    except Exception:
        latest = catalog.find_latest_observation(content_id, obs.params_fingerprint)
        if latest is None or latest.observation_id != obs.observation_id or latest.report_json != obs.report_json:
            raise


def _resume_published(path: Path, catalog, content_id: str, params_id: str):
    report = ProbeReport.from_dict(json.loads(path.read_text(encoding="utf-8")))
    errors = validate_report(report)
    if errors:
        raise ValueError("; ".join(errors))
    _save_observation(catalog, _observation(report, content_id, params_id, path), content_id)
    return report


def run_probe(selection: str | list[str], output_root: str | Path, *,
              dataset_name: str, catalog: str, mode: str = "full",
              sample_percent: float = 1.0, evidence_max_chars: int = 512,
              id_inputs: list[list[str]] | None = None, force_rescan: bool = False,
              trusted_content_ids: dict[str, str] | None = None,
              run_dir: str | Path | None = None, sniff_rows: int = 20480, threads: int = 1) -> dict:
    if mode not in {"full", "sample"} or (mode == "sample" and id_inputs):
        raise ValueError("Invalid mode or ID check requested for a sample")
    started_perf = perf_counter()
    started_at = _now()
    timings = {"prepare_files": 0.0, "fingerprint": 0.0, "partitions": 0.0,
               "id_check": 0.0, "merge_and_validate": 0.0, "register_dataset": 0.0}
    root = Path(output_root).expanduser().resolve()
    store = open_catalog(catalog)
    if not catalog.startswith(("postgres://", "postgresql://")):
        store = _LockedCatalog(store, catalog)
    store.ensure_schema()
    started = perf_counter()
    inputs = prepare_files(resolve_files(selection), sniff_rows=sniff_rows, threads=threads)
    timings["prepare_files"] = perf_counter() - started
    started = perf_counter()
    inputs, snapshot_id = _identity(inputs, store, trusted_content_ids)
    content_id = content_fingerprint(inputs.snapshots)
    params_id = _fingerprint({
        "mode": mode, "sample_percent": sample_percent if mode == "sample" else None,
        "evidence_max_chars": evidence_max_chars, "id_inputs": id_inputs or [],
        "engine_version": ENGINE_VERSION, "duckdb_version": duckdb.__version__,
        "parsers": [asdict(parser) for parser in inputs.parsers],
    })
    timings["fingerprint"] = perf_counter() - started
    binding = [{"partition_id": item.partition_id, "path": item.path} for item in inputs.snapshots]
    if run_dir is None and not force_rescan:
        previous = store.find_latest_observation(content_id, params_id)
        if previous is not None:
            report = ProbeReport.from_dict(previous.report_json)
            errors = validate_report(report)
            if errors:
                raise ValueError("; ".join(errors))
            path = Path(previous.report_path)
            if path.is_file():
                return {"report_path": str(path), "observation_id": report.observation_id,
                        "source_id": report.source_id, "reused": True, "input_binding": binding,
                        "publish_seconds": 0.0, "total_seconds": perf_counter() - started_perf}
            restore_started = perf_counter()
            run = root / ("run-" + uuid4().hex)
            run.mkdir(parents=True, exist_ok=True)
            path = run / "probe_report.json"
            _atomic_json(run / "inputs.json", {"content_fingerprint": content_id, "params_fingerprint": params_id})
            _atomic_json(path, report.to_dict())
            return {"report_path": str(path), "observation_id": report.observation_id,
                    "source_id": report.source_id, "reused": True, "input_binding": binding,
                    "publish_seconds": perf_counter() - restore_started,
                    "total_seconds": perf_counter() - started_perf}
    run = Path(run_dir).expanduser().resolve() if run_dir else root / ("run-" + uuid4().hex)
    run.mkdir(parents=True, exist_ok=True)
    with FileLock(str(run / ".scan.lock"), timeout=0):
        marker = run / "inputs.json"
        signature = {"content_fingerprint": content_id, "params_fingerprint": params_id}
        if marker.exists() and json.loads(marker.read_text()) != signature:
            raise ValueError("Run inputs or parameters changed")
        _atomic_json(marker, signature)
        report_path = run / "probe_report.json"
        if report_path.exists():
            publish_started = perf_counter()
            report = _resume_published(report_path, store, content_id, params_id)
            return {"report_path": str(report_path), "observation_id": report.observation_id,
                    "source_id": report.source_id, "reused": False, "input_binding": binding,
                    "publish_seconds": perf_counter() - publish_started,
                    "total_seconds": perf_counter() - started_perf}
        return _execute(inputs, store, run, dataset_name, mode, sample_percent, evidence_max_chars,
                        id_inputs or [], threads, snapshot_id, content_id, params_id, binding,
                        sniff_rows, started_perf, started_at, timings)


def _execute(inputs, store, run, name, mode, percent, limit, id_inputs, threads,
             snapshot_id, content_id, params_id, binding, sniff_rows, started_perf, started_at, timings):
    started = started_at
    partitions = []
    stage_started = perf_counter()
    with duckdb.connect(config={"threads": threads}) as connection:
        for index, snapshot in enumerate(inputs.snapshots):
            path = run / f"{snapshot.partition_id}.json"
            if path.exists():
                print(f"RESUME {snapshot.partition_id}", file=sys.stderr, flush=True)
                part = _checkpoint(path)
            else:
                print(f"START {snapshot.partition_id}", file=sys.stderr, flush=True)
                verify_file_snapshots(inputs.snapshots)
                part = _scan_partition(connection, inputs, index, mode, percent, limit)
                _atomic_json(path, asdict(part))
                print(f"FINISH {snapshot.partition_id} rows={part.rows_profiled}", file=sys.stderr, flush=True)
            partitions.append(part)
        timings["partitions"] = perf_counter() - stage_started
        stage_started = perf_counter()
        duplicates = check_duplicates(connection, inputs, id_inputs, mode=mode,
                                      evidence_max_chars=limit) if id_inputs else None
        timings["id_check"] = perf_counter() - stage_started
    verify_file_snapshots(inputs.snapshots)
    stage_started = perf_counter()
    sources = [SourceFile(s.partition_id, s.path, s.size_bytes, s.mtime_ns,
                          "sha256:" + s.content_identity, asdict(parser))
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
    source = _source(inputs, name, snapshot_id, content_id)
    stage_started = perf_counter()
    canonical = store.register_dataset(source)
    timings["register_dataset"] = perf_counter() - stage_started
    report.source_id = canonical.source_id
    path = run / "probe_report.json"
    report.scan.attempt_seconds = perf_counter() - started_perf
    report.scan.finished_at = _now().isoformat()
    _atomic_json(path, report.to_dict())
    _save_observation(store, _observation(report, content_id, params_id, path), content_id)
    publish_seconds = perf_counter() - stage_started
    total_seconds = perf_counter() - started_perf
    return {"report_path": str(path), "observation_id": report.observation_id,
            "source_id": report.source_id, "reused": False, "input_binding": binding,
            "publish_seconds": publish_seconds, "total_seconds": total_seconds}
