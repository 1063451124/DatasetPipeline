"""The only ingestion module that interprets Probe v5."""
import json
import re
from dataclasses import asdict, replace
from pathlib import Path

from .models import Inspection, canonical


def _paths(items):
    if items is None:
        return {}
    pairs = items.items() if isinstance(items, dict) else (
        (item["partition_id"], item["path"]) for item in items)
    result = {}
    for pid, path in pairs:
        if pid in result or not path:
            raise ValueError("Duplicate or empty partition binding")
        result[pid] = path
    return result


def _resolve(files, base, binding, overrides):
    paths = _paths(binding) | _paths(overrides)
    if paths.keys() - {f.partition_id for f in files}:
        raise ValueError("Unknown partition")
    result, seen = [], set()
    for item in files:
        path = Path(paths.get(item.partition_id, item.path)).expanduser()
        if not path.is_absolute():
            if base is None:
                raise ValueError("Explicit absolute binding required")
            path = base / path
        stat = path.stat()
        key = stat.st_dev, stat.st_ino
        if key in seen:
            raise ValueError("Duplicate input file")
        seen.add(key)
        result.append(str(path.resolve()))
    return result


def _sha(value):
    sha = (value or "").removeprefix("sha256:").lower()
    if not re.fullmatch("[0-9a-f]{64}", sha):
        raise ValueError("Missing or invalid partition SHA-256")
    return sha


def _facts(data):
    for field in data["fields"].values():
        field.pop("description", None)
    for part in data["source_files"]:
        part["content_identity"] = _sha(part["content_identity"])
    return canonical(data)


def _check_observation(report, obs):
    from schema_probe.runner import params_fingerprint

    scan = report.scan
    check = report.id_duplicate_check
    params = params_fingerprint(scan.mode, scan.sample_percent, scan.evidence_max_chars,
                                check.input_groups if check else [], scan.engine_version,
                                scan.duckdb_version, [f.parser for f in report.source_files])
    if (obs.source_id != report.source_id or obs.observation_id != report.observation_id
            or obs.params_fingerprint != params or obs.mode != scan.mode
            or obs.engine_version != scan.engine_version or obs.rows_profiled != scan.rows_profiled
            or _facts(report.to_dict()) != _facts(json.loads(canonical(obs.report_json)))):
        raise ValueError("Probe facts differ from the registered observation")


def _bind(store, report, paths, registered):
    from schema_probe import source

    inputs = source.prepare_files(paths, sniff_rows=report.scan.sniff_rows, threads=1)
    snapshot_sample = report.scan.mode == "sample" and report.source_id is None
    if snapshot_sample:
        parts = []
        snapshots = []
        for snap, parser, file, part in zip(inputs.snapshots, inputs.parsers, report.source_files, report.partitions, strict=True):
            edge = source.compute_edge_sha256(snap.path)
            if (snap.size_bytes != file.size_bytes or snap.mtime_ns != file.mtime_ns
                    or file.content_identity != "snapshot:" + edge
                    or canonical(asdict(parser)) != canonical(file.parser)
                    or list(parser.columns) != report.columns or part.partition_id != file.partition_id):
                raise ValueError(f"Sample snapshot or parser mismatch at {file.partition_id}")
            snap = replace(snap, partition_id=file.partition_id, edge_sha256=edge)
            snapshots.append(snap)
            parts.append(dict(asdict(snap), original_path=file.path, parser=file.parser, expected_rows=None))
        source.verify_file_snapshots(tuple(snapshots))
        return {"source_id": None, "observation_id": report.observation_id,
                "content_fingerprint": "snapshot:" + source.snapshot_fingerprint(tuple(snapshots)),
                "partitions": parts}
    snapshots = []
    for snap, parser, file in zip(inputs.snapshots, inputs.parsers, report.source_files, strict=True):
        if (snap.size_bytes != file.size_bytes or canonical(asdict(parser)) != canonical(file.parser)
                or list(parser.columns) != report.columns):
            raise ValueError(f"Size or parser mismatch at {file.partition_id}")
        snapshots.append(replace(snap, partition_id=file.partition_id,
                                 content_identity=_sha(file.content_identity),
                                 edge_sha256=source.compute_edge_sha256(snap.path)))
    fingerprint = source.content_fingerprint(snapshots)
    expected = [(s.partition_id, s.content_identity, s.size_bytes) for s in snapshots]
    if registered:
        dataset = store.catalog_call("find_dataset", fingerprint)
        if (not dataset or dataset.source_id != report.source_id or dataset.shard_count != len(paths)
                or dataset.source_format != inputs.parsers[0].format
                or [(p.partition_id, _sha(p.sha256), p.size_bytes) for p in dataset.partitions] != expected):
            raise ValueError("Source identity differs from catalog")
    match = store.catalog_call("find_dataset_by_snapshot", source.snapshot_fingerprint(snapshots))
    trusted = registered and match and match.source_id == report.source_id
    parts = []
    for snap, file, part in zip(snapshots, report.source_files, report.partitions, strict=True):
        if part.partition_id != snap.partition_id or part.rows_profiled < 0:
            raise ValueError("Invalid partition order or count")
        if not trusted and source.compute_sha256(snap.path) != snap.content_identity:
            raise ValueError(f"SHA-256 mismatch at {snap.partition_id}")
        parts.append(dict(asdict(snap), original_path=file.path, parser=file.parser,
                          expected_rows=part.rows_profiled if report.scan.mode == "full" else None))
    source.verify_file_snapshots(snapshots)
    return {"source_id": report.source_id, "observation_id": report.observation_id,
            "content_fingerprint": fingerprint, "partitions": parts}


def _inspect(store, report, obs, base, binding, overrides):
    if report.report_schema_version != 5 or report.scan.mode not in ("full", "sample"):
        raise ValueError("Expected a Full or Sample v5 report")
    if obs:
        _check_observation(report, obs)
    if (sum(p.rows_profiled for p in report.partitions) != report.scan.rows_profiled
            or len({f.partition_id for f in report.source_files}) != len(report.source_files)):
        raise ValueError("Invalid partition totals or IDs")
    paths = _resolve(report.source_files, base, binding, overrides)
    registered = obs is not None and report.source_id is not None
    bound = _bind(store, report, paths, registered)
    return Inspection(report.observation_id, report.source_id, tuple(report.columns),
                      canonical(bound), canonical(report.to_dict()["fields"]), registered, report.scan.mode,
                      report.dataset_id, report.scan.engine_version, report.scan.rows_profiled)


def inspect_probe(store, report_path, *, input_binding=None, overrides=None) -> Inspection:
    from schema_probe import read_report

    result = report_path if isinstance(report_path, dict) else None
    path = Path(result["report_path"] if result is not None else report_path).resolve()
    report = read_report(path)
    if result is not None:
        if result["observation_id"] != report.observation_id or result["source_id"] != report.source_id:
            raise ValueError("Probe result identity mismatch")
        input_binding = _paths(result["input_binding"]) | _paths(input_binding)
    obs = store.catalog_call("get_observation", report.observation_id)
    return _inspect(store, report, obs, path.parent, input_binding, overrides)


def inspect_observation(store, observation_id, *, input_binding=None, overrides=None) -> Inspection:
    from schema_probe import validate_report
    from schema_probe.models import ProbeReport

    obs = store.catalog_call("get_observation", observation_id)
    if not obs:
        raise ValueError("Unregistered observation")
    report = ProbeReport.from_dict(obs.report_json)
    errors = validate_report(report)
    if errors:
        raise ValueError("; ".join(errors))
    return _inspect(store, report, obs, None, input_binding, overrides)


def verify_inspection(store, inspection):
    fresh = inspect_observation(store, inspection.observation_id,
                                input_binding=inspection.binding["partitions"])
    if (not inspection.registered or fresh.mode != "full" or fresh.binding_json != inspection.binding_json
            or fresh.columns != inspection.columns or fresh.source_id != inspection.source_id):
        raise ValueError("Stale source binding")
