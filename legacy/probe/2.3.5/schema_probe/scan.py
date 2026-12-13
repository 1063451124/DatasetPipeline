"""Own run state, checkpoint recovery, and publication of the observation report."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
from platform import python_version
import tempfile
from time import perf_counter
from uuid import uuid4
import zlib

from . import __version__, require_duckdb
from .source import prepare_files, profile_source, resolve_files, source_id_key, source_relation, verify_file_snapshots
from .profile import _ident, _timed_stage, merge_partitions, profile_partition
from .report import REPORT_SCHEMA_VERSION, _atomic_json, _sync_directory, read_report, validate_report
from .report_html import export_html


def _utcnow():
    return datetime.now(timezone.utc).isoformat()


def create_run(
    selection: str | list[str],
    output_root: str,
    *,
    dataset_id: str,
    mode: str = "full",
    sample_percent: float = 1.0,
    threads: int = 1,
    sniff_rows: int = 20480,
    evidence_max_chars: int = 512,
    source_refs: list[str] | None = None,
    trusted_content_ids: dict[str, str] | None = None,
    id_inputs: list[list[str]] | None = None,
) -> str:
    if not isinstance(dataset_id, str) or not dataset_id.strip():
        raise ValueError("A dataset ID is required")
    if mode not in ("full", "sample"):
        raise ValueError("Mode must be full or sample")
    if mode == "sample" and (type(sample_percent) not in (int, float) or not 0 < sample_percent <= 100):
        raise ValueError("Sample percent must be in (0, 100]")
    for label, value, minimum, maximum in (
        ("threads", threads, 1, 1024), ("sniff_rows", sniff_rows, 1, 10_000_000),
        ("evidence_max_chars", evidence_max_chars, 1, 512),
    ):
        if type(value) is not int or not minimum <= value <= maximum:
            raise ValueError(f"{label} must be an integer in [{minimum}, {maximum}]")
    if source_refs is not None and (not isinstance(source_refs, list) or not all(isinstance(ref, str) for ref in source_refs)):
        raise ValueError("source_refs must be an ordered list of strings")
    if id_inputs is not None and (
        not isinstance(id_inputs, list)
        or any(not isinstance(group, list) or not group
               or any(not isinstance(name, str) or not name.strip() for name in group)
               or len(set(group)) != len(group) for group in id_inputs)
    ):
        raise ValueError("ID dependencies must be nonempty groups of distinct source columns")
    id_inputs = [list(group) for group in dict.fromkeys(tuple(group) for group in (id_inputs or []))]
    if id_inputs and mode != "full":
        raise ValueError("ID input duplicate checks require Full mode")
    files = resolve_files(selection)
    if trusted_content_ids is not None and (
        not isinstance(trusted_content_ids, dict) or trusted_content_ids.keys() - set(files)
        or not all(isinstance(v, str) and v.strip() for v in trusted_content_ids.values())
    ):
        raise ValueError("Content IDs must be nonempty strings keyed by selected absolute paths")

    root = Path(output_root).expanduser().resolve()
    if root.is_relative_to(Path(__file__).resolve().parents[1]):
        raise ValueError("Choose an output directory outside the Probe project")
    root.mkdir(parents=True, exist_ok=True)
    identifier = uuid4().hex
    run = root / ("run-" + identifier)
    run.mkdir()
    parameters = {
        "engine_version": __version__, "dataset_id": dataset_id, "mode": mode,
        "sample_percent": float(sample_percent) if mode == "sample" else None,
        "threads": threads, "sniff_rows": sniff_rows, "evidence_max_chars": evidence_max_chars,
    }
    _atomic_json(run / "run.json", {
        **parameters, "run_id": identifier, "source_refs": source_refs or [], "paths": files,
        "trusted_content_ids": trusted_content_ids or {}, "status": "pending",
        "completed_partitions": 0, "created_at": _utcnow(),
        **({"id_inputs": id_inputs} if id_inputs else {}),
    }, exclusive=True)
    return str(run)


def run_scan(run_dir: str) -> dict:
    run = Path(run_dir).resolve()
    state_path = run / "run.json"
    if not state_path.is_file():
        raise ValueError(f"Unrecognized Probe run: {run}")
    path = run / "probe_report.json"
    with (run / ".scan.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(f"Scan is already active: {run}") from error
        state = json.loads(state_path.read_text(encoding="utf-8"))
        if state["engine_version"] != __version__:
            raise ValueError("Resume requires the same Schema Probe version")
        if state["status"] == "completed":
            result = state["result"]
            document = read_report(result["report_path"])
            if document["observation_id"] != result["observation_id"]:
                raise ValueError("Published report identity differs from the completed run")
            issues = validate_report(document)
            if issues:
                raise ValueError("Published report validation failed: " + "; ".join(issues[:12]))
            return result

        try:
            duckdb = require_duckdb()
            if (run / "inputs.json").exists():
                inputs = json.loads((run / "inputs.json").read_text(encoding="utf-8"))
                if inputs["duckdb_version"] != duckdb.__version__:
                    raise ValueError("Resume requires the same DuckDB version")
                columns, parsers, snapshots = (inputs[k] for k in ("columns", "parsers", "snapshots"))
            else:
                columns, parsers, snapshots = prepare_files(
                    state["paths"], sniff_rows=state["sniff_rows"], threads=state["threads"],
                )
                for snapshot in snapshots:
                    snapshot["content_identity"] = state["trusted_content_ids"].get(snapshot["path"])
                _atomic_json(run / "inputs.json", {
                    "columns": columns, "parsers": parsers, "snapshots": snapshots,
                    "duckdb_version": duckdb.__version__,
                }, exclusive=True)
            id_inputs = state.get("id_inputs", [])
            id_columns = list(dict.fromkeys(name for group in id_inputs for name in group))
            unknown = set(id_columns) - set(columns)
            if unknown:
                raise ValueError(f"ID dependency columns not found in source: {', '.join(sorted(unknown))}")
            state.update(status="running", started_at=state.get("started_at", _utcnow()), error=None)
            _atomic_json(state_path, state)
            binding = [{"partition_id": s["partition_id"], "path": s["path"]} for s in snapshots]
            result = {"run_dir": str(run), "input_binding": binding, "reused": False,
                      "report_path": str(path), "observation_id": state["run_id"]}
            if path.exists():
                document = read_report(str(path))
                if document["observation_id"] != state["run_id"]:
                    raise ValueError("Published report does not belong to this run")
                issues = validate_report(document)
                if issues:
                    raise ValueError("Published report validation failed: " + "; ".join(issues[:12]))
            elif (run / ".ready-report.json").exists():
                # The complete, validated report survived an interruption before publication.
                document = read_report(str(run / ".ready-report.json"))
                if document["observation_id"] != state["run_id"]:
                    raise ValueError("Staged report does not belong to this run")
                _publish_report(str(run), report=document)
            else:
                verify_file_snapshots(snapshots)
                cached = None
                if not any(run.glob("part-*.checkpoint")):
                    cached = _find_reusable_report(
                        str(run.parent), dataset_id=state["dataset_id"],
                        snapshots=snapshots, parsers=parsers, mode=state["mode"],
                        sample_percent=state["sample_percent"], evidence_max_chars=state["evidence_max_chars"],
                        id_inputs=id_inputs,
                    )
                if cached:
                    verify_file_snapshots(snapshots)
                    result = cached | {"run_dir": str(run)}
                else:
                    start = perf_counter()
                    completed = []
                    for snapshot, parser in zip(snapshots, parsers):
                        part = snapshot["partition_id"]
                        observation = _load_partition(str(run), partition_id=part, snapshot=snapshot, columns=columns)
                        if observation is None:
                            print(f"START {part} {snapshot['path']}", flush=True)
                            state["current_partition"] = part
                            _atomic_json(state_path, state)
                            with duckdb.connect(config={"threads": state["threads"]}) as connection:
                                relation, declarations = profile_source(
                                    source_relation(snapshot["path"], parser), parser.get("native_types", {}),
                                )
                                observation = profile_partition(
                                    connection, relation, columns,
                                    sample_percent=state["sample_percent"], evidence_max_chars=state["evidence_max_chars"],
                                    declarations=declarations,
                                )
                            observation["partition_id"] = part
                            verify_file_snapshots([snapshot])
                            _commit_partition(str(run), snapshot=snapshot, observation=observation)
                        else:
                            print(f"RESUMED {part} {observation['rows_profiled']} rows", flush=True)
                        completed.append(observation)
                        state["completed_partitions"] = len(completed)
                        _atomic_json(state_path, state)
                    partitions, fields = merge_partitions(completed)
                    verify_file_snapshots(snapshots)
                    rows_profiled = sum(part["rows_profiled"] for part in partitions)
                    id_checks, id_times = [], {}
                    if id_inputs:
                        selected = {name: f"key_{i}" for i, name in enumerate(id_columns)}
                        sources = " UNION ALL ".join(
                            "SELECT " + ", ".join(f"{source_id_key(_ident(name), parser)} AS {alias}"
                                                  for name, alias in selected.items())
                            + f", {i} AS part FROM {source_relation(snapshot['path'], parser)}"
                            for i, (snapshot, parser) in enumerate(zip(snapshots, parsers))
                        )
                        checks = dict.fromkeys([(name,) for name in id_columns] + [tuple(group) for group in id_inputs])
                        with (_timed_stage(id_times, "id_duplicate_profile"),
                              tempfile.TemporaryDirectory(prefix=".id-spill-", dir=run) as spill,
                              duckdb.connect(config={"threads": state["threads"], "temp_directory": spill,
                                                     "preserve_insertion_order": False}) as connection):
                            connection.execute(f"CREATE TEMP VIEW id_input_rows AS {sources}")
                            for group in checks:
                                aliases = [selected[name] for name in group]
                                keys = ", ".join(aliases)
                                present = " AND ".join(f"{alias} IS NOT NULL" for alias in aliases)
                                displays = ", ".join(
                                    f"struct_pack(value := left(CAST({alias} AS VARCHAR), {state['evidence_max_chars']}), "
                                    f"original_length := length(CAST({alias} AS VARCHAR)))" for alias in aliases
                                )
                                total, eligible, repeated, rows, samples = connection.execute(f"""
                                    WITH frequency AS (
                                        SELECT {keys}, ({present}) IS TRUE AS eligible,
                                               count(*) AS n, min(part) AS first_part, max(part) AS last_part
                                        FROM id_input_rows
                                        GROUP BY {keys}
                                    )
                                    SELECT coalesce(sum(n), 0),
                                           coalesce(sum(n) FILTER (WHERE eligible), 0),
                                           count(*) FILTER (WHERE eligible AND n > 1),
                                           coalesce(sum(n) FILTER (WHERE eligible AND n > 1), 0),
                                           arg_max(struct_pack("values" := list_value({displays}), frequency := n,
                                                               first_part := first_part, last_part := last_part), n, 3)
                                               FILTER (WHERE eligible AND n > 1)
                                    FROM frequency
                                """).fetchone()
                                if total != rows_profiled:
                                    raise RuntimeError("ID duplicate scan row count differs from the Full scan")
                                for sample in samples or ():
                                    for key in ("first_part", "last_part"):
                                        sample[key] = snapshots[sample[key]]["partition_id"]
                                id_checks.append({"columns": list(group), "eligible_rows": eligible,
                                                  "missing_input_rows": total - eligible, "duplicate_values": repeated,
                                                  "duplicate_rows": rows, "excess_rows": rows - repeated,
                                                  "examples": samples or []})
                        verify_file_snapshots(snapshots)
                    document = {
                        "report_schema_version": REPORT_SCHEMA_VERSION, "observation_id": state["run_id"],
                        "dataset_id": state["dataset_id"], "source_refs": state["source_refs"],
                        "source_files": [s | {"parser": p} for s, p in zip(snapshots, parsers)],
                        "columns": columns, "partitions": partitions, "fields": fields,
                        "scan": {
                            "mode": state["mode"], "sample_percent": state["sample_percent"],
                            "inclusion_probability": 1.0 if state["mode"] == "full" else state["sample_percent"] / 100,
                            "rows_profiled": rows_profiled,
                            "engine_version": __version__, "duckdb_version": duckdb.__version__,
                            "profile_model": "shared_tokens",
                            "python_version": python_version(),
                            "threads": state["threads"], "sniff_rows": state["sniff_rows"],
                            "evidence_max_chars": state["evidence_max_chars"],
                            "started_at": state["started_at"], "finished_at": _utcnow(),
                            "attempt_seconds": round(perf_counter() - start, 6),
                            "stages_seconds": {stage: round(sum(p["stages_seconds"].get(stage, 0) for p in partitions), 6)
                                               for stage in ("sample_materialize", "basic_profile", "numeric_profile")}
                            | id_times,
                        },
                    }
                    if parsers[0].get("format") == "parquet":
                        document["scan"]["source_format"] = "parquet"
                    if id_inputs:
                        document["id_duplicate_check"] = {"input_groups": id_inputs, "checks": id_checks}
                    _publish_report(str(run), report=document)
            try:
                result["html_path"] = str(export_html(result["report_path"], run / "probe_report.html"))
            except (OSError, ValueError) as error:
                result["html_export_error"] = str(error)
            state.update(status="completed", completed_partitions=len(snapshots), current_partition=None,
                         finished_at=_utcnow(), result=result)
            _atomic_json(state_path, state)
            return result
        except BaseException as error:
            state.update(status="interrupted" if isinstance(error, KeyboardInterrupt) else "failed",
                         error=str(error), finished_at=_utcnow())
            _atomic_json(state_path, state)
            raise


def _find_reusable_report(
    output_root: str,
    *,
    dataset_id: str,
    snapshots: list[dict],
    parsers: list[dict],
    mode: str,
    sample_percent: float | None,
    evidence_max_chars: int,
    id_inputs: list[list[str]],
) -> dict | None:
    import duckdb

    if not all(s["content_identity"] for s in snapshots):
        return None
    for candidate in list_runs(output_root, dataset_id=dataset_id):
        if candidate["status"] != "completed" or candidate["reused"]:
            continue
        try:
            report = read_report(candidate["report_path"])
            scan = report["scan"]
            source = report["source_files"]
            if report.get("id_duplicate_check", {}).get("input_groups", []) != id_inputs:
                continue
            if (scan["engine_version"], scan["duckdb_version"], scan["mode"], scan["sample_percent"],
                scan["evidence_max_chars"]) != (__version__, duckdb.__version__, mode, sample_percent, evidence_max_chars):
                continue
            expected = [(s["content_identity"], s["size_bytes"], p) for s, p in zip(snapshots, parsers)]
            if [(s["content_identity"], s["size_bytes"], s["parser"]) for s in source] != expected:
                continue
            if validate_report(report):
                continue
        except (OSError, ValueError, KeyError, TypeError):
            continue
        return {"report_path": candidate["report_path"], "observation_id": report["observation_id"],
                "reused": True, "input_binding": [{"partition_id": s["partition_id"], "path": s["path"]} for s in snapshots]}
    return None


def _load_partition(
    run_dir: str, *, partition_id: str, snapshot: dict, columns: list[str]
) -> dict | None:
    path = Path(run_dir) / f"{partition_id}.checkpoint"
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    try:
        crc, payload = raw.split(b"\n", 1)
        if int(crc, 16) != zlib.crc32(payload):
            raise ValueError("checksum mismatch")
        entry = json.loads(payload)
        observation = entry["observation"]
        if (entry["run"] != Path(run_dir).name or entry["source"] != snapshot
                or observation["partition_id"] != partition_id
                or list(observation["fields"]) != columns):
            raise ValueError("checkpoint identity or fields differ")
        for value in observation["fields"].values():
            if sum(value["type_counts"].values()) != observation["rows_profiled"]:
                raise ValueError("checkpoint counts differ")
        return observation
    except (ValueError, KeyError, TypeError) as error:
        raise ValueError(f"Invalid checkpoint {path}: {error}") from error


def _commit_partition(run_dir: str, *, snapshot: dict, observation: dict) -> None:
    part_id = snapshot["partition_id"]
    rows = observation["rows_profiled"]
    if (part_id != observation["partition_id"] or type(rows) is not int or rows < 0
            or any(sum(field["type_counts"].values()) != rows for field in observation["fields"].values())):
        raise ValueError(f"Inconsistent partition: {part_id}")
    run = Path(run_dir)
    _atomic_json(run / f"{part_id}.checkpoint", {
        "run": run.name, "source": snapshot, "observation": observation,
    }, exclusive=True, checksum=True)


def _publish_report(run_dir: str, *, report: dict) -> str:
    run = Path(run_dir)
    staged = run / ".ready-report.json"
    output = run / "probe_report.json"
    issues = validate_report(report)
    if issues:
        raise ValueError("Report validation failed: " + "; ".join(issues[:12]))
    if not staged.exists():
        _atomic_json(staged, report, exclusive=True)
    os.link(staged, output)
    _sync_directory(run)
    staged.unlink()
    return str(output)


def list_runs(output_root: str, *, dataset_id: str | None = None) -> list[dict]:
    results = []
    for path in Path(output_root).expanduser().glob("run-*/run.json"):
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
            if dataset_id is not None and state["dataset_id"] != dataset_id:
                continue
            result = state.get("result", {})
            results.append({"run_dir": str(path.parent.resolve()), "dataset_id": state["dataset_id"],
                            "status": state["status"], "created_at": state["created_at"],
                            "report_path": result.get("report_path"), "reused": result.get("reused", False)})
        except (OSError, ValueError, KeyError):
            continue
    return sorted(results, key=lambda state: state["created_at"], reverse=True)
