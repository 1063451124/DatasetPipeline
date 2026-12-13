"""Prepare, execute and reopen one frozen ingestion task."""

import fcntl
import json
import os
import shutil
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from contextlib import ExitStack, closing, contextmanager, nullcontext
from functools import partial
from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from itertools import accumulate, islice
from pathlib import Path
from threading import Lock
from time import perf_counter, sleep
from uuid import uuid4

from . import __version__, duckdb_sink, mongo, postgres_sink, review, sink, source, tuning

DEFAULTS = {"workers": min(8, len(os.sched_getaffinity(0))), "package_rows": 65536, "batch_rows": 1000, "batch_bytes": 8 * 1024**2, "max_document_bytes": 8 * 1024**2,
            "csv_max_field_chars": 1024**2, "csv_max_record_chars": 8 * 1024**2, "parquet_batch_rows": 512,
            "convert_workers": None, "normalize_workers": 1, "load_workers": 4,
            "buffer_rows": 4096, "file_rows": 8192, "file_bytes": 16*1024**2,
            "conversion_block_rows":128, "conversion_block_bytes":256*1024,
            "parquet_compression":"zstd", "adaptive_tuning": False, "quarantine_write_errors": True, "max_rejected": 10**9, "write_concern": {"w": "majority", "j": True, "wtimeout": 30000}}
# Applied when preparing a task. A resumed task uses the limits in its manifest.
SINK_DEFAULTS = {
    "mongodb": {},
    "duckdb": {"load_workers": 1},
    "postgresql": {"load_workers": 1, "batch_rows": 4000, "batch_bytes": 16 * 1024**2,
                   "postgres_write_mode": "auto"},
}
_DLT_ENV_LOCK = Lock()
RESOURCE = "source_records"
PIPELINE = "ingestion"
STATE_FORMAT = "dlt-arrow-bson-v1"
MONGO_OWNERSHIP_FILE = "mongo_written_ids.bin"
POSTGRES_OWNERSHIP_FILE = "postgres_written_ids.bin"
_WRITERS = {"mongodb": mongo, "duckdb": duckdb_sink, "postgresql": postgres_sink}
_MONGO_RETRY_DELAYS = (5, 15, 30, 60, 120)
EVENT_KINDS = ("skipped", "rejected", "recovered_existing", "unresolved",
               "conflict", "write_rejected", "batch_error")
EVENT_EXAMPLES = 3


def _sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_file(path, write):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            write(stream)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, path)
            _sync_directory(path.parent)
        finally:
            temporary.unlink(missing_ok=True)


def _write_json(path, value, *, compact=False):
    indent = None if compact else 2
    separators = (",", ":") if compact else None
    _write_file(path, lambda stream: json.dump(value, stream, ensure_ascii=False, indent=indent,
                                               separators=separators, allow_nan=False))


def _ownership_file(run):
    if run["approval"]["rules"]["target"].get("backend") == "postgresql":
        return POSTGRES_OWNERSHIP_FILE
    if run.get("mongo_recovery") == "local_receipts":
        return MONGO_OWNERSHIP_FILE
    return None


def business_ddl(rules):
    writer = _WRITERS[rules["target"].get("backend", "mongodb")]
    if writer is mongo:
        raise ValueError("生成业务建表 SQL 适用于 DuckDB 或 PostgreSQL")
    return writer.business_ddl(rules)


def _connection(spec, target):
    connection = dict(spec) if isinstance(spec, dict) else json.loads(Path(spec).read_text(encoding="utf-8"))
    if target.get("backend") == "postgresql":
        if (not isinstance(connection, dict) or connection.keys() != {"postgres_dsn", "metadata_schema"}
                or not all(isinstance(value, str) and value.strip() and "\x00" not in value
                           for value in connection.values())):
            raise ValueError("PostgreSQL connection JSON requires postgres_dsn and metadata_schema")
        return connection
    if target.get("backend") == "duckdb":
        if (not isinstance(connection, dict) or connection.keys() != {"duckdb_path", "metadata_schema"}
                or not all(isinstance(value, str) and value.strip() and "\x00" not in value
                           for value in connection.values())):
            raise ValueError("DuckDB connection JSON requires duckdb_path and metadata_schema")
        database = Path(connection["duckdb_path"]).expanduser().resolve()
        return {**connection, "duckdb_path": str(database)}
    if (not isinstance(connection, dict) or connection.keys() - {"target_uri", "metadata_uri", "metadata_database"}
            or not all(isinstance(connection.get(key), str) and connection[key].strip()
                       for key in ("target_uri", "metadata_database"))):
        raise ValueError("Connection JSON requires target_uri and metadata_database")
    connection.setdefault("metadata_uri", connection["target_uri"])
    for key in ("target_uri", "metadata_uri"):
        if not isinstance(connection[key], str) or not connection[key].startswith(("mongodb://", "mongodb+srv://")):
            raise ValueError(f"Invalid MongoDB URI setting: {key}")
    if any(c in connection["metadata_database"] for c in '/\\."$*<>:|? \x00'):
        raise ValueError("Invalid metadata database name")
    return connection


def _settings(settings, backend="mongodb", *, preparing=False):
    defaults = dict(DEFAULTS)
    if preparing:
        defaults.update(SINK_DEFAULTS[backend], adaptive_tuning=True)
    elif backend == "postgresql":
        # PostgreSQL runs prepared before 1.3.8 use their original VALUES strategy.
        defaults["postgres_write_mode"] = "values"
    if settings is not None and (not isinstance(settings, dict) or settings.keys() - defaults.keys()):
        raise ValueError("Unknown run settings")
    result = {**defaults, **(settings or {})}
    if backend == "postgresql" and result["postgres_write_mode"] not in ("auto", "copy", "values"):
        raise ValueError("postgres_write_mode must be auto, copy or values")
    ranges = {"buffer_rows":(1,65536), "file_rows":(1,1000000), "file_bytes":(1024,256*1024**2), "conversion_block_rows":(1,4096), "conversion_block_bytes":(1024,16*1024**2), "workers": (1, 64), "package_rows": (1, 1000000), "batch_rows": (1, 10000), "batch_bytes": (1024, 32 * 1024**2),
              "csv_max_field_chars": (1, 8 * 1024**2), "csv_max_record_chars": (1, 32 * 1024**2),
              "parquet_batch_rows": (1, 10000), "max_document_bytes": (128, 16 * 1024**2), "max_rejected": (0, 10**9)}
    for key, (low, high) in ranges.items():
        if type(result[key]) is not int or not low <= result[key] <= high:
            raise ValueError(f"Invalid run limit: {key}")
    if result["max_document_bytes"] > result["batch_bytes"]:
        raise ValueError("Document size limit exceeds the batch byte limit")
    for key in ("quarantine_write_errors", "adaptive_tuning"):
        if type(result[key]) is not bool:
            raise ValueError(f"{key} must be a boolean")
    for key in ("convert_workers","normalize_workers","load_workers"):
        if result[key] is not None and (type(result[key]) is not int or not 1<=result[key]<=64):
            raise ValueError("Invalid workers: "+key)
    if result["parquet_compression"] not in ("none","snappy","zstd"):
        raise ValueError("Invalid transport or compression")
    concern = result["write_concern"]
    if (not isinstance(concern, dict) or concern.keys() != {"w", "j", "wtimeout"}
            or not (concern["w"] == "majority" or type(concern["w"]) is int and concern["w"] > 0)
            or type(concern["j"]) is not bool or type(concern["wtimeout"]) is not int or concern["wtimeout"] < 1):
        raise ValueError("An acknowledged Mongo write concern is required")
    return result


def _versions(approval):
    backend = approval["rules"]["target"].get("backend", "mongodb")
    driver = {"duckdb": "duckdb", "mongodb": "pymongo", "postgresql": "psycopg"}[backend]
    packages = ["dlt", driver, "pymongo", "pyarrow", "orjson"]
    if approval["rules"]["id"]["mode"] == "smiles" or any("builtin" in f for f in approval["rules"]["derived"]):
        packages.append("rdkit")
    result = {"ingestion": __version__}
    for package in packages:
        try:
            result[package] = version(package)
        except PackageNotFoundError:
            result[package] = None
    return result


def prepare(confirmed_path, connection_path, run_dir, *, settings=None, repair_from=None, kind="outstanding", corrections=None, applied=(), only_corrections=False):
    approval = review.read_confirmed(confirmed_path)
    connection = _connection(connection_path, approval["rules"]["target"])
    supplied_settings = settings
    backend = approval["rules"]["target"].get("backend", "mongodb")
    settings = _settings(settings, backend, preparing=True)
    directory = review._external_path(run_dir)
    if repair_from is None:
        for binding in approval["inputs"]:
            source._verify_input(binding)
    directory.parent.mkdir(parents=True, exist_ok=True)
    directory.mkdir(mode=0o700)
    try:
        (directory / "batches").mkdir(mode=0o700)
        _write_json(directory / "confirmed.json", approval)
        _write_json(directory / "connections.json", connection)
        manifest = {"run_id": uuid4().hex, "directory": str(directory), "settings": settings, "version": __version__,
                    "approval_digest": approval["digest"], "state_format": STATE_FORMAT}
        if approval["rules"]["target"].get("backend", "mongodb") == "mongodb":
            manifest["mongo_recovery"] = "local_receipts"
        ownership_file = _ownership_file({**manifest, "approval": approval})
        if ownership_file:
            (directory / ownership_file).touch(mode=0o600, exist_ok=False)
        if repair_from is not None:
            original = _read_run(repair_from, for_repair=True)
            settings = manifest["settings"] = _settings({**original["settings"], **(supplied_settings or {})}, backend, preparing=True)
            if original["approval"]["inputs"] != approval["inputs"] or original["observation_id"] != json.loads(approval["report_raw"])["observation_id"]:
                raise ValueError("Use a confirmation for the same Probe observation and source files")
            if only_corrections and not corrections:
                raise ValueError("Select a corrections JSONL file for --only-corrections")
            old_target = sink.plan_metadata(original)["target_location"]
            if old_target != {k: v for k, v in approval["rules"]["target"].items() if k != "description"}:
                raise ValueError("Repair must write to the original target")
            if kind not in ("rejected", "skipped", "outstanding"):
                raise ValueError("Select rejected or skipped input records")
            edits = {}
            if corrections:
                with Path(corrections).open(encoding="utf-8") as lines:
                    for line in lines:
                        row = json.loads(line)
                        key = (row["partition_id"], row["record"])
                        if key in edits or type(key[1]) is not int or not isinstance(row["values"], dict):
                            raise ValueError(f"Invalid or repeated correction at {key}")
                        edits[key] = row["values"]
            counts = [0] * len(approval["inputs"])
            stats = []
            with _locked(Path(original["directory"])), ExitStack() as files:
                remaining, summary = _remaining(original, applied)
                streams = [files.enter_context((directory / f"repair-{i}.jsonl").open("x", encoding="utf-8"))
                           for i in range(len(counts))]
                remaining = {key: event for key, event in remaining.items()
                             if (kind == "outstanding" or event["kind"] == kind)
                             and (not only_corrections or key in edits)}
                if original["version"] == "1.1.5":
                    source.locate_legacy_events(remaining.values(), approval["inputs"], settings["csv_max_record_chars"])
                for key, event in sorted(remaining.items()):
                    pos = event["position"]
                    binding = approval["inputs"][pos["unit"]]
                    location = ("csv_seek",) if binding["format"] == "csv" else ("row_group", "row_in_group")
                    if not all(k in pos for k in location):
                        raise ValueError("This event has no seek position for its source format")
                    selected = {"position": pos}
                    patch = {**event.get("values", {}), **edits.pop(key, {})}
                    if patch:
                        if patch.keys() - set(binding["parser"]["columns"]):
                            raise ValueError(f"Unknown correction column at {pos}")
                        selected["values"] = patch
                    streams[pos["unit"]].write(json.dumps(selected, ensure_ascii=False) + "\n")
                    counts[pos["unit"]] += 1
            if edits or not sum(counts):
                raise ValueError("No matching events or corrections refer to unselected rows")
            for unit in range(len(counts)):
                if counts[unit]:
                    source._verify_input(approval["inputs"][unit])
                stat = (directory / f"repair-{unit}.jsonl").stat()
                stats.append([stat.st_size, stat.st_mtime_ns])
            manifest["repair"] = {"from_run_id": original["run_id"], "from_directory": original["directory"],
                                  "target_identity": summary["target_identity"],
                                  "kind": kind, "counts": counts, "selection_stats": stats,
                                  "source_ids": [sink.source_metadata(original, i)["source_id"] for i in range(len(counts))]}
        _write_json(directory / "status.json", {"status": "prepared", "stages": {}, "active_seconds": 0.0,
                    "last_error": None, "errors": [], "run_id": manifest["run_id"], "original_settings": settings})
        _write_json(directory / "run.json", manifest)
        _sync_directory(directory.parent)
    except BaseException:
        shutil.rmtree(directory)
        raise
    return directory


def _read_run(run_dir, *, for_repair=False):
    directory = review._external_path(run_dir)
    for name in ("dlt", "dlt_runtime", ".lock", "status.json", "batches", MONGO_OWNERSHIP_FILE, POSTGRES_OWNERSHIP_FILE):
        if (directory / name).is_symlink():
            raise ValueError(f"The task file must stay inside this run: {name}")
    manifest = json.loads((directory / "run.json").read_text(encoding="utf-8"))
    if manifest["directory"] != str(directory):
        raise ValueError("Open the task in its original directory")
    accepted = {(release, STATE_FORMAT) for release in (__version__, "1.3.9", "1.3.8", "1.3.7", "1.3.6", "1.3.5", "1.3.4", "1.3.3", "1.3.2", "1.3.1")}
    if for_repair:
        accepted.update({("1.3.0", STATE_FORMAT), ("1.2.1", "dlt-rows-v1"), ("1.2.0", "dlt-rows-v1"), ("1.1.5", "local-batches-v4")})
    if (manifest.get("version"), manifest.get("state_format")) not in accepted:
        raise ValueError("Reopen this task with its original Ingestion version")
    state = json.loads((directory / "status.json").read_text(encoding="utf-8"))
    if (manifest["run_id"], manifest["settings"]) != (state["run_id"], state["original_settings"]):
        raise ValueError("The original run settings or task ID changed")
    if not (directory / "batches").is_dir():
        raise ValueError("The local batch receipt directory is missing")
    approval = review.read_confirmed(directory / "confirmed.json")
    if manifest["approval_digest"] != approval["digest"]:
        raise ValueError("The task's confirmed writing plan changed")
    connection_path = directory / "connections.json"
    if connection_path.is_symlink() or connection_path.stat().st_mode & 0o077:
        raise ValueError("The run connection file must be private (0600)")
    if "repair" in manifest:
        for unit, expected in enumerate(manifest["repair"]["selection_stats"]):
            selection = directory / f"repair-{unit}.jsonl"
            stat = selection.stat()
            if selection.is_symlink() or [stat.st_size, stat.st_mtime_ns] != expected:
                raise ValueError("The prepared repair selection changed")
    report = json.loads(approval["report_raw"])
    target = approval["rules"]["target"]
    return {**manifest, "settings": _settings(manifest["settings"], target.get("backend", "mongodb")), "approval": approval,
            "connection": _connection(connection_path, target), "runtime": _versions(approval),
            "observation_id": report["observation_id"], "dataset_id": report["dataset_id"]}


@contextmanager
def _locked(directory):
    with (directory / ".lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("This task already has an active writer or exporter") from error
        yield


@contextmanager
def _dlt_settings(directory, workers=1, *, ordered=False, settings=None):
    values = {"RUNTIME__DLTHUB_TELEMETRY": "false", "RESTORE_FROM_DESTINATION": "false",
              "DLT_DATA_DIR": str(directory / "dlt_runtime"),
              "NORMALIZE__WORKERS": str(workers), "NORMALIZE__START_METHOD": "spawn",
              "LOAD__WORKERS": str(workers), "LOAD__RAISE_ON_MAX_RETRIES": "1",
              "LOAD__RAISE_ON_FAILED_JOBS": "true", "LOAD__AUTO_ABORT_ON_TERMINAL_ERROR": "false",
              "DATA_WRITER__BUFFER_MAX_ITEMS": "128", "DATA_WRITER__FILE_MAX_ITEMS": "8192",
              "DATA_WRITER__FILE_MAX_BYTES": "16777216", "DATA_WRITER__DISABLE_COMPRESSION": "true",
              "LOAD__DELETE_COMPLETED_JOBS": "true"}
    if settings is not None:
        values.update({"NORMALIZE__WORKERS":str(settings["normalize_workers"] or workers),
                       "LOAD__WORKERS":str(settings["load_workers"] or workers),
                       "DATA_WRITER__BUFFER_MAX_ITEMS":str(settings["buffer_rows"]),
                       "DATA_WRITER__FILE_MAX_ITEMS":str(settings["file_rows"]),
                       "DATA_WRITER__FILE_MAX_BYTES":str(settings["file_bytes"]),
                       "DATA_WRITER__COMPRESSION":settings["parquet_compression"]})
    if workers == 1:
        values.update({"NORMALIZE__WORKERS": "1", "LOAD__WORKERS": "1"})
    if ordered:
        # One input-ordered data job per bounded package. Job filenames do not encode source order.
        values.update({"NORMALIZE__WORKERS": "1", "LOAD__WORKERS": "1"})
        for prefix in ("DATA_WRITER__", "SOURCES__DATA_WRITER__", "NORMALIZE__DATA_WRITER__"):
            values.update({prefix + "FILE_MAX_ITEMS": "0", prefix + "FILE_MAX_BYTES": "0"})
    # These DLT settings are process-wide. Notebook jobs already run in separate processes.
    with _DLT_ENV_LOCK:
        old = {key: os.environ.get(key) for key in values}
        os.environ.update(values)
        try:
            yield
        finally:
            for key, value in old.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value


def _verify_sources(run):
    checked = []
    for unit, binding in enumerate(run["approval"]["inputs"]):
        if "repair" in run and not run["repair"]["counts"][unit]:
            continue
        full = "repair" not in run or "edge_sha256" in binding
        source._verify_input(binding, check_content=full)
        method = "file_stat"
        if full and binding.get("edge_sha256") is not None:
            method = "boundary_sha256"
        elif full and source.SHA256_ID.fullmatch(binding.get("content_identity") or ""):
            method = "probe_sha256"
        checked.append({"partition_id": binding["partition_id"], "method": method})
    return checked


def check(run_dir):
    run = _read_run(run_dir)
    checked = _verify_sources(run)
    versions = run["runtime"]
    absent = [package for package, release in versions.items() if release is None]
    for package in versions.keys() - {*absent, "ingestion"}:
        try:
            import_module(package)
        except (ImportError, OSError) as error:
            raise RuntimeError(f"Cannot import {package} ({type(error).__name__})") from error
    checks = {}
    target = None
    backend = run["approval"]["rules"]["target"].get("backend", "mongodb")
    if backend != "mongodb":
        driver = "duckdb" if backend == "duckdb" else "psycopg"
        if driver not in absent:
            target = _WRITERS[backend].inspect_target(run)
            checks["metadata"] = "connected"
    elif "pymongo" not in absent:
        mongo._check_bson()
        mongo._check_metadata(run["connection"])
        target = mongo.inspect_target(run["approval"]["rules"]["target"], run["connection"])
        checks.update(bson="passed", metadata="connected")
    if "rdkit" in versions and "rdkit" not in absent:
        stereo = source._molecule_fields("C[C@H](O)F")
        if (source._molecule_fields("OCC")["SMILES"] != "CCO" or stereo["is_flat"]
                or stereo["SMILES"] == stereo["flat_smiles"]
                or "13" not in source._molecule_fields("[13CH3]CO")["flat_smiles"]):
            raise RuntimeError("RDKit canonical, stereo or isotope self-check failed")
        checks["rdkit"] = "passed"
    checks["sources"] = checked
    return {"run_id": run["run_id"], "dependencies": versions, "missing": absent,
            "files": len(run["approval"]["inputs"]), "target": target, "checks": checks}


def _source_state(state, resource=RESOURCE):
    states = [resources[resource] for scope in state.get("sources", {}).values()
              if resource in (resources := scope.get("resources", {}))]
    if len(states) > 1:
        raise RuntimeError("Multiple DLT source cursors were found")
    return states[0] if states else {}


def preview(run_dir, *, limit=3):
    """Apply the approved conversion to the first few source records without opening a sink."""
    if type(limit) is not int or not 1 <= limit <= 3:
        raise ValueError("Preview supports 1 to 3 source records")
    run = _read_run(run_dir)
    approval, settings = run["approval"], run["settings"]
    reader_options = {name: settings[name] for name in ("csv_max_field_chars", "csv_max_record_chars", "parquet_batch_rows")}
    bindings = [{**binding, **reader_options} for binding in approval["inputs"]]
    if "repair" in run:
        bindings = [
            {**binding, "selection": str(Path(run["directory"]) / f"repair-{binding['unit']}.jsonl"), "locators": True}
            for binding in bindings if run["repair"]["counts"][binding["unit"]]
        ]
    with closing(source.records(bindings, approval["rules"], functions=source.python_functions(approval))) as rows:
        return [{key: value for key, value in item.items() if key != "after"} for item in islice(rows, limit)]


def _resource_rows(run, state, limit, functions, pool, *, rejected_before=0, ordered=False,
                   convert_workers=None, parquet_batch_rows=None, timings=None):
    approval, settings = run["approval"], run["settings"]
    cursor = state.get("cursor", {"unit": 0})
    unit = cursor["unit"]
    binding = {**approval["inputs"][unit], **settings, "locators": True}
    if parquet_batch_rows is not None:
        binding["parquet_batch_rows"] = parquet_batch_rows
    selection = run.get("repair")
    if selection:
        binding["selection"] = str(Path(run["directory"]) / f"repair-{unit}.jsonl")
    expected = binding["expected_rows"]
    if selection:
        expected = selection["counts"][unit]
    if selection and not expected:
        state["cursor"] = {"unit": unit + 1}
        return
    prior = cursor.get("selection_count" if selection else "record", 0)
    at_end = expected is not None and limit >= expected - prior
    # Reading through EOF at the declared end also checks the Full report's row count.
    take = None if at_end else limit
    parallel_limit = min(limit, expected - prior if expected is not None else limit)
    workers = convert_workers or settings["convert_workers"] or settings["workers"]
    if parallel_limit < 1024:
        workers = 1
    if timings is not None:
        timings["actual_convert_workers"] = workers if pool is not None else 1
    seen = state.get("rows_extracted", 0)
    source_id = sink.source_metadata(run, unit)["source_id"]
    submission = f"{run['run_id']}:{unit}"
    is_mongo = approval["rules"]["target"].get("backend", "mongodb") == "mongodb"
    from bson import BSON
    from bson.errors import InvalidDocument
    wide = mongo.int64_paths(approval["rules"]) if is_mongo else ()
    encode = BSON.encode
    encoding_errors = (InvalidDocument, ValueError, TypeError, OverflowError)
    overhead = len(binding["path"].encode()) + 512
    first_by_id = {}
    package_bytes = 0
    canonical_path, raw_molecule = sink.molecule_comparison(approval["rules"])
    page, count, page_bytes = [], 0, 0
    with closing(source.records([binding], approval["rules"], cursor=cursor, functions=functions,
                                workers=workers, pool=pool if workers > 1 else None, limit=take,
                                timings=timings)) as reader:
        for item in reader:
            if expected is not None and prior + count >= expected:
                raise ValueError(f"Source has records beyond its confirmed row count: {binding['path']}")
            after = item.pop("after")
            size = 0
            payload = None
            if "encoded_document" in item:
                linked_size = (len(item["encoded_document"])
                               + len(encode({"submission_id":submission,"metadata_id":source_id})) - 5)
                if linked_size > settings["max_document_bytes"]:
                    item = {"position":item["position"],"error":"Encoded record size exceeds the approved limit"}
            elif "document" in item:
                try:
                    doc = item["document"]
                    if is_mongo and wide:
                        mongo.apply_int64_types(doc, wide)
                    payload = encode(item)
                    linked_size = (len(payload) - len(encode({"position":item["position"]})) - 10
                                   + len(encode({"submission_id":submission,"metadata_id":source_id})) - 5)
                    if linked_size > settings["max_document_bytes"]:
                        raise ValueError("Encoded record size exceeds the approved limit")
                except encoding_errors as error:
                    item = {"position":item["position"],"error":str(error)[:1000]}
                    payload = None
            payload = payload if payload is not None else encode(item)
            size = len(payload) + overhead
            has_document = "document" in item or "encoded_document" in item
            if size > settings["batch_bytes"] and has_document:
                item = {"position":item["position"],"error":"Document does not fit the batch byte budget"}
                payload, has_document = encode(item), False
                size = len(payload) + overhead
            if "error" in item and approval["rules"]["on_invalid"] == "stop":
                state["source_error"] = {**item, "source_file": binding["path"]}
                break
            if size > settings["batch_bytes"]:
                raise ValueError("Source position and error exceed the batch byte budget")
            # Other DLT jobs may commit first. Encode the input winner once per package.
            # Ordered targets already resolve duplicates inside the existing batch writer.
            if has_document and not ordered:
                encoded = "encoded_document" in item
                doc_id = item["encoded_id"] if encoded else item["document"]["_id"]
                molecule = item["encoded_molecule"] if encoded else sink.molecule_at(item["document"],canonical_path) if canonical_path else None
                first = first_by_id.get(doc_id)
                if first is None:
                    first_by_id[doc_id] = item["position"], molecule
                else:
                    first_pos, retained = first
                    if canonical_path and not sink.equal_molecule_values(retained,molecule,raw=raw_molecule):
                        break
                    item = {"position":item["position"],"duplicate_id":doc_id,"first_position":first_pos}
                    payload = encode(item)
                    size = len(payload) + overhead
                    if size > settings["batch_bytes"]:
                        break
            count += 1
            if selection:
                after["selection_count"] = prior + count
            state.update(cursor=after, rows_extracted=seen + count)
            page.append({"ordinal": seen + count, "size": size, "entry": payload})
            page_bytes += size
            package_bytes += size
            if timings is not None:
                timings["bytes"] += size
            if len(page) >= min(settings["buffer_rows"],4096) or page_bytes >= 4*1024**2:
                yield page
                page, page_bytes = [], 0
            if "error" in item:
                rejected_before += 1
                if rejected_before > settings["max_rejected"]:
                    break
            if ordered and package_bytes >= 16 * 1024**2 and prior + count != expected:
                break
        else:
            if at_end or count < limit:
                if expected is not None and prior + count != expected:
                    raise ValueError(f"Unexpected input count for {binding['path']}")
                state["cursor"] = {"unit": unit + 1}
    source._verify_input(binding)
    if page:
        yield page


def _batch_receipts(run, *, start_at=1, before=None):
    directory = Path(run["directory"]) / "batches"
    previous_end = 0
    for path in sorted(directory.glob("*.json")):
        ordinal = int(path.stem)
        if ordinal < start_at:
            continue
        if before is not None and ordinal >= before:
            break
        receipt = json.loads(path.read_text(encoding="utf-8"))
        if receipt["run_id"] != run["run_id"] or receipt["batch_id"] != ordinal:
            raise ValueError(f"Unexpected local receipt identity: {path.name}")
        start = receipt["batch_id"]
        if run["version"] == "1.1.5" and start != previous_end + 1:
            raise ValueError(f"Missing v115 batch receipt before {path.name}")
        if start <= previous_end or type(receipt["rows"]) is not int or receipt["rows"] < 1:
            raise ValueError(f"Overlapping or invalid local receipt: {path.name}")
        if "counts" in receipt:
            counts = receipt["counts"]
            if (counts["read"] != receipt["rows"] or any(type(counts[k]) is not int or counts[k] < 0 for k in sink.COUNTS)
                    or counts["read"] != sum(counts[k] for k in sink.COUNTS if k != "read")):
                raise ValueError(f"Local receipt count disagrees with its row interval: {path.name}")
        previous_end = start if run["version"] == "1.1.5" else start + receipt["rows"] - 1
        yield receipt


def _local_result(run, state=None, *, example_keys=None, outstanding=None):
    directory = Path(run["directory"])
    if state is None:
        state = json.loads((directory / "status.json").read_text(encoding="utf-8"))
    totals, pending, units = dict.fromkeys(sink.COUNTS, 0), [], {}
    event_counts = dict.fromkeys(EVENT_KINDS, 0)
    event_samples = {kind: [] for kind in EVENT_KINDS}
    settled = state["status"] in {"completed", "completed_with_rejections", "paused_limit"}
    next_ordinal = 1
    for receipt in _batch_receipts(run):
        start = next_ordinal if run["version"] == "1.1.5" else receipt["batch_id"]
        if settled and (start != next_ordinal or "counts" not in receipt):
            raise ValueError(f"Missing or unconfirmed local receipt at ordinal {next_ordinal}")
        next_ordinal = start + receipt["rows"]
        for kind, count, rows in _receipt_event_groups(run, receipt):
            event_counts[kind] += count
            if outstanding is not None and kind in {"skipped", "rejected"}:
                for event in rows:
                    pos = event["position"]
                    key = pos["partition_id"], pos["record"]
                    if key in outstanding:
                        raise ValueError(f"Repeated unsuccessful source position: {key}")
                    outstanding[key] = event
                    if len(event_samples[kind]) < EVENT_EXAMPLES:
                        event_samples[kind].append(event)
            else:
                event_samples[kind].extend(islice(rows, EVENT_EXAMPLES - len(event_samples[kind])))
        if "counts" in receipt:
            if example_keys is not None:
                example_keys.extend(receipt.get("example_keys", ())[:2-len(example_keys)])
            per_source = units.setdefault(receipt["unit"], dict.fromkeys(sink.COUNTS, 0))
            for kind in totals:
                totals[kind] += receipt["counts"][kind]
                per_source[kind] += receipt["counts"][kind]
        else:
            pending.append({k: receipt[k] for k in ("batch_id", "submission_id", "rows", "first", "last")})
    # DLT records extracted rows. Batch receipts distinguish unattempted writes from unknown outcomes.
    state_path = directory / "dlt" / PIPELINE / "state.json"
    try:
        resource = "document_batches" if run["version"] == "1.1.5" else RESOURCE
        dlt_state = _source_state(json.loads(state_path.read_text(encoding="utf-8")), resource)
        dlt_state_available = True
    except FileNotFoundError:
        dlt_state, dlt_state_available = {}, False
    confirmation = sum(item["rows"] for item in pending)
    extracted = dlt_state.get("rows_extracted", 0)
    if settled and (not dlt_state_available or next_ordinal - 1 != extracted):
        raise ValueError("Settled receipts do not cover the extracted input ordinals")
    expected = (run["repair"]["counts"] if "repair" in run else
                [binding["expected_rows"] for binding in run["approval"]["inputs"]])
    expected_total = sum(expected) if all(count is not None for count in expected) else None
    awaiting_load = max(0, extracted - totals["read"] - confirmation)
    cursor = {key: value for key, value in dlt_state.get("cursor", {}).items() if key != "cookie"}
    sources = []
    completed = state.get("completed_sources", 0)
    for unit, count in enumerate(expected):
        metadata = sink.source_metadata(run, unit)
        submission = sink.submission_metadata(run, unit, metadata)
        sources.append({**metadata, "submission_id": submission["submission_id"],
                        "probe_partition_id": submission["probe_partition_id"],
                        "expected_records": count, "started": unit < state.get("started_sources", 0) and ("repair" not in run or bool(count)),
                        "completed": unit < completed and ("repair" not in run or bool(count)),
                        "counts": units.get(unit, dict.fromkeys(sink.COUNTS, 0))})
    return {**({"repair": run["repair"]} if "repair" in run else {}), "run_id": run["run_id"], "version": run["version"], "dataset_id": run["dataset_id"],
            "plan_id": run["approval"]["confirmation_id"],
            "based_on_plan_id": run["approval"].get("based_on_plan_id"),
            "report_path": str(directory / "run_report.json"), "observation_id": run["observation_id"],
            "probe_report_path": run["approval"]["report_path"], "schema": run["approval"]["rules"],
            "totals": totals, "pending": pending, "execution": state.get("execution"),
            "source_error": dlt_state.get("source_error"),
            **{key: state[key] for key in ("recovery", "source_link", "legacy_mongo_sources", "load_io",
                                          "ownership_cleanup_error", "tuning", "active_package") if key in state},
            "confirmed_written": totals["inserted"] + totals["recovered_existing"],
            "awaiting_repair": totals["skipped"] + totals["rejected"],
            "all_rows_written": state["status"] == "completed" and expected_total == totals["inserted"] + totals["recovered_existing"]
                                and expected_total == extracted and not pending,
            "expected_records": expected_total,
            "unread_records": None if expected_total is None else max(0, expected_total - extracted),
            "rows_extracted": extracted, "source_cursor": cursor, "dlt_state_available": dlt_state_available,
            "awaiting_load_records": awaiting_load, "awaiting_confirmation_records": confirmation,
            "unresolved_records": awaiting_load + confirmation,
            "accounting_ok": totals["read"] == sum(totals[k] for k in totals if k != "read"),
            "sources": sources,
            "written_examples": state.get("written_examples", []),
            "written_examples_error": state.get("written_examples_error"),
            "event_counts": {kind: count for kind, count in event_counts.items() if count},
            "event_examples_per_kind": EVENT_EXAMPLES,
            "events": [event for kind in EVENT_KINDS for event in event_samples[kind]],
            **{k: state[k] for k in ("status", "stages", "active_seconds", "last_error", "errors")}}


_WRITE_TIMINGS = {"mongo_insert_confirm", "mongo_duplicate_lookup", "mongo_recovery_lookup",
                  "postgres_insert_confirm", "duckdb_write_commit"}
_RECEIPT_TIMINGS = {"local_pending_receipt", "local_final_receipt", "local_ownership_write", "local_ownership_lookup"}


@contextmanager
def _measure_load(current, lock, name, *, sample=None):
    stage = ("sink_write" if name in _WRITE_TIMINGS else
             "local_receipts" if name in _RECEIPT_TIMINGS else None)
    start = perf_counter()
    if sample is not None and stage is not None:
        with lock:
            group = sample["busy"].setdefault(stage, {"workers": 0, "started": 0.0})
            if group["workers"] == 0:
                group["started"] = perf_counter()
            group["workers"] += 1
    try:
        yield
    finally:
        seconds = perf_counter() - start
        with lock:
            item = current["load_io"].setdefault(name, {"calls": 0, "worker_seconds": 0.0})
            item["calls"] += 1
            item["worker_seconds"] += seconds
            if sample is not None and stage is not None:
                group["workers"] -= 1
                if group["workers"] == 0:
                    sample[stage] += perf_counter() - group["started"]


def _previous_written_ids(session, unit, number, wanted):
    """Match retry keys against the durable receipts of the same source submission."""
    matched = set()
    hash_ids = session["run"]["approval"]["rules"]["id"]["mode"] == "smiles"
    if hash_ids:
        wanted = {bytes.fromhex(key) for key in wanted}
    first = session["source_ordinals"][unit]
    boundary = number if session["ordered_load"] else session["package_start_ordinal"]
    covered = first
    with session["measure"]("local_ownership_lookup"), Path(session["ownership"].name).open("rb") as stream:
        for receipt in _batch_receipts(session["run"], start_at=first, before=number):
            counts = receipt.get("counts")
            if covered < boundary:
                if receipt["batch_id"] != covered or counts is None:
                    raise ValueError(f"Missing confirmed batch at ordinal {covered}")
                covered += receipt["rows"]
            if counts is None:
                # Unfinished parallel jobs in the current package have disjoint candidate IDs.
                continue
            count = counts["inserted"] + counts["recovered_existing"]
            if not count:
                continue
            if "ownership" not in receipt or receipt["unit"] != unit:
                raise ValueError("Missing local write ownership for an earlier batch")
            offset, length = receipt["ownership"]
            stream.seek(offset)
            payload = stream.read(length)
            if len(payload) != length or int.from_bytes(payload[:8], "big") != receipt["batch_id"]:
                raise ValueError("Local write ownership disagrees with its batch receipt")
            data = payload[8:]
            if hash_ids:
                if len(data) != count * 10:
                    raise ValueError("Local write ownership has the wrong number of keys")
                matched.update(wanted.intersection(data[i:i + 10] for i in range(0, len(data), 10)))
            else:
                ids = json.loads(data)
                if len(ids) != count:
                    raise ValueError("Local write ownership has the wrong number of keys")
                matched.update(wanted.intersection(ids))
            if matched == wanted:
                break
    if matched != wanted and covered != boundary:
        raise ValueError(f"Missing confirmed batch at ordinal {covered}")
    return {key.hex() for key in matched} if hash_ids else matched


def _commit_batch(session, batch, load_id, totals):
    run = session["run"]
    source._verify_input(run["approval"]["inputs"][batch["unit"]])
    number = batch["batch_id"]
    # Restart already has the original seek positions in the DLT job. Keep the
    # transient write intent compact. Permanent skipped/rejected events carry the locator.
    positions = [{k: v for k, v in entry["position"].items() if k != "csv_seek"} for entry in batch["entries"]]
    identity = {"load_id": load_id, "batch_id": number, "run_id": run["run_id"],
                "submission_id": f"{run['run_id']}:{batch['unit']}",
                "unit": batch["unit"], "first": positions[0], "last": positions[-1], "rows": len(positions)}
    path = Path(run["directory"]) / "batches" / f"{number:012d}.json"
    ownership = session.get("ownership")
    measure = session.get("measure", nullcontext)
    failures = []
    try:
        previous = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        previous = None
    if previous is not None:
        if any(previous[k] != v for k, v in identity.items()):
            raise ValueError("The local receipt refers to a different input batch")
        if "counts" in previous:
            return
        if previous["positions"] != positions:
            raise ValueError("The pending receipt has different record positions")
        failures = previous.get("failures", [])
        previous_ids = previous["previous_ids"]
    else:
        # A file can repeat an ID in later batches. If the process dies, ownership by
        # this file alone cannot tell an earlier duplicate from this batch's own insert.
        previous_ids = []
        if ownership is None:
            ids = list({entry["document"]["_id"] for entry in batch["entries"] if "document" in entry})
            if ids:
                with measure("prewrite_lookup"):
                    previous_ids = list(session["sink"].existing_in_submission(session, ids, identity["submission_id"]))
        with measure("local_pending_receipt"):
            _write_json(path, {**identity, "positions": positions, "previous_ids": previous_ids}, compact=True)
    known = (partial(_previous_written_ids, session, batch["unit"], number)
             if ownership is not None else set(previous_ids))
    written_ids = [] if ownership is not None else None
    try:
        with measure("duckdb_write_commit") if session["sink"] is duckdb_sink else nullcontext():
            counts, event_groups, example_keys = sink.write_batch(
                session["sink"], session, batch, recovering=previous is not None, previous_ids=known,
                example_limit=2 - len(session["example_keys"]), written_ids=written_ids,
            )
    except Exception as error:
        source_file = run["approval"]["inputs"][batch["unit"]]["path"]
        details = error.failures if isinstance(error, sink.WriteFailure) else [
            {"kind": "batch_error", "first": positions[0], "last": positions[-1], "reason": str(error)}]
        first_reason = None
        for detail in details:
            reason = detail["reason"]
            for key in ("target_uri", "metadata_uri", "postgres_dsn"):
                if key in run["connection"]:
                    reason = reason.replace(run["connection"][key], "<private connection string>")
            failure = {**detail, "reason": reason[:1000], "source_file": source_file, "batch_id": number,
                       "submission_id": identity["submission_id"]}
            if first_reason is None:
                first_reason = failure["reason"]
            if isinstance(error, sink.WriteFailure) and error.acknowledged is not None:
                failure["acknowledged_inserted_in_attempt"] = error.acknowledged
            if failure not in failures:
                failures.append(failure)
        _write_json(path, {**identity, "positions": positions, "previous_ids": previous_ids, "failures": failures}, compact=True)
        position = details[0].get("position")
        if position is not None:
            at = position.get("line_start", position.get("record"))
            raise ValueError(f"{source_file}:{at} (batch {number}): {first_reason}") from error
        first = positions[0].get("line_start", positions[0].get("record"))
        last = positions[-1].get("line_end", positions[-1].get("record"))
        if isinstance(error, ValueError):
            raise ValueError(f"{source_file}:{first}-{last} (batch {number}): {first_reason}") from error
        raise RuntimeError(f"{source_file}:{first}-{last} (batch {number}): {first_reason}") from error
    receipt = {**identity, "counts": counts, "failures": failures}
    if event_groups:
        receipt["event_groups"] = event_groups
    if example_keys:
        receipt["example_keys"] = example_keys
    if written_ids:
        if run["approval"]["rules"]["id"]["mode"] == "smiles":
            ids = bytes.fromhex("".join(written_ids))  # Ten bytes per canonical SMILES hash prefix.
        else:
            ids = json.dumps(written_ids, ensure_ascii=False, separators=(",", ":")).encode()
        payload = number.to_bytes(8, "big") + ids
        with measure("local_ownership_write"), session["ownership_lock"]:
            # A batch is confirmed locally only once its receipt points to these durable bytes.
            ownership.seek(0, os.SEEK_END)
            receipt["ownership"] = [ownership.tell(), len(payload)]
            ownership.write(payload)
            ownership.flush()
            os.fsync(ownership.fileno())
    with measure("local_final_receipt"):
        _write_json(path, receipt, compact=True)
    with session["report_lock"]:
        session["example_keys"].extend(example_keys[:2-len(session["example_keys"])])
        for kind in totals:
            totals[kind] += counts[kind]
        if totals["rejected"] > run["settings"]["max_rejected"]:
            raise ValueError("Rejected record limit reached; the receipt has been saved")


def execute(run_dir, *, max_records=None, progress=False):
    if max_records is not None and (type(max_records) is not int or max_records < 1):
        raise ValueError("The run limit must be a positive integer")
    directory = review._external_path(run_dir)
    with _locked(directory):
        run = _read_run(directory)
        status_path = directory / "status.json"
        current = json.loads(status_path.read_text(encoding="utf-8"))
        if "recovery" in current:
            current["recovery"]["exhausted"] = False
        backend = run["approval"]["rules"]["target"].get("backend", "mongodb")
        writer = _WRITERS[backend]
        retryable = getattr(writer, "retryable", None)
        ownership_file = _ownership_file(run)
        example_keys = []
        initial = _local_result(run, current, example_keys=example_keys)
        end_record = None if max_records is None else initial["totals"]["read"] + max_records
        consecutive_retries = 0

        def settled_progress():
            return (initial["totals"]["read"], current.get("completed_sources", 0),
                    current.get("acknowledged_source_links", 0))

        while True:
            checkpoint = settled_progress()
            try:
                report = _execute_attempt(
                    run, current, initial, example_keys, end_record=end_record,
                    max_records=max_records, progress=progress,
                )
                if (ownership_file
                        and report["status"] in {"completed", "completed_with_rejections"}
                        and report["unread_records"] == report["unresolved_records"] == 0
                        and report["accounting_ok"]):
                    try:
                        (directory / ownership_file).unlink(missing_ok=True)
                        _sync_directory(directory)
                    except OSError as error:
                        current["ownership_cleanup_error"] = str(error)
                    else:
                        current.pop("ownership_cleanup_error", None)
                    if "ownership_cleanup_error" in current or "ownership_cleanup_error" in report:
                        _write_json(status_path, current)
                        report = _local_result(run, current)
                        _write_report(report)
                return report
            except Exception as error:
                if retryable is None or not retryable(error):
                    raise
                example_keys = []
                initial = _local_result(run, current, example_keys=example_keys)
                if settled_progress() > checkpoint:
                    consecutive_retries = 0
                recovery = current.setdefault("recovery", {"retries": 0})
                if consecutive_retries == len(_MONGO_RETRY_DELAYS):
                    recovery.update(exhausted=True, waiting_seconds=0, last_failure=current["last_error"])
                    _write_json(status_path, current)
                    _write_report(_local_result(run, current))
                    raise
                delay = _MONGO_RETRY_DELAYS[consecutive_retries]
                consecutive_retries += 1
                recovery.update(retries=recovery["retries"] + 1, consecutive_retry=consecutive_retries,
                                exhausted=False, waiting_seconds=delay, last_failure=current["last_error"])
                current["status"] = "retry_wait"
                _write_json(status_path, current)
                if progress:
                    database_name = "MongoDB" if writer is mongo else "PostgreSQL"
                    print(f"{database_name} 暂时不可用，{delay} 秒后从原任务续跑"
                          f"（第 {consecutive_retries}/{len(_MONGO_RETRY_DELAYS)} 次）",
                          file=sys.stderr, flush=True)
                try:
                    sleep(delay)
                finally:
                    recovery["waiting_seconds"] = 0
                    current["status"] = "stopped_error"
                    _write_json(status_path, current)


def _execute_attempt(run, current, initial, example_keys, *, end_record, max_records, progress):
    directory = Path(run["directory"])
    marker = directory / ".started"
    state_path = directory / "dlt" / PIPELINE / "state.json"
    status_path = directory / "status.json"
    inputs = run["approval"]["inputs"]
    counts = run["repair"]["counts"] if "repair" in run else [b["expected_rows"] or 0 for b in inputs]
    large = max(counts, default=0) >= 8192
    workers = run["settings"]["workers"] if large and (max_records is None or max_records >= 8192) else 1
    with ExitStack() as resources:
        totals = dict(initial["totals"])
        stages = dict(current["stages"])
        prior_seconds = current["active_seconds"]
        started = perf_counter()
        extracted = initial["rows_extracted"]
        last_update = 0.0

        def show(name, *, force=False):
            nonlocal last_update
            if not progress:
                return
            now = perf_counter()
            if force or now - last_update >= 5:
                print(f"{name}  read={extracted:,}  inserted={totals['inserted']:,}  "
                      f"skipped={totals['skipped']:,}  rejected={totals['rejected']:,}  "
                      f"recovered={totals['recovered_existing']:,}", file=sys.stderr, flush=True)
                last_update = now

        def status(name, *, error=None):
            current.update(status=name, stages=stages, last_error=error,
                           active_seconds=prior_seconds + perf_counter() - started)
            _write_json(status_path, current)
            show(name, force=True)

        def stage(name, action):
            status(name)
            tick = perf_counter()
            try:
                action()
            finally:
                stages[name] = stages.get(name, 0.0) + perf_counter() - tick

        try:
            missing = [name for name, release in run["runtime"].items() if release is None]
            if missing:
                raise RuntimeError("Missing dependencies in the existing environment: " + ", ".join(missing))
            if not state_path.is_file() and (marker.exists() or totals["read"] or initial["pending"]):
                raise ValueError("The original DLT state is missing; this run cannot resume")
            if totals["rejected"] > run["settings"]["max_rejected"]:
                raise ValueError("The frozen rejected record limit has already been reached")
            if "runtime" in current:
                previous_runtime = current["runtime"]
                if previous_runtime["ingestion"] in {run["version"], __version__}:
                    previous_runtime = {**previous_runtime, "ingestion": __version__}
                if previous_runtime != run["runtime"]:
                    raise ValueError("The runtime of the original task changed")
            status("checking")
            _verify_sources(run)
            functions = source.python_functions(run["approval"])
            parallel_rows = min(max(counts, default=0), max_records or run["settings"]["package_rows"], run["settings"]["package_rows"])
            pool = None
            convert_workers = run["settings"]["convert_workers"] or run["settings"]["workers"]
            if parallel_rows >= 1024 and convert_workers > 1:
                pool = resources.enter_context(ProcessPoolExecutor(convert_workers, mp_context=get_context("spawn"),
                                             initializer=source._worker_init, initargs=({**run["approval"], "_worker_encoding":True},)))
            writer = _WRITERS[run["approval"]["rules"]["target"].get("backend", "mongodb")]
            inline_sources = writer is not duckdb_sink
            started_sources = [item for item in initial["sources"] if item["started"]]
            with writer.open_run(run, target_identity=current.get("target_identity") or run.get("repair", {}).get("target_identity"), settled_sources=started_sources) as session:
                ordered = writer is not mongo or session.get("ordered_load", False) or run["settings"]["workers"] == 1
                resources.enter_context(_dlt_settings(directory, workers, ordered=ordered, settings=run["settings"]))
                import dlt
                from dlt.common.destination.exceptions import DestinationTerminalException

                session.update(sink=writer, example_keys=example_keys, report_lock=Lock())
                current.setdefault("load_io", {})
                settings = run["settings"]
                can_parallelize = min(max(counts, default=0), settings["package_rows"]) >= 1024
                caps = {"package_rows": settings["package_rows"], "batch_rows": settings["batch_rows"],
                        "convert_workers": convert_workers if can_parallelize else 1}
                if any(binding["format"] == "parquet" for binding in inputs):
                    caps["parquet_batch_rows"] = settings["parquet_batch_rows"]
                profile = None
                if settings["adaptive_tuning"]:
                    limits = tuning.initial_limits(caps)
                    if not ordered:
                        # MongoDB uses package-wide input positions to choose which duplicate wins
                        # before independent loader jobs run. Keep its extraction package boundary.
                        limits["package_rows"] = caps["package_rows"]
                    profile = current.setdefault("tuning", {"limits": limits})
                active_plan = caps
                sample = None

                def measure(name):
                    return _measure_load(current, session["report_lock"], name, sample=sample)

                session["measure"] = measure
                ownership_file = _ownership_file(run)
                if (ownership_file
                        and (initial["source_cursor"].get("unit", 0) < len(inputs) or initial["unresolved_records"])):
                    session["ownership"] = resources.enter_context((directory / ownership_file).open("r+b"))
                    session["ownership_lock"] = Lock()
                    session["ordered_load"] = ordered
                    session["source_ordinals"] = list(accumulate(counts, initial=1))
                strategy = ("mongodb-bulk-insert" if writer is mongo else "duckdb-values"
                            if writer is duckdb_sink else "postgresql-" + session["postgres_write_mode"])
                current.update(target_identity=session["target_identity"], runtime=run["runtime"],
                               execution={"ingestion_version": __version__, "conversion_pool_workers":convert_workers if pool else 1,
                                          "normalize_workers":1 if ordered or workers == 1 else run["settings"]["normalize_workers"] or workers,
                                          "load_workers":1 if ordered or workers == 1 else run["settings"]["load_workers"] or workers,
                                          "transport":"arrow-bson-parquet", "parquet_compression":run["settings"]["parquet_compression"],
                                          "package_rows":run["settings"]["package_rows"], "buffer_rows":run["settings"]["buffer_rows"],
                                          "write_strategy": strategy, "batch_rows": run["settings"]["batch_rows"],
                                          "batch_bytes": run["settings"]["batch_bytes"],
                                          "adaptive_tuning": profile is not None})
                if writer is mongo:
                    # Only submissions started by the old writer can contain rows without metadata_id.
                    current.setdefault("legacy_mongo_sources",
                                       current.get("started_sources", 0) if run["version"] != __version__ else 0)
                if inline_sources:
                    session["source_ids"] = {}
                status("opening")
                writer.register_plan(session, sink.plan_metadata(run))
                opened_inline_sources = set()

                def start_source(unit):
                    if unit in opened_inline_sources or ("repair" in run and not counts[unit]):
                        return
                    source_record = sink.source_metadata(run, unit)
                    writer.register_submission(session, sink.submission_metadata(run, unit, source_record))
                    if inline_sources:
                        writer.register_source(session, source_record)
                        session["source_ids"][f"{run['run_id']}:{unit}"] = source_record["source_id"]
                        opened_inline_sources.add(unit)

                @dlt.resource(name=RESOURCE, columns={"entry": {"data_type": "binary"},
                                                       "ordinal": {"data_type": "bigint"}, "size": {"data_type": "bigint"}},
                              schema_contract={"tables": "evolve", "columns": "freeze", "data_type": "freeze"})
                def resource(limit):
                    nonlocal extracted
                    state = dlt.current.resource_state()
                    show("extract", force=True)
                    for rows in _resource_rows(
                        run, state, limit, functions, pool, rejected_before=totals["rejected"], ordered=ordered,
                        convert_workers=active_plan["convert_workers"], timings=sample,
                        parquet_batch_rows=active_plan.get("parquet_batch_rows"),
                    ):
                        extracted = state["rows_extracted"]
                        show("extract")
                        import pyarrow as pa
                        yield pa.Table.from_pylist(rows,schema=pa.schema([("ordinal",pa.int64()),("size",pa.int64()),("entry",pa.binary())]))

                def destination(items, table):
                    from bson import BSON
                    items=items.to_pylist()
                    for row in items:
                        entry = BSON(row["entry"]).decode()
                        if "encoded_document" in entry:
                            entry["document"] = BSON(entry.pop("encoded_document")).decode()
                            entry.pop("encoded_id")
                            entry.pop("encoded_molecule")
                        row["entry"] = entry
                    load_id = dlt.current.load_package_state()["load_id"]
                    # A DLT job owns its file and batch offset. Byte-limit splits are deterministic
                    # on replay. The source ordinal identifies the audit receipt in any load order.
                    start, size = 0, 0
                    for index in range(len(items) + 1):
                        if index == len(items) or (index > start and (
                            index - start >= active_plan["batch_rows"]
                            or size + items[index]["size"] > run["settings"]["batch_bytes"]
                            or items[index]["ordinal"] != items[index - 1]["ordinal"] + 1
                        )):
                            entries = [row["entry"] for row in items[start:index]]
                            unit = entries[0]["position"]["unit"]
                            batch = {"batch_id": items[start]["ordinal"], "unit": unit, "entries": entries}
                            try:
                                _commit_batch(session, batch, load_id, totals)
                            except ValueError as error:
                                raise DestinationTerminalException(str(error)) from error
                            show("load")
                            start, size = index, 0
                        if index < len(items):
                            size += items[index]["size"]

                # DLT derives the persisted destination type from the callable name.
                destination.__qualname__ = "execute.<locals>.destination"
                destination = dlt.destination(
                    destination, name="approved_rows", batch_size=run["settings"]["batch_rows"],
                    max_table_nesting=0, naming_convention="direct", loader_file_format="parquet",
                    max_parallel_load_jobs=1 if ordered else (run["settings"]["load_workers"] or workers),
                )
                pipeline = dlt.pipeline(pipeline_name=PIPELINE, destination=destination,
                                        pipelines_dir=str(directory / "dlt"), progress=None)
                def run_package(limit):
                    nonlocal active_plan, sample
                    replay = limit is None
                    start_rows = totals["read"]
                    source_unit = _source_state(pipeline.state).get("cursor", {}).get("unit", 0)
                    start_written = totals["inserted"] + totals["recovered_existing"]
                    if profile is not None:
                        if replay:
                            saved = current.get("active_package")
                            if saved is None:
                                raise ValueError("Missing frozen settings for the pending DLT package")
                            active_plan = saved
                        else:
                            active_plan = dict(profile["limits"])
                            current["active_package"] = active_plan
                        current["execution"]["effective_package"] = dict(active_plan)
                    sample = (dict.fromkeys(("read", "convert_wait", "sink_write", "local_receipts", "bytes"), 0)
                              if profile is not None and not replay else None)
                    if sample is not None:
                        sample["busy"] = {}
                    data = None if replay else resource(min(limit, active_plan["package_rows"]))
                    if "ownership" in session:
                        if data is not None:
                            current["package_start_ordinal"] = totals["read"] + 1
                        session["package_start_ordinal"] = current["package_start_ordinal"]
                    status("dlt")
                    before = pipeline.last_trace
                    package_started = perf_counter()
                    try:
                        pipeline.run(data)
                    except Exception as error:
                        failed_stage = getattr(error, "step", None)
                        if failed_stage in ("extract", "normalize", "load"):
                            current["status"] = failed_stage
                        raise
                    finally:
                        trace = pipeline.last_trace
                        if trace and trace is not before:
                            for step in trace.steps:
                                if step.step in ("extract", "normalize", "load") and step.finished_at:
                                    if step.step_exception and current["status"] == "dlt":
                                        current["status"] = step.step
                                    stages[step.step] = stages.get(step.step, 0.0) + (step.finished_at - step.started_at).total_seconds()
                    if profile is not None:
                        current.pop("active_package", None)
                    rows = totals["read"] - start_rows
                    if sample is not None and rows:
                        written = totals["inserted"] + totals["recovered_existing"] - start_written
                        measured = {key: round(sample[key], 6) for key in
                                    ("read", "convert_wait", "sink_write", "local_receipts")}
                        measured.update(rows=rows, seconds=round(perf_counter() - package_started, 6),
                                        accepted_share=round(written / rows, 4), bytes_per_row=round(sample["bytes"] / rows, 2),
                                        unit=source_unit, source_format=inputs[source_unit]["format"],
                                        first_ordinal=start_rows + 1,
                                        actual_convert_workers=sample.get("actual_convert_workers", 1))
                        previous_decision = profile.get("decision")
                        configured_rows = active_plan["package_rows"]
                        next_unit = _source_state(pipeline.state).get("cursor", {}).get("unit", 0)
                        full_package = rows >= configured_rows or next_unit == source_unit
                        tuning.observe(profile, caps, measured,
                                       comparable=limit >= configured_rows and full_package)
                        if profile.get("decision") is not previous_decision and progress:
                            change = profile["decision"]
                            print(f"调参 {change['action']}｜{change['reason']}｜"
                                  f"{change['knob']} {change['from']} → {change['to']}", file=sys.stderr, flush=True)
                    sample = None

                try:
                    marker.touch(mode=0o600)
                    _sync_directory(directory)
                    while True:
                        if pipeline.has_pending_data:
                            # Pending packages are loaded before their cursor advances to a new source.
                            if inline_sources:
                                for unit in range(current.get("completed_sources", 0), current.get("started_sources", 0)):
                                    start_source(unit)
                            run_package(None)
                        state = _source_state(pipeline.state)
                        if state.get("rows_extracted", 0) != totals["read"]:
                            raise RuntimeError("DLT extraction and local settlement counts differ")
                        invalid = state.get("source_error")
                        if invalid:
                            position = invalid["position"]
                            line = position.get("line_start", position["record"])
                            status("source_conversion")
                            raise ValueError(f"{invalid['source_file']}:{line}: {invalid['error']}")
                        cursor = state.get("cursor", {"unit": 0})
                        while current.get("completed_sources", 0) < cursor["unit"]:
                            unit = current.get("completed_sources", 0)
                            source_record = sink.source_metadata(run, unit)
                            submission = sink.submission_metadata(run, unit, source_record)
                            if "repair" not in run or counts[unit]:
                                options = {}
                                if writer is mongo:
                                    session["source_link"] = current.setdefault("source_link", {})
                                    options["backfill"] = unit < current["legacy_mongo_sources"]
                                try:
                                    stage("link_source", lambda: writer.link_source(session, source_record,
                                                                                     submission["submission_id"], **options))
                                finally:
                                    linked = session.pop("acknowledged_source_links", 0)
                                    if linked:
                                        current["acknowledged_source_links"] = current.get("acknowledged_source_links", 0) + linked
                            current["completed_sources"] = unit + 1
                            status("source_linked")
                        if cursor["unit"] >= len(run["approval"]["inputs"]):
                            status("completed_with_rejections" if totals["rejected"] else "completed")
                            break
                        remaining = None if end_record is None else end_record - totals["read"]
                        if remaining is not None and remaining <= 0:
                            status("paused_limit")
                            break
                        unit = cursor["unit"]
                        start_source(unit)
                        current["started_sources"] = max(current.get("started_sources", 0), unit + 1)
                        package_rows = run["settings"]["package_rows"]
                        run_package(package_rows if remaining is None else min(package_rows, remaining))
                finally:
                    pipeline.deactivate()
                # These reads use keys from settled receipts, including receipts recovered on resume.
                # A readback failure is diagnostic and cannot undo an acknowledged write.
                current.update(written_examples=[], written_examples_error=None)
                try:
                    current["written_examples"] = writer.read_examples(session, example_keys)
                    if len(current["written_examples"]) < len(example_keys):
                        current["written_examples_error"] = "Some confirmed rows were unavailable during target readback"
                except Exception as error:
                    current["written_examples_error"] = f"Target sample readback failed ({type(error).__name__})"
                _write_json(status_path, current)
        except BaseException as error:
            reason = str(error)
            for key in ("target_uri", "metadata_uri", "postgres_dsn"):
                if key in run["connection"]:
                    reason = reason.replace(run["connection"][key], "<private connection string>")
            failure = {"stage": current["status"], "type": type(error).__name__, "message": reason[:1200]}
            if current["status"] == "link_source" and "source_link" in current:
                failure["source_link"] = dict(current["source_link"])
            try:
                current["errors"].append(failure)
                status("stopped_error", error=failure)
                _write_report(_local_result(run, current))
            except Exception:
                pass  # The original failure remains the one returned to the caller.
            raise
        report = _local_result(run, current)
        _write_report(report)
        return report


def result(run_dir):
    return _local_result(_read_run(run_dir))


def _receipt_event_groups(run, receipt):
    unit = receipt["unit"]
    binding = run["approval"]["inputs"][unit]
    header = {key: receipt[key] for key in ("run_id", "batch_id", "submission_id")}
    header["source_file"] = binding["path"]
    location = {"unit": unit, "partition_id": binding["partition_id"]}

    def expand(group):
        for row in group["rows"]:
            event = {**header, **row, "kind": group["kind"], "reason": group["reason"]}
            for key in ("position", "first_position"):
                if key in row:
                    event[key] = {**location, **row[key]}
            yield event

    for failure in receipt.get("failures", ()):
        yield failure["kind"], 1, iter((failure,))
    if "counts" in receipt:
        for group in receipt.get("event_groups", ()):
            yield group["kind"], len(group["rows"]), expand(group)
    else:
        rows = ({**header, "kind": "unresolved", "position": position} for position in receipt["positions"])
        yield "unresolved", receipt["rows"], rows


def _iter_events(run, kind=None):
    for receipt in _batch_receipts(run):
        for category, _, rows in _receipt_event_groups(run, receipt):
            if kind is None or category == kind:
                yield from rows


def _remaining(original, applied):
    """Reconcile settled receipts with the small selections frozen for each repair."""
    outstanding = {}
    summary = _local_result(original, outstanding=outstanding)
    state = json.loads((Path(original["directory"]) / "status.json").read_text())
    identity = state.get("target_identity")
    if not identity:
        raise ValueError("No original target identity is available for reconciliation")
    complete = summary["status"] in {"completed", "completed_with_rejections"}

    def key(position):
        return position["partition_id"], position["record"]

    submitted = {}
    def include_result(result, failures):
        finished = result["status"] in {"completed", "completed_with_rejections"}
        if len(failures) != result["awaiting_repair"] or (finished and result["totals"]["read"] != result["expected_records"]):
            raise ValueError("Audit positions disagree with the settled input count")
        boundary = (0 if result["schema"]["target"].get("backend") == "postgresql"
                    else result.get("legacy_mongo_sources"))
        for index, unit in enumerate(result["sources"]):
            if unit["started"]:
                counts = unit["counts"]
                source_id = unit["source_id"]
                if unit["completed"] or (boundary is not None and index >= boundary):
                    allowed_sources = (source_id,)
                elif boundary is not None:
                    allowed_sources = (None, source_id)
                else:
                    allowed_sources = (None,)
                submitted[unit["submission_id"]] = (allowed_sources, counts["inserted"] + counts["recovered_existing"])

    def selections(run):
        for unit in range(len(run["approval"]["inputs"])):
            with (Path(run["directory"]) / f"repair-{unit}.jsonl").open(encoding="utf-8") as lines:
                for line in lines:
                    yield json.loads(line)

    include_result(summary, outstanding)
    if "repair" in original:
        for row in selections(original):
            pos = key(row["position"])
            if pos in outstanding and row.get("values"):
                outstanding[pos]["values"] = row["values"]
    ancestors = {original["run_id"]}
    for path in applied:
        child = _read_run(path, for_repair=True)
        with _locked(Path(child["directory"])):
            repair = child.get("repair", {})
            if repair.get("from_run_id") not in ancestors or child["run_id"] in ancestors:
                raise ValueError("Supply related repairs once, in parent-before-child order")
            if child["approval"]["inputs"] != original["approval"]["inputs"]:
                raise ValueError("Repair uses different frozen inputs")
            failed = {}
            done = _local_result(child, outstanding=failed)
            child_state = json.loads((Path(child["directory"]) / "status.json").read_text())
            if done["status"] not in {"completed", "completed_with_rejections"} or child_state.get("target_identity") != identity:
                raise ValueError("Repair must be fully settled against the same target")
            include_result(done, failed)
            seen = set()
            for row in selections(child):
                pos = key(row["position"])
                if pos in seen:
                    raise ValueError(f"Repeated position in repair selection: {pos}")
                seen.add(pos)
                if pos not in outstanding:
                    if pos not in failed:
                        raise ValueError(f"Overlapping successful repairs at {pos}; inspect both target writes")
                    continue
                if pos in failed:
                    outstanding[pos] = failed[pos]
                    if row.get("values"):
                        outstanding[pos]["values"] = row["values"]
                else:
                    del outstanding[pos]
            if len(seen) != done["expected_records"] or failed.keys() - seen:
                raise ValueError("Repair selection and receipt positions disagree")
            ancestors.add(child["run_id"])
    return outstanding, {"target_identity": identity, "submissions": submitted, "expected_records": summary["expected_records"],
                         "initially_written": summary["confirmed_written"], "settled_records": summary["totals"]["read"],
                         "unread_records": summary["unread_records"], "unresolved_records": summary["unresolved_records"],
                         "original_completed": complete}


def reconcile(run_dir, *, applied=(), outstanding_file=None):
    run = _read_run(run_dir, for_repair=True)
    with _locked(Path(run["directory"])):
        remaining, summary = _remaining(run, applied)
        submitted = summary["submissions"]
        backend = run["approval"]["rules"]["target"].get("backend", "mongodb")
        writer = _WRITERS[backend]
        options = {"read_only": True} if writer is not mongo else {}
        with writer.open_run(run, target_identity=summary["target_identity"], **options) as session:
            actual = writer.submission_counts(session, list(submitted))
        matched = {}
        mismatches = []
        for (sid, source_id), count in actual.items():
            allowed_sources, _ = submitted.get(sid, ((), 0))
            if source_id in allowed_sources:
                matched[sid] = matched.get(sid, 0) + count
            else:
                mismatches.append({"submission_id": sid, "metadata_id": source_id, "expected": 0, "actual": count})
        for sid, (allowed_sources, expected) in submitted.items():
            count = matched.get(sid, 0)
            if count != expected:
                mismatches.append({"submission_id": sid, "metadata_id": allowed_sources[-1],
                                   "expected": expected, "actual": count})
        if outstanding_file is not None:
            path = review._external_path(outstanding_file)
            with path.open("x", encoding="utf-8") as stream:
                for event in remaining.values():
                    stream.write(json.dumps(event, ensure_ascii=False) + "\n")
    written = summary["settled_records"] - len(remaining)
    return {"expected_records": summary["expected_records"], "initially_written": summary["initially_written"],
            "repaired": written - summary["initially_written"], "confirmed_written": written,
            "awaiting_repair": len(remaining), "target_rows": sum(actual.values()),
            "unread_records": summary["unread_records"], "unresolved_records": summary["unresolved_records"],
            "target_mismatches": mismatches, "all_rows_written": summary["original_completed"] and not remaining
                                and not mismatches and written == summary["expected_records"]}


def events(run_dir, *, kind=None, limit=20):
    if kind is not None and kind not in EVENT_KINDS:
        raise ValueError("Unknown event kind")
    if limit is not None and (type(limit) is not int or limit < 1):
        raise ValueError("Event limit must be positive")
    run = _read_run(run_dir)
    return list(islice(_iter_events(run, kind), limit))


def _write_report(summary):
    path = Path(summary["report_path"])
    _write_json(path, summary)
    return path


def export(run_dir):
    run = _read_run(run_dir)
    with _locked(Path(run["directory"])):
        return _write_report(_local_result(run))


def indexes(run_dir, *, apply=False):
    run = _read_run(run_dir)
    rules = run["approval"]["rules"]
    if rules["target"].get("backend", "mongodb") != "mongodb":
        raise ValueError("Manage relational indexes in the existing database")
    if not apply:
        return mongo.indexes(rules["target"], run["connection"], rules["indexes"])
    directory = Path(run["directory"])
    with _locked(directory):
        return mongo.indexes(rules["target"], run["connection"], rules["indexes"], apply=True)
