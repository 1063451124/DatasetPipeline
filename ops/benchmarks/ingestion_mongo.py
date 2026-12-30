"""Time one production worker against a disposable local MongoDB. No external URI or dataset."""

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter, sleep
from uuid import uuid4

from bson import BSON
from pymongo import MongoClient

from ingestion import Connection, Control, IngestionService, Target
from ingestion.models import DEFAULT_PACKAGE_ROWS
from schema_probe import run_probe
from .ingestion_read import TYPES, fixture


def measure(root, client, uri, rows, width, struct_width, fmt="parquet", *, package_rows=DEFAULT_PACKAGE_ROWS, mongo_write_rows=None):
    if fmt == "csv" and struct_width:
        raise ValueError("STRUCT fixture requires Parquet")
    fixture(root, rows, width, "csv" if fmt == "csv" else "parquet", struct_width)
    path = root / f"data.{fmt}"
    if fmt == "parq":
        (root / "data.parquet").rename(path)
    catalog = root / "metadata.duckdb"
    service = IngestionService(control=Control.local(catalog), work_root=root)
    started = perf_counter()
    report = run_probe(
        str(path),
        root / "reports",
        dataset_name="bench",
        catalog=str(catalog),
        mode="full",
        threads=2,
    )
    probe_seconds = perf_counter() - started
    name = "bench_" + uuid4().hex
    conn = Connection.direct(uri)
    draft = service.build_draft(service.inspect_probe(report), Target.mongo(name, fmt))
    draft.id_rule = {"mode": "source", "source": "key"}
    for field in draft.fields:
        field["type"] = TYPES[field["source"]]
        if field["source"] == "groups" and struct_width:
            field["type"] = "array<object>"
        if field["type"] == "float64":
            field["truncate_places"] = 8
    review = service.check_target(draft, connection=conn)
    plan = service.approve_plan(
        draft,
        connection=conn,
        review_id=review.review_id,
        reviewer="bench",
        request_id=uuid4().hex,
    )
    options = {"package_rows": package_rows}
    if mongo_write_rows is not None:
        options["mongo_write_rows"] = mongo_write_rows
    run = service.create_run(plan.plan_id, request_id=uuid4().hex, options=options)
    started = perf_counter()
    service.start_run(
        run.run_id,
        connection=conn,
        request_id=uuid4().hex,
        expected_revision=run.revision,
        max_records=None,
    )
    while True:
        state = service.get_run(run.run_id)
        elapsed = perf_counter() - started
        if state.status.value not in ("prepared", "running", "retry_wait"):
            break
        if elapsed > 300:
            raise TimeoutError(f"Worker still active in {name}")
        sleep(0.15)
    collection = client[name][fmt]
    if (
        state.status.value != "completed"
        or state.inserted != rows
        or collection.count_documents({}) != rows
    ):
        raise RuntimeError(f"Incomplete benchmark in {name}: {state.status.value} {state.reason_code}")
    digest = hashlib.sha256()
    for doc in collection.find({}, {"run_id": 0}).sort("_id"):
        digest.update(BSON.encode(doc))
    collection.drop()
    return dict(
        format=fmt,
        options=options,
        rows=rows,
        width=width,
        struct_width=struct_width,
        probe_seconds=probe_seconds,
        worker_seconds=elapsed,
        rows_per_s=rows / elapsed,
        sha256=digest.hexdigest(),
        stage_ns=dict(getattr(state, "stage_ns", ())),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True, help="Disposable mongod listening on 127.0.0.1")
    parser.add_argument("--format", choices=("csv", "parquet", "parq"), default="parquet")
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--width", type=int, default=32)
    parser.add_argument("--struct-width", type=int, default=0)
    parser.add_argument("--package-rows", type=int, default=DEFAULT_PACKAGE_ROWS)
    parser.add_argument("--mongo-write-rows", type=int)
    args = parser.parse_args()
    if args.package_rows < 1 or args.mongo_write_rows is not None and not 1 <= args.mongo_write_rows <= args.package_rows:
        parser.error("Expected 1 <= mongo-write-rows <= package-rows")
    if min(args.width, args.rows) < 1 or args.struct_width < 0 or not 1 <= args.port <= 65535:
        parser.error("Invalid dimensions or port")
    if args.format == "csv" and args.struct_width:
        parser.error("--struct-width requires --format parquet or parq")
    uri = f"mongodb://127.0.0.1:{args.port}/?directConnection=true"
    with TemporaryDirectory() as tmp, MongoClient(uri) as client:
        result = measure(
            Path(tmp), client, uri, args.rows, args.width, args.struct_width, args.format,
            package_rows=args.package_rows, mongo_write_rows=args.mongo_write_rows,
        )
        print(json.dumps(result))


if __name__ == "__main__":
    main()
