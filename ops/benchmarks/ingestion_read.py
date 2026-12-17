"""Synthetic 37-column stage timings. Run from the repository with python -m ops.benchmarks.ingestion_read."""

import argparse
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from statistics import median

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.readers import SourceReader, projection
from ingestion.transform import Transform
from ingestion.targets.bson_values import Projection

TYPES = {
    "key": "string",
    "smiles": "string",
    "comment": "string",
    **{f"int{i}": "int32" for i in range(12)},
    **{f"real{i}": "float64" for i in range(20)},
    "flags": "array<boolean>",
    "groups": "array<string>",
}


def fixture(root, n, width=32, fmt="both", struct_width=0):
    columns = {
        "key": [f"{i:012d}" for i in range(n)],
        "smiles": ["C[C@H](O)C(=O)O"] * n,
        "comment": [None if i % 5 == 0 else "data,测试" for i in range(n)],
        **{f"int{i}": [j % 211 - i for j in range(n)] for i in range(12)},
        **{f"real{i}": [(j % 333 - i) / 37 for j in range(n)] for i in range(20)},
        "flags": [[i % 2 for i in range(width)]] * n,
        "groups": [["A", "B", "C"]] * n,
    }
    if struct_width:
        columns["groups"] = [[{"a": i, "b": i * 1.123, "c": str(i)} for i in range(struct_width)]] * n
    if fmt != "csv":
        table = pa.table({**columns, "flags": pa.array(columns["flags"], type=pa.list_(pa.int8()))})
        pq.write_table(table, root / "data.parquet", row_group_size=8192)
    if fmt == "parquet":
        return
    for key in ("flags", "groups"):
        columns[key] = [json.dumps(columns[key][0], separators=(",", ":"))] * n
    with (root / "data.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(zip(*columns.values(), strict=True))


def spec(path, n):
    stat = path.stat()
    parser = dict(
        format=path.suffix[1:],
        encoding="utf-8-sig",
        columns=list(TYPES),
        quote='"',
        escape='"',
        delimiter=",",
    )
    return dict(
        path=str(path),
        parser=parser,
        partition_id="part-00001",
        expected_rows=n,
        size_bytes=stat.st_size,
        mtime_ns=stat.st_mtime_ns,
    )


def mapping(struct_width):
    fields = []
    for name, kind in TYPES.items():
        if name == "groups" and struct_width:
            kind = "array<object>"
        item = dict(source=name, path=[name], type=kind, write=True, nullable=True)
        if kind == "float64":
            item["truncate_places"] = 8
        fields.append(item)
    return dict(
        fields=fields,
        derived=[],
        policies={"null_tokens": ["", "\\N"]},
        target_identity={"backend": "mongodb"},
        id_rule={"mode": "source", "source": "key", "type": "string"},
    )


def measure(binding, batch_size, struct_width):
    rules = mapping(struct_width)
    convert = Transform(rules, {}, "1" * 32)
    encoder = Projection(rules, True)
    n = size = 0
    read = transform = prepare = 0.0
    with SourceReader.open(binding, projection=projection(rules)) as reader:
        while not reader.eof:
            start = perf_counter()
            rows = reader.read_batch(batch_size)
            t1 = perf_counter()
            docs = [convert(row) for row in rows]
            t2 = perf_counter()
            for doc in docs:
                result, length = encoder.prepare(doc, 8 << 20)
                if result.error:
                    raise result.error
                size += length
            read += t1 - start
            transform += t2 - t1
            prepare += perf_counter() - t2
            n += len(rows)
            del docs, rows
    assert n == binding["expected_rows"]
    return dict(
        rows=n,
        bytes=size,
        read=read,
        transform=transform,
        bson=prepare,
        rows_per_s=n / (read + transform + prepare),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=16384)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--batch", type=int, default=4096)
    parser.add_argument("--width", type=int, default=32, help="Elements per boolean array")
    parser.add_argument("--format", choices=("parquet", "csv", "both"), default="both")
    parser.add_argument("--struct-width", type=int, default=0, help="Replace string groups with N structs")
    args = parser.parse_args()
    if args.struct_width < 0:
        parser.error("struct-width cannot be negative")
    if min(args.width, args.rows, args.batch, args.repeat) < 1:
        parser.error("width, rows, batch and repeat must be positive")
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        fixture(root, args.rows, args.width, args.format, args.struct_width)
        for fmt in ("csv", "parquet") if args.format == "both" else [args.format]:
            binding = spec(root / ("data." + fmt), args.rows)
            samples = [measure(binding, args.batch, args.struct_width) for _ in range(args.repeat)]
            print(
                json.dumps(
                    dict(
                        format=fmt,
                        width=args.width,
                        struct_width=args.struct_width,
                        samples=samples,
                        medians={k: median(s[k] for s in samples) for k in samples[0]},
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    main()
