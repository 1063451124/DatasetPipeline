"""Resolve inputs and preserve CSV tokens or Parquet native types."""
import csv
import glob
import json
import re
from pathlib import Path


CSV_BUFFER_BYTES = 8 * 1024**2  # Fits four lines at DuckDB's default 2,000,000-byte maximum.
SOURCE_SUFFIXES = {".csv", ".parquet", ".parq"}
NATIVE_SCALARS = {
    "tinyint": ("integer", "int8"), "smallint": ("integer", "int16"),
    "integer": ("integer", "int32"), "bigint": ("integer", "int64"), "hugeint": ("integer", "int128"),
    "utinyint": ("integer", "uint8"), "usmallint": ("integer", "uint16"),
    "uinteger": ("integer", "uint32"), "ubigint": ("integer", "uint64"), "uhugeint": ("integer", "uint128"),
    "float": ("float", "float32"), "double": ("float", "float64"),
    "varchar": ("text", "string"), "boolean": ("boolean", "boolean"),
    "blob": ("binary", "binary"),
}


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _file_literal(path: str) -> str:
    # DuckDB also interprets glob characters in single-file paths.
    return _literal(glob.escape(path))


def resolve_files(selection: str | list[str]) -> list[str]:
    if isinstance(selection, str) and selection.strip():
        source = Path(selection).expanduser()
        if source.is_dir():
            paths = sorted(p for p in source.iterdir() if p.is_file() and p.suffix.lower() in SOURCE_SUFFIXES)
        elif source.is_file():
            paths = [source]
        else:
            paths = sorted(Path(p) for p in glob.glob(str(source), recursive=True))
    elif isinstance(selection, list) and all(isinstance(p, str) and p.strip() for p in selection):
        paths = [Path(p).expanduser() for p in selection]
    else:
        raise ValueError("Select CSV or Parquet input using a file, directory, glob, or ordered list")
    if not paths:
        raise FileNotFoundError(f"No CSV or Parquet files matched: {selection}")
    for path in paths:
        if not path.is_file() or path.suffix.lower() not in SOURCE_SUFFIXES:
            raise ValueError(f"Expected an uncompressed CSV or Parquet file: {path}")
    if len({p.suffix.lower() == ".csv" for p in paths}) != 1:
        raise ValueError("Select one source format per run. Use separate CSV and Parquet scans.")
    return [str(p.resolve()) for p in paths]


def prepare_files(
    paths: list[str], *, sniff_rows: int, threads: int
) -> tuple[list[str], list[dict], list[dict]]:
    import duckdb

    if not paths or type(sniff_rows) is not int or sniff_rows < 1:
        raise ValueError("Source files and a positive sniff_rows value are required")
    parquet = Path(paths[0]).suffix.lower() in {".parquet", ".parq"}
    columns = None
    parsers = []
    snapshots = []
    with duckdb.connect(config={"threads": threads}) as connection:
        for index, path_string in enumerate(paths, 1):
            path = Path(path_string)
            before = path.stat()
            snapshot = {
                "partition_id": f"part-{index:05d}", "path": path_string,
                "size_bytes": before.st_size, "mtime_ns": before.st_mtime_ns,
                "content_identity": None,
            }
            if parquet:
                parser = {"format": "parquet"}
                try:
                    physical = connection.execute(
                        f"SELECT name, num_children FROM parquet_schema({_file_literal(path_string)})"
                    ).fetchall()
                    described = connection.execute(
                        f"DESCRIBE SELECT * FROM {source_relation(path_string, parser)}"
                    ).fetchall()
                except duckdb.Error as error:
                    raise ValueError(f"{path}: {error}") from error
                # Read top-level names before DuckDB's name deduplication.
                remaining, names = [], []
                for name, children in physical[1:]:
                    while remaining and remaining[-1] == 0:
                        remaining.pop()
                    if remaining:
                        remaining[-1] -= 1
                    else:
                        names.append(name)
                    if children:
                        remaining.append(children)
                if (not names or any(not name.strip() for name in names)
                        or len({name.casefold() for name in names}) != len(names)
                        or names != [row[0] for row in described]):
                    raise ValueError(f"{path}: invalid or unsupported Parquet column names")
                native_types = {row[0]: row[1] for row in described}
                if columns is None:
                    columns = names
                elif names != columns or native_types != parsers[0]["native_types"]:
                    raise ValueError(f"{path}: Parquet column order or native types differ from the first file")
                verify_file_snapshots([snapshot])
                snapshots.append(snapshot)
                parsers.append(parser | {"columns": names, "native_types": native_types})
                continue
            try:
                query = f"SELECT * FROM sniff_csv({_file_literal(path_string)}, sample_size={sniff_rows}, header=true)"
                result = connection.execute(query)
                detected = dict(zip((column[0] for column in result.description), result.fetchone()))
                if detected["SkipRows"]:
                    raise ValueError("CSV requires the header on the first record")
                delimiter = detected["Delimiter"]
                quote = detected["Quote"]
                escape = detected["Escape"]
                quote = "" if quote in (None, "(empty)", "\x00") else quote
                escape = "" if escape in (None, "(empty)", "\x00") else escape
                options = {"delimiter": delimiter, "strict": True}
                if quote:
                    options.update(quotechar=quote, doublequote=not escape or escape == quote)
                    if escape and escape != quote:
                        options["escapechar"] = escape
                else:
                    options.update(quoting=csv.QUOTE_NONE)
                    if escape:
                        options["escapechar"] = escape
                with path.open("rb") as stream:
                    encoding = "utf-8-sig" if stream.read(3) == b"\xef\xbb\xbf" else "utf-8"
                with path.open(encoding=encoding, newline="") as stream:
                    header = next(csv.reader(stream, **options))
                if not header or any(not name.strip() for name in header):
                    raise ValueError("CSV header contains an empty name")
                if len({name.casefold() for name in header}) != len(header):
                    raise ValueError("CSV header contains duplicate names")
                if header != [column["name"] for column in detected["Columns"]]:
                    raise ValueError("CSV header does not match the detected columns")
                if columns is None:
                    columns = header
                if header != columns:
                    raise ValueError("CSV header or column order differs from the first file")
            except (duckdb.Error, ValueError, StopIteration, csv.Error) as error:
                raise ValueError(f"{path}: {error}") from error

            verify_file_snapshots([snapshot])
            snapshots.append(snapshot)
            parsers.append({
                "columns": header, "delimiter": delimiter, "quote": quote,
                "escape": escape, "encoding": encoding,
                "sniff_dtypes": {column["name"]: column["type"] for column in detected["Columns"]},
            })
    return columns, parsers, snapshots


def source_relation(path: str, parser: dict) -> str:
    if parser.get("format") == "parquet":
        return f"read_parquet({_file_literal(path)}, hive_partitioning=false)"
    columns = "{" + ", ".join(f"{_literal(name)}: 'VARCHAR'" for name in parser["columns"]) + "}"
    return (
        f"read_csv({_file_literal(path)}, auto_detect=false, header=true, columns={columns}, "
        f"delim={_literal(parser['delimiter'])}, quote={_literal(parser['quote'])}, "
        f"escape={_literal(parser['escape'])}, skip=0, comment='', nullstr='', "
        f"allow_quoted_nulls=false, buffer_size={CSV_BUFFER_BYTES}, "
        "strict_mode=true, ignore_errors=false, null_padding=false)"
    )


def profile_source(relation: str, native_types: dict[str, str]) -> tuple[str, dict]:
    """Expose text tokens and optional logical declarations to the common profiler."""
    if not native_types:
        return relation, {}

    import duckdb

    declarations = {}
    projection = []
    for name, source_type in native_types.items():
        dtype = duckdb.sqltype(source_type)
        type_id = "json" if source_type == "JSON" else dtype.id
        kind = NATIVE_SCALARS.get(type_id, (type_id, None))[0]
        kind = {"list": "array", "struct": "object"}.get(kind, kind)
        fragments, pending = [], [dtype]
        while pending:
            item = pending.pop()
            if isinstance(item, str):
                fragments.append(item)
            elif item.id in ("list", "array"):
                fragments.append("array<")
                pending.extend((">", item.children[0][1]))
            elif item.id == "struct":
                fragments.append("object<")
                pending.append(">")
                for child_index, (key, child) in reversed(list(enumerate(item.children))):
                    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", key):
                        key = json.dumps(key, ensure_ascii=False)
                    pending.extend((child, ("," if child_index else "") + key + ":"))
            elif item.id == "map":
                fragments.append("map<")
                pending.extend((">", item.children[1][1], ",", item.children[0][1]))
            elif str(item) == "JSON":
                fragments.append("json")
            else:
                fragments.append(NATIVE_SCALARS.get(item.id, (None, str(item).lower()))[1])
        declarations[name] = {"type": source_type, "kind": kind, "logical_type": "".join(fragments)}
        column = '"' + name.replace('"', '""') + '"'
        token = column
        if kind in {"array", "object", "map"}:
            token = f"to_json({column})"
        elif source_type == "FLOAT":
            token = f"CAST({column} AS DOUBLE)"
        projection.append(f"CAST({token} AS VARCHAR) AS {column}")
    return f"(SELECT {', '.join(projection)} FROM {relation})", declarations


def source_id_key(column: str, parser: dict) -> str:
    if parser.get("format") == "parquet":
        return column
    marker = _literal(chr(92) + "N")
    return f"CASE WHEN trim({column}) NOT IN ('', {marker}) THEN {column} END"


def verify_file_snapshots(snapshots: list[dict]) -> None:
    for snapshot in snapshots:
        path = Path(snapshot["path"])
        current = path.stat()
        if (current.st_size, current.st_mtime_ns) != (snapshot["size_bytes"], snapshot["mtime_ns"]):
            raise ValueError(f"Source changed during or after inspection: {path}")
