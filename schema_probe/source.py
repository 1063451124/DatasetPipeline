"""Resolve and inspect a set of CSV or Parquet partitions."""
import csv
import glob
import hashlib
import json
from pathlib import Path

from .models import ParserConfig, PartitionSnapshot, PreparedInputs


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


_SUPPORTED_SUFFIXES = frozenset({".csv", ".parquet", ".parq"})


def _normalize_selectors(selection: str | list[str]) -> list[str]:
    if isinstance(selection, str) and selection.strip():
        return [selection.strip()]
    if (
        isinstance(selection, list)
        and selection
        and all(isinstance(item, str) and item.strip() for item in selection)
    ):
        return [item.strip() for item in selection]
    raise ValueError("Expected a file, directory, glob or ordered list")


def _expand_selector(selector: str) -> list[Path]:
    source = Path(selector).expanduser()
    if source.is_dir():
        matched = sorted(
            p for p in source.iterdir()
            if p.is_file() and p.suffix.lower() in _SUPPORTED_SUFFIXES
        )
        if not matched:
            raise FileNotFoundError(f"No matching input files: {selector}")
        return matched
    if source.is_file():
        if source.suffix.lower() not in _SUPPORTED_SUFFIXES:
            raise ValueError("Expected CSV or Parquet files")
        return [source]
    matched = sorted(
        Path(p) for p in glob.glob(str(source), recursive=True) if Path(p).is_file()
    )
    if not matched:
        raise FileNotFoundError(f"No matching input files: {selector}")
    if any(p.suffix.lower() not in _SUPPORTED_SUFFIXES for p in matched):
        raise ValueError("Expected CSV or Parquet files")
    return matched


def resolve_files(selection: str | list[str]) -> list[str]:
    selectors = _normalize_selectors(selection)
    resolved_paths: list[str] = []
    seen_paths: set[str] = set()
    seen_identities: set[tuple[int, int]] = set()
    is_csv_flags: set[bool] = set()

    for selector in selectors:
        for path in _expand_selector(selector):
            resolved = path.resolve()
            resolved_str = str(resolved)
            stat = resolved.stat()
            identity = (stat.st_dev, stat.st_ino) if stat.st_ino else None
            if resolved_str in seen_paths or (identity is not None and identity in seen_identities):
                continue
            seen_paths.add(resolved_str)
            if identity is not None:
                seen_identities.add(identity)
            is_csv_flags.add(path.suffix.lower() == ".csv")
            resolved_paths.append(resolved_str)

    if len(is_csv_flags) != 1:
        raise ValueError("All partitions must have the same format")
    return resolved_paths


def compute_sha256(path: str | Path, progress=None) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        while chunk := stream.read(8 * 1024 * 1024):
            digest.update(chunk)
            if progress:
                progress(len(chunk))
    return digest.hexdigest()


def compute_edge_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        size = stream.seek(0, 2)
        stream.seek(0)
        digest.update(stream.read(65536))
        if size > 65536:
            stream.seek(max(65536, size - 65536))
            digest.update(stream.read(65536))
    return digest.hexdigest()


def _fingerprint(value: object) -> str:
    encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def content_fingerprint(partitions: tuple[PartitionSnapshot, ...]) -> str:
    if any(part.content_identity is None for part in partitions):
        raise ValueError("Every partition needs a content identity")
    return _fingerprint([(p.content_identity, p.size_bytes) for p in partitions])


def snapshot_fingerprint(partitions: tuple[PartitionSnapshot, ...]) -> str:
    if any(part.edge_sha256 is None for part in partitions):
        raise ValueError("Every partition needs an edge fingerprint")
    return _fingerprint([(p.path, p.size_bytes, p.mtime_ns, p.edge_sha256) for p in partitions])


def verify_file_snapshots(snapshots: tuple[PartitionSnapshot, ...]) -> None:
    for snapshot in snapshots:
        current = Path(snapshot.path).stat()
        if (current.st_size, current.st_mtime_ns) != (snapshot.size_bytes, snapshot.mtime_ns):
            raise ValueError(f"Source changed during inspection: {snapshot.path}")


def source_relation(path: str, parser: ParserConfig) -> str:
    filename = _literal(glob.escape(path))
    if parser.format == "parquet":
        return f"read_parquet({filename}, hive_partitioning=false)"
    columns = "{" + ", ".join(f"{_literal(name)}: 'VARCHAR'" for name in parser.columns) + "}"
    return (
        f"read_csv({filename}, auto_detect=false, header=true, columns={columns}, "
        f"delim={_literal(parser.delimiter)}, quote={_literal(parser.quote)}, "
        f"escape={_literal(parser.escape)}, skip=0, comment='', nullstr='', "
        "allow_quoted_nulls=false, buffer_size=8388608, "
        "strict_mode=true, ignore_errors=false, null_padding=false)"
    )


def source_id_key(column: str, parser: ParserConfig) -> str:
    if parser.format == "parquet":
        return column
    return f"CASE WHEN trim({column}) NOT IN ('', {_literal(chr(92) + 'N')}) THEN {column} END"


def _csv_parser(connection, path: str, sniff_rows: int) -> ParserConfig:
    result = connection.execute(
        f"SELECT * FROM sniff_csv({_literal(glob.escape(path))}, sample_size={sniff_rows}, header=true)"
    )
    detected = dict(zip((column[0] for column in result.description), result.fetchone()))
    if detected["SkipRows"]:
        raise ValueError(f"{path}: CSV header must be the first record")
    quote = detected["Quote"]
    escape = detected["Escape"]
    quote = "" if quote in (None, "(empty)", "\x00") else quote
    escape = "" if escape in (None, "(empty)", "\x00") else escape
    options = {"delimiter": detected["Delimiter"], "strict": True}
    if quote:
        options.update(quotechar=quote, doublequote=not escape or escape == quote)
        if escape and escape != quote:
            options["escapechar"] = escape
    else:
        options.update(quoting=csv.QUOTE_NONE)
        if escape:
            options["escapechar"] = escape
    with open(path, "rb") as stream:
        encoding = "utf-8-sig" if stream.read(3) == b"\xef\xbb\xbf" else "utf-8"
    with open(path, encoding=encoding, newline="") as stream:
        columns = next(csv.reader(stream, **options))
    if columns != [item["name"] for item in detected["Columns"]]:
        raise ValueError(f"{path}: detected CSV columns do not match header")
    return ParserConfig("csv", tuple(columns), detected["Delimiter"], quote, escape, encoding, {},
                        {item["name"]: item["type"] for item in detected["Columns"]})


def _parquet_parser(connection, path: str) -> ParserConfig:
    filename = _literal(glob.escape(path))
    described = connection.execute(f"DESCRIBE SELECT * FROM read_parquet({filename}, hive_partitioning=false)").fetchall()
    physical = connection.execute(f"SELECT name, num_children FROM parquet_schema({filename})").fetchall()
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
    if names != [row[0] for row in described]:
        raise ValueError(f"{path}: unsupported Parquet column names")
    return ParserConfig("parquet", tuple(names), "", "", "", "", {row[0]: row[1] for row in described})


def prepare_files(paths: list[str], *, sniff_rows: int, threads: int) -> PreparedInputs:
    import duckdb

    if not paths or type(sniff_rows) is not int or sniff_rows < 1:
        raise ValueError("Source files and positive sniff_rows are required")
    paths = resolve_files(paths)
    parsers, snapshots = [], []
    with duckdb.connect(config={"threads": threads}) as connection:
        connection.execute('SET enable_progress_bar = false')
        for index, path in enumerate(paths, 1):
            stat = Path(path).stat()
            snapshot = PartitionSnapshot(f"part-{index:05d}", path, stat.st_size, stat.st_mtime_ns)
            parser = _csv_parser(connection, path, sniff_rows) if path.lower().endswith(".csv") else _parquet_parser(connection, path)
            if not parser.columns or any(not name.strip() for name in parser.columns):
                raise ValueError(f"{path}: empty column names")
            if len({name.casefold() for name in parser.columns}) != len(parser.columns):
                raise ValueError(f"{path}: duplicate column names")
            if parsers and (parser.columns != parsers[0].columns or parser.native_types != parsers[0].native_types):
                raise ValueError(f"{path}: partition schema differs")
            verify_file_snapshots((snapshot,))
            parsers.append(parser)
            snapshots.append(snapshot)
    return PreparedInputs(parsers[0].columns, tuple(parsers), tuple(snapshots))
