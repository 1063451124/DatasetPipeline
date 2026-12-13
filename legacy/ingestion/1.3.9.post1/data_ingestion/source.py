"""Read source records, apply approved field rules and keep positions for failed rows."""

import csv
import hashlib
import json
import math
import re
from ast import literal_eval
from reprlib import repr as short_repr
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN, localcontext
from itertools import chain, islice
from contextlib import nullcontext
from collections import deque
from pathlib import Path
from uuid import uuid4
from time import perf_counter

INT_RANGES = {"int8": (-128, 127), "uint8": (0, 255), "int16": (-32768, 32767),
              "uint16": (0, 65535), "int32": (-(2**31), 2**31 - 1), "int64": (-(2**63), 2**63 - 1)}
SCALAR_TYPES = frozenset(INT_RANGES) | {"string", "boolean", "float64"}
TYPES = SCALAR_TYPES | {f"array<{kind}>" for kind in SCALAR_TYPES | {"object"}} | {"datetime"}
MOLECULE_FIELDS = {"SMILES": "string", "flat_smiles": "string", "is_flat": "boolean"}
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?\Z")
INTEGER = re.compile(r"[+-]?[0-9]+\Z")
DATETIME_TEXT = re.compile(
    r"(?P<whole>[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.(?P<fraction>[0-9]{1,9}))?(?P<zone>Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])?\Z"
)
LIST_LITERAL_TOKENS = re.compile(r"""'(?:[^'\\\r\n]|\\.)*'|"(?:[^"\\\r\n]|\\.)*"|\b(?:True|False|None)\b""")
LIST_LITERAL_CONSTANTS = {"True": "true", "False": "false", "None": "null"}
SHA256_ID = re.compile(r"sha256:[0-9a-fA-F]{64}")
EDGE_BYTES = 64 * 1024
# The report's SQL trim removes Unicode space separators. Tabs and newlines are data.
SPACE_SEPARATORS = " \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u202f\u205f\u3000"


def target_types(backend):
    return TYPES if backend == "mongodb" else TYPES - {"datetime"}


def _edge_digest(path, size):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        digest.update(stream.read(EDGE_BYTES))
        if size > EDGE_BYTES:
            stream.seek(max(EDGE_BYTES, size - EDGE_BYTES))
            digest.update(stream.read(EDGE_BYTES))
    return digest.hexdigest()


def _verify_input(binding, *, check_content=False):
    path = Path(binding["path"])
    stat = path.stat()
    if (not path.is_file()
            or (stat.st_size, stat.st_mtime_ns) != (binding["size_bytes"], binding["mtime_ns"])):
        raise ValueError(f"Source changed since the Probe observation: {path}")
    identity = binding.get("content_identity")
    if check_content:
        if isinstance(identity, str) and SHA256_ID.fullmatch(identity):
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            if "sha256:" + digest.hexdigest() != identity.lower():
                raise ValueError(f"Source checksum differs from Probe: {path}")
        elif binding.get("edge_sha256") is not None:
            if _edge_digest(path, stat.st_size) != binding["edge_sha256"]:
                raise ValueError(f"Source boundary bytes changed since confirmation: {path}")
        elif binding["format"] == "csv":
            raise ValueError(f"Source content check is missing; confirm the plan again: {path}")
        _verify_input(binding)
    return path


def _csv_reader(lines, parser):
    delim, quote, escape = (parser[k] for k in ("delimiter", "quote", "escape"))
    if (not isinstance(delim, str) or len(delim) != 1
            or not all(isinstance(x, str) and len(x) <= 1 for x in (quote, escape))
            or parser.get("encoding") not in ("utf-8", "utf-8-sig")):
        raise ValueError("Unsupported Probe CSV dialect or encoding")
    if not quote:
        return csv.reader(lines, delimiter=delim, quoting=csv.QUOTE_NONE, strict=True)
    if not escape or escape == quote:
        return csv.reader(lines, delimiter=delim, quotechar=quote, doublequote=escape == quote, strict=True)

    # DuckDB treats an escape outside quotes literally. Python csv also interprets it
    # outside quotes, so protect those characters before delegating record parsing.
    def protect_unquoted():
        quoted, field_start = False, True
        for line in lines:
            if escape not in line and quote not in line:
                if not quoted:
                    field_start = True
                yield line
                continue
            out = []
            i = 0
            while i < len(line):
                ch = line[i]
                if quoted and ch == escape:
                    out.append(line[i:i + 2])
                    i += 2
                    continue
                if ch == quote and (quoted or field_start):
                    quoted = not quoted
                elif ch == escape and not quoted:
                    out.append(escape)
                field_start = not quoted and ch in (delim, "\r", "\n")
                out.append(ch)
                i += 1
            yield "".join(out)

    return csv.reader(protect_unquoted(), delimiter=delim, quotechar=quote, escapechar=escape,
                      doublequote=False, strict=True)


def bind_inputs(report, overrides=None):
    overrides = {} if overrides is None else overrides
    files = report["source_files"]
    if not isinstance(overrides, dict) or overrides.keys() - {f["partition_id"] for f in files}:
        raise ValueError("Map actual input paths by Probe partition ID")
    bindings = []
    for unit, (observed, part) in enumerate(zip(files, report["partitions"], strict=True)):
        key = observed["partition_id"]
        if part["partition_id"] != key:
            raise ValueError(f"Probe row total belongs to another source: {key}")
        path = Path(overrides.get(key, observed["path"])).expanduser().resolve(strict=True)
        parser = observed["parser"]
        file_format = parser.get("format", "csv")
        suffixes = {"csv": {".csv"}, "parquet": {".parquet", ".parq"}}
        if path.suffix.lower() not in suffixes.get(file_format, ()):
            raise ValueError(f"Source extension does not match Probe format {file_format}: {path}")
        if parser.get("columns") != report["columns"]:
            raise ValueError(f"Source column order disagrees with Probe: {key}")
        binding = {"unit": unit, "partition_id": key, "path": str(path),
                   "observed_path": observed["path"], "format": file_format, "parser": parser,
                   "size_bytes": observed["size_bytes"], "mtime_ns": observed["mtime_ns"],
                   "content_identity": observed.get("content_identity"),
                   "expected_rows": part["rows_profiled"] if report["scan"]["mode"] == "full" else None}
        if (type(binding["size_bytes"]) is not int or binding["size_bytes"] < 0
                or type(binding["mtime_ns"]) is not int):
            raise ValueError(f"Invalid Probe file stat: {key}")
        identity = binding["content_identity"]
        if key in overrides and isinstance(identity, str) and SHA256_ID.fullmatch(identity):
            # A copied file may have a new timestamp. Its size and full checksum must match.
            binding["mtime_ns"] = path.stat().st_mtime_ns
        _verify_input(binding)
        if file_format == "csv":
            with path.open(encoding=parser["encoding"], newline="") as stream:
                if next(_csv_reader(stream, parser), None) != parser["columns"]:
                    raise ValueError(f"CSV header differs from Probe: {path}")
        else:
            import pyarrow.parquet as pq

            with pq.ParquetFile(path) as stream:
                if stream.schema_arrow.names != parser["columns"]:
                    raise ValueError(f"Parquet columns differ from Probe: {path}")
                if binding["expected_rows"] is not None and stream.metadata.num_rows != binding["expected_rows"]:
                    raise ValueError(f"Full Probe row count differs from the Parquet footer: {path}")
        if isinstance(identity, str) and SHA256_ID.fullmatch(identity):
            _verify_input(binding, check_content=True)
        else:
            binding["edge_sha256"] = _edge_digest(path, binding["size_bytes"])
            _verify_input(binding)
        bindings.append(binding)
    if len({binding["path"] for binding in bindings}) != len(bindings):
        raise ValueError("Each Probe partition must bind a distinct actual file")
    return bindings


def _csv_records(binding, cursor, *, stream=None):
    path = Path(binding["path"])
    parser = binding["parser"]
    columns = parser["columns"]
    count = cursor.get("record", 0)
    line_end = cursor.get("line_end", 0)
    with (path.open(encoding=parser["encoding"], newline="") if stream is None else nullcontext(stream)) as stream:
        if cursor.get("cookie") is not None:
            stream.seek(int(cursor["cookie"]))
        else:
            header = _csv_reader(iter(stream.readline, ""), parser)
            if next(header, None) != columns:
                raise ValueError(f"CSV header changed: {path}")
            line_end = header.line_num
        cookie = str(stream.tell())
        consumed = 0
        record_limit = binding.get("csv_max_record_chars", 8 * 1024**2)

        def lines():
            nonlocal consumed
            while True:
                text = stream.readline(record_limit - consumed + 1)
                if not text:
                    return
                consumed += len(text)
                if consumed > record_limit:
                    raise ValueError(f"CSV record exceeds {record_limit} characters at {path}:{line_end + 1}")
                yield text

        old_limit = csv.field_size_limit(binding.get("csv_max_field_chars", 1024**2))
        try:
            reader = _csv_reader(lines(), parser)
            previous_lines = 0
            while True:
                consumed = 0
                try:
                    values = next(reader)
                except StopIteration:
                    break
                except (csv.Error, UnicodeError) as error:
                    raise ValueError(f"CSV parse error at {path}:{line_end + 1}: {error}") from error
                before, cookie = cookie, str(stream.tell())
                start = line_end + 1
                line_end += reader.line_num - previous_lines
                previous_lines = reader.line_num
                if not values:
                    if len(columns) != 1:
                        continue
                    values = [""]  # A blank line is one empty value in a single-column CSV.
                count += 1
                position = {"record": count, "line_start": start, "line_end": line_end}
                if binding.get("locators"):
                    position["csv_seek"] = before
                after = {"unit": binding["unit"], "record": count, "line_end": line_end,
                         "cookie": cookie}
                if len(values) != len(columns):
                    yield None, position, after, "CSV column count differs from header"
                else:
                    yield dict(zip(columns, values)), position, after, None
        finally:
            csv.field_size_limit(old_limit)
    if binding["expected_rows"] is not None and count != binding["expected_rows"]:
        raise ValueError(f"Full Probe row count mismatch at {path}: expected {binding['expected_rows']}, read {count}")


def _parquet_batch_rows(block, datetime_columns):
    if datetime_columns:
        import pyarrow as pa

        for index, field in enumerate(block.schema):
            kind = field.type
            if field.name in datetime_columns and pa.types.is_timestamp(kind) and kind.unit == "ns":
                # Convert to BSON precision before Arrow materializes Python objects.
                # Integer floor division also gives the correct milliseconds before 1970.
                nanos = block.column(index).cast(pa.int64()).to_pylist()
                millis = [value // 1_000_000 if value is not None else None for value in nanos]
                converted = pa.array(millis, type=pa.timestamp("ms", tz="UTC" if kind.tz else None))
                block = block.set_column(index, field.with_type(converted.type), converted)
    return block.to_pylist()


def _parquet_records(binding, cursor):
    import pyarrow.parquet as pq

    with pq.ParquetFile(binding["path"]) as stream:
        if stream.schema_arrow.names != binding["parser"]["columns"]:
            raise ValueError(f"Parquet columns changed: {binding['path']}")
        first_group = cursor.get("row_group", 0)
        skip = cursor.get("row_in_group", 0)
        if (not 0 <= first_group <= stream.num_row_groups or skip < 0
                or (first_group == stream.num_row_groups and skip)):
            raise ValueError("Invalid Parquet cursor")
        prefix = sum(stream.metadata.row_group(i).num_rows for i in range(first_group))
        if prefix + skip != cursor.get("record", 0):
            raise ValueError("Parquet cursor does not match row-group counts")
        for group in range(first_group, stream.num_row_groups):
            size = stream.metadata.row_group(group).num_rows
            if skip > size:
                raise ValueError("Parquet cursor is beyond its row group")
            offset = 0
            for block in stream.iter_batches(batch_size=binding.get("parquet_batch_rows", 512), row_groups=[group]):
                for values in _parquet_batch_rows(block, binding.get("datetime_columns")):
                    offset += 1
                    if offset <= skip:
                        continue
                    position = {"record": prefix + offset, "row_group": group, "row_in_group": offset}
                    yield values, position, {"unit": binding["unit"], **position}, None
            prefix += size
            skip = 0
    if binding["expected_rows"] is not None and prefix != binding["expected_rows"]:
        raise ValueError(f"Full Probe row count mismatch at {binding['path']}")


def _molecule_fields(smiles):
    from rdkit import Chem, rdBase

    if not isinstance(smiles, str) or not smiles.strip():
        raise ValueError("Missing SMILES")
    with rdBase.BlockLogs():
        molecule = Chem.MolFromSmiles(smiles.strip())
    if molecule is None or not molecule.GetNumAtoms():
        raise ValueError("Invalid SMILES")
    canonical = Chem.MolToSmiles(molecule, canonical=True, isomericSmiles=True)
    Chem.RemoveStereochemistry(molecule)
    flat = Chem.MolToSmiles(molecule, canonical=True, isomericSmiles=True)
    return {"SMILES": canonical, "flat_smiles": flat, "is_flat": canonical == flat}


def _bool(value):
    if type(value) is bool or (type(value) is int and value in (0, 1)):
        return bool(value)
    if isinstance(value, str) and value.strip().lower() in ("0", "1", "true", "false"):
        return value.strip().lower() in ("1", "true")
    raise ValueError("Expected a boolean or 0/1")


def _convert(value, field, null_tokens):
    kind = field["type"]
    if value is None or isinstance(value, str) and value.strip(SPACE_SEPARATORS) in null_tokens:
        if not field["nullable"]:
            raise ValueError("Null is not allowed")
        return None
    if kind == "string":
        if not isinstance(value, str):
            raise ValueError("Expected a string")
        return value
    if kind == "boolean":
        return _bool(value)
    if kind == "datetime":
        if isinstance(value, str):
            match = DATETIME_TEXT.fullmatch(value.strip())
            if not match:
                raise ValueError("Expected an ISO datetime with date and time")
            fraction = (match["fraction"] or "").ljust(6, "0")[:6]
            zone = "+00:00" if match["zone"] == "Z" else match["zone"] or ""
            value = datetime.fromisoformat(f"{match['whole']}.{fraction}{zone}")
        if not isinstance(value, datetime):
            raise ValueError("Expected an ISO datetime with date and time")
        value = (value.replace(tzinfo=timezone.utc) if value.utcoffset() is None
                 else value.astimezone(timezone.utc))
        return value.replace(microsecond=value.microsecond // 1000 * 1000)
    if kind in INT_RANGES:
        if isinstance(value, str) and len(value.strip()) <= 64 and INTEGER.fullmatch(value.strip()):
            value = int(value)
        if type(value) is not int or not INT_RANGES[kind][0] <= value <= INT_RANGES[kind][1]:
            raise ValueError(f"Expected a whole number in the {kind} range {INT_RANGES[kind]}")
        return value
    if kind == "float64":
        text = str(value).strip()
        if len(text) > 1024 or not NUMBER.fullmatch(text):
            raise ValueError("Expected a finite number")
        number = Decimal(text)
        if number and number.adjusted() > 308:
            raise ValueError("Float overflow")
        places = field.get("truncate_places")
        if places is not None:
            with localcontext() as context:
                context.prec = 340
                number = number.quantize(Decimal(1).scaleb(-places), rounding=ROUND_DOWN)
        converted = float(number)
        if not math.isfinite(converted) or (places is None and number and not converted):
            raise ValueError("Number cannot be represented as float64")
        return converted
    return _array(value, kind, fast=True)


def _array(value, kind, *, fast=False):
    element = kind[6:-1]
    if isinstance(value, str):
        if fast and element == "boolean":
            import orjson
            try:
                parsed = orjson.loads(value)
            except orjson.JSONDecodeError:
                pass
            else:
                if isinstance(parsed, list):
                    if all(type(v) is bool for v in parsed):
                        return parsed
                    if all(type(v) is int and v in (0, 1) for v in parsed):
                        return list(map(bool, parsed))
        float_type = Decimal if element == "float64" else float
        try:
            value = json.loads(value, parse_float=float_type)
        except json.JSONDecodeError as original:
            text = value.strip()
            if not (text.startswith("[") and text.endswith("]")):
                raise ValueError("Expected JSON array text or a list with quoted elements") from original

            # Older CSVs store repr(list). Normalize individual literal tokens;
            # JSON still validates the complete structure and rejects expressions.
            def json_token(match):
                token = match[0]
                if token in LIST_LITERAL_CONSTANTS:
                    return LIST_LITERAL_CONSTANTS[token]
                return json.dumps(literal_eval(token), ensure_ascii=False)

            try:
                value = json.loads(LIST_LITERAL_TOKENS.sub(json_token, text), parse_float=float_type)
            except (SyntaxError, ValueError) as error:
                raise ValueError("Malformed array text") from error
    if not isinstance(value, list):
        raise ValueError("Expected an array")
    if element == "string" and all(isinstance(v, str) for v in value):
        return value
    if element in INT_RANGES:
        minimum, maximum = INT_RANGES[element]
        if all(type(v) is int and minimum <= v <= maximum for v in value):
            return value

    element_rule = {"type": element, "nullable": False}
    converted = []
    for index, item in enumerate(value):
        try:
            if element == "object":
                if isinstance(item, str):
                    item = json.loads(item)
                if not isinstance(item, dict):
                    raise ValueError("Expected an object")
                json.dumps(item, ensure_ascii=False, allow_nan=False)
            elif element == "boolean":
                item = _bool(item)
            else:
                item = _convert(item, element_rule, ())
        except (ValueError, TypeError, InvalidOperation, OverflowError, RecursionError) as error:
            raise ValueError(f"Array element [{index}]: {error}") from error
        converted.append(item)
    return converted


class _FieldError(ValueError):
    def __init__(self, field, value, reason):
        super().__init__(f"{field}: {reason}")
        self.field = field
        self.raw = value[:512] if isinstance(value, str) else short_repr(value)
        self.raw_truncated = isinstance(value, str) and len(value) > 512


def python_functions(approval):
    """Load the approved function snapshot once per run, before processing records."""
    python = approval.get("python")
    if python is None:
        return {}
    namespace = {"__name__": "ingestion_functions"}
    exec(compile(python["source"], python["filename"], "exec"), namespace)
    rules = approval["rules"]
    names = {item["function"] for item in [rules["id"], *rules["derived"]] if "function" in item}
    for name in names:
        if not callable(namespace.get(name)):
            raise ValueError(f"The approved Python file does not define callable {name}")
    return {name: namespace[name] for name in names}


def _molecule_value(name, values, cache):
    if name not in cache:
        try:
            cache[name] = _molecule_fields(values[name])
        except (ValueError, RuntimeError) as error:
            raise _FieldError(name, values[name], str(error)) from error
    return cache[name]


def _python_value(rule, label, values, nulls, functions):
    args = [values[name] for name in rule["inputs"]]
    args = [None if isinstance(value, str) and value.strip(SPACE_SEPARATORS) in nulls else value for value in args]
    name = rule["function"]
    try:
        return functions[name](*args)
    except Exception as error:
        raise _FieldError(label, None, f"Python {name}: {error}") from error


def make_document(values, rules, functions=None):
    identity = rules["id"]
    nulls = rules["null_tokens"]
    molecules = {}
    mode = identity["mode"]
    target_id_type = rules.get("target", {}).get("id_type")
    if mode == "smiles":
        canonical = _molecule_value(identity["source"], values, molecules)["SMILES"]
        row_id = hashlib.sha256(canonical.encode()).hexdigest()[:20]
    elif mode == "python":
        row_id = _python_value(identity, "_id", values, nulls, functions)
    elif mode == "generated":
        # The ID is part of the staged DLT record and survives replay of the same batch.
        row_id = uuid4().hex
    else:
        row_id = values[identity["source"]]
        if target_id_type == "integer" and isinstance(row_id, str):
            text = row_id.strip()
            if len(text) <= 64 and INTEGER.fullmatch(text) and text not in nulls:
                row_id = int(text)
    if ((target_id_type == "integer" and type(row_id) is not int)
            or (target_id_type == "string" and type(row_id) is not str)):
        raise _FieldError(identity.get("source", "_id"), row_id, f"Expected {target_id_type} for the target primary key")
    if not (type(row_id) is int and -(2**63) <= row_id < 2**63
            or type(row_id) is str and row_id.strip() and row_id.strip() not in nulls):
        raise _FieldError(identity.get("source", "_id"), row_id, "ID must be a nonempty string or a signed 64-bit integer")
    document = {"_id": row_id}
    for field in chain(rules.get("derived", ()), rules["fields"]):
        if not field.get("write", True):
            continue
        name = field["source"] if "source" in field else ".".join(field["path"])
        if "builtin" in field:
            raw = _molecule_value(name, values, molecules)[field["builtin"]]
        elif "function" in field:
            raw = _python_value(field, name, values, nulls, functions)
        else:
            raw = values[name]
        try:
            value = _convert(raw, field, nulls)
        except (ValueError, TypeError, InvalidOperation, OverflowError, RecursionError) as error:
            raise _FieldError(name, raw, str(error)) from error
        target = document
        for key in field["path"][:-1]:
            target = target.setdefault(key, {})
        target[field["path"][-1]] = value
    return document


def _convert_rows(rows, rules, functions):
    converted = []
    for values, position, after, error in rows:
        item = {"position": position, "after": after}
        if error is None:
            try:
                item["document"] = make_document(values, rules, functions)
            except _FieldError as invalid:
                error = str(invalid)
                item.update(field=invalid.field, raw=invalid.raw, raw_truncated=invalid.raw_truncated)
        if error is not None:
            item["error"] = error[:1000]
        converted.append(item)
    return converted


def _worker_init(approval):
    # Each child loads the approved Python snapshot once. No database clients cross this boundary.
    global _worker_rules, _worker_functions, _worker_encoding, _worker_wide, _worker_molecule_path
    _worker_rules = {**approval["rules"], "null_tokens": frozenset(approval["rules"]["null_tokens"])}
    _worker_functions = python_functions(approval)
    _worker_encoding = approval.get("_worker_encoding", False)
    from . import mongo, sink
    _worker_wide = mongo.int64_paths(_worker_rules) if _worker_rules["target"].get("backend", "mongodb") == "mongodb" else []
    _worker_molecule_path = sink.molecule_comparison(_worker_rules)[0]


def _worker_convert(rows):
    converted = _convert_rows(rows, _worker_rules, _worker_functions)
    if _worker_encoding:
        from bson import BSON
        from bson.errors import InvalidDocument
        from . import mongo, sink
        for item in converted:
            if "document" not in item:
                continue
            doc = item.pop("document")
            try:
                if _worker_wide:
                    mongo.apply_int64_types(doc, _worker_wide)
                payload = BSON.encode(doc)
            except (InvalidDocument, ValueError, TypeError, OverflowError) as error:
                item["error"] = str(error)[:1000]
            else:
                item.update(encoded_document=payload, encoded_id=doc["_id"],
                            encoded_molecule=sink.molecule_at(doc, _worker_molecule_path) if _worker_molecule_path else None)
    return converted



def _timed_reads(rows, timings):
    while True:
        start = perf_counter()
        try:
            row = next(rows)
        except StopIteration:
            timings["read"] += perf_counter() - start
            return
        timings["read"] += perf_counter() - start
        yield row


def records(bindings, rules, *, cursor=None, functions=None, pool=None, workers=1, limit=None, timings=None):
    cursor = cursor or {"unit": bindings[0]["unit"] if bindings else 0}
    rules = {**rules, "null_tokens": frozenset(rules["null_tokens"])}
    datetime_columns = {field["source"] for field in rules["fields"]
                        if field.get("write", True) and field.get("type") == "datetime"}
    for binding in bindings:
        unit = binding["unit"]
        if unit < cursor["unit"]:
            continue
        _verify_input(binding)
        if binding["format"] == "parquet" and datetime_columns:
            binding = {**binding, "datetime_columns": datetime_columns}
        start = cursor if unit == cursor["unit"] else {}
        read = _csv_records if binding["format"] == "csv" else _parquet_records
        if "selection" in binding:
            read = _selected_records
        raw = read(binding, start)
        try:
            rows = ((values, {"unit": unit, "partition_id": binding["partition_id"], **position}, after, error)
                    for values, position, after, error in raw)
            rows = islice(rows, limit)
            if pool is None:
                if timings is None:
                    for row in rows:
                        yield from _convert_rows([row], rules, functions)
                else:
                    for row in _timed_reads(rows, timings):
                        start_time = perf_counter()
                        converted = _convert_rows([row], rules, functions)
                        timings["convert_wait"] += perf_counter() - start_time
                        yield from converted
            else:
                # Bound both prefetched work and IPC payload. Consume in read order so that a
                # stopped conversion still has a precise restart point within a multiline CSV.
                def chunks():
                    chunk, size = [], 0
                    for row in rows:
                        values = row[0] or {}
                        size += sum(len(v) if isinstance(v, str) else 32 for v in values.values())
                        chunk.append(row)
                        if len(chunk) >= binding.get("conversion_block_rows",128) or size >= binding.get("conversion_block_bytes",256*1024):
                            yield chunk
                            chunk, size = [], 0
                    if chunk:
                        yield chunk

                blocks = chunks()
                if timings is not None:
                    blocks = _timed_reads(blocks, timings)
                pending = deque(pool.submit(_worker_convert, block) for block in islice(blocks, workers))
                try:
                    while pending:
                        start_time = perf_counter() if timings is not None else None
                        converted = pending.popleft().result()
                        if timings is not None:
                            timings["convert_wait"] += perf_counter() - start_time
                        yield from converted
                        block = next(blocks, None)
                        if block:
                            pending.append(pool.submit(_worker_convert, block))
                finally:
                    for future in pending:
                        future.cancel()
        finally:
            raw.close()
        _verify_input(binding)


def locate_legacy_events(events, bindings, line_limit):
    """v115 stored physical line ranges. Find only the selected starts, once per affected file."""
    partitions = {}
    for event in events:
        pos = event["position"]
        if "csv_seek" not in pos and "line_start" in pos:
            partitions.setdefault(pos["unit"], []).append(pos)
    for unit, positions in partitions.items():
        binding = bindings[unit]
        _verify_input(binding)
        with Path(binding["path"]).open(encoding=binding["parser"]["encoding"], newline="") as stream:
            line = 1
            for pos in sorted(positions, key=lambda item: item["line_start"]):
                while line < pos["line_start"]:
                    value = stream.readline(line_limit + 1)
                    if not value or len(value) > line_limit:
                        raise ValueError(f"Cannot locate legacy record at {pos}")
                    line += 1
                pos["csv_seek"] = str(stream.tell())
        _verify_input(binding)


def _selected_records(binding, cursor):
    # The repair file has one offset per selected input record. Opening a reader at
    # that offset uses the same dialect, encoding and size limits as the full run.
    if binding["format"] == "parquet":
        import pyarrow.parquet as pq
        with Path(binding["selection"]).open("rb") as selection, pq.ParquetFile(binding["path"]) as parquet:
            selection.seek(cursor.get("selection_offset", 0))
            group, start, block = None, 0, []
            for line in iter(selection.readline, b""):
                selected = json.loads(line)
                pos = selected["position"]
                offset = pos["row_in_group"] - 1
                if (group != pos["row_group"] or offset < start):
                    group, start, block = pos["row_group"], 0, []
                    batches = parquet.iter_batches(batch_size=binding.get("parquet_batch_rows", 512), row_groups=[group])
                while offset >= start + len(block):
                    start += len(block)
                    block = _parquet_batch_rows(next(batches), binding.get("datetime_columns"))
                values = {**block[offset - start], **selected.get("values", {})}
                yield values, pos, {"unit": binding["unit"], "record": pos["record"],
                                    "selection_offset": selection.tell()}, None
        return
    with Path(binding["selection"]).open("rb") as selection:
        selection.seek(cursor.get("selection_offset", 0))
        with Path(binding["path"]).open(encoding=binding["parser"]["encoding"], newline="") as stream:
            while line := selection.readline():
                selected = json.loads(line)
                pos = selected["position"]
                start = {"cookie": pos["csv_seek"], "record": pos["record"] - 1, "line_end": pos["line_start"] - 1}
                raw = _csv_records(binding, start, stream=stream)
                try:
                    row = next(raw, None)
                finally:
                    raw.close()
                if row is None:
                    raise ValueError(f"Repair position is beyond end of file: {pos}")
                values, actual, after, error = row
                if any(actual[k] != pos[k] for k in ("record", "line_start", "line_end", "csv_seek")):
                    raise ValueError(f"Repair position differs from the source: {pos}")
                edits = selected.get("values", {})
                if edits:
                    if values is None:
                        if edits.keys() != set(binding["parser"]["columns"]):
                            raise ValueError(f"Supply every source column for a malformed row at {pos}")
                        values, error = {}, None
                    if edits.keys() - set(binding["parser"]["columns"]):
                        raise ValueError(f"Unknown correction column at {pos}")
                    values.update(edits)
                after["selection_offset"] = selection.tell()
                yield values, actual, after, error
