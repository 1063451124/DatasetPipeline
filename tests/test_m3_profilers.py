import duckdb
import pytest

from schema_probe.id_check import check_duplicates
from schema_probe.profilers.csv import integer_array_widths
from schema_probe.source import prepare_files


def test_integer_array_overflow():
    connection = duckdb.connect()
    connection.execute("CREATE TABLE input_values (value VARCHAR)")
    connection.executemany("INSERT INTO input_values VALUES (?)", [
        ("[1, 170141183460469231731687303715884105728]",),
        ("[-170141183460469231731687303715884105729]",),
    ])
    assert integer_array_widths(connection, "input_values", "value") == (2, 129, "[1, 170141183460469231731687303715884105728]")


def test_id_check_across_partitions(tmp_path):
    paths = []
    for index, body in enumerate(("a,b\n1,x\n2,y\n", "a,b\n1,x\n1,z\n"), 1):
        path = tmp_path / f"part{index}.csv"
        path.write_text(body)
        paths.append(str(path))
    inputs = prepare_files(paths, sniff_rows=100, threads=1)
    result = check_duplicates(duckdb.connect(), inputs, [["a", "b"]])
    checks = {tuple(item["columns"]): item for item in result.checks}
    assert checks[("a",)]["duplicate_rows"] == 3
    assert checks[("a",)]["excess_rows"] == 2
    assert checks[("a", "b")]["duplicate_rows"] == 2
    assert checks[("a", "b")]["examples"][0]["first_part"] == "part-00001"
    assert checks[("a", "b")]["examples"][0]["last_part"] == "part-00002"
    with pytest.raises(ValueError):
        check_duplicates(duckdb.connect(), inputs, [["a"]], mode="sample")


def _report(part, parser, path):
    from schema_probe.inference import merge_partitions
    from schema_probe.models import ProbeReport, ScanInfo, SourceFile
    stat = path.stat()
    source = SourceFile(part.partition_id, str(path), stat.st_size, stat.st_mtime_ns, None, parser)
    return ProbeReport("obs", "dataset", [], [source], list(part.fields),
                       ScanInfo("full", part.rows_profiled, "3", duckdb.__version__),
                       [part], merge_partitions([part]))


def test_csv_end_to_end(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.csv import profile_csv_partition
    from schema_probe.source import source_relation
    path = tmp_path / "part.csv"
    path.write_text('n,arr\n1,"[1,2]"\n2,"[2,3]"\n3,"[4,5]"\n4,"[5,6]"\n5,"[6,7]"\n')
    prepared = prepare_files([str(path)], sniff_rows=100, threads=1)
    parser = prepared.parsers[0]
    part = profile_csv_partition(duckdb.connect(), source_relation(str(path), parser),
                                 list(prepared.columns), "part-00001")
    report = _report(part, {}, path)
    assert validate_report(report) == []


def test_parquet_end_to_end(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.parquet import profile_parquet_partition
    from schema_probe.source import source_relation
    path = tmp_path / "part.parquet"
    c = duckdb.connect()
    c.execute(f"""COPY (
       SELECT x::BIGINT AS n, (x * 1.25)::DOUBLE AS f,
              (x * 1.25)::DECIMAL(12,2) AS d, [x, x + 1] AS a,
              (x % 2 = 0) AS flag, ('v' || x::VARCHAR) AS t
       FROM range(1, 6) tbl(x)
    ) TO '{path}' (FORMAT PARQUET)""")
    prepared = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_parquet_partition(c, source_relation(str(path), prepared.parsers[0]),
                                     list(prepared.columns), "part-00001")
    report = _report(part, {}, path)
    assert validate_report(report) == []
    assert report.fields["n"].candidate.recommended_logical_type == "int8"
    assert report.fields["f"].candidate.recommended_logical_type == "float64"
    assert report.fields["d"].candidate.recommended_logical_type == "decimal(3,2)"
    assert report.fields["a"].candidate.recommended_logical_type == "array<int8>"
    assert report.fields["flag"].bool_true_count == 2
    assert report.fields["t"].candidate.recommended_logical_type == "string"


def test_csv_overflow_report(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.csv import profile_csv_partition
    from schema_probe.source import source_relation
    path = tmp_path / "arrays.csv"
    path.write_text('a\n"[1,170141183460469231731687303715884105728]"\n'
                    '"[-170141183460469231731687303715884105729]"\n'
                    '"[1]"\n"[2]"\n"[3]"\n')
    prepared = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_csv_partition(duckdb.connect(), source_relation(str(path), prepared.parsers[0]),
                                 list(prepared.columns), "part-00001")
    report = _report(part, {}, path)
    assert report.fields["a"].nested.max_array_width == 129
    assert report.fields["a"].candidate.recommended_logical_type == "array<integer_text>"
    assert validate_report(report) == []


def test_empty_and_null_parquet(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.parquet import profile_parquet_partition
    for name, query in (("empty", "SELECT NULL::BIGINT AS x WHERE FALSE"),
                        ("nulls", "SELECT NULL::BIGINT AS x FROM range(5)")):
        path = tmp_path / f"{name}.parquet"
        c = duckdb.connect()
        c.execute(f"COPY ({query}) TO '{path}' (FORMAT PARQUET)")
        prepared = prepare_files([str(path)], sniff_rows=100, threads=1)
        from schema_probe.source import source_relation
        part = profile_parquet_partition(c, source_relation(str(path), prepared.parsers[0]), ["x"], "part-00001")
        report = _report(part, {}, path)
        assert validate_report(report) == []
        assert report.fields["x"].confirmed_null_count == part.rows_profiled


def test_parquet_nan_inf_and_special_column(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.parquet import profile_parquet_partition
    from schema_probe.source import source_relation
    path = tmp_path / "special.parquet"
    c = duckdb.connect()
    c.execute(f'''COPY (SELECT v AS "a""b" FROM (VALUES
        (1.0::DOUBLE), ('NaN'::DOUBLE), ('Infinity'::DOUBLE),
        ('-Infinity'::DOUBLE), (NULL::DOUBLE)) t(v)) TO '{path}' (FORMAT PARQUET)''')
    prepared = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_parquet_partition(c, source_relation(str(path), prepared.parsers[0]), ['a"b'], "part-00001")
    report = _report(part, {}, path)
    assert report.fields['a"b'].risk_counts["nonfinite_float"] == 3
    assert validate_report(report) == []


def test_nested_and_long_text(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.csv import profile_csv_partition
    from schema_probe.profilers.nested import observe_json
    from schema_probe.source import source_relation
    nested = observe_json('{"a":' * 10 + '1' + '}' * 10)
    assert nested.limited
    path = tmp_path / "long.csv"
    path.write_text("x\n" + ("a" * 1000 + "\n") * 5)
    inputs = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_csv_partition(duckdb.connect(), source_relation(str(path), inputs.parsers[0]), ["x"], "part-00001", evidence_max_chars=100)
    report = _report(part, {}, path)
    assert validate_report(report) == []
    assert any(item.truncated and item.original_length == 1000 for item in report.fields["x"].evidence)


def test_parquet_nested_and_dates(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.parquet import profile_parquet_partition
    from schema_probe.source import source_relation
    path = tmp_path / "nested.parquet"
    c = duckdb.connect()
    c.execute(f"""COPY (SELECT date '2020-01-01' + x::INT AS d,
                      struct_pack(a := x, b := [x, x+1]) AS s
                      FROM range(5) tbl(x)) TO '{path}' (FORMAT PARQUET)""")
    inputs = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_parquet_partition(c, source_relation(str(path), inputs.parsers[0]),
                                     list(inputs.columns), "part-00001")
    report = _report(part, {}, path)
    assert validate_report(report) == []
    assert report.fields["s"].candidate.recommended_logical_type == "object<a:int64,b:array<int64>>"


def test_hugeint_min_native_array(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.parquet import profile_parquet_partition
    from schema_probe.source import source_relation
    path = tmp_path / "huge.parquet"
    c = duckdb.connect()
    c.execute(f"""COPY (SELECT [(-9223372036854775807::BIGINT - 1)] AS a
                        FROM range(5)) TO '{path}' (FORMAT PARQUET)""")
    inputs = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_parquet_partition(c, source_relation(str(path), inputs.parsers[0]), ["a"], "part-00001")
    report = _report(part, {}, path)
    assert report.fields["a"].nested.max_array_width == 64
    assert validate_report(report) == []


def test_empty_csv_and_special_column(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.csv import profile_csv_partition
    from schema_probe.source import source_relation
    path = tmp_path / "empty.csv"
    path.write_text('"a""b"\n')
    inputs = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_csv_partition(duckdb.connect(), source_relation(str(path), inputs.parsers[0]),
                                 ['a"b'], "part-00001")
    assert part.rows_profiled == 0
    assert validate_report(_report(part, {}, path)) == []


def test_integer_array_exact_int128_bounds():
    connection = duckdb.connect()
    connection.execute("CREATE TABLE vals (x VARCHAR)")
    connection.executemany("INSERT INTO vals VALUES (?)", [
        ("[-170141183460469231731687303715884105728]",),
        ("[170141183460469231731687303715884105727]",),
    ])
    count, width, witness = integer_array_widths(connection, "vals", "x")
    assert count == 2 and width == 128
    assert witness in {
        "[-170141183460469231731687303715884105728]",
        "[170141183460469231731687303715884105727]",
    }


def test_sample_csv_returns_consistent_counts(tmp_path):
    from schema_probe.profilers.csv import profile_csv_partition
    from schema_probe.source import source_relation
    path = tmp_path / "sample.csv"
    path.write_text("x\n" + "".join(f"{i}\n" for i in range(100)))
    inputs = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_csv_partition(duckdb.connect(), source_relation(str(path), inputs.parsers[0]),
                                 ["x"], "part-00001", sample_percent=50)
    assert 0 <= part.rows_profiled <= 100
    assert sum(part.fields["x"].type_counts.values()) == part.rows_profiled


def test_csv_numeric_lexical_observations(tmp_path):
    from schema_probe.models import validate_report
    from schema_probe.profilers.csv import profile_csv_partition
    from schema_probe.source import source_relation
    path = tmp_path / "numeric.csv"
    path.write_text("value,code\n1.25e-2,001\n1.234,002\n4,003\n5,004\n6,005\n")
    inputs = prepare_files([str(path)], sniff_rows=100, threads=1)
    part = profile_csv_partition(duckdb.connect(), source_relation(str(path), inputs.parsers[0]),
                                 list(inputs.columns), "part-00001")
    report = _report(part, {}, path)
    assert validate_report(report) == []
    assert report.fields["value"].numeric.scientific_notation_count == 1
    assert report.fields["value"].candidate.recommended_logical_type == "decimal(5,4)"
    assert report.fields["code"].candidate.recommended_logical_type == "string"
    assert report.fields["code"].risk_counts["leading_zero"] == 5


def test_nested_limits():
    import json
    from schema_probe.profilers.nested import observe_json
    result = observe_json(json.dumps({"k": list(range(200))}))
    assert result.limited
    assert result.observed_cells == 1
    oversized = observe_json('"' + 'x' * 65536 + '"')
    assert oversized.limited and oversized.skipped_cells == 1
