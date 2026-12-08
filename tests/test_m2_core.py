from dataclasses import replace

V5_SAMPLE = '{"report_schema_version": 5, "observation_id": "d617c43bced24682868a37ff4a933e45", "dataset_id": "sample", "source_refs": [], "source_files": [{"partition_id": "part-00001", "path": "/tmp/tmpbbwch8in/source.csv", "size_bytes": 16, "mtime_ns": 1796711287847143311, "content_identity": null, "parser": {"columns": ["value"], "delimiter": ",", "quote": "", "escape": "", "encoding": "utf-8", "sniff_dtypes": {"value": "BIGINT"}}}], "columns": ["value"], "partitions": [{"partition_id": "part-00001", "rows_profiled": 5, "stages_seconds": {"basic_profile": 0.049296, "numeric_profile": 0.008079}, "type_counts": {"value": {"integer": 5}}, "fields": {"value": {"text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "risk_counts": {}, "numeric": {"observed_numeric": 5, "exact_integer_digits_max": 1, "exact_fraction_digits_max": 0, "significant_digits_max": 1, "fraction_digits_max": 0, "unbounded_exponent_count": 0, "scientific_notation_count": 0, "numeric_min_approx": 1.0, "numeric_max_approx": 5.0, "integer_min128": 1, "integer_max128": 5, "int128_overflow_count": 0, "binary_zero_count": 0, "binary_one_count": 1, "other_integer_count": 4}, "nested": {"observed_cells": 0, "skipped_cells": 0, "limited": false, "path_types": {}, "array_count": 0, "array_empty_count": 0, "array_length_sum": 0, "arrays_with_integers": 0, "other_arrays": 0, "array_length_min": null, "array_length_max": null, "max_array_width": null}}}}], "fields": {"value": {"type_counts": {"integer": 5}, "risk_counts": {}, "text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "numeric": {"observed_numeric": 5, "scientific_notation_count": 0, "unbounded_exponent_count": 0, "int128_overflow_count": 0, "binary_zero_count": 0, "binary_one_count": 1, "other_integer_count": 4, "integer_min128": 1, "numeric_min_approx": 1.0, "integer_max128": 5, "numeric_max_approx": 5.0, "significant_digits_max": 1, "fraction_digits_max": 0, "exact_integer_digits_max": 1, "exact_fraction_digits_max": 0, "coverage": {"observed": 5, "measured": 5, "complete": true}, "integer_signed_bits": 8, "decimal_precision": 1, "decimal_scale": 0}, "nested": {"observed_cells": 0, "skipped_cells": 0, "array_count": 0, "array_empty_count": 0, "array_length_sum": 0, "arrays_with_integers": 0, "other_arrays": 0, "limited": false, "path_types": {}, "array_length_min": null, "array_length_max": null, "max_array_width": null, "array_length_mean": null, "scope": "bounded_structure_and_full_flat_integer_array_scan", "limits": {"max_cell_chars": 65536, "max_members_per_container": 128, "max_depth": 8, "max_distinct_paths": 4096}, "has_approximate_numeric_hint": false}, "evidence": [{"value": "1", "lexical_type": "integer", "original_length": 1, "truncated": false, "metric": 1, "partition_id": "part-00001", "reasons": ["exact_integer_digits_max"], "severity": "boundary"}, {"value": "1", "lexical_type": "integer", "original_length": 1, "truncated": false, "metric": 0, "partition_id": "part-00001", "reasons": ["exact_fraction_digits_max"], "severity": "boundary"}], "confirmed_null_count": 0, "suspected_null_count": 0, "non_null_count": 5, "text_length_avg": null, "mixed_lexical_types": false, "candidate": {"recommended_logical_type": "int8", "status": "candidate", "reason": null, "dominant_family": "number", "dominant_share": 1.0, "incompatible_count": 0}}}, "scan": {"mode": "full", "sample_percent": null, "inclusion_probability": 1.0, "rows_profiled": 5, "engine_version": "2.3.5", "duckdb_version": "2.0.1", "profile_model": "shared_tokens", "python_version": "3.12.16", "threads": 1, "sniff_rows": 20480, "evidence_max_chars": 512, "started_at": "2026-12-08T06:28:07.933279+00:00", "finished_at": "2026-12-08T06:28:08.007973+00:00", "attempt_seconds": 0.074297, "stages_seconds": {"sample_materialize": 0, "basic_profile": 0.049296, "numeric_profile": 0.008079}}}'
from hashlib import sha256

import pytest

from schema_probe.inference import merge_partitions
from schema_probe.models import (
    FieldObservation, NestedObservation, NumericEnvelope, PartitionSnapshot,
    PartitionSummary, ProbeReport, ScanInfo, SourceFile, validate_report,
)
from schema_probe.source import (
    compute_edge_sha256, compute_sha256, content_fingerprint, prepare_files,
    snapshot_fingerprint, verify_file_snapshots,
)


def field(counts, numeric=None, nested=None, risks=None):
    return FieldObservation(counts, risks or {}, numeric or NumericEnvelope(),
                            nested or NestedObservation(), [])


def merged(value):
    return merge_partitions([PartitionSummary("part-1", sum(value.type_counts.values()), {"x": value})])["x"]


def test_report_roundtrip_and_validation():
    import json

    data = json.loads(V5_SAMPLE)
    report = ProbeReport.from_dict(data)
    emitted = report.to_dict()
    assert emitted.pop("source_id") is None
    assert emitted == data
    assert validate_report(report) == []
    report.fields["value"].description = ""
    assert validate_report(report)


def test_fingerprints_and_source(tmp_path):
    path = tmp_path / "source.csv"
    path.write_text("x,y\n1,2\n3,4\n", encoding="utf-8")
    prepared = prepare_files([str(path)], sniff_rows=100, threads=1)
    partition = prepared.snapshots[0]
    assert prepared.columns == ("x", "y")
    assert compute_sha256(path) == sha256(path.read_bytes()).hexdigest()
    assert compute_edge_sha256(path) == sha256(path.read_bytes()).hexdigest()
    partition = replace(partition, content_identity=compute_sha256(path),
                        edge_sha256=compute_edge_sha256(path))
    assert content_fingerprint((partition,)) != snapshot_fingerprint((partition,))
    path.write_text("x,y\n1,2\n", encoding="utf-8")
    with pytest.raises(ValueError):
        verify_file_snapshots((partition,))


def test_dominance_conflict_and_no_dominance():
    result = merged(field({"text": 8, "boolean": 2}))
    assert (result.candidate.status, result.candidate.dominant_share) == ("candidate", 0.8)
    assert merged(field({"text": 7, "boolean": 3})).candidate.reason == "no_dominant_type"


def test_leading_zero_and_decimal_precision():
    number = NumericEnvelope(observed_numeric=5, exact_integer_digits_max=2, exact_fraction_digits_max=3, integer_min128=0, integer_max128=99)
    result = merged(field({"integer": 5}, number, risks={"leading_zero": 1}))
    assert result.candidate.recommended_logical_type == "string"
    result = merged(field({"decimal": 5}, number))
    assert result.candidate.recommended_logical_type == "decimal(5,3)"


def test_integer_overflow_and_array_width():
    number = NumericEnvelope(observed_numeric=5, exact_integer_digits_max=39,
                             exact_fraction_digits_max=0, int128_overflow_count=1)
    assert merged(field({"integer": 5}, number)).candidate.recommended_logical_type == "integer_text"
    nested = NestedObservation(max_array_width=129, arrays_with_integers=5)
    assert merged(field({"json_array": 5}, nested=nested)).candidate.recommended_logical_type == "array<integer_text>"


def test_text_dominant_scalar_and_json():
    obs = merged(field({"text": 8, "integer": 1, "boolean": 1}))
    assert obs.candidate.status == "candidate"
    assert obs.candidate.incompatible_count == 0
    assert obs.risk_counts["mixed_scalar_lexemes"] == 2
    obs = merged(field({"text": 8, "json_array": 1, "integer": 1}))
    assert obs.candidate.status == "conflict"
    assert obs.candidate.incompatible_count == 1
    assert obs.risk_counts["mixed_scalar_lexemes"] == 1


@pytest.mark.parametrize("kind,dtype", [
    ("float", "float64"), ("typed", "date"), ("map", "map<string,int32>"), ("json", "json")
])
def test_native_type_families(kind, dtype):
    value = field({kind: 5})
    value.native = {"logical_type": dtype}
    assert merged(value).candidate.recommended_logical_type == dtype


def test_boolean_heuristic():
    numeric = NumericEnvelope(observed_numeric=5, binary_zero_count=2, binary_one_count=3,
                              integer_min128=0, integer_max128=1,
                              exact_integer_digits_max=1, exact_fraction_digits_max=0)
    part = PartitionSummary("p", 5, {"is_valid": field({"integer": 5}, numeric)})
    assert merge_partitions([part])["is_valid"].candidate.recommended_logical_type == "boolean"
    part.fields["is_valid"].numeric.other_integer_count = 1
    assert merge_partitions([part])["is_valid"].candidate.recommended_logical_type == "int8"


def test_nested_path_types():
    nested = NestedObservation(path_types={"$": ["object"], "$/items": ["array"],
                                           "$/items/[]": ["object"],
                                           "$/items/[]/count": ["int8", "int16"]})
    result = merged(field({"json_object": 5}, nested=nested))
    assert result.candidate.recommended_logical_type == "object<items:array<object<count:int16>>>"


def test_boundary_evidence_selects_extremes():
    from schema_probe.models import EvidenceItem
    first = field({"text": 5})
    second = field({"text": 5})
    first.evidence = [EvidenceItem("long", "text", "p1", 4, False, ["text_length_max"], "boundary", 4)]
    second.evidence = [EvidenceItem("longer", "text", "p2", 6, False, ["text_length_max"], "boundary", 6)]
    result = merge_partitions([PartitionSummary("p1", 5, {"x": first}),
                               PartitionSummary("p2", 5, {"x": second})])["x"]
    assert len(result.evidence) == 1
    assert (result.evidence[0].partition_id, result.evidence[0].metric) == ("p2", 6)


def test_validation_detects_bad_metrics():
    import json
    report = ProbeReport.from_dict(json.loads(V5_SAMPLE))
    item = report.fields["value"]
    item.non_null_count += 1
    assert any("null counts" in error for error in validate_report(report))
    item.non_null_count -= 1
    item.numeric.coverage["measured"] -= 1
    assert any("coverage" in error for error in validate_report(report))
    item.numeric.coverage["measured"] += 1
    item.evidence[0].metric += 1
    assert any("boundary" in error for error in validate_report(report))


def test_sniff_dtypes(tmp_path):
    path = tmp_path / "input.csv"
    path.write_text("a,b\n1,hello\n2,world\n")
    prepared = prepare_files([str(path)], sniff_rows=100, threads=1)
    assert set(prepared.parsers[0].sniff_dtypes) == {"a", "b"}



def test_real_parquet_v5_roundtrip():
    import json
    data = json.loads(PARQUET_V5_SAMPLE)
    report = ProbeReport.from_dict(data)
    output = report.to_dict()
    assert output.pop("source_id") is None
    assert output == data
    assert validate_report(report) == []
    assert report.fields["score"].native is not None
    assert any(item.representation == "native_value_as_text"
               for item in report.fields["score"].evidence)

PARQUET_V5_SAMPLE = '{"report_schema_version": 5, "observation_id": "645fff20da6c4680a0c8cea9d7ccb4ea", "dataset_id": "sample", "source_refs": [], "source_files": [{"partition_id": "part-00001", "path": "/tmp/tmpucllp_q0/source.parquet", "size_bytes": 609, "mtime_ns": 1796711347324292971, "content_identity": null, "parser": {"format": "parquet", "columns": ["id", "score", "values"], "native_types": {"id": "BIGINT", "score": "DOUBLE", "values": "BIGINT[]"}}}], "columns": ["id", "score", "values"], "partitions": [{"partition_id": "part-00001", "rows_profiled": 5, "stages_seconds": {"basic_profile": 0.100323, "numeric_profile": 0.009551}, "type_counts": {"id": {"integer": 5}, "score": {"float": 5}, "values": {"json_array": 5}}, "fields": {"id": {"text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "risk_counts": {}, "numeric": {"observed_numeric": 5, "exact_integer_digits_max": 1, "exact_fraction_digits_max": 0, "significant_digits_max": 1, "fraction_digits_max": 0, "unbounded_exponent_count": 0, "scientific_notation_count": 0, "numeric_min_approx": 0.0, "numeric_max_approx": 4.0, "integer_min128": 0, "integer_max128": 4, "int128_overflow_count": 0, "binary_zero_count": 1, "binary_one_count": 1, "other_integer_count": 3}, "nested": {"observed_cells": 0, "skipped_cells": 0, "limited": false, "path_types": {}, "array_count": 0, "array_empty_count": 0, "array_length_sum": 0, "arrays_with_integers": 0, "other_arrays": 0, "array_length_min": null, "array_length_max": null, "max_array_width": null}, "native": {"type": "BIGINT", "kind": "integer", "logical_type": "int64", "minimum": null, "maximum": null}}, "score": {"text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "risk_counts": {}, "numeric": null, "nested": {"observed_cells": 0, "skipped_cells": 0, "limited": false, "path_types": {}, "array_count": 0, "array_empty_count": 0, "array_length_sum": 0, "arrays_with_integers": 0, "other_arrays": 0, "array_length_min": null, "array_length_max": null, "max_array_width": null}, "native": {"type": "DOUBLE", "kind": "float", "logical_type": "float64", "minimum": null, "maximum": null}}, "values": {"text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "risk_counts": {}, "numeric": null, "nested": {"observed_cells": 1, "skipped_cells": 0, "limited": false, "path_types": {"$": ["array"], "$/[]": ["int8"]}, "array_count": 5, "array_empty_count": 0, "array_length_sum": 10, "arrays_with_integers": 5, "other_arrays": 0, "array_length_min": 2, "array_length_max": 2, "max_array_width": 8}, "native": {"type": "BIGINT[]", "kind": "array", "logical_type": "array<int64>", "minimum": null, "maximum": null}}}}], "fields": {"id": {"type_counts": {"integer": 5}, "risk_counts": {}, "text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "numeric": {"observed_numeric": 5, "scientific_notation_count": 0, "unbounded_exponent_count": 0, "int128_overflow_count": 0, "binary_zero_count": 1, "binary_one_count": 1, "other_integer_count": 3, "integer_min128": 0, "numeric_min_approx": 0.0, "integer_max128": 4, "numeric_max_approx": 4.0, "significant_digits_max": 1, "fraction_digits_max": 0, "exact_integer_digits_max": 1, "exact_fraction_digits_max": 0, "coverage": {"observed": 5, "measured": 5, "complete": true}, "integer_signed_bits": 8, "decimal_precision": 1, "decimal_scale": 0}, "nested": {"observed_cells": 0, "skipped_cells": 0, "array_count": 0, "array_empty_count": 0, "array_length_sum": 0, "arrays_with_integers": 0, "other_arrays": 0, "limited": false, "path_types": {}, "array_length_min": null, "array_length_max": null, "max_array_width": null, "array_length_mean": null, "scope": "bounded_structure_and_full_flat_integer_array_scan", "limits": {"max_cell_chars": 65536, "max_members_per_container": 128, "max_depth": 8, "max_distinct_paths": 4096}, "has_approximate_numeric_hint": false}, "evidence": [{"value": "1", "lexical_type": "integer", "original_length": 1, "truncated": false, "metric": 1, "partition_id": "part-00001", "reasons": ["exact_integer_digits_max"], "severity": "boundary", "representation": "native_value_as_text"}, {"value": "0", "lexical_type": "integer", "original_length": 1, "truncated": false, "metric": 0, "partition_id": "part-00001", "reasons": ["exact_fraction_digits_max"], "severity": "boundary", "representation": "native_value_as_text"}, {"value": "0", "lexical_type": "integer", "original_length": 1, "truncated": false, "metric": 0, "partition_id": "part-00001", "reasons": ["native_min"], "severity": "boundary", "representation": "native_value_as_text"}, {"value": "4", "lexical_type": "integer", "original_length": 1, "truncated": false, "metric": 4, "partition_id": "part-00001", "reasons": ["native_max"], "severity": "boundary", "representation": "native_value_as_text"}], "native": {"type": "BIGINT", "kind": "integer", "logical_type": "int64", "minimum": 0, "maximum": 4}, "confirmed_null_count": 0, "suspected_null_count": 0, "non_null_count": 5, "text_length_avg": null, "mixed_lexical_types": false, "candidate": {"recommended_logical_type": "int8", "status": "candidate", "reason": null, "dominant_family": "number", "dominant_share": 1.0, "incompatible_count": 0}}, "score": {"type_counts": {"float": 5}, "risk_counts": {}, "text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "numeric": {"observed_numeric": 0, "scientific_notation_count": null, "unbounded_exponent_count": null, "int128_overflow_count": null, "binary_zero_count": null, "binary_one_count": null, "other_integer_count": null, "integer_min128": null, "numeric_min_approx": null, "integer_max128": null, "numeric_max_approx": null, "significant_digits_max": null, "fraction_digits_max": null, "exact_integer_digits_max": null, "exact_fraction_digits_max": null, "coverage": {"observed": 0, "measured": 0, "complete": false}, "integer_signed_bits": null, "decimal_precision": null, "decimal_scale": null}, "nested": {"observed_cells": 0, "skipped_cells": 0, "array_count": 0, "array_empty_count": 0, "array_length_sum": 0, "arrays_with_integers": 0, "other_arrays": 0, "limited": false, "path_types": {}, "array_length_min": null, "array_length_max": null, "max_array_width": null, "array_length_mean": null, "scope": "bounded_structure_and_full_flat_integer_array_scan", "limits": {"max_cell_chars": 65536, "max_members_per_container": 128, "max_depth": 8, "max_distinct_paths": 4096}, "has_approximate_numeric_hint": false}, "evidence": [{"value": "4.0", "lexical_type": "float", "original_length": 3, "truncated": false, "metric": 4.0, "partition_id": "part-00001", "reasons": ["native_max"], "severity": "boundary", "representation": "native_value_as_text"}, {"value": "0.0", "lexical_type": "float", "original_length": 3, "truncated": false, "metric": 0.0, "partition_id": "part-00001", "reasons": ["native_min"], "severity": "boundary", "representation": "native_value_as_text"}], "native": {"type": "DOUBLE", "kind": "float", "logical_type": "float64", "minimum": 0.0, "maximum": 4.0}, "confirmed_null_count": 0, "suspected_null_count": 0, "non_null_count": 5, "text_length_avg": null, "mixed_lexical_types": false, "candidate": {"recommended_logical_type": "float64", "status": "candidate", "reason": null, "dominant_family": "float", "dominant_share": 1.0, "incompatible_count": 0}}, "values": {"type_counts": {"json_array": 5}, "risk_counts": {}, "text_length_sum": 0, "text_length_min": null, "text_length_max": null, "bool_true_count": 0, "bool_false_count": 0, "numeric": {"observed_numeric": 0, "scientific_notation_count": null, "unbounded_exponent_count": null, "int128_overflow_count": null, "binary_zero_count": null, "binary_one_count": null, "other_integer_count": null, "integer_min128": null, "numeric_min_approx": null, "integer_max128": null, "numeric_max_approx": null, "significant_digits_max": null, "fraction_digits_max": null, "exact_integer_digits_max": null, "exact_fraction_digits_max": null, "coverage": {"observed": 0, "measured": 0, "complete": false}, "integer_signed_bits": null, "decimal_precision": null, "decimal_scale": null}, "nested": {"observed_cells": 1, "skipped_cells": 0, "array_count": 5, "array_empty_count": 0, "array_length_sum": 10, "arrays_with_integers": 5, "other_arrays": 0, "limited": false, "path_types": {"$": ["array"], "$/[]": ["int8"]}, "array_length_min": 2, "array_length_max": 2, "max_array_width": 8, "array_length_mean": 2.0, "scope": "bounded_structure_and_full_flat_integer_array_scan", "limits": {"max_cell_chars": 65536, "max_members_per_container": 128, "max_depth": 8, "max_distinct_paths": 4096}, "has_approximate_numeric_hint": false}, "evidence": [{"value": "[0,1]", "lexical_type": "json_array", "original_length": 5, "truncated": false, "metric": 2, "partition_id": "part-00001", "reasons": ["array_length_max"], "severity": "boundary", "representation": "native_value_as_text"}, {"value": "[0,1]", "lexical_type": "json_array", "original_length": 5, "truncated": false, "metric": 2, "partition_id": "part-00001", "reasons": ["array_length_min"], "severity": "boundary", "representation": "native_value_as_text"}, {"value": "[0,1]", "lexical_type": "json_array", "original_length": 5, "truncated": false, "metric": 8, "partition_id": "part-00001", "reasons": ["array_integer_width"], "severity": "boundary", "representation": "native_value_as_text"}], "native": {"type": "BIGINT[]", "kind": "array", "logical_type": "array<int64>", "minimum": null, "maximum": null}, "confirmed_null_count": 0, "suspected_null_count": 0, "non_null_count": 5, "text_length_avg": null, "mixed_lexical_types": false, "candidate": {"recommended_logical_type": "array<int8>", "status": "candidate", "reason": null, "dominant_family": "array", "dominant_share": 1.0, "incompatible_count": 0}}}, "scan": {"mode": "full", "sample_percent": null, "inclusion_probability": 1.0, "rows_profiled": 5, "engine_version": "2.3.5", "duckdb_version": "2.0.1", "profile_model": "shared_tokens", "python_version": "3.12.16", "threads": 1, "sniff_rows": 20480, "evidence_max_chars": 512, "started_at": "2026-12-08T06:29:07.356588+00:00", "finished_at": "2026-12-08T06:29:07.485086+00:00", "attempt_seconds": 0.127949, "stages_seconds": {"sample_materialize": 0, "basic_profile": 0.100323, "numeric_profile": 0.009551}, "source_format": "parquet"}}'


def test_native_extrema_are_merged_without_mutation():
    from schema_probe.models import EvidenceItem
    first = field({"float": 5})
    second = field({"float": 5})
    first.native = {"logical_type": "float64", "minimum": 1, "maximum": 3}
    second.native = {"logical_type": "float64", "minimum": -2, "maximum": 9}
    first.evidence = [EvidenceItem("1", "float", "p1", 1, False, ["native_min"], "boundary", 1)]
    second.evidence = [EvidenceItem("-2", "float", "p2", 2, False, ["native_min"], "boundary", -2),
                       EvidenceItem("9", "float", "p2", 1, False, ["native_max"], "boundary", 9)]
    result = merge_partitions([PartitionSummary("p1", 5, {"x": first}),
                               PartitionSummary("p2", 5, {"x": second})])["x"]
    assert result.native["minimum"] == -2
    assert result.native["maximum"] == 9
    assert first.native["minimum"] == 1


def test_nested_float_hint():
    nested = NestedObservation(path_types={"$": ["array"], "$/[]": ["decimal"]})
    result = merged(field({"json_array": 5}, nested=nested))
    assert result.candidate.recommended_logical_type == "array<float64>"
    assert result.nested.has_approximate_numeric_hint is True
    nested.path_types["$/[]"] = ["int8"]
    assert merged(field({"json_array": 5}, nested=nested)).nested.has_approximate_numeric_hint is False
