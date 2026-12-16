"""Tests for generalized single- and multi-line selection resolution in schema_probe.source."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

import duckdb
import pytest

from schema_probe.runner import run_probe
from schema_probe.source import resolve_files


def _write_csv(path: Path, rows: list[tuple[int, str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["id,value", *(f"{row_id},{value}" for row_id, value in rows)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _write_parquet(path: Path, rows: list[tuple[int, str]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    escaped = str(path).replace("'", "''")
    values_sql = ", ".join(f"({row_id}, '{value}')" for row_id, value in rows)
    with duckdb.connect() as conn:
        conn.execute(
            f"COPY (SELECT * FROM (VALUES {values_sql}) AS t(id, value)) "
            f"TO '{escaped}' (FORMAT PARQUET)"
        )
    return path


def test_overlapping_multiline_globs_preserve_first_seen_order_and_deduplicate(tmp_path):
    co1 = _write_csv(tmp_path / "co1.csv", [(1, "a")])
    co2 = _write_csv(tmp_path / "co2.csv", [(2, "b")])
    cat = _write_csv(tmp_path / "cat.csv", [(3, "c")])

    resolved = resolve_files([f"  {tmp_path / 'co*.csv'}  ", str(tmp_path / "c*.csv")])
    assert resolved == [str(co1.resolve()), str(co2.resolve()), str(cat.resolve())]

    # Single string and single-element list produce identical results and reuse probe observations.
    catalog_path = str(tmp_path / "catalog.duckdb")
    first = run_probe(
        [str(tmp_path / "co*.csv")],
        tmp_path / "out1",
        dataset_name="overlap_test",
        catalog=catalog_path,
        mode="full",
    )
    second = run_probe(
        str(tmp_path / "co*.csv"),
        tmp_path / "out2",
        dataset_name="overlap_test",
        catalog=catalog_path,
        mode="full",
    )
    assert first["source_id"] is not None
    assert first["source_id"] == second["source_id"]
    assert second["reused"] is True


def test_deduplicates_relative_aliases_symlinks_and_hardlinks(tmp_path, monkeypatch):
    real = _write_csv(tmp_path / "real.csv", [(1, "x")])
    extra = _write_csv(tmp_path / "extra.csv", [(2, "y")])

    symlink_alias = tmp_path / "sym_real.csv"
    symlink_alias.symlink_to(real)

    hardlink_alias = tmp_path / "hard_real.csv"
    os.link(real, hardlink_alias)

    monkeypatch.chdir(tmp_path)
    resolved = resolve_files([
        "./real.csv",
        str(real),
        str(symlink_alias),
        str(hardlink_alias),
        str(extra),
    ])
    assert resolved == [str(real.resolve()), str(extra.resolve())]


def test_mixed_selectors_file_dir_and_recursive_parquet_glob(tmp_path):
    single_parq = _write_parquet(tmp_path / "explicit.parq", [(1, "p1")])
    dir_part_a = _write_parquet(tmp_path / "batch_dir" / "a.parquet", [(2, "p2")])
    dir_part_b = _write_parquet(tmp_path / "batch_dir" / "b.parq", [(3, "p3")])
    # Non-data file inside directory must be ignored by directory expansion.
    (tmp_path / "batch_dir" / "README.txt").write_text("ignore me", encoding="utf-8")
    # Nested files matched by recursive glob (including overlap with dir_part_a via nested/part-01.parquet).
    nested_1 = _write_parquet(tmp_path / "tree" / "lvl1" / "part-01.parquet", [(4, "p4")])
    nested_2 = _write_parquet(tmp_path / "tree" / "lvl1" / "lvl2" / "part-02.parquet", [(5, "p5")])
    overlap_part = _write_parquet(tmp_path / "batch_dir" / "part-00.parquet", [(6, "p6")])

    selection = [
        str(single_parq),
        str(tmp_path / "batch_dir"),
        str(tmp_path / "**" / "part-*.parquet"),
    ]
    resolved = resolve_files(selection)
    assert resolved == [
        str(single_parq.resolve()),
        str(dir_part_a.resolve()),
        str(dir_part_b.resolve()),
        str(overlap_part.resolve()),
        str(nested_2.resolve()),
        str(nested_1.resolve()),
    ]


def test_multiline_missing_or_empty_selector_fails_fast(tmp_path):
    _write_csv(tmp_path / "valid_1.csv", [(1, "ok")])
    empty_dir = tmp_path / "empty_dir"
    empty_dir.mkdir()
    (empty_dir / "notes.txt").write_text("not data", encoding="utf-8")

    with pytest.raises(FileNotFoundError, match="No matching input files"):
        resolve_files([
            str(tmp_path / "valid_*.csv"),
            str(tmp_path / "typo_nonexistent_*.csv"),
        ])

    with pytest.raises(FileNotFoundError, match="No matching input files"):
        resolve_files([
            str(tmp_path / "valid_*.csv"),
            str(empty_dir),
        ])


@pytest.mark.parametrize(
    "bad_selection",
    [
        "",
        "   \t  ",
        [],
        ["   "],
        [123],
        None,
        123,
        ("a.csv",),
    ],
)
def test_invalid_selection_types_and_empty_inputs_raise_value_error(bad_selection):
    with pytest.raises(ValueError, match="Expected a file, directory, glob or ordered list"):
        resolve_files(bad_selection)


def test_invalid_list_with_blank_or_non_string_element_raises_value_error(tmp_path):
    valid = _write_csv(tmp_path / "valid.csv", [(1, "a")])

    with pytest.raises(ValueError, match="Expected a file, directory, glob or ordered list"):
        resolve_files([str(valid), "  "])

    with pytest.raises(ValueError, match="Expected a file, directory, glob or ordered list"):
        resolve_files([str(valid), 42])  # type: ignore[list-item]


def test_single_string_with_newline_is_not_silently_split(tmp_path):
    first = _write_csv(tmp_path / "a.csv", [(1, "a")])
    second = _write_csv(tmp_path / "b.csv", [(2, "b")])

    with pytest.raises(FileNotFoundError, match="No matching input files"):
        resolve_files(f"{first}\n{second}")


def test_mixed_csv_and_parquet_across_selectors_raises_value_error(tmp_path):
    csv_file = _write_csv(tmp_path / "part1.csv", [(1, "a")])
    parquet_file = _write_parquet(tmp_path / "part2.parquet", [(2, "b")])

    with pytest.raises(ValueError, match="All partitions must have the same format"):
        resolve_files([str(csv_file), str(parquet_file)])


def test_unsupported_suffix_in_explicit_list_or_glob_raises_value_error(tmp_path):
    valid = _write_csv(tmp_path / "valid.csv", [(1, "a")])
    bad_json = tmp_path / "meta.json"
    bad_json.write_text('{"k": 1}\n', encoding="utf-8")
    bad_txt = tmp_path / "readme.txt"
    bad_txt.write_text("hello\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Expected CSV or Parquet files"):
        resolve_files([str(valid), str(bad_json)])

    with pytest.raises(ValueError, match="Expected CSV or Parquet files"):
        resolve_files([str(tmp_path / "*.txt")])

    with pytest.raises(ValueError, match="Expected CSV or Parquet files"):
        resolve_files([str(tmp_path / "*")])


def test_run_probe_with_multiline_selection_and_trusted_content_ids(tmp_path):
    p1 = _write_csv(tmp_path / "g1" / "part1.csv", [(1, "a")])
    p2 = _write_csv(tmp_path / "g2" / "part2.csv", [(2, "b")])

    selection = [str(tmp_path / "g1" / "*.csv"), str(p2)]
    resolved = resolve_files(selection)
    trusted = {
        path: hashlib.sha256(Path(path).read_bytes()).hexdigest()
        for path in resolved
    }

    result = run_probe(
        selection,
        tmp_path / "out_trusted",
        dataset_name="trusted_multiline",
        catalog=str(tmp_path / "catalog.duckdb"),
        mode="full",
        trusted_content_ids=trusted,
    )
    assert result["source_id"] is not None
    assert len(resolved) == 2
