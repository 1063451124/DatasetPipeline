"""Width classification must retain exact signed integer boundaries."""
import duckdb
import pytest

from schema_probe.profilers.csv_arrays import array_width_sql


@pytest.mark.parametrize("value,expected", [
    ("[]", 0), ("[null, null]", 0), ("[null, -0, 127]", 8),
    ("[1, 1.0]", -1), ('[1, "x"]', -1), ("[true]", -1),
] + [
    (f"[{value}]", expected)
    for bits, wider in ((8, 16), (16, 32), (32, 64), (64, 128), (128, 129))
    for value, expected in ((-(1 << (bits - 1)), bits),
                            ((1 << (bits - 1)) - 1, bits),
                            (-(1 << (bits - 1)) - 1, wider),
                            (1 << (bits - 1), wider))
])
def test_integer_array_width(value, expected):
    with duckdb.connect() as connection:
        result = connection.execute(
            f"SELECT {array_width_sql()} FROM (SELECT ? AS v, 'json_array' AS kind)", [value]
        ).fetchone()[0]
    assert result == expected
