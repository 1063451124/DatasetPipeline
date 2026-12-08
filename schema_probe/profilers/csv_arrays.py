"""Flat integer array bounds using DuckDB list operations."""
ARRAY_PATTERN = r'\[\s*(?:(?:null|-?(?:0|[1-9][0-9]*))(?:\s*,\s*(?:null|-?(?:0|[1-9][0-9]*)))*)?\s*\]'


def array_width_sql() -> str:
    elems = "CAST(v::JSON AS VARCHAR[])"
    import duckdb

    version = tuple(int(part) for part in duckdb.__version__.split(".")[:2])
    prefix = "x -> " if version < (1, 3) else "lambda x: "
    numbers = f"list_transform({elems}, {prefix}try_cast(x AS HUGEINT))"
    overflow = (
        f"list_bool_or(list_transform({elems}, {prefix}"
        "x IS NOT NULL AND try_cast(x AS HUGEINT) IS NULL))"
    )
    low, high = f"list_min({numbers})", f"list_max({numbers})"
    checks = []
    for bits in (8, 16, 32, 64, 128):
        checks.append(f"WHEN {low} >= '{-(1 << (bits - 1))}'::HUGEINT "
                      f"AND {high} <= '{(1 << (bits - 1)) - 1}'::HUGEINT THEN {bits}")
    return (f"CASE WHEN kind <> 'json_array' THEN NULL "
            f"WHEN NOT regexp_full_match(v, '{ARRAY_PATTERN}') THEN -1 "
            f"WHEN coalesce({overflow}, false) THEN 129 "
            f"WHEN {low} IS NULL THEN 0 "
            + " ".join(checks) + " ELSE 129 END")
