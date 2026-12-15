"""Flat integer array bounds using DuckDB's RE2 engine."""
ARRAY_PATTERN = r'\[\s*(?:(?:null|-?(?:0|[1-9][0-9]*))(?:\s*,\s*(?:null|-?(?:0|[1-9][0-9]*)))*)?\s*\]'


def _up_to(limit: int) -> str:
    digits = str(limit)
    alternatives = ["0"]
    if len(digits) > 1:
        alternatives.append(r"[1-9][0-9]{0," + str(len(digits) - 2) + "}")
    for index, char in enumerate(digits):
        start, stop = int(index == 0), int(char) - 1
        if start <= stop:
            head = str(start) if start == stop else f"[{start}-{stop}]"
            tail = len(digits) - index - 1
            alternatives.append(digits[:index] + head + (f"[0-9]{{{tail}}}" if tail else ""))
    return "(?:" + "|".join([*alternatives, digits]) + ")"


def _array_pattern(member: str) -> str:
    token = f"(?:null|{member})" if member else "null"
    return rf"\[\s*(?:{token}(?:\s*,\s*{token})*)?\s*\]"


def array_width_sql() -> str:
    checks = []
    for bits in (8, 16, 32, 64, 128):
        limit = 1 << (bits - 1)
        integers = _up_to(limit - 1) + "|-" + _up_to(limit)
        checks.append(f"WHEN regexp_full_match(v, '{_array_pattern(integers)}') THEN {bits}")
    return ("CASE WHEN kind <> 'json_array' THEN NULL "
            f"WHEN NOT regexp_full_match(v, '{ARRAY_PATTERN}') THEN -1 "
            f"WHEN regexp_full_match(v, '{_array_pattern('')}') THEN 0 "
            + " ".join(checks)
            + " ELSE 129 END")
