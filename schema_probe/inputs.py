"""Parsing of user-supplied ID column groups."""
import csv
import json


def parse_id_group(value: str) -> list[str]:
    if value.lstrip().startswith("["):
        group = json.loads(value)
    else:
        group = next(csv.reader([value], skipinitialspace=True, strict=True))
    if not isinstance(group, list) or not group or any(not isinstance(x, str) or not x for x in group):
        raise ValueError("ID input must contain nonempty column names")
    return group
