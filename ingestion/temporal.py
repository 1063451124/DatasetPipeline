"""Calendar values, instants and intervals. No driver and no floating-point epoch."""

import re
from datetime import date, datetime, time, timedelta, timezone
from typing import NamedTuple

from .models import ArrowTime

UTC = timezone.utc
EPOCH = datetime(1970, 1, 1)
UNIT = {"d": 86400_000_000_000, "s": 10**9, "ms": 10**6, "us": 1000, "ns": 1}
TIME_TYPES = {"date", "time", "timestamp", "timestamptz", "datetime", "interval"}
DATE = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
CLOCK = r"([0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,9}))?"
STAMP = re.compile(f"({DATE})[T ]{CLOCK}(Z|[+-][0-9]{{2}}:[0-9]{{2}})?")
DURATION = re.compile(
    r"([+-]?)P(?:(\d+)W|(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)D)?"
    r"(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)(?:\.(\d{1,9}))?S)?)?)",
    re.ASCII,
)


class Interval(NamedTuple):
    months: int
    days: int
    microseconds: int


def validate_time(kind, pg, policy):
    allowed = {(True, "timestamp"): "utc_naive", (False, "date"): "utc_midnight"}
    if policy is not None and policy != allowed.get((pg, kind)):
        raise ValueError("Invalid time_policy for target and field type")
    if pg and kind == "datetime":
        raise ValueError("Choose timestamp or timestamptz")
    if not pg and (kind in ("time", "interval") or kind == "date" and policy != "utc_midnight"):
        raise ValueError("Explicit BSON conversion required")


def _ns(fraction):
    return int((fraction or "").ljust(9, "0"))


def interval(value):
    months = days = 0
    if isinstance(value, ArrowTime) and value.kind == "duration":
        ns = value.value * UNIT[value.unit]
    elif isinstance(value, timedelta):
        ns = ((value.days * 86400 + value.seconds) * 10**6 + value.microseconds) * 1000
    elif isinstance(value, dict) and set(value) == {"months", "days", "nanoseconds"}:
        months, days, ns = (value[k] for k in ("months", "days", "nanoseconds"))
        if any(type(n) is not int for n in (months, days, ns)):
            raise ValueError("Invalid interval components")
    elif isinstance(value, str):
        m = DURATION.fullmatch(value)
        if not m or not any(m.groups()[1:]) or value.endswith("T"):
            raise ValueError("Invalid ISO interval")
        sign = -1 if m[1] == "-" else 1
        weeks, y, mo, d, h, mi, s = (int(n or 0) for n in m.groups()[1:8])
        months = sign * (12 * y + mo)
        days = sign * (7 * weeks + d)
        ns = sign * ((3600 * h + 60 * mi + s) * 10**9 + _ns(m[9]))
    else:
        raise ValueError("Expected interval")
    us = (abs(ns) // 1000) * (-1 if ns < 0 else 1)
    for n, bits in ((months, 32), (days, 32), (us, 64)):
        if not -(1 << (bits - 1)) <= n < (1 << (bits - 1)):
            raise ValueError("Interval overflow")
    return Interval(months, days, us)


def _date(value):
    if isinstance(value, ArrowTime) and value.kind == "date":
        days, remainder = divmod(value.value * UNIT[value.unit], UNIT["d"])
        if not remainder:
            return EPOCH.date() + timedelta(days=days)
    if type(value) is date:
        return value
    if isinstance(value, str) and re.fullmatch(DATE, value):
        return date.fromisoformat(value)
    raise ValueError("Expected calendar date")


def _time(value):
    if isinstance(value, ArrowTime) and value.kind == "time":
        ns = value.value * UNIT[value.unit]
        if 0 <= ns < UNIT["d"]:
            return (EPOCH + timedelta(microseconds=ns // 1000)).time()
    if isinstance(value, time) and value.tzinfo is None:
        return value
    m = re.fullmatch(CLOCK, value) if isinstance(value, str) else None
    if not m:
        raise ValueError("Expected local time")
    return time.fromisoformat(m[1]).replace(microsecond=_ns(m[2]) // 1000)


def _instant(value, quantum):
    if isinstance(value, ArrowTime) and value.kind == "timestamp":
        ticks = value.value * UNIT[value.unit] // quantum
        return EPOCH + timedelta(microseconds=ticks * (quantum // 1000)), bool(value.timezone)
    if isinstance(value, str):
        m = STAMP.fullmatch(value)
        if not m:
            raise ValueError("Expected complete timestamp")
        offset = m[4]
        if offset and offset != "Z" and (int(offset[1:3]) > 23 or int(offset[4:]) > 59):
            raise ValueError("Invalid offset")
        zone = "+00:00" if offset == "Z" else offset or ""
        value = datetime.fromisoformat(m[1] + "T" + m[2] + zone).replace(microsecond=_ns(m[3]) // 1000)
    if not isinstance(value, datetime):
        raise ValueError("Expected timestamp")
    aware = value.utcoffset() is not None
    if aware:
        value = value.astimezone(UTC).replace(tzinfo=None)
    step = quantum // 1000
    return value.replace(microsecond=value.microsecond // step * step), aware


def convert_time(value, kind, pg, policy=None):
    validate_time(kind, pg, policy)
    if isinstance(value, str):
        value = value.strip()
    if kind == "date":
        day = _date(value)
        return day if pg else datetime.combine(day, time(), UTC)
    if kind == "time":
        return _time(value)
    if kind == "interval":
        return interval(value)
    if kind not in ("datetime", "timestamp", "timestamptz"):
        raise ValueError("Unknown time type")
    stamp, aware = _instant(value, 1000 if pg else 10**6)
    if pg and kind == "timestamp":
        if aware and policy != "utc_naive":
            raise ValueError("Offset requires utc_naive")
        return stamp
    return stamp.replace(tzinfo=UTC)
