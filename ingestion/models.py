"""Values only. Mutable forms never double as approved records."""
import json
import re
from dataclasses import dataclass, field
from enum import Enum
from hashlib import sha256
from pathlib import Path
from typing import NamedTuple
from urllib.parse import unquote, urlsplit


DEFAULT_PACKAGE_ROWS = 4096
BULK_PACKAGE_ROWS = 16384


_URI_USERINFO = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s@]+@")
_DSN_SECRET = re.compile(r"(?i)\b(password|pass|pwd|secret|token)\s*=\s*(?:'[^']*'|\S+)")


def _secret_tokens(secrets):
    tokens = set()
    for secret in secrets:
        if not secret or not isinstance(secret, str):
            continue
        tokens.add(secret)
        if "://" in secret:
            try:
                parsed = urlsplit(secret)
            except ValueError:
                parsed = None
            if parsed and parsed.password:
                tokens.add(parsed.password)
                tokens.add(unquote(parsed.password))
        for match in _DSN_SECRET.finditer(secret):
            raw = match.group(0).split("=", 1)[1].strip()
            if len(raw) >= 2 and raw[0] == "'" and raw[-1] == "'":
                raw = raw[1:-1]
            if raw:
                tokens.add(raw)
    return sorted((t for t in tokens if t), key=len, reverse=True)


def sanitize_text(text, secrets=(), max_len=None) -> str:
    out = "" if text is None else str(text)
    for token in _secret_tokens(secrets):
        out = out.replace(token, "***")
    out = _URI_USERINFO.sub(r"\1***@", out)
    out = _DSN_SECRET.sub(r"\1=***", out)
    if max_len is not None and len(out) > max_len:
        out = out[:max_len]
    return out


def canonical(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(text: str) -> str:
    return sha256(text.encode()).hexdigest()


class Status(str, Enum):
    PREPARED = "prepared"
    RUNNING = "running"
    RETRY_WAIT = "retry_wait"
    PAUSED = "paused"
    NEEDS_REVIEW = "needs_review"
    FAILED = "failed"
    COMPLETED = "completed"


@dataclass(frozen=True)
class Connection:
    mode: str
    value: str = field(repr=False)

    @classmethod
    def direct(cls, uri_or_dsn):
        return cls("direct", uri_or_dsn)

    @classmethod
    def alias(cls, name):
        return cls("alias", name)


@dataclass(frozen=True)
class Control:
    mode: str
    value: str = field(repr=False)

    @classmethod
    def local(cls, path):
        return cls("local", str(Path(path).expanduser().resolve()))

    @classmethod
    def postgres(cls, dsn):
        if not dsn.strip():
            raise ValueError("Empty PostgreSQL DSN")
        return cls("postgres", dsn)

    @classmethod
    def alias(cls, name):
        return cls("alias", name)


@dataclass(frozen=True)
class Target:
    backend: str
    database: str
    name: str
    schema: str | None = None

    @classmethod
    def from_identity(cls, identity):
        return cls(identity["backend"], identity["database"], identity["name"], identity["schema"])

    @classmethod
    def mongo(cls, database, collection):
        return cls("mongodb", database, collection)

    @classmethod
    def postgres(cls, database, schema, table):
        return cls("postgresql", database, table, schema)


class SourcePos(NamedTuple):
    partition_id: str
    record_index: int


@dataclass(frozen=True)
class Inspection:
    observation_id: str
    source_id: str | None
    columns: tuple[str, ...]
    binding_json: str
    fields_json: str
    registered: bool
    mode: str
    dataset_id: str = ""
    engine_version: str = ""
    rows_profiled: int = 0

    @property
    def binding(self):
        return json.loads(self.binding_json)

    @property
    def fields(self):
        return json.loads(self.fields_json)


@dataclass
class PlanDraft:
    inspection: Inspection
    target: Target
    fields: list[dict]
    based_on_plan_id: str | None = None
    id_rule: dict = field(default_factory=dict)
    derived: list[dict] = field(default_factory=list)
    indexes: list[dict] = field(default_factory=list)
    check_conflicts: bool = True
    null_tokens: tuple[str, ...] = ()
    on_invalid: str = "quarantine"
    quarantine_write_errors: bool = True
    functions: str = ""


@dataclass(frozen=True)
class Validation:
    errors: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()

    @property
    def valid(self):
        return not self.errors


@dataclass(frozen=True)
class TargetReview:
    review_id: str
    identity_json: str
    changes_json: str
    blockers: tuple[str, ...]
    ddl: tuple[str, ...]

    @property
    def target_identity(self):
        return json.loads(self.identity_json)

    @property
    def changes(self):
        return json.loads(self.changes_json)


@dataclass(frozen=True)
class Plan:
    plan_id: str
    observation_id: str
    based_on_plan_id: str | None
    approval_request_id: str
    plan_version: int
    plan_json: str
    plan_digest: str
    reviewer: str

    @property
    def payload(self):
        return json.loads(self.plan_json)


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    plan_id: str
    revision: int
    status: Status
    reason_code: str | None
    phase: str
    read: int
    inserted: int
    skipped: int
    rejected: int
    unsettled: int
    outstanding: int
    unchecked_skipped: int
    budget: int | None
    retry_at: str | None
    parent_run_id: str | None = None
    stage_ns: tuple[tuple[str, int], ...] = ()
    pending_rows: int = 0


class Page(NamedTuple):
    items: tuple[RunSummary, ...]
    total: int


@dataclass(frozen=True)
class SourceRow:
    pos: SourcePos
    values: dict
    line_start: int | None = None
    line_end: int | None = None
    row_group: int | None = None
    row_in_group: int | None = None
    error: str | None = None
    raw_fields: tuple[str, ...] | None = None


class FieldError(ValueError):
    def __init__(self, code, path):
        self.code = code
        self.path = tuple(path)
        super().__init__(f"{code} at {self.path!r}")


@dataclass(frozen=True)
class KeyPreview:
    """Read-only values actually used by a primary key calculation; never part of a document."""

    raw_smiles: object
    canonical_smiles: str | None = None
    document_id: str | None = None


@dataclass(frozen=True)
class Result:
    source: SourceRow
    document: dict | None
    error: FieldError | None = None
    key_preview: KeyPreview | None = None


@dataclass(frozen=True)
class Preview:
    rows: tuple[Result, ...]
    physical_types: dict[str, str]
    run_id: str | None


class ArrowTime(NamedTuple):
    kind: str
    value: int
    unit: str
    timezone: str | None = None


class MapEntries(list):
    """Ordered Arrow MAP pairs. Do not silently collapse duplicate keys into a dict."""


@dataclass(frozen=True)
class Outcome:
    result: Result
    kind: str
    code: str = ""
    detail: str = ""


@dataclass(frozen=True)
class Reconciliation:
    outstanding: tuple[SourcePos, ...]
    conflicts: dict[SourcePos, dict]
    verified: int
    unchecked: int
