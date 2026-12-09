"""Common SQL and evidence helpers for source profiling."""
from schema_probe.models import EvidenceItem


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def evidence(value, kind: str, partition_id: str, reason: str,
             metric, limit: int, *, native: bool = False) -> EvidenceItem:
    text = str(value)
    return EvidenceItem(
        text[:limit], kind, partition_id, len(text), len(text) > limit,
        [reason], "boundary", metric,
        "native_value_as_text" if native else None,
    )


def validate_args(sample_percent: float | None, evidence_max_chars: int) -> None:
    if sample_percent is not None and not 0 < sample_percent <= 100:
        raise ValueError("sample_percent must be in (0, 100]")
    if not 1 <= evidence_max_chars <= 512:
        raise ValueError("evidence_max_chars must be between 1 and 512")
