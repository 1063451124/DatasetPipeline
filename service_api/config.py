"""Runtime configuration for the HTTP API layer (environment driven)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from ingestion.models import Control


def control_from_value(value: str) -> Control:
    """Interpret a control string as a PostgreSQL DSN or a local DuckDB path."""
    text = value.strip()
    if not text:
        raise ValueError("Empty control value")
    if text.startswith(("postgres://", "postgresql://")):
        return Control.postgres(text)
    return Control.local(text)


@dataclass(frozen=True)
class Settings:
    control: str
    work_root: Path
    profiles_path: Path | None = None
    token: str | None = None

    @classmethod
    def from_env(cls, environ: dict[str, str] | None = None) -> "Settings":
        env = os.environ if environ is None else environ
        control = (env.get("DP_API_CONTROL") or "").strip()
        work_root = (env.get("DP_API_WORK_ROOT") or "").strip()
        if not control:
            raise ValueError(
                "DP_API_CONTROL is required (local DuckDB control path or postgresql:// DSN)"
            )
        if not work_root:
            raise ValueError("DP_API_WORK_ROOT is required (ingestion work root directory)")
        profiles = (env.get("DP_API_PROFILES_PATH") or "").strip()
        token = (env.get("DP_API_TOKEN") or "").strip() or None
        return cls(
            control=control,
            work_root=Path(work_root).expanduser().resolve(),
            profiles_path=Path(profiles).expanduser().resolve() if profiles else None,
            token=token,
        )
