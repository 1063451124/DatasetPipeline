"""Deterministic single-file self-extracting Bash deployment bundle builder.

Standard-library only (CPython 3.10+). Packages production Python modules into a
reproducible LF-normalized ZIP embedded as Base64 with SHA-256 verification and
safe in-place package replacement.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
from pathlib import Path
import shlex
import sys
import zipfile

DEFAULT_PACKAGES: tuple[str, ...] = ("dataset_catalog", "schema_probe", "ingestion")
_EXCLUDED_SEGMENTS = frozenset({"tests", "__pycache__", "legacy", "docs", "ops"})
_FIXED_ZIP_TIME = (2026, 1, 1, 0, 0, 0)
_FIXED_FILE_ATTR = 0o100644 << 16


def _is_excluded_path(rel_parts: tuple[str, ...]) -> bool:
    return any(part in _EXCLUDED_SEGMENTS or part.startswith(".") for part in rel_parts)


def _read_utf8_lf(path: Path) -> bytes:
    raw = path.read_bytes()
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"Non-UTF-8 source file cannot be packaged: {path}") from exc
    return text.replace("\r\n", "\n").encode("utf-8")


def collect_package_files(
    repo_root: str | Path,
    packages: tuple[str, ...] = DEFAULT_PACKAGES,
) -> list[tuple[str, bytes]]:
    """Collect production .py files and pyproject.toml with strict exclusion and LF normalization."""
    root = Path(repo_root).expanduser().resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Repository root not found: {root}")
    if not packages:
        raise ValueError("At least one package must be specified")

    collected: dict[str, bytes] = {}
    for pkg in packages:
        if not isinstance(pkg, str) or not pkg.isidentifier() or pkg in _EXCLUDED_SEGMENTS:
            raise ValueError(f"Invalid package name: {pkg!r}")
        pkg_dir = root / pkg
        if not pkg_dir.is_dir():
            raise FileNotFoundError(f"Package directory not found: {pkg_dir}")
        if not (pkg_dir / "__init__.py").is_file():
            raise FileNotFoundError(f"Package missing __init__.py: {pkg_dir}")
        for py_file in sorted(pkg_dir.rglob("*.py")):
            if not py_file.is_file():
                continue
            rel = py_file.relative_to(root)
            if _is_excluded_path(rel.parts):
                continue
            collected[rel.as_posix()] = _read_utf8_lf(py_file)

    pyproject = root / "pyproject.toml"
    if pyproject.is_file():
        collected["pyproject.toml"] = _read_utf8_lf(pyproject)

    if not collected:
        raise ValueError("No package files collected")

    return sorted(collected.items(), key=lambda item: item[0])


def build_deterministic_zip(entries: list[tuple[str, bytes]]) -> tuple[bytes, str]:
    """Build a deterministic ZIP archive with fixed timestamps, permissions, and entry order."""
    if not entries:
        raise ValueError("Cannot build ZIP from empty entry list")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        for arcname, data in sorted(entries, key=lambda item: item[0]):
            info = zipfile.ZipInfo(filename=arcname, date_time=_FIXED_ZIP_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = _FIXED_FILE_ATTR
            zf.writestr(info, data)
    zip_bytes = buf.getvalue()
    return zip_bytes, hashlib.sha256(zip_bytes).hexdigest()


def _render_bash_script(
    *,
    b64_payload: str,
    sha256_hex: str,
    packages: tuple[str, ...],
    default_dest: str,
    default_python: str,
) -> str:
    for default in (default_dest, default_python):
        if not default or any(char in default for char in ("\0", "\n", "\r")):
            raise ValueError("Invalid deployment default")
    runtime = _read_utf8_lf(Path(__file__).with_name("_deploy_runtime.py")).decode("utf-8")
    return f"""#!/usr/bin/env bash
set -euo pipefail

DEFAULT_DEST={shlex.quote(default_dest)}
DEFAULT_PY={shlex.quote(default_python)}
DEST="${{DEPLOY_DEST:-${{PROBE_DEST:-$DEFAULT_DEST}}}}"
PY="${{DEPLOY_PYTHON:-${{PROBE_PYTHON:-$DEFAULT_PY}}}}"
EXPECTED_SHA256="{sha256_hex}"
MANAGED_PACKAGES_JSON={shlex.quote(json.dumps(list(packages)))}

"$PY" -I -B - "$DEST" "$EXPECTED_SHA256" "$MANAGED_PACKAGES_JSON" <<'__UNPACK_PY__'
{runtime}
payload = '''
__PAYLOAD_BELOW__
{b64_payload}
'''
install(*sys.argv[1:], payload.partition("__PAYLOAD_BELOW__")[2])
__UNPACK_PY__
"""


def build_deploy_script(
    repo_root: str | Path,
    output_path: str | Path,
    *,
    packages: tuple[str, ...] = DEFAULT_PACKAGES,
    default_dest: str = "/tmp/dataset_pipeline_release",
    default_python: str = "python3",
) -> dict[str, object]:
    """Generate a deterministic self-extracting Bash deployment script."""
    entries = collect_package_files(repo_root, packages=packages)
    zip_bytes, sha256_hex = build_deterministic_zip(entries)
    b64_raw = base64.b64encode(zip_bytes).decode("ascii")
    b64_wrapped = "\n".join(b64_raw[i : i + 76] for i in range(0, len(b64_raw), 76))
    script_text = _render_bash_script(
        b64_payload=b64_wrapped,
        sha256_hex=sha256_hex,
        packages=packages,
        default_dest=default_dest,
        default_python=default_python,
    )
    out = Path(output_path).expanduser()
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(script_text.encode("utf-8"))
    return {
        "output_path": str(out.resolve()),
        "file_count": len(entries),
        "zip_bytes": len(zip_bytes),
        "zip_sha256": sha256_hex,
        "packages": list(packages),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build a deterministic offline self-extracting Bash deployment bundle.",
    )
    parser.add_argument("--output", required=True, help="Output path for the generated .sh script")
    parser.add_argument(
        "--repo-root",
        default=str(Path(__file__).resolve().parents[2]),
        help="Repository root directory (default: detected repository root)",
    )
    parser.add_argument(
        "--packages",
        nargs="+",
        default=list(DEFAULT_PACKAGES),
        help="Production packages to include",
    )
    parser.add_argument(
        "--default-dest",
        default="/tmp/dataset_pipeline_release",
        help="Default deployment destination when DEPLOY_DEST/PROBE_DEST are unset",
    )
    parser.add_argument(
        "--default-python",
        default="python3",
        help="Default Python executable when DEPLOY_PYTHON/PROBE_PYTHON are unset",
    )
    args = parser.parse_args(argv)
    meta = build_deploy_script(
        args.repo_root,
        args.output,
        packages=tuple(args.packages),
        default_dest=args.default_dest,
        default_python=args.default_python,
    )
    print(json.dumps(meta, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
