"""Tests for TASK-003 deterministic offline self-extracting Bash deployment packager."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

from ops.packaging.build_standalone_deploy import (
    DEFAULT_PACKAGES,
    build_deploy_script,
    build_deterministic_zip,
    collect_package_files,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _run_deploy_script(script_path: Path, dest: Path) -> subprocess.CompletedProcess[str]:
    env = dict(
        os.environ,
        DEPLOY_DEST=str(dest),
        DEPLOY_PYTHON=sys.executable,
        PYTHONDONTWRITEBYTECODE="1",
    )
    bash = shutil.which("bash")
    if bash and os.name != "nt":
        return subprocess.run(
            [bash, str(script_path)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
        )
    text = script_path.read_text(encoding="utf-8")
    unpack_match = re.search(r"<<'__UNPACK_PY__'\n(.*?)\n__UNPACK_PY__", text, flags=re.DOTALL)
    verify_match = re.search(r"<<'__VERIFY_PY__'\n(.*?)\n__VERIFY_PY__", text, flags=re.DOTALL)
    sha_match = re.search(r'EXPECTED_SHA256="([0-9a-f]{64})"', text)
    pkg_match = re.search(r"MANAGED_PACKAGES_JSON='([^']+)'", text)
    assert unpack_match and verify_match and sha_match and pkg_match
    unpack = subprocess.run(
        [sys.executable, "-B", "-c", unpack_match.group(1), str(script_path), str(dest), sha_match.group(1), pkg_match.group(1)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
    )
    if unpack.returncode != 0:
        return unpack
    return subprocess.run(
        [sys.executable, "-I", "-B", "-c", verify_match.group(1), str(dest), sha_match.group(1), pkg_match.group(1)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
    )


def test_collect_package_files_enforces_allowlist_and_exclusions():
    entries = collect_package_files(REPO_ROOT, packages=DEFAULT_PACKAGES)
    names = [name for name, _ in entries]
    assert names == sorted(names)
    for required in (
        "dataset_catalog/__init__.py",
        "schema_probe/runner.py",
        "ingestion/service.py",
        "ingestion/repair.py",
        "pyproject.toml",
    ):
        assert required in names

    forbidden = {"tests", "legacy", "docs", "ops", "__pycache__"}
    for name in names:
        parts = Path(name).parts
        assert not (forbidden & set(parts)), f"Forbidden path packaged: {name}"
        assert not any(part.startswith(".") for part in parts), f"Hidden path packaged: {name}"


def test_deterministic_zip_hash_identical_across_crlf_and_lf(tmp_path):
    for label, newline in (("crlf_repo", b"\r\n"), ("lf_repo", b"\n")):
        root = tmp_path / label
        (root / "pkg_a").mkdir(parents=True)
        (root / "pkg_a" / "__init__.py").write_bytes(b"VALUE = 1" + newline + b"NAME = 'demo'" + newline)
        (root / "pkg_a" / "tests").mkdir()
        (root / "pkg_a" / "tests" / "test_skip.py").write_bytes(b"assert True" + newline)
        (root / "pyproject.toml").write_bytes(b"[project]" + newline + b'name = "demo"' + newline)

    entries_crlf = collect_package_files(tmp_path / "crlf_repo", packages=("pkg_a",))
    entries_lf = collect_package_files(tmp_path / "lf_repo", packages=("pkg_a",))
    zip_crlf, sha_crlf = build_deterministic_zip(entries_crlf)
    zip_lf, sha_lf = build_deterministic_zip(entries_lf)

    assert sha_crlf == sha_lf
    assert zip_crlf == zip_lf


def test_self_extracting_deploy_preserves_user_data_and_cleans_obsolete_module(tmp_path):
    script_path = tmp_path / "deploy.sh"
    meta = build_deploy_script(REPO_ROOT, script_path, packages=DEFAULT_PACKAGES)
    assert script_path.is_file()
    assert b"\r\n" not in script_path.read_bytes()
    assert meta["file_count"] > 0

    dest = tmp_path / "target_release"
    user_keep = dest / "user_data" / "keep.txt"
    user_keep.parent.mkdir(parents=True)
    user_keep.write_text("do not delete", encoding="utf-8")

    obsolete = dest / "schema_probe" / "obsolete_old.py"
    obsolete.parent.mkdir(parents=True)
    obsolete.write_text("OLD = True\n", encoding="utf-8")

    proc = _run_deploy_script(script_path, dest)
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert f"DEPLOY_OK sha256={meta['zip_sha256']}" in proc.stdout
    assert user_keep.is_file() and user_keep.read_text(encoding="utf-8") == "do not delete"
    assert not obsolete.exists()
    assert (dest / "schema_probe" / "runner.py").is_file()
    assert (dest / "ingestion" / "service.py").is_file()


def test_tampered_payload_fails_before_touching_destination(tmp_path):
    script_path = tmp_path / "deploy_tampered.sh"
    build_deploy_script(REPO_ROOT, script_path, packages=DEFAULT_PACKAGES)

    raw = script_path.read_text(encoding="utf-8")
    marker = "\n__PAYLOAD_BELOW__\n"
    idx = raw.index(marker) + len(marker)
    first_char = raw[idx]
    flipped = "B" if first_char != "B" else "A"
    tampered = raw[:idx] + flipped + raw[idx + 1 :]
    script_path.write_text(tampered, encoding="utf-8")

    dest = tmp_path / "protected_dest"
    existing = dest / "schema_probe" / "keep_existing.py"
    existing.parent.mkdir(parents=True)
    existing.write_text("INTACT = True\n", encoding="utf-8")

    proc = _run_deploy_script(script_path, dest)
    assert proc.returncode != 0
    assert existing.is_file() and existing.read_text(encoding="utf-8") == "INTACT = True\n"


def test_cli_outputs_valid_json_summary(tmp_path):
    out_script = tmp_path / "cli_deploy.sh"
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    proc = subprocess.run(
        [
            sys.executable,
            "-B",
            str(REPO_ROOT / "ops" / "packaging" / "build_standalone_deploy.py"),
            "--output",
            str(out_script),
        ],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    summary = json.loads(proc.stdout)
    assert Path(summary["output_path"]).resolve() == out_script.resolve()
    assert len(summary["zip_sha256"]) == 64
    assert summary["packages"] == list(DEFAULT_PACKAGES)
