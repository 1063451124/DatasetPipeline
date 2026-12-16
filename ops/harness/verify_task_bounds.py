"""Mechanical anti-out-of-bounds harness for isolated external/zero-context tasks.

Standard-library only (CPython 3.10+). Enforces 7 hard gates:
1. Strict per-task file modification/creation allowlist and global frozen-zone protection.
2. Byte-level SHA-256 integrity of frozen 1.2 specification files (LF-normalized).
3. AST syntax validity, intra-package acyclic DAG (0 cycles), and unidirectional package layering.
4. Lazy top-level import discipline for heavy optional drivers.
5. Public API signature non-regression across dataset_catalog, schema_probe, and ingestion.
6. Zero bytecode artifacts, conflict markers, leaked URI credentials, or hardcoded workstation paths.
7. Optional scoped pytest execution (--run-tests) with zero-skip enforcement.
"""

from __future__ import annotations

import argparse
import ast
import fnmatch
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = Path(__file__).resolve().with_name("tasks_manifest.json")

FROZEN_SHA256 = {
    "docs/model_exchange/frozen/Ingestion_v2_Developer_Guide_1.2.txt": (
        "8fdfb368de77bd6e65bbb7becc5bdd7ac61c56f959b803713426471cd0693513"
    ),
    "docs/model_exchange/frozen/Ingestion_v2_PR0_Freeze_1.2.txt": (
        "7e7edbedf37c3679eeab3c2ae8b1986b7413e3d10ab84e650e2ebcbbad789d75"
    ),
}

GLOBAL_FORBIDDEN_GLOBS = (
    "docs/model_exchange/frozen/*",
    "docs/ingestion_v2/acceptance_1.2.csv",
    "dataset_catalog/*",
    "legacy/*",
    "ops/harness/*",
    "pyproject.toml",
)

LAZY_OPTIONAL_DRIVERS = {"pymongo", "bson", "psycopg", "pyarrow", "rdkit", "ipywidgets"}
LAZY_GUARDED_MODULES = (
    "ingestion/__init__.py",
    "ingestion/models.py",
    "ingestion/service.py",
    "ingestion/state.py",
    "ingestion/pipeline.py",
    "ingestion/readers.py",
    "ingestion/rejects.py",
    "ingestion/repair.py",
    "ingestion/run_control.py",
    "ingestion/dispatch.py",
    "ingestion/ _worker.py".replace(" ", ""),
    "ingestion/diagnose.py",
    "ingestion/plan_lint.py",
    "schema_probe/__init__.py",
    "schema_probe/models.py",
    "schema_probe/source.py",
    "schema_probe/diff_reports.py",
)

PUBLIC_SIGNATURES: dict[tuple[str, str | None, str], set[str]] = {
    ("dataset_catalog/__init__.py", None, "open_catalog"): {"dsn_or_path"},
    ("schema_probe/source.py", None, "resolve_files"): {"selection"},
    ("schema_probe/runner.py", None, "run_probe"): {
        "selection",
        "output_root",
        "dataset_name",
        "catalog",
        "mode",
        "sample_percent",
    },
    ("ingestion/service.py", "IngestionService", "inspect_probe"): {"report_path"},
    ("ingestion/service.py", "IngestionService", "inspect_observation"): {"observation_id"},
    ("ingestion/service.py", "IngestionService", "build_draft"): {"inspection", "target"},
    ("ingestion/service.py", "IngestionService", "approve_plan"): {
        "draft",
        "connection",
        "review_id",
        "reviewer",
        "request_id",
    },
    ("ingestion/service.py", "IngestionService", "create_run"): {"plan_id", "request_id"},
    ("ingestion/service.py", "IngestionService", "start_run"): {
        "run_id",
        "connection",
        "request_id",
        "expected_revision",
    },
    ("ingestion/service.py", "IngestionService", "create_repair_run"): {
        "parent_run_id",
        "plan_id",
        "request_id",
    },
    ("ingestion/service.py", "IngestionService", "reconcile"): {
        "run_id",
        "connection",
        "applied",
        "verify_skipped",
    },
}

SECRET_PATTERNS = (
    re.compile(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:[^/\s@]+@"),
    re.compile(r"(?i)(?:[A-Z]:\\Antigravity|[A-Z]:\\Users\\|/mnt/[a-z]/Antigravity)"),
    re.compile(r"^(?:<{7}|={7}|>{7})(?:\s|$)"),
)


def _git(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(REPO_ROOT), "-c", "core.fileMode=false", *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=check,
    )


def _resolve_merge_base(base: str) -> str:
    candidates = [base] if base not in ("origin/main", "main") else ["origin/main", "main"]
    best = None
    for candidate in candidates:
        rev = _git("rev-parse", "--verify", candidate, check=False)
        if rev.returncode != 0:
            continue
        mb = _git("merge-base", "HEAD", candidate, check=False)
        sha = mb.stdout.strip() if mb.returncode == 0 and mb.stdout.strip() else rev.stdout.strip()
        if best is None:
            best = sha
        elif sha != best:
            is_anc = _git("merge-base", "--is-ancestor", best, sha, check=False)
            if is_anc.returncode == 0:
                best = sha
    return best or "HEAD"


def _matches_any(path: str, patterns: tuple[str, ...] | list[str]) -> bool:
    return any(fnmatch.fnmatch(path, pat) for pat in patterns)


def check_frozen_hashes(errors: list[str]) -> None:
    for rel, expected in FROZEN_SHA256.items():
        target = REPO_ROOT / rel
        if not target.is_file():
            errors.append(f"[GATE-2 FROZEN] Missing frozen contract file: {rel}")
            continue
        normalized = target.read_bytes().replace(b"\r\n", b"\n")
        actual = hashlib.sha256(normalized).hexdigest()
        if actual != expected:
            errors.append(
                f"[GATE-2 FROZEN] Frozen contract SHA-256 mismatch in {rel}: {actual} != {expected}"
            )


def collect_changes(base: str) -> tuple[dict[str, str], str]:
    anchor = _resolve_merge_base(base)
    changes: dict[str, str] = {}
    diff_out = _git("diff", "--name-status", anchor).stdout
    for line in diff_out.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        status = parts[0]
        if status.startswith(("R", "C")) and len(parts) >= 3:
            changes[parts[1].replace("\\", "/")] = "D"
            changes[parts[2].replace("\\", "/")] = "A"
        else:
            changes[parts[1].replace("\\", "/")] = status[0]
    untracked = _git("ls-files", "--others", "--exclude-standard").stdout
    for line in untracked.splitlines():
        rel = line.strip().replace("\\", "/")
        if rel:
            changes.setdefault(rel, "A")
    patch = _git("diff", "--unified=0", anchor).stdout
    return changes, patch


def check_file_bounds(
    task: dict,
    changes: dict[str, str],
    *,
    require_changes: bool,
    errors: list[str],
) -> None:
    allowed_modify = task.get("allowed_modify", [])
    allowed_create = task.get("allowed_create", [])
    if require_changes and not changes:
        errors.append("[GATE-1 BOUNDS] No modified or created files detected.")
    for path, status in sorted(changes.items()):
        if _matches_any(path, GLOBAL_FORBIDDEN_GLOBS):
            errors.append(f"[GATE-1 BOUNDS] Touching globally forbidden file is prohibited: {path}")
            continue
        if status == "D":
            errors.append(f"[GATE-1 BOUNDS] Deleting tracked files is prohibited: {path}")
        elif status == "M":
            if not _matches_any(path, allowed_modify):
                errors.append(
                    f"[GATE-1 BOUNDS] Unauthorized modification of {path} "
                    f"(allowed_modify={allowed_modify})"
                )
        elif status == "A":
            if not (_matches_any(path, allowed_create) or _matches_any(path, allowed_modify)):
                errors.append(
                    f"[GATE-1 BOUNDS] Unauthorized file creation {path} "
                    f"(allowed_create={allowed_create})"
                )
        else:
            errors.append(f"[GATE-1 BOUNDS] Unsupported git status '{status}' on {path}")
    if require_changes:
        for req in task.get("required_files", []):
            if not (REPO_ROOT / req).is_file():
                errors.append(f"[GATE-1 BOUNDS] Required deliverable file missing: {req}")


def _module_name(pkg_root: Path, py_file: Path) -> str:
    rel = py_file.relative_to(pkg_root.parent).with_suffix("")
    parts = list(rel.parts)
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _resolve_import(current_mod: str, is_pkg_init: bool, node: ast.AST) -> list[str]:
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if isinstance(node, ast.ImportFrom):
        if node.level == 0:
            base = node.module or ""
            return [
                base if alias.name == "*" else f"{base}.{alias.name}".strip(".")
                for alias in node.names
            ]
        parts = current_mod.split(".")
        anchor = parts if is_pkg_init else parts[:-1]
        up = node.level - 1
        if up > len(anchor):
            return []
        prefix = anchor[: len(anchor) - up]
        if node.module:
            prefix = prefix + node.module.split(".")
        base = ".".join(prefix)
        return [
            base if alias.name == "*" else f"{base}.{alias.name}".strip(".")
            for alias in node.names
        ]
    return []


def _iter_top_level_import_nodes(stmts: list[ast.stmt]) -> list[ast.AST]:
    nodes: list[ast.AST] = []
    for stmt in stmts:
        if isinstance(stmt, ast.If):
            test = stmt.test
            if isinstance(test, ast.Name) and test.id == "TYPE_CHECKING":
                continue
            if isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING":
                continue
        if isinstance(stmt, (ast.Import, ast.ImportFrom)):
            nodes.append(stmt)
    return nodes


def check_ast_dag_and_layers(errors: list[str]) -> dict[str, ast.Module]:
    parsed: dict[str, ast.Module] = {}
    packages = ("dataset_catalog", "schema_probe", "ingestion", "ops")
    forbidden_cross = {
        "dataset_catalog": {"schema_probe", "ingestion", "ops", "legacy", "tests"},
        "schema_probe": {"ingestion", "ops", "legacy", "tests"},
        "ingestion": {"ops", "legacy", "tests"},
        "ops": {"legacy"},
    }
    stdlib = set(sys.stdlib_module_names)

    for pkg in packages:
        pkg_dir = REPO_ROOT / pkg
        if not pkg_dir.is_dir():
            continue
        modules: dict[str, Path] = {}
        trees: dict[str, ast.Module] = {}
        for py_file in sorted(pkg_dir.rglob("*.py")):
            rel = py_file.relative_to(REPO_ROOT).as_posix()
            if "/tests/" in f"/{rel}/":
                continue
            try:
                tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=rel)
            except SyntaxError as exc:
                errors.append(f"[GATE-3 AST] SyntaxError in {rel}:{exc.lineno}: {exc.msg}")
                continue
            parsed[rel] = tree
            mod = _module_name(pkg_dir, py_file)
            modules[mod] = py_file
            trees[mod] = tree

        edges: dict[str, set[str]] = {m: set() for m in modules}
        for mod, tree in trees.items():
            py_file = modules[mod]
            rel = py_file.relative_to(REPO_ROOT).as_posix()
            is_init = py_file.name == "__init__.py"
            top_nodes = set(_iter_top_level_import_nodes(tree.body))
            for node in ast.walk(tree):
                if not isinstance(node, (ast.Import, ast.ImportFrom)):
                    continue
                for target in _resolve_import(mod, is_init, node):
                    if not target:
                        continue
                    top = target.split(".")[0]
                    if top in forbidden_cross[pkg]:
                        errors.append(
                            f"[GATE-3 LAYER] Forbidden import '{target}' inside {rel}"
                        )
                    if rel == "ingestion/models.py" and top not in stdlib:
                        errors.append(
                            f"[GATE-3 LAYER] ingestion/models.py must use stdlib only, found '{target}'"
                        )
                    # ingestion & dataset_catalog enforce 0 cycles across ALL imports (including lazy);
                    # schema_probe enforces 0 top-level import cycles (models.py lazy-imports validation).
                    if pkg != "ops" and top == pkg and (pkg != "schema_probe" or node in top_nodes):
                        cand = target
                        while cand:
                            if cand in modules and cand != mod:
                                edges[mod].add(cand)
                                break
                            cand = cand.rsplit(".", 1)[0] if "." in cand else ""

        if pkg in ("dataset_catalog", "schema_probe", "ingestion"):
            state: dict[str, int] = {}
            stack: list[str] = []

            def dfs(node_name: str) -> None:
                state[node_name] = 1
                stack.append(node_name)
                for nxt in sorted(edges.get(node_name, ())):
                    st = state.get(nxt, 0)
                    if st == 1:
                        cycle = " -> ".join(stack[stack.index(nxt) :] + [nxt])
                        errors.append(f"[GATE-3 DAG] Import cycle in {pkg}: {cycle}")
                    elif st == 0:
                        dfs(nxt)
                stack.pop()
                state[node_name] = 2

            for mod_name in sorted(edges):
                if state.get(mod_name, 0) == 0:
                    dfs(mod_name)

    return parsed


def _iter_eager_imports(stmts: list[ast.stmt]) -> list[str]:
    found: list[str] = []
    for stmt in stmts:
        if isinstance(stmt, ast.If):
            test = stmt.test
            if isinstance(test, ast.Name) and test.id == "TYPE_CHECKING":
                continue
            if isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING":
                continue
        if isinstance(stmt, ast.Import):
            found.extend(alias.name.split(".")[0] for alias in stmt.names)
        elif isinstance(stmt, ast.ImportFrom) and stmt.level == 0 and stmt.module:
            found.append(stmt.module.split(".")[0])
    return found


def check_lazy_imports(parsed: dict[str, ast.Module], errors: list[str]) -> None:
    for rel in LAZY_GUARDED_MODULES:
        tree = parsed.get(rel)
        if tree is None:
            continue
        for top in _iter_eager_imports(tree.body):
            if top in LAZY_OPTIONAL_DRIVERS:
                errors.append(
                    f"[GATE-4 LAZY] Top-level eager import of optional driver '{top}' in {rel}"
                )


def _param_names(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    args = fn.args
    names = {a.arg for a in (*args.posonlyargs, *args.args, *args.kwonlyargs)}
    names.discard("self")
    names.discard("cls")
    return names


def check_public_signatures(parsed: dict[str, ast.Module], errors: list[str]) -> None:
    for (rel, cls_name, fn_name), required_params in PUBLIC_SIGNATURES.items():
        tree = parsed.get(rel)
        if tree is None:
            errors.append(f"[GATE-5 API] Missing core module {rel}")
            continue
        target_fn = None
        if cls_name is None:
            for node in tree.body:
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == fn_name:
                    target_fn = node
                    break
        else:
            for node in tree.body:
                if isinstance(node, ast.ClassDef) and node.name == cls_name:
                    for item in node.body:
                        if (
                            isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
                            and item.name == fn_name
                        ):
                            target_fn = item
                            break
        if target_fn is None:
            qual = f"{cls_name}.{fn_name}" if cls_name else fn_name
            errors.append(f"[GATE-5 API] Missing public callable {qual} in {rel}")
            continue
        actual_params = _param_names(target_fn)
        missing = required_params - actual_params
        if missing:
            qual = f"{cls_name}.{fn_name}" if cls_name else fn_name
            errors.append(
                f"[GATE-5 API] Public callable {qual} in {rel} lost parameters: {sorted(missing)}"
            )


def check_hygiene(patch: str, errors: list[str]) -> None:
    for pycache in REPO_ROOT.rglob("__pycache__"):
        if ".git" not in pycache.parts:
            errors.append(
                f"[GATE-6 HYGIENE] Remove __pycache__ before submission: "
                f"{pycache.relative_to(REPO_ROOT).as_posix()}"
            )
    for pyc in REPO_ROOT.rglob("*.pyc"):
        if ".git" not in pyc.parts:
            errors.append(
                f"[GATE-6 HYGIENE] Remove bytecode file before submission: "
                f"{pyc.relative_to(REPO_ROOT).as_posix()}"
            )
    current_file = ""
    for line in patch.splitlines():
        if line.startswith("+++ b/"):
            current_file = line[6:]
            continue
        if not line.startswith("+") or line.startswith("+++"):
            continue
        if current_file == "ops/harness/verify_task_bounds.py":
            continue
        added = line[1:]
        is_test_file = current_file.startswith("tests/") or "/tests/" in f"/{current_file}"
        for idx, pat in enumerate(SECRET_PATTERNS):
            if pat.search(added):
                # Allow synthetic dummy/redacted localhost test URIs inside unit test files only.
                if idx == 0 and is_test_file and (
                    ":***@" in added or "127.0.0.1" in added or "localhost" in added or "@host/" in added
                ):
                    continue
                errors.append(
                    f"[GATE-6 HYGIENE] Potential credential/workstation-path/conflict leak in "
                    f"{current_file}: {added[:120]}"
                )


def run_scoped_tests(task: dict, errors: list[str]) -> None:
    commands = task.get("test_commands", [])
    if not commands:
        errors.append("[GATE-7 TESTS] No test_commands configured in manifest for this task.")
        return
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTZ_SKIPEXISTSCHECK="1")
    for cmd in commands:
        expanded = [sys.executable if token == "{python}" else token for token in cmd]
        print(f"[HARNESS] Running: {' '.join(expanded)}", flush=True)
        proc = subprocess.run(
            expanded,
            cwd=str(REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        sys.stdout.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        if proc.returncode != 0:
            errors.append(f"[GATE-7 TESTS] Command failed (exit {proc.returncode}): {' '.join(cmd)}")
            continue
        if re.search(r"\b[1-9]\d*\s+skipped\b", proc.stdout):
            errors.append(
                f"[GATE-7 TESTS] Skipped tests are forbidden (0 skipped required): {' '.join(cmd)}"
            )


def _merge_task_specs(tasks: dict[str, dict], selected_ids: list[str]) -> dict:
    allowed_modify: list[str] = []
    allowed_create: list[str] = []
    required_files: list[str] = []
    test_commands: list[list[str]] = []
    for tid in selected_ids:
        spec = tasks[tid]
        for item in spec.get("allowed_modify", []):
            if item not in allowed_modify:
                allowed_modify.append(item)
        for item in spec.get("allowed_create", []):
            if item not in allowed_create:
                allowed_create.append(item)
        for item in spec.get("required_files", []):
            if item not in required_files:
                required_files.append(item)
        for cmd in spec.get("test_commands", []):
            if cmd not in test_commands:
                test_commands.append(cmd)
    return {
        "allowed_modify": allowed_modify,
        "allowed_create": allowed_create,
        "required_files": required_files,
        "test_commands": test_commands,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify strict task bounds and architectural gates.")
    parser.add_argument(
        "--task",
        help="Single task ID or comma-separated IDs in tasks_manifest.json (e.g. TASK-002,TASK-003)",
    )
    parser.add_argument(
        "--tasks",
        nargs="+",
        help="Multiple task IDs for batch verification (e.g. --tasks TASK-002 TASK-003)",
    )
    parser.add_argument("--base", default="origin/main", help="Git base ref to diff against")
    parser.add_argument("--run-tests", action="store_true", help="Run scoped pytest suite for task(s)")
    parser.add_argument(
        "--require-changes",
        action="store_true",
        help="Require non-empty changes and all required deliverable files",
    )
    parser.add_argument(
        "--list-tasks",
        action="store_true",
        help="List registered isolated tasks from tasks_manifest.json",
    )
    args = parser.parse_args(argv)

    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    tasks: dict[str, dict] = manifest["tasks"]

    if args.list_tasks:
        for tid, spec in sorted(tasks.items()):
            status = spec.get("status", "open")
            print(f"{tid} [{status}]: {spec['title']} -> {spec['prompt_file']}")
        return 0

    selected_ids: list[str] = []
    if args.task:
        selected_ids.extend(t.strip() for t in args.task.split(",") if t.strip())
    if args.tasks:
        for raw in args.tasks:
            selected_ids.extend(t.strip() for t in raw.split(",") if t.strip())
    selected_ids = list(dict.fromkeys(selected_ids))

    errors: list[str] = []
    check_frozen_hashes(errors)
    parsed = check_ast_dag_and_layers(errors)
    check_lazy_imports(parsed, errors)
    check_public_signatures(parsed, errors)

    changes, patch = collect_changes(args.base)
    check_hygiene(patch, errors)

    if selected_ids:
        unknown = [tid for tid in selected_ids if tid not in tasks]
        if unknown:
            print(f"[HARNESS FAIL] Unknown task ID(s): {', '.join(unknown)}", file=sys.stderr)
            return 2
        merged_task = _merge_task_specs(tasks, selected_ids)
        check_file_bounds(merged_task, changes, require_changes=args.require_changes, errors=errors)
        if args.run_tests and not errors:
            run_scoped_tests(merged_task, errors)

    if errors:
        print("\n================ HARNESS VERIFICATION FAILED ================", file=sys.stderr)
        for item in errors:
            print(f" - {item}", file=sys.stderr)
        print("=============================================================", file=sys.stderr)
        return 1

    label = "+".join(selected_ids) if selected_ids else "BASELINE-INVARIANT-CHECK"
    print(f"[HARNESS PASS] {label}: all architectural, file-boundary, and hygiene gates passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
