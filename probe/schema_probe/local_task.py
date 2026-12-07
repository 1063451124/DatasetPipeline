"""Start, inspect, and stop a detached local scan process."""
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

from .report import _atomic_json


def _process_identity(pid: int) -> str | None:
    try:
        status = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return status[19] if status[0] != "Z" else None
    except (OSError, IndexError):
        return None


def start_task(run_dir: str) -> None:
    run = Path(run_dir).resolve()
    if not (run / "run.json").is_file():
        raise ValueError(f"Unrecognized Probe run: {run}")
    with (run / ".task.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        status = task_status(str(run))
        if status["active"]:
            raise RuntimeError(f"Scan is already active: {run}")
        if status["status"] == "completed":
            return
        env = os.environ.copy()
        project = str(Path(__file__).resolve().parents[1])
        env["PYTHONPATH"] = os.pathsep.join(filter(None, (project, env.get("PYTHONPATH", ""))))
        with (run / "scan.log").open("ab", buffering=0) as log:
            process = subprocess.Popen(
                [sys.executable, "-B", "-m", "schema_probe", "resume", str(run)],
                cwd=run, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            _atomic_json(run / "process.json", {"pid": process.pid, "start": _process_identity(process.pid)})


def task_status(run_dir: str) -> dict:
    run = Path(run_dir).resolve()
    state = json.loads((run / "run.json").read_text(encoding="utf-8"))
    try:
        process = json.loads((run / "process.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        process = {}
    pid = process.get("pid")
    identity = process.get("start")
    own_process = bool(pid and identity and _process_identity(pid) == identity)
    active = own_process
    if not active and (run / ".scan.lock").exists():
        with (run / ".scan.lock").open("r") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                active = True
    status = state["status"]
    if own_process and status in ("pending", "failed", "interrupted"):
        status = "starting"
    if status == "running" and not active:
        status = "interrupted"
    try:
        with (run / "scan.log").open("rb") as stream:
            size = stream.seek(0, os.SEEK_END)
            stream.seek(max(0, size - 24_000))
            log = stream.read().decode("utf-8", errors="replace")
    except FileNotFoundError:
        log = ""
    return {
        "run_dir": str(run), "status": status, "active": active,
        "completed_partitions": state["completed_partitions"], "total_partitions": len(state["paths"]),
        "current_partition": state.get("current_partition"), "error": state.get("error"), "log": log,
        **state.get("result", {}),
    }


def stop_task(run_dir: str) -> None:
    run = Path(run_dir).resolve()
    try:
        process = json.loads((run / "process.json").read_text(encoding="utf-8"))
        if process["start"] is not None and _process_identity(process["pid"]) == process["start"]:
            os.kill(process["pid"], signal.SIGTERM)
    except (FileNotFoundError, ProcessLookupError):
        return
