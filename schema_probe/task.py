"""Background probe processes and log polling."""
from dataclasses import dataclass
from pathlib import Path
import subprocess
import sys

import psutil


@dataclass(frozen=True)
class Task:
    pid: int
    create_time: float
    log_path: Path


def start_task(arguments: list[str], log_path: str | Path) -> Task:
    path = Path(log_path).expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("ab") as stream:
        process = subprocess.Popen([sys.executable, "-m", "schema_probe", *arguments],
                                   stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
    return Task(process.pid, psutil.Process(process.pid).create_time(), path)


def task_running(task: Task) -> bool:
    try:
        process = psutil.Process(task.pid)
        return process.create_time() == task.create_time and process.is_running() and process.status() != psutil.STATUS_ZOMBIE
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        return False


def read_log(task: Task, offset: int = 0) -> tuple[str, int]:
    with task.log_path.open("rb") as stream:
        stream.seek(offset)
        content = stream.read()
        return content.decode("utf-8", errors="replace"), stream.tell()
