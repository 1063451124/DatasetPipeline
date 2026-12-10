"""Isolated background probe processes and bounded log polling."""
from dataclasses import dataclass
from pathlib import Path
import json
import subprocess
import sys
from uuid import uuid4


@dataclass(frozen=True)
class Task:
    task_id: str
    log_path: Path
    result_path: Path
    process: subprocess.Popen

    @property
    def pid(self):
        return self.process.pid


def start_task(arguments: list[str], output_root: str | Path) -> Task:
    directory = Path(output_root).expanduser().resolve() / ".tasks"
    directory.mkdir(parents=True, exist_ok=True)
    task_id = uuid4().hex
    log_path = directory / f"{task_id}.stderr.log"
    result_path = directory / f"{task_id}.stdout.json"
    with log_path.open("wb") as log, result_path.open("wb") as result:
        process = subprocess.Popen([sys.executable, "-m", "schema_probe", *arguments],
                                   stdout=result, stderr=log, start_new_session=True)
    return Task(task_id, log_path, result_path, process)


def poll_task(task: Task, offset: int = 0) -> dict:
    returncode = task.process.poll()
    with task.log_path.open("rb") as stream:
        stream.seek(offset)
        # Retain at most the newest 64 KiB even if the reader fell behind.
        size = task.log_path.stat().st_size
        if size - offset > 65536:
            stream.seek(size - 65536)
        log = stream.read(65536).decode("utf-8", errors="replace")
        offset = stream.tell()
    result = None
    if returncode == 0:
        try:
            with task.result_path.open(encoding="utf-8") as stream:
                result = json.load(stream)
        except (OSError, ValueError):
            result = None
    return {"running": returncode is None, "returncode": returncode,
            "log": log, "offset": offset, "result": result}
