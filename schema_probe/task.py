"""Isolated background probe processes and bounded log polling."""
from dataclasses import dataclass
from pathlib import Path
import json
import os
import signal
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
        env = os.environ.copy()
        package_root = str(Path(__file__).resolve().parents[1])
        env['PYTHONPATH'] = os.pathsep.join(filter(None, (package_root, env.get('PYTHONPATH', ''))))
        env.update(PROBE_PROGRESS_PATH=str(directory / f"{task_id}.status.json"), PROBE_TASK_ID=task_id)
        process = subprocess.Popen([sys.executable, "-m", "schema_probe", *arguments],
                                   stdout=result, stderr=log, start_new_session=True, env=env)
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
            "log": log, "offset": offset, "result": result,
            "progress": read_task(task.log_path.parent.parent, task.task_id)}


def _task_path(output_root, task_id):
    if not isinstance(task_id, str) or len(task_id) != 32 or any(c not in '0123456789abcdef' for c in task_id):
        raise ValueError("Invalid task ID")
    return Path(output_root).expanduser().resolve() / '.tasks' / f'{task_id}.status.json'


def read_task(output_root, task_id):
    from .progress import process_identity
    try:
        state = json.loads(_task_path(output_root, task_id).read_text(encoding='utf8'))
    except (OSError, json.JSONDecodeError):
        return None
    try:
        os.kill(state['pid'], 0)
        alive = True
    except (ProcessLookupError, ValueError):
        alive = False
    except PermissionError:
        alive = True
    if alive and state.get('process_identity') is not None:
        alive = process_identity(state['pid']) == state['process_identity']
    state['alive'] = alive
    if state['state'] == 'running' and not alive:
        state['state'] = state['phase'] = 'failed'
        state['error'] = 'Process exited unexpectedly'
    return state


def stop_task(output_root, task_id):
    state = read_task(output_root, task_id)
    if (not state or state['state'] != 'running' or not state['alive']
            or not state.get('ready') or state.get('process_identity') is None):
        return False
    if not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'):
        return False
    from .progress import process_identity
    try:
        fd = os.pidfd_open(state['pid'])
    except ProcessLookupError:
        return False
    try:
        if process_identity(state['pid']) != state['process_identity']:
            return False
        signal.pidfd_send_signal(fd, signal.SIGTERM)
    finally:
        os.close(fd)
    return True
