"""Single-use private worker channel. No secrets in argv, inherited environment or logs."""

import json
import os
import re
import select
import struct
import subprocess
import sys
import threading
import time
from dataclasses import asdict

from .models import canonical
from .run_control import RunControl
from .state import ACTIVE

LIMIT = 65536


def _transfer(fd, size, data=None):
    deadline = time.monotonic() + 10
    os.set_blocking(fd, False)
    buf = bytearray()
    sent = 0
    while sent < size:
        read, write, _ = select.select(
            [fd] if data is None else [],
            [] if data is None else [fd],
            [],
            max(0, deadline - time.monotonic()),
        )
        if read:
            block = os.read(fd, size - sent)
            if not block:
                raise ValueError("Truncated worker packet")
            buf.extend(block)
            sent += len(block)
        elif write:
            sent += os.write(fd, data[sent:])
        else:
            raise TimeoutError("Worker channel timeout")
    return bytes(buf)


def receive(stream, run, request):
    with stream:
        fd = stream.fileno()
        size = struct.unpack("!I", _transfer(fd, 4))[0]
        if not 0 < size <= LIMIT:
            raise ValueError("Invalid worker packet length")
        data = json.loads(_transfer(fd, size).decode())
        if not select.select([fd], [], [], 10)[0] or os.read(fd, 1):
            raise ValueError("Trailing worker data")
    if data["version"] != 1 or data["run"] != run or data["request"] != request:
        raise ValueError("Invalid worker packet")
    return data


def run_lock(root, run):
    from filelock import FileLock

    if not re.fullmatch(r"[0-9a-f]{32}", run):
        raise ValueError("Invalid run ID")
    path = root / "runs" / run
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return FileLock(path / "run.lock", timeout=0)


def launch(store, root, run, connection, request, expected, budget):
    from filelock import Timeout

    if not isinstance(request, str) or not re.fullmatch(r"[\w.][\w.-]{0,127}", request):
        raise ValueError("Invalid request ID")
    payload = canonical(
        dict(
            version=1,
            run=run,
            request=request,
            root=str(root),
            control=asdict(store.control),
            target=connection.value,
        )
    ).encode()
    if len(payload) > LIMIT:
        raise ValueError("Worker packet exceeds 64 KiB")
    store.get_run(run)
    lock = run_lock(root, run)
    try:
        with lock:
            c = RunControl(store, run)
            if not c.register(request, expected, budget):
                return store.get_run(run)
    except Timeout:
        c = RunControl(store, run)
        reg = c.cursor.get("registration", {})
        if (
            c.state.request_id == request
            and c.state.budget != budget
            or reg.get("request") == request
            and reg["budget"] != budget
        ):
            raise ValueError("Start request conflict")
        if c.state.status not in ACTIVE and request not in (reg.get("request"), c.state.request_id):
            raise ValueError("Run already claimed")
        return store.get_run(run)
    argv = [sys.executable, "-m", "ingestion._worker", "--run-id", run, "--request-id", request]
    env = {k: os.environ[k] for k in ("PATH", "LANG", "LC_ALL", "SYSTEMROOT") if k in os.environ}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    process = subprocess.Popen(
        argv,
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        start_new_session=True,
        env=env,
        shell=False,
    )
    threading.Thread(target=process.wait, daemon=True).start()
    packet = struct.pack("!I", len(payload)) + payload
    try:
        with process.stdin:
            _transfer(process.stdin.fileno(), len(packet), packet)
    except OSError:
        raise RuntimeError("Worker channel failed") from None
    deadline = time.monotonic() + 15
    while True:
        row = store.load_run(run)
        if row["cursor"].get("request_id") == request and (
            row["owner"] != c.state.owner_id or row["summary"].status not in ACTIVE
        ):
            return row["summary"]
        if process.poll() is not None or time.monotonic() > deadline:
            try:
                with lock:
                    latest = store.load_run(run)
                    if latest["cursor"].get("registration", {}).get("request") == request:
                        store.update_run(
                            run,
                            latest["summary"].revision,
                            None,
                            status="failed",
                            reason_code="WORKER_START",
                            cursor_and_schema_json=c.cursor,
                        )
                        return store.get_run(run)
            except Timeout:
                return store.get_run(run)
            raise RuntimeError("Worker claim unconfirmed")
        time.sleep(0.05)
