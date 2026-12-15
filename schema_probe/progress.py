"""Atomic, throttled task snapshots; independent of any user interface."""
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from datetime import datetime, timezone


def process_identity(pid):
    try:
        text = Path(f'/proc/{pid}/stat').read_text()
        fields = text[text.rfind(')') + 2:].split()
        return None if fields[0] == 'Z' else fields[19]
    except (OSError, IndexError):
        return None


class Progress:
    def __init__(self, path, task_id):
        self.path = Path(path)
        self.lock = threading.Lock()
        self.started = time.monotonic()
        self.last_write = 0.0
        self.fingerprint_started = None
        self.scan_started = None
        self.stop_event = threading.Event()
        self.data = dict(task_id=task_id, pid=os.getpid(), process_identity=process_identity(os.getpid()), state="running", phase="starting", ready=False,
                         bytes_read=0, shards_done=0, shards_total=0, rows_scanned=0,
                         mb_per_second=0.0, rows_per_second=0.0, result=None, error=None)
        self.emit(force=True)
        self.thread = threading.Thread(target=self._heartbeat, daemon=True)
        self.thread.start()

    def emit(self, force=False, **updates):
        with self.lock:
            now = time.monotonic()
            phase = updates.get('phase')
            if phase == 'fingerprint' and self.fingerprint_started is None:
                self.fingerprint_started = now
            if phase in ('sample', 'scan') and self.scan_started is None:
                self.scan_started = now
            if updates.get('bytes_read', 0) > self.data['bytes_read']:
                started = self.fingerprint_started if self.fingerprint_started is not None else self.started
                self.data['mb_per_second'] = updates['bytes_read'] / max(now - started, 1e-9) / 1_000_000
            if updates.get('rows_scanned', 0) > self.data['rows_scanned']:
                started = self.scan_started if self.scan_started is not None else self.started
                self.data['rows_per_second'] = updates['rows_scanned'] / max(now - started, 1e-9)
            self.data.update(updates)
            if not force and now - self.last_write < 0.75:
                return
            elapsed = max(now - self.started, 1e-9)
            self.data.update(elapsed_seconds=elapsed, heartbeat=datetime.now(timezone.utc).isoformat())
            self.path.parent.mkdir(parents=True, exist_ok=True)
            name = None
            try:
                with tempfile.NamedTemporaryFile('w', encoding='utf8', dir=self.path.parent,
                                                 prefix='.progress-', delete=False) as stream:
                    name = stream.name
                    json.dump(self.data, stream, ensure_ascii=False)
                os.replace(name, self.path)
            finally:
                if name and os.path.exists(name):
                    os.unlink(name)
            self.last_write = now

    def _heartbeat(self):
        while not self.stop_event.wait(3):
            self.emit(force=True)

    def finish(self, state, result=None, error=None):
        self.stop_event.set()
        self.thread.join()
        self.emit(force=True, state=state, phase=state, result=result, error=error)
