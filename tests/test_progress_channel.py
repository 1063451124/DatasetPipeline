import json
import os
import time
import signal
import subprocess
import sys
import threading
import asyncio

import pytest

from schema_probe.progress import Progress
from schema_probe.task import read_task, stop_task, start_task, poll_task


def test_start_errors_are_visible(monkeypatch, tmp_path, capsys):
    from schema_probe import notebook
    ui = notebook.notebook_ui(tmp_path, dataset_name='x', catalog='db')
    card = ui.children[-1].children[0]
    ui.children[9].click()
    assert '无法启动扫描：请先填写输入文件路径' in card.value and '#d32f2f' in card.value
    ui.children[0].value = 'input.csv'
    def fail(*args, **kwargs):
        raise OSError('launch unavailable')
    monkeypatch.setattr(notebook, 'start_scan', fail)
    ui.children[9].click()
    assert '启动扫描失败：OSError: launch unavailable' in card.value and '#d32f2f' in card.value
    assert '无法启动扫描' in capsys.readouterr().out


def test_notebook_callbacks_report_to_card(monkeypatch, tmp_path):
    from schema_probe import notebook
    ui = notebook.notebook_ui(tmp_path, dataset_name='x', catalog='db')
    card, controls = ui.children[-1].children[:2]
    ui.children[10].click()
    assert '请先选择或生成报告' in card.value
    ui.children[0].value = 'input.csv'
    monkeypatch.setattr(notebook, 'inspect_selection', lambda *args, **kwargs: None)
    ui.children[8].click()
    assert '没有可复用的历史报告' in card.value
    controls.children[0].value = 'a' * 32
    monkeypatch.setattr(notebook, 'stop_task', lambda *args: True)
    controls.children[2].click()
    assert '已请求停止' in card.value


def test_early_child_exit_shows_full_traceback(monkeypatch, tmp_path):
    from schema_probe import notebook
    class Task:
        pid = 12345
        log_path = tmp_path / 'stderr.log'
        result_path = tmp_path / 'stdout.json'
    Task.log_path.write_text('Traceback (most recent call last):\nRuntimeError: broken\n', encoding='utf8')
    Task.result_path.write_text('early stdout', encoding='utf8')
    class Status:
        def __enter__(self): return self
        def __exit__(self, *args): pass
    class Card:
        value = ''
    monkeypatch.setattr(notebook, 'poll_scan', lambda *_: dict(
        running=False, returncode=2, result=None, offset=0, log='', progress=None))
    card = Card()
    asyncio.run(notebook._monitor(Task(), Status(), None, {'generation': 1}, 1, card))
    assert '#d32f2f' in card.value and 'PID 12345' in card.value and '退出码 2' in card.value
    assert 'Traceback (most recent call last)' in card.value and 'RuntimeError: broken' in card.value
    assert 'early stdout' in card.value


def test_cli_error_snapshot_contains_redacted_details(monkeypatch, tmp_path):
    from schema_probe import __main__, runner
    path = tmp_path / 'status.json'
    monkeypatch.setenv('PROBE_PROGRESS_PATH', str(path))
    monkeypatch.setenv('PROBE_TASK_ID', 'a' * 32)
    def fail(*args, **kwargs):
        raise ValueError('connection postgresql://alice:secret@host/db failed')
    monkeypatch.setattr(runner, 'run_probe', fail)
    with pytest.raises(ValueError):
        __main__.main(['scan', 'input.csv', '--output', str(tmp_path), '--dataset-name', 'x', '--catalog', 'db'])
    state = json.loads(path.read_text(encoding='utf8'))
    assert state['error'] == 'ValueError: connection postgresql://alice:***@host/db failed'
    assert state['state'] == 'failed'


def test_notebook_progress_and_failure_logs(monkeypatch, capsys):
    from schema_probe import notebook
    class Status:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def clear_output(self, **kwargs): pass
    progress = dict(task_id='a' * 32, phase='scan', state='failed', alive=False,
                    bytes_read=1024, shards_done=0, shards_total=1, rows_scanned=4,
                    mb_per_second=1.5, rows_per_second=2.5, elapsed_seconds=3.0,
                    heartbeat='now', error='RuntimeError')
    formatted = notebook._format_progress(progress)
    assert '阶段 scan' in formatted and '1.50 MB/s' in formatted and '心跳 now' in formatted
    monkeypatch.setattr(notebook, 'poll_scan', lambda *_: dict(
        running=False, returncode=1, result=None, offset=7, log='failure details\n', progress=progress))
    asyncio.run(notebook._monitor(None, Status(), None, {'generation': 1}, 1))
    output = capsys.readouterr().out
    assert '错误摘要：RuntimeError' in output and 'failure details' in output


def test_scan_stdout_is_reserved_for_json():
    script = ("import os,json; from schema_probe.__main__ import _scan_output_to_stderr\n"
              "with _scan_output_to_stderr():\n"
              " os.write(1,b'native progress\\n')\n"
              " print('python progress')\n"
              "print(json.dumps({'ok':True}))\n")
    process = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True, check=True)
    assert json.loads(process.stdout) == {'ok': True}
    assert 'native progress' in process.stderr and 'python progress' in process.stderr


def test_task_prepends_package_root(monkeypatch, tmp_path):
    from pathlib import Path
    from schema_probe import task
    seen = {}
    class FakeProcess:
        pid = 12
    def spawn(*args, **kwargs):
        seen.update(kwargs)
        return FakeProcess()
    monkeypatch.setenv('PYTHONPATH', 'old-package-path')
    monkeypatch.setattr(task.subprocess, 'Popen', spawn)
    task.start_task(['audit', 'x'], tmp_path)
    paths = seen['env']['PYTHONPATH'].split(os.pathsep)
    assert paths[0] == str(Path(task.__file__).resolve().parents[1])
    assert paths[1] == 'old-package-path'


def test_notebook_single_root_and_refresh(monkeypatch, tmp_path):
    import IPython.display
    from schema_probe import notebook
    calls = []
    monkeypatch.setattr(IPython.display, 'display', lambda *args: calls.append(args))
    ui = notebook.notebook_ui(tmp_path, dataset_name='x', catalog='db')
    assert len(ui.children) == 13 and not calls
    card, controls = ui.children[-1].children[:2]
    output = ui.children[-1].children[-1]
    identifier, refresh, stop = controls.children
    identifier.value = 'a' * 32
    state = dict(task_id=identifier.value, phase='scan', state='running', alive=True,
                 bytes_read=123, shards_done=1, shards_total=3, rows_scanned=42,
                 mb_per_second=1.5, rows_per_second=2.5, elapsed_seconds=8.0, heartbeat='now')
    monkeypatch.setattr(notebook, 'read_task', lambda *_: state)
    log_dir = tmp_path / '.tasks'
    log_dir.mkdir()
    (log_dir / (identifier.value + '.stderr.log')).write_text('START <partition>', encoding='utf8')
    monkeypatch.setattr(asyncio, 'create_task', lambda coroutine: coroutine.close())
    refresh.click()
    assert all(s in card.value for s in ('阶段 scan', '字节 123', '分片 1/3', '行 42',
                                        '1.50 MB/s', '2.5 rows/s', '耗时 8.0s', '心跳 now', '存活 True'))
    assert 'START &lt;partition&gt;' in card.value


def test_reconnect_completed_report_renders_summary(monkeypatch, tmp_path):
    from schema_probe import notebook
    from schema_probe.runner import run_probe
    source = tmp_path / 'input.csv'
    source.write_text('id\n1\n', encoding='utf8')
    result = run_probe(str(source), tmp_path / 'output', dataset_name='重连',
                       catalog=str(tmp_path / 'catalog.duckdb'))
    ui = notebook.notebook_ui(tmp_path, dataset_name='重连', catalog='db', jupyter_root=tmp_path)
    card, controls = ui.children[-1].children[:2]
    identifier, refresh, _ = controls.children
    identifier.value = 'a' * 32
    state = dict(task_id=identifier.value, phase='completed', state='completed', alive=False,
                 bytes_read=3, shards_done=1, shards_total=1, rows_scanned=1,
                 mb_per_second=1.0, rows_per_second=2.0, elapsed_seconds=1.0,
                 heartbeat='now', result=result)
    monkeypatch.setattr(notebook, 'read_task', lambda *_: state)
    displayed = []
    monkeypatch.setattr(notebook, '_report_display', lambda *args: displayed.append(args[0]))
    refresh.click()
    assert 'href="/files/output/' in card.value and '探查行数：1' in card.value
    assert displayed == [result['report_path']]


def test_monitor_updates_html_on_each_poll_and_retries(monkeypatch):
    from schema_probe import notebook
    class Status:
        def __enter__(self): return self
        def __exit__(self, *args): pass
    class Card:
        value = ''
    card = Card()
    base = dict(task_id='a' * 32, phase='scan', state='running', alive=True,
                bytes_read=10, shards_done=0, shards_total=2, rows_scanned=5,
                mb_per_second=1.5, rows_per_second=2.5, elapsed_seconds=3.0, heartbeat='now')
    states = iter([OSError('temporary'),
                   dict(running=True, returncode=None, result=None, offset=0, log='', progress=base),
                   dict(running=False, returncode=1, result=None, offset=0, log='',
                        progress=base | {'bytes_read': 20, 'state': 'failed', 'alive': False})])
    def poll(*_):
        state = next(states)
        if isinstance(state, Exception): raise state
        return state
    observed = []
    async def sleep(_):
        observed.append(card.value)
    monkeypatch.setattr(notebook, 'poll_scan', poll)
    monkeypatch.setattr(asyncio, 'sleep', sleep)
    asyncio.run(notebook._monitor(None, Status(), None, {'generation': 1}, 1, card))
    assert '字节 10' in observed[-1] and '字节 20' in card.value


def test_monitor_completion_renders_report_link_and_summary(monkeypatch, tmp_path):
    from schema_probe import notebook
    from schema_probe.runner import run_probe
    source = tmp_path / 'input.csv'
    source.write_text('id\n1\n2\n', encoding='utf8')
    result = run_probe(str(source), tmp_path / 'output', dataset_name='示例',
                       catalog=str(tmp_path / 'catalog.duckdb'))
    class Status:
        def __enter__(self): return self
        def __exit__(self, *args): pass
    class Card:
        value = ''
    state = dict(task_id='a' * 32, phase='completed', state='completed', alive=False,
                 bytes_read=10, shards_done=1, shards_total=1, rows_scanned=2,
                 mb_per_second=1.0, rows_per_second=2.0, elapsed_seconds=3.0, heartbeat='now')
    monkeypatch.setattr(notebook, 'poll_scan', lambda *_: dict(
        running=False, returncode=0, result=result, offset=0, log='', progress=state))
    monkeypatch.setattr(notebook, '_report_display', lambda *_: None)
    card = Card()
    asyncio.run(notebook._monitor(None, Status(), tmp_path, {'generation': 1}, 1, card))
    assert 'href="/files/output/' in card.value
    assert '数据集：示例' in card.value and '探查行数：2' in card.value
    assert result['observation_id'] in card.value and '阶段 completed' in card.value


@pytest.mark.parametrize('state,changed,expected', [
    (dict(running=False, returncode=1, result=None, offset=3, log='bad'), False, '扫描失败，退出码 1'),
    (dict(running=False, returncode=0, result=None, offset=0, log=''), False, '扫描失败：任务未返回报告路径'),
    (dict(running=False, returncode=0, result={'report_path': 'fake.json'}, offset=0, log=''), True, '表单已更改，请重新检查或扫描'),
])
def test_monitor_terminal_messages_render_without_progress(monkeypatch, state, changed, expected):
    from schema_probe import notebook
    class Status:
        def __enter__(self): return self
        def __exit__(self, *args): pass
    class Card:
        value = ''
    monkeypatch.setattr(notebook, 'poll_scan', lambda *_: state)
    current = {'generation': 1, 'snapshot': 'old', 'form_snapshot': lambda: 'new' if changed else 'old'}
    card = Card()
    asyncio.run(notebook._monitor(None, Status(), None, current, 1, card))
    assert expected in card.value
    if state['log']:
        assert state['log'] in card.value


def test_atomic_snapshot_throttle_and_heartbeat(tmp_path):
    task_id = 'a' * 32
    path = tmp_path / '.tasks' / (task_id + '.status.json')
    progress = Progress(path, task_id)
    first = json.loads(path.read_text())
    progress.emit(phase='scan', rows_scanned=100, bytes_read=1000)
    assert json.loads(path.read_text()) == first
    progress.emit(force=True)
    current = read_task(tmp_path, task_id)
    assert current['alive'] and current['phase'] == 'scan'
    assert current['rows_per_second'] > 0 and current['mb_per_second'] > 0
    time.sleep(3.2)
    heartbeat = json.loads(path.read_text())
    assert heartbeat['heartbeat'] != first['heartbeat']
    assert heartbeat['mb_per_second'] == current['mb_per_second']
    assert heartbeat['rows_per_second'] == current['rows_per_second']
    progress.finish('completed', result={'ok': True})
    assert read_task(tmp_path, task_id)['result'] == {'ok': True}


def test_missing_or_invalid_task(tmp_path):
    assert read_task(tmp_path, 'b' * 32) is None
    directory = tmp_path / '.tasks'
    directory.mkdir()
    (directory / ('b' * 32 + '.status.json')).write_text('{', encoding='utf8')
    assert read_task(tmp_path, 'b' * 32) is None
    assert not stop_task(tmp_path, 'b' * 32)
    with pytest.raises(ValueError):
        read_task(tmp_path, '../escape')


def test_snapshot_readers_never_observe_partial_json(tmp_path):
    path = tmp_path / '.tasks' / ('d' * 32 + '.status.json')
    progress = Progress(path, 'd' * 32)
    def writer():
        for n in range(100):
            progress.emit(force=True, rows_scanned=n)
    thread = threading.Thread(target=writer)
    thread.start()
    while thread.is_alive():
        assert isinstance(json.loads(path.read_text(encoding='utf8'))['rows_scanned'], int)
    thread.join()
    progress.finish('completed')


@pytest.mark.skipif(not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'),
                    reason='safe process control requires Linux pidfds')
def test_stop_and_reconnect_detect_exit(tmp_path):
    task_id = 'c' * 32
    path = tmp_path / '.tasks' / (task_id + '.status.json')
    script = ('import time,sys; from schema_probe.progress import Progress; '
              'p=Progress(sys.argv[1], sys.argv[2]); p.emit(force=True, ready=True); time.sleep(60)')
    process = subprocess.Popen([sys.executable, '-c', script, str(path), task_id])
    try:
        deadline = time.monotonic() + 20
        while (not path.exists() or not read_task(tmp_path, task_id).get('ready')) and time.monotonic() < deadline:
            time.sleep(.05)
        assert read_task(tmp_path, task_id)['alive']
        assert stop_task(tmp_path, task_id)
        process.wait(timeout=10)
        state = read_task(tmp_path, task_id)
        assert not state['alive'] and state['state'] == 'failed'
        assert not stop_task(tmp_path, task_id)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


@pytest.mark.skipif(not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'),
                    reason='safe process control requires Linux pidfds')
def test_real_scan_stops_and_reports_terminal_state(tmp_path):
    source = tmp_path / 'large.csv'
    with source.open('w') as stream:
        stream.write('id,value\n')
        for n in range(100_000):
            stream.write(f'{n},some text\n')
    task = start_task(['scan', str(source), '--output', str(tmp_path / 'out'),
                       '--catalog', str(tmp_path / 'metadata.db'), '--dataset-name', 'synthetic'], tmp_path / 'out')
    try:
        deadline = time.monotonic() + 30
        state = None
        while time.monotonic() < deadline:
            state = read_task(tmp_path / 'out', task.task_id)
            if state and state['alive'] and state['ready']:
                break
            time.sleep(.05)
        assert state and stop_task(tmp_path / 'out', task.task_id)
        task.process.wait(timeout=30)
        state = read_task(tmp_path / 'out', task.task_id)
        assert state['state'] == 'stopped' and not state['alive']
        assert not poll_task(task)['running']
    finally:
        if task.process.poll() is None:
            task.process.kill()
            task.process.wait()
