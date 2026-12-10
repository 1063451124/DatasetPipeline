import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from dataset_catalog.postgres_store import PostgresCatalog, _encode_jsonb, _decode_jsonb
from schema_probe.runner import run_probe


@pytest.fixture
def scanned(tmp_path):
    source = tmp_path / 'source.csv'
    source.write_text('"x,y",name\n1,hello\n1,world\n', encoding='utf-8')
    result = run_probe(str(source), tmp_path / 'out', dataset_name='x',
                       catalog=str(tmp_path / 'db.duckdb'), id_inputs=[['x,y']])
    return Path(result['report_path'])


@pytest.mark.parametrize('mutation', ['version', 'excess', 'checks', 'fields', 'nan', 'coverage', 'observation_id', 'zero_duplicates'])
def test_bad_reports_are_audited_as_json(scanned, tmp_path, mutation):
    data = json.loads(scanned.read_text())
    if mutation == 'version':
        del data['report_schema_version']
    elif mutation == 'excess':
        data['id_duplicate_check']['checks'][0]['excess_rows'] = -1
    elif mutation == 'checks':
        data['id_duplicate_check']['checks'] = []
    elif mutation == 'fields':
        data['partitions'][0]['fields'] = {}
    elif mutation == 'nan':
        data['scan']['attempt_seconds'] = float('nan')
    elif mutation == 'observation_id':
        data['observation_id'] = 123
    elif mutation == 'zero_duplicates':
        check = data['id_duplicate_check']['checks'][0]
        check.update(duplicate_values=0, duplicate_rows=2, excess_rows=2)
    else:
        data['fields']['x,y']['numeric']['coverage'] = []
    report = tmp_path / 'bad.json'
    report.write_text(json.dumps(data))
    result = subprocess.run([sys.executable, '-m', 'schema_probe', 'audit', str(report)],
                            capture_output=True, text=True)
    assert result.returncode == 1, result.stderr
    response = json.loads(result.stdout, parse_constant=lambda x: (_ for _ in ()).throw(ValueError(x)))
    assert response['valid'] is False and response['errors']


def test_notebook_does_not_bind_corrupt_cached_report(scanned, tmp_path, monkeypatch, capsys):
    import IPython.display
    from types import SimpleNamespace
    from schema_probe import notebook
    original = json.loads(scanned.read_text())
    match = SimpleNamespace(report_path=str(scanned), observation_id=original['observation_id'], report_json=original)
    scanned.write_text('{corrupted')
    monkeypatch.setattr(IPython.display, 'display', lambda *_: None)
    monkeypatch.setattr(notebook, 'inspect_selection', lambda *a, **kw: match)
    monkeypatch.setattr(notebook, '_report_display', lambda *a: pytest.fail('corrupt report displayed'))
    monkeypatch.setattr('schema_probe.export_xlsx.export_review_xlsx', lambda *a: pytest.fail('corrupt report exported'))
    ui = notebook.notebook_ui(tmp_path, dataset_name='x', catalog='db')
    ui.children[0].value = 'input.csv'
    ui.children[8].click()
    ui.children[10].click()
    text = capsys.readouterr().out
    assert '历史报告磁盘文件缺失或损坏，请点击开始扫描以从台账自动恢复' in text
    assert '请先选择或生成报告' in text


def test_postgres_codec_and_lock():
    value = {'normal': ['hello', 2], 'nul': 'a\0雪', 'nested': {'__dataset_catalog_jsonb__': ['string', 'bad']}, 'k\0': 'v'}
    encoded = _encode_jsonb(value)
    assert '\\u0000' not in json.dumps(encoded)
    assert _decode_jsonb(encoded) == value
    assert _encode_jsonb({'normal': ['abc', 2]}) == {'normal': ['abc', 2]}
    statements = []
    class Connection:
        def execute(self, sql):
            statements.append(sql)
    catalog = PostgresCatalog('unused')
    catalog._run = lambda operation: operation(Connection())
    catalog.ensure_schema()
    assert statements[0] == 'SELECT pg_advisory_xact_lock(718293645102938475)'
    assert statements[1].strip().startswith('CREATE SCHEMA')


def test_excel_strings(tmp_path):
    from openpyxl import load_workbook
    from schema_probe.export_xlsx import export_review_xlsx, import_review_xlsx
    source = tmp_path / 'data.csv'
    source.write_text('"=1+1",#N/A\n=2+2,plain\n')
    result = run_probe(str(source), tmp_path / 'out', dataset_name='excel', catalog=str(tmp_path / 'db.duckdb'))
    report = Path(result['report_path'])
    path = export_review_xlsx(report)
    book = load_workbook(path)
    sheet = book['字段报告']
    assert [(sheet[f'A{i}'].value, sheet[f'A{i}'].data_type) for i in (2, 3)] == [('=1+1', 's'), ('#N/A', 's')]
    assert any(cell.value == '=2+2' and cell.data_type == 's' for row in book['证据'] for cell in row)
    sheet['C2'] = '描述'
    book.save(path)
    book.close()
    reviewed, count = import_review_xlsx(report, path.read_bytes())
    assert count == 1 and json.loads(reviewed.read_text())['fields']['=1+1']['description'] == '描述'


def test_task_isolation_and_reaping(tmp_path):
    from schema_probe.task import start_task, poll_task
    source = tmp_path / 'in.csv'
    source.write_text('x\n1\n')
    args = ['scan', str(source), '--output', str(tmp_path / 'out'), '--dataset-name', 't', '--catalog', str(tmp_path / 'db')]
    first = start_task(args, tmp_path / 'out')
    while poll_task(first)['running']:
        time.sleep(.05)
    assert poll_task(first)['returncode'] == 0
    second = start_task(['audit', str(tmp_path / 'missing')], tmp_path / 'out')
    while poll_task(second)['running']:
        time.sleep(.05)
    assert poll_task(second)['returncode'] != 0
    assert second.process.returncode is not None
    assert first.result_path != second.result_path and first.log_path != second.log_path


def test_stale_monitor_cannot_replace_current(monkeypatch):
    from schema_probe import notebook
    class Status:
        def __enter__(self): return self
        def __exit__(self, *args): pass
    current = {'generation': 2, 'report': None}
    monkeypatch.setattr(notebook, 'poll_scan', lambda *a: {'running': False, 'returncode': 0, 'result': {'report_path': 'old'}, 'offset': 0, 'log': ''})
    monkeypatch.setattr(notebook, '_report_display', lambda *a: pytest.fail('stale report displayed'))
    asyncio.run(notebook._monitor(None, Status(), None, current, 1))
    assert current['report'] is None


@pytest.mark.parametrize('selection', ['directory', 'glob'])
def test_cli_single_selection(tmp_path, selection):
    inputs = tmp_path / 'input'
    inputs.mkdir()
    (inputs / 'a.csv').write_text('"x,y"\n1\n1\n')
    value = str(inputs if selection == 'directory' else inputs / '*.csv')
    command = [sys.executable, '-m', 'schema_probe', 'scan', value, '--output', str(tmp_path / 'out'),
               '--dataset-name', 'x', '--catalog', str(tmp_path / 'db'), '--id-input', '"x,y"']
    result = subprocess.run(command, text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    report = json.loads(Path(json.loads(result.stdout)['report_path']).read_text())
    assert report['id_duplicate_check']['input_groups'] == [['x,y']]


def test_long_parquet_struct(tmp_path):
    import duckdb
    from schema_probe.profilers.parquet import profile_parquet_partition
    connection = duckdb.connect()
    connection.execute("CREATE TABLE data AS SELECT {'a': repeat('x', 70000)} AS s")
    part = profile_parquet_partition(connection, 'data', ['s'], 'p')
    assert part.fields['s'].nested.limited
    assert part.fields['s'].nested.skipped_cells == 1


@pytest.mark.skipif(not os.environ.get('TEST_POSTGRES_DSN'), reason='TEST_POSTGRES_DSN not set')
def test_postgres_concurrent_schema_and_nul_csv(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from uuid import uuid4
    dsn = os.environ['TEST_POSTGRES_DSN']
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda _: PostgresCatalog(dsn).ensure_schema(), range(8)))
    source = tmp_path / 'nul.csv'
    source.write_bytes(b'x\na\x00b\n')
    result = run_probe(str(source), tmp_path / 'out', dataset_name=uuid4().hex, catalog=dsn,
                       force_rescan=True)
    report = json.loads(Path(result['report_path']).read_text())
    observation = PostgresCatalog(dsn).get_observation(result['observation_id'])
    assert observation.report_json == report
    assert '\x00' in json.dumps(observation.report_json, ensure_ascii=False).replace('\\u0000', '\x00')


def test_notebook_success_then_failure_clears_report(tmp_path, monkeypatch, capsys):
    import IPython.display
    from schema_probe import notebook
    displayed = []
    monkeypatch.setattr(IPython.display, 'display', lambda *_: None)
    monkeypatch.setattr(notebook, '_report_display', lambda path, *_: displayed.append(path))
    monkeypatch.setattr(notebook, 'start_scan', lambda *a, **kw: object())
    states = iter([
        {'running': False, 'returncode': 0, 'result': {'report_path': 'first.json'}, 'offset': 0, 'log': ''},
        {'running': False, 'returncode': 2, 'result': None, 'offset': 3, 'log': 'error'},
    ])
    monkeypatch.setattr(notebook, 'poll_scan', lambda *a: next(states))
    monkeypatch.setattr(asyncio, 'create_task', lambda coroutine: asyncio.run(coroutine))
    monkeypatch.setattr('schema_probe.export_xlsx.export_review_xlsx', lambda path: pytest.fail('stale report exported'))
    ui = notebook.notebook_ui(tmp_path, dataset_name='x', catalog='db')
    ui.children[0].value = 'input.csv'
    ui.children[9].click()
    ui.children[9].click()
    ui.children[10].click()
    assert displayed == ['first.json']
    text = capsys.readouterr().out
    assert '扫描失败' in text and 'error' in text and '请先选择或生成报告' in text


def test_monitor_streams_progress_before_completion(monkeypatch, capsys):
    from schema_probe import notebook

    class Status:
        def __enter__(self): return self
        def __exit__(self, *args): pass

    states = iter([
        {'running': True, 'returncode': None, 'result': None, 'offset': 7, 'log': 'part 1\n'},
        {'running': False, 'returncode': 1, 'result': None, 'offset': 13, 'log': 'error\n'},
    ])
    monkeypatch.setattr(notebook, 'poll_scan', lambda *a: next(states))

    async def check_progress(_):
        assert capsys.readouterr().out == 'part 1\n'

    monkeypatch.setattr(asyncio, 'sleep', check_progress)
    current = {'generation': 1, 'report': None}
    asyncio.run(notebook._monitor(None, Status(), None, current, 1))
    assert capsys.readouterr().out == 'error\n扫描失败，退出码 1\n'
    assert current['report'] is None
