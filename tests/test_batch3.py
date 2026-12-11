import json
import os
from dataclasses import replace
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import pytest

from dataset_catalog import open_catalog
from dataset_catalog.postgres_store import _encode_jsonb, _decode_jsonb
from schema_probe import runner
from schema_probe.runner import run_probe


@pytest.fixture
def setup(tmp_path):
    source = tmp_path / 'input.csv'
    source.write_text('id,value\n1,abc\n1,def\n')
    return dict(selection=str(source), output_root=tmp_path/'out', dataset_name='batch3', catalog=str(tmp_path/'db.duckdb'))


def test_engine_upgrade_keeps_old_observation_without_reuse(setup, monkeypatch):
    monkeypatch.setattr(runner, 'ENGINE_VERSION', '3.0.0')
    old = run_probe(**setup)
    monkeypatch.setattr(runner, 'ENGINE_VERSION', '3.1.0')
    new = run_probe(**setup)
    assert not new['reused'] and old['observation_id'] != new['observation_id']
    store = open_catalog(setup['catalog'])
    assert store.get_observation(old['observation_id']).engine_version == '3.0.0'
    assert store.get_observation(new['observation_id']).engine_version == '3.1.0'


def test_post_scan_change_never_commits_checkpoint(setup, tmp_path, monkeypatch):
    source = Path(setup['selection'])
    original = runner._scan_partition
    def mutate(*args, **kwargs):
        part = original(*args, **kwargs)
        source.write_text('id,value\n1,abc\n1,changed\n2,other\n')
        return part
    monkeypatch.setattr(runner, '_scan_partition', mutate)
    run = tmp_path/'resume'
    with pytest.raises(ValueError, match='changed'):
        run_probe(**setup, run_dir=run)
    assert not list(run.glob('part-*.json'))
    source.write_text('id,value\n1,abc\n1,def\n')
    monkeypatch.setattr(runner, '_scan_partition', original)
    resumed = run_probe(**setup, run_dir=run)
    fresh = run_probe(**setup, force_rescan=True)
    resumed_data = json.loads(Path(resumed['report_path']).read_text())
    fresh_data = json.loads(Path(fresh['report_path']).read_text())
    assert resumed_data['fields'] == fresh_data['fields']
    assert resumed_data['source_files'][0]['content_identity'] == fresh_data['source_files'][0]['content_identity']


def test_recovery_path_uuid_and_symlink(tmp_path):
    with pytest.raises(ValueError):
        runner._recovery_path(tmp_path, '../outside')
    (tmp_path/'restored').symlink_to(tmp_path.parent, target_is_directory=True)
    with pytest.raises(ValueError):
        runner._recovery_path(tmp_path, str(uuid4()))


def test_ambiguous_snapshot_forces_full_hash(setup, monkeypatch):
    first = run_probe(**setup)
    store = open_catalog(setup['catalog'])
    # Retrieve the original source through its ordered-partition fingerprint.
    inputs = runner.prepare_files(runner.resolve_files(setup['selection']), sniff_rows=20480, threads=1)
    inputs, snapshot = runner._identity(inputs, store, None)
    canonical = store.find_dataset(runner.content_fingerprint(inputs.snapshots))
    store.register_dataset(replace(canonical, source_id=str(uuid4()), content_fingerprint='f'*64))
    assert store.find_dataset_by_snapshot(snapshot) is None
    calls = []
    original = runner.compute_sha256
    monkeypatch.setattr(runner, 'compute_sha256', lambda path: calls.append(path) or original(path))
    reused = run_probe(**setup)
    assert calls and reused['source_id'] == first['source_id']


def test_unmarked_old_jsonb_is_not_decoded():
    for old in ({'__dataset_catalog_jsonb__': {'x': 1}}, {'__dataset_catalog_jsonb__': ['string', 'YQ==']}):
        assert _decode_jsonb(old) == old
    value = {'x': 'a\x00b', '__dataset_catalog_jsonb__': 'literal'}
    assert _decode_jsonb(_encode_jsonb(value)) == value


def test_parquet_varchar_json_types(tmp_path):
    import duckdb
    path = tmp_path/'source.parquet'
    con = duckdb.connect()
    con.execute("COPY (SELECT '{\"k\":1}'::VARCHAR AS obj, '[\"x\",\"y\"]'::VARCHAR AS arr, '[1,2]'::VARCHAR AS ints FROM range(5)) TO ? (FORMAT PARQUET)", [str(path)])
    result = run_probe(str(path), tmp_path/'out', dataset_name='x', catalog=str(tmp_path/'db'))
    fields = json.loads(Path(result['report_path']).read_text())['fields']
    assert [fields[x]['candidate']['recommended_logical_type'] for x in ('obj', 'arr', 'ints')] == ['object<k:int8>', 'array<string>', 'array<int8>']


def test_excel_nul_evidence_and_field_mapping(tmp_path):
    from openpyxl import load_workbook
    from schema_probe.export_xlsx import export_review_xlsx, import_review_xlsx
    source = tmp_path/'nul.csv'
    source.write_bytes(b'x\na\x00b\n')
    result = run_probe(str(source), tmp_path/'out', dataset_name='x', catalog=str(tmp_path/'db'))
    report = Path(result['report_path'])
    excel = export_review_xlsx(report)
    book = load_workbook(excel)
    assert any('\\u0000' in str(c.value) for row in book['证据'] for c in row)
    book['字段报告']['C2'] = 'description'
    book.save(excel)
    book.close()
    reviewed, count = import_review_xlsx(report, excel.read_bytes())
    assert count == 1 and json.loads(reviewed.read_text())['fields']['x']['description'] == 'description'


@pytest.mark.parametrize('mutation', ['partition', 'examples', 'sample', 'candidate', 'boolean', 'huge'])
def test_audit_rejects_remaining_invariants(setup, tmp_path, mutation):
    result = run_probe(**setup, id_inputs=[['id']])
    data = json.loads(Path(result['report_path']).read_text())
    if mutation == 'partition':
        data['partitions'][0]['type_counts']['id']['integer'] += 1
    elif mutation == 'examples':
        del data['id_duplicate_check']['checks'][0]['examples']
    elif mutation == 'sample':
        data['scan']['mode'] = 'sample'
    elif mutation == 'candidate':
        data['fields']['id']['candidate']['recommended_logical_type'] = 'int2'
    elif mutation == 'boolean':
        data['fields']['id']['numeric']['coverage']['complete'] = 1
    else:
        data['scan']['attempt_seconds'] = 10**400
    report = tmp_path/'bad.json'
    report.write_text(json.dumps(data))
    proc = subprocess.run([sys.executable, '-m', 'schema_probe', 'audit', str(report)], text=True, capture_output=True)
    assert proc.returncode == 1, proc.stderr
    assert json.loads(proc.stdout)['valid'] is False


def test_form_change_blocks_export(setup, monkeypatch, tmp_path, capsys):
    import IPython.display
    from schema_probe import notebook
    result = run_probe(**setup)
    monkeypatch.setattr(IPython.display, 'display', lambda *a: None)
    monkeypatch.setattr('schema_probe.export_xlsx.export_review_xlsx', lambda *a: pytest.fail('stale export'))
    ui = notebook.notebook_ui(setup['output_root'], dataset_name='batch3', catalog=setup['catalog'])
    ui.children[0].value = setup['selection']
    ui.children[8].click()
    ui.children[0].value = str(tmp_path/'different.csv')
    ui.children[10].click()
    assert '表单已更改，请重新检查或扫描' in capsys.readouterr().out


def test_struct_and_map_do_not_fetch_native_extrema():
    import duckdb
    from schema_probe.profilers.parquet import profile_parquet_partition
    con = duckdb.connect()
    con.execute("CREATE TABLE objects AS SELECT {'k': repeat('x', 70000)} AS s, map(['a'], [repeat('y', 70000)]) AS m")
    queries = []
    class TrackingConnection:
        def execute(self, query, *args):
            queries.append(query)
            return con.execute(query, *args)
    part = profile_parquet_partition(TrackingConnection(), 'objects', ['s', 'm'], 'p')
    assert all('min(' not in query.lower() and 'max(' not in query.lower() for query in queries)
    assert part.fields['s'].nested.limited and part.fields['m'].nested.limited


def test_excel_nul_in_field_name_is_reversibly_mapped(setup, tmp_path):
    from openpyxl import load_workbook
    from schema_probe.export_xlsx import export_review_xlsx, import_review_xlsx
    result = run_probe(**setup)
    data = json.loads(Path(result['report_path']).read_text())
    old, new = 'id', 'id\x00\\u0000'
    data['columns'][0] = new
    data['fields'][new] = data['fields'].pop(old)
    data['source_files'][0]['parser']['columns'][0] = new
    for part in data['partitions']:
        part['fields'][new] = part['fields'].pop(old)
        part['type_counts'][new] = part['type_counts'].pop(old)
    report = tmp_path/'report.json'
    report.write_text(json.dumps(data))
    excel = export_review_xlsx(report)
    book = load_workbook(excel)
    book['字段报告']['C2'] = 'updated'
    book.save(excel)
    book.close()
    output, _ = import_review_xlsx(report, excel.read_bytes())
    assert json.loads(output.read_text())['fields'][new]['description'] == 'updated'


def test_scientific_small_values_recommend_numeric_text_and_pass_audit(tmp_path):
    import csv

    source = tmp_path / 'small.csv'
    with source.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(['value'])
        writer.writerows([[f'{value}e-40'] for value in range(1, 6)])
    result = run_probe(str(source), tmp_path / 'out', dataset_name='small',
                       catalog=str(tmp_path / 'catalog.duckdb'))
    report_path = Path(result['report_path'])
    report = json.loads(report_path.read_text(encoding='utf-8'))
    assert report['fields']['value']['candidate']['recommended_logical_type'] == 'numeric_text'
    audit = subprocess.run([sys.executable, '-m', 'schema_probe', 'audit', str(report_path)],
                           text=True, capture_output=True)
    assert audit.returncode == 0, audit.stderr
    assert json.loads(audit.stdout)['valid'] is True


@pytest.mark.parametrize('source_format', ['csv', 'parquet'])
def test_quoted_json_key_with_angle_bracket_passes_audit(tmp_path, source_format):
    import csv
    import duckdb

    source = tmp_path / f'objects.{source_format}'
    value = '{"粒径<10μm": 0.42}'
    if source_format == 'csv':
        with source.open('w', encoding='utf-8', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(['value'])
            writer.writerows([[value]] * 5)
    else:
        with duckdb.connect() as con:
            con.execute('CREATE TABLE data AS SELECT ?::VARCHAR AS value FROM range(5)', [value])
            con.execute('COPY data TO ? (FORMAT PARQUET)', [str(source)])
    result = run_probe(str(source), tmp_path / 'out', dataset_name='objects',
                       catalog=str(tmp_path / 'catalog.duckdb'))
    report_path = Path(result['report_path'])
    report = json.loads(report_path.read_text(encoding='utf-8'))
    assert report['fields']['value']['candidate']['recommended_logical_type'] == 'object<"粒径<10μm":float64>'
    audit = subprocess.run([sys.executable, '-m', 'schema_probe', 'audit', str(report_path)],
                           text=True, capture_output=True)
    assert audit.returncode == 0, audit.stderr
    assert json.loads(audit.stdout)['valid'] is True
