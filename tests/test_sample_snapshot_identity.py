import json
import hashlib
import subprocess
import sys

import duckdb
import pytest

from ingestion import Connection, Control, IngestionService, Target

from schema_probe import runner
from schema_probe.models import read_report


def test_sample_uses_snapshot_without_full_hash_or_catalog_registration(tmp_path, monkeypatch):
    path = tmp_path / 'sample.csv'
    path.write_text('id,value\n1,one\n2,two\n', encoding='utf8')
    def forbidden(*args, **kwargs):
        raise AssertionError('sample computed a full hash')
    monkeypatch.setattr(runner, 'compute_sha256', forbidden)
    result = runner.run_probe(str(path), tmp_path / 'out', dataset_name='sample',
                              catalog=str(tmp_path / 'catalog.duckdb'), mode='sample', sample_percent=100)
    report = read_report(result['report_path'])
    assert report.source_id is None
    assert report.source_files[0].content_identity.startswith('snapshot:')
    assert result['source_id'] is None
    from dataset_catalog import open_catalog
    store = open_catalog(str(tmp_path / 'catalog.duckdb'))
    assert store.get_observation(report.observation_id) is None
    audit = subprocess.run([sys.executable, '-m', 'schema_probe', 'audit', result['report_path']],
                           capture_output=True, text=True, check=True)
    assert json.loads(audit.stdout)['valid']
    from schema_probe import source
    monkeypatch.setattr(source, 'compute_sha256', forbidden)
    service = IngestionService(control=Control.local(tmp_path / 'catalog.duckdb'), work_root=tmp_path)
    inspection = service.inspect_probe(result['report_path'])
    assert inspection.mode == 'sample' and not inspection.registered
    draft = service.build_draft(inspection, Target.postgres('test', 'public', 'sample'))
    draft.id_rule = {'mode': 'generated'}
    assert service.validate_draft(draft).valid
    service.preview_draft(draft)
    with pytest.raises(ValueError, match='Full'):
        service.approve_plan(draft, connection=Connection.direct('unused'), review_id='r', reviewer='x', request_id='q')
    with duckdb.connect(str(tmp_path / 'catalog.duckdb'), read_only=True) as connection:
        tables = {r[0] for r in connection.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='metadata'").fetchall()}
        assert tables == {'source_datasets', 'probe_observations', 'ingestion_plans', 'ingestion_runs'}
        assert connection.execute('SELECT count(*) FROM metadata.source_datasets').fetchone()[0] == 0
        assert connection.execute('SELECT count(*) FROM metadata.probe_observations').fetchone()[0] == 0
        assert not connection.execute("SELECT schema_name FROM information_schema.schemata WHERE schema_name='probe_samples'").fetchall()


def test_full_hash_and_progress_stages(tmp_path):
    path = tmp_path / 'full.csv'
    path.write_text('id,value\n1,one\n2,two\n', encoding='utf8')
    events = []
    result = runner.run_probe(str(path), tmp_path / 'out', dataset_name='full',
                              catalog=str(tmp_path / 'catalog.duckdb'), force_rescan=True,
                              progress=lambda **event: events.append(event))
    report = read_report(result['report_path'])
    assert report.source_files[0].content_identity == 'sha256:' + hashlib.sha256(path.read_bytes()).hexdigest()
    assert result['source_id'] is not None
    from dataset_catalog import open_catalog
    assert open_catalog(str(tmp_path / 'catalog.duckdb')).get_observation(report.observation_id).source_id == result['source_id']
    phases = [e['phase'] for e in events if 'phase' in e]
    assert all(phase in phases for phase in ('prepare', 'fingerprint', 'scan', 'id_check', 'finalize'))
    assert any(e.get('bytes_read') == path.stat().st_size for e in events)
    assert any(e.get('shards_done') == 1 and e.get('rows_scanned') == 2 for e in events)
