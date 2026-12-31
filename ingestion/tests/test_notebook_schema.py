"""Exercise both widget trees from the same real Full report, keeping 1.3.9 isolated."""

import csv
import json
import subprocess
import sys
from pathlib import Path

import pytest
from openpyxl import load_workbook

from ingestion import Control, IngestionService
from ingestion.targets.common import Snapshot
from ingestion.ui_notebook import notebook_ui
from schema_probe import run_probe
from schema_probe.export_xlsx import export_review_xlsx, import_review_xlsx


class ReviewService(IngestionService):
    def _adapter(self, target):
        return self

    def inspect(self, target, conn):
        return Snapshot(target, "form")


@pytest.fixture
def reviewed(tmp_path):
    source = tmp_path / "input.csv"
    with source.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["smiles", "score", "note", "unused"] + [f"x{i}" for i in range(33)])
        for i in range(5):
            writer.writerow(["CCO", "-1.239", "sample" if i else "", "skip"] + [i + 10] * 33)
    catalog = tmp_path / "metadata.duckdb"
    result = run_probe(str(source), tmp_path / "probe", dataset_name="ui", catalog=str(catalog))
    xlsx = export_review_xlsx(result["report_path"])
    book = load_workbook(xlsx)
    book.active["C2"] = "结构"
    book.active["C4"] = "待清空"
    book.save(xlsx)
    report, count = import_review_xlsx(result["report_path"], xlsx.read_bytes())
    assert count == 2
    svc = ReviewService(control=Control.local(catalog), work_root=tmp_path)
    p = notebook_ui(svc, probe_result=report).panel
    p.name.value = "molecules"
    p.database.value = "demo"
    p.reviewer.value = "reviewer"
    p.secret.value = "fixture"
    p.load.click()
    assert p.draft and len(p.grid.rows) == 37
    yield p, report
    p.detach()


def legacy_form(report):
    """Drive the frozen form and read the payload it passes to review.confirm, without DDL."""
    root = Path(__file__).resolve().parents[2] / "legacy/ingestion/1.3.9"
    code = """
import inspect,json,sys
from pathlib import Path
import ipywidgets as w
sys.path.insert(0,sys.argv[1])
from data_ingestion import __version__,notebook,review
assert __version__ == '1.3.9' and Path(notebook.__file__).is_relative_to(sys.argv[1])
editor,load,prepare = notebook._approval_form(w,w.Button(),lambda b,f:b.on_click(lambda _:f()))
load(review.open_report(sys.argv[2]))
controls = inspect.getclosurevars(load).nonlocals
fields = controls['state']['fields']
controls['id_mode'].value = 'smiles'
controls['id_column'].value = 'smiles'
controls['builtin_fields']['flat_smiles'][0].value = True
fields[0][2].value = 'raw_smiles'
fields[1][3].value = 'float64'
fields[1][5].value = 2
fields[1][6].value = '评分'
fields[2][6].value = ''
fields[3][1].value = False
rules,_ = inspect.getclosurevars(prepare).nonlocals['build_rules']()
print(json.dumps(rules))
"""
    raw = subprocess.check_output(
        [sys.executable, "-I", "-B", "-c", code, str(root), str(report)], text=True
    )
    return json.loads(raw)


def test_same_37_column_review_as_139(reviewed):
    p, report = reviewed
    old = legacy_form(report)
    p.select_visible.click()
    p.infer_nulls.click()
    p.clear.click()
    p.rules.mode.value = "smiles"
    p.rules.column.value = "smiles"
    p.rules.molecules["flat_smiles"][0].value = True
    rows = p.grid.rows
    rows[0].name.value = "raw_smiles"
    rows[1].kind.value = "float64"
    rows[1].places.value = 2
    rows[1].desc.value = "评分"
    rows[2].desc.value = ""
    rows[3].write.value = False
    p.preview.click()
    assert "-1.23" in p.output.value
    p.check.click()
    assert p.review and not p.approve.disabled
    p.approve.click()
    assert p.plan and not p.service.list_runs().items
    plan = p.service.get_plan(p.plan.plan_id).payload
    for new, prior in zip(plan["fields"], old["fields"], strict=True):
        for k in ("source", "path", "write", "type", "nullable", "truncate_places"):
            assert new.get(k) == prior.get(k), (new, prior)
        assert (new.get("description") or "") == (prior.get("description") or "")
    assert {k: plan["id_rule"][k] for k in old["id"]} == old["id"]
    assert plan["derived"][0]["molecule"] == old["derived"][0]["builtin"] == "flat_smiles"
    assert plan["derived"][0]["source"] == old["derived"][0]["source"] == "smiles"
    assert plan["derived"][0]["path"] == old["derived"][0]["path"]
    assert [f["description_mode"] for f in plan["fields"][:3]] == ["inherit", "manual", "clear"]


def test_grid_edits_and_reopen(reviewed):
    p, _report = reviewed
    row = p.grid.rows[0]
    assert row.desc.value == "结构" and "结构" in p.grid.detail.value
    row.desc.value = "new"
    row.mode.value = "inherit"
    assert row.desc.value == "结构"
    row.mode.value = "clear"
    assert not row.desc.value
    p.check.click()
    assert p.review
    row.desc.value = "持久说明"
    assert p.review is None and p.approve.disabled
    p.search.value = "score"
    p.select_visible.click()
    assert p.selection.value == (1,)
    p.parent.value = "chem.group"
    p.move.click()
    assert p.draft.fields[1]["path"] == ["chem.group", "score"]
    p.search.value = ""
    p.grid.rows[1].name.value = "measure.a"
    assert p.draft.fields[1]["path"] == ["chem.group", "measure.a"]
    p.grid.rows[1].name.value = "measure"
    p.rules.mode.value = "source"
    p.rules.column.value = "smiles"
    p.check.click()
    p.approve.click()
    assert p.plan
    p.create.click()
    p.history.click()
    p.recent.index = 1
    assert p.run_id.value == p.recent.value
    p.clone.click()
    assert p.draft.based_on_plan_id and p.grid.rows[0].desc.value == "持久说明"
    row.desc.value = "stale"
    assert p.grid.rows[0].desc.value == "持久说明"
    p.all_records.value = True
    assert p._parse_budget() is None and p.max_records.disabled


def test_grid_conflict_and_advanced_edit(reviewed):
    p, _ = reviewed
    row = p.grid.rows[1]
    row.selected.value = True
    row.places.value = 0
    assert json.loads(p.editor.value)["truncate_places"] == 0
    row.kind.value = "string"
    assert row.places.disabled and "truncate_places" not in p.draft.fields[1]
    p.editor.value = json.dumps(p.draft.fields[1] | {"type": "int32"})
    p.save.click()
    assert row.kind.value == "int32"
    row.name.value = "smiles"
    p.check.click()
    assert p.approve.disabled and not p.review
    row.name.value = "SCORE"
    p.check.click()
    assert p.review
    row.nullable.value = False
    assert p.approve.disabled and not p.review
    p.grid.rows[0].selected.value = True
    row.selected.value = True
    p.parent.value = "note"
    before = p.draft
    p.move.click()
    assert p.draft is before
    p.skip.click()
    assert not row.write.value and not p.grid.rows[0].write.value


def test_local_schema_check_no_connection_and_derived_round_trip(reviewed):
    p, _ = reviewed
    p.secret.value = ""
    p.validate.click()
    assert "Schema 校验通过" in p.status.value
    p.grid.rows[0].name.value = "score"
    p.validate.click()
    assert "Schema 校验通过" not in p.status.value and p.approve.disabled
    p.grid.rows[0].name.value = "raw"
    p.grid.rows[0].mode.value = "manual"
    p.rules.molecules["SMILES"][0].value = True
    p.rules.molecules["is_flat"][0].value = True
    draft = p._snapshot()
    draft.derived.reverse()
    p._loaded((draft, ()))
    assert p._snapshot().derived == draft.derived
    p.rules.mode.value = "source"
    p.rules.column.value = "x3"
    p.rules.kind.value = "integer"
    assert p._snapshot().id_rule == {"mode": "source", "source": "x3", "type": "integer"}
    p.rules.mode.value = "generated"
    assert p.rules.column.disabled and p._snapshot().id_rule == {"mode": "generated"}


def test_run_panel_explains_settled_read_and_stage_times(reviewed):
    from dataclasses import replace
    from ingestion.models import RunSummary, Status

    panel, _ = reviewed
    prior = RunSummary(
        "run", "plan", 2, Status.RUNNING, None, "settled",
        1000, 999, 1, 0, 16, 0, 0, None, None,
    )
    panel._render_run(prior)
    assert "已结算" in panel.run_status.value and "累计耗时" not in panel.run_status.value
    panel._render_run(replace(prior, stage_ns=(("read", 125_000_000), ("transform", 1_500_000_000))))
    assert "源读取 0.125s" in panel.run_status.value
    assert "转换 1.500s" in panel.run_status.value
    panel._render_run(replace(prior, status=Status.PAUSED, reason_code="PENDING_BUDGET", pending_rows=6))
    assert "至少 6 条" in panel.run_status.value
    panel._render_run(prior)
    assert "至少 6 条" not in panel.run_status.value


def test_new_run_window_is_explicit_and_frozen(reviewed):
    panel, _ = reviewed
    assert panel.package_rows.value == 4096
    panel.all_records.value = True
    assert panel.package_rows.value == 4096
    panel.check.click()
    panel.approve.click()
    panel.package_rows.value = 16384
    panel.create.click()
    rid = panel.run_id.value
    assert rid
    panel.package_rows.value = 4096
    opts = panel.service._store.load_run(rid)["options"]
    assert opts["package_rows"] == 16384 and opts["mongo_write_rows"] == 4096
