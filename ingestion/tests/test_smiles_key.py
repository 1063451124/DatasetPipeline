"""Canonical SMILES primary key interaction acceptance with synthetic data."""

import csv
import json
import os

import pytest
from schema_probe import run_probe

from ingestion import Control, IngestionService, Target, review
from ingestion.models import KeyPreview, SourcePos, SourceRow, canonical, digest
from ingestion.targets.common import Snapshot
from ingestion.transform import Transform
from ingestion.ui_notebook import notebook_ui


OCC_AND_CCO_ID = "ab1de819ede91df490e6"
MOLECULE_RULES = tuple(
    {
        "molecule": name,
        "source": "smiles",
        "path": [name],
        "type": "boolean" if name == "is_flat" else "string",
        "nullable": True,
    }
    for name in ("SMILES", "flat_smiles", "is_flat")
)


def _row(value, index=1):
    return SourceRow(SourcePos("part-00001", index), {"smiles": value})


def _transform(*, fields=(), derived=(), trace_key=False):
    return Transform(
        {
            "id_rule": {"mode": "smiles", "source": "smiles"},
            "fields": list(fields),
            "derived": list(derived),
            "policies": {"null_tokens": ("", "\\N")},
            "target_identity": {"backend": "mongodb"},
        },
        {},
        trace_key=trace_key,
    )


def test_occ_cco_share_canonical_key_without_derived_or_source_write():
    source_field = {
        "source": "smiles",
        "path": ["smiles"],
        "type": "string",
        "nullable": True,
        "write": False,
    }
    transform = _transform(fields=[source_field])
    occ, cco = transform(_row("OCC", 1)), transform(_row("CCO", 2))
    assert occ.error is None and cco.error is None
    assert occ.document == cco.document == {"_id": OCC_AND_CCO_ID, "run_id": None}
    assert occ.key_preview is None and cco.key_preview is None


def test_key_preview_matches_transform_and_never_enters_document():
    source_field = {
        "source": "smiles",
        "path": ["smiles"],
        "type": "string",
        "nullable": True,
        "write": False,
    }
    transform = _transform(derived=MOLECULE_RULES, trace_key=True)
    occ, cco = transform(_row("OCC", 1)), transform(_row("CCO", 2))
    assert occ.document["_id"] == cco.document["_id"] == OCC_AND_CCO_ID
    assert occ.document["SMILES"] == cco.document["SMILES"] == "CCO"
    assert occ.key_preview == KeyPreview("OCC", "CCO", OCC_AND_CCO_ID)
    assert cco.key_preview == KeyPreview("CCO", "CCO", OCC_AND_CCO_ID)
    assert occ.key_preview.canonical_smiles == occ.document["SMILES"]
    assert "key_preview" not in occ.document
    assert canonical(occ.document) == canonical(cco.document)

    plain = _transform(fields=[source_field], trace_key=True)
    result = plain(_row("OCC"))
    assert result.document == {"_id": OCC_AND_CCO_ID, "run_id": None}
    assert result.key_preview == KeyPreview("OCC", "CCO", OCC_AND_CCO_ID)


def test_stereo_isomers_keep_smiles_key_while_flat_smiles_matches():
    transform = _transform(derived=MOLECULE_RULES, trace_key=True)
    left = transform(_row("C[C@H](O)C(=O)O", 1))
    right = transform(_row("C[C@@H](O)C(=O)O", 2))
    assert left.error is None and right.error is None
    assert left.document["flat_smiles"] == right.document["flat_smiles"]
    assert left.document["SMILES"] != right.document["SMILES"]
    assert left.document["_id"] != right.document["_id"]
    assert left.document["_id"] == digest(left.document["SMILES"])[:20]
    assert right.document["_id"] == digest(right.document["SMILES"])[:20]
    assert left.key_preview.canonical_smiles == left.document["SMILES"]
    assert not left.document["is_flat"] and not right.document["is_flat"]

    no_flat = _transform(trace_key=True)
    assert no_flat(_row("C[C@H](O)C(=O)O")).document["_id"] == left.document["_id"]
    assert no_flat(_row("C[C@@H](O)C(=O)O")).document["_id"] == right.document["_id"]


def test_preview_draft_exposes_key_values_without_changing_plan(smiles_case):
    service, result = smiles_case
    draft = smiles_draft(service, result, write=False)
    before = review.normalize(draft)
    preview = service.preview_draft(draft, limit=3)
    assert review.normalize(draft) == before
    assert len(preview.rows) == 3
    first, second, bad = preview.rows
    assert first.key_preview == KeyPreview("OCC", "CCO", OCC_AND_CCO_ID)
    assert first.document["_id"] == OCC_AND_CCO_ID
    assert second.key_preview == KeyPreview("CCO", "CCO", OCC_AND_CCO_ID)
    assert second.document["_id"] == first.document["_id"]
    assert bad.error and bad.error.code == "INVALID_SMILES"
    assert bad.document is None
    assert bad.key_preview == KeyPreview("invalid", None, None)
    assert all("key_preview" not in row.document for row in preview.rows if row.document)

    limited = service.preview_draft(draft, limit=1)
    assert [row.key_preview.raw_smiles for row in limited.rows] == ["OCC"]
    only_bad = service.preview_draft(draft, positions=[bad.source.pos], limit=1)
    assert only_bad.rows[0].error.code == "INVALID_SMILES"
    assert only_bad.rows[0].key_preview.raw_smiles == "invalid"

    no_derived = smiles_draft(service, result, write=False)
    no_derived.derived = []
    plain_view = service.preview_draft(no_derived, limit=2)
    assert [row.key_preview.canonical_smiles for row in plain_view.rows] == ["CCO", "CCO"]
    assert [row.document["_id"] for row in plain_view.rows] == [OCC_AND_CCO_ID, OCC_AND_CCO_ID]
    assert all(set(row.document) == {"_id", "run_id", "v"} for row in plain_view.rows)
    assert all("smiles" not in row.document for row in plain_view.rows)


def test_derived_column_cannot_become_primary_key_source(smiles_case):
    service, result = smiles_case
    draft = smiles_draft(service, result, write=False)
    draft.id_rule = {"mode": "smiles", "source": "SMILES"}
    validation = service.validate_draft(draft)
    assert validation.errors == ("Unknown source for key",)
    assert draft.id_rule == {"mode": "smiles", "source": "SMILES"}


def test_validate_draft_reports_case_collision_choice_without_changes(smiles_case):
    service, result = smiles_case
    draft = smiles_draft(service, result, write=True)
    validation = service.validate_draft(draft)
    assert not validation.valid
    assert any(
        "Case collision" in error and "raw_smiles" in error and "write=false" in error
        for error in validation.errors
    )
    assert draft.fields[0]["path"] == ["smiles"] and draft.fields[0]["write"] is True
    assert draft.derived[0]["path"] == ["SMILES"]
    assert draft.check_conflicts is True
    with pytest.raises(ValueError, match="raw_smiles"):
        service.preview_draft(draft, limit=1)


def test_case_collision_helper_handles_shared_prefix_and_write():
    assert review.case_collision([
        {"path": ["chem", "smiles"], "write": True},
        {"path": ["Chem", "formula"], "write": True},
    ]) == "chem"
    assert review.case_collision([
        {"path": ["smiles"], "write": True},
        {"path": ["SMILES"]},
    ]) == "smiles"
    assert review.case_collision([
        {"path": ["smiles"], "write": False},
        {"path": ["SMILES"], "write": True},
    ]) is None


def test_non_smiles_case_collision_uses_generic_message(smiles_case):
    service, result = smiles_case
    draft = smiles_draft(service, result, write=True)
    draft.derived = []
    for field in draft.fields:
        field["path"] = ["v"] if field["source"] == "smiles" else ["V"]
    validation = service.validate_draft(draft)
    assert not validation.valid
    assert "Case collision" in "、".join(validation.errors)
    assert all("raw_smiles" not in error for error in validation.errors)


class FixtureService(IngestionService):
    def _adapter(self, target):
        return self

    def inspect(self, target, conn):
        return Snapshot(target, "fixture")


@pytest.fixture
def smiles_case(tmp_path):
    source = tmp_path / "smiles.csv"
    with source.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["smiles", "v"])
        writer.writerow(["OCC", "same"])
        writer.writerow(["CCO", "same"])
        writer.writerow(["invalid", "same"])
    catalog = tmp_path / "metadata.duckdb"
    result = run_probe(
        str(source), tmp_path / "probe", dataset_name="smiles", catalog=str(catalog)
    )
    service = FixtureService(control=Control.local(catalog), work_root=tmp_path)
    return service, result


def smiles_draft(service, result, *, write=False):
    draft = service.build_draft(service.inspect_probe(result), Target.mongo("demo", "rows"))
    draft.id_rule = {"mode": "smiles", "source": "smiles"}
    for field in draft.fields:
        if field["source"] == "smiles":
            field["write"] = write
    draft.derived = [dict(rule) for rule in MOLECULE_RULES]
    draft.check_conflicts = True
    return draft


@pytest.fixture
def smiles_panel(smiles_case):
    service, result = smiles_case
    panel = notebook_ui(service, probe_result=result).panel
    panel.database.value = "demo"
    panel.name.value = "rows"
    panel.secret.value = "fixture"
    panel.reviewer.value = "reviewer"
    panel.load.click()
    assert panel.draft
    yield panel, service
    panel.detach()


def test_rule_controls_smiles_labels_and_mode_switch(smiles_panel):
    panel, _ = smiles_panel
    rules = panel.rules
    rules.mode.value = "source"
    assert rules.column.description == "主键输入列"
    assert rules.hint.value == ""
    rules.mode.value = "smiles"
    assert rules.column.description == "原始 SMILES 输入列"
    assert "自动规范化" in rules.hint.value
    assert "保留立体信息" in rules.hint.value and "flat_smiles" in rules.hint.value
    assert "不影响主键" in rules.hint.value
    rules.column.value = "smiles"
    assert json.loads(rules.key.value) == {"mode": "smiles", "source": "smiles"}
    rules.mode.value = "source"
    assert rules.column.description == "主键输入列" and rules.hint.value == ""
    assert json.loads(rules.key.value) == {
        "mode": "source",
        "source": "smiles",
        "type": "string",
    }


def test_smiles_preview_panel_is_read_only_and_plan_is_unchanged(smiles_panel):
    panel, service = smiles_panel
    panel.rules.mode.value = "smiles"
    panel.rules.column.value = "smiles"
    panel.limit.value = 3
    before = review.normalize(panel._snapshot())
    panel.preview.click()
    output = panel.output.value
    assert "只读预览" in output
    assert "原始 SMILES 值" in output
    assert "实际参与哈希的规范 SMILES" in output
    assert "最终 _id" in output
    assert "OCC" in output and "CCO" in output and OCC_AND_CCO_ID in output
    assert "INVALID_SMILES" in output
    assert review.normalize(panel._snapshot()) == before
    panel.check.click()
    assert panel.review and not panel.approve.disabled
    panel.approve.click()
    plan = service.get_plan(panel.plan.plan_id).payload
    assert {key: plan[key] for key in before} == before
    assert "key_preview" not in json.dumps(plan, ensure_ascii=False)
    panel.rules.mode.value = "source"
    assert panel.output.value == ""


def test_case_collision_hint_keeps_user_choice(smiles_panel):
    panel, _ = smiles_panel
    panel.rules.mode.value = "smiles"
    panel.rules.column.value = "smiles"
    panel.rules.molecules["SMILES"][0].value = True
    assert panel.conflicts.value is True
    assert panel.grid.rows[0].name.value == "smiles"
    assert panel.rules.molecules["SMILES"][1].value == "SMILES"
    assert "raw_smiles" in panel.notice.value and "write=false" in panel.notice.value

    panel.validate.click()
    assert "Case collision" in panel.status.value
    assert "raw_smiles" in panel.status.value and "write=false" in panel.status.value
    assert panel.draft.fields[0]["path"] == ["smiles"]
    assert panel.draft.fields[0]["write"] is True
    assert panel.rules.molecules["SMILES"][1].value == "SMILES"

    panel.preview.click()
    assert "Case collision" in panel.status.value
    assert "raw_smiles" in panel.status.value and "write=false" in panel.status.value

    panel.grid.rows[0].name.value = "raw_smiles"
    assert panel.draft.fields[0]["path"] == ["raw_smiles"]
    panel.validate.click()
    assert "Schema 校验通过" in panel.status.value

    panel.grid.rows[0].name.value = "smiles"
    panel.grid.rows[0].write.value = False
    panel.validate.click()
    assert "Schema 校验通过" in panel.status.value
    assert panel.draft.fields[0]["write"] is False
    assert panel.conflicts.value is True


@pytest.fixture(params=["mongodb", "postgresql"])
def integration_case(request, tmp_path):
    if request.param == "mongodb":
        if not os.environ.get("TEST_MONGODB_URI"):
            pytest.skip("Set TEST_MONGODB_URI for real MongoDB integration")
        from ingestion.tests.test_integration_targets import Case, MongoCase

        db = MongoCase(tmp_path)
    else:
        if not os.environ.get("TEST_POSTGRES_TARGET_DSN"):
            pytest.skip("Set TEST_POSTGRES_TARGET_DSN for real PostgreSQL integration")
        from ingestion.tests.test_integration_targets import Case, PostgresCase

        db = PostgresCase(tmp_path)
    try:
        yield Case(db)
    finally:
        db.close()


def _integration_draft(case, *, write, path=None):
    draft = case.draft(
        [("OCC", "same"), ("CCO", "same")],
        columns=("smiles", "v"),
        types=("string", "string"),
    )
    draft.id_rule = {"mode": "smiles", "source": "smiles"}
    for field in draft.fields:
        if field["source"] == "smiles":
            field["write"] = write
            if path is not None:
                field["path"] = [path]
    draft.derived = [dict(rule) for rule in MOLECULE_RULES]
    draft.check_conflicts = True
    return draft


def test_smiles_key_only_canonical_inserts_then_skips_equal(integration_case):
    case = integration_case
    case.prepare(_integration_draft(case, write=False))
    run = case.execute()
    assert [run.read, run.inserted, run.skipped, run.rejected] == [2, 1, 1, 0]
    skipped = case.outcomes("skipped")
    assert len(skipped) == 1
    assert skipped[0]["reason_code"] == "DUPLICATE_EQUAL"
    documents = case.db.documents()
    assert len(documents) == 1
    document = documents[0]
    assert document["_id"] == OCC_AND_CCO_ID
    assert document["SMILES"] == "CCO"
    assert "smiles" not in document and "key_preview" not in document


def test_smiles_key_without_derived_and_skipped_source_inserts_then_skips(integration_case):
    case = integration_case
    draft = _integration_draft(case, write=False)
    draft.derived = []
    case.prepare(draft)
    run = case.execute()
    assert [run.read, run.inserted, run.skipped, run.rejected] == [2, 1, 1, 0]
    skipped = case.outcomes("skipped")
    assert len(skipped) == 1
    assert skipped[0]["reason_code"] == "DUPLICATE_EQUAL"
    documents = case.db.documents()
    assert len(documents) == 1
    document = documents[0]
    assert document["_id"] == OCC_AND_CCO_ID
    assert set(document) == {"_id", "run_id", "v"}
    assert "smiles" not in document and "key_preview" not in document


def test_smiles_key_saved_raw_strings_insert_then_conflict(integration_case):
    case = integration_case
    case.prepare(_integration_draft(case, write=True, path="raw_smiles"))
    run = case.execute()
    assert [run.read, run.inserted, run.skipped, run.rejected] == [2, 1, 0, 1]
    rejected = case.outcomes("rejected")
    assert len(rejected) == 1
    assert rejected[0]["reason_code"] == "DUPLICATE_CONFLICT"
    assert rejected[0]["stage"] == "conflict"
    documents = case.db.documents()
    assert len(documents) == 1
    document = documents[0]
    assert document["_id"] == OCC_AND_CCO_ID
    assert document["raw_smiles"] == "OCC" and document["SMILES"] == "CCO"
    assert "key_preview" not in document
