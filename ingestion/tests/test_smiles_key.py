"""Canonical SMILES primary key interaction acceptance with synthetic data."""

import csv
import json
import os
from html import unescape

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
    message = "、".join(validation.errors)
    assert (
        "Case collision" in message and "raw_smiles" in message and "write=false" in message
    )
    assert '["smiles"]' in message and '["SMILES"]' in message
    assert "fields[0]" in message and "derived[0]" in message
    assert draft.fields[0]["path"] == ["smiles"] and draft.fields[0]["write"] is True
    assert draft.derived[0]["path"] == ["SMILES"]
    assert draft.check_conflicts is True
    with pytest.raises(review.PathConflictError, match="raw_smiles") as caught:
        service.preview_draft(draft, limit=1)
    assert isinstance(caught.value, ValueError)
    assert caught.value.kind == caught.value.conflict.kind == "case"
    assert str(caught.value) == caught.value.conflict.message == validation.errors[0]


def test_diagnose_paths_handles_shared_prefix_and_write():
    conflicts = review.diagnose_paths([
        {"path": ["chem", "smiles"], "write": True},
        {"path": ["Chem", "formula"], "write": True},
    ])
    assert len(conflicts) == 1 and conflicts[0].kind == "case"
    assert conflicts[0].left.path == ("chem", "smiles")
    assert conflicts[0].right.path == ("Chem", "formula")

    conflicts = review.diagnose_paths([
        {"path": ["smiles"], "write": True},
        {"path": ["SMILES"]},
    ])
    assert len(conflicts) == 1 and conflicts[0].kind == "case"
    assert (conflicts[0].left.path, conflicts[0].right.path) == (("smiles",), ("SMILES",))
    assert "Case collision" in conflicts[0].message
    assert "raw_smiles" not in conflicts[0].message and "write=false" not in conflicts[0].message

    assert review.diagnose_paths([
        {"path": ["smiles"], "write": False},
        {"path": ["SMILES"], "write": True},
    ]) == ()


def test_diagnose_paths_distinguishes_duplicate_case_and_parent_child():
    conflicts = review.diagnose_paths([
        {"source": "a", "path": ["chem", "smiles"]},
        {"source": "b", "path": ["chem", "smiles"]},
    ])
    assert len(conflicts) == 1 and conflicts[0].kind == "duplicate"
    left, right = conflicts[0].left, conflicts[0].right
    assert (left.group, left.index, left.path, left.source, left.molecule) == (
        "fields", 0, ("chem", "smiles"), "a", None
    )
    assert (right.group, right.index, right.path, right.source, right.molecule) == (
        "fields", 1, ("chem", "smiles"), "b", None
    )

    conflicts = review.diagnose_paths([
        {"path": ["chem", "smiles"]},
        {"path": ["Chem", "formula"]},
    ])
    assert len(conflicts) == 1 and conflicts[0].kind == "case"
    assert conflicts[0].left.path == ("chem", "smiles")
    assert conflicts[0].right.path == ("Chem", "formula")

    for paths, child in (
        ((["a"], ["a", "b"]), ("a", "b")),
        ((["a", "b"], ["a"]), ("a", "b")),
        ((["a", "b", "c"], ["a"]), ("a", "b", "c")),
    ):
        conflicts = review.diagnose_paths([{"path": path} for path in paths])
        assert len(conflicts) == 1 and conflicts[0].kind == "parent_child"
        assert conflicts[0].left.path == ("a",) and conflicts[0].right.path == child


def test_diagnose_paths_accepts_siblings_dots_nested_system_name_and_skips_write():
    assert review.diagnose_paths([
        {"path": ["a", "b"]},
        {"path": ["a", "c"]},
        {"path": ["a_b"]},
        {"path": ["a", "_id"]},
    ]) == ()
    assert review.diagnose_paths([{"path": ["a.b"]}, {"path": ["a", "b"]}]) == ()
    conflicts = review.diagnose_paths([{"path": ["a.b"]}, {"path": ["A.b"]}])
    assert len(conflicts) == 1 and conflicts[0].kind == "case"
    assert (conflicts[0].left.path, conflicts[0].right.path) == (("a.b",), ("A.b",))
    assert review.diagnose_paths(
        [{"source": "smiles", "path": ["smiles"], "write": False}],
        [{"molecule": "SMILES", "source": "smiles", "path": ["SMILES"]}],
    ) == ()


def test_format_path_conflict_suggests_raw_smiles_only_for_same_source_smiles():
    field = review.PathRef("fields", 0, ("smiles",), "smiles", None)
    derived = review.PathRef("derived", 0, ("SMILES",), "smiles", "SMILES")
    for left, right in ((field, derived), (derived, field)):
        for kind in ("duplicate", "case"):
            conflict = review.PathConflict(kind, left, right)
            assert conflict.message == review.format_path_conflict(conflict)
            assert "raw_smiles" in conflict.message and "write=false" in conflict.message

    def generic(kind, left, right):
        message = review.format_path_conflict(review.PathConflict(kind, left, right))
        assert "raw_smiles" not in message and "write=false" not in message
        return message

    other_source = review.PathRef("derived", 0, ("smiles",), "v", "SMILES")
    generic("duplicate", field, other_source)
    generic("case", other_source, field)
    for molecule in ("flat_smiles", "is_flat"):
        generic("duplicate", field, review.PathRef("derived", 0, ("smiles",), "smiles", molecule))
        generic("case", review.PathRef("derived", 0, ("smiles",), "smiles", molecule), field)
    second = review.PathRef("fields", 1, ("SMILES",), "smiles", None)
    message = generic("case", field, second)
    assert "Case collision" in message and "fields[0]" in message and "fields[1]" in message
    function = review.PathRef("derived", 0, ("smiles",), None, None)
    assert "派生函数规则" in generic("duplicate", field, function)
    parent = review.PathRef("fields", 0, ("smiles",), "smiles", None)
    child = review.PathRef("derived", 0, ("smiles", "x"), "smiles", "SMILES")
    assert "Parent path collision" in generic("parent_child", parent, child)
    error = review.PathConflictError(review.PathConflict("case", field, derived))
    assert isinstance(error, ValueError) and error.kind == error.conflict.kind == "case"
    assert str(error) == error.conflict.message


def test_diagnose_paths_smiles_same_source_and_to_dict():
    conflict = review.diagnose_paths(
        [{"source": "smiles", "path": ["smiles"]}],
        [{"molecule": "SMILES", "source": "smiles", "path": ["smiles"]}],
    )[0]
    assert conflict.kind == "duplicate"
    assert conflict.to_dict() == {
        "kind": "duplicate",
        "left": {
            "group": "fields", "index": 0, "path": ["smiles"],
            "source": "smiles", "molecule": None,
        },
        "right": {
            "group": "derived", "index": 0, "path": ["smiles"],
            "source": "smiles", "molecule": "SMILES",
        },
    }
    assert "Duplicate path" in conflict.message
    assert "raw_smiles" in conflict.message and "write=false" in conflict.message


def test_diagnose_paths_skips_invalid_and_reserved_items(smiles_case):
    service, _ = smiles_case
    assert service.diagnose_paths(None, []) == ()
    assert service.diagnose_paths([], None) == ()
    assert service.diagnose_paths(None) == ()
    invalid = [
        None,
        "path",
        {"path": "a"},
        {"path": []},
        {"path": [1]},
        {"path": ["a", ""]},
        {"path": ["a\0b"]},
        {"path": ["a://b"]},
        {"path": ["_id"]},
        {"path": ["RUN_ID"]},
        {"path": ["ok"], "write": False},
    ]
    assert service.diagnose_paths(invalid, [None, {"path": ["x", None]}]) == ()
    assert review.diagnose_paths([
        {"path": ["a", "b", ""]},
        {"path": ["a", "b"]},
    ]) == ()


def test_validate_draft_keeps_identifier_and_reserved_checks(smiles_case):
    service, result = smiles_case
    draft = smiles_draft(service, result, write=True)
    draft.derived = []
    draft.fields[0]["path"] = ["_id"]
    assert service.validate_draft(draft).errors == ("Reserved system column",)
    assert service.diagnose_paths(draft.fields, []) == ()
    draft.fields[0]["path"] = ["a", ""]
    assert service.validate_draft(draft).errors == ("Invalid identifier",)
    assert service.diagnose_paths(draft.fields, []) == ()


@pytest.mark.parametrize(
    "fields, derived, kind",
    [
        (
            [
                {"source": "smiles", "path": ["smiles"]},
                {"source": "v", "path": ["smiles"]},
            ],
            [],
            "duplicate",
        ),
        (
            [
                {"source": "smiles", "path": ["smiles"]},
                {"source": "v", "path": ["SMILES"]},
            ],
            [],
            "case",
        ),
        (
            [
                {"source": "smiles", "path": ["smiles"]},
                {"source": "v", "path": ["smiles", "nested"]},
            ],
            [],
            "parent_child",
        ),
    ],
)
def test_service_diagnose_paths_matches_validation_and_preview(smiles_case, fields, derived, kind):
    service, result = smiles_case
    draft = smiles_draft(service, result, write=True)
    draft.derived = derived
    for field, patch in zip(draft.fields, fields):
        field.update(patch)
    conflicts = service.diagnose_paths(draft.fields, draft.derived)
    assert len(conflicts) == 1 and conflicts[0].kind == kind
    conflict = conflicts[0]
    assert service.validate_draft(draft).errors == (conflict.message,)
    with pytest.raises(review.PathConflictError) as caught:
        service.preview_draft(draft, limit=1)
    assert caught.value.conflict == conflict
    assert str(caught.value) == conflict.message


def test_service_diagnose_paths_accepts_pg_context(smiles_case):
    service, _ = smiles_case
    long_name = "a" * 64
    assert service.diagnose_paths(
        [{"path": [long_name]}, {"path": [long_name]}], pg=False
    )[0].kind == "duplicate"
    assert service.diagnose_paths(
        [{"path": [long_name]}, {"path": [long_name]}], pg=True
    ) == ()


@pytest.mark.parametrize(
    "paths",
    [
        (["a"], ["a", "b"]),
        (["a", "b"], ["a"]),
    ],
)
def test_parent_child_paths_guide_on_all_surfaces(smiles_panel, paths):
    panel, _ = smiles_panel
    assert panel.rules.mode.value == "generated"
    panel.draft.fields[0]["path"] = paths[0]
    panel.draft.fields[1]["path"] = paths[1]
    panel._invalidate()
    notice, validated, previewed = _surfaces(panel)
    for text in (notice, validated, previewed):
        assert "Parent path collision" in text
        assert '["a"]' in text and '["a", "b"]' in text
        assert "fields[0]" in text and "fields[1]" in text
        assert "raw_smiles" not in text and "write=false" not in text
        assert "操作失败" not in text and "请检查输入与连接" not in text


def test_sibling_and_literal_dot_paths_do_not_conflict_on_any_surface(smiles_panel):
    panel, _ = smiles_panel
    panel.rules.mode.value = "smiles"
    panel.rules.column.value = "smiles"
    panel.draft.fields[0]["path"] = ["a", "b"]
    panel.draft.fields[1]["path"] = ["a", "c"]
    panel._invalidate()
    notice, validated, previewed = _surfaces(panel)
    assert notice == ""
    assert "Schema 校验通过" in validated
    assert "操作失败" not in previewed and "请检查输入与连接" not in previewed
    assert OCC_AND_CCO_ID in panel.output.value

    panel.draft.fields[0]["path"] = ["a.b"]
    panel.draft.fields[1]["path"] = ["a", "b"]
    panel._invalidate()
    notice, validated, previewed = _surfaces(panel)
    assert notice == ""
    assert "Schema 校验通过" in validated
    assert "操作失败" not in previewed and "请检查输入与连接" not in previewed


def test_literal_dot_case_conflict_guides_on_all_surfaces(smiles_panel):
    panel, _ = smiles_panel
    panel.draft.fields[0]["path"] = ["a.b"]
    panel.draft.fields[1]["path"] = ["A.b"]
    panel._invalidate()
    notice, validated, previewed = _surfaces(panel)
    for text in (notice, validated, previewed):
        assert "Case collision" in text
        assert '["a.b"]' in text and '["A.b"]' in text
        assert "fields[0]" in text and "fields[1]" in text
        assert "raw_smiles" not in text and "write=false" not in text
        assert "操作失败" not in text and "请检查输入与连接" not in text


def test_collision_notice_redacts_secret_from_paths(smiles_panel):
    panel, _ = smiles_panel
    panel.secret.value = "postgresql://user:supersecret@db.example:5432/ingestion"
    panel.draft.fields[0]["source"] = "supersecret"
    panel.draft.fields[0]["path"] = ["same"]
    panel.draft.fields[1]["path"] = ["same"]
    panel._invalidate()
    notice = unescape(panel.notice.value)
    assert "Duplicate path" in notice
    assert "supersecret" not in notice
    assert "***" in notice


def test_non_smiles_case_collision_uses_generic_message(smiles_case):
    service, result = smiles_case
    draft = smiles_draft(service, result, write=True)
    draft.derived = []
    for field in draft.fields:
        field["path"] = ["v"] if field["source"] == "smiles" else ["V"]
    validation = service.validate_draft(draft)
    assert not validation.valid
    message = "、".join(validation.errors)
    assert "Case collision" in message
    assert '["v"]' in message and '["V"]' in message
    assert "fields[0]" in message and "fields[1]" in message
    assert all("raw_smiles" not in error and "write=false" not in error for error in validation.errors)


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


@pytest.fixture
def upper_smiles_case(tmp_path):
    source = tmp_path / "SMILES.csv"
    with source.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["SMILES", "v"])
        writer.writerow(["OCC", "same"])
        writer.writerow(["CCO", "same"])
        writer.writerow(["invalid", "same"])
    catalog = tmp_path / "metadata.duckdb"
    result = run_probe(
        str(source), tmp_path / "probe", dataset_name="smiles", catalog=str(catalog)
    )
    service = FixtureService(control=Control.local(catalog), work_root=tmp_path)
    return service, result


@pytest.fixture
def upper_smiles_panel(upper_smiles_case):
    service, result = upper_smiles_case
    panel = notebook_ui(service, probe_result=result).panel
    panel.database.value = "demo"
    panel.name.value = "rows"
    panel.secret.value = "fixture"
    panel.reviewer.value = "reviewer"
    panel.load.click()
    assert panel.draft
    yield panel, service
    panel.detach()


def _surfaces(panel):
    notice = unescape(panel.notice.value)
    panel.validate.click()
    validated = unescape(panel.status.value)
    panel.preview.click()
    previewed = unescape(panel.status.value)
    return notice, validated, previewed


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


def test_duplicate_smiles_same_source_guides_choice_on_all_surfaces(upper_smiles_panel):
    panel, _ = upper_smiles_panel
    panel.rules.mode.value = "smiles"
    panel.rules.column.value = "SMILES"
    panel.rules.source.value = "SMILES"
    panel.rules.molecules["SMILES"][0].value = True
    assert panel.conflicts.value is True
    assert panel.grid.rows[0].name.value == "SMILES"
    assert panel.rules.molecules["SMILES"][1].value == "SMILES"
    notice, validated, previewed = _surfaces(panel)
    for text in (notice, validated, previewed):
        assert "Duplicate path" in text
        assert "raw_smiles" in text and "write=false" in text
        assert "fields[0]" in text and "derived[0]" in text
        assert text.count('["SMILES"]') == 2
        assert "操作失败" not in text and "请检查输入与连接" not in text
    snapshot = panel._snapshot()
    assert len(snapshot.fields) == 2
    assert snapshot.fields[0]["path"] == ["SMILES"] and snapshot.fields[0]["write"] is True
    assert snapshot.derived[0]["path"] == ["SMILES"]
    assert panel.draft.fields[0]["path"] == ["SMILES"]
    assert panel.draft.check_conflicts is True


def test_case_collision_hint_keeps_user_choice(smiles_panel):
    panel, _ = smiles_panel
    panel.rules.mode.value = "smiles"
    panel.rules.column.value = "smiles"
    panel.rules.molecules["SMILES"][0].value = True
    assert panel.conflicts.value is True
    assert panel.grid.rows[0].name.value == "smiles"
    assert panel.rules.molecules["SMILES"][1].value == "SMILES"
    notice, validated, previewed = _surfaces(panel)
    for text in (notice, validated, previewed):
        assert "Case collision" in text
        assert "raw_smiles" in text and "write=false" in text
        assert '["smiles"]' in text and '["SMILES"]' in text
        assert "fields[0]" in text and "derived[0]" in text
        assert "操作失败" not in text and "请检查输入与连接" not in text
    assert panel.draft.fields[0]["path"] == ["smiles"]
    assert panel.draft.fields[0]["write"] is True
    assert panel.rules.molecules["SMILES"][1].value == "SMILES"
    assert panel._snapshot().derived[0]["path"] == ["SMILES"]

    panel.grid.rows[0].name.value = "raw_smiles"
    assert panel.draft.fields[0]["path"] == ["raw_smiles"]
    assert panel.notice.value == ""
    panel.validate.click()
    assert "Schema 校验通过" in panel.status.value
    panel.limit.value = 2
    panel.preview.click()
    assert OCC_AND_CCO_ID in panel.output.value
    assert "操作失败" not in panel.status.value
    preview = panel.service.preview_draft(panel._snapshot(), limit=2)
    assert [row.key_preview.document_id for row in preview.rows] == [
        OCC_AND_CCO_ID, OCC_AND_CCO_ID
    ]
    assert len(panel.draft.fields) == 2
    assert panel.draft.fields[0]["source"] == "smiles"
    assert panel._snapshot().derived[0]["path"] == ["SMILES"]

    panel.grid.rows[0].name.value = "smiles"
    panel.grid.rows[0].write.value = False
    assert panel.notice.value == ""
    panel.validate.click()
    assert "Schema 校验通过" in panel.status.value
    assert panel.draft.fields[0]["write"] is False
    assert panel.draft.fields[0]["path"] == ["smiles"]
    assert panel.conflicts.value is True
    panel.preview.click()
    assert OCC_AND_CCO_ID in panel.output.value
    assert "操作失败" not in panel.status.value
    preview = panel.service.preview_draft(panel._snapshot(), limit=2)
    assert [row.key_preview.document_id for row in preview.rows] == [
        OCC_AND_CCO_ID, OCC_AND_CCO_ID
    ]
    assert len(panel.draft.fields) == 2
    assert panel.draft.fields[0]["source"] == "smiles"
    assert panel._snapshot().derived[0]["path"] == ["SMILES"]


def test_generic_case_collision_does_not_suggest_source_column_choice(smiles_panel):
    panel, _ = smiles_panel
    assert panel.rules.mode.value == "generated"
    assert panel._snapshot().derived == []
    panel.grid.rows[1].name.value = "SMILES"
    snapshot = panel._snapshot()
    assert snapshot.fields[0]["path"] == ["smiles"]
    assert snapshot.fields[1]["path"] == ["SMILES"]
    notice, validated, previewed = _surfaces(panel)
    for text in (notice, validated, previewed):
        assert "Case collision" in text
        assert '["smiles"]' in text and '["SMILES"]' in text
        assert "fields[0]" in text and "fields[1]" in text
        assert "raw_smiles" not in text and "write=false" not in text
        assert "操作失败" not in text and "请检查输入与连接" not in text


def test_duplicate_path_from_different_source_does_not_suggest_skipping(smiles_panel):
    panel, _ = smiles_panel
    panel.rules.mode.value = "smiles"
    panel.rules.column.value = "smiles"
    panel.rules.source.value = "v"
    panel.rules.molecules["SMILES"][1].value = "smiles"
    panel.rules.molecules["SMILES"][0].value = True
    snapshot = panel._snapshot()
    assert snapshot.fields[0]["source"] == "smiles"
    assert snapshot.derived[0] == {
        "molecule": "SMILES",
        "source": "v",
        "path": ["smiles"],
        "type": "string",
        "nullable": True,
    }
    notice, validated, previewed = _surfaces(panel)
    for text in (notice, validated, previewed):
        assert "Duplicate path" in text
        assert "fields[0]" in text and "derived[0]" in text
        assert "来源列 v" in text
        assert text.count('["smiles"]') == 2
        assert "raw_smiles" not in text and "write=false" not in text
        assert "操作失败" not in text and "请检查输入与连接" not in text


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
