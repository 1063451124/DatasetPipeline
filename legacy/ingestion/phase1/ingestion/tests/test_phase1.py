import hashlib
import json
import os
from dataclasses import replace

import duckdb
import pytest

from ingestion import review
from ingestion.functions import load_and_validate_python
from ingestion.metadata_store import DuckDBMetadataStore
from ingestion.models import (
    FieldMapping, MoleculeField, PlanDraft, PlanRules, PrimaryKeyRule, PythonCall,
    PythonField, TargetConfig,
)


@pytest.fixture
def inputs(tmp_path):
    source = tmp_path / "input.csv"
    source.write_text("id,tags\n1,[]\n", encoding="utf-8")
    stat = source.stat()
    report = tmp_path / "probe_report.json"
    report.write_text(json.dumps({
        "report_schema_version": 5,
        "dataset_id": "example",
        "columns": ["id", "tags"],
        "fields": {"id": {}, "tags": {}},
        "source_files": [{
            "partition_id": "part-00001", "path": str(source),
            "size_bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns,
            "content_identity": None,
            "parser": {"columns": ["id", "tags"], "encoding": "utf-8",
                       "delimiter": ",", "quote": '"', "escape": ""},
        }],
        "partitions": [{"partition_id": "part-00001", "rows_profiled": 1}],
        "scan": {"mode": "full", "rows_profiled": 1},
    }), encoding="utf-8")
    draft = PlanDraft(
        TargetConfig(backend="mongodb", database="research", collection="samples"),
        PlanRules(PrimaryKeyRule("source", source="id"), (
            FieldMapping("id", False, (), nullable=False),
            FieldMapping("tags", True, ("properties", "tags"), nullable=True, type="array<object>"),
        ), (), True),
    )
    return report, source, draft


@pytest.mark.parametrize(("version", "mode"), [(4, "full"), (5.0, "full"), (5, "sample")])
def test_inspect_requires_full_v5(inputs, version, mode):
    report, _, _ = inputs
    data = json.loads(report.read_text())
    data["report_schema_version"], data["scan"]["mode"] = version, mode
    report.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="Schema Probe"):
        review.inspect_probe(report)


def test_inspect_checks_partition_totals(inputs):
    report, _, _ = inputs
    data = json.loads(report.read_text())
    data["partitions"][0]["rows_profiled"] = 2
    report.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="row totals"):
        review.inspect_probe(report)


@pytest.mark.parametrize("mode", ["source", "smiles", "generated", "python"])
def test_confirm_freezes_plan_without_local_output(tmp_path, inputs, mode):
    report, source, draft = inputs
    if mode in ("source", "smiles"):
        key = PrimaryKeyRule(mode, source="id")
    elif mode == "python":
        key = PrimaryKeyRule(mode, call=PythonCall("make_id", ("id",)))
    else:
        key = PrimaryKeyRule(mode)
    script = tmp_path / "derive.py"
    script.write_text("def make_id(value, /):\n    return str(value)\n", encoding="utf-8")
    draft = replace(draft, rules=replace(draft.rules, primary_key=key))
    db_path = tmp_path / "metadata.duckdb"
    store = DuckDBMetadataStore(db_path)
    with duckdb.connect(str(db_path)) as db:
        assert db.execute("SHOW TABLES").fetchall() == [("ingestion_plans",)]
    plan = review.confirm_plan(report, draft, "reviewer", metadata_store=store, python_file=script)
    assert plan.partitions[0].path == source
    assert plan.partitions[0].expected_rows == 1
    assert plan.rules.fields[0].type is None
    assert plan.rules.fields[1].type == "array<object>"
    with pytest.raises(TypeError):
        plan.partitions[0].parser["encoding"] = "different"
    DuckDBMetadataStore(db_path).save_plan(plan)
    with duckdb.connect(str(db_path)) as db:
        row = db.execute("SELECT plan_id, rules_json, reviewer FROM ingestion_plans").fetchall()
    assert len(row) == 1 and row[0][::2] == (plan.plan_id, "reviewer")
    rules = json.loads(row[0][1])
    assert rules["check_conflicts"] is True
    assert rules["partitions"][0]["expected_rows"] == 1
    assert (rules["python_source"] is not None) == (mode == "python")
    if mode == "python":
        assert rules["python_source"]["source"] == script.read_text()
    with pytest.raises(ValueError, match="Different content"):
        store.save_plan(replace(plan, reviewer="other"))


@pytest.mark.parametrize(("change", "message"), [("missing_type", "field type"),
    ("truncate", "truncate_places"), ("nested_collision", "conflicting target path"),
    ("unknown_input", "must be Probe columns")])
def test_confirm_validates_draft(tmp_path, inputs, change, message):
    report, _, draft = inputs
    ignored, written = draft.rules.fields
    if change == "missing_type":
        draft = replace(draft, rules=replace(draft.rules, fields=(ignored, replace(written, type=None))))
    elif change == "truncate":
        draft = replace(draft, rules=replace(draft.rules, fields=(ignored, replace(written, truncate_places=2))))
    elif change == "nested_collision":
        draft = replace(draft, rules=replace(draft.rules, derived_fields=(
            MoleculeField("SMILES", "id", ("properties",)),
        )))
    else:
        draft = replace(draft, rules=replace(draft.rules, derived_fields=(
            PythonField(PythonCall("derive", ("absent",)), ("derived",), "string", False),
        )))
    with pytest.raises(ValueError, match=message):
        review.confirm_plan(report, draft, "reviewer",
                            metadata_store=DuckDBMetadataStore(tmp_path / "metadata.duckdb"))


def test_confirm_validates_override_and_captures_python_snapshot(tmp_path, inputs):
    report, source, draft = inputs
    override = tmp_path / "copied.csv"
    override.write_bytes(source.read_bytes())
    data = json.loads(report.read_text())
    data["source_files"][0]["content_identity"] = "sha256:" + hashlib.sha256(source.read_bytes()).hexdigest()
    report.write_text(json.dumps(data))
    script = tmp_path / "derive.py"
    script.write_text("def weight(value, /, scale=1):\n    return float(value) * scale\n")
    rules = replace(draft.rules, derived_fields=(
        PythonField(PythonCall("weight", ("id",)), ("properties", "mw"), "float64", False, 8),
    ))
    store = DuckDBMetadataStore(tmp_path / "metadata.duckdb")
    plan = review.confirm_plan(report, replace(draft, rules=rules), "reviewer",
                               metadata_store=store, python_file=script,
                               overrides={"part-00001": override})
    assert plan.partitions[0].path == override
    assert plan.python_source.source == script.read_text()
    script.write_text("raise RuntimeError('edited')\n")
    assert plan.python_source.source.startswith("def weight")
    override.write_bytes(source.read_bytes().replace(b"1", b"2"))
    with pytest.raises(ValueError, match="SHA256"):
        review.confirm_plan(report, draft, "reviewer", metadata_store=store,
                            overrides={"part-00001": override})
    with pytest.raises(ValueError, match="Unknown partition overrides"):
        review.confirm_plan(report, draft, "reviewer", metadata_store=store, overrides={"invalid": override})


def test_confirm_checks_file_stat_and_existence(inputs):
    report, source, draft = inputs
    observed = source.stat().st_mtime_ns
    os.utime(source, ns=(observed, observed + 2_000_000_000))
    with pytest.raises(ValueError, match="modification time"):
        review.confirm_plan(report, draft, "reviewer", metadata_store=None)
    source.unlink()
    with pytest.raises(ValueError, match="source file not found"):
        review.confirm_plan(report, draft, "reviewer", metadata_store=None)


def test_confirm_saves_database_before_replacing_local_plan(tmp_path, inputs, monkeypatch):
    report, _, draft = inputs
    db_path = tmp_path / "metadata.duckdb"
    store = DuckDBMetadataStore(db_path)
    output = tmp_path / "plan.json"
    output.write_text("previous", encoding="utf-8")
    real_replace = os.replace

    def checked_replace(temp, final):
        data = json.loads(temp.read_text())
        with duckdb.connect(str(db_path)) as db:
            assert db.execute("SELECT plan_id FROM ingestion_plans").fetchall() == [(data["plan_id"],)]
        assert output.read_text() == "previous"
        real_replace(temp, final)

    monkeypatch.setattr(review.os, "replace", checked_replace)
    plan = review.confirm_plan(report, draft, "reviewer", metadata_store=store, plan_path=output)
    written = json.loads(output.read_text())
    assert written["plan_id"] == plan.plan_id
    assert written["partitions"][0]["expected_rows"] == 1


def test_metadata_failure_preserves_existing_local_file(tmp_path, inputs):
    report, _, draft = inputs
    output = tmp_path / "plan.json"
    output.write_text("previous", encoding="utf-8")

    class FailingStore:
        def save_plan(self, plan):
            raise RuntimeError("metadata unavailable")

    with pytest.raises(RuntimeError, match="metadata unavailable"):
        review.confirm_plan(report, draft, "reviewer", metadata_store=FailingStore(), plan_path=output)
    assert output.read_text() == "previous"


def test_local_write_failure_keeps_confirmed_metadata(tmp_path, inputs, monkeypatch):
    report, _, draft = inputs
    db_path = tmp_path / "metadata.duckdb"
    store = DuckDBMetadataStore(db_path)
    output = tmp_path / "plan.json"
    output.write_text("previous", encoding="utf-8")
    before = set(tmp_path.iterdir())

    def failed_replace(temp, final):
        raise PermissionError("fixture cannot replace output")

    monkeypatch.setattr(review.os, "replace", failed_replace)
    with pytest.raises(OSError, match="was saved to metadata") as failed:
        review.confirm_plan(report, draft, "reviewer", metadata_store=store, plan_path=output)
    with duckdb.connect(str(db_path)) as db:
        plan_id, = db.execute("SELECT plan_id FROM ingestion_plans").fetchone()
    assert plan_id in str(failed.value)
    assert output.read_text() == "previous"
    assert set(tmp_path.iterdir()) == before


@pytest.mark.parametrize(("definition", "arguments", "valid"), [
    ("def transform(a, /, b=1): pass", ("one",), True),
    ("def transform(*args): pass", ("one", "two"), True),
    ("def transform(*, required): pass", ("one",), False),
    ("def transform(a, /, *, required): pass", ("one",), False),
    ("def transform(a, b): pass", ("one",), False),
    ("def transform(a): pass", ("one", "two"), False),
    ("transform = None", (), False),
    ("unrelated = None", (), False),
])
def test_custom_functions_bind_positionally(tmp_path, definition, arguments, valid):
    script = tmp_path / "derive.py"
    script.write_text(definition + "\n", encoding="utf-8")
    call = PythonCall("transform", arguments)
    if valid:
        assert load_and_validate_python(script, [call]).source == script.read_text()
    else:
        with pytest.raises(ValueError, match="transform"):
            load_and_validate_python(script, [call])
