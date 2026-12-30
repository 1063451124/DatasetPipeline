import json
import os
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import duckdb
import pytest
from openpyxl import load_workbook

from dataset_catalog import open_catalog
from schema_probe import run_probe, source
from schema_probe.export_xlsx import export_review_xlsx, import_review_xlsx
from ingestion import Connection, Control, IngestionService, Status, Target
from ingestion.functions import bind_source, reopen_functions
from ingestion.metadata_store import TAG, MetadataStore, _decode
from ingestion.targets.common import Column, Index, Snapshot, diff

TARGET = Target.postgres("test", "sample", 't"1')
CONN = Connection.direct("secret-must-not-appear")
SYSTEM = (Column("_id", "TEXT", False), Column("run_id", "TEXT", False))


class Controlled(IngestionService):
    snapshot = Snapshot(TARGET, "fixture")
    reads = 0

    def _adapter(self, target):
        return self

    def inspect(self, target, connection):
        assert connection == CONN
        self.reads += 1
        return self.snapshot


def probe(root, catalog, prefix="a", **kw):
    files = [root / f"{prefix}{i}.csv" for i in range(2)]
    for n, path in enumerate(files):
        path.write_text(f"id,value,note\n00{n},{n},{prefix}\n01{n},{n + 2},b\n", encoding="utf-8-sig")
    return run_probe(list(map(str, files)), root / "out", dataset_name="same", catalog=str(catalog), **kw)


@pytest.fixture(scope="module")
def sample(tmp_path_factory):
    root = tmp_path_factory.mktemp("pr1")
    db = root / "metadata.duckdb"
    full = probe(root, db, id_inputs=[["id"]])
    other = probe(root, db, prefix="b")
    sampled = run_probe(
        [p["path"] for p in full["input_binding"]],
        root / "out",
        catalog=str(db),
        dataset_name="same",
        mode="sample",
        sample_percent=100,
    )
    return db, full, other, sampled


@pytest.fixture
def scene(tmp_path, sample):
    db = tmp_path / "metadata.duckdb"
    shutil.copyfile(sample[0], db)
    return Controlled(control=Control.local(db), work_root=tmp_path), sample[1], db


def draft_for(service, full):
    draft = service.build_draft(service.inspect_probe(full), TARGET)
    assert draft.check_conflicts is True
    draft.id_rule = dict(mode="source", source="id")
    draft.fields[1].update(write=True, path=["plan_id"], type="int32")
    return draft


def approve(service, draft, request=None, review=None, **opts):
    result = review or service.check_target(draft, connection=CONN)
    return service.approve_plan(
        draft,
        connection=CONN,
        reviewer="reviewer",
        review_id=result.review_id,
        request_id=request or uuid4().hex,
        **opts,
    )


def reviewed(full, tmp_path, descriptions):
    path = Path(full["report_path"])
    out = export_review_xlsx(path, tmp_path / "review.xlsx")
    book = load_workbook(out)
    for i, value in enumerate(descriptions, 2):
        book["字段报告"][f"C{i}"] = value
    book.save(out)
    book.close()
    return import_review_xlsx(path, out.read_bytes(), tmp_path / "reviewed.json")[0]


def test_p01_identity_and_facts(scene, sample, tmp_path):
    svc, full, db = scene
    other, sampled = sample[-2:]
    i = svc.inspect_probe(full)
    assert i == svc.inspect_observation(full["observation_id"])
    assert [p["expected_rows"] for p in i.binding["partitions"]] == [2, 2]
    assert svc.inspect_probe(other).observation_id != i.observation_id
    for key in ("observation_id", "source_id"):
        with pytest.raises(ValueError):
            svc.inspect_probe(full | {key: other[key]})
    assert i.mode == "full"
    viewed = svc.inspect_probe(sampled)
    assert viewed.mode == "sample"
    assert not viewed.registered
    with pytest.raises(ValueError, match="Unregistered"):
        svc.inspect_observation(sampled["observation_id"])
    assert all(part["expected_rows"] is None for part in viewed.binding["partitions"])
    draft = svc.build_draft(viewed, TARGET)
    draft.id_rule = {"mode": "generated"}
    assert svc.validate_draft(draft).valid
    with pytest.raises(ValueError, match="Full"):
        approve(svc, draft)
    draft.inspection = replace(viewed, mode="full")
    with pytest.raises(ValueError, match="Unregistered"):
        approve(svc, draft)
    with svc._store._session() as q:
        assert q("SELECT count(*) FROM metadata.ingestion_plans").fetchone()[0] == 0
    data = json.loads(Path(full["report_path"]).read_text())
    data["scan"]["threads"] += 1
    path = tmp_path / "modified.json"
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="facts"):
        svc.inspect_probe(path)
    other = Controlled(control=Control.local(tmp_path / "empty.db"), work_root=tmp_path)
    d = draft_for(other, full)
    assert not d.inspection.registered
    with pytest.raises(ValueError, match="Unregistered"):
        approve(other, d)


def test_p01_descriptions(scene, tmp_path):
    service, full, _ = scene
    path = reviewed(full, tmp_path, ["编号", "质量", "注释"])
    draft = draft_for(service, path)
    draft.fields[1].update(description_mode="manual", description="人工")
    draft.fields[2].update(description_mode="clear")
    plan = approve(service, draft)
    path = reviewed(full, tmp_path, ["新编号", "新质量", "新注释"])
    child = service.build_draft(service.inspect_probe(path), TARGET, based_on_plan_id=plan.plan_id)
    assert [f["description"] for f in child.fields] == ["新编号", "人工", None]
    assert [f["description_mode"] for f in child.fields] == ["inherit", "manual", "clear"]
    assert approve(service, child).based_on_plan_id == plan.plan_id


def test_p02_binding_and_snapshot(scene, tmp_path, monkeypatch):
    svc, full, db = scene
    log = []
    sha = source.compute_sha256
    monkeypatch.setattr(source, "compute_sha256", lambda path: log.append(path) or sha(path))
    i = svc.inspect_probe(full)
    assert not log
    files = full["input_binding"]
    a, b = [f["partition_id"] for f in files]
    x, y = [f["path"] for f in files]
    moved = shutil.copyfile(x, tmp_path / "moved.csv")
    bound = svc.inspect_probe(full, input_binding={a: "bad"}, overrides={a: moved})
    assert [p["path"] for p in bound.binding["partitions"]] == [str(moved), y]
    assert log == [str(moved), y]
    for paths in ({a: y}, {a: y, b: x}, {"unknown": y}):
        with pytest.raises(ValueError):
            svc.inspect_probe(full, overrides=paths)
    with pytest.raises(ValueError):
        svc.inspect_probe(full, input_binding=files + files)
    store = open_catalog(str(db))
    first = store.find_dataset(i.binding["content_fingerprint"])
    store.register_dataset(replace(first, source_id=str(uuid4()), content_fingerprint="f" * 64))
    log.clear()
    assert svc.inspect_probe(full) == i
    assert log == [x, y]


def test_p02_changed_mtime_and_bare_hash(tmp_path, monkeypatch):
    db = tmp_path / "metadata.duckdb"
    full = probe(tmp_path, db)
    path = Path(full["report_path"])
    data = json.loads(path.read_text())
    for file in data["source_files"]:
        file["content_identity"] = file["content_identity"].removeprefix("sha256:")
    path.write_text(json.dumps(data))
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    first = Path(data["source_files"][0]["path"])
    stat = first.stat()
    os.utime(first, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
    log = []
    sha = source.compute_sha256
    monkeypatch.setattr(source, "compute_sha256", lambda name: log.append(name) or sha(name))
    assert svc.inspect_probe(path).registered
    assert log == [p["path"] for p in full["input_binding"]]


def test_p02_real_moved_cache_and_parquet(tmp_path):
    db = tmp_path / "metadata.duckdb"
    paths = [tmp_path / f"{i}.parquet" for i in (1, 2)]
    for n, p in enumerate(paths):
        with duckdb.connect() as con:
            con.sql(f"select {n} as v, [1,2] as a").write_parquet(str(p))
    opts = dict(output_root=tmp_path, dataset_name="t", catalog=str(db))
    run_probe(list(map(str, paths)), **opts)
    paths = [p.rename(tmp_path / ("new" + p.name)) for p in paths]
    result = run_probe(list(map(str, paths)), **opts)
    assert result["reused"]
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    i = svc.inspect_probe(result)
    assert [p["path"] for p in i.binding["partitions"]] == list(map(str, paths))
    assert i.binding["partitions"][0]["parser"]["native_types"]["v"] == "INTEGER"
    d = svc.build_draft(i, TARGET)
    d.id_rule = {"mode": "generated"}
    paths[0].write_bytes(paths[1].read_bytes())
    with pytest.raises(ValueError):
        approve(svc, d)


@pytest.mark.parametrize("backend", ["postgres", "local"])
def test_p03_shared_control(tmp_path, backend):
    dsn = os.getenv("TEST_POSTGRES_DSN") if backend == "postgres" else str(tmp_path / "metadata.duckdb")
    if not dsn:
        pytest.skip("Set TEST_POSTGRES_DSN to a disposable PostgreSQL database")
    control = getattr(Control, backend)(dsn)
    with ThreadPoolExecutor(4) as pool:
        stores = list(pool.map(lambda _: MetadataStore(control), range(4)))
    svc = Controlled(control=control, work_root=tmp_path)
    for prefix in ("first", "second"):
        result = probe(tmp_path, dsn, prefix, force_rescan=True)
        draft = draft_for(svc, result)
        draft.fields[1].update(description_mode="manual", description="A\x00B")
        plan = approve(svc, draft)
        assert plan == svc.get_plan(plan.plan_id)
        assert plan.payload["fields"][1]["description"] == "A\x00B"
        assert CONN.value not in plan.plan_json
        with pytest.raises(ValueError):
            stores[0].save_plan(replace(plan, reviewer="someone"))
        rid = uuid4().hex
        options = {"max_rejected": 11}
        run = svc.create_run(plan.plan_id, request_id=rid, options=options)
        assert run.budget is None
        assert run == svc.create_run(plan.plan_id, request_id=rid, options=options)
        with pytest.raises(ValueError):
            svc.create_run(plan.plan_id, request_id=rid, options={"workers": 2})
        assert run.unsettled == 4 and run.status == Status.PREPARED
        assert svc.list_runs(source_id=result["source_id"]).items[0] == run
    store = stores[0]
    intent = uuid4().hex

    def save(s):
        return s.save_plan(replace(plan, approval_request_id=intent, plan_id=uuid4().hex))

    with ThreadPoolExecutor(4) as pool:
        winners = list(pool.map(save, stores))
    assert len({p.plan_id for p in winners}) == 1
    with pytest.raises(ValueError):
        store.save_plan(replace(plan, approval_request_id=intent, reviewer="different"))
    assert svc.list_runs(status=Status.PREPARED).total >= 2
    with store._session() as q:
        names = q(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='metadata'"
        ).fetchall()
        assert {n for (n,) in names} == {
            "ingestion_runs",
            "ingestion_plans",
            "source_datasets",
            "probe_observations",
        }
        cols = q("""SELECT column_name FROM information_schema.columns WHERE table_schema='metadata'
                    AND table_name='ingestion_runs' AND data_type IN ('JSON','jsonb')""").fetchall()
        assert {n for (n,) in cols} == {
            "options_json",
            "cursor_and_schema_json",
            "pending_json",
            "stats_and_error_json",
        }

    def claim(s):
        try:
            return s.update_run(run.run_id, 0, None, owner_id="one", status="running")
        except ValueError as e:
            assert "Stale" in str(e)

    with ThreadPoolExecutor(4) as pool:
        assert list(pool.map(claim, stores)).count(1) == 1
    with pytest.raises(ValueError, match="Stale"):
        store.update_run(run.run_id, 1, "other", status="completed")
    value = {TAG: ["\0", {"a\0b": TAG}, {"__dataset_catalog_jsonb__": True}]}
    assert store.update_run(run.run_id, 1, "one", pending_json=value) == 2
    with store._session() as q:
        raw = q("SELECT pending_json FROM metadata.ingestion_runs WHERE run_id=?", [run.run_id]).fetchone()[
            0
        ]
    assert _decode(raw, store.pg) == value
    assert svc.get_run(run.run_id).revision == 2
    cursor = {"partition_id": "part-00001", "record_index": 1, "budget": 3}
    store.update_run(run.run_id, 2, "one", cursor_and_schema_json=cursor)
    assert svc.get_run(run.run_id).budget == 3
    assert svc.list_runs(source_id=result["source_id"]).items[0].budget == 3
    assert svc.list_runs(limit=1).total >= 2


def test_p04_plan_replay_paths_and_reopen(scene, tmp_path):
    svc, full, db = scene
    d = draft_for(svc, full)
    for path in [["a.b"], ["a", "b"], ["a", "c"], ["a_b"], ["a", "_id"]]:
        d.fields.append(d.fields[1] | {"path": path})
    assert svc.validate_draft(d).valid
    for path in [["a"], ["a", "b"], ["a", "b", "child"], ["_id"], ["run_id"], ["Plan_ID"], ["中" * 22]]:
        d.fields.append(d.fields[1] | {"path": path})
        assert not svc.validate_draft(d).valid
        d.fields.pop()
    review = svc.check_target(d, connection=CONN)
    assert '"t""1"' in review.ddl[0]
    plan = approve(svc, d, "intent", review)
    assert plan == approve(svc, d, "intent", review)
    assert plan.payload["policies"]["check_conflicts"]
    assert plan.payload["fields"][1]["path"] == ["plan_id"]
    d.check_conflicts = False
    with pytest.raises(ValueError, match="conflict"):
        approve(svc, d, "intent")
    env = os.environ | {"PYTHONPATH": str(Path(__file__).resolve().parents[2])}
    script = """from ingestion import Control, IngestionService
import sys
s = IngestionService(control=Control.local(sys.argv[1]), work_root='new')
print(s.get_plan(sys.argv[2]).plan_digest)
"""
    out = subprocess.check_output(
        [sys.executable, "-c", script, str(db), plan.plan_id], env=env, cwd=tmp_path, text=True
    )
    assert out.strip() == plan.plan_digest


def test_p04_export_failure(scene, tmp_path, monkeypatch):
    svc, full, db = scene
    d = draft_for(svc, full)
    out = tmp_path / "approved.json"
    audit = []

    def fail(*args):
        audit.append("replace")
        raise OSError("disk")

    with monkeypatch.context() as m:
        m.setattr(os, "replace", fail)
        m.setattr(os, "fsync", lambda fd: audit.append("sync"))
        with pytest.raises(OSError, match="committed") as error:
            approve(svc, d, "export", plan_path=out)
    assert audit[-2:] == ["sync", "replace"]
    plan_id = str(error.value).split()[1]
    p = svc.get_plan(plan_id)
    assert not out.exists() and p.approval_request_id == "export"
    assert svc.export_plan(plan_id, out) == out == svc.export_plan(plan_id, out)
    assert json.loads(out.read_text())["plan_json"] == p.payload
    with pytest.raises(FileExistsError):
        svc.export_plan(plan_id, full["report_path"])
    assert out.read_bytes().find(CONN.value.encode()) == -1


BASE = Snapshot(TARGET, "db", "oid", SYSTEM + (Column("old", "BIGINT"),), nonempty=True)


@pytest.mark.parametrize(
    "change",
    [
        dict(columns=BASE.columns[1:]),
        dict(columns=BASE.columns[::2]),
        dict(columns=SYSTEM),
        dict(columns=SYSTEM + (Column("renamed", "BIGINT"),)),
        dict(columns=SYSTEM + (Column("old", "INTEGER"),)),
        dict(columns=SYSTEM + (Column("old", "JSONB"),)),
        dict(primary_key=("old",)),
        dict(object_id="other"),
        dict(columns=BASE.columns + (Column("required", "TEXT", False),)),
        dict(indexes=(Index("u", (("old", 1),), unique=True),)),
    ],
)
def test_p05_block_whole_diff(change):
    after = replace(BASE, **change)
    mixed = replace(after, columns=after.columns + (Column("legal", "TEXT"),))
    actions, reasons = diff(BASE, mixed)
    assert not actions and reasons


def test_p05_snapshot_only_and_drift(scene, tmp_path):
    svc, full, db = scene
    d = draft_for(svc, full)
    raw = IngestionService(control=Control.local(db), work_root=tmp_path)
    with pytest.raises(NotImplementedError):
        raw.check_target(replace(d, target=Target("duckdb", "test", "t")), connection=CONN)
    with pytest.raises(RuntimeError, match="PG_COMMAND") as exc_info:
        raw.check_target(d, connection=CONN)
    assert CONN.value not in str(exc_info.value)
    # Only the indexed projection is under review in this scenario.
    d.fields[0]["write"] = d.fields[2]["write"] = False
    d.indexes = [{"name": "idx", "keys": [["plan_id", -1]]}]
    svc.snapshot = replace(BASE, columns=BASE.columns + (Column("plan_id", "SMALLINT"),))
    r = svc.check_target(d, connection=CONN)
    assert not r.blockers
    assert [a["op"] for a in r.changes["ordered_actions"]] == ["widen", "index"]
    assert r.changes["after"]["columns"][2]["name"] == "old"
    svc.snapshot = BASE
    with pytest.raises(ValueError, match="expired"):
        approve(svc, d, review=r)
    p = approve(svc, d)
    assert [a["op"] for a in p.payload["approved_changes"]["ordered_actions"]] == ["add", "index"]
    assert svc.reads == 4
    svc.snapshot = replace(BASE, columns=BASE.columns[1:])
    blocked = svc.check_target(d, connection=CONN)
    assert blocked.blockers and not blocked.ddl
    with pytest.raises(ValueError, match="Blocked"):
        approve(svc, d, review=blocked)
    with svc._store._session() as q:
        assert (
            q("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='sample'").fetchone()[0]
            == 0
        )


def test_p05_mongo_and_widening():
    target = Target.mongo("db", "coll")
    mongo = Snapshot(target, "instance")
    created = replace(mongo, columns=(Column("_id", "string", False), Column("run_id", "string", False)))
    assert diff(mongo, created)[0][0]["op"] == "create"
    for old, new in [("SMALLINT", "INTEGER"), ("SMALLINT", "BIGINT"), ("INTEGER", "BIGINT")]:
        before = replace(BASE, columns=SYSTEM + (Column("n", old),))
        after = replace(before, columns=SYSTEM + (Column("n", new),))
        assert diff(before, after)[0][0]["op"] == "widen"
        assert diff(replace(before, target=target), replace(after, target=target))[1]


@pytest.mark.parametrize(
    "definition,n,valid",
    [
        ("def f(a, /, b=1): pass", 1, True),
        ("def f(*args): pass", 2, True),
        ("def f(*, required): pass", 1, False),
        ("def f(a, /, *, required): pass", 1, False),
        ("def f(a,b): pass", 1, False),
        ("def f(a): pass", 2, False),
        ("f=None", 1, False),
        ("other=None", 1, False),
    ],
)
def test_p06_bind(definition, n, valid):
    calls = [dict(function="f", inputs=["id"] * n)]
    if valid:
        assert callable(bind_source(definition, calls)["f"])
    else:
        with pytest.raises(ValueError):
            bind_source(definition, calls)


def test_p06_frozen_functions_and_revision(scene, tmp_path):
    svc, full, db = scene
    d = draft_for(svc, full)
    d.fields[0].update(description_mode="manual", description="固定")
    d.derived = [dict(function="f", inputs=["id", "note"], path=["derived"], type="string", nullable=True)]
    script = tmp_path / "functions.py"
    script.write_text("def f(a,*,b): return a+b")
    assert not svc.validate_draft(d, python_file=script).valid
    script.write_text("def f(a,b): return a+b")
    assert svc.validate_draft(d, python_file=script).valid
    p = approve(svc, d, python_file=script)
    child = svc.build_draft(d.inspection, TARGET, based_on_plan_id=p.plan_id)
    old = svc.check_target(child, connection=CONN)
    script.write_text("def f(a,b): return b+a")
    with pytest.raises(ValueError, match="expired"):
        approve(svc, child, review=old, python_file=script)
    assert svc.validate_draft(child, python_file=script).valid
    r = svc.check_target(child, connection=CONN)
    assert old.review_id != r.review_id
    child.derived[0]["inputs"].reverse()
    assert svc.check_target(child, connection=CONN).review_id != r.review_id
    new = approve(svc, child)
    script.unlink()
    assert new.payload["fields"][0]["description"] == "固定"
    assert reopen_functions(svc.get_plan(p.plan_id))["f"]("a", "b") == "ab"
    assert reopen_functions(svc.get_plan(new.plan_id))["f"]("a", "b") == "ba"


def test_p04_failure_before_export(scene, tmp_path, monkeypatch):
    svc, full, db = scene
    draft = draft_for(svc, full)
    out = tmp_path / "existing.json"
    out.write_text("keep")

    def unavailable(plan):
        raise RuntimeError("store")

    monkeypatch.setattr(svc._store, "save_plan", unavailable)
    with pytest.raises(RuntimeError, match="store"):
        approve(svc, draft, plan_path=out)
    assert out.read_text() == "keep"


def test_p04_invalid_rules_and_all_key_modes(scene):
    svc, full, _ = scene
    draft = draft_for(svc, full)
    field = draft.fields[1]
    for invalid in (
        dict(type=None),
        dict(truncate_places=2),
        dict(nullable=1),
        dict(type="int128"),
        dict(type="float64", truncate_places=9),
        dict(storage="wrong"),
        dict(rename="new"),
    ):
        draft.fields[1] = field | invalid
        assert not svc.validate_draft(draft).valid
    draft.fields[1] = field
    for mode in ("source", "smiles", "generated", "python"):
        rule = {"mode": mode}
        if mode in ("source", "smiles"):
            rule["source"] = "id"
        if mode == "python":
            rule.update(function="key", inputs=["id"])
            draft.functions = "def key(x): return x"
        draft.id_rule = rule
        assert svc.validate_draft(draft).valid
    draft.derived = [dict(function="key", inputs=["missing"], path=["other"], type="string", nullable=True)]
    assert not svc.validate_draft(draft).valid
    draft.derived[0].update(inputs=["id"], path=["plan_id", "inner"])
    assert not svc.validate_draft(draft).valid


def test_p03_version_gate_and_secrets(tmp_path, monkeypatch):
    assert CONN.value not in repr(CONN)
    assert CONN.value not in repr(Control.postgres(CONN.value))
    monkeypatch.setattr(duckdb, "__version__", "1.5.99")
    db = tmp_path / "metadata.duckdb"
    MetadataStore(Control.local(db))
    for wrong in ("1.4.9", "1.6.0", "2.0.0"):
        monkeypatch.setattr(duckdb, "__version__", wrong)
        with pytest.raises(RuntimeError, match="1.5"):
            MetadataStore(Control.local(db))


def test_pg_unknown_semantics_and_integer_reuse(scene):
    svc, full, _ = scene
    draft = draft_for(svc, full)
    draft.fields[0]["write"] = False
    draft.fields[2].update(type="object")
    svc.snapshot = replace(BASE, columns=SYSTEM + (Column("plan_id", "BIGINT"), Column("note", "JSONB")))
    review = svc.check_target(draft, connection=CONN)
    assert not review.blockers and not review.ddl
    after = review.changes["after"]["columns"]
    assert after[2]["physical"] == "BIGINT"
    assert draft.fields[1]["type"] == "int32"
    assert after[3]["semantics"] == "object/preserve"
    assert review.changes["before"]["columns"][3]["semantics"] == ""
    plan = approve(svc, draft, review=review)
    assert plan.payload["approved_changes"]["ordered_actions"] == []
    assert plan.payload["fields"][1]["type"] == "int32"
    for old in (
        Column("note", "JSONB", semantics="map/preserve"),
        Column("note", "TEXT"),
        Column("note", "JSONB", nullable=False),
    ):
        svc.snapshot = replace(svc.snapshot, columns=svc.snapshot.columns[:3] + (old,))
        assert svc.check_target(draft, connection=CONN).blockers == ("Incompatible column note",)


@pytest.mark.parametrize("missing", ["_id", "run_id"])
def test_one_system_column_blocker(missing):
    before = replace(BASE, columns=tuple(c for c in BASE.columns if c.name != missing))
    for after in (before, BASE):
        actions, blockers = diff(before, after)
        assert not actions
        assert len(blockers) == 1 and missing in blockers[0]


MONGO = Target.mongo("example", "records")


def test_mongo_existing_collection_has_no_column_ddl(scene):
    svc, full, _ = scene
    svc.snapshot = Snapshot(
        MONGO,
        "cluster",
        "uuid",
        (Column("_id", "string", False), Column("run_id", "string", False)),
        nonempty=True,
    )
    draft = svc.build_draft(svc.inspect_probe(full), MONGO)
    draft.id_rule = {"mode": "generated"}
    draft.fields[0]["nullable"] = False
    checked = svc.check_target(draft, connection=CONN)
    assert not checked.blockers and not checked.changes["ordered_actions"] and not checked.ddl
    draft.indexes = [{"name": "ix", "keys": [["id", 1]]}]
    plan = approve(svc, draft)
    assert [a["op"] for a in plan.payload["approved_changes"]["ordered_actions"]] == ["index"]
    svc.snapshot = replace(svc.snapshot, blockers=("validator incompatible",))
    assert svc.check_target(draft, connection=CONN).blockers == ("validator incompatible",)
    svc.snapshot = replace(svc.snapshot, blockers=(), indexes=(Index("ix", (("id", -1),)),))
    conflict = svc.check_target(draft, connection=CONN)
    assert conflict.blockers and not conflict.ddl


@pytest.mark.parametrize("backend", ["local", "postgres"])
def test_created_target_new_observation_and_drift(tmp_path, backend):
    dsn = os.getenv("TEST_POSTGRES_DSN") if backend == "postgres" else str(tmp_path / "metadata.duckdb")
    if not dsn:
        pytest.skip("Set TEST_POSTGRES_DSN to a disposable PostgreSQL database")
    svc = Controlled(control=getattr(Control, backend)(dsn), work_root=tmp_path)
    first = probe(tmp_path, dsn, force_rescan=True)
    a = draft_for(svc, first)
    a.fields[1].update(description_mode="manual", description="人工")
    a.fields.append(a.fields[1] | {"path": ["copy"], "description_mode": "clear"})
    parent = approve(svc, a)
    assert parent.payload["target_identity"]["object_id"] is None
    assert parent.payload["approved_changes"]["ordered_actions"][0]["op"] == "create"
    created = tuple(Column(**c) for c in parent.payload["approved_changes"]["after"]["columns"])
    svc.snapshot = Snapshot(TARGET, "fixture", "oid1", created, nonempty=True)
    source_path = tmp_path / "next.csv"
    source_path.write_text("new_col,value,id\n" + "".join(f"{i}.12,{i},00{i}\n" for i in range(6)))
    result = run_probe(
        str(source_path), tmp_path / "next", dataset_name="same", catalog=dsn, force_rescan=True
    )
    fresh = svc.inspect_probe(reviewed(result, tmp_path, ["新增", "新质量", "新编号"]))
    assert fresh.source_id != a.inspection.source_id
    with pytest.raises(ValueError, match="target"):
        svc.build_draft(fresh, replace(TARGET, schema="other"), based_on_plan_id=parent.plan_id)
    b = svc.build_draft(fresh, TARGET, based_on_plan_id=parent.plan_id)
    assert b.null_tokens == ("", "\\N")
    assert [f["path"] for f in b.fields] == [["new_col"], ["plan_id"], ["copy"], ["id"]]
    assert [f["description"] for f in b.fields] == ["新增", "人工", None, "新编号"]
    assert b.fields[0]["type"] == "float64"
    assert all(f["write"] and f["storage"] == "preserve" for f in b.fields)
    child = approve(svc, b)
    assert child.payload["policies"]["check_conflicts"] is True
    assert child.payload["target_identity"]["object_id"] == "oid1"
    changes = child.payload["approved_changes"]
    assert [(c["op"], c["column"]["name"]) for c in changes["ordered_actions"]] == [("add", "new_col")]
    assert "note" in {c["name"] for c in changes["after"]["columns"]}
    assert svc.get_plan(parent.plan_id) == parent
    c = svc.build_draft(fresh, TARGET, based_on_plan_id=child.plan_id)
    for drift in (dict(instance="other"), dict(object_id="replacement")):
        original = svc.snapshot
        svc.snapshot = replace(original, **drift)
        with pytest.raises(ValueError, match="parent plan target"):
            approve(svc, c)
        svc.snapshot = original


def test_probe_suggestions_from_real_nested_parquet(tmp_path):
    path = tmp_path / "nested.parquet"
    db = tmp_path / "metadata.duckdb"
    with duckdb.connect() as con:
        con.sql("""select 4.25::decimal(8,2) price, {'k': 1} obj, [{'k': 1}] objs,
                          [[1,2],[3]] nested, map(['k'], [1]) attrs, null::varchar empty_col
                   from range(6)""").write_parquet(str(path))
    result = run_probe(str(path), tmp_path, dataset_name="nested", catalog=str(db))
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    draft = svc.build_draft(svc.inspect_probe(result), TARGET)
    types = {item["source"]: item["type"] for item in draft.fields}
    assert types == {
        "price": "float64",
        "obj": "object",
        "objs": "array<object>",
        "nested": "array<array<int32>>",
        "attrs": "map",
        "empty_col": "string",
    }
    assert all(f["write"] and f["storage"] == "preserve" for f in draft.fields)
    draft.id_rule = {"mode": "generated"}
    assert svc.validate_draft(draft).valid


def test_projection_policy_matrix_and_internal_errors(scene, monkeypatch):
    from ingestion import review

    svc, full, _ = scene
    d = draft_for(svc, full)
    original = d.fields[1]

    def valid(kind, **changes):
        d.fields[1] = original | {"type": kind} | changes
        return svc.validate_draft(d).valid

    for kind in ("json", "array<json>", "array<array<json>>"):
        assert valid(kind)
    for inner in ("array<int32>", "object", "map", "json"):
        assert valid(f"array<{inner}>", storage="item_json_text")
    for kind in (
        "array<int32>",
        "array<string>",
        "array",
        "json",
        "array<bad>",
        "array<>",
        "array<datetime>",
    ):
        assert not valid(kind, storage="item_json_text")
    assert not valid("array<datetime>")
    assert not valid("array<array<datetime>>")
    assert valid("array<timestamp>", time_policy="utc_naive")
    assert not valid("timestamptz", time_policy="utc_naive")
    for missing in ("error", "null", "omit"):
        assert valid("string", missing=missing)
    assert not valid("string", missing="invented")
    assert not valid("string", time_policy="guess")
    d.target = MONGO
    for kind in ("date", "time", "interval"):
        assert not valid(f"array<{kind}>")
        assert not valid(f"array<array<{kind}>>")
    assert not valid("time", time_policy="utc_midnight")
    assert valid("array<date>", time_policy="utc_midnight")
    assert valid("date", time_policy="utc_midnight")

    def broken(*args):
        raise AttributeError("implementation defect")

    monkeypatch.setattr(review, "projection_type", broken)
    with pytest.raises(AttributeError, match="implementation defect"):
        svc.validate_draft(d)


def test_partial_sample_is_preview_only(tmp_path):
    db = tmp_path / "metadata.duckdb"
    result = probe(tmp_path, db, mode="sample", sample_percent=40)
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    i = svc.inspect_probe(result)
    assert i.mode == "sample" and not i.registered
    with pytest.raises(ValueError, match="Unregistered"):
        svc.inspect_observation(result["observation_id"])
    draft = svc.build_draft(i, TARGET)
    draft.id_rule = {"mode": "generated"}
    assert svc.validate_draft(draft).valid
    with pytest.raises(ValueError, match="Full"):
        approve(svc, draft)


def test_offset_timestamp_requires_explicit_pg_policy(tmp_path):
    path = tmp_path / "tz.parquet"
    db = tmp_path / "metadata.duckdb"
    with duckdb.connect() as con:
        con.sql(
            "SELECT t, [t] AS ts FROM (SELECT TIMESTAMPTZ '2026-01-01 12:00:00+08' AS t)"
        ).write_parquet(str(path))
    svc = Controlled(control=Control.local(db), work_root=tmp_path)
    result = run_probe(str(path), tmp_path, dataset_name="tz", catalog=str(db))
    d = svc.build_draft(svc.inspect_probe(result), TARGET)
    assert [item["type"] for item in d.fields] == ["timestamptz", "array<timestamptz>"]
    d.id_rule = {"mode": "generated"}
    assert svc.validate_draft(d).valid
    for field, kind in zip(d.fields, ("timestamp", "array<timestamp>"), strict=True):
        field["type"] = kind
        assert not svc.validate_draft(d).valid
        field["time_policy"] = "utc_naive"
        assert svc.validate_draft(d).valid


def test_worker_detaches_catalog_between_transactions_and_rolls_back(tmp_path):
    store = MetadataStore(Control.local(tmp_path / "metadata.duckdb"))
    with store.worker_scope():
        with store._session(write=True) as query:
            query("CREATE TABLE metadata.sentinel (id INTEGER)")
        host = store._worker.host
        with store._session() as query:
            assert query("SELECT * FROM metadata.sentinel").fetchall() == []
        assert host is not None and store._worker.host is host
        # An independent process needs a write lock while the worker is alive.
        subprocess.run(
            [sys.executable, "-c", """
import duckdb, sys
with duckdb.connect(sys.argv[1]) as db:
    db.execute('INSERT INTO metadata.metadata.sentinel VALUES (1)')
""", store.control.value],
            check=True, timeout=30,
        )
        with pytest.raises(RuntimeError, match="rollback"):
            with store._session(write=True) as query:
                query("INSERT INTO metadata.sentinel VALUES (2)")
                raise RuntimeError("rollback")
        with store._session() as query:
            assert query("SELECT * FROM metadata.sentinel").fetchall() == [(1,)]
    assert store._worker.host is None
