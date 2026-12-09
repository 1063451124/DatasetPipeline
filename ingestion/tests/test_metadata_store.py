from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier

import duckdb
import pytest

from ingestion.metadata_store import DuckDBMetadataStore
from ingestion.models import Plan, PlanRules, PrimaryKeyRule, TargetConfig


@pytest.mark.parametrize("same_payload", [True, False])
def test_concurrent_saves_preserve_one_immutable_plan(tmp_path, same_payload):
    path = tmp_path / "metadata.duckdb"
    store = DuckDBMetadataStore(path)
    plan = Plan(
        plan_id="test-plan", dataset_id="example", probe_report_path=Path("/fixture/probe_report.json"),
        target=TargetConfig("postgresql", schema="public", table="samples"),
        rules=PlanRules(PrimaryKeyRule("generated"), (), (), False),
        partitions=(), python_source=None, reviewer="reviewer-0", created_at=datetime.now(timezone.utc),
    )
    workers = 4
    barrier = Barrier(workers, timeout=10)

    def save(index: int) -> tuple[str, bool]:
        candidate = plan if same_payload else replace(plan, reviewer=f"reviewer-{index}")
        barrier.wait()
        try:
            store.save_plan(candidate)
        except ValueError as error:
            assert "Different content" in str(error)
            return candidate.reviewer, False
        return candidate.reviewer, True

    with ThreadPoolExecutor(max_workers=workers) as pool:
        successes = [reviewer for reviewer, success in pool.map(save, range(workers)) if success]
    assert len(successes) == (workers if same_payload else 1)
    with duckdb.connect(str(path)) as connection:
        assert connection.execute("SELECT reviewer FROM ingestion_plans").fetchall() == [(successes[0],)]
