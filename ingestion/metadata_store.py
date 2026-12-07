import json
from pathlib import Path
from typing import Protocol, cast

from .models import JsonValue, Plan, _json_value


class MetadataStore(Protocol):
    def save_plan(self, plan: Plan, /) -> None: ...


class DuckDBMetadataStore:
    def __init__(self, db_path: Path) -> None:
        import duckdb

        self._db_path = db_path.resolve()
        with duckdb.connect(str(self._db_path)) as connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS ingestion_plans (
                    plan_id VARCHAR PRIMARY KEY,
                    dataset_id VARCHAR NOT NULL,
                    probe_report_path VARCHAR NOT NULL,
                    target_config_json JSON NOT NULL,
                    rules_json JSON NOT NULL,
                    reviewer VARCHAR NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL
                )
            """)

    def save_plan(self, plan: Plan, /) -> None:
        import duckdb

        rules = cast(dict[str, JsonValue], _json_value(plan.rules))
        rules["partitions"] = _json_value(plan.partitions)
        rules["python_source"] = _json_value(plan.python_source)
        payload = (
            plan.dataset_id,
            str(plan.probe_report_path),
            json.dumps(_json_value(plan.target), ensure_ascii=False, sort_keys=True, allow_nan=False),
            json.dumps(rules, ensure_ascii=False, sort_keys=True, allow_nan=False),
            plan.reviewer,
            plan.created_at,
        )
        with duckdb.connect(str(self._db_path)) as connection:
            conflict = None
            try:
                inserted = connection.execute("""
                    INSERT INTO ingestion_plans VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (plan_id) DO NOTHING
                    RETURNING plan_id
                """, (plan.plan_id, *payload)).fetchone()
                if inserted is not None:
                    return
            except (duckdb.ConstraintException, duckdb.TransactionException) as error:
                # A concurrent insert can report a conflict at commit despite DO NOTHING.
                conflict = error
            existing = connection.execute("""
                SELECT dataset_id, probe_report_path, target_config_json, rules_json,
                       reviewer, created_at
                FROM ingestion_plans WHERE plan_id = ?
            """, (plan.plan_id,)).fetchone()
            if existing is None and conflict is not None:
                raise conflict
            if existing != payload:
                raise ValueError(f"Different content already exists for plan_id {plan.plan_id}") from conflict
