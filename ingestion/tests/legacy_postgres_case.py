"""Run the archived ingestion release in its isolated dependency environment."""

import json
import sys
from pathlib import Path


def run():
    import data_ingestion
    import psycopg
    from data_ingestion import ingest, review

    args = json.load(sys.stdin)
    assert Path(data_ingestion.__file__).is_relative_to(Path(args["legacy"]))
    assert data_ingestion.__version__ == args["version"]
    folder = Path(args["folder"])
    approval = folder / "confirmed.json"
    draft = review.open_report(args["report"])["draft"]
    draft.update(id=dict(mode="source", source="key"),
                 target=dict(backend="postgresql", schema=args["schema"], table="old", id_type="string"))
    for field, kind in zip(draft["fields"], args["types"], strict=True):
        field.update(type=kind, nullable=True)
    review.confirm(args["report"], draft, "reference", approval)
    rules = review.check_rules(review.open_report(args["report"])["report"], draft)
    with psycopg.connect(args["uri"], autocommit=True) as conn:
        from psycopg import sql
        schema = sql.Identifier(args["schema"])
        conn.execute(sql.SQL("CREATE TABLE {}.ingestion_metadata (metadata_id text primary key, kind text NOT NULL, dataset_id text NOT NULL, details jsonb NOT NULL)").format(schema))
        conn.execute(sql.SQL("CREATE TABLE {}.ingestion_submissions (submission_id text primary key, run_id text NOT NULL, unit integer NOT NULL, plan_id text NOT NULL, source_id text NOT NULL, source_location text NOT NULL, probe_partition_id text NOT NULL, run_directory text NOT NULL, status text NOT NULL, started_at timestamptz NOT NULL, completed_at timestamptz)").format(schema))
        conn.execute(ingest.business_ddl(rules))
    ingest.prepare(approval, dict(postgres_dsn=args["uri"], metadata_schema=args["schema"]), folder / "run",
                   settings=dict(workers=1, load_workers=1, adaptive_tuning=False))
    reports = []
    for n in (2, None):
        report = ingest.execute(folder / "run", max_records=n)
        reports.append([report["totals"][k] for k in ("read", "inserted", "skipped", "rejected")])
    (folder / "reference.json").write_text(json.dumps(reports))


if __name__ == "__main__":
    run()
