"""Black box entry point. Run exclusively in the isolated reference interpreter."""

import json
import sys
from pathlib import Path


def run():
    import data_ingestion
    from data_ingestion import review, ingest

    args = json.load(sys.stdin)
    assert Path(data_ingestion.__file__).is_relative_to(Path(args["legacy"]))
    assert data_ingestion.__version__ == args["version"]
    folder = Path(args["folder"])
    approval = folder / "confirmed.json"
    run_dir = folder / "run"
    draft = review.open_report(args["report"])["draft"]
    draft.update(id=dict(mode="source", source="key"), target=dict(database=args["db"], collection="old"))
    for field, kind in zip(draft["fields"], args["types"], strict=True):
        field.update(type=kind, nullable=True)
    review.confirm(args["report"], draft, "reference", approval)
    ingest.prepare(
        approval,
        dict(target_uri=args["uri"], metadata_database=args["db"]),
        run_dir,
        settings=dict(workers=1, load_workers=1, adaptive_tuning=False),
    )
    reports = []
    for n in (2, None):
        report = ingest.execute(run_dir, max_records=n)
        reports.append([report["totals"][k] for k in ("read", "inserted", "skipped", "rejected")])
    print(data_ingestion.__version__, reports)
    (folder / "reference.json").write_text(json.dumps(reports))


if __name__ == "__main__":
    run()
