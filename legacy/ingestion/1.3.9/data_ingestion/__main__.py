"""Command-line entry point for the same operations exposed in the notebook."""

import argparse
import json
import sys
from pathlib import Path

from . import ingest, review


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m data_ingestion")
    commands = parser.add_subparsers(dest="command", required=True)
    inspect = commands.add_parser("inspect")
    inspect.add_argument("report")
    inspect.add_argument("--draft-only", action="store_true", help="output editable field rules for confirm")
    inspect.add_argument("--based-on", help="reuse approved choices for the same Probe observation")
    approve = commands.add_parser("confirm")
    approve.add_argument("report")
    approve.add_argument("draft")
    approve.add_argument("--overrides")
    approve.add_argument("--reviewer", required=True)
    approve.add_argument("--out", required=True)
    approve.add_argument("--python-file")
    approve.add_argument("--based-on", help="previous confirmed.json for a new approval")
    commands.add_parser("ddl", help="print DuckDB or PostgreSQL business table SQL for manual execution").add_argument("confirmed")
    create = commands.add_parser("prepare")
    create.add_argument("confirmed")
    create.add_argument("--connections", required=True)
    create.add_argument("--run-dir", required=True)
    create.add_argument("--settings")
    repair = commands.add_parser("prepare-repair", help="prepare a new task from selected audit rows")
    repair.add_argument("original_run")
    repair.add_argument("--run-dir", required=True)
    repair.add_argument("--settings", help="override selected settings of the original run")
    repair.add_argument("--confirmed", help="approved rules for the same Probe observation")
    repair.add_argument("--kind", choices=("outstanding", "rejected", "skipped"), default="outstanding")
    repair.add_argument("--corrections", help="JSONL with partition_id, record and replacement values")
    repair.add_argument("--only-corrections", action="store_true", help="select only positions listed in corrections")
    repair.add_argument("--applied", nargs="+", default=[], help="already settled repair directories")
    reconcile = commands.add_parser("reconcile", help="account for each original source position")
    reconcile.add_argument("run_dir")
    reconcile.add_argument("--applied", nargs="+", default=[], help="settled repair directories, parents first")
    reconcile.add_argument("--outstanding-file", help="write all remaining audit positions to a new JSONL file")
    for name in ("check", "preview", "run", "result", "events", "export", "indexes"):
        action = commands.add_parser(name)
        action.add_argument("run_dir")
        if name == "run":
            action.add_argument("--max-records", type=int)
        elif name == "preview":
            action.add_argument("--limit", type=int, default=3, choices=range(1, 4))
        elif name == "events":
            action.add_argument("--kind")
            action.add_argument("--limit", type=int, default=20)
        elif name == "indexes":
            action.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    def read_json(path):
        return json.loads(Path(path).read_text(encoding="utf-8")) if path else None

    try:
        if args.command == "inspect":
            out = review.open_report(args.report)
            if args.based_on:
                out["draft"] = review.inherit_rules(out, review.read_confirmed(args.based_on))
            del out["raw"]
            if args.draft_only:
                out = out["draft"]
        elif args.command == "confirm":
            out = review.confirm(args.report, read_json(args.draft), args.reviewer, args.out,
                                 overrides=read_json(args.overrides), python_file=args.python_file, based_on=args.based_on)
        elif args.command == "ddl":
            print(ingest.business_ddl(review.read_confirmed(args.confirmed)["rules"]))
            return 0
        elif args.command == "reconcile":
            out = ingest.reconcile(args.run_dir, applied=args.applied, outstanding_file=args.outstanding_file)
        elif args.command == "prepare-repair":
            previous = Path(args.original_run)
            out = ingest.prepare(args.confirmed or previous / "confirmed.json", previous / "connections.json", args.run_dir,
                                 repair_from=previous, kind=args.kind, corrections=args.corrections,
                                 applied=args.applied, only_corrections=args.only_corrections, settings=read_json(args.settings))
        elif args.command == "prepare":
            out = ingest.prepare(args.confirmed, args.connections, args.run_dir, settings=read_json(args.settings))
        else:
            methods = {"check": ingest.check, "preview": ingest.preview, "run": ingest.execute, "result": ingest.result,
                       "events": ingest.events, "export": ingest.export, "indexes": ingest.indexes}
            options = {key: getattr(args, key) for key in ("max_records", "kind", "limit", "apply")
                       if hasattr(args, key)}
            if args.command == "run":
                options["progress"] = True
            out = methods[args.command](args.run_dir, **options)
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        print(str(error), file=sys.stderr)
        return 1
    print(json.dumps(out, ensure_ascii=False, indent=2, default=str))
    if args.command == "run" and out["totals"]["rejected"]:
        return 2
    if args.command == "reconcile" and not out["all_rows_written"]:
        return 2
    if args.command == "check" and out["missing"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
