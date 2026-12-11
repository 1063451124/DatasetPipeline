"""Command line entry point."""
import argparse
import json
from pathlib import Path

from .models import read_report
from .inputs import parse_id_group


def main(argv=None):
    parser = argparse.ArgumentParser(prog="schema_probe")
    commands = parser.add_subparsers(dest="command", required=True)
    scan = commands.add_parser("scan")
    scan.add_argument("inputs", nargs="+")
    scan.add_argument("--output", required=True)
    scan.add_argument("--dataset-name", required=True)
    scan.add_argument("--catalog", required=True)
    scan.add_argument("--mode", choices=("full", "sample"), default="full")
    scan.add_argument("--sample-percent", type=float, default=1.0)
    scan.add_argument("--force-rescan", action="store_true")
    scan.add_argument("--run-dir")
    scan.add_argument("--id-input", action="append", default=[], help="Comma-separated source ID columns")
    scan.add_argument("--threads", type=int, default=1)
    scan.add_argument("--sniff-rows", type=int, default=20480)
    scan.add_argument("--evidence-max-chars", type=int, default=512)
    scan.add_argument("--trusted-content-ids", help="JSON file mapping absolute paths to SHA-256 values")
    audit = commands.add_parser("audit")
    audit.add_argument("report")
    export = commands.add_parser("export-xlsx")
    export.add_argument("report")
    export.add_argument("--output")
    load = commands.add_parser("import-xlsx")
    load.add_argument("report")
    load.add_argument("xlsx")
    load.add_argument("--output")
    args = parser.parse_args(argv)
    if args.command == "scan":
        from .runner import run_probe
        trusted = json.loads(Path(args.trusted_content_ids).read_text(encoding="utf-8")) if args.trusted_content_ids else None
        groups = [parse_id_group(group) for group in args.id_input]
        selection = args.inputs[0] if len(args.inputs) == 1 else args.inputs
        result = run_probe(selection, args.output, dataset_name=args.dataset_name, catalog=args.catalog,
                           mode=args.mode, sample_percent=args.sample_percent,
                           force_rescan=args.force_rescan, run_dir=args.run_dir, id_inputs=groups,
                           threads=args.threads, sniff_rows=args.sniff_rows,
                           evidence_max_chars=args.evidence_max_chars, trusted_content_ids=trusted)
        print(json.dumps(result, ensure_ascii=False))
    elif args.command == "audit":
        try:
            read_report(args.report)
            errors = []
        except (OSError, ValueError, KeyError, TypeError, OverflowError) as error:
            errors = [str(error)]
        print(json.dumps({"valid": not errors, "errors": errors}, ensure_ascii=False))
        return int(bool(errors))
    elif args.command == "export-xlsx":
        from .export_xlsx import export_review_xlsx
        print(export_review_xlsx(args.report, args.output))
    else:
        from .export_xlsx import import_review_xlsx
        print(import_review_xlsx(args.report, Path(args.xlsx).read_bytes(), args.output)[0])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
