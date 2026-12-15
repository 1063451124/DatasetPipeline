"""Command line entry point."""
import argparse
import json
import os
import re
import signal
import sys
from contextlib import contextmanager, redirect_stdout
from pathlib import Path

from .models import read_report
from .inputs import parse_id_group


@contextmanager
def _scan_output_to_stderr():
    """Reserve CLI stdout for its result, including native library output."""
    try:
        output_fd, error_fd = sys.stdout.fileno(), sys.stderr.fileno()
        sys.stdout.flush()
        saved = os.dup(output_fd)
    except (AttributeError, OSError, ValueError):
        with redirect_stdout(sys.stderr):
            yield
        return
    try:
        os.dup2(error_fd, output_fd)
        with redirect_stdout(sys.stderr):
            yield
    finally:
        sys.stderr.flush()
        os.dup2(saved, output_fd)
        os.close(saved)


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
    scan.add_argument("--threads", type=int, default=8)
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
    export_html_cmd = commands.add_parser("export-html", help="Export an editable offline HTML report")
    export_html_cmd.add_argument("report")
    export_html_cmd.add_argument("--output")
    import_html_cmd = commands.add_parser("import-html", help="Import field descriptions from a reviewed HTML file")
    import_html_cmd.add_argument("report")
    import_html_cmd.add_argument("html_file", type=Path)
    import_html_cmd.add_argument("--output")
    export_desc_cmd = commands.add_parser("export-descriptions", help="Export a CSV worksheet for field descriptions")
    export_desc_cmd.add_argument("report")
    export_desc_cmd.add_argument("--output")
    import_desc_cmd = commands.add_parser("import-descriptions", help="Import field descriptions from .xlsx, .html, or .csv")
    import_desc_cmd.add_argument("report")
    import_desc_cmd.add_argument("review_file", type=Path)
    import_desc_cmd.add_argument("--output")
    args = parser.parse_args(argv)
    if args.command == "scan":
        progress = None
        stop_requested = False
        if os.environ.get('PROBE_PROGRESS_PATH'):
            from .progress import Progress
            progress = Progress(os.environ['PROBE_PROGRESS_PATH'], os.environ['PROBE_TASK_ID'])
            def stop(signum, frame):
                nonlocal stop_requested
                stop_requested = True
                raise KeyboardInterrupt()
            signal.signal(signal.SIGTERM, stop)
        try:
            if progress:
                progress.emit(force=True, ready=True)
            from .runner import run_probe
            trusted = json.loads(Path(args.trusted_content_ids).read_text(encoding="utf-8")) if args.trusted_content_ids else None
            groups = [parse_id_group(group) for group in args.id_input]
            selection = args.inputs[0] if len(args.inputs) == 1 else args.inputs
            with _scan_output_to_stderr():
                result = run_probe(selection, args.output, dataset_name=args.dataset_name, catalog=args.catalog,
                                   mode=args.mode, sample_percent=args.sample_percent,
                                   force_rescan=args.force_rescan, run_dir=args.run_dir, id_inputs=groups,
                                   threads=args.threads, sniff_rows=args.sniff_rows,
                                   evidence_max_chars=args.evidence_max_chars, trusted_content_ids=trusted,
                                   progress=progress.emit if progress else None)
        except BaseException as error:
            if progress:
                progress.finish('stopped' if stop_requested or isinstance(error, KeyboardInterrupt) else 'failed',
                                error=re.sub(r'([a-zA-Z][a-zA-Z0-9+.-]*://[^:/@\s]+:)[^@\s]+(@)',
                                             r'\1***\2', f"{type(error).__name__}: {error}")[:1000])
            raise
        if progress:
            progress.finish('completed', result=result)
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
    elif args.command == "import-xlsx":
        from .export_xlsx import import_review_xlsx
        print(import_review_xlsx(args.report, Path(args.xlsx).expanduser().read_bytes(), args.output)[0])
    elif args.command == "export-html":
        from .report_html import export_html
        print(export_html(args.report, args.output))
    elif args.command == "import-html":
        from .report_html import import_descriptions
        reviewed_html = args.html_file.expanduser().read_text(encoding="utf-8-sig")
        print(import_descriptions(args.report, reviewed_html, args.output)[0])
    elif args.command == "export-descriptions":
        from .report_csv import export_description_csv
        print(export_description_csv(args.report, args.output))
    elif args.command == "import-descriptions":
        from .report_csv import import_description_file
        review_file = args.review_file.expanduser()
        path, count = import_description_file(args.report, review_file.name, review_file.read_bytes(), args.output)
        print(json.dumps({"report_path": str(path), "descriptions_imported": count}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
