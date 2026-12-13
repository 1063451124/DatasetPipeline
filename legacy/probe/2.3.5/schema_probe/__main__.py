"""CLI entry points for scanning, resume and report audit."""
import argparse
from copy import deepcopy
import csv
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from .report import read_report, validate_report
from .report_csv import export_description_csv, import_description_file
from .report_html import export_html
from .report_xlsx import export_review_xlsx
from .scan import create_run, run_scan


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="schema_probe")
    commands = parser.add_subparsers(dest="command", required=True)
    discover = commands.add_parser("discover")
    discover.add_argument("input", nargs="+", help="CSV or Parquet file, directory, glob, or list of files")
    discover.add_argument("--out-dir", required=True)
    discover.add_argument("--dataset-id", required=True)
    discover.add_argument("--mode", choices=("full", "sample"), default="full")
    discover.add_argument("--sample-percent", type=float, default=1.0)
    discover.add_argument("--threads", type=int, default=1)
    discover.add_argument("--sniff-rows", type=int, default=20480, help="Rows to inspect for CSV format detection")
    discover.add_argument("--evidence-max-chars", type=int, default=512)
    discover.add_argument("--id-inputs", action="append", nargs="+", metavar="COLUMN",
                          help="Full only. Source columns that jointly feed one ID. Repeat for more groups.")
    commands.add_parser("resume").add_argument("run_dir")
    commands.add_parser("audit").add_argument("report_path")
    commands.add_parser("self-test")
    export = commands.add_parser("export-html", help="Export an editable offline HTML report")
    export.add_argument("report_path")
    export.add_argument("--out")
    export_csv = commands.add_parser("export-descriptions", help="Export the report as a CSV worksheet for field descriptions")
    export_csv.add_argument("report_path")
    export_csv.add_argument("--out")
    xlsx = commands.add_parser("export-xlsx", help="Export the report with an editable field description column")
    xlsx.add_argument("report_path")
    xlsx.add_argument("--out")
    review = commands.add_parser("import-descriptions", help="Import a filled Excel, CSV or HTML review")
    review.add_argument("report_path")
    review.add_argument("review_file", type=Path)
    review.add_argument("--out")
    args = parser.parse_args(argv)
    try:
        if args.command == "export-html":
            print(export_html(args.report_path, args.out))
            return 0
        if args.command == "export-xlsx":
            print(export_review_xlsx(args.report_path, args.out))
            return 0
        if args.command == "export-descriptions":
            print(export_description_csv(args.report_path, args.out))
            return 0
        if args.command == "import-descriptions":
            review_file = args.review_file.expanduser()
            path, count = import_description_file(args.report_path, review_file.name, review_file.read_bytes(), args.out)
            print(json.dumps({"report_path": str(path), "descriptions_imported": count}, ensure_ascii=False))
            return 0
        if args.command == "audit":
            issues = validate_report(read_report(args.report_path))
            print(json.dumps({"valid": not issues, "issues": issues}, ensure_ascii=False))
            return int(bool(issues))
        if args.command == "self-test":
            self_test()
            return 0
        if args.command == "discover":
            run = create_run(
                args.input[0] if len(args.input) == 1 else args.input, args.out_dir,
                dataset_id=args.dataset_id, mode=args.mode, sample_percent=args.sample_percent,
                threads=args.threads, sniff_rows=args.sniff_rows, evidence_max_chars=args.evidence_max_chars,
                id_inputs=args.id_inputs,
            )
            print(f"RUN {run}", flush=True)
        else:
            run = args.run_dir
        print(json.dumps(run_scan(run), ensure_ascii=False), flush=True)
        return 0
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        print(f"{type(error).__name__}: {error}", file=sys.stderr, flush=True)
        return 1


def self_test() -> None:
    with TemporaryDirectory(prefix="probe-self-test-") as directory:
        root = Path(directory)
        rows = [
            [["1", "12.001", "short", "[1,2]", "NA", "001"], ["-129", "1e3", "wider text", "literal", "\\N", "000"]],
            [["127", "-0.234567", "a very long value", '["x"]', "", "002"], ["0", "0.000", "middle", "[]", "x", "100"]],
        ]
        for index, shard in enumerate(rows):
            with (root / f"input-{index}.csv").open("w", encoding="utf-8-sig", newline="") as output:
                writer = csv.writer(output)
                writer.writerow(["integer", "fraction", "label", "array", "nullable", "id"])
                writer.writerows(shard)
        result = run_scan(create_run(str(root / "input-*.csv"), str(root / "runs"), dataset_id="test"))
        report = read_report(result["report_path"])
        assert result == run_scan(result["run_dir"])
        assert validate_report(report) == []
        fields = report["fields"]
        assert report["scan"]["rows_profiled"] == 4
        assert fields["integer"]["numeric"]["integer_signed_bits"] == 16
        assert fields["fraction"]["numeric"]["decimal_precision"] == 10
        assert fields["fraction"]["numeric"]["decimal_scale"] == 6
        assert fields["label"]["text_length_max"] == len("a very long value")
        assert (fields["nullable"]["confirmed_null_count"], fields["nullable"]["suspected_null_count"]) == (2, 1)
        array = fields["array"]
        assert array["nested"]["path_types"]["$/[]"] == ["int8", "string"]
        assert {e["value"] for e in array["evidence"] if "mixed_lexical_types" in e["reasons"]} == {"[1,2]", '["x"]', "literal"}
        assert any(e["value"] == "001" and "leading_zero" in e["reasons"] for e in fields["id"]["evidence"])
        corrupt = deepcopy(report)
        corrupt["fields"]["array"]["evidence"] = []
        assert any("missing mixed-type evidence" in x for x in validate_report(corrupt))

        sample = run_scan(create_run(
            str(root / "input-*.csv"), str(root / "runs"), dataset_id="sample",
            mode="sample", sample_percent=100,
        ))
        selected = read_report(sample["report_path"])
        assert selected["fields"] == report["fields"]
        assert "sample_materialize" in selected["partitions"][0]["stages_seconds"]
    print("self-test passed")


if __name__ == "__main__":
    sys.exit(main())
