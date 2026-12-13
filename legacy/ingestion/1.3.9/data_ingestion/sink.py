"""Source metadata and result accounting common to MongoDB and relational writes."""

import json
from functools import reduce
from operator import getitem
from uuid import NAMESPACE_URL, uuid5

from . import source as inputs

COUNTS = ("read", "inserted", "skipped", "rejected", "recovered_existing")
METADATA_TABLES = {"ingestion_metadata", "ingestion_submissions"}


class WriteFailure(ValueError):
    def __init__(self, message, failures, *, acknowledged=None, row_rejected=True):
        super().__init__(message)
        self.failures = failures
        self.acknowledged = acknowledged
        self.row_rejected = row_rejected


def source_metadata(run, unit):
    binding = run["approval"]["inputs"][unit]
    version = binding.get("content_identity")
    if isinstance(version, str) and version.strip():
        if inputs.SHA256_ID.fullmatch(version):
            version = version.lower()
        # Use the reported location even when reading a verified local copy.
        key = ["source", run["dataset_id"], binding["observed_path"], version]
        source_id = str(uuid5(NAMESPACE_URL, json.dumps(key, ensure_ascii=False)))
    else:
        version = None
        source_id = run["repair"]["source_ids"][unit] if "repair" in run else f"source:{run['run_id']}:{unit}"
    return {
        "source_id": source_id,
        "dataset_id": run["dataset_id"],
        "source_type": "file",
        "source_location": binding["observed_path"],
        "source_scope": None,
        "source_version": version,
    }


def plan_metadata(run):
    approval = run["approval"]
    rules = approval["rules"]
    plan = {
        "plan_id": approval["confirmation_id"],
        "dataset_id": run["dataset_id"],
        "target_location": {k: v for k, v in rules["target"].items() if k != "description"},
        "probe_observation_id": run["observation_id"],
        "probe_report_path": approval["report_path"],
        "approved_by": approval["reviewer"],
        "approved_at": approval["confirmed_at"],
        "rules": rules,
    }
    if "based_on_plan_id" in approval:
        plan["based_on_plan_id"] = approval["based_on_plan_id"]
    return plan


def metadata_entry(kind, record):
    id_field = f"{kind}_id"
    return {"metadata_id": record[id_field], "kind": kind, "dataset_id": record["dataset_id"],
            "details": {key: value for key, value in record.items() if key not in (id_field, "dataset_id")}}


def submission_metadata(run, unit, source):
    binding = run["approval"]["inputs"][unit]
    return {
        "submission_id": f"{run['run_id']}:{unit}",
        "run_id": run["run_id"],
        "unit": unit,
        "plan_id": run["approval"]["confirmation_id"],
        "source_id": source["source_id"],
        "source_location": binding["path"],
        "probe_partition_id": binding["partition_id"],
        "run_directory": run["directory"],
    }


def molecule_comparison(rules):
    identity = rules["id"]
    canonical_path, raw_molecule = (), False
    if identity["mode"] == "smiles":
        canonical_path = next((tuple(field["path"]) for field in rules["derived"]
                               if field.get("builtin") == "SMILES" and field["source"] == identity["source"]), ())
        if not canonical_path:
            canonical_path = next((tuple(f["path"]) for f in rules["fields"] if f["write"]
                                   and f["source"] == identity["source"] and f["type"] == "string"), ())
            raw_molecule = bool(canonical_path)
    return canonical_path, raw_molecule


def molecule_at(document, path):
    try:
        return reduce(getitem, path, document)
    except (KeyError, TypeError):
        return None


def equal_molecule_values(left, right, *, raw=False):
    try:
        if raw:
            left = inputs._molecule_fields(left)["SMILES"]
            right = inputs._molecule_fields(right)["SMILES"]
        return isinstance(left, str) and left == right
    except (TypeError, ValueError, RuntimeError):
        return False


def same_molecule(retained, incoming, path, *, raw=False):
    return equal_molecule_values(molecule_at(retained, path), molecule_at(incoming, path), raw=raw)


def write_batch(sink, session, batch, *, recovering, previous_ids=(), example_limit=0, written_ids=None):
    run = session["run"]
    run_id = run["run_id"]
    number, entries = batch["batch_id"], batch["entries"]
    unit = batch["unit"]
    submission_id = f"{run_id}:{unit}"
    source_file = run["approval"]["inputs"][unit]["path"]
    documents, sent, first, repeats = [], [], {}, {}
    rules = run["approval"]["rules"]
    canonical_path, raw_molecule = molecule_comparison(rules)
    isolate = run["settings"].get("quarantine_write_errors", False)
    row_errors = {}
    for i, entry in enumerate(entries):
        if "document" not in entry:
            continue
        doc = entry["document"]
        doc_id = doc["_id"]
        if doc_id in first:
            at, offset = first[doc_id]
            if canonical_path and not same_molecule(documents[offset], doc, canonical_path, raw=raw_molecule):
                if isolate:
                    row_errors[i] = {"kind": "conflict", "reason": "Different canonical molecules share an _id"}
                    continue
                raise WriteFailure("Different canonical molecules share an _id", [
                    {"position": entry["position"], "kind": "conflict", "reason": "Different canonical molecules share an _id"},
                ])
            repeats[i] = at
        else:
            first[doc_id] = (i, len(documents))
            documents.append({**doc, "submission_id": submission_id})
            sent.append(entry["position"])
    try:
        duplicates, recovered = sink.write_documents(session, documents, canonical_path, recovering=recovering,
                                                     raw_molecule=raw_molecule)
    except WriteFailure as error:
        if not isolate or not error.row_rejected:
            for item in error.failures:
                item["position"] = sent[item["offset"]]
            raise
        if hasattr(sink, "write_isolated"):
            try:
                duplicates, recovered, rejected = sink.write_isolated(
                    session, documents, canonical_path, raw_molecule=raw_molecule,
                )
            except WriteFailure as failure:
                for detail in failure.failures:
                    detail["position"] = sent[detail["offset"]]
                raise
            row_errors.update((first[documents[i]["_id"]][0], detail) for i, detail in rejected.items())
        else:
            # An ordered Mongo write may have committed its prefix. Use the existing
            # recovery ownership check. The SQL writers roll back a failed transaction.
            duplicates, recovered = set(), set()
            for offset, document in enumerate(documents):
                try:
                    duplicate, owned = sink.write_documents(session, [document], canonical_path, recovering=True,
                                                            raw_molecule=raw_molecule)
                except WriteFailure as failure:
                    detail, = failure.failures
                    if not failure.row_rejected:
                        detail["position"] = sent[offset]
                        raise
                    row_errors[first[document["_id"]][0]] = detail
                else:
                    if duplicate:
                        duplicates.add(offset)
                    if owned:
                        recovered.add(offset)
    if callable(previous_ids):
        previous_ids = previous_ids({documents[i]["_id"] for i in recovered}) if recovered else ()
    counts, groups, examples = dict.fromkeys(COUNTS, 0), {}, []
    counts["read"] = len(entries)
    for i, entry in enumerate(entries):
        row = {}
        first_position = None
        if i in row_errors:
            detail = row_errors[i]
            kind = "rejected"
            reason = detail["reason"]
            row["write_error_kind"] = detail["kind"]
            if "code" in detail:
                row["code"] = detail["code"]
        elif "error" in entry:
            kind = "rejected"
            reason = entry["error"]
            if "field" in entry:
                row.update(field=entry["field"], raw=entry["raw"], raw_truncated=entry["raw_truncated"])
        elif "duplicate_id" in entry:
            kind = "skipped"
            first_position = entry["first_position"]
            reason = "duplicate_in_batch" if entry["duplicate_id"] in first else "duplicate_in_source_package"
            row["document_id"] = entry["duplicate_id"]
        elif i in repeats:
            kind = "skipped"
            reason = "duplicate_in_batch"
            first_position = entries[repeats[i]]["position"]
        elif first[entry["document"]["_id"]][1] in duplicates:
            doc_id = entry["document"]["_id"]
            owned = first[doc_id][1] in recovered and doc_id not in previous_ids
            kind = "recovered_existing" if owned else "skipped"
            reason = "write_previously_unconfirmed" if owned else "duplicate_in_target"
        else:
            kind = "inserted"
        counts[kind] += 1
        if written_ids is not None and kind in {"inserted", "recovered_existing"}:
            written_ids.append(entry["document"]["_id"])
        if kind in {"inserted", "recovered_existing"} and len(examples) < example_limit:
            examples.append({"run_id": run_id, "batch_id": number, "position": entry["position"],
                             "source_file": source_file, "submission_id": submission_id,
                             "document_id": entry["document"]["_id"], "kind": kind})
        if kind == "inserted":
            continue
        row["position"] = {k: v for k, v in entry["position"].items() if k not in {"unit", "partition_id"}}
        if first_position is not None:
            row["first_position"] = {k: v for k, v in first_position.items() if k not in {"unit", "partition_id"}}
        if "document" in entry:
            row["document_id"] = entry["document"]["_id"]
        groups.setdefault((kind, reason), []).append(row)
    return counts, [{"kind": kind, "reason": reason, "rows": rows} for (kind, reason), rows in groups.items()], examples


