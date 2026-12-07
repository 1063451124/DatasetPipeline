"""MongoDB business writes and source metadata."""

import json
import re
from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
from time import perf_counter, sleep

from .sink import METADATA_TABLES, WriteFailure, metadata_entry, same_molecule


_SOURCE_LINK_BATCH_ROWS = 4096
_SOURCE_LINK_INITIAL_ROWS = 1024
_SOURCE_LINK_MIN_ROWS = 128
_SOURCE_LINK_READ_ROWS = 1024
_SOURCE_LINK_MIN_READ_ROWS = 128
_SOURCE_LINK_SLOW_SECONDS = 2.0
_SOURCE_LINK_FAST_SECONDS = 0.25
_SOURCE_LINK_FAST_BATCHES = 8
_SOURCE_LINK_GROW_ROWS = 256
_SOURCE_LINK_BATCH_BYTES = 4 * 1024**2

# Document and per-document index constraints in an ordered insert reply.
# Command, availability and unknown errors keep the batch pending for recovery.
_DOCUMENT_REJECTIONS = frozenset({
    22, 52, 53, 55, 56, 57, 357, 378, 10334,  # BSON structure, field names and document size
    121,  # collection validator
    171, 201, 11000, 16755,  # parallel arrays, index keys, unique indexes, geospatial keys
})


def retryable(error):
    from pymongo.errors import AutoReconnect, CursorNotFound, PyMongoError

    # DLT and the batch receipt code preserve the original PyMongo error as a cause.
    while error is not None:
        if isinstance(error, WriteFailure) and any(row.get("uncertain") for row in error.failures):
            return True
        if isinstance(error, PyMongoError):
            return isinstance(error, (AutoReconnect, CursorNotFound)) or error.timeout
        error = error.__cause__
    return False


def _client(uri):
    from pymongo import MongoClient

    return MongoClient(uri, appname="data-ingestion", retryWrites=False,
                       serverSelectionTimeoutMS=5000, socketTimeoutMS=120000)


def _database(client, name, concern=None):
    from pymongo.write_concern import WriteConcern

    return client.get_database(name, write_concern=WriteConcern(**(
        concern or {"w": "majority", "j": True, "wtimeout": 30000})))


def _target(client, target, *, required=False):
    from pymongo import ReadPreference
    from pymongo.read_concern import ReadConcern

    database = _database(client, target["database"], target.get("write_concern"))
    name = target["collection"]
    info = next(database.list_collections(filter={"name": name}), None)
    if info is None:
        if required:
            raise ValueError(f"Create collection {database.name}.{name} before ingestion")
        return None, {"status": "absent", "indexes": []}
    options = info.get("options", {})
    if info.get("type") != "collection" or options.get("capped"):
        raise ValueError("The target must be an ordinary writable collection")
    hello = client.admin.command("hello")
    if hello.get("msg") == "isdbgrid" and database.command("collStats", name).get("sharded") is not False:
        raise ValueError("This ingestion writer requires an unsharded target")
    majority = database.write_concern.document.get("w") == "majority"
    collection = database.get_collection(name, read_preference=ReadPreference.PRIMARY,
                                         read_concern=ReadConcern("majority" if majority else "local"))
    indexes = list(collection.list_indexes())
    if not any(i["name"] == "_id_" and dict(i["key"]) == {"_id": 1} for i in indexes):
        raise ValueError("The target _id index is unavailable")
    uuid = info.get("info", {}).get("uuid")
    if uuid is None:
        raise ValueError("The target collection identity is unavailable")
    unique = [{**i, "key": [list(k) for k in i["key"].items()]}
              for i in indexes if i["name"] == "_id_" or i.get("unique")]
    uuid_bytes = uuid.bytes if hasattr(uuid, "bytes") else bytes(uuid)
    identity = {"uuid": uuid_bytes.hex(), "replica_set": hello.get("setName"),
                "validator": options.get("validator", {}), "collation": options.get("collation"),
                "validation_level": options.get("validationLevel", "strict"),
                "validation_action": options.get("validationAction", "error"),
                "unique_indexes": sorted(unique, key=lambda index: index["name"])}
    return collection, {"status": "present", "identity": identity, "indexes": indexes}


def inspect_target(target, connection):
    with _client(connection["target_uri"]) as client:
        return _target(client, target, required=True)[1]


def _require_metadata(database):
    collections = {item["name"]: item["info"]["uuid"] for item in database.list_collections(
        filter={"name": {"$in": sorted(METADATA_TABLES)}, "type": "collection"})}
    missing = sorted(METADATA_TABLES - collections.keys())
    if missing:
        raise ValueError(f"Create metadata collections in {database.name}: {', '.join(missing)}")
    return collections


def _check_metadata(connection):
    from pymongo.errors import PyMongoError

    try:
        with _client(connection["metadata_uri"]) as client:
            database = client[connection["metadata_database"]]
            _require_metadata(database)
    except PyMongoError as error:
        raise RuntimeError(f"Metadata MongoDB connection failed ({type(error).__name__})") from error


@contextmanager
def open_run(run, *, target_identity, settled_sources=()):
    from bson.json_util import CANONICAL_JSON_OPTIONS, dumps

    connection = run["connection"]
    target = {**run["approval"]["rules"]["target"], "write_concern": run["settings"]["write_concern"]}
    if connection["metadata_database"] == target["database"] and target["collection"] in METADATA_TABLES:
        raise ValueError("Choose a business collection outside the metadata collections")
    with _client(connection["target_uri"]) as business, _client(connection["metadata_uri"]) as metadata_client:
        metadata = _database(metadata_client, connection["metadata_database"])
        collection, info = _target(business, target, required=True)
        # MongoDB writes can create a missing collection, so verify both namespaces first.
        identity = dumps({"business": info["identity"], "database": metadata.name,
                          "metadata": _require_metadata(metadata)}, json_options=CANONICAL_JSON_OPTIONS, sort_keys=True)
        if target_identity is not None and target_identity != identity:
            raise ValueError("The original Mongo target identity or constraints changed (business or metadata collections)")
        for item in settled_sources:
            found = metadata.ingestion_submissions.find_one(
                {"_id": item["submission_id"], "source_id": item["source_id"],
                 "plan_id": run["approval"]["confirmation_id"], "run_id": run["run_id"]}, {"_id": 1})
            if found is None:
                raise ValueError(f"Original submission is missing or changed: {item['submission_id']}")
        business = info["identity"]
        submission_index = next((index["name"] for index in info["indexes"]
                                 if list(index["key"].items()) in [[("submission_id", 1)], [("submission_id", -1)]]
                                 and not index.get("partialFilterExpression") and not index.get("hidden")
                                 and index.get("collation") == business["collation"]), None)
        ordered = bool(business["validator"] or business["collation"] or len(business["unique_indexes"]) > 1)
        yield {"metadata": metadata, "collection": collection, "run": run, "target_identity": identity,
               "ordered_load": ordered, "submission_index": submission_index,
               "int64_paths": int64_paths(run["approval"]["rules"])}


def _check_bson():
    from bson import BSON

    example = {"i": 3, "f": 1.234, "b": True, "nested": {"a": [False, "001", None]}}
    decoded = BSON(BSON.encode(example)).decode()
    if decoded != example or tuple(type(decoded[key]) for key in ("i", "f", "b")) != (int, float, bool):
        raise RuntimeError("MongoDB BSON round-trip failed")


def _write(collection, documents, *, molecule, canonical_path=("SMILES",), raw_molecule=False, measure=nullcontext):
    from pymongo.errors import BulkWriteError

    duplicates = set()
    pending = list(enumerate(documents))
    inserted = 0
    while pending:
        try:
            with measure("mongo_insert_confirm"):
                result = collection.insert_many([doc for _, doc in pending], ordered=True)
        except BulkWriteError as error:
            info = error.details or {}
            errors = info.get("writeErrors") or []
            failure = errors[0] if len(errors) == 1 else {}
            index = failure.get("index")
            if (info.get("writeConcernErrors") or info.get("errorLabels") or failure.get("errorLabels")
                    or type(index) is not int or not 0 <= index < len(pending)
                    or type(info.get("nInserted")) is not int or info["nInserted"] != index):
                raise RuntimeError("Mongo write result is not fully acknowledged") from error
            inserted += index
            offset, rejected = pending[index]
            pattern = failure.get("keyPattern")
            value = failure.get("keyValue")
            message = failure.get("errmsg", "")
            id_index = (pattern == {"_id": 1} if pattern is not None
                        else re.search(r"index:\s+_id_\s+dup key", message) is not None)
            code = failure.get("code")
            if code == 11000 and id_index and value is not None and value.get("_id") != rejected["_id"]:
                raise RuntimeError("Mongo duplicate reply refers to another document") from error
            if code != 11000 or not id_index:
                kind = "conflict" if failure.get("code") == 11000 else "write_rejected"
                raise WriteFailure(f"Mongo write rejected at batch offset {offset}: {message[:600]}",
                                   [{"offset": offset, "kind": kind, "code": failure.get("code"), "reason": message[:600]}],
                                   acknowledged=inserted, row_rejected=code in _DOCUMENT_REJECTIONS) from error

            # A duplicate is allowed. Check the remaining IDs in one query before
            # retrying the remaining new documents in their original order.
            tail = pending[index:]
            projection = {".".join(canonical_path): 1} if molecule else {"_id": 1}
            with measure("mongo_duplicate_lookup"):
                existing = {row["_id"]: row for row in collection.find(
                    {"_id": {"$in": [doc["_id"] for _, doc in tail]}}, projection, hint="_id_")}
            pending = []
            for position, doc in tail:
                retained = existing.get(doc["_id"])
                if retained is None and position != offset:
                    pending.append((position, doc))
                    continue
                if retained is None or molecule and not same_molecule(retained, doc, canonical_path, raw=raw_molecule):
                    reason = "Cannot verify duplicate _id"
                    raise WriteFailure(f"{reason} at batch offset {position}",
                                       [{"offset": position, "kind": "conflict", "code": 11000, "reason": reason,
                                         "uncertain": retained is None}],
                                       acknowledged=inserted, row_rejected=retained is not None) from error
                duplicates.add(position)
        else:
            if not result.acknowledged or len(result.inserted_ids) != len(pending):
                raise RuntimeError("Mongo insert outcome is not confirmed")
            break
    return duplicates


def _register_metadata(session, entry):
    metadata_id = entry.pop("metadata_id")
    session["metadata"].ingestion_metadata.update_one(
        {"_id": metadata_id, "kind": entry["kind"]}, {"$setOnInsert": entry}, upsert=True,
    )


def register_plan(session, plan):
    entry = metadata_entry("plan", plan)
    entry["details"]["approved_at"] = datetime.fromisoformat(plan["approved_at"])
    _register_metadata(session, entry)


def register_source(session, source):
    _register_metadata(session, metadata_entry("source", source))


def register_submission(session, submission):
    document = {k: v for k, v in submission.items() if k != "submission_id"}
    document.update(status="open", started_at=datetime.now(timezone.utc), completed_at=None)
    session["metadata"].ingestion_submissions.update_one(
        {"_id": submission["submission_id"]}, {"$setOnInsert": document}, upsert=True,
    )


def existing_in_submission(session, ids, submission_id):
    return {row["_id"] for row in session["collection"].find(
        {"_id": {"$in": ids}, "submission_id": submission_id}, {"_id": 1}, hint="_id_")}


def int64_paths(rules):
    return [(field["path"], field["type"] == "array<int64>")
            for field in [*rules["fields"], *rules["derived"]]
            if field.get("write", True) and field["type"] in {"int64", "array<int64>"}]


def apply_int64_types(document, paths):
    from bson.int64 import Int64

    # DLT stores Python integers as JSON. Restore the approved BSON width at the writer.
    for path, is_array in paths:
        parent = document
        for key in path[:-1]:
            parent = parent[key]
        name = path[-1]
        value = parent[name]
        if value is not None:
            parent[name] = [Int64(item) for item in value] if is_array else Int64(value)


def write_documents(session, documents, canonical_path, *, recovering, raw_molecule=False):
    collection = session["collection"]
    measure = session.get("measure", nullcontext)
    if documents and (sources := session.get("source_ids")) is not None:
        source_id = sources[documents[0]["submission_id"]]
        for doc in documents:
            doc["metadata_id"] = source_id
    if session["int64_paths"]:
        for doc in documents:
            apply_int64_types(doc, session["int64_paths"])
    duplicates = _write(collection, documents, molecule=bool(canonical_path), canonical_path=canonical_path,
                        raw_molecule=raw_molecule, measure=measure)
    recovered = set()
    if recovering and duplicates:
        with measure("mongo_recovery_lookup"):
            owners = existing_in_submission(session, [documents[i]["_id"] for i in duplicates], documents[0]["submission_id"])
        recovered = {i for i in duplicates if documents[i]["_id"] in owners}
    return duplicates, recovered


def submission_counts(session, ids):
    groups = session["collection"].aggregate([
        {"$match": {"submission_id": {"$in": ids}}},
        {"$group": {"_id": {"s": "$submission_id", "m": "$metadata_id"}, "rows": {"$sum": 1}}},
    ])
    return {(v["_id"]["s"], v["_id"].get("m")): v["rows"] for v in groups}


def read_examples(session, keys):
    from bson.json_util import dumps

    result = []
    for key in keys:
        document = session["collection"].find_one({"_id": key["document_id"], "submission_id": key["submission_id"]})
        if document is not None:
            result.append({**key, "document": json.loads(dumps(document))})
    return result


def link_source(session, source, submission_id, *, backfill=True):
    source_id = source["source_id"]
    submissions = session["metadata"].ingestion_submissions
    key = {"_id": submission_id, "source_id": source_id, "plan_id": session["run"]["approval"]["confirmation_id"],
           "run_id": session["run"]["run_id"]}
    control = session.setdefault("source_link", {})
    if control.get("submission_id") != submission_id:
        control.clear()
        control.update(submission_id=submission_id, read_rows=_SOURCE_LINK_READ_ROWS,
                       batch_rows=min(_SOURCE_LINK_INITIAL_ROWS, _SOURCE_LINK_BATCH_ROWS),
                       decreases=0, increases=0)
    control["operation"] = "check_submission"
    submission = submissions.find_one({**key, "status": {"$in": ["open", "completed"]}}, {"status": 1})
    if submission is None:
        raise ValueError(f"Original submission is missing or changed: {submission_id}")
    if submission["status"] == "completed":
        control["operation"] = "completed"
        return
    if backfill:
        control["operation"] = "register_source"
        register_source(session, source)
        _backfill_source(session, source_id, submission_id, control)

    control["operation"] = "complete_submission"
    result = submissions.update_one(
        {**key, "status": "open"},
        {"$set": {"status": "completed", "completed_at": datetime.now(timezone.utc)}},
    )
    if not result.matched_count and submissions.find_one({**key, "status": "completed"}, {"_id": 1}) is None:
        raise ValueError(f"Could not confirm completed submission: {submission_id}")
    control["operation"] = "completed"


def _backfill_source(session, source_id, submission_id, control):
    from pymongo.errors import PyMongoError

    minimum = min(_SOURCE_LINK_MIN_ROWS, _SOURCE_LINK_BATCH_ROWS)
    collection = session["collection"]
    owned = {"submission_id": submission_id}
    pending = {**owned, "metadata_id": None}
    change = {"$set": {"metadata_id": source_id}}
    fast_batches = 0

    def reduce_batch():
        previous = control["batch_rows"]
        control["batch_rows"] = max(minimum, previous // 2)
        if control["batch_rows"] < previous:
            control["decreases"] += 1

    def link_batch(ids):
        nonlocal fast_batches
        rows = control["batch_rows"]
        control["operation"] = "update_documents"
        control["last_batch_rows"] = len(ids)
        started = perf_counter()
        try:
            result = collection.update_many({**pending, "_id": {"$in": ids}}, change, hint="_id_")
        except PyMongoError as error:
            control["last_update_seconds"] = perf_counter() - started
            if error.timeout:
                reduce_batch()
            raise
        elapsed = perf_counter() - started
        control["last_update_seconds"] = elapsed
        session["acknowledged_source_links"] = session.get("acknowledged_source_links", 0) + result.modified_count
        if elapsed >= _SOURCE_LINK_SLOW_SECONDS:
            fast_batches = 0
            reduce_batch()
            if rows == minimum:
                sleep(min(0.5, elapsed / 4))
        elif elapsed <= _SOURCE_LINK_FAST_SECONDS and len(ids) == rows and rows < _SOURCE_LINK_BATCH_ROWS:
            fast_batches += 1
            if fast_batches == _SOURCE_LINK_FAST_BATCHES:
                control["batch_rows"] = min(_SOURCE_LINK_BATCH_ROWS, rows + _SOURCE_LINK_GROW_ROWS)
                control["increases"] += 1
                fast_batches = 0
        else:
            fast_batches = 0
        control["operation"] = "read_documents"

    # Filter by the immutable submission key so attaching metadata doesn't move the cursor.
    index = session["submission_index"]
    control["operation"] = "read_documents"
    control["scan"] = "submission_index" if index else "collection"
    cursor = collection.find(owned, {"_id": 1, "metadata_id": 1}).hint(index or [("$natural", 1)])
    ids, size = [], 0
    try:
        with cursor.batch_size(control["read_rows"]) as rows:
            for row in rows:
                if row.get("metadata_id") is not None:
                    continue
                document_id = row["_id"]
                item_size = 16 + (len(document_id.encode("utf-8")) if isinstance(document_id, str) else 8)
                if ids and size + item_size > _SOURCE_LINK_BATCH_BYTES:
                    link_batch(ids)
                    ids, size = [], 0
                ids.append(document_id)
                size += item_size
                if len(ids) == control["batch_rows"]:
                    link_batch(ids)
                    ids, size = [], 0
            if ids:
                link_batch(ids)
    except PyMongoError as error:
        if control["operation"] == "read_documents" and error.timeout:
            control["read_rows"] = max(_SOURCE_LINK_MIN_READ_ROWS, control["read_rows"] // 2)
        raise


def indexes(target, connection, requested, *, apply=False):
    with _client(connection["target_uri"]) as client:
        collection, info = _target(client, target)
        actual = info["indexes"]
        collation = info.get("identity", {}).get("collation")
        # Use the same catalog check before and after creation.
        def matching_index(item, keys):
            return ([list(k) for k in item["key"].items()] == keys and item.get("collation") == collation
                    and not any(item.get(k) for k in ("unique", "sparse", "partialFilterExpression", "hidden"))
                    and "expireAfterSeconds" not in item)
        changes = []
        for wanted in requested:
            keys = wanted["keys"]
            matching = [item for item in actual if matching_index(item, keys)]
            named = next((item for item in actual if item["name"] == wanted["name"]), None)
            state = "conflict" if named is not None and named not in matching else "present" if matching else "missing"
            changes.append({**wanted, "status": state, "actual_name": matching[0]["name"] if matching else None})
        if apply:
            if collection is None:
                raise ValueError("Create the target collection before applying indexes")
            if any(item["status"] == "conflict" for item in changes):
                raise ValueError("Approved index names conflict with existing definitions")
            for item in changes:
                if item["status"] == "missing":
                    item["actual_name"] = collection.create_index([tuple(k) for k in item["keys"]],
                                                                 name=item["name"], unique=False)
                    item["status"] = "created"
            catalog = {entry["name"]: entry for entry in collection.list_indexes()}
            for item in changes:
                entry = catalog.get(item["actual_name"])
                if entry is None or not matching_index(entry, item["keys"]):
                    raise ValueError(f"Index definition could not be verified after apply: {item['name']}")
        return {"target_status": info["status"], "applied": apply, "indexes": changes}
