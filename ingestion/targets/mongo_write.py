"""Ordered writes. Positions are always indices into the original pending package."""

import json
from typing import NamedTuple

from ..models import Outcome, sanitize_text
from .bson_values import EncodedResult

ROW_ERRORS = {22, 52, 53, 55, 56, 57, 121, 171, 201, 357, 378, 10334, 11000, 16755}


def _validation_detail(err):
    parts = {}
    if err.get("errmsg"):
        parts["errmsg"] = err["errmsg"]
    info = err.get("errInfo")
    if isinstance(info, dict):
        if "details" in info:
            parts["details"] = info["details"]
        elif info:
            parts["errInfo"] = info
    elif info is not None:
        parts["errInfo"] = info
    if not parts:
        return ""
    text = json.dumps(parts, ensure_ascii=False, separators=(",", ":"), default=str)
    return sanitize_text(text, max_len=512)


class SendFailure(NamedTuple):
    position: int  # index in the ordered todo list across all sends
    inserted_in_send: int
    reason: str
    detail: str


class OrderedWriter:
    def __init__(self, col, projection, policies, hello, options, *, plain=False):
        self.col = col
        self.projection = projection
        self.compare = policies["check_conflicts"]
        self.quarantine = policies["quarantine_write_errors"]
        self.sparse_lookup = plain and self.quarantine
        # Mongo accepts one insert_many up to maxWriteBatchSize docs and
        # maxMessageSizeBytes (16 MiB on 3.6+) per message; leave 16 KiB for
        # command overhead. Prefer the server's limits over tiny client defaults.
        # A transport limit is not a settlement barrier. Runs without the
        # separate limit retain their original admission and replay boundaries.
        self.max_rows = options["package_rows"]
        self.send_rows = min(options.get("mongo_write_rows", self.max_rows), hello["maxWriteBatchSize"])
        if "mongo_write_rows" not in options:
            self.max_rows = self.send_rows
        self.max_bytes = min(options["max_bytes"], hello["maxMessageSizeBytes"] - 16384)
        self.document_limit = options["max_document_bytes"]

    def prepare(self, result):
        return self.projection.prepare(result, self.document_limit)

    def lookup(self, keys, *, values=True):
        """Project complete parents, preserving literal dot keys and missing vs null."""
        roots = {p[0] for p in self.projection.paths}
        fields = {"_id": 1}
        if values:
            if any("." in k or k.startswith("$") for k in roots):
                fields = {"run_id": 0}
            else:
                fields.update({k: 1 for k in roots})
        found = {}
        page = []
        size = 0

        def fetch():
            for doc in self.col.find({"_id": {"$in": page}}, fields):
                found[doc["_id"]] = doc

        for key in keys:
            length = len(key.encode()) + 24 if isinstance(key, str) else 24
            if page and (len(page) >= 1000 or size + length > 12 << 20):
                fetch()
                page = []
                size = 0
            page.append(key)
            size += length
        if page:
            fetch()
        return found

    def _duplicate(self, row, actual, recovery):
        if self.compare or recovery:
            if not self.projection.differences(row.document, actual):
                return Outcome(row, "skipped", "RECOVERED_EQUAL" if recovery else "DUPLICATE_EQUAL")
            if self.compare:
                return Outcome(row, "conflict", "DUPLICATE_CONFLICT")
        return Outcome(row, "skipped", "DUPLICATE_UNCHECKED")

    def _insert(self, docs):
        from pymongo.errors import BulkWriteError, ConnectionFailure, WriteConcernError, OperationFailure

        try:
            self.col.insert_many(docs, ordered=True)
            return len(docs), None, ""
        except BulkWriteError as exc:
            details = exc.details
            errors = details.get("writeErrors", [])
            if details.get("writeConcernErrors") or len(errors) != 1:
                raise ConnectionError("UNCERTAIN") from None
            err = errors[0]
            index = err["index"]
            if index != details.get("nInserted") or not 0 <= index < len(docs):
                raise ConnectionError("UNCERTAIN") from None
            if err["code"] == 11000 and (
                err.get("keyPattern") == {"_id": 1}
                or "keyPattern" not in err
                and " index: _id_ dup key:" in err.get("errmsg", "")
            ):
                return index, "duplicate", ""
            if err["code"] not in ROW_ERRORS:
                raise ConnectionError("UNCERTAIN") from None
            detail = _validation_detail(err) if err["code"] == 121 else ""
            return index, "MONGO_" + str(err["code"]), detail
        except (ConnectionFailure, WriteConcernError):
            raise ConnectionError("UNCERTAIN") from None
        except OperationFailure as exc:
            if exc.timeout or exc.has_error_label("RetryableWriteError"):
                raise ConnectionError("UNCERTAIN") from None
            raise

    def _group(self, rows, indices):
        groups = {}
        for i in indices:
            groups.setdefault(rows[i].document["_id"], []).append(i)
        return groups

    def _resolve_duplicates(self, rows, groups, done, trigger, *, scan_suffix):
        keys = groups if scan_suffix else (trigger,)
        found = self.lookup(keys, values=self.compare)
        if trigger not in found:
            raise ConnectionError("UNCERTAIN")
        for key, actual in found.items():
            for i in groups.pop(key):
                done[i] = self._duplicate(rows[i], actual, False)

    def _send(self, rows, todo, done, groups) -> SendFailure | None:
        """Record confirmed positions and distinguish local from cumulative progress."""
        for offset in range(0, len(todo), self.send_rows):
            indices = todo[offset : offset + self.send_rows]
            docs = [rows[i].wire if isinstance(rows[i], EncodedResult) else rows[i].document for i in indices]
            count, reason, detail = self._insert(docs)
            for i in indices[:count]:
                done[i] = Outcome(rows[i], "inserted")
                if groups is not None:
                    for j in groups.pop(rows[i].document["_id"])[1:]:
                        done[j] = self._duplicate(rows[j], rows[i].document, False)
            if reason is not None:
                return SendFailure(offset + count, count, reason, detail)
        return None

    def write_batch(self, rows, done, *, recover=False):
        """Fill confirmed slots in place. Unresolved slots survive a lost reply."""
        todo = [i for i in range(len(rows)) if i not in done]
        if recover:
            found = self.lookup(rows[i].document["_id"] for i in todo)
            for i in todo:
                doc = found.get(rows[i].document["_id"])
                if doc is not None:
                    done[i] = self._duplicate(rows[i], doc, True)
            todo = [i for i in todo if i not in done]
        groups = None
        suffix_checked = False
        while todo:
            failure = self._send(rows, todo, done, groups)
            if failure is None:
                break
            count, inserted_in_send, reason, detail = failure
            failed = todo[count]
            key = rows[failed].document["_id"]
            if reason == "duplicate":
                # A collision at the start of any physical send can be a replay.
                # Only speculate on a sparse collision after progress in that send.
                if groups is None:
                    groups = self._group(rows, todo[count:])
                    scan = inserted_in_send == 0 or recover or not self.sparse_lookup
                else:
                    scan = not suffix_checked
                self._resolve_duplicates(rows, groups, done, key, scan_suffix=scan)
                suffix_checked = suffix_checked or scan
            elif not self.quarantine:
                return failed, reason
            else:
                done[failed] = Outcome(rows[failed], "write", reason, detail)
                if groups is None:
                    todo = todo[count + 1 :]
                    continue
                groups[key].pop(0)
                if not groups[key]:
                    del groups[key]
            todo = sorted(group[0] for group in groups.values())
        return len(rows), None
