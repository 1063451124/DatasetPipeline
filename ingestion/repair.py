"""Targeted repair selection, validation, and reconciliation support."""

import json
from pathlib import Path

from .models import SourcePos, Status, Target, canonical, digest
from .readers import SourceError
from .rejects import Outcomes, atomic, position


def selection_path(root: Path, run_id: str) -> Path:
    return root / "runs" / run_id / "selection.parquet"


def has_selection(root: Path, run_id: str) -> bool:
    return selection_path(root, run_id).exists()


def _selection_schema():
    import pyarrow as pa

    return pa.schema([("partition_id", pa.string()), ("record_index", pa.int64())])


def write_selection(root: Path, run_id: str, selection) -> Path:
    import pyarrow as pa
    import pyarrow.parquet as pq

    path = selection_path(root, run_id)
    rows = [{"partition_id": p.partition_id, "record_index": p.record_index} for p in selection]
    table = pa.Table.from_pylist(rows, schema=_selection_schema())
    if path.exists():
        if not pq.ParquetFile(path).read().equals(table):
            raise ValueError("Repair selection mismatch")
        return path
    with atomic(path) as temp:
        pq.write_table(table, temp)
        if not pq.ParquetFile(temp).read().equals(table):
            raise ValueError("Repair selection verification failed")
    return path


def load_selection(root: Path, run_id: str, *, expected_digest: str | None = None) -> tuple[SourcePos, ...]:
    import pyarrow.parquet as pq

    path = selection_path(root, run_id)
    if not path.exists():
        raise SourceError("SELECTION_CHANGED")
    try:
        table = pq.read_table(path, columns=["partition_id", "record_index"])
        selection = tuple(
            SourcePos(pid, idx)
            for pid, idx in zip(table.column(0).to_pylist(), table.column(1).to_pylist())
        )
    except Exception as exc:
        raise SourceError("SELECTION_CHANGED") from exc
    if not selection:
        raise SourceError("SELECTION_CHANGED")
    if expected_digest is not None and digest(canonical([list(p) for p in selection])) != expected_digest:
        raise SourceError("SELECTION_CHANGED")
    return selection


def read_selection_arg(selection) -> list[SourcePos]:
    if isinstance(selection, (str, Path)):
        import pyarrow.parquet as pq

        table = pq.read_table(Path(selection), columns=["partition_id", "record_index"])
        return [
            SourcePos(pid, idx)
            for pid, idx in zip(table.column(0).to_pylist(), table.column(1).to_pylist())
        ]
    return [SourcePos(*p) for p in selection]


def group_selection_by_partition(selection, partitions) -> list[list[int]]:
    index_by_pid = {p["partition_id"]: i for i, p in enumerate(partitions)}
    grouped = [[] for _ in partitions]
    for pos in selection:
        grouped[index_by_pid[pos.partition_id]].append(pos.record_index)
    return grouped


def compatible_plans(parent_plan, candidate_plan, parent_cursor=None):
    if candidate_plan.observation_id != parent_plan.observation_id:
        raise ValueError("Repair plan observation_id differs from parent")
    parent_tid = parent_plan.payload["target_identity"]
    repair_tid = candidate_plan.payload["target_identity"]
    if (
        Target.from_identity(parent_tid) != Target.from_identity(repair_tid)
        or parent_tid["instance"] != repair_tid["instance"]
    ):
        raise ValueError("Incompatible repair plan target")
    for recorded_oid in (parent_tid.get("object_id"), (parent_cursor or {}).get("target_identity", {}).get("object_id")):
        if recorded_oid and repair_tid.get("object_id") and recorded_oid != repair_tid["object_id"]:
            raise ValueError("Incompatible repair plan target object_id")


def validate_run_settled(record):
    summary = record["summary"]
    if record["pending"] is not None or summary.status in (
        Status.RUNNING,
        Status.RETRY_WAIT,
        Status.NEEDS_REVIEW,
    ):
        raise ValueError("Run has pending or active execution")
    if record["cursor"].get("published", 0) != summary.read or record["stats"].get("publication_failed"):
        raise ValueError("Run outcomes are not published")


def settled_filter(work_root: Path, parent_record, parent_rules):
    summary = parent_record["summary"]
    parts = parent_rules["source_binding"]["partitions"]
    if parent_record["options"].get("repair") or has_selection(work_root, summary.run_id):
        sel = load_selection(
            work_root,
            summary.run_id,
            expected_digest=parent_record["options"].get("selection_digest"),
        )
        settled = set(sel[: summary.read])
        return settled.__contains__
    offsets = {}
    limits = {}
    offset = 0
    for p in parts:
        pid = p["partition_id"]
        offsets[pid] = offset
        limits[pid] = p["expected_rows"]
        offset += p["expected_rows"]

    def is_settled(pos: SourcePos) -> bool:
        if pos.partition_id not in limits:
            return False
        if type(pos.record_index) is not int or not 1 <= pos.record_index <= limits[pos.partition_id]:
            return False
        return offsets[pos.partition_id] + pos.record_index <= summary.read

    return is_settled


def collect_anchors(root: Path, parent_run_id: str | None, rules, partition_ids: set[str]) -> dict[str, list[dict]]:
    if not parent_run_id or not partition_ids:
        return {}
    rejects_file = root / "runs" / parent_run_id / "rejects.parquet"
    if not rejects_file.exists():
        return {}
    out = Outcomes(root, parent_run_id, rules)
    anchors: dict[str, list[dict]] = {}
    seen: dict[str, set[int]] = {}
    for row in out.rows("rejected"):
        pid = row["partition_id"]
        if pid not in partition_ids:
            continue
        raw = row.get("anchor_json")
        if not raw:
            continue
        try:
            anchor = json.loads(raw)
        except ValueError:
            continue
        if isinstance(anchor, dict) and "cookie" in anchor and "record_index" in anchor:
            idx = anchor["record_index"]
            bucket = seen.setdefault(pid, set())
            if idx not in bucket:
                bucket.add(idx)
                anchors.setdefault(pid, []).append(anchor)
    return anchors


def published_positions(root: Path, run_id: str, rules, kind: str) -> list[SourcePos]:
    out = Outcomes(root, run_id, rules)
    return [position(r) for r in out.rows(kind)]
