"""Pure decisions for one run. No persistence, sleeps, target I/O or dispatch."""

from dataclasses import dataclass, replace
from .models import Status

DELAYS = (5, 15, 30, 60, 120)
ACTIVE = (Status.RUNNING, Status.RETRY_WAIT)
STARTABLE = (Status.PREPARED, Status.PAUSED, Status.FAILED, Status.NEEDS_REVIEW)


def _count(value):
    if type(value) is not int or value < 0:
        raise ValueError("Expected a nonnegative count")
    return value


@dataclass(frozen=True)
class Counts:
    expected: int
    inserted: int = 0
    skipped: int = 0
    transform_rejected: int = 0
    write_rejected: int = 0
    conflict: int = 0
    pending_rows: int = 0

    def __post_init__(self):
        for value in vars(self).values():
            _count(value)
        _count(self.unread_records)

    @property
    def rejected(self):
        return self.transform_rejected + self.write_rejected + self.conflict

    @property
    def read(self):
        return self.inserted + self.skipped + self.rejected

    @property
    def rows_extracted(self):
        return self.read + self.pending_rows

    @property
    def unread_records(self):
        return self.expected - self.rows_extracted

    @property
    def unsettled(self):
        return self.expected - self.read


def outstanding(rejected, confirmed_conflicts=(), resolved=()):
    return set(rejected).union(confirmed_conflicts).difference(resolved)


def prefix(results, on_invalid):
    """Stop before the first invalid position, retaining its diagnostic separately."""
    if on_invalid not in ("stop", "quarantine"):
        raise ValueError("Unknown row policy")
    accepted = []
    for result in results:
        if result.error and on_invalid == "stop":
            return accepted, result
        accepted.append(result)
    return accepted, None


@dataclass(frozen=True)
class State:
    counts: Counts
    status: Status = Status.PREPARED
    reason: str = "NEW"
    revision: int = 0
    request_id: str | None = None
    owner_id: str | None = None
    budget: int | None = None
    end_record: int | None = None
    max_rejected: int | None = None
    pause_requested: bool = False
    retries: int = 0
    consecutive: int = 0
    retry_at: float | None = None
    completed_parts: int = 0
    verify_pending: bool = False

    def __post_init__(self):
        if self.max_rejected is not None:
            _count(self.max_rejected)

    def _change(self, **values):
        return replace(self, revision=self.revision + 1, **values)

    def _check(self, revision, owner):
        if self.revision != revision or self.owner_id != owner or self.status not in ACTIVE:
            raise ValueError("Stale revision, owner or inactive task")

    def start(self, request_id, revision, owner, max_records=1000):
        if not request_id or not owner or max_records is not None and not _count(max_records):
            raise ValueError("Invalid start parameters")
        if request_id == self.request_id:
            if self.budget != max_records:
                raise ValueError("Start request conflict")
            return self
        if self.status not in STARTABLE or revision != self.revision:
            raise ValueError("Cannot claim run")
        end = self.counts.expected
        if max_records is not None:
            end = min(end, self.counts.read + max_records)
        return self._change(
            status=Status.RUNNING,
            reason="START",
            owner_id=owner,
            request_id=request_id,
            budget=max_records,
            end_record=end,
            verify_pending=bool(self.counts.pending_rows),
            pause_requested=False,
            consecutive=0,
            retry_at=None,
        )

    def reclaim(self, request_id, revision, previous_owner, owner):
        """After the caller confirms lock release, preserve the original deadline and budget."""
        self._check(revision, previous_owner)
        if not owner or request_id != self.request_id:
            raise ValueError("Wrong recovery request")
        return self._change(owner_id=owner, verify_pending=bool(self.counts.pending_rows))

    @property
    def pending_exceeds_budget(self):
        return bool(self.counts.pending_rows) and self.counts.rows_extracted > self.end_record

    def remaining(self):
        if (
            self.status != Status.RUNNING
            or self.pause_requested
            or self.counts.pending_rows
            or self.verify_pending
        ):
            return 0
        if self.max_rejected is not None and self.counts.rejected > self.max_rejected:
            return 0
        return max(self.end_record - self.counts.read, 0)

    def pause(self, revision):
        if self.status not in ACTIVE or self.pause_requested:
            return self
        self._check(revision, self.owner_id)
        return self._change(pause_requested=True)

    def _stop(self, status, reason, **changes):
        return self._change(
            status=status, reason=reason, owner_id=None, pause_requested=False, retry_at=None, **changes
        )

    def fail(self, revision, owner, reason, *, now):
        self._check(revision, owner)
        if self.status != Status.RUNNING:
            raise ValueError("Retry not due")
        if reason == "WRITE_OUTCOME_UNKNOWN":
            if not self.counts.pending_rows:
                raise ValueError("Missing pending range")
            return self._stop(Status.NEEDS_REVIEW, reason, verify_pending=True)
        if reason != "TRANSIENT":
            return self._stop(Status.FAILED, reason)
        if self.consecutive >= len(DELAYS):
            return self._stop(Status.FAILED, "RETRY_EXHAUSTED")
        return self._change(
            status=Status.RETRY_WAIT,
            reason=reason,
            retry_at=now + DELAYS[self.consecutive],
            retries=self.retries + 1,
            consecutive=self.consecutive + 1,
        )

    def wake(self, revision, owner, *, now):
        self._check(revision, owner)
        if self.status != Status.RETRY_WAIT or (not self.pause_requested and now < self.retry_at):
            raise ValueError("Retry not due")
        # An early wake lets the owner finish publication, never authorizes another batch.
        reason = self.reason if self.pause_requested else "RETRY"
        return self._change(status=Status.RUNNING, reason=reason, retry_at=None)

    def admit(self, revision, owner, rows):
        self._check(revision, owner)
        if not 0 < _count(rows) <= self.remaining():
            raise ValueError("Cannot admit batch")
        return self._change(counts=replace(self.counts, pending_rows=rows))

    def settle(self, revision, owner, *, part_finished=False, **increments):
        """Apply a confirmed prefix. A request to pause never discards an unresolved suffix."""
        self._check(revision, owner)
        if self.status != Status.RUNNING or increments.keys() - {
            "inserted",
            "skipped",
            "transform_rejected",
            "write_rejected",
            "conflict",
        }:
            raise ValueError("Invalid settlement")
        counts = self.counts
        updates = {k: getattr(counts, k) + _count(v) for k, v in increments.items()}
        processed = sum(increments.values())
        new = replace(counts, **updates, pending_rows=counts.pending_rows - processed)
        if part_finished and new.pending_rows:
            raise ValueError("Unsettled partition")
        return self._change(
            counts=new,
            consecutive=0 if processed or part_finished else self.consecutive,
            completed_parts=self.completed_parts + int(part_finished),
            verify_pending=self.verify_pending and bool(new.pending_rows),
        )

    def boundary(self, revision, owner, *, published, eof=False):
        self._check(revision, owner)
        if self.status != Status.RUNNING or not published:
            return self
        if self.pending_exceeds_budget:
            return self._stop(Status.PAUSED, "PENDING_BUDGET", verify_pending=True)
        if self.counts.pending_rows:
            return self
        if self.max_rejected is not None and self.counts.rejected > self.max_rejected:
            return self._stop(Status.FAILED, "REJECT_LIMIT")
        if eof:
            if self.counts.unsettled:
                raise ValueError("Early EOF")
            return self._stop(Status.COMPLETED, "WITH_REJECTS" if self.counts.rejected else "CLEAN")
        if self.pause_requested:
            return self._stop(Status.PAUSED, "USER")
        if self.counts.read >= self.end_record and self.counts.unsettled:
            return self._stop(Status.PAUSED, "LIMIT")
        return self
