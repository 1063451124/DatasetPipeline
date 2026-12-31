"""Read-only reconciliation shared by the ordered and set-based writers."""

from ..models import Outcome


class RecoverableWriter:
    def _duplicate(self, row, actual, recovery=False):
        if self.compare or recovery:
            if not self.projection.differences(row.document, actual):
                return Outcome(row, "skipped", "RECOVERED_EQUAL" if recovery else "DUPLICATE_EQUAL")
            if self.compare:
                return Outcome(row, "conflict", "DUPLICATE_CONFLICT")
        return Outcome(row, "skipped", "DUPLICATE_UNCHECKED")

    def candidates(self, rows, done, *, recover):
        """Return positions still eligible for writing in source order."""
        todo = [i for i in range(len(rows)) if i not in done]
        if not recover or not todo:
            return todo
        found = self.lookup(rows[i].document["_id"] for i in todo)
        missing = []
        for i in todo:
            actual = found.get(rows[i].document["_id"])
            if actual is None:
                missing.append(i)
            else:
                done[i] = self._duplicate(rows[i], actual, True)
        return missing
