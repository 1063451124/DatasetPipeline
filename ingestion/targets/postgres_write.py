"""Session-local COPY staging and set-based PostgreSQL writes."""

from ..models import Outcome
from ..temporal import Interval


def quote(name):
    return '"' + name.replace('"', '""') + '"'


class PostgresWriter:
    def __init__(self, conn, target, projection, policies, options, validate=None, *, read_only=False):
        self.conn = conn
        self.target = quote(target.schema) + "." + quote(target.name)
        self.projection = projection
        self.compare = policies["check_conflicts"]
        self.max_rows = options["package_rows"]
        self.max_bytes = options["max_bytes"]
        self.document_limit = options["max_document_bytes"]
        self.statement_two_calls = []
        self.validate = validate
        self.read_only = read_only
        self._prepared_tails = {}
        self.names = projection.names
        self.columns = ", ".join(map(quote, self.names))
        if not read_only:
            definitions = ", ".join(quote(name) + " " + projection.columns[name].physical for name in self.names)
            with conn.transaction():
                conn.execute("CREATE TEMP TABLE ingestion_stage (src_pos bigint NOT NULL, " + definitions + ") ON COMMIT DELETE ROWS")

    def prepare(self, result):
        prepared, size, tail = self.projection.prepare_tail(result, self.document_limit, self.max_rows)
        if tail is not None:
            if len(self._prepared_tails) >= self.max_rows * 2:
                self._prepared_tails.clear()
            self._prepared_tails[id(prepared)] = (prepared, tail)
        return prepared, size

    def lookup(self, keys, *, values=True):
        keys = list(keys)
        if not keys:
            return {}
        fields = self._select("t") if values else 't."_id"'
        with self.conn.transaction():
            cur = self.conn.execute("SELECT " + fields + " FROM " + self.target + ' t WHERE t."_id" = ANY(%s)', (keys,))
            return {doc["_id"]: doc for doc in (self._document(row, values) for row in cur)}

    def _select(self, alias):
        fields = []
        for name in self.names:
            col = alias + "." + quote(name)
            physical = self.projection.columns[name].physical
            if physical == "INTERVAL":
                col = (f"CASE WHEN {col} IS NULL THEN NULL ELSE ARRAY["
                       f"extract(year FROM {col}) * 12 + extract(month FROM {col}), "
                       f"extract(day FROM {col}), (extract(hour FROM {col}) * 3600 + "
                       f"extract(minute FROM {col}) * 60 + extract(second FROM {col})) * 1000000] END")
            elif physical == "INTERVAL[]":
                col = (f"CASE WHEN {col} IS NULL THEN NULL ELSE (SELECT coalesce(jsonb_agg("
                       "CASE WHEN x IS NULL THEN NULL ELSE jsonb_build_array("
                       "extract(year FROM x) * 12 + extract(month FROM x), extract(day FROM x), "
                       "(extract(hour FROM x) * 3600 + extract(minute FROM x) * 60 + "
                       f"extract(second FROM x)) * 1000000) END ORDER BY n), '[]'::jsonb) FROM unnest({col}) "
                       "WITH ORDINALITY AS q(x,n)) END")
            fields.append(col)
        return ", ".join(fields)

    def _document(self, row, values=True):
        names = self.names if values else ["_id"]
        doc = dict(zip(names, row))
        for name in names:
            physical = self.projection.columns[name].physical
            if physical == "INTERVAL" and doc[name] is not None:
                doc[name] = Interval(*(int(x) for x in doc[name]))
            elif physical == "INTERVAL[]" and doc[name] is not None:
                doc[name] = [None if x is None else Interval(*(int(n) for n in x)) for x in doc[name]]
        return doc

    def _duplicate(self, row, actual, recovery=False):
        if self.compare or recovery:
            if not self.projection.differences(row.document, actual):
                return Outcome(row, "skipped", "RECOVERED_EQUAL" if recovery else "DUPLICATE_EQUAL")
            if self.compare:
                return Outcome(row, "conflict", "DUPLICATE_CONFLICT")
        return Outcome(row, "skipped", "DUPLICATE_UNCHECKED")

    def write_batch(self, rows, done, *, recover=False):
        if self.read_only:
            raise RuntimeError("Read-only writer")
        try:
            todo = [i for i in range(len(rows)) if i not in done]
            if recover and todo:
                found = self.lookup(rows[i].document["_id"] for i in todo)
                for i in todo:
                    actual = found.get(rows[i].document["_id"])
                    if actual is not None:
                        done[i] = self._duplicate(rows[i], actual, True)
                todo = [i for i in todo if i not in done]
            if not todo:
                return len(rows), None
            inserted = set()
            outcomes = {}
            with self.conn.transaction():
                if self.validate:
                    self.conn.execute("LOCK TABLE " + self.target + " IN ROW EXCLUSIVE MODE")
                    self.validate()
                with self.conn.cursor().copy("COPY ingestion_stage (src_pos, " + self.columns + ") FROM STDIN") as copy:
                    buf = bytearray()
                    for i in todo:
                        row = rows[i]
                        cached = self._prepared_tails.get(id(row))
                        tail = (
                            cached[1]
                            if cached is not None and cached[0] is row
                            else self.projection.encode_copy_tail(row.document)
                        )
                        buf += f"{i}\t".encode("ascii")
                        buf += tail
                        if len(buf) >= 1 << 20:
                            copy.write(buf)
                            buf.clear()
                    if buf:
                        copy.write(buf)
                query = (
                    "WITH firsts AS (SELECT *, row_number() OVER (PARTITION BY \"_id\" ORDER BY src_pos) AS rn "
                    "FROM ingestion_stage), ins AS (INSERT INTO " + self.target + " (" + self.columns + ") "
                    "SELECT " + self.columns + " FROM firsts WHERE rn = 1 ON CONFLICT (\"_id\") DO NOTHING "
                    "RETURNING \"_id\") SELECT firsts.src_pos FROM firsts JOIN ins USING (\"_id\") WHERE rn = 1"
                )
                inserted = {row[0] for row in self.conn.execute(query)}
                missing = [i for i in todo if i not in inserted]
                if missing and self.compare:
                    self.statement_two_calls.append(tuple(missing))
                    select = self._select("t")
                    sql = "SELECT s.src_pos, " + select + " FROM ingestion_stage s JOIN " + self.target + ' t ON t."_id" = s."_id" WHERE s.src_pos = ANY(%s::bigint[])'
                    cur = self.conn.execute(sql, (missing,))
                    for record in cur:
                        pos = record[0]
                        outcomes[pos] = self._duplicate(rows[pos], self._document(record[1:]))
                    if len(outcomes) != len(missing):
                        raise ConnectionError("TRANSIENT")
                else:
                    outcomes.update((i, Outcome(rows[i], "skipped", "DUPLICATE_UNCHECKED")) for i in missing)
            done.update((i, Outcome(rows[i], "inserted")) for i in inserted)
            done.update(outcomes)
            return len(rows), None
        finally:
            self._prepared_tails.clear()
