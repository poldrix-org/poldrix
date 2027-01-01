"""Change data capture for mirrored databases (Postgres, MySQL/MariaDB, SQL Server): after a first full copy, only what changed.

The source's change log (Postgres: a logical replication slot with a publication; MySQL: the binary log) says which rows
changed; only their keys are taken from it. The run then reads those rows as they are now and upserts them, and deletes the
ones that aren't there any more. So the rows look the way a full copy makes them (types, large values), a row that changed
many times is read once, and reading the same changes twice does no harm: how far it got is noted after they're in.

Tables without a primary key are copied whole, every run. A table whose columns changed type, that was truncated, or that had
more than MAX_KEYS changes is copied whole once.

Postgres: wal_level=logical, a user with REPLICATION, and a publication: the user's own (it must own the tables), or one
called poldrix_cdc that an administrator made. The slot keeps the source's WAL until it's read: Studio drops it when the mirror
is deleted, and every run says how much waits.
MySQL: log_bin with binlog_format=ROW, a user with REPLICATION SLAVE and REPLICATION CLIENT."""
import hashlib
import json
import re
import struct
import time

MAX_KEYS, BATCH, PEEK = 2_000_000, 5_000, 50_000
BASIC = {"int2", "int4", "int8", "float4", "float8", "numeric", "bool", "text", "varchar", "bpchar", "date", "timestamp", "timestamptz", "time", "bytea", "name"}


def picked(tables: dict, only: list[str] | None, warn, where: str) -> dict:
    """The tables of a mirror's list (only; none: all of them), matched by name, case aside (Postgres folds unquoted names,
    SQL Server ignores case). A listed table the schema doesn't have is said, not fatal; none of them at all is."""
    if not only:
        return tables
    by = {}
    for t in tables:
        by.setdefault(t.lower(), []).append(t)
    out, missing = {}, []
    for n in only:
        got = [t for t in by.get(n.lower(), []) if t == n] or by.get(n.lower(), [])
        if not got:
            missing.append(n)
        for t in got:
            out[t] = tables[t]
    if missing:
        warn(f"{where}: not in the source schema, left out: {', '.join(missing[:20])}{' …' if len(missing) > 20 else ''}")
    if not out:
        raise Problem(f"none of the listed tables ({', '.join(only[:10])}) is in the source schema.")
    return {t: tables[t] for t in tables if t in out}


class Problem(Exception):
    """Something the person has to put right."""


def slot_name(workspace_id: str, step) -> str:
    """(Studio makes the same name to drop the slot: connections.slot_name)"""
    x = "|".join((workspace_id, step.connection, step.source_url or "", step.lakehouse, step.target))
    return "poldrix_" + hashlib.sha256(x.encode()).hexdigest()[:16]


# ── Postgres: the changes of a logical replication slot (pgoutput) ──────────────────
def decode(messages, relations: dict):
    """(table's (schema, name), the texts of its identity columns by name | None: truncated) of pgoutput messages, and the end
    of the last transaction: yields ("row", table, {column: text}) | ("truncate", table, None) | ("commit", lsn, None)."""
    for data in messages:
        kind, b = data[:1], data
        if kind == b"R":
            oid = struct.unpack(">I", b[1:5])[0]
            schema, i = _str(b, 5)
            name, i = _str(b, i)
            n = struct.unpack(">H", b[i + 1:i + 3])[0]
            i += 3
            cols = []
            for _ in range(n):
                i += 1
                col, i = _str(b, i)
                i += 8
                cols.append(col)
            relations[oid] = ((schema, name), cols)
        elif kind in (b"I", b"U", b"D"):
            table, cols = relations[struct.unpack(">I", b[1:5])[0]]
            i = 5
            while i < len(b):
                part = b[i:i + 1]
                vals, i = _tuple(b, i + 1)
                # (an old row, K or O: its key columns only, or all of it; N: the row now)
                yield "row", table, {c: v for c, v in zip(cols, vals) if v is not None}
                if part == b"N":
                    break
        elif kind == b"T":
            n = struct.unpack(">I", b[1:5])[0]
            for k in range(n):
                oid = struct.unpack(">I", b[6 + 4 * k:10 + 4 * k])[0]
                if oid in relations:
                    yield "truncate", relations[oid][0], None
        elif kind == b"C":
            yield "commit", struct.unpack(">Q", b[10:18])[0], None


def _str(b, i):
    j = b.index(b"\0", i)
    return b[i:j].decode(), j + 1


def _tuple(b, i):
    n = struct.unpack(">H", b[i:i + 2])[0]
    i += 2
    out = []
    for _ in range(n):
        k = b[i:i + 1]
        i += 1
        if k in (b"t", b"b"):
            ln = struct.unpack(">I", b[i:i + 4])[0]
            out.append(b[i + 4:i + 4 + ln].decode(errors="replace"))
            i += 4 + ln
        else:                                            # n: null, u: a large value that didn't change
            out.append(None)
    return out, i


def lsn(n: int) -> str:
    return f"{n >> 32:X}/{n & 0xFFFFFFFF:X}"


class Postgres:
    """The source side of a mirror on Postgres."""

    def __init__(self, conn, schema, slot, log):
        import psycopg
        from poldrix_pipelines import dbtls
        self.conn, self.schema, self.slot, self.log = conn, schema, slot, log
        self.c = psycopg.connect(host=conn["host"], port=conn["port"], dbname=conn["database"], user=conn["username"], password=conn["password"], connect_timeout=15, autocommit=True,
                                 application_name=(conn.get("label") or "poldrix")[:63], **dbtls.pg(conn))
        self.relations: dict = {}

    def close(self):
        self.c.close()

    def q(self, sql, args=None):
        return self.c.execute(sql, args).fetchall()

    def prepare(self, state: dict, forget=lambda: None) -> bool:
        """The tables, the publication and the slot; True: there was no slot to go on from (everything is copied: `forget`
        what was, before there is a slot, so a run that fails halfway doesn't pass for one that copied everything)."""
        if self.q("SHOW wal_level")[0][0] != "logical":
            raise Problem("the server keeps no change log: set wal_level = logical (and restart it) to mirror only changes.")
        if not self.q("SELECT pg_try_advisory_lock(hashtext(%s))", (self.slot,))[0][0]:
            raise Problem("another run of this mirror is still busy.")
        rows = self.q("""SELECT c.relname, c.relreplident,
              (SELECT array_agg(a.attname ORDER BY k.n) FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(att, n)
                 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.att WHERE i.indrelid = c.oid AND i.indisprimary),
              c.oid::text, (SELECT json_agg(json_build_array(a.attname, t.typname, format_type(a.atttypid, a.atttypmod)) ORDER BY a.attnum) FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped)
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND NOT c.relispartition ORDER BY 1""", (self.schema,))
        self.tables = {r[0]: {"pk": r[2] or [], "id": r[3], "cols": [(x[0], x[1], x[2]) for x in r[4] or []], "cdc": bool(r[2]) and r[1] != "n"} for r in rows}
        self.tables = picked(self.tables, getattr(self, "only", None), self.log, self.schema)
        self.version = int(self.q("SHOW server_version_num")[0][0])
        want = [t for t, x in self.tables.items() if x["cdc"]]
        self.pub = "poldrix_cdc" if self.q("SELECT 1 FROM pg_publication WHERE pubname = 'poldrix_cdc'") else self.slot
        self._publish(want)
        have = self.q("SELECT wal_status, database = current_database() FROM pg_replication_slots WHERE slot_name = %s", (self.slot,)) if self.version >= 130000 else \
            self.q("SELECT '', database = current_database() FROM pg_replication_slots WHERE slot_name = %s", (self.slot,))
        if have and (have[0][0] == "lost" or not have[0][1]):
            self.log(f"the slot {self.slot} was lost (too much WAL waited): everything is copied again")
            self.c.execute("SELECT pg_drop_replication_slot(%s)", (self.slot,))
            have = []
        if not have:
            forget()
            try:
                self.c.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (self.slot,))
            except Exception as e:
                raise Problem(f"the replication slot couldn't be made ({_one(e)}). The user needs REPLICATION: ALTER ROLE {self.conn['username']} REPLICATION; and the server a free slot (max_replication_slots).") from e
        return not have

    def _publish(self, want):
        import psycopg
        own = self.pub == self.slot
        there = [r[0] for r in self.q("SELECT tablename FROM pg_publication_tables WHERE pubname = %s AND schemaname = %s", (self.pub, self.schema))]
        missing = [t for t in want if t not in there]
        if missing and own:
            from psycopg import sql as S
            names = S.SQL(", ").join(S.Identifier(self.schema, t) for t in missing)
            made = self.q("SELECT 1 FROM pg_publication WHERE pubname = %s", (self.pub,))
            try:
                if made:
                    self.c.execute(S.SQL("ALTER PUBLICATION {} ADD TABLE {}").format(S.Identifier(self.pub), names))
                else:
                    tail = " WITH (publish_via_partition_root = true)" if self.version >= 130000 else ""
                    self.c.execute(S.SQL("CREATE PUBLICATION {} FOR TABLE {}" + tail).format(S.Identifier(self.pub), names))
                missing = []
            except psycopg.Error as e:
                if not there:
                    raise Problem(f"the publication couldn't be made ({_one(e)}). The user must own the tables, or an administrator makes it once: "
                                  f"CREATE PUBLICATION poldrix_cdc FOR TABLE <the mirrored tables with a primary key>; (with publish_via_partition_root "
                                  f"for partitioned ones). Not FOR ALL TABLES: a table without a replica identity in it refuses UPDATE and "
                                  f"DELETE on your database.") from e
        for t in missing:
            self.tables[t]["cdc"] = False
            self.log(f"{self.schema}.{t} isn't in the publication {self.pub}: it's copied whole")

    def select(self, t: str) -> str:
        """Its columns, the ones Arrow has no type for as text."""
        from psycopg import sql as S
        return S.SQL(", ").join(S.SQL("s.{}").format(S.Identifier(n)) if typ in BASIC else S.SQL("s.{}::text AS {}").format(S.Identifier(n), S.Identifier(n)) for n, typ, _ in self.tables[t]["cols"]).as_string(self.c)

    def snapshot_sql(self, t: str) -> str:
        from psycopg import sql as S
        return f"SELECT {self.select(t)} FROM " + S.Identifier(self.schema, t).as_string(self.c) + " s"

    def changes(self):
        """The keys that changed, a part at a time: ({table: {key tuple}}, {truncated tables}, what to note once they're in)."""
        end = self.q("SELECT pg_current_wal_lsn()::text")[0][0]
        while True:
            keys, gone, last, n = {}, set(), None, 0
            with self.c.transaction(), self.c.cursor(name="poldrix_changes") as cur:        # (read as it comes: a transaction may be large)
                cur.itersize = 5_000
                cur.execute("SELECT data FROM pg_logical_slot_peek_binary_changes(%s, %s::pg_lsn, %s, 'proto_version', '1', 'publication_names', %s)", (self.slot, end, PEEK, self.pub))
                for what, x, row in decode((bytes(r[0]) for r in cur), self.relations):
                    n += 1
                    if what == "commit":
                        last = x
                        continue
                    if x[0] != self.schema or x[1] not in self.tables:
                        continue
                    if what == "truncate":
                        gone.add(x[1])
                        continue
                    pk = self.tables[x[1]]["pk"]
                    if all(c in row for c in pk) and pk:
                        keys.setdefault(x[1], set()).add(tuple(row[c] for c in pk))
            if not n or last is None:
                # nothing (for us) up to the end: what's before it needn't be kept
                self._advance(end)
                return
            yield keys, gone, lsn(last)

    def done(self, mark: str):
        self._advance(mark)

    def _advance(self, to: str):
        self.c.execute("SELECT pg_replication_slot_advance(%s, %s::pg_lsn) WHERE (SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = %s) < %s::pg_lsn", (self.slot, to, self.slot, to))

    def rows(self, t: str, keys: list[tuple]):
        """(column names, rows as they are now, keys that are gone): all as of one moment."""
        from psycopg import sql as S
        x = self.tables[t]
        types = {n: full for n, _, full in x["cols"]}
        names = {n: typ for n, typ, _ in x["cols"]}
        pk = x["pk"]
        k = S.SQL("unnest({})").format(S.SQL(", ").join(S.SQL("%s::text[]::" + types[c] + "[]") for c in pk)).as_string(self.c) + " AS k(" + ", ".join(S.Identifier(f"k{i}").as_string(self.c) for i in range(len(pk))) + ")"
        on = " AND ".join(f"s.{S.Identifier(c).as_string(self.c)} = k.k{i}" for i, c in enumerate(pk))
        args = [[key[i] for key in keys] for i in range(len(pk))]
        src = S.Identifier(self.schema, t).as_string(self.c)
        kcols = ", ".join(f"k.k{i}" if names[c] in BASIC else f"k.k{i}::text" for i, c in enumerate(pk))
        with self.c.transaction():
            self.c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cur = self.c.execute(f"SELECT {self.select(t)} FROM {k} JOIN {src} s ON {on}", args)
            cols, rows = [d.name for d in cur.description], cur.fetchall()
            gone = self.c.execute(f"SELECT {kcols} FROM {k} WHERE NOT EXISTS (SELECT 1 FROM {src} s WHERE {on})", args).fetchall()
        return cols, rows, gone

    def waiting(self) -> int | None:
        n = self.q("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) FROM pg_replication_slots WHERE slot_name = %s", (self.slot,))
        return int(n[0][0] or 0) if n else None


class StudioPostgres(Postgres):
    """A SQL database of the platform (Studio's sqldb): the rows come from its read-only login as always, but the slot is
    Studio's (no workspace gets REPLICATION on a shared server): `ask(op, body)` asks Studio to prepare, create, peek, advance."""

    def __init__(self, conn, schema, slot, log, ask):
        super().__init__(conn, schema, slot, log)
        self.ask = ask

    def prepare(self, state: dict, forget=lambda: None) -> bool:
        if not self.q("SELECT pg_try_advisory_lock(hashtext(%s))", (self.slot,))[0][0]:
            raise Problem("another run of this mirror is still busy.")
        have = self.ask("prepare", {"slot": self.slot})
        if have.get("lost"):
            self.log(f"the slot {self.slot} was lost (too much WAL waited): everything is copied again")
        rows = self.q("""SELECT c.relname,
              (SELECT array_agg(a.attname ORDER BY k.n) FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(att, n)
                 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.att WHERE i.indrelid = c.oid AND i.indisprimary), c.oid::text,
              (SELECT json_agg(json_build_array(a.attname, t.typname, format_type(a.atttypid, a.atttypmod)) ORDER BY a.attnum) FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped)
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND NOT c.relispartition ORDER BY 1""", (self.schema,))
        self.tables = {r[0]: {"pk": r[1] or [], "id": r[2], "cols": [(x[0], x[1], x[2]) for x in r[3] or []], "cdc": bool(r[1])} for r in rows}
        self.tables = picked(self.tables, getattr(self, "only", None), self.log, self.schema)
        self.version = int(self.q("SHOW server_version_num")[0][0])
        self.pub = "poldrix_cdc"
        there = {r[0] for r in self.q("SELECT tablename FROM pg_publication_tables WHERE pubname = 'poldrix_cdc' AND schemaname = %s", (self.schema,))}
        for t, x in self.tables.items():
            if x["cdc"] and t not in there:
                x["cdc"] = False
                self.log(f"{self.schema}.{t} isn't in the publication yet: it's copied whole")
        if not have.get("have"):
            forget()
            self.ask("create", {"slot": self.slot})
        return not have.get("have")

    def changes(self):
        keys_of = {t: x["pk"] for t, x in self.tables.items() if x["cdc"]}
        end = ""
        while True:
            r = self.ask("peek", {"slot": self.slot, "schema": self.schema, "keys": keys_of, "end": end})
            end = r["end"]
            if not r["n"] or r["last"] is None:
                self._advance(end)
                return
            yield {t: {tuple(k) for k in v} for t, v in r["keys"].items()}, set(r["truncated"]), r["last"]

    def _advance(self, to: str):
        self.ask("advance", {"slot": self.slot, "to": to})

    def waiting(self) -> int | None:
        return self.ask("waiting", {"slot": self.slot}).get("bytes")


# ── MySQL / MariaDB: the binary log ─────────────────────────────────────────────────
class MySQL:
    def __init__(self, conn, schema, slot, log):
        from poldrix_pipelines import dbtls
        self.conn, self.schema, self.slot, self.log, self.state = conn, schema, slot, log, {}
        self.args = dict(host=conn["host"], port=int(conn["port"]), user=conn["username"], password=conn["password"], connect_timeout=15)
        self.c = dbtls.mysql_connect(conn, database=conn["database"], autocommit=True, program_name=(conn.get("label") or "poldrix")[:128], **self.args)

    def close(self):
        self.c.close()

    def q(self, sql, args=None):
        with self.c.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()

    def position(self) -> tuple[str, int]:
        for sql in ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"):
            try:
                r = self.q(sql)
            except Exception as e:                       # noqa: BLE001 — the other name of it, or no right to
                err = e
                continue
            if not r:
                raise Problem("the server keeps no change log: turn log_bin on (binlog_format = ROW) to mirror only changes.")
            return r[0][0], int(r[0][1])
        raise Problem(f"the change log's position can't be read ({_one(err)}). The user needs: GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO {self.conn['username']};")

    def prepare(self, state: dict, forget=lambda: None) -> bool:
        if not self.q("SELECT GET_LOCK(%s, 0)", (self.slot,))[0][0]:
            raise Problem("another run of this mirror is still busy.")
        v = dict(self.q("SHOW VARIABLES WHERE Variable_name IN ('log_bin', 'binlog_format', 'version')"))
        if v.get("log_bin") != "ON":
            raise Problem("the server keeps no change log: turn log_bin on (binlog_format = ROW) to mirror only changes.")
        if v.get("binlog_format", "ROW") != "ROW":
            raise Problem(f"the server's binlog_format is {v['binlog_format']}: it must be ROW to mirror only changes.")
        self.mariadb = "mariadb" in v.get("version", "").lower()
        self.tables = {t: {"pk": [], "cols": [], "cdc": False} for (t,) in self.q("SELECT table_name FROM information_schema.tables WHERE table_schema = %s AND table_type = 'BASE TABLE' ORDER BY 1", (self.schema,))}
        for t, c, key in self.q("SELECT table_name, column_name, column_key FROM information_schema.columns WHERE table_schema = %s ORDER BY table_name, ordinal_position", (self.schema,)):
            if t in self.tables:
                self.tables[t]["cols"].append(c)
        for t, c in self.q("SELECT table_name, column_name FROM information_schema.key_column_usage WHERE table_schema = %s AND constraint_name = 'PRIMARY' ORDER BY table_name, ordinal_position", (self.schema,)):
            if t in self.tables:
                self.tables[t]["pk"].append(c)
                self.tables[t]["cdc"] = True
        self.tables = picked(self.tables, getattr(self, "only", None), self.log, self.schema)
        self.end = self.position()
        pos = state.get("pos") or ""
        if pos:
            f, _, p = pos.rpartition(":")
            self.at = (f, int(p))
            logs = [r[0] for r in self.q("SHOW BINARY LOGS")]
            if f not in logs:
                self.log(f"the change log since {pos} is gone (binlog_expire_logs_seconds): everything is copied again")
                pos = ""
        if not pos:
            self.at = self.end
            return True
        return False

    def snapshot_sql(self, t: str) -> str:
        n = lambda s: "`" + s.replace("`", "``") + "`"                       # noqa: E731
        return f"SELECT * FROM {n(self.schema)}.{n(t)}"

    def changes(self):
        from pymysqlreplication import BinLogStreamReader
        from pymysqlreplication.event import QueryEvent, XidEvent
        from pymysqlreplication.row_event import DeleteRowsEvent, UpdateRowsEvent, WriteRowsEvent
        # up to where the log is now (what comes during the copy is read by the next run)
        self.end = self.position()
        from poldrix_pipelines import dbtls
        stream = BinLogStreamReader(connection_settings={**self.args, "port": int(self.conn["port"])},
                                    pymysql_wrapper=lambda **kw: dbtls.mysql_connect(self.conn, **kw),   # (its connections: TLS as ours)
                                    server_id=1_000_000_000 + int(hashlib.sha256(f"{self.slot}{time.time()}".encode()).hexdigest()[:7], 16),
                                    log_file=self.at[0], log_pos=self.at[1], resume_stream=True, blocking=False, only_schemas=[self.schema], is_mariadb=self.mariadb,
                                    only_events=[WriteRowsEvent, UpdateRowsEvent, DeleteRowsEvent, QueryEvent, XidEvent], slave_heartbeat=None)
        keys, gone, n, mark = {}, set(), 0, self.at
        try:
            for e in stream:
                if isinstance(e, XidEvent):
                    mark = (stream.log_file, stream.log_pos)
                    if n >= 100_000:
                        yield keys, gone, mark
                        keys, gone, n = {}, set(), 0
                elif isinstance(e, QueryEvent):
                    if (e.schema.decode(errors="replace") if isinstance(e.schema, bytes) else str(e.schema or "")) != self.schema:
                        continue
                    text = e.query if isinstance(e.query, str) else e.query.decode(errors="replace")
                    m = re.match(r"(?is)^\s*+(?>/\*.*?\*/\s*)*+(truncate(?:\s+table)?|alter\s+table|rename\s+table|create\s+table|drop\s+table)\s+(.*)", text)
                    if m:
                        for t in self.tables:
                            if re.search(rf"(?i)(^|[\s`.,]){re.escape(t)}($|[\s`.,;])", m[2]):
                                gone.add(t)
                                n += 1
                    if text.strip().upper() in ("COMMIT",) or m:
                        mark = (stream.log_file, stream.log_pos)
                else:
                    x = self.tables.get(e.table)
                    if x is None or not x["pk"]:
                        continue
                    n += len(e.rows)
                    if len(e.columns) != len(x["cols"]):
                        gone.add(e.table)                # (from before its columns changed)
                        continue
                    at = [x["cols"].index(c) for c in x["pk"]]
                    for r in e.rows:
                        for part in ("values", "before_values", "after_values"):
                            if part in r:
                                vals = list(r[part].values())
                                if len(vals) != len(x["cols"]):
                                    gone.add(e.table)
                                    break
                                key = tuple(vals[i] for i in at)
                                if None not in key:      # (a minimal row image leaves out what didn't change)
                                    keys.setdefault(e.table, set()).add(key)
                if self._order(stream.log_file, stream.log_pos) >= self._order(*self.end):
                    break
        except Exception as e:
            if "1236" in str(e) or "purged" in str(e).lower():
                raise Lost(_one(e)) from e
            raise
        finally:
            stream.close()
        # (read up to where the log ended: that's the end of a transaction)
        yield keys, gone, mark if self._order(*mark) > self._order(*self.end) else self.end

    @staticmethod
    def _order(f, p):
        return int(re.sub(r"\D", "", f.rpartition(".")[2]) or 0), p

    def done(self, mark):
        self.at = mark
        self.state["pos"] = f"{mark[0]}:{mark[1]}"

    def rows(self, t: str, keys: list[tuple]):
        n = lambda s: "`" + s.replace("`", "``") + "`"                       # noqa: E731
        x = self.tables[t]
        one = "(" + ", ".join(["%s"] * len(x["pk"])) + ")"
        sql = f"{self.snapshot_sql(t)} WHERE ({', '.join(n(c) for c in x['pk'])}) IN ({', '.join([one] * len(keys))})"
        with self.c.cursor() as cur:
            cur.execute(sql, [v for k in keys for v in k])
            cols, rows = [d[0] for d in cur.description], list(cur.fetchall())
        at = [cols.index(c) for c in x["pk"]]
        there = {tuple(str(r[i]) for i in at) for r in rows}
        return cols, rows, [k for k in keys if tuple(str(v) for v in k) not in there]

    def waiting(self) -> int | None:
        return None


# ── SQL Server: its change data capture (change tables between two LSNs) ─────────────────
class SqlServer:
    """SQL Server's own change data capture: a capture instance per table (sys.sp_cdc_enable_table) whose change table says
    which keys changed between two log sequence numbers. Needs CDC on for the database (sys.sp_cdc_enable_db), SQL Server
    Agent running (it fills the change tables), and the user may read the tables and their change tables (db_owner, or the
    role given at sp_cdc_enable_table). A table without a capture instance or a primary key is copied whole every run; one
    whose changes were cleaned up past where the mirror got (the retention, 3 days by default) is copied whole once.
    Into an eventstream (Stream) such a table gets a gap event instead: its changes in between can't be told."""
    REDO = "gap"                                          # (Stream: what a table to read again means here)

    def __init__(self, conn, schema, slot, log, connect):
        self.conn, self.schema, self.slot, self.log, self.state = conn, schema, slot, log, {}
        self.c = connect(conn)
        self.c.autocommit(True)

    def close(self):
        self.c.close()

    def q(self, sql, args=None):
        """(rows, column names). Only a statement without a result set is empty: any other error goes up (a swallowed
        read error on a change table would move the position past changes that were never applied)."""
        cur = self.c.cursor()
        cur.execute(sql, args) if args is not None else cur.execute(sql)
        if cur.description is None:
            return [], []
        return cur.fetchall(), [d[0] for d in cur.description]

    @staticmethod
    def _n(s: str) -> str:
        return "[" + s.replace("]", "]]") + "]"

    def prepare(self, state: dict, forget=lambda: None) -> bool:
        rows, _ = self.q("SELECT is_cdc_enabled FROM sys.databases WHERE name = DB_NAME()")
        if not rows or not rows[0][0]:
            raise Problem("change data capture is off for this database: EXEC sys.sp_cdc_enable_db (a sysadmin), then "
                          "EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'<table>', @role_name = NULL for each table, "
                          "with SQL Server Agent running.")
        got, _ = self.q("DECLARE @r int; EXEC @r = sp_getapplock @Resource = %s, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0; SELECT @r", (self.slot,))
        if not got or got[0][0] is None or got[0][0] < 0:     # (no answer: not ours either)
            raise Problem("another run of this mirror is still busy (or its lock couldn't be taken).")
        sch = (self.schema,)
        self.tables = {t: {"pk": [], "cols": [], "cdc": False, "id": str(oid), "ci": ""} for t, oid in self.q(
            "SELECT t.name, t.object_id FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id "
            "WHERE s.name = %s AND t.is_ms_shipped = 0 AND t.name <> 'systranschemas' ORDER BY 1", sch)[0]}
        for t, c in self.q("SELECT t.name, c.name FROM sys.columns c JOIN sys.tables t ON t.object_id = c.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id "
                           "WHERE s.name = %s ORDER BY t.name, c.column_id", sch)[0]:
            if t in self.tables:
                self.tables[t]["cols"].append(c)
        for t, c in self.q("SELECT t.name, c.name FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id "
                           "JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id JOIN sys.tables t ON t.object_id = i.object_id "
                           "JOIN sys.schemas s ON s.schema_id = t.schema_id WHERE s.name = %s AND i.is_primary_key = 1 ORDER BY t.name, ic.key_ordinal", sch)[0]:
            if t in self.tables:
                self.tables[t]["pk"].append(c)
        self.tables = picked(self.tables, getattr(self, "only", None), self.log, self.schema)
        try:
            rows, names = self.q("EXEC sys.sp_cdc_help_change_data_capture")
        except Exception as e:                           # noqa: BLE001
            raise Problem(f"the capture instances can't be read ({_one(e)}): the user needs db_owner, or the role named at sp_cdc_enable_table.") from e
        best = {}
        for r in rows:
            d = dict(zip(names, r))
            if d.get("source_schema") == self.schema and d.get("source_table") in self.tables and re.fullmatch(r"\w{1,100}", str(d.get("capture_instance") or "")):
                t = d["source_table"]
                if t not in best or (d.get("start_lsn") or b"") > (best[t].get("start_lsn") or b""):
                    best[t] = d
        for t, x in self.tables.items():
            if t in best and x["pk"]:
                x["cdc"], x["ci"] = True, best[t]["capture_instance"]
        missing = [t for t, x in self.tables.items() if x["pk"] and not x["cdc"]]
        if missing:
            self.log(f"no change capture on {', '.join(missing[:10])}{' …' if len(missing) > 10 else ''}: copied whole every run "
                     "(EXEC sys.sp_cdc_enable_table for only what changed)")
        self.end = self._max()
        pos = state.get("pos") or ""
        if pos:
            try:
                self.at = bytes.fromhex(pos)
                return False
            except ValueError:
                pass
        self.at = self.end
        return True

    def _max(self) -> bytes:
        r, _ = self.q("SELECT sys.fn_cdc_get_max_lsn()")
        if not r or r[0][0] is None:
            raise Problem("SQL Server has no change data yet: is SQL Server Agent running (it fills the change tables)?")
        return bytes(r[0][0])

    def snapshot_sql(self, t: str) -> str:
        return f"SELECT * FROM {self._n(self.schema)}.{self._n(t)}"

    def changes(self):
        """The keys that changed since the last run, up to now (what comes during the run is read by the next)."""
        self.end = self._max()
        if self.at >= self.end:
            yield {}, set(), self.end
            return
        frm = bytes(self.q("SELECT sys.fn_cdc_increment_lsn(%s)", (self.at,))[0][0][0])
        keys, gone = {}, set()
        for t, x in self.tables.items():
            if not x["cdc"]:
                continue
            low = self.q("SELECT sys.fn_cdc_get_min_lsn(%s)", (x["ci"],))[0][0][0]
            if low is None or bytes(low) > frm:          # (cleaned up past where we got, or capture just turned on: whole, once)
                gone.add(t)
                continue
            cols = ", ".join(self._n(c) for c in x["pk"])
            rows, _ = self.q(f"SELECT DISTINCT {cols} FROM cdc.{self._n('fn_cdc_get_all_changes_' + x['ci'])}(%s, %s, N'all')", (frm, self.end))
            if rows:
                keys[t] = {tuple(r) for r in rows}
        yield keys, gone, self.end

    def done(self, mark: bytes):
        self.at = mark
        self.state["pos"] = mark.hex()

    def rows(self, t: str, keys: list[tuple]):
        """The rows of these keys as they are now, and the keys that aren't there any more (in chunks: 2,100 parameters at most)."""
        x = self.tables[t]
        per = max(1, 2000 // len(x["pk"]))
        one = "(" + " AND ".join(f"{self._n(c)} = %s" for c in x["pk"]) + ")"
        cols, rows = [], []
        for i in range(0, len(keys), per):
            part = keys[i:i + per]
            cur = self.c.cursor()
            cur.execute(f"{self.snapshot_sql(t)} WHERE {' OR '.join([one] * len(part))}", tuple(v for k in part for v in k))
            cols = [d[0] for d in cur.description]
            rows += list(cur.fetchall())
        if not cols:
            cols = x["cols"]
        at = [cols.index(c) for c in x["pk"]]
        there = {tuple(str(r[i]) for i in at) for r in rows}
        return cols, rows, [k for k in keys if tuple(str(v) for v in k) not in there]

    def waiting(self) -> int | None:
        return None


class Lost(Exception):
    """The change log doesn't go back far enough any more."""


def _one(e) -> str:
    return " ".join(str(e).split())[:300]


# ── a run ───────────────────────────────────────────────────────────────────────────
class Mirror:
    """Brings a source's changes over; the writing is given (poldrix_pipelines), so this part stands on its own."""

    def __init__(self, source, state: dict, snapshot, apply, note, log):
        self.src, self.state, self.snapshot, self.apply, self.note, self.log = source, state, snapshot, apply, note, log

    def _state(self, t: str) -> dict:
        try:
            return json.loads(self.state.get("t:" + t) or "{}")
        except ValueError:
            return {}

    def _forget(self):
        gone = {k: "" for k in self.state if k.startswith("t:")}
        self.state.update(gone)
        if gone:
            self.note(gone)

    def _copy(self, t: str, why: str) -> int:
        n = self.snapshot(t, self.src.snapshot_sql(t))
        x = self.src.tables[t]
        self._set(t, rows=n, cols=self._cols(t), pk=x["pk"], cdc=x["cdc"])
        self.log(f"{self.src.schema}.{t}: {n} rows copied ({why})")
        return n

    def _cols(self, t: str) -> str:
        """Which table it is and its columns (one that was dropped and made again has another id)."""
        x = self.src.tables[t]
        return hashlib.sha256(json.dumps([x.get("id", ""), *(c if isinstance(c, str) else f"{c[0]} {c[2]}" for c in x["cols"])]).encode()).hexdigest()[:16]

    def _set(self, t: str, **kw):
        s = {**self._state(t), **kw, "at": int(time.time())}
        self.state["t:" + t] = json.dumps(s)
        self.note({"t:" + t: self.state["t:" + t]})

    def run(self) -> dict:
        out = {"tables": 0, "copied": 0, "changed": 0, "deleted": 0, "rows": 0}
        fresh = self.src.prepare(self.state, self._forget)
        out["tables"] = len(self.src.tables)
        if fresh and hasattr(self.src, "at"):            # (MySQL: the position before anything is copied, noted once it is)
            self.src.done(self.src.at)
        again, whole = set(), []
        for t, x in self.src.tables.items():
            s = self._state(t)
            cols = self._cols(t)
            if not x["cdc"]:
                whole.append(t)
            elif fresh or not s.get("cdc") or s.get("pk") != x["pk"]:
                again.add(t)
            elif s.get("cols") != cols:
                again.add(t)
        for t in sorted(again):
            out["rows"] += self._copy(t, "its columns changed, or it was made again" if self._state(t).get("cols") and not fresh else "first copy")
            out["copied"] += 1
        if fresh:
            self._mark()
        for t in whole:
            out["rows"] += self._copy(t, "without a primary key: whole, every run" if not self.src.tables[t]["pk"] else "whole")
            out["copied"] += 1
        for keys, redo, mark in self.src.changes():
            for t in sorted(redo):
                if self.src.tables[t]["cdc"]:
                    out["rows"] += self._copy(t, "emptied or changed at the source")
                    out["copied"] += 1
            for t, ks in keys.items():
                if t in redo or not self.src.tables[t]["cdc"]:
                    continue
                if len(ks) > MAX_KEYS:
                    out["rows"] += self._copy(t, f"{len(ks)} changes")
                    out["copied"] += 1
                    continue
                ks, up, gone = list(ks), 0, 0
                try:
                    for i in range(0, len(ks), BATCH * 10):
                        a, b = self.apply(t, self.src.tables[t]["pk"], [self.src.rows(t, ks[k:k + BATCH]) for k in range(i, min(i + BATCH * 10, len(ks)), BATCH)])
                        up, gone = up + a, gone + b
                except Redo as e:
                    out["rows"] += self._copy(t, str(e))
                    out["copied"] += 1
                    continue
                out["changed"] += up
                out["deleted"] += gone
                self._set(t, changed=up, deleted=gone)
                self.log(f"{self.src.schema}.{t}: {up} changed or new, {gone} deleted")
            self.src.done(mark)
            self._mark()
        waits = self.src.waiting()
        if waits is not None:
            self.log(f"{waits / 1048576:.0f} MB of WAL kept for this mirror at the source")
        self.note({"waiting": "" if waits is None else str(int(waits)), "synced": str(int(time.time()))})
        return out

    def _mark(self):
        pos = getattr(self.src, "state", {}).get("pos")
        if pos:
            self.note({"pos": pos})


class Redo(Exception):
    """A table that can't be brought up to date row by row: copied whole instead."""


class Stream:
    """A source's changes as events (into an eventstream) instead of tables: from when the stream was made, no first copy.
    The change log says which rows changed; each is read as it is now and sent as
        {"op": "upsert", "table", "key": {pk: value}, "row": {column: value}}  (inserted or updated: the row now)
        {"op": "delete", "table", "key": {...}}                                (gone)
        {"op": "truncate", "table"}       (emptied, or its columns changed: the upserts that follow are the rows as they are now)
        {"op": "gap", "note"}             (changes were missed: the source's change log didn't go back far enough)
    A row changed several times between two runs is sent once, as it is. How far it got is noted after the events were taken,
    so a run that fails sends them again (an event may come twice; never not at all). Tables without a primary key can't be
    followed this way (no key to read a row by): they're left out, and said so. Batches go out at MAX_BATCH_BYTES at most; a
    row bigger than MAX_EVENT_BYTES goes as its key with "too_big": true (read it at the source)."""

    def __init__(self, source, state: dict, send, note, log):
        self.src, self.state, self.send, self.note, self.log = source, state, send, note, log

    MAX_EVENT_BYTES, MAX_BATCH_BYTES = 900_000, 4_000_000

    def _sized(self, e: dict) -> tuple[dict, int]:
        n = len(json.dumps(e, default=str))
        if n > self.MAX_EVENT_BYTES and "row" in e:
            e = {k: v for k, v in e.items() if k != "row"} | {"too_big": True}
            n = len(json.dumps(e, default=str))
        return e, n

    def run(self) -> dict:
        out = {"tables": 0, "upserts": 0, "deletes": 0, "truncates": 0}
        followed = bool(self.state.get("synced"))          # (it ran before: a fresh start now means changes were missed)
        fresh = self.src.prepare(self.state, lambda: None)
        out["tables"] = len(self.src.tables)
        if fresh:
            if hasattr(self.src, "at"):
                self.src.done(self.src.at)
            self._mark()
            if followed:
                self.send([{"op": "gap", "table": "", "note": "changes were missed: the source's change log was lost or didn't go back far enough"}])
                self.log("the change log was lost at the source: changes since the last run are missed (a gap event says so); it follows from now on")
            else:
                self.log("the change log is followed from now on (what was there before isn't sent)")
        skipped = [t for t, x in self.src.tables.items() if not x["cdc"]]
        if skipped:
            self.log(f"left out (no primary key, or not in the publication): {', '.join(sorted(skipped))}")
        for keys, redo, mark in self.src.changes():
            batch, size = [], 0

            def add(e):
                nonlocal batch, size
                e, n = self._sized(e)
                if batch and size + n > self.MAX_BATCH_BYTES:
                    self.send(batch)
                    batch, size = [], 0
                batch.append(e)
                size += n
            if getattr(self.src, "REDO", "truncate") == "gap":  # (SQL Server: its change data was cleaned up, no rows follow)
                for t in sorted(redo):
                    add({"op": "gap", "table": t, "note": "changes were missed: the source's change data for this table was cleaned up"})
                if redo:
                    self.log(f"changes missed (the change data was cleaned up): {', '.join(sorted(redo))}")
            else:
                for t in sorted(redo):
                    add({"op": "truncate", "table": t})
                out["truncates"] += len(redo)
            for t, ks in keys.items():
                x = self.src.tables.get(t)
                if not x or not x["cdc"]:
                    continue
                ks = list(ks)
                for i in range(0, len(ks), BATCH):
                    cols, rows, gone = self.src.rows(t, ks[i:i + BATCH])
                    for r in rows:
                        row = dict(zip(cols, r))
                        add({"op": "upsert", "table": t, "key": {c: row.get(c) for c in x["pk"]}, "row": row})
                    for g in gone:
                        add({"op": "delete", "table": t, "key": dict(zip(x["pk"], g))})
                    out["upserts"] += len(rows)
                    out["deletes"] += len(gone)
            if batch:
                self.send(batch)
            self.src.done(mark)
            self._mark()
        waits = self.src.waiting()
        self.note({"waiting": "" if waits is None else str(int(waits)), "synced": str(int(time.time()))})
        self.log(f"{out['upserts']} rows changed or new, {out['deletes']} deleted, {out['truncates']} emptied")
        return out

    def _mark(self):
        pos = getattr(self.src, "state", {}).get("pos")
        if pos:
            self.note({"pos": pos})
