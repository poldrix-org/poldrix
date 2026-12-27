"""Table maintenance (Fabric: OPTIMIZE / VACUUM, automatic compaction): nightly for every lakehouse and
by hand, per table:

* compact: rewrites small files into larger ones and applies delete files (Trino `optimize`), when a
  table has enough of them. The blocks (Parquet row groups) it writes fit the installation's memory: a notebook that reads
  a file unpacks whole blocks, so one takes at most a sixteenth of the smallest memory a notebook or run gets (block_rows).
  Where a partition has several files and blocks far over that, they are rewritten once (optimize skips a partition's only file);
* expire: drops snapshots older than the lakehouse's retention (3 days unless changed). What was
  current at that moment is kept, so every state within the retention stays reachable; branches and
  tags too. Through PyIceberg as the workspace identity: Trino has a 7-day floor that only its access
  policy could lift, and that policy stays as it is;
* clean: deletes files no snapshot refers to, older than 7 days (Trino `remove_orphan_files`; the
  floor protects loads in progress), weekly;
* analyze: refreshes the statistics the SQL engine plans with, when the table changed.

It runs as the workspace identity, one table at a time (the SQL engine's memory is shared), between
START and END o'clock; what doesn't fit waits for the next night, longest-waiting first.
"""
import asyncio
import datetime as dt
import logging
import os
import re
import time

from . import config, db, jobs, lakefiles, plainwhy, schedules
from .services import ApiError, _q

log = logging.getLogger("studio.maintenance")
KEEP_DAYS, MAX_KEEP_DAYS = 3, 30           # days of history; every lakehouse is maintained every night
START, END = int(os.environ.get("POLDRIX_MAINTENANCE_START", "2")), int(os.environ.get("POLDRIX_MAINTENANCE_END", "6"))
SMALL = 32 * 1024 * 1024
MANY_SMALL, MANY_DELETES = 8, 5
BLOCK_SHARE, BLOCKS_OVER = 16, 3  # a block unpacked: this part of a reader's memory at most; rewritten when this many times over
BIG_BLOCKS = "large blocks kept"
MIN_BLOCK = 100_000                # rows: smaller blocks only make files larger and slower
ORPHAN_DAYS = 7
WEEK = 7 * 86400
ONE_WRITER = {"task_max_writer_count": "1"}      # each writer keeps a file open per partition: more of them fill the query's memory
TABLE_LIMIT = 3600               # seconds per statement

SCHEMA = """
create table if not exists lake_maintenance (catalog text primary key, keep_days integer, nightly integer, changed_by text, changed real,
  last_night text);
create table if not exists table_maintenance (catalog text, schema_name text, table_name text, at real, status text, message text,
  files integer, bytes integer, small integer, deletes integer, snapshots integer, oldest real, orphans_at real, analyzed text,
  rows integer, changed real, primary key (catalog, schema_name, table_name));
"""
_lock = asyncio.Lock()


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(table_maintenance)")}
        for col, typ in (("rows", "integer"), ("changed", "real")):
            if col not in have:
                c.execute(f"alter table table_maintenance add column {col} {typ}")


def forget_lakehouse(catalog: str):
    db.x("delete from lake_maintenance where catalog=?", catalog)
    db.x("delete from table_maintenance where catalog=?", catalog)


# ── settings ──────────────────────────────────────────────────────────────
def settings(catalog: str) -> dict:
    r = db.q("select * from lake_maintenance where catalog=?", catalog)
    d = r[0] if r else {}
    return {"keep_days": min(d.get("keep_days") or KEEP_DAYS, MAX_KEEP_DAYS), "nightly": True,
            "changed_by": d.get("changed_by") or "", "changed": d.get("changed"), "last_night": d.get("last_night") or ""}


def set_settings(catalog: str, keep_days, by: str):
    try:
        n = int(keep_days)
    except (TypeError, ValueError):
        raise ApiError("Keep history for a whole number of days.")
    if not 1 <= n <= MAX_KEEP_DAYS:
        raise ApiError(f"Keep history for 1 to {MAX_KEEP_DAYS} days.")
    db.x("insert into lake_maintenance (catalog, keep_days, nightly, changed_by, changed) values (?,?,?,?,?) on conflict(catalog) do update "
         "set keep_days=excluded.keep_days, nightly=excluded.nightly, changed_by=excluded.changed_by, changed=excluded.changed",
         catalog, n, 1, by, time.time())


def facts(catalogs) -> dict[tuple, dict]:
    """What maintenance last recorded: {(lakehouse, schema, table): {rows, bytes, changed, at}}."""
    cats = [c for c in set(catalogs) if c]
    if not cats:
        return {}
    return {(r["catalog"], r["schema_name"], r["table_name"]): r for r in db.q(
        f"select catalog, schema_name, table_name, rows, bytes, changed, at from table_maintenance where catalog in ({','.join('?' * len(cats))})", *cats)}


def tables_for(catalog: str) -> list[dict]:
    return db.q("select * from table_maintenance where catalog=? order by schema_name, table_name", catalog)


# ── the engine ────────────────────────────────────────────────────────────
class Token:
    """The workspace identity's token, renewed before it runs out (a night is longer than one)."""
    def __init__(self, pid: str):
        self.pid, self.value, self.at = pid, "", 0.0

    async def get(self) -> str:
        from . import pipelines as pl
        if not self.value or time.time() - self.at > 1800:
            self.value, self.at = (await pl.identity_token(self.pid))["access_token"], time.time()
        return self.value


async def _sql(tok: Token, sql: str, catalog: str, session: dict | None = None) -> list:
    from . import insights, services as svc
    token = await tok.get()
    was = svc.SOURCE.set(insights.UPKEEP)                 # (query insights tells it from people's queries)
    try:
        _, rows = await asyncio.wait_for(asyncio.to_thread(svc._run_sql, token, sql, catalog, None, 0, session), TABLE_LIMIT)
    finally:
        svc.SOURCE.reset(was)
    return rows


def _iceberg(token: str, catalog: str, schema: str, table: str):
    from pyiceberg.catalog import load_catalog
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog),
                       token=token, **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    return cat.load_table((schema, table))


def reader_memory() -> int:
    """The smallest memory (bytes) a notebook or a pipeline run gets on this installation."""
    from . import launcher
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([KMGT]?)I?B?", os.environ.get("NOTEBOOK_MEM_LIMIT", "").strip().upper())
    notebook = int(float(m[1]) * 1024 ** " KMGT".index(m[2] or " ")) if m else 0
    return min(notebook or 2 * 2**30, launcher.MEMORY)


def block_rows(types: list[str], stored: float, memory: int) -> int:
    """How many rows a block of a table may hold, so that a reader with this memory can unpack it: from its columns' types,
    and the bytes a row takes in its files (`stored`: long texts show there)."""
    width, texts = 0, 0
    for t in types:
        t = t.lower()
        if t.startswith(("boolean", "tinyint", "smallint", "integer", "date", "real")):
            width += 4
        elif t.startswith(("bigint", "double", "timestamp", "time")):
            width += 8
        elif t.startswith(("decimal", "uuid")):
            width += 16
        else:                                         # text, bytes, lists, structs: 32 bytes, or more by what the files hold
            texts += 32
    width += max(texts, int(3 * stored)) if texts else 0
    return max(MIN_BLOCK, memory // BLOCK_SHARE // max(width, 1))


async def stats(tok: Token, catalog: str, schema: str, table: str) -> dict:
    f = _q(catalog, schema, f"{table}$files")
    s = _q(catalog, schema, f"{table}$snapshots")
    r = (await _sql(tok, "SELECT count_if(content = 0), coalesce(sum(file_size_in_bytes), 0), "
                         f"count_if(content = 0 AND file_size_in_bytes < {SMALL}), count_if(content > 0), "
                         f"coalesce(sum(record_count) FILTER (WHERE content = 0), 0) - coalesce(sum(record_count) FILTER (WHERE content = 1), 0), "
                         "count_if(content = 2), coalesce(max(record_count / greatest(cardinality(split_offsets), 1)) FILTER (WHERE content = 0), 0) "
                         f"FROM {f}", catalog))[0]
    small, block = r[2], r[6] if r[0] > 1 else 0
    if small >= MANY_SMALL or block > BLOCKS_OVER * MIN_BLOCK:      # (Trino's optimize leaves a partition's only file as it is)
        try:
            small, block = (await _sql(tok, "SELECT coalesce(sum(small), 0), coalesce(max(block), 0) FROM (SELECT "
                                            f"count_if(file_size_in_bytes < {SMALL}) small, max(record_count / greatest(cardinality(split_offsets), 1)) block "
                                            f"FROM {f} WHERE content = 0 GROUP BY partition HAVING count(*) > 1)", catalog))[0]
        except Exception as e:                        # noqa: BLE001 — a table without partitions has no such column
            if "partition" not in str(getattr(e, "message", "") or e):
                raise
    n = (await _sql(tok, f"SELECT count(*), to_unixtime(min(committed_at)), max_by(snapshot_id, committed_at), "
                         f"to_unixtime(max(committed_at) FILTER (WHERE operation <> 'replace')) FROM {s}", catalog))[0]
    return {"files": r[0], "bytes": r[1], "small": small, "deletes": r[3], "snapshots": n[0], "oldest": n[1], "current": str(n[2] or ""), "block": block,
            "rows": None if r[5] else r[4], "changed": n[3]}        # (deletes by value: how many rows is unknown)


def needs_compacting(st: dict) -> bool:
    return st["small"] >= MANY_SMALL or st["deletes"] >= MANY_DELETES


def expirable(snapshots: list[tuple[int, int]], protected: set[int], cutoff_ms: int, current_log: list[tuple[int, int]] = ()) -> list[int]:
    """The snapshots to drop: older than the cutoff, except what the table was at the cutoff and heads
    of branches and tags. snapshots: (id, timestamp in ms); current_log: (id, when it became current),
    which tells it apart after a restore (an older state became current later). A restore's way back
    stays too: what it replaced, while the restore itself is within the retention."""
    old = sorted((x for x in snapshots if x[1] < cutoff_ms), key=lambda x: x[1])
    entries = sorted(current_log, key=lambda x: x[1])
    before = [i for i, at in entries if at < cutoff_ms]
    keep = set(protected) | {before[-1] if before else (old[-1][0] if old else 0)}
    keep |= {i for i, at in entries if at >= cutoff_ms}
    return [i for i, _ in old if i not in keep]


def _expire(token: str, catalog: str, schema: str, table: str, keep_days: int) -> int:
    from pyiceberg.exceptions import CommitFailedException
    for attempt in range(3):
        t = _iceberg(token, catalog, schema, table)
        ids = expirable([(x.snapshot_id, x.timestamp_ms) for x in t.metadata.snapshots],
                        {r.snapshot_id for r in t.metadata.refs.values()}, int((time.time() - keep_days * 86400) * 1000),
                        [(x.snapshot_id, x.timestamp_ms) for x in t.metadata.snapshot_log])
        if not ids:
            return 0
        try:
            t.maintenance.expire_snapshots().by_ids(ids).commit()
            return len(ids)
        except CommitFailedException:                 # someone wrote meanwhile: look again
            if attempt == 2:
                raise
            time.sleep(2)
    return 0


async def _retry(fn):
    for attempt in range(3):                          # a writer may commit in between
        try:
            return await fn()
        except Exception as e:                        # noqa: BLE001
            if attempt == 2 or not any(x in str(e).lower() for x in ("conflict", "commit", "concurrent")):
                raise
            await asyncio.sleep(5)


async def maintain(tok: Token, catalog: str, schema: str, table: str, keep_days: int, force: bool = False) -> str:
    """One table; what was done, in words ("" when nothing was needed)."""
    prev = (db.q("select * from table_maintenance where catalog=? and schema_name=? and table_name=?", catalog, schema, table) or [{}])[0]
    ident, done, problems = _q(catalog, schema, table), [], []

    async def step(label, fn):
        try:
            out = await fn()
            if out:
                done.append(out)
        except Exception as e:                        # noqa: BLE001 — the other steps still run
            problems.append(f"{label}: {plainwhy.cut(getattr(e, 'message', '') or str(e) or type(e).__name__)}")
    st = await stats(tok, catalog, schema, table)
    before, orphans_at, analyzed = dict(st), prev.get("orphans_at"), prev.get("analyzed") or ""

    async def optimize(how=""):
        await _retry(lambda: _sql(tok, f"ALTER TABLE {ident} EXECUTE optimize{how}", catalog,
                                  ONE_WRITER | {f"{catalog}.parquet_writer_row_group_max_row_count": str(limit)}))

    async def compact():
        await optimize()
        return "compacted"

    async def reblock():
        try:
            await optimize("(file_size_threshold => '100GB')")            # (every file, not only the small ones)
        except Exception as e:                        # noqa: BLE001 — the table reads as before: no failure of the night
            log.warning("%s.%s.%s: blocks not rewritten: %s", catalog, schema, table, str(getattr(e, "message", "") or e)[:200])
            return BIG_BLOCKS
        return "rewritten in smaller blocks"

    async def expire():
        token = await tok.get()
        n = await asyncio.wait_for(asyncio.to_thread(_expire, token, catalog, schema, table, keep_days), TABLE_LIMIT)
        return f"{n} snapshot{'s' if n != 1 else ''} expired" if n else ""

    async def clean():
        nonlocal orphans_at
        await _retry(lambda: _sql(tok, f"ALTER TABLE {ident} EXECUTE remove_orphan_files(retention_threshold => '{ORPHAN_DAYS}d')", catalog))
        orphans_at = time.time()
        return "cleaned" if force else ""

    async def analyze():
        nonlocal analyzed
        now = await stats(tok, catalog, schema, table)
        if now["files"] and now["current"] != analyzed:
            await _sql(tok, f"ANALYZE {ident}", catalog)
            analyzed = (await stats(tok, catalog, schema, table))["current"]
            return "statistics refreshed"
        return ""
    limit = 0
    if st.get("block", 0) > BLOCKS_OVER * MIN_BLOCK or st["small"] or st["deletes"]:
        text = lambda x: "'" + x.replace("'", "''") + "'"          # noqa: E731
        types = [r[0] for r in await _sql(tok, "SELECT data_type FROM information_schema.columns WHERE table_schema = "
                                               f"{text(schema)} AND table_name = {text(table)}", catalog)]
        limit = block_rows(types, st["bytes"] / st["rows"] if st.get("rows") else 0, reader_memory())
    tried = BIG_BLOCKS in (prev.get("message") or "") and st["current"] == analyzed      # (nothing changed since it didn't work)
    if limit and st.get("block", 0) > BLOCKS_OVER * limit and not tried:
        await step("rewrite", reblock)
    elif needs_compacting(st) or (force and st["files"] > 1 and (st["small"] or st["deletes"])):
        await step("compact", compact)
    await step("expire", expire)
    if force or not orphans_at or time.time() - orphans_at > WEEK:
        await step("clean", clean)
    await step("analyze", analyze)
    try:
        st = await stats(tok, catalog, schema, table)
    except Exception:                                 # noqa: BLE001
        pass
    if "compacted" in done:
        done[done.index("compacted")] = f"compacted {before['files']} files into {st['files']}"
    msg = "; ".join(done + problems)
    db.x("insert or replace into table_maintenance (catalog, schema_name, table_name, at, status, message, files, bytes, small, deletes, "
         "snapshots, oldest, orphans_at, analyzed, rows, changed) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", catalog, schema, table, time.time(),
         "failed" if problems else "success", msg, st["files"], st["bytes"], st["small"], st["deletes"], st["snapshots"], st["oldest"],
         orphans_at, analyzed, st.get("rows"), st.get("changed") or prev.get("changed"))
    if problems:
        raise ApiError("; ".join(problems))
    return msg


async def _tables(tok: Token, catalog: str) -> list[tuple[str, str]]:
    rows = await _sql(tok, "SELECT table_schema, table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE' "
                           "AND table_schema NOT IN ('information_schema', 'system')", catalog)
    have = {(s, t) for s, t in rows if not t.startswith("_upsert_")}        # (a running copy's temporary table)
    try:                                        # the columns, for governance pages of people who can't open a table (datagov.py)
        cols: dict[tuple[str, str], list] = {}
        for sch, tb, col, typ in await _sql(tok, "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns "
                                                 "WHERE table_schema NOT IN ('information_schema', 'system') ORDER BY table_schema, table_name, ordinal_position", catalog):
            if (sch, tb) in have:
                cols.setdefault((sch, tb), []).append((col, typ))
        from . import datagov
        for (sch, tb), cs in cols.items():
            datagov.remember_columns(catalog, sch, tb, cs)
        for r in db.q("select schema_name, table_name from table_columns where catalog=?", catalog):
            if (r["schema_name"], r["table_name"]) not in have:                 # gone (or a view): out of the inventory
                datagov.not_listed(catalog, r["schema_name"], r["table_name"])
    except Exception as e:                      # noqa: BLE001 — maintenance doesn't depend on it
        log.warning("columns of %s: %s", catalog, e)
    for r in tables_for(catalog):
        if (r["schema_name"], r["table_name"]) not in have:
            db.x("delete from table_maintenance where catalog=? and schema_name=? and table_name=?", catalog, r["schema_name"], r["table_name"])
    last = {(r["schema_name"], r["table_name"]): r["at"] or 0 for r in tables_for(catalog)}
    return sorted(have, key=lambda x: (last.get(x, 0), x))


async def run(pid: str, catalog: str, only: tuple[str, str] | None = None, force: bool = False, until: float | None = None) -> dict:
    """A lakehouse's tables (or one): {"tables", "changed", "failed": [...], "left"}."""
    from . import pipelines as pl
    if pl.identity(pid) is None:
        raise ApiError("Maintenance runs as the workspace identity: create it first (Settings).")
    keep = settings(catalog)["keep_days"]
    async with _lock:
        tok = Token(pid)
        todo = [only] if only else await _tables(tok, catalog)
        out = {"tables": 0, "changed": [], "failed": [], "left": 0}
        for i, (s, t) in enumerate(todo):
            if until and time.time() > until:
                out["left"] = len(todo) - i
                break
            out["tables"] += 1
            try:
                msg = await maintain(tok, catalog, s, t, keep, force)
                if msg:
                    out["changed"].append(f"{s}.{t}: {msg}")
            except Exception as e:                    # noqa: BLE001 — the other tables still get theirs
                log.warning("maintenance of %s.%s.%s: %s", catalog, s, t, e)
                out["failed"].append(f"{s}.{t}: {plainwhy.cut(str(e), 2 * plainwhy.KEEP) or type(e).__name__}")
        return out


def summary(r: dict) -> str:
    n = r["tables"]
    text = f"{n} table{'s' if n != 1 else ''} looked at, {len(r['changed'])} changed."
    if r["left"]:
        text += f" {r['left']} wait for the next night."
    return " ".join([text, *[c + "." for c in r["changed"][:20]]])


def start(pid: str, catalog: str, who: str, only: tuple[str, str] | None = None) -> int:
    """Maintain now, as a background job."""
    async def work():
        r = await run(pid, catalog, only, force=True)
        if r["failed"]:
            raise ApiError("; ".join(r["failed"][:5]) + (f" ({len(r['changed'])} tables changed)" if r["changed"] else ""))
        return summary(r)
    return jobs.start(pid, "maintenance", f"Maintain {catalog}" + (f".{only[0]}.{only[1]}" if only else ""),
                      f"/w/{pid}/lh/{catalog}?pane=maintenance", who, work)


# ── nightly ───────────────────────────────────────────────────────────────
def window(now: dt.datetime) -> bool:
    return START <= now.hour < END


async def night(now: dt.datetime | None = None):
    """The lakehouses that haven't had their turn tonight."""
    from zoneinfo import ZoneInfo
    from . import pipelines as pl
    now = now or dt.datetime.now(ZoneInfo(schedules.TZ))
    if not window(now):
        return
    today = now.date().isoformat()
    until = now.replace(hour=END, minute=0, second=0, microsecond=0).timestamp()
    for lh in db.q("select catalog, project_id from lakehouses order by catalog"):
        catalog, pid = lh["catalog"], lh["project_id"]
        s = settings(catalog)
        if s["last_night"] == today or pl.identity(pid) is None or time.time() > until:
            continue
        # noted first: a lakehouse that fails isn't tried over and over tonight
        db.x("insert into lake_maintenance (catalog, last_night) values (?,?) on conflict(catalog) do update set last_night=excluded.last_night",
             catalog, today)
        started = time.time()
        try:
            r = await run(pid, catalog, until=until)
            status, msg = ("failed", "; ".join(r["failed"][:5])) if r["failed"] else ("success", summary(r))
            worth = bool(r["failed"] or r["changed"] or r["left"])
        except Exception as e:                        # noqa: BLE001
            status, msg, worth = "failed", plainwhy.cut(str(e)) or type(e).__name__, True
        if worth:                                     # (Monitor: nights with nothing to do aren't listed)
            db.x("insert into jobs (project_id, kind, title, url, status, message, who, started, finished) values (?,?,?,?,?,?,?,?,?)",
                 pid, "maintenance", f"Nightly maintenance ({catalog})", f"/w/{pid}/lh/{catalog}?pane=maintenance", status,
                 plainwhy.cut(msg, jobs.KEEP), "schedule", started, time.time())


async def loop():
    while True:
        await asyncio.sleep(300)
        try:
            await night()
        except Exception as e:                        # noqa: BLE001
            log.warning("nightly maintenance: %s", e)
