"""How long an eventhouse table keeps its rows: older ones are deleted every hour, by a time column, or by when they came in.
Materialized views are kept up to date from what's left, so totals over a table with retention are over the time it keeps."""
import asyncio
import logging
import re
import time

from . import db, realtime as rt
from .services import ApiError

log = logging.getLogger("studio.retention")
EVERY = 3600
ARRIVAL = "_rw_timestamp"
SCHEMA = """
create table if not exists eventhouse_retention (project_id text, table_name text, column_name text, hours real, changed_by text, at real, ran real, error text default '', table_id text default '', primary key (project_id, table_name));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "table_id" not in {r[1] for r in c.execute("pragma table_info(eventhouse_retention)")}:
            c.execute("alter table eventhouse_retention add column table_id text default ''")


def forget_workspace(pid: str):
    db.x("delete from eventhouse_retention where project_id=?", pid)


def list_for(pid: str) -> list[dict]:
    return db.q("select * from eventhouse_retention where project_id=? order by table_name", pid)


async def tables(pid: str) -> dict[str, list[str]]:
    """The tables and the columns that can say how old a row is."""
    r = rt.info(pid)
    if r is None:
        return {}
    res = await rt.rw(r["ro_user"], r["ro_password"], r["database"], [
        "SELECT t.name, c.column_name, c.data_type FROM rw_catalog.rw_tables t JOIN information_schema.columns c ON c.table_name = t.name AND c.table_schema = 'public' "
        "WHERE t.schema_id = (SELECT id FROM rw_catalog.rw_schemas WHERE name = 'public') ORDER BY t.name, c.ordinal_position"], True, limit=20_000)
    out: dict[str, list[str]] = {}
    for n, col, typ in (res or ([], []))[1]:
        out.setdefault(n, [])
        if re.match(r"^(timestamp|date)", typ or "", re.I) and not col.startswith("_rw_"):
            out[n].append(col)
    return out


async def _id(pid: str, table: str) -> str:
    """Which table it is now ("": there's none): one made anew under the same name is another."""
    r = rt.info(pid)
    res = await rt.rw(r["rw_user"], r["rw_password"], r["database"], [
        f"SELECT id FROM rw_catalog.rw_tables WHERE name = {rt._q(table)} AND schema_id = (SELECT id FROM rw_catalog.rw_schemas WHERE name = 'public')"], True)
    rows = (res or ([], []))[1]
    return str(rows[0][0]) if rows else ""


def condition(column: str, hours: float) -> str:
    col = '"' + column.replace('"', '""') + '"' if column != ARRIVAL else ARRIVAL
    secs = int(hours * 3600)
    return f"{col} < now() - INTERVAL '{secs} seconds'"


async def save(pid: str, table: str, column: str, hours, user) -> None:
    """Set (hours > 0) or remove a table's retention; it's tried right away."""
    try:
        h = float(str(hours or 0))
    except ValueError:
        h = -1
    if not h:
        db.x("delete from eventhouse_retention where project_id=? and table_name=?", pid, table)
        return
    have = await tables(pid)
    if table not in have:
        raise ApiError(f"There's no table {table[:80]} in the eventhouse.")
    if not 1 <= h <= 24 * 3660:
        raise ApiError("Keep rows for 1 hour or more.")
    column = column or ARRIVAL
    if column != ARRIVAL and column not in have[table]:
        raise ApiError(f"{table} has no date or time column {column[:60]}.")
    tid = await _id(pid, table)
    await _clean(pid, table, column, h)
    db.x("insert or replace into eventhouse_retention (project_id, table_name, column_name, hours, changed_by, at, ran, table_id) values (?,?,?,?,?,?,?,?)", pid, table, column, h, user.username, time.time(), time.time(), tid)


async def _clean(pid: str, table: str, column: str, hours: float):
    r = rt.info(pid)
    if r is None:
        raise ApiError("Real-time isn't enabled in this workspace.")
    await rt.rw(r["rw_user"], r["rw_password"], r["database"], [f"DELETE FROM \"{table}\" WHERE {condition(column, hours)}"])


async def run():
    from . import recycle
    gone = recycle.workspaces()
    for x in db.q("select * from eventhouse_retention where coalesce(ran, 0) < ?", time.time() - EVERY + 60):
        if x["project_id"] in gone or rt.info(x["project_id"]) is None:
            continue
        try:
            # (rules are for a table, not for whatever has its name later)
            if not x["table_id"] or await _id(x["project_id"], x["table_name"]) != x["table_id"]:
                db.x("delete from eventhouse_retention where project_id=? and table_name=?", x["project_id"], x["table_name"])
                continue
            await _clean(x["project_id"], x["table_name"], x["column_name"], x["hours"])
            err = ""
        except Exception as e:                           # noqa: BLE001
            err = (str(e) or type(e).__name__)[:300]
        db.x("update eventhouse_retention set ran=?, error=? where project_id=? and table_name=?", time.time(), err, x["project_id"], x["table_name"])


async def loop():
    while True:
        await asyncio.sleep(600)
        try:
            await run()
        except Exception as e:                           # noqa: BLE001
            log.warning("retention: %s", e)
