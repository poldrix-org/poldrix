"""A table's history (Fabric: restore points / Delta history): its earlier states, looking at one,
putting one back, or copying one into a new table. Everything happens as the person.

Restoring only moves the table's current state to an earlier snapshot (nothing is copied, nothing is
deleted), so it's quick, and the state before it stays in the list until it expires: a restore can
itself be undone. It is refused when someone wrote to the table since the page was opened. Columns
keep today's definition. How far back it goes is the lakehouse's retention (maintenance.py).
"""
import asyncio
import logging
import time

from . import config, db, lakefiles, services as svc
from .services import ApiError, _q

log = logging.getLogger("studio.history")
MAX = 200
WORDS = {"append": "Rows added", "overwrite": "Rows changed", "delete": "Rows deleted", "replace": "Compacted"}

SCHEMA = """
create table if not exists table_restores (id integer primary key autoincrement, catalog text, schema_name text, table_name text,
  from_id text, to_id text, who text, at real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def forget_lakehouse(catalog: str):
    db.x("delete from table_restores where catalog=?", catalog)


def snapshot_id(value) -> int:
    try:
        n = int(str(value))
    except ValueError:
        raise ApiError("Not a snapshot.")
    if not 0 < n < 2 ** 63:
        raise ApiError("Not a snapshot.")
    return n


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


async def listing(user, catalog: str, schema: str, table: str) -> dict:
    """{"current": id, "states": [newest first], "restores": [newest first]}."""
    part = lambda suffix: _q(catalog, schema, f"{table}${suffix}")                     # noqa: E731
    _, cur = await svc.run_sql(user, f"SELECT snapshot_id FROM {part('refs')} WHERE name = 'main'")
    current = str(cur[0][0]) if cur else ""
    el = lambda k: f"element_at(summary, '{k}')"                                       # noqa: E731
    _, rows = await svc.run_sql(user, f"SELECT snapshot_id, to_unixtime(committed_at), operation, {el('added-records')}, {el('deleted-records')}, "
                                      f"{el('total-records')}, {el('added-position-deletes')}, {el('total-position-deletes')}, {el('total-equality-deletes')} FROM {part('snapshots')} ORDER BY committed_at DESC", limit=MAX)
    restores = db.q("select * from table_restores where catalog=? and schema_name=? and table_name=? order by id desc limit 5", catalog, schema, table)
    states = []
    for sid, at, op, added, deleted, total, pos, all_pos, all_eq in rows:
        # deleted rows stay in their files, listed in delete files, until the table is compacted
        added, deleted, total = _int(added), (_int(deleted) or 0) + (_int(pos) or 0), _int(total)
        total = None if total is None or _int(all_eq) else total - (_int(all_pos) or 0)     # (by value: unknown how many rows)
        states.append({"id": str(sid), "at": at, "what": WORDS.get(op, op or "Changed"), "added": added, "deleted": deleted or None,
                       "total": total, "current": str(sid) == current})
    have = {s["id"] for s in states}
    for r in restores:
        r["undo"] = r["from_id"] in have and r["from_id"] != current
    return {"current": current, "states": states, "restores": restores}


async def preview(user, catalog: str, schema: str, table: str, sid, limit: int = 100):
    return await svc.run_sql(user, f"SELECT * FROM {_q(catalog, schema, table)} FOR VERSION AS OF {snapshot_id(sid)} LIMIT {limit}")


def _set_current(token: str, catalog: str, schema: str, table: str, sid: int, expected: int):
    from pyiceberg.catalog import load_catalog
    from pyiceberg.exceptions import CommitFailedException
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    t = cat.load_table((schema, table))
    now = t.metadata.refs["main"].snapshot_id if "main" in t.metadata.refs else None
    if now != expected:
        raise ApiError("The table changed since you opened its history: look again before restoring.")
    if t.metadata.snapshot_by_id(sid) is None:
        raise ApiError("That state is gone (it expired).")
    if sid == now:
        raise ApiError("That is the table's current state.")
    try:
        t.manage_snapshots().set_current_snapshot(snapshot_id=sid).commit()
    except CommitFailedException:
        raise ApiError("The table changed while restoring: look again before restoring.")


async def restore(user, catalog: str, schema: str, table: str, sid, expected) -> dict:
    sid, expected = snapshot_id(sid), snapshot_id(expected)
    try:
        await asyncio.to_thread(_set_current, user.token, catalog, schema, table, sid, expected)
    except ApiError:
        raise
    except Exception as e:                           # noqa: BLE001 — PyIceberg / catalog errors -> readable message
        raise ApiError(f"Couldn't restore: {str(e)[:300]}") from e
    db.x("insert into table_restores (catalog, schema_name, table_name, from_id, to_id, who, at) values (?,?,?,?,?,?,?)",
         catalog, schema, table, str(expected), str(sid), user.username, time.time())
    return {"from": str(expected), "to": str(sid)}


async def copy(user, catalog: str, schema: str, table: str, sid, new: str) -> str:
    """An earlier state as a new table (schema.name) of the same lakehouse."""
    parts = new.strip().lower().split(".")
    if len(parts) == 1:
        parts = [schema, *parts]
    if len(parts) != 2 or not all(lakefiles.IDENT.match(x) for x in parts):
        raise ApiError("The new table as <name> or <schema>.<name> (lowercase letters, digits and _).")
    await svc.run_sql(user, f"CREATE TABLE {_q(catalog, *parts)} AS SELECT * FROM {_q(catalog, schema, table)} FOR VERSION AS OF {snapshot_id(sid)}")
    return ".".join(parts)


def warnings(catalog: str, schema: str, table: str) -> str:
    """Tables something else writes: a restore doesn't last."""
    from . import lakeviews
    if lakeviews.get(catalog, schema, table):
        return "This is a materialized lake view: its next refresh replaces whatever you restore."
    return ""
