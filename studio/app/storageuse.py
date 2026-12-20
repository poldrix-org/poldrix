"""How much room the lakehouses of a workspace take: their tables as they are now, everything kept for them (earlier
states, files waiting to be cleaned up), and Files. Counted once a day and when somebody asks, with what each day was."""
import asyncio
import datetime as dt
import logging
import time
from zoneinfo import ZoneInfo

from . import db, lakefiles, maintenance, objstore, schedules
from .services import ApiError

log = logging.getLogger("studio.storageuse")
KEEP_DAYS, HOUR = 400, 5

SCHEMA = """
create table if not exists storage_days (project_id text, catalog text, day text, files integer, files_n integer, disk integer, disk_n integer, at real,
  primary key (catalog, day));
create table if not exists storage_folders (catalog text, folder text, bytes integer, n integer, primary key (catalog, folder));
create table if not exists storage_tables (catalog text, schema_name text, table_name text, day text, bytes integer, rows integer, primary key (catalog, schema_name, table_name, day));
"""
_busy: set[str] = set()


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def forget_lakehouse(catalog: str):
    for t in ("storage_days", "storage_folders", "storage_tables"):
        db.x(f"delete from {t} where catalog=?", catalog)


async def _sizes(prefix: str):
    """(key below the prefix, size) of everything under it."""
    token = None
    while True:
        kw = {"Bucket": objstore._bucket(None), "Prefix": prefix, "MaxKeys": 1000, **({"ContinuationToken": token} if token else {})}
        r = await objstore._call("list_objects_v2", **kw)
        for o in r.get("Contents") or []:
            if not o["Key"].endswith("/"):
                yield o["Key"][len(prefix):], o["Size"]
        if not r.get("IsTruncated"):
            return
        token = r["NextContinuationToken"]


async def measure(pid: str, catalog: str):
    """Count one lakehouse now."""
    if catalog in _busy:
        raise ApiError("This lakehouse is being counted already.")
    _busy.add(catalog)
    try:
        files, disk, folders = [0, 0], [0, 0], {}
        async for key, size in _sizes(lakefiles.lakehouse_key(pid, catalog) + "/"):
            if key.startswith("Files/"):
                rest = key[6:]
                top = rest.split("/", 1)[0] + "/" if "/" in rest else "(directly in Files)"
                f = folders.setdefault(top, [0, 0])
                for x in (files, f):
                    x[0] += size
                    x[1] += 1
            else:
                disk[0] += size
                disk[1] += 1
        day = dt.datetime.now(ZoneInfo(schedules.TZ)).date().isoformat()
        with db.conn() as c:
            c.execute("insert or replace into storage_days values (?,?,?,?,?,?,?,?)", (pid, catalog, day, files[0], files[1], disk[0], disk[1], time.time()))
            c.execute("delete from storage_folders where catalog=?", (catalog,))
            c.executemany("insert into storage_folders values (?,?,?,?)", [(catalog, k, v[0], v[1]) for k, v in sorted(folders.items(), key=lambda x: -x[1][0])[:200]])
            for (_, s, t), f in maintenance.facts([catalog]).items():
                if f.get("bytes") is not None:
                    c.execute("insert or replace into storage_tables values (?,?,?,?,?,?)", (catalog, s, t, day, f["bytes"], f.get("rows")))
            old = (dt.date.today() - dt.timedelta(days=KEEP_DAYS)).isoformat()
            for x in ("storage_days", "storage_tables"):
                c.execute(f"delete from {x} where catalog=? and day < ?", (catalog, old))
    finally:
        _busy.discard(catalog)


def report(pid: str) -> dict:
    """A workspace's lakehouses with their sizes, what grew in 30 days, and the largest tables and folders."""
    since = (dt.date.today() - dt.timedelta(days=30)).isoformat()
    out = {"lakehouses": [], "tables": [], "folders": []}
    for r in db.q("select catalog from lakehouses where project_id=? order by catalog", pid):
        cat = r["catalog"]
        days = db.q("select * from storage_days where catalog=? order by day", cat)
        now = days[-1] if days else None
        tables = {(x["schema_name"], x["table_name"]): x for x in db.q("select * from storage_tables where catalog=? and day=?", cat, now["day"])} if now else {}
        have = {k[1:] for k in maintenance.facts([cat])}
        tables = {k: v for k, v in tables.items() if k in have}
        before = next((d for d in days if d["day"] >= since), None)
        current = sum(x["bytes"] or 0 for x in tables.values()) if tables else None       # (known after the first maintenance)
        out["lakehouses"].append({"catalog": cat, "now": now, "current": current, "kept": max(0, now["disk"] - current) if now and current is not None else None, "total": (now["files"] + now["disk"]) if now else None,
                                  "grew": (now["files"] + now["disk"] - before["files"] - before["disk"]) if now and before and before["day"] != now["day"] else None,
                                  "days": [{"day": d["day"], "value": d["files"] + d["disk"]} for d in days[-90:]]})
        for (s, t), x in tables.items():
            b = db.q("select bytes from storage_tables where catalog=? and schema_name=? and table_name=? and day >= ? and day < ? order by day limit 1", cat, s, t, since, x["day"])
            out["tables"].append({"catalog": cat, "schema": s, "table": t, "bytes": x["bytes"] or 0, "rows": x["rows"], "grew": (x["bytes"] or 0) - (b[0]["bytes"] or 0) if b else None})
        out["folders"] += [{"catalog": cat, **f} for f in db.q("select folder, bytes, n from storage_folders where catalog=?", cat)]
    out["tables"] = sorted(out["tables"], key=lambda t: -t["bytes"])[:50]
    out["folders"] = sorted(out["folders"], key=lambda f: -f["bytes"])[:30]
    out["grown"] = sorted([t for t in out["tables"] if t["grew"]], key=lambda t: -t["grew"])[:10]
    out["total"] = sum(x["total"] or 0 for x in out["lakehouses"])
    return out


async def daily(now: dt.datetime | None = None):
    now = now or dt.datetime.now(ZoneInfo(schedules.TZ))
    if now.hour < HOUR:
        return
    for r in db.q("select catalog, project_id from lakehouses where catalog not in (select catalog from storage_days where day=?) order by catalog", now.date().isoformat()):
        try:
            await measure(r["project_id"], r["catalog"])
        except Exception as e:                           # noqa: BLE001 — the others still get theirs
            log.warning("storage of %s: %s", r["catalog"], e)
        await asyncio.sleep(1)


async def loop():
    await asyncio.sleep(300)
    while True:
        try:
            await daily()
        except Exception as e:                           # noqa: BLE001
            log.warning("storage: %s", e)
        await asyncio.sleep(1800)
