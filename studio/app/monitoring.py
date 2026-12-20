"""Workspace monitoring (Fabric: workspace monitoring, its logs in an eventhouse): what happens in a workspace, as tables of one of
its lakehouses, to query with SQL or put in a report.

A workspace admin switches it on in Settings and picks the lakehouse. Every 15 minutes Studio appends what's new since the last
time to <lakehouse>.monitoring:

    activity   at, who, via, action, item_type, target, ok, times    what people did (the audit log: changes, downloads; times: the
                                                                       same action again within 5 minutes, as far as seen when exported)
    queries    at, query_id, who, source, type, state, tables, seconds, cpu_seconds, bytes_read, rows, failed
                                                                       SQL that read its lakehouses (tables: only its own lakehouses')
    runs       at, pipeline, pipeline_id, run_id, status, trigger, started_by, seconds                  pipeline runs as they ended

They're written as the workspace identity, like a pipeline's tables, and kept 30 days. Everyone who can read the lakehouse can read
them, so they leave out what only Query insights and the audit log show the workspace's admins: SQL text, error texts, e-mail
addresses and member details (who did what, by name, they do show). Switching it off stops the export; the tables stay.
Each table has its own bookmark (the audit log's and the query history's row numbers: a query that ran long comes when it
ended), moved right after its rows are written; one export runs at a time per workspace, with a time limit.
"""
import asyncio
import json
import sqlite3
import time
from datetime import datetime, timezone

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists workspace_monitoring (project_id text primary key, lakehouse text, by text, at real,
  audit_id integer default 0, query_at real default 0, run_at real default 0, exported_at real default 0, error text default '',
  pruned_at real default 0);
create table if not exists monitoring_runs (run_id text primary key, project_id text, at real, pipeline text, pipeline_id integer,
  status text, trigger text, started_by text, seconds integer);
"""
NAMESPACE = "monitoring"
KEEP_DAYS = 30
EVERY = 900
ITEM_WORDS = ("pipeline", "notebook", "lakehouse", "table", "report", "query", "model", "agent", "eventstream", "alert", "file",
              "connection", "folder", "function", "library", "scorecard", "deployment", "environment", "shortcut", "domain", "term")


_locks: dict[str, asyncio.Lock] = {}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        try:
            c.execute("alter table workspace_monitoring add column query_rowid integer default 0")
        except sqlite3.OperationalError:
            pass


def get(pid: str) -> dict | None:
    r = db.q("select * from workspace_monitoring where project_id=?", pid)
    return r[0] if r else None


async def switch(user, pid: str, lakehouse: str | None, ws_name: str = "") -> dict | None:
    """On, into this lakehouse of the workspace (from now on: no history before it), or off (lakehouse None)."""
    from . import lakefiles, pipelines as pl, services as svc
    await svc.require(user, pid, "read_grants", "switch the workspace's monitoring")
    if not lakehouse:
        db.x("delete from workspace_monitoring where project_id=?", pid)
        db.x("delete from monitoring_runs where project_id=?", pid)
        return None
    if lakefiles.project_of(lakehouse) != pid:
        raise ApiError("Choose one of this workspace's lakehouses.")
    if pl.identity(pid) is None:
        await pl.enable(user, pid, ws_name)
    now = time.time()
    last = db.q("select max(id) n from audit where project_id=?", pid)[0]["n"] or 0
    qlast = db.q("select max(rowid) n from trino_queries")[0]["n"] or 0
    had = get(pid)
    same = bool(had and had["lakehouse"] == lakehouse)
    db.x("insert or replace into workspace_monitoring (project_id, lakehouse, by, at, audit_id, query_at, run_at, exported_at, error, pruned_at, query_rowid) "
         "values (?,?,?,?,?,?,?,?,?,?,?)", pid, lakehouse, user.username, now, had["audit_id"] if same else last, 0,
         had["run_at"] if same else now, had["exported_at"] if had else 0, "", had["pruned_at"] if had else 0, had["query_rowid"] if same else qlast)
    return get(pid)


def run_finished(pid: str, pipeline: dict, run_id: str, run: dict):
    """(notify.run_finished) A run ended: kept for the next export, when the workspace is monitored."""
    from .runs import seconds
    if not get(pid):
        return
    db.x("insert or ignore into monitoring_runs values (?,?,?,?,?,?,?,?,?)", run_id, pid, time.time(), pipeline["name"], pipeline["id"],
         run.get("status"), (run.get("tags") or {}).get("poldrix/trigger"), (run.get("tags") or {}).get("poldrix/by"),
         seconds(run))


def _ts(at: float):
    return datetime.fromtimestamp(at, timezone.utc).replace(tzinfo=None)


def _item_type(action: str) -> str:
    a = action.lower()
    return next((w for w in ITEM_WORDS if w in a), "")


def _named(detail: str) -> str:
    """The item an MCP or API call named in its arguments (its audit row has no target): only plain names, never other fields."""
    try:
        d = json.loads(detail or "{}")
    except ValueError:
        return ""
    return next((str(d[k]) for k in ("name", "pipeline", "table", "path", "item") if d.get(k)), "")


def rows(pid: str, m: dict) -> dict[str, list[dict]]:
    """What's new since each table's bookmark."""
    from . import lakefiles
    audit_rows = db.q("select * from audit where project_id=? and id>? order by id limit 50000", pid, m["audit_id"])
    activity = [{"at": _ts(r["at"]), "who": r["who"] or "", "via": r["via"] or "", "action": r["action"] or "", "item_type": _item_type(r["action"] or ""),
                 "target": (r["target"] or _named(r["detail"]))[:300], "ok": bool(r["ok"]), "times": int(r.get("n") or 1), "_id": r["id"]} for r in audit_rows]
    qs = db.q("select rowid as _rid, * from trino_queries where rowid>? and projects like ? order by rowid limit 50000", m["query_rowid"] or 0, f"%,{pid},%")
    subs = sorted({r["sub"] for r in qs if r["sub"]})
    names = {r["sub"]: r["who"] for r in db.q(f"select sub, max(who) who from audit where sub in ({','.join('?' * len(subs))}) group by sub", *subs)} if subs else {}
    own = lambda t: lakefiles.project_of(t.split(".")[0]) == pid                    # noqa: E731 — (a join with another workspace's table: not named here)
    queries = [{"at": _ts(r["at"]), "query_id": r["query_id"], "who": names.get(r["sub"], "someone") if r["sub"] else "", "source": r["source"] or "",
                "type": r["type"] or "", "state": r["state"] or "",
                "tables": ", ".join(t for t in (x.strip() for x in (r["tables"] or "").split(",")) if t and own(t)),
                "seconds": float(r["wall"] or 0), "cpu_seconds": float(r["cpu"] or 0), "bytes_read": int(r["bytes"] or 0), "rows": int(r["rows"] or 0),
                "failed": bool(r["error"]), "_rid": r["_rid"]} for r in qs]
    runs = [{"at": _ts(r["at"]), "pipeline": r["pipeline"], "pipeline_id": int(r["pipeline_id"] or 0), "run_id": r["run_id"], "status": r["status"] or "",
             "trigger": r["trigger"] or "", "started_by": r["started_by"] or "", "seconds": int(r["seconds"] or 0), "_at": r["at"]}
            for r in db.q("select * from monitoring_runs where project_id=? and at>? order by at limit 50000", pid, m["run_at"])]
    return {"activity": activity, "queries": queries, "runs": runs}


def _write(token: str, lakehouse: str, table: str, records: list[dict]):
    """Append, the table made on first use; a column added since is added to the table first."""
    import pyarrow as pa
    from pyiceberg.exceptions import NoSuchTableError
    from . import lakefiles
    data = pa.Table.from_pylist([{k: v for k, v in r.items() if not k.startswith("_")} for r in records])
    cat = lakefiles._catalog(token, lakehouse)
    if (NAMESPACE,) not in cat.list_namespaces():
        cat.create_namespace(NAMESPACE)
    try:
        t = cat.load_table((NAMESPACE, table))
    except NoSuchTableError:
        t = cat.create_table((NAMESPACE, table), schema=data.schema)
    if {f.name for f in data.schema} - {f.name for f in t.schema().fields}:
        with t.update_schema() as u:
            u.union_by_name(data.schema)
    t.append(data)


def _prune(token: str, lakehouse: str):
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import LessThan
    from . import lakefiles
    cat = lakefiles._catalog(token, lakehouse)
    cutoff = _ts(time.time() - KEEP_DAYS * 86400).isoformat()
    for t in ("activity", "queries", "runs"):
        try:
            cat.load_table((NAMESPACE, t)).delete(LessThan("at", cutoff))
        except NoSuchTableError:
            continue


MARK = {"activity": ("audit_id", "_id"), "queries": ("query_rowid", "_rid"), "runs": ("run_at", "_at")}


async def export(pid: str) -> dict:
    """Append what's new; returns {table: rows}. One at a time per workspace, 5 minutes at most. Each table's bookmark moves
    right after its rows are written (one that fails is tried again next time; the others don't come twice). Errors are kept
    on the workspace's row (Settings shows them)."""
    lock = _locks.setdefault(pid, asyncio.Lock())
    async with lock:
        try:
            return await asyncio.wait_for(_export(pid), 300)
        except asyncio.TimeoutError:
            db.x("update workspace_monitoring set error=? where project_id=?", "the export took more than 5 minutes", pid)
            return {"error": "the export took more than 5 minutes"}


async def _export(pid: str) -> dict:
    from . import pipelines as pl
    m = get(pid)
    if not m:
        return {}
    done: dict = {}
    try:
        token = (await pl.identity_token(pid))["access_token"]
        new = await asyncio.to_thread(rows, pid, m)
        for table, recs in new.items():
            if recs:
                await asyncio.to_thread(_write, token, m["lakehouse"], table, recs)
                col, key = MARK[table]
                db.x(f"update workspace_monitoring set {col}=? where project_id=?", max(r[key] for r in recs), pid)
                if table == "runs":
                    db.x("delete from monitoring_runs where project_id=? and at<=?", pid, max(r["_at"] for r in recs))
            done[table] = len(recs)
        if time.time() - (m["pruned_at"] or 0) > 86400:
            await asyncio.to_thread(_prune, token, m["lakehouse"])
            db.x("update workspace_monitoring set pruned_at=? where project_id=?", time.time(), pid)
        db.x("update workspace_monitoring set exported_at=?, error='' where project_id=?", time.time(), pid)
        return done
    except Exception as e:                       # noqa: BLE001 — said in Settings, tried again next time
        db.x("update workspace_monitoring set error=? where project_id=?", str(e)[:400], pid)
        return {**done, "error": str(e)[:400]}


def forget_lakehouse(catalog: str):
    """Its lakehouse is gone: monitoring stops (Settings says so: off)."""
    for r in db.q("select project_id from workspace_monitoring where lakehouse=?", catalog):
        db.x("delete from workspace_monitoring where project_id=?", r["project_id"])
        db.x("delete from monitoring_runs where project_id=?", r["project_id"])


def forget_workspace(pid: str):
    db.x("delete from workspace_monitoring where project_id=?", pid)
    db.x("delete from monitoring_runs where project_id=?", pid)


async def loop():
    init()
    await asyncio.sleep(60)
    while True:
        for r in db.q("select project_id from workspace_monitoring"):
            out = await export(r["project_id"])
            if out.get("error"):
                print(f"studio: monitoring of {r['project_id']}: {out['error'][:200]}", flush=True)
        await asyncio.sleep(EVERY)
