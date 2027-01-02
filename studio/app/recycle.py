"""Recycle bin: what's deleted in Studio, through MCP or in JupyterLab is kept for KEEP_DAYS and can
be put back; then it's deleted for good.

How each kind waits:
* query, pipeline (alert, mirror, report subscription), connection: its row, here (ids don't come
  back into use, so links and references to it work again after a restore).
* notebook and other workspace files: the content and a notebook's versions, moved aside.
* report: unlinked from the workspace and unpublished (its charts stay); eventstream: hidden, its
  events stay as long as their retention keeps them.
* lakehouse: its SQL endpoint goes, its warehouse is deactivated (Lakekeeper refuses everyone), its
  name stays taken.
* workspace: hidden from everyone, its lakehouses deactivated, its pipelines stopped.

Who: whoever may delete an item may put it back; workspace admins may delete it for good earlier;
a deleted workspace is its admins'. Dropped tables and views: dropped.py (Lakekeeper keeps them)."""
import asyncio
import json
import logging
import time

from . import db, objstore
from .services import ApiError, Forbidden

log = logging.getLogger("studio.recycle")
KEEP_DAYS = 7
RESTORE_GRACE = 86400       # after a restore from a backup: what was in the bin then stays at least a day (restored_at)
ROOT = "_studio/recycle"
LABELS = {"query": "SQL query", "pipeline": "Pipeline", "alert": "Alert", "mirror": "Mirrored database", "sqldb": "SQL database", "copyjob": "Copy job", "sparkjob": "Spark job definition", "subscription": "Report subscription",
          "connection": "Connection", "notebook": "Notebook", "file": "File", "agent": "Data agent", "library": "Variable library", "semantic": "Semantic model", "function": "User data functions", "app": "App", "scorecard": "Scorecard", "streamrule": "Streaming alert", "report": "Report", "eventstream": "Eventstream",
          "lakehouse": "Lakehouse", "workspace": "Workspace"}
ICONS = {"subscription": "report", "file": "query"}
SCHEMA = """
create table if not exists recycle (id integer primary key autoincrement, project_id text, kind text, ref text, name text,
  payload text, by text, by_sub text, at real, error text);
create index if not exists ix_recycle_project on recycle(project_id, kind);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── what's in it ──────────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    return {**r, "payload": json.loads(r["payload"] or "{}"), "expires": r["at"] + KEEP_DAYS * 86400,
            "label": LABELS.get(r["kind"], r["kind"]), "icon": ICONS.get(r["kind"], r["kind"])}


def list_for(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from recycle where project_id=? and kind != 'workspace' order by at desc", pid)]


def get(pid: str, rid: int) -> dict:
    r = db.q("select * from recycle where id=? and project_id=?", rid, pid)
    if not r:
        raise ApiError("That isn't in the recycle bin (any more).")
    return _row(r[0])


def workspaces() -> set[str]:
    """The deleted workspaces waiting here."""
    return {r["project_id"] for r in db.q("select project_id from recycle where kind='workspace'")}


def workspace_row(pid: str) -> dict:
    r = db.q("select * from recycle where project_id=? and kind='workspace'", pid)
    if not r:
        raise ApiError("That workspace isn't in the recycle bin (any more).")
    return _row(r[0])


def names(pid: str, kind: str) -> set[str]:
    return {r["name"] for r in db.q("select name from recycle where project_id=? and kind=?", pid, kind)}


def lakehouse_taken(catalog: str) -> bool:
    if db.q("select 1 from recycle where kind='lakehouse' and name=?", catalog):
        return True
    return any(x["catalog"] == catalog for r in db.q("select payload from recycle where kind='workspace'")
               for x in json.loads(r["payload"]).get("lakehouses", []))


# ── into the bin ──────────────────────────────────────────────────────────
def add(pid: str, kind: str, ref: str, name: str, payload: dict, user=None) -> int:
    """Note a deleted item, with its folder and marks."""
    from . import marks
    folder = db.q("select folder_id from item_folders where project_id=? and ref=?", pid, ref)
    mark = db.q("select * from item_marks where project_id=? and ref=?", pid, ref)
    about = db.q("select * from asset_info where project_id=? and ref=?", pid, ref)          # (its governance information, datagov.py)
    payload = {**payload, "folder": folder[0]["folder_id"] if folder else None, "mark": mark[0] if mark else None, "about": about[0] if about else None}
    rid = db.x("insert into recycle (project_id, kind, ref, name, payload, by, by_sub, at) values (?,?,?,?,?,?,?,?)",
               pid, kind, ref, name, json.dumps(payload), getattr(user, "username", "") or "", getattr(user, "sub", "") or "", time.time())
    if kind not in ("lakehouse", "workspace"):      # (a lakehouse's name stays its own: nothing to set aside)
        marks.forget(pid, ref)
        db.x("delete from asset_info where project_id=? and ref=?", pid, ref)
        db.x("delete from item_folders where project_id=? and ref=?", pid, ref)
    return rid


def query(pid: str, qid: int, user) -> str:
    q = db.q("select * from queries where project_id=? and id=?", pid, qid)
    if not q:
        raise ApiError("Query not found.")
    add(pid, "query", f"query:{qid}", q[0]["name"], {"rows": {"queries": q}}, user)
    db.x("delete from queries where project_id=? and id=?", pid, qid)
    return q[0]["name"]


def agent(pid: str, aid: int, user) -> str:
    from . import agents
    a = agents.get(pid, aid)
    add(pid, "agent", f"agent:{aid}", a["name"], {"rows": {"agents": db.q("select * from agents where id=?", aid)}}, user)
    db.x("delete from agents where project_id=? and id=?", pid, aid)
    return a["name"]


async def app(pid: str, aid: int, user) -> str:
    from . import apps
    x = apps.get(pid, aid)
    add(pid, "app", f"app:{aid}", x["name"], {"rows": {"apps": db.q("select * from apps where id=?", aid)}}, user)
    db.x("delete from apps where project_id=? and id=?", pid, aid)
    from . import appactions
    from . import writeback
    writeback.forget_app(aid)
    appactions.forget_app(aid)                                                          # (restored: an admin allows it again)
    db.x("delete from app_opens where project_id=? and app_id=?", pid, aid)
    db.x("delete from app_sessions where project_id=? and app_id=?", pid, aid)          # (its open sessions end)
    db.x("delete from app_caps where project_id=? and app_id=?", pid, aid)
    await apps.stop_all(pid, aid)
    for s in db.q("select pipeline_id from report_subs where project_id=? and app_id=?", pid, aid):
        try:                                                   # its subscriptions go to the bin too (each restorable there)
            await pipeline(pid, s["pipeline_id"], user)
        except ApiError as e:
            print(f"studio: subscription {s['pipeline_id']} of app {aid}: {e}", flush=True)
    return x["name"]


def function(pid: str, uid: int, user) -> str:
    from . import udf
    x = udf.get(pid, uid)
    used = sorted({p for _, p in udf.used_by(pid, x["name"])})
    if used:
        raise ApiError(f"Pipeline(s) {', '.join(used)} call these functions: change them first.")
    add(pid, "function", f"function:{uid}", x["name"], {"rows": {"udfs": db.q("select * from udfs where id=?", uid)}}, user)
    db.x("delete from udfs where project_id=? and id=?", pid, uid)
    from . import writeback
    writeback.forget_target("function", uid)
    return x["name"]


def streamrule(pid: str, rid: int, user) -> str:
    from . import streamrules
    x = streamrules.get(pid, rid)
    add(pid, "streamrule", f"streamrule:{rid}", x["name"], {"rows": {"stream_rules": db.q("select * from stream_rules where id=?", rid)}}, user)
    streamrules.forget(rid)
    streamrules._changed.set()
    return x["name"]


def scorecard(pid: str, sid: int, user) -> str:
    from . import scorecards
    x = scorecards.get(pid, sid)
    add(pid, "scorecard", f"scorecard:{sid}", x["name"], {"rows": {"scorecards": db.q("select * from scorecards where id=?", sid),
                                                                   "scorecard_values": db.q("select * from scorecard_values where scorecard_id=?", sid)}}, user)
    db.x("delete from scorecard_values where scorecard_id=?", sid)
    db.x("delete from scorecard_mine where scorecard_id=?", sid)                 # (viewers' own values: measured again when they look)
    db.x("delete from scorecards where project_id=? and id=?", pid, sid)
    return x["name"]


def semantic(pid: str, mid: int, user) -> str:
    from . import semantic as sm
    sm.locked(pid, mid)
    x = sm.get(pid, mid)
    used = [a["name"] for a in db.q("select name from agents where project_id=? and model_id=?", pid, mid)]
    from . import scorecards
    cards = [x["name"] for x in scorecards.list_for(pid) if any(g["model_id"] == mid for g in x["goals"])]
    if cards:
        raise ApiError(f"Scorecard(s) {', '.join(cards)} measure with this model: change them first.")
    if used:
        raise ApiError(f"Data agent(s) {', '.join(used)} use this model: change them first.")
    add(pid, "semantic", f"semantic:{mid}", x["name"], {"rows": {"semantic_models": db.q("select * from semantic_models where id=?", mid)}}, user)
    db.x("delete from semantic_models where project_id=? and id=?", pid, mid)
    db.x("delete from semantic_drafts where project_id=? and mid=?", pid, mid)
    return x["name"]


def library(pid: str, lid: int, user) -> str:
    from . import pipelines as pl, variables
    x = variables.get(pid, lid)
    used = [p["name"] for p in pl.list_for(pid) if f"library.{x['name']}." in json.dumps(p["steps"])]
    if used:
        raise ApiError(f"Pipeline(s) {', '.join(used)} use this library: change them first.")
    add(pid, "library", f"library:{lid}", x["name"], {"rows": {"variable_libraries": db.q("select * from variable_libraries where id=?", lid)}}, user)
    db.x("delete from variable_libraries where project_id=? and id=?", pid, lid)
    return x["name"]


async def pipeline(pid: str, pipeline_id: int, user) -> str:
    """(its run outputs stay until it's deleted for good)"""
    from . import pipelines as pl
    p = pl.get(pid, pipeline_id)
    if users := pl.callers(pid, pipeline_id):
        raise ApiError(f"Pipeline(s) {', '.join(users)} run this one: remove that step first.")
    rows = {"pipelines": db.q("select * from pipelines where id=?", pipeline_id)}
    for t in ("report_subs", "alert_state", "alert_events"):
        rows[t] = db.q(f"select * from {t} where pipeline_id=?", pipeline_id)
    kind = "subscription" if rows["report_subs"] else "alert" if pl.is_alert(p) else "copyjob" if p["settings"].get("copy_job") else "sparkjob" if p["settings"].get("spark_job") else \
        "mirror" if len(p["steps"]) == 1 and p["steps"][0]["kind"] == "mirror" else "pipeline"
    add(pid, kind, f"pipeline:{pipeline_id}", p["name"], {"rows": rows, "pipeline_id": pipeline_id}, user)
    pl.delete(pid, pipeline_id)
    from . import approvals, runs
    for run_id in approvals.holding(pipeline_id):             # (Studio no longer knows their pipeline: no answer would reach them)
        runs._later(runs.cancel(run_id))
    from . import connections
    await connections.mirror_deleted(pid, p["steps"])
    return p["name"]


def connection(pid: str, name: str, user):
    from . import connections as cn, pipelines as pl
    if any(cn.steps_use(p["steps"], name) for p in pl.list_for(pid)):
        raise ApiError("A pipeline or mirror still uses this connection.")
    if cn.shares_of(pid, name):
        raise ApiError("Other workspaces may use this connection: stop sharing it with them first.")
    rows = db.q("select * from connections where project_id=? and name=?", pid, name)
    if not rows:
        raise ApiError("Connection not found.")
    add(pid, "connection", f"connection:{name}", name, {"rows": {"connections": rows}}, user)   # (its secret stays sealed)
    cn.delete(pid, name)


async def file(pid: str, name: str, user):
    """A notebook or other workspace file."""
    from . import nbstore, nbversions
    nbstore._check_name(name)
    key = nbstore._key(pid, name)
    if not await objstore.exists(key):
        return
    nb = name.endswith(".ipynb")
    rid = add(pid, "notebook" if nb else "file", f"notebook:{name}" if nb else "environment:" if name == "requirements.txt" else f"file:{name}",
              name[:-6] if nb else name, {"file": name}, user)
    try:
        await objstore.copy(key, f"{ROOT}/{pid}/{rid}")
        if nb:
            await nbversions.renamed(pid, name, _aside(rid))
        await objstore.delete(key)
    except Exception:
        db.x("delete from recycle where id=?", rid)
        raise


def _aside(rid: int) -> str:
    return f".recycle-{rid}.ipynb"


async def report(user, pid: str, dash_id: int) -> str:
    from . import nativereports as nr, reports as rpt
    r = [x for x in rpt.linked(pid) if x["dashboard_id"] == dash_id]
    if not r:
        raise ApiError("Report not found in this workspace.")
    if nr.is_native(dash_id):
        payload = {"rows": {"reports": r}, "published": True, "native": True}
    else:
        async with rpt.Superset(user) as sc:                   # as the person: Superset says whether they may
            d = await sc.dashboard(dash_id)
            if d is not None:
                await sc.call("PUT", f"/api/v1/dashboard/{dash_id}", json={"published": False})
        payload = {"rows": {"reports": r}, "published": bool(d and d.get("published"))}
    rid = add(pid, "report", f"report:{dash_id}", r[0]["title"], payload, user)
    rpt.unlink(pid, dash_id)
    subs = []
    for s in db.q("select pipeline_id from report_subs where project_id=? and dashboard_id=?", pid, dash_id):
        try:                                                   # its subscriptions go to the bin too (each restorable there)
            await pipeline(pid, s["pipeline_id"], user)
            subs += [x["id"] for x in db.q("select id from recycle where project_id=? and ref=? order by id desc limit 1", pid, f"pipeline:{s['pipeline_id']}")]
        except ApiError as e:
            print(f"studio: subscription {s['pipeline_id']} of report {dash_id}: {e}", flush=True)
    if subs:                                                   # (restoring the report brings these back with it)
        row = json.loads(db.q("select payload from recycle where id=?", rid)[0]["payload"])
        db.x("update recycle set payload=? where id=?", json.dumps({**row, "subs": subs}), rid)
    return r[0]["title"]


async def eventstream(user, pid: str, short: str, can_write: bool):
    from . import realtime as rt, samples
    topic = await rt.check_deletable(pid, short, can_write)
    from . import kafkakeys
    await kafkakeys.suspend(pid, short)                  # (its Kafka keys: no reading or writing while it's deleted)
    samples.stop(topic)
    add(pid, "eventstream", f"eventstream:{short}", short, {}, user)


async def lakehouse(user, pid: str, warehouse_id: str) -> str:
    from . import nbstore, services as svc
    row = db.q("select * from lakehouses where warehouse_id=? and project_id=?", warehouse_id, pid)
    if not row:                                            # made outside Studio: nothing here knows how to put it back
        await svc.delete_lakehouse(user, pid, warehouse_id)
        return ""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("Deleting a lakehouse needs contributor access in its workspace.")
    await _hide(user, row[0])
    add(pid, "lakehouse", f"lakehouse:{row[0]['catalog']}", row[0]["catalog"], {"row": row[0]}, user)
    await _after_lakehouses(pid)
    return row[0]["catalog"]


async def _hide(user, row: dict):
    """Deactivate a lakehouse's warehouse (Lakekeeper decides whether the person may), drop its SQL
    endpoint and forget it here; its row comes back with _show."""
    from . import services as svc
    await svc.lk(user, "POST", f"/warehouse/{row['warehouse_id']}/deactivate")
    if svc.NAME_RE.match(row["catalog"]):
        try:
            await svc.run_sql(await svc._ops(), f"DROP CATALOG IF EXISTS {row['catalog']}")
        except ApiError:
            pass
    db.x("delete from lakehouses where warehouse_id=?", row["warehouse_id"])


async def _show(user, row: dict):
    from . import services as svc
    await svc.lk(user, "POST", f"/warehouse/{row['warehouse_id']}/activate")
    if not db.q("select 1 from lakehouses where warehouse_id=?", row["warehouse_id"]):
        _insert("lakehouses", [row])
    try:
        await svc.create_sql_endpoint(user, row["catalog"], f"{row['project_id']}/{row['warehouse_name']}")
    except Exception as e:
        if "already exists" in str(e).lower():
            return
        db.x("delete from lakehouses where warehouse_id=?", row["warehouse_id"])      # still in the bin: tried again as it was
        raise


async def _after_lakehouses(pid: str):
    from . import services as svc
    from .reports import sync_workspaces
    svc.write_opa_data()
    await sync_workspaces([pid])


async def workspace(user, pid: str, name: str):
    """Hide a workspace: to its members it's gone; its admins find it under Workspaces, Deleted."""
    from . import pipelines as pl, samples, services as svc
    await svc.require(user, pid, "delete", "delete a workspace")
    samples.stop_workspace(pid)
    from . import collab
    try:
        await collab.forget(pid)                       # (its co-editing server: shared with nobody, stopped)
    except Exception as e:                             # noqa: BLE001 — (the reconcile, every 10 minutes, tries again)
        print(f"studio: co-editing of deleted workspace {pid}: {e!r}", flush=True)
    from . import kafkakeys
    await kafkakeys.suspend(pid)                       # (its Kafka keys: no reading or writing while it's deleted)
    lhs = db.q("select * from lakehouses where project_id=?", pid)
    owner = db.q("select * from workspace_owners where project_id=?", pid)
    add(pid, "workspace", "workspace:", name, {"lakehouses": lhs, "owner": owner}, user)
    db.x("delete from workspace_owners where project_id=?", pid)       # frees the creator's quota
    svc.forget_access()
    for row in lhs:
        await _hide(user, row)
    await _after_lakehouses(pid)
    from .reports import membership_changed
    for r in db.q("select sub from superset_roles where project_id=?", pid):
        await membership_changed(r["sub"], pid, False)
    from . import connections
    await connections.mirror_deleted(pid, [s for p in pl.list_for(pid) for s in p["steps"]], all_of_it=True)
    from . import sqldb
    await sqldb.workspace_off(pid, True)                  # (its SQL databases: logins off while it's deleted)
    from . import apps
    db.x("delete from app_sessions where project_id=?", pid)                   # (its apps: closed, and stopped)
    db.x("delete from app_caps where project_id=?", pid)
    await apps.stop_all(pid)


# ── back out ──────────────────────────────────────────────────────────────
def _insert(table: str, rows: list[dict]):
    cols = None
    with db.conn() as c:
        have = {r[1] for r in c.execute(f"pragma table_info({table})")}
        for r in rows:
            cols = [k for k in r if k in have]
            c.execute(f"insert into {table} ({', '.join(cols)}) values ({', '.join('?' * len(cols))})", [r[k] for k in cols])


_busy: set[int] = set()


class _claim:
    """One restore or deletion of an entry at a time (it's taken out of the bin only at the end)."""
    def __init__(self, r):
        self.id = r["id"]

    def __enter__(self):
        if self.id in _busy:
            raise ApiError("That's being worked on already; try again in a moment.")
        _busy.add(self.id)

    def __exit__(self, *_):
        _busy.discard(self.id)


async def restore(user, pid: str, rid: int) -> str:
    """Put an item back. The caller checked the person may write in the workspace."""
    r = get(pid, rid)
    if r["kind"] == "workspace":
        raise ApiError("Restore a workspace from the Workspaces page.")
    with _claim(r):
        get(pid, rid)
        await _restore(user, pid, r)
        db.x("delete from recycle where id=?", rid)
    p = r["payload"]
    if p.get("folder") and db.q("select 1 from folders where project_id=? and id=?", pid, p["folder"]):
        db.x("insert or replace into item_folders values (?,?,?)", pid, r["ref"], p["folder"])
    if p.get("mark"):
        db.x("delete from item_marks where project_id=? and ref=?", pid, r["ref"])
        _insert("item_marks", [p["mark"]])
    if p.get("about"):
        db.x("delete from asset_info where project_id=? and ref=?", pid, r["ref"])
        _insert("asset_info", [p["about"]])
    for sid in p.get("subs", []):                          # a report's subscriptions binned with it come back with it
        if db.q("select 1 from recycle where id=? and project_id=?", sid, pid):
            try:
                await restore(user, pid, sid)
            except ApiError as e:
                print(f"studio: subscription {sid} with report {r['name']}: {e}", flush=True)
    return r["name"]


async def _restore(user, pid: str, r: dict):
    from . import nbstore, nbversions, reports as rpt, services as svc
    p, kind = r["payload"], r["kind"]
    if kind == "connection" and db.q("select 1 from connections where project_id=? and name=?", pid, r["name"]):
        raise ApiError(f"There's a connection called {r['name']} now: delete or rename it first.")
    if kind == "semantic" and db.q("select 1 from semantic_models where project_id=? and name=?", pid, r["name"]):
        raise ApiError(f"There's a semantic model called {r['name']} now: rename or delete it first.")
    if kind == "agent" and (m := p["rows"]["agents"][0].get("model_id")) and not db.q("select 1 from semantic_models where project_id=? and id=?", pid, m):
        raise ApiError("This agent's semantic model was deleted: restore that first.")
    if kind == "streamrule" and db.q("select 1 from stream_rules where project_id=? and lower(name)=lower(?)", pid, r["name"]):
        raise ApiError(f"There's a streaming alert called {r['name']} now: rename or delete it first.")
    if kind == "scorecard" and db.q("select 1 from scorecards where project_id=? and lower(name)=lower(?)", pid, r["name"]):
        raise ApiError(f"There's a scorecard called {r['name']} now: rename or delete it first.")
    if kind == "app" and db.q("select 1 from apps where project_id=? and lower(name)=lower(?)", pid, r["name"]):
        raise ApiError(f"There's an app called {r['name']} now: rename or delete it first.")
    if kind == "function" and db.q("select 1 from udfs where project_id=? and name=?", pid, r["name"]):
        raise ApiError(f"There are functions called {r['name']} now: rename or delete them first.")
    if kind == "library" and db.q("select 1 from variable_libraries where project_id=? and name=?", pid, r["name"]):
        raise ApiError(f"There's a library called {r['name']} now: rename or delete it first.")
    if kind in ("notebook", "file"):
        key = nbstore._key(pid, p["file"])
        if await objstore.exists(key):
            raise ApiError(f"There's a file called {p['file']} now: rename it first.")
        if kind == "notebook":                            # (its versions first: a copy that fails is tried again)
            await nbversions.renamed(pid, _aside(r["id"]), p["file"])
        await objstore.copy(f"{ROOT}/{pid}/{r['id']}", key)
        await objstore.delete(f"{ROOT}/{pid}/{r['id']}")
    elif kind == "sqldb":
        from . import sqldb
        await sqldb.restore(pid, int(r["ref"].split(":", 1)[1]))
    elif kind == "lakehouse":
        if not (await nbstore.access(user, pid))[1]:
            raise Forbidden("Restoring a lakehouse needs contributor access in its workspace.")
        await _show(user, p["row"])
        await _after_lakehouses(pid)
        svc.forget_access()
    elif kind == "report":
        from . import nativereports as nr
        did = p["rows"]["reports"][0]["dashboard_id"]
        if p.get("native") or nr.is_native(did):
            if nr.get_report(did) is None:
                raise ApiError("This report is no longer in Studio.")
            _insert("reports", p["rows"]["reports"])
        else:
            async with rpt.Superset(user) as sc:
                if await sc.dashboard(did) is None:
                    raise ApiError("Superset doesn't have this report any more (or you may not see it).")
                if p.get("published"):
                    await sc.call("PUT", f"/api/v1/dashboard/{did}", json={"published": True})
            _insert("reports", p["rows"]["reports"])
            await rpt.sync_workspaces([pid])
    elif kind == "eventstream":                           # (it was only hidden; its Kafka keys get their rights back)
        from . import kafkakeys
        await kafkakeys.resume(pid, r["name"])
    else:
        for table, rows in p["rows"].items():
            _insert(table, rows)


async def restore_workspace(user, pid: str) -> str:
    from . import services as svc
    r = workspace_row(pid)
    await svc.require(user, pid, "delete", "restore a workspace")
    with _claim(r):
        workspace_row(pid)
        have = {x["catalog"] for x in db.q("select catalog from lakehouses where project_id=?", pid)}
        for row in r["payload"]["lakehouses"]:            # (again after a failure: those already back are left alone)
            if row["catalog"] not in have:
                await _show(user, row)
        if not db.q("select 1 from workspace_owners where project_id=?", pid):
            _insert("workspace_owners", r["payload"]["owner"])
        from . import kafkakeys
        await kafkakeys.resume(pid)                       # (its Kafka keys' rights back; Kafka away: still in the bin, again later)
        db.x("delete from recycle where id=?", r["id"])
    svc.forget_access()
    from . import sqldb
    await sqldb.workspace_off(pid, False)
    await _after_lakehouses(pid)
    from .reports import sync_person       # (the other members' roles follow when they next use reports)
    await sync_person(user, force=True)
    return r["name"]


async def mine(user) -> list[dict]:
    """The deleted workspaces this person may put back."""
    from . import services as svc
    out = []
    for r in db.q("select * from recycle where kind='workspace' order by at desc"):
        if "delete" in await svc.allowed(user, r["project_id"]):
            out.append(_row(r))
    return out


# ── for good ──────────────────────────────────────────────────────────────
async def purge(pid: str, rid: int, user) -> str:
    r = get(pid, rid)
    if r["kind"] == "workspace":
        return await purge_workspace(user, pid)
    with _claim(r):
        get(pid, rid)
        await _purge(user, pid, r)
        db.x("delete from recycle where id=?", rid)
    return r["name"]


def _live(r: dict) -> bool:
    """Is the thing back (a restore that stopped half-way, or linked again)? Then it must not be deleted."""
    if r["kind"] == "lakehouse":
        return bool(db.q("select 1 from lakehouses where warehouse_id=?", r["payload"]["row"]["warehouse_id"]))
    for table, rows in (r["payload"].get("rows") or {}).items():
        key = {"reports": "dashboard_id", "pipelines": "id"}.get(table)
        if key and any(db.q(f"select 1 from {table} where {key}=?", x[key]) for x in rows):
            return True
    return False


async def _purge(user, pid: str, r: dict):
    from . import eventkeys, nbversions, pipelines as pl, realtime as rt, reports as rpt, services as svc
    kind, p = r["kind"], r["payload"]
    if _live(r):
        return                                           # it's in use again: only the entry goes
    if kind == "semantic":                               # (its shares; until now a restore would have brought them back)
        from . import itemshares
        for x in p["rows"]["semantic_models"]:
            itemshares.forget_item("model", x["id"])
    from . import localgit
    localgit.purged(pid, kind, r["name"])
    if kind in ("notebook", "file"):
        await objstore.delete(f"{ROOT}/{pid}/{r['id']}")
        if kind == "notebook":
            await nbversions.forget(pid, _aside(r["id"]))
            from . import nbcomments
            nbcomments.forget(pid, p.get("file") or r["name"] + ".ipynb")   # (its cells' comments, for good)
    elif p.get("pipeline_id"):
        await pl.delete_outputs(pid, p["pipeline_id"])
        db.x("delete from copy_seen where pipeline_id=?", p["pipeline_id"])
    elif kind == "report":
        await rpt.purge([x["dashboard_id"] for x in p["rows"]["reports"]], [])
        from . import itemshares
        for x in p["rows"]["reports"]:
            itemshares.forget_item("report", x["dashboard_id"])
    elif kind == "app":                                  # (its versions and its builders' chat go with it)
        for x in p["rows"]["apps"]:
            db.x("delete from app_versions where project_id=? and app_id=?", pid, x["id"])
            db.x("delete from app_chat where project_id=? and app_id=?", pid, x["id"])
    elif kind == "eventstream":
        from . import kafkakeys
        await rt.kafka_ready()                           # (Kafka down: tried again, nothing said gone that still works)
        await kafkakeys.forget(pid, r["name"])
        await kafkakeys.resume(pid, r["name"])            # (the workspace-wide keys' DENYs on its topic: a new stream of that name is theirs)
        await rt.drop_topic(pid, r["name"])
        db.x("delete from stream_triggers where stream=? and pipeline_id in (select id from pipelines where project_id=?)", r["name"], pid)
        eventkeys.forget(pid, r["name"])
        db.x("update stream_rules set enabled=0 where project_id=? and stream=?", pid, r["name"])   # (a new stream of that name doesn't get them)
    elif kind == "sqldb":
        from . import sqldb
        await sqldb.purge(int(r["ref"].split(":", 1)[1]))
    elif kind == "lakehouse":
        await svc.lk(user, "POST", f"/warehouse/{p['row']['warehouse_id']}/activate")
        await svc.purge_lakehouse(user, pid, p["row"]["warehouse_id"], p["row"]["catalog"])
        from . import folders
        folders.forget(pid, r["ref"])


async def purge_workspace(user, pid: str) -> str:
    """The caller checked the person may delete it (or its time is up)."""
    from . import items, services as svc
    r = workspace_row(pid)
    with _claim(r):
        workspace_row(pid)
        if db.q("select 1 from realtime where project_id=?", pid):
            from . import realtime as rt
            await rt.kafka_ready()                       # (its Kafka keys, topics and rights go too: not while Kafka is away)
        for x in db.q("select id from recycle where project_id=? and kind != 'workspace'", pid):
            await _purge(user, pid, get(pid, x["id"]))
            db.x("delete from recycle where id=?", x["id"])
        for w in (await svc.lk(user, "GET", "/warehouse", pid, params={"warehouseStatus": "inactive"}))["warehouses"]:
            await svc.lk(user, "POST", f"/warehouse/{w['id']}/activate")
        for row in r["payload"]["lakehouses"]:            # what hangs on the endpoint's name goes with it
            if not db.q("select 1 from lakehouses where warehouse_id=?", row["warehouse_id"]):
                _insert("lakehouses", [row])
        from . import sqldb
        for d in db.q("select id from sql_databases where project_id=?", pid):    # (and its SQL databases, for good)
            await sqldb.purge(d["id"])
        from . import endpoints
        await endpoints.forget_workspace(pid)                                   # (and its model endpoints)
        await items.delete_workspace(user, pid, r["name"])
        from . import nbcomments
        nbcomments.forget(pid)
        from . import wsrequests
        wsrequests.forget_workspace(pid)                                      # (who asked to join it; a domain proposed for it)
        await objstore.delete_prefix(f"{ROOT}/{pid}/")
        db.x("delete from recycle where id=?", r["id"])
    return r["name"]


def restored_at() -> float:
    """When scripts/restore.sh last put this installation back from a backup (it writes restored-at next to Studio's
    database), or 0."""
    import os
    from . import config
    try:
        with open(os.path.join(os.path.dirname(config.DB_PATH), "restored-at")) as f:
            return float(f.read().strip() or 0)
    except (OSError, ValueError):
        return 0.0


async def expire(now: float | None = None) -> int:
    """Delete what has been here for KEEP_DAYS for good, as the platform operator. Not, for a day after a restore from a
    backup, what was here before it: a restore is often how something purged by mistake comes back, and the bin's days
    count from the deletion, long past by then."""
    from . import config, services as svc
    now = now or time.time()
    back = restored_at()
    n, rows = 0, db.q("select * from recycle where at < ? order by at", now - KEEP_DAYS * 86400)
    for r in rows:
        if r["at"] < back and now < back + RESTORE_GRACE:
            continue
        try:
            ops = await svc._ops()
            if r["kind"] in ("lakehouse", "workspace"):
                await svc.ensure_grants(ops, r["project_id"], f"oidc~{config.OPS_SUB}", svc.ROLE_GRANTS["admin"])
            await purge(r["project_id"], r["id"], ops)
            n += 1
        except Exception as e:                            # noqa: BLE001 — kept, shown, tried again
            db.x("update recycle set error=? where id=?", str(e)[:500] or type(e).__name__, r["id"])
            log.warning("recycle bin: %s %r: %s", r["kind"], r["name"], e)
    return n


async def _tidy():
    from . import pipelines as pl
    pl.prune()


async def loop():
    from . import dropped
    await asyncio.sleep(30)
    while True:
        for what in (dropped.enable_all, expire, dropped.sweep, _tidy):
            try:
                await what()
            except Exception as e:                        # noqa: BLE001
                log.warning("recycle bin: %s", e)
        await asyncio.sleep(3600)
