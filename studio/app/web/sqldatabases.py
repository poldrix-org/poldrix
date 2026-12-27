"""SQL databases (sqldb.py) and the "new item" pages."""
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import dataroles, sqldb, audit, connections as cn, db, monitor, sharing, items as itm, pipelines as pl, realtime as rt, reports as rpt
from ..auth import User, current_user
from ..services import ApiError
from .common import _alert_ctx, _endpoints, _workspace, _writer, page, tpl

router = APIRouter()


# ── SQL databases (sqldb.py) ──
@router.post("/w/{pid}/sqldb")
async def sqldb_create(pid: str, name: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    d = await sqldb.create(user, pid, name)
    audit.record(user.username, user.sub, "studio", "Created a SQL database", pid, d["name"])
    return RedirectResponse(f"/w/{pid}/sqldb/{d['id']}", status_code=303)


async def _sqldb_page(request, user, pid, did, **extra):
    ws = await _workspace(user, pid)
    d = sqldb.get(pid, did)
    role = await dataroles.role_of(user, pid)
    try:
        tables = await sqldb.tables(pid, did)
    except Exception as e:                                   # noqa: BLE001
        tables, extra["error"] = [], extra.get("error") or f"The database can't be reached right now ({type(e).__name__})."
    mirror = db.q("select id from pipelines where project_id=? and name=?", pid, f"Mirror of {d['name']}")
    last = (monitor.latest([pid], 1, [mirror[0]["id"]]).get(mirror[0]["id"]) or [None])[0] if mirror else None
    return await page(request, "sqldb.html", user, ws=ws, mirror_when=itm._when(pl.get(pid, mirror[0]["id"])) if mirror else "", mirror_run=last, P=pid, d=d, tables=tables, role=role, can_write=role in sqldb.WRITERS,
                      can_read=role in (*sqldb.WRITERS, "viewer"), max_bytes=sqldb.MAX_BYTES, mirror=mirror[0]["id"] if mirror else None,
                      lakehouses=[r["catalog"] for r in db.q("select catalog from lakehouses where project_id=? order by catalog", pid)], **extra)


@router.get("/w/{pid}/sqldb/{did}", response_class=HTMLResponse)
async def sqldb_page(request: Request, pid: str, did: int, user: User = Depends(current_user)):
    return await _sqldb_page(request, user, pid, did)


@router.post("/w/{pid}/sqldb/{did}/connect", response_class=HTMLResponse)
async def sqldb_connect(request: Request, pid: str, did: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    c = await sqldb.credentials(user, pid, did)
    audit.record(user.username, user.sub, "studio", "Got a login to a SQL database", pid, sqldb.get(pid, did)["name"])
    return tpl.TemplateResponse(request, "_sqldb_login.html", {"c": c})


@router.post("/w/{pid}/sqldb/{did}/sql", response_class=HTMLResponse)
async def sqldb_sql(request: Request, pid: str, did: int, query: str = Form(...), user: User = Depends(current_user)):
    await _workspace(user, pid)
    cols, rows = await sqldb.run(user, pid, did, query)
    return tpl.TemplateResponse(request, "_results.html", {"cols": cols, "rows": rows})


@router.post("/w/{pid}/sqldb/{did}/mirror")
async def sqldb_mirror(request: Request, pid: str, did: int, lakehouse: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        r = await sqldb.mirror(user, pid, did, lakehouse)
    except ApiError as e:
        return await _sqldb_page(request, user, pid, did, error=str(e))
    audit.record(user.username, user.sub, "studio", "Mirrored a SQL database", pid, r["name"], detail={"lakehouse": lakehouse})
    return RedirectResponse(f"/w/{pid}/pipelines/{r['pipeline']}", status_code=303)


@router.get("/w/{pid}/new/{kind}", response_class=HTMLResponse)
async def new_item(request: Request, pid: str, kind: str, user: User = Depends(current_user)):
    if kind not in itm.TYPES:
        raise ApiError("Unknown item type.")
    ws = await _writer(user, pid)
    if kind == "pipeline":
        return RedirectResponse(f"/w/{pid}/pipelines/new", status_code=303)
    if kind == "dataflow":
        return RedirectResponse(f"/w/{pid}/dataflows/new", status_code=303)
    if kind == "connection":
        return RedirectResponse(f"/w/{pid}/connections#new", status_code=303)
    if kind == "environment":
        return RedirectResponse(f"/w/{pid}/environment", status_code=303)
    if kind == "agent":
        return RedirectResponse(f"/w/{pid}/agents/new", status_code=303)
    if kind == "semantic":
        return RedirectResponse(f"/w/{pid}/models/new", status_code=303)
    if kind == "streamrule":
        return RedirectResponse(f"/w/{pid}/rules/new", status_code=303)
    if kind == "scorecard":
        return RedirectResponse(f"/w/{pid}/scorecards/new", status_code=303)
    if kind == "function":
        return RedirectResponse(f"/w/{pid}/functions/new", status_code=303)
    if kind == "app":
        return RedirectResponse(f"/w/{pid}/apps/new", status_code=303)
    if kind == "library":
        return RedirectResponse(f"/w/{pid}/libraries/new", status_code=303)
    if kind == "copyjob":
        return RedirectResponse(f"/w/{pid}/copyjobs/new", status_code=303)
    if kind == "sparkjob":
        return RedirectResponse(f"/w/{pid}/sparkjobs/new", status_code=303)
    if kind == "eventhouse" and rt.info(pid):    # one per workspace, made in the background
        rt.mark_shown(pid)
        return RedirectResponse(f"/w/{pid}/eventhouse", status_code=303)
    ctx = {"ws": ws, "type": kind, "label": itm.TYPES[kind][0], "desc": itm.TYPES[kind][1],
           "endpoints": await _endpoints(user, pid), "realtime": rt.info(pid),
           "identity": pl.identity(pid)}
    if kind == "report":
        try:
            async with rpt.Superset(user) as sc:
                linked = {r["dashboard_id"] for r in rpt.linked(pid)}
                ctx["my_dashboards"] = [d for d in await sc.my_dashboards() if d["id"] not in linked]
        except Exception:
            ctx["my_dashboards"] = []
    if kind == "alert":
        ctx.update(await _alert_ctx(user, pid), a={"mode": "change"})
    if kind == "mirror":
        ctx["connections"] = await cn.owner_names([c for c in cn.usable(pid) if c["kind"] in ("postgres", "mysql", "mssql")])
    if kind == "shortcut":
        ctx["sources"] = [t for t in await itm.catalog(user) if t["kind"] == "table" and t["endpoint"]]
        ctx["shared"] = sharing.shared_with(pid)
    return await page(request, "new_item.html", user, **ctx)
