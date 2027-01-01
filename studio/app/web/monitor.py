"""Events from Trino and OpenLineage, and the monitoring hub."""
import asyncio
import json
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import JSONResponse, HTMLResponse, Response, StreamingResponse
from html import escape
from .. import aiconfig, db, insights, monitor as mon, openlineage as ol, nbstore, pipelines as pl, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _workspace, _writer, flash_redirect, page, tpl

router = APIRouter()


@router.post("/api/v1/trino-events", status_code=204)
async def trino_event(request: Request):
    """Finished queries, from Trino's event listener (insights.py)."""
    if ol.sender(request.headers.get("authorization", "")) != ("trino", ""):
        raise HTTPException(401, "not allowed")
    try:
        await asyncio.to_thread(insights.add, await request.json())
    except Exception as e:      # never the query engine's problem
        print(f"studio: query event dropped: {e!r}", flush=True)
    return Response(status_code=204)


@router.post("/api/v1/openlineage")
async def openlineage_event(request: Request):
    """OpenLineage run events from Trino and Spark (openlineage.py)."""
    who = ol.sender(request.headers.get("authorization", ""))
    if not who:
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    body = await request.body()
    if len(body) > 2_000_000:
        return JSONResponse({"error": "too large"}, status_code=413)
    try:
        event = json.loads(body)
    except ValueError:
        return JSONResponse({"error": "JSON expected"}, status_code=400)
    try:
        await ol.receive(*who, event)
    except Exception as e:                  # never fail the sender's query over lineage
        print(f"studio: openlineage event dropped: {e!r}", flush=True)
    return JSONResponse({"ok": True})


def _monitor_back(back: str) -> str:
    return back if back.startswith("/monitor") and "//" not in back and "\\" not in back else "/monitor"


async def _people(rows: list[dict], wss: dict[str, str]) -> dict[str, str]:
    """The names of who started these runs."""
    from .. import shownames
    return await shownames.of({r["by"] for r in rows} | {b["by"] for r in rows for b in (r.get("fold") or {}).get("bys", [])}, wss)


@router.get("/monitor", response_class=HTMLResponse)
async def monitor_page(request: Request, view: str = "runs", status: str = "", ws: str = "", type: str = "",
                       range: str = "7d", by: str = "", q: str = "", p: int = 0, user: User = Depends(current_user)):
    """Monitor hub: runs (filters, errors, rerun/cancel), health, upcoming runs, active sessions."""
    all_ws = await svc.workspaces(user)
    # the workspaces the person belongs to (platform admins: all): one seen only through a share isn't theirs to watch
    wss = {w["project-id"]: w["project-name"] for w in await svc.my_workspaces(user)}
    ws = ws if ws in wss else ""
    view = view if view in ("runs", "health", "upcoming", "sessions") else "runs"
    range = range if range in mon.RANGES else "7d"
    ctx = dict(view=view, f={"status": status, "ws": ws, "type": type, "range": range, "by": by, "q": q},
               workspaces=wss, ranges=mon.RANGES, types=mon.TYPES, statuses=mon.STATUSES,
               back=str(request.url.path) + ("?" + request.url.query if request.url.query else ""))
    ctx["mine"] = set(wss)
    accesses = await asyncio.gather(*(nbstore.access(user, pid) for pid in wss))
    ctx["writable"] = {pid for pid, (_, w) in zip(wss, accesses) if w}
    if view == "runs":
        got = await asyncio.to_thread(mon.runs, user, wss, status, ws, type, range, by, q, p, mon.PAGE, True)
        ctx |= {"runs": got["rows"], "total": got["total"], "counts": got["counts"], "all_runs": got["all"], "p": got["page"], "size": mon.PAGE,
                "pages": got["pages"], "first": got["from"], "last": got["to"]}
        ctx["failing"] = [] if status == mon.STILL else await asyncio.to_thread(mon.failing_now, {ws: wss[ws]} if ws else wss, mon.RANGES[range][1] // 86400, ctx["writable"])
        ctx["resumable"] = pl.resumable({r["run_id"] for r in got["rows"] + ctx["failing"] if r["status"] == "failed" and r["run_id"]})
        ctx["people"] = await _people(got["rows"], wss)
    elif view == "health":
        ctx["health"] = await asyncio.to_thread(mon.health, wss, ws)
    elif view == "upcoming":
        ctx["upcoming"] = mon.upcoming(wss, ws)
    else:
        ctx["kernels"], ctx["queries"] = await asyncio.gather(mon.kernels(user, all_ws), mon.queries(user))
    failures = await mon.unseen_failures(user, wss)
    mon.mark_seen(user)
    return await page(request, "monitor.html", user, unseen=failures, monitor_failures=0, **ctx)


@router.get("/monitor/fold", response_class=HTMLResponse)
async def monitor_fold(request: Request, key: str, kind: str, pid: str, first: float, last: float, item: int = 0, name: str = "", status: str = "", ws: str = "",
                       type: str = "", range: str = "7d", by: str = "", q: str = "", p: int = 0, user: User = Depends(current_user)):
    """The runs one line of the list stands for, a page at a time, with the list's own filters."""
    wss = {w["project-id"]: w["project-name"] for w in await svc.my_workspaces(user)}
    if pid not in wss:
        raise ApiError("Workspace not found.")
    range = range if range in mon.RANGES else "7d"
    one = {"kind": kind, "pid": pid, "item": item, "name": name, "first": first, "last": last}
    got = await asyncio.to_thread(mon.runs, user, wss, status, ws if ws in wss else "", type, range, by, q, max(0, p), mon.PAGE, False, one)
    _, write = await nbstore.access(user, pid)
    f = {"status": status, "ws": ws, "type": type, "range": range, "by": by, "q": q}
    here = {**f, **one, "key": key}
    return tpl.TemplateResponse(request, "_monitor_rows.html", {
        "runs": got["rows"], "mine": set(wss), "writable": {pid} if write else set(), "resumable": set(), "types": mon.TYPES, "statuses": mon.STATUSES, "f": f,
        "back": "/monitor?" + tpl.env.globals["qs"](f, view="runs"), "fold_key": key, "people": await _people(got["rows"], wss), "left": got["total"] - got["to"],
        "more": "/monitor/fold?" + tpl.env.globals["qs"](here, p=got["page"] + 1) if got["page"] + 1 < got["pages"] else ""})


@router.get("/monitor/error", response_class=HTMLResponse)
async def monitor_error(pid: str, pipeline_id: int, run_id: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    if not await pl.run_belongs(run_id, pid, pipeline_id):
        raise ApiError("Not a run of this workspace.")
    if not await pl.sees_outputs(user, pid):              # (a viewer or reader: the error summary, not the log's lines)
        summary = pl.error_summary(run_id)
        return HTMLResponse((f'<pre class="run-error">{escape(summary)}</pre>' if summary else "")
                            + f'<p class="muted"><small>{escape(pl.OUTPUTS_HIDDEN)}</small></p>')
    errs = await mon.run_error(run_id)
    out = "".join(f'<pre class="run-error">{escape(e)}</pre>' for e in errs) or \
        '<p class="muted"><small>No error message recorded: open the run for its log.</small></p>'
    if aiconfig.allowed(user):
        out += str(tpl.env.get_template("_macros.html").module.ai_explain(pid, pipeline_id, run_id,
                                                                          aiconfig.describe(aiconfig.model_for("whyfailed"))))
    return HTMLResponse(out)


@router.post("/monitor/explain/{kind}/{item_id}")
async def monitor_explain(kind: str, item_id: int, user: User = Depends(current_user)):
    """Why a lake view refresh or a background job failed (whyfailed.py), streamed."""
    from .. import whyfailed
    if kind not in ("lakeview", "job"):
        raise HTTPException(404)
    pid, text = (whyfailed.lakeview_context if kind == "lakeview" else whyfailed.job_context)(item_id)
    await _workspace(user, pid)
    if not aiconfig.allowed(user):
        return Response(status_code=403)
    return StreamingResponse(whyfailed.explain_text(user, text), media_type="application/x-ndjson",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.post("/monitor/rerun")
async def monitor_rerun(pid: str = Form(...), pipeline_id: int = Form(...), back: str = Form("/monitor"),
                        user: User = Depends(current_user)):
    await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    try:
        await pl.launch(p, user)
    except ApiError as e:
        return flash_redirect(_monitor_back(back), str(e), "error")
    return flash_redirect(_monitor_back(back), f"Started a new run of {p['name']}.")


@router.post("/monitor/maintain")
async def monitor_maintain(pid: str = Form(...), catalog: str = Form(...), back: str = Form("/monitor"), user: User = Depends(current_user)):
    """A lakehouse's maintenance that failed, again now (as Maintain all now on its page)."""
    from .. import maintenance
    await _writer(user, pid)
    if not db.q("select 1 from lakehouses where project_id=? and catalog=?", pid, catalog):
        return flash_redirect(_monitor_back(back), "Not a lakehouse of this workspace.", "error")
    if db.q("select 1 from jobs where project_id=? and title=? and status='running'", pid, f"Maintain {catalog}"):
        return flash_redirect(_monitor_back(back), f"The maintenance of {catalog} runs already.")
    maintenance.start(pid, catalog, user.username)
    return flash_redirect(_monitor_back(back), f"Started the maintenance of {catalog}.")


@router.post("/monitor/cancel")
async def monitor_cancel(pid: str = Form(...), pipeline_id: int = Form(...), run_id: str = Form(...),
                         back: str = Form("/monitor"), user: User = Depends(current_user)):
    await _writer(user, pid)
    if not await pl.run_belongs(run_id, pid, pipeline_id):
        return flash_redirect(_monitor_back(back), "Not a run of this workspace.", "error")
    try:
        await pl.cancel(run_id)
    except ApiError as e:
        return flash_redirect(_monitor_back(back), str(e), "error")
    return flash_redirect(_monitor_back(back), "Canceling the run.")


@router.post("/monitor/kernels/stop")
async def monitor_stop_kernel(who: str = Form(...), session_id: str = Form(...), back: str = Form("/monitor?view=sessions"),
                              user: User = Depends(current_user)):
    try:
        state = await mon.stop_kernel(user, who, session_id)
    except ApiError as e:
        return flash_redirect(_monitor_back(back), str(e), "error")
    return flash_redirect(_monitor_back(back), "Notebook stopped." if state == "stopped" else "It had already stopped.")


@router.post("/monitor/queries/stop")
async def monitor_stop_query(query_id: str = Form(...), back: str = Form("/monitor?view=sessions"),
                             user: User = Depends(current_user)):
    try:
        await mon.kill_query(user, query_id)
    except ApiError as e:
        return flash_redirect(_monitor_back(back), str(e), "error")
    return flash_redirect(_monitor_back(back), "Query stopped.")
