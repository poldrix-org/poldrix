"""Alerts (alerts.py): made, changed and tried out."""
import json
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from html import escape
from .. import alerts, db, overview, pipelines as pl, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _action_pipeline, _alert_ctx, _alert_step, _file_new, _workspace, _writer, flash_redirect, page, tpl

router = APIRouter()


@router.post("/w/{pid}/alerts")
async def new_alert(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    if pl.identity(pid) is None:
        raise ApiError("Alerts run as the workspace identity: create it first (Settings).")
    form = await request.form()
    steps = [_alert_step(form, pid)]
    await alerts.check(pid, steps)
    pipeline_id = pl.create(pid, str(form.get("name", "")).strip() or "alert", steps, str(form.get("schedule", "")).strip(), user)
    _file_new(request, pid, f"pipeline:{pipeline_id}")
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)


@router.get("/w/{pid}/alerts/{pipeline_id}/edit", response_class=HTMLResponse)
async def edit_alert_form(request: Request, pid: str, pipeline_id: int, user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    if not pl.is_alert(p):
        raise ApiError("Not an alert.")
    s = p["steps"][0]
    acts = {a["kind"]: a for a in alerts.actions_of(s)}
    lines = lambda a: "\n".join(f"{k} = {v if isinstance(v, str) else json.dumps(v)}" for k, v in (a.get("parameters") or {}).items())   # noqa: E731
    a = {"name": p["name"], "lakehouse": s.get("lakehouse"), "sql": s.get("sql"), "mode": s.get("mode", ""), "webhook": s.get("source_url", ""),
         "schedule": p["schedule"] or "", "email": acts.get("email", {}).get("to", ""),
         "pipeline": _action_pipeline(acts.get("pipeline", {})), "pipeline_params": lines(acts.get("pipeline", {})),
         "notebook": acts.get("notebook", {}).get("notebook"), "notebook_params": lines(acts.get("notebook", {}))}
    return await page(request, "alert_edit.html", user, ws=ws, p=p, a=a, **await _alert_ctx(user, pid, pipeline_id))


@router.post("/w/{pid}/alerts/{pipeline_id:int}")
async def edit_alert(request: Request, pid: str, pipeline_id: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    if not pl.is_alert(p):
        raise ApiError("Not an alert.")
    form = await request.form()
    steps = [{**{k: v for k, v in p["steps"][0].items() if k in ("name", "timeout")}, **_alert_step(form, pid)}]
    await alerts.check(pid, steps, pipeline_id)
    pl.update(pid, pipeline_id, str(form.get("name", "")).strip() or p["name"], steps, str(form.get("schedule", "")).strip(), user=user)
    db.x("delete from alert_state where pipeline_id=?", pipeline_id)         # a changed condition starts afresh
    alerts.unclaim("alert", pipeline_id)
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)


@router.post("/w/{pid}/alerts/take")
async def take_alert(request: Request, pid: str, target: list[str] = Form(...), user: User = Depends(current_user)):
    """Somebody has it: a firing alert of the Alerts page (target "alert:12", "stream:3", "quality:7"; an incident "incident:5"; several
    for tables that are late together). The workspace's writers and, for a table's checks, its owner and steward."""
    await _workspace(user, pid)
    back = "/alerts"
    try:
        for t in target[:200]:
            await overview.take(user, pid, t)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, "It's yours." if len(target) == 1 else "They're yours.")


@router.post("/w/{pid}/alerts/test", response_class=HTMLResponse)
async def test_alert(request: Request, pid: str, lakehouse: str = Form(...), sql: str = Form(""),
                     user: User = Depends(current_user)):
    """Run the alert's condition once, as the person (nothing is sent)."""
    await _workspace(user, pid)
    if not sql.strip():
        return HTMLResponse('<p class="muted">Write a condition first.</p>')
    try:
        cols, rows = await svc.run_sql(user, sql.strip().rstrip(";"), catalog=lakehouse, limit=20)
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>')
    head = (f'<p class="notice">It would <b>fire now</b>: {len(rows)}{"+" if len(rows) == 20 else ""} row{"" if len(rows) == 1 else "s"} '
            'would go along in the notification.</p>' if rows else
            '<p class="notice">It would <b>not fire</b> now: the condition returns no rows.</p>')
    return HTMLResponse(head + tpl.get_template("_results.html").render(cols=cols, rows=rows))
