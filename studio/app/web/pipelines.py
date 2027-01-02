"""Pipelines (each run a container of its own, run as the workspace identity)."""
import asyncio
import json
import re
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response, StreamingResponse
from html import escape
from urllib.parse import quote
from .. import (
    aiconfig, copyjobs, datagov, db, audit, mailer, pipelineuses, subs, triggers, connections as cn, approvals, pipelinegrants,
    launcher, nbstore, pipelines as pl, recycle, runoutput, schedules, runs as rq, semantic, services as svc, shownames, sparkadvice, streamjobs, udf)
from ..aside import aside
from ..auth import User, current_user
from ..services import ApiError
from .governance import _member_of
from .common import _file_new, _granted_to, _streams, _workspace, _writer, flash_redirect, page, tpl

router = APIRouter()


# ── pipelines (run as the workspace identity) ──
@router.post("/w/{pid}/pipelines/enable")
async def enable_pipelines(pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    await pl.enable(user, pid, ws["project-name"])
    return RedirectResponse(f"/w/{pid}", status_code=303)


def _dataflow_list(pid) -> list[dict]:
    """The workspace's dataflows, for Dataflow steps (only those that have their pipeline)."""
    from .. import dataflows
    return [{"id": d["id"], "name": d["name"]} for d in dataflows.list_for(pid) if d.get("pipeline_id")]


async def _editor(request, user, pid, p=None):
    ws = await _writer(user, pid)
    files = await nbstore.list_files(pid)
    notebooks = [f["name"] for f in files if f["name"].endswith(".ipynb")]
    scripts = [f["name"] for f in files if f["name"].endswith(".py")]
    endpoints = [lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh["sql_endpoint"]]
    environments = [f["name"][4:-4] for f in files if re.fullmatch(r"env-[a-z][a-z0-9-]*\.txt", f["name"])]
    return await page(request, "pipeline_edit.html", user, ws=ws, p=p, environments=environments, notebooks=notebooks, endpoints=endpoints,
                      scripts=scripts,
                      others=[{"id": x["id"], "name": x["name"], "parameters": x["settings"]["parameters"],
                               "runnable": not any(s["kind"] in ("alert", "report") for s in x["steps"])} for x in pl.list_for(pid) if not p or x["id"] != p["id"]]
                      + [{"id": g["ref"], "name": f"{g['pipeline']} ({g['workspace']})", "parameters": [{"name": n, "default": ""} for n in g["parameters"]],
                          "runnable": True, "other": g["workspace"]} for g in await _granted_to(pid)],
                      functions=[{"item": x["name"], "id": x["id"], "functions": x["functions"]} for x in udf.list_for(pid)], mail=mailer.enabled(), streams=await _streams(pid),
                      new_settings={"parameters": [], "notify": pl.failure_mail(user), "schedules": [], "triggers": [], "overlap": "skip"},
                      memory={"default": launcher.MEMORY / 2**30, "max": pl.memory_top()},
                      dataflow_list=_dataflow_list(pid),
                      model_list=[{"id": m["id"], "name": m["name"], "published": f"{m['lakehouse']}.{m['schema_name']}" if m.get("lakehouse") and m.get("schema_name") else ""}
                                  for m in semantic.list_for(pid)],
                      conn_list=[{"name": c["name"], "kind": c["kind"], "host": c["host"], "port": c["port"],
                                  "database": c["database"] if c["kind"] == "rest" else "", "plain": cn.is_plain(c),
                                  **({"shared_by": c["shared_by_name"]} if c.get("shared_by") else {})}
                                 for c in await cn.owner_names(cn.usable(pid))])


@router.get("/w/{pid}/pipelines/new", response_class=HTMLResponse)
async def new_pipeline_form(request: Request, pid: str, user: User = Depends(current_user)):
    return await _editor(request, user, pid)


@router.get("/w/{pid}/pipelines/{pipeline_id}/edit", response_class=HTMLResponse)
async def edit_pipeline_form(request: Request, pid: str, pipeline_id: int, user: User = Depends(current_user)):
    p = pl.get(pid, pipeline_id)
    if copyjobs.is_copy_job(p):
        return RedirectResponse(f"/w/{pid}/copyjobs/{pipeline_id}/edit", status_code=303)
    if pl.is_spark_job(p):
        return RedirectResponse(f"/w/{pid}/sparkjobs/{pipeline_id}/edit", status_code=303)
    return await _editor(request, user, pid, p)


STEP_KEYS = pl.STEP_KEYS


@router.post("/w/{pid}/pipelines/save")
async def save_pipeline(request: Request, pid: str, id: int = 0, user: User = Depends(current_user)):
    """The canvas editor's save (JSON in, JSON out, so a validation error doesn't lose the edit)."""
    from fastapi.responses import JSONResponse
    if not request.headers.get("content-type", "").startswith("application/json"):
        return JSONResponse({"error": "JSON expected"}, status_code=415)     # (no cross-site form posts)
    try:
        await _writer(user, pid)
        body = await request.json()
        steps = [{k: (str(v) if not isinstance(v, (list, dict)) else json.dumps(v)).strip() for k, v in s.items() if k in STEP_KEYS and v not in (None, "")}
                 for s in body.get("steps", []) if isinstance(s, dict)]
        for s in steps:
            if s.get("sql"):
                s["sql"] = s["sql"].rstrip(";")
        if any(s.get("kind") == "report" for s in steps) or (id and subs.is_sub(pl.get(pid, id))):
            return JSONResponse({"error": "Report subscriptions are made and changed on the report's page."}, status_code=400)
        name = str(body.get("name", "")).strip()
        if not name:
            return JSONResponse({"error": "Give the pipeline a name (click the Trigger box).", "step": 0}, status_code=400)
        schedule = str(body.get("schedule", "")).strip()
        settings = body.get("settings") if isinstance(body.get("settings"), dict) else None
        try:
            await mailer.check_pipeline(pid, steps, settings)
        except ApiError as e:
            return JSONResponse({"error": str(e), "step": 0}, status_code=400)
        await pl.check_files(pid, steps)
        if not body.get("same_name") and (other := pl.same_name(pid, name, id or None)):
            return JSONResponse({"error": f"There's a pipeline called {other['name']} already: two of one name are hard to tell apart (Monitor, alerts).",
                                 "same_name": True, "step": 0}, status_code=409)
        if id and not body.get("breaks_ok"):
            if broken := await pipelineuses.breaks(user, pid, pl.get(pid, id), steps, settings, _member_of):
                return JSONResponse({"error": " ".join(broken), "breaks": broken}, status_code=409)
        if id:
            pl.update(pid, id, name, steps, schedule, settings, user=user)
            pipeline_id = id
            await pipelinegrants.renew(user, pid, id)          # (an admin's save: other workspaces may start it as it is now)
        else:
            pipeline_id = pl.create(pid, name, steps, schedule, user, settings)
            _file_new(request, pid, f"pipeline:{pipeline_id}")
        await triggers.baseline(pid, pipeline_id)
    except ApiError as e:
        return JSONResponse({"error": str(e), **({"step": e.step} if isinstance(e, pl.StepError) else {})}, status_code=400)
    return {"url": f"/w/{pid}/pipelines/{pipeline_id}"}


@router.get("/w/{pid}/pipelines/{pipeline_id:int}/uses", response_class=HTMLResponse)
async def pipeline_uses(request: Request, pid: str, pipeline_id: int, late: bool = False, line: bool = False, user: User = Depends(current_user)):
    """What starts a pipeline, what it writes and who reads that (htmx, on its page and its editor). late: its last run failed,
    so the page's failure box gets a line with how many tables that is. line: folded to one line (the editor)."""
    await _workspace(user, pid)
    u = await pipelineuses.of(user, pid, pl.get(pid, pipeline_id), await _member_of(user))
    return tpl.TemplateResponse(request, "_pipeline_uses.html", {"u": u, "kinds": pipelineuses.KINDS, "late": late, "line": line})


@router.post("/w/{pid}/pipelines")
async def new_pipeline(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    form = await request.form()
    f = {k: form.getlist(k) for k in ("kind", "notebook", "lakehouse", "sql", "script", "source_url",
                                      "target", "mode", "connection")}
    steps = []
    for i, kind in enumerate(f["kind"]):
        g = lambda k: (f[k][i] if i < len(f[k]) else "").strip()   # noqa: E731
        if kind == "notebook":
            steps.append({"kind": "notebook", "notebook": g("notebook")})
        elif kind == "sql" and g("sql"):
            steps.append({"kind": "sql", "lakehouse": g("lakehouse"), "sql": g("sql").rstrip(";")})
        elif kind == "script":
            steps.append({"kind": "script", "script": g("script")})
        elif kind == "copy" and g("connection"):
            steps.append({"kind": "copy", "connection": g("connection"), "lakehouse": g("lakehouse"),
                          "sql": g("sql").rstrip(";"), "target": g("target"), "mode": g("mode") or "overwrite"})
        elif kind == "copy":
            steps.append({"kind": "copy", "lakehouse": g("lakehouse"), "source_url": g("source_url"),
                          "target": g("target"), "mode": g("mode") or "overwrite"})
    pipeline_id = pl.create(pid, str(form.get("name", "")).strip() or "pipeline", steps,
                            str(form.get("schedule", "")).strip(), user)
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)


@router.get("/w/{pid}/pipelines/{pipeline_id}", response_class=HTMLResponse)
async def pipeline_page(request: Request, pid: str, pipeline_id: int,
                        user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    p = await pl.mark_missing(pid, pl.get(pid, pipeline_id))
    _, can_write = await nbstore.access(user, pid)
    runs = await pl.runs(pipeline_id)
    copy_tables, last = None, None
    if copyjobs.is_copy_job(p):                  # each table as the last run left it
        used = p["steps"]
        if runs:
            used = pl.run_steps(runs[0]["id"]) or p["steps"]          # (the steps that run had: tables added since don't shift)
            try:
                last = await asyncio.wait_for(_run_state(pid, pipeline_id, runs[0]["id"], steps=used, full=can_write), 8)
            except Exception:                    # noqa: BLE001 — slow: the tables without results
                last = None
        copy_tables = {"run": runs[0] if runs and last else None, "tables": copyjobs.table_states(p["settings"]["copy_job"], used, last["states"] if last else None)}
    marks = [{"status": {"SUCCESS": "success", "FAILURE": "failed", "STARTED": "running"}.get(r["status"], str(r["status"]).lower()), "start": r["start"]} for r in runs]
    stream = {**streamjobs.status(p["id"]), "cfg": pl.streaming_of(p)} if pl.streaming_of(p) else None
    stops = pl.stopped_at([r["id"] for r in runs if r["status"] == "FAILURE"])
    grants = await _grant_box(user, pid, p)
    names = await shownames.of([r["by"] for r in runs if r["trigger"] in BY_PERSON] + [g["by"] for g in (grants or {}).get("grants", [])],
                               {pid: ws["project-name"]})
    return await page(request, "pipeline.html", user, ws=ws, p=p, runs=runs, handled=pl.handled([r["id"] for r in runs if r["status"] == "SUCCESS"]),
                can_write=can_write, enabled=pl.identity(pid) is not None, copy_tables=copy_tables, modes=copyjobs.MODES, grants=grants,
                stream=stream, marks=marks, moved_words=pl.moved_words, stops=stops, names=names, by_person=BY_PERSON,
                failure=await _failure(pid, p, runs[0]["id"], stops.get(runs[0]["id"]), last, can_write) if runs and runs[0]["status"] == "FAILURE" and not stream else None)


BY_PERSON = ("manual", "livy", "approval")               # (these runs' "by" is somebody's sign-in name)


async def _failure(pid: str, p: dict, run_id: str, at: dict | None, state: dict | None, can_write: bool) -> dict:
    """Why the pipeline's last run failed, for its page: {n, title: the step it stopped at (None when it got to none), here: that step's
    number in the pipeline as it is now, why (pipelines.error_parts) or text, others: how the rest ended, resume, items}."""
    steps = pl.run_steps(run_id) or p["steps"]
    if state is None:
        try:
            state = await asyncio.wait_for(_run_state(pid, p["id"], run_id, steps=steps, full=can_write), 8)
        except Exception:                                # noqa: BLE001 (slow: the page without the reason, as the run's page has it)
            state = None
    out = {"n": at["n"] if at else None, "title": at["title"] if at else "", "more": at["more"] if at else 0, "here": None, "why": None, "text": "", "others": "",
           "resume": can_write and bool(pl.resumable([run_id])), "items": bool(state and state["failed_items"])}
    states = state["states"] if state else []
    if at:
        out["here"] = next((i for i, s in enumerate(p["steps"], start=1) if pl.step_name(s, i) == at["name"]), None)
        if len(states) >= at["n"]:
            out["why"] = states[at["n"] - 1].get("why") if can_write else None
            out["others"] = pl.others_ended(steps, states, at["name"])
    elif can_write:
        out["why"] = next((s["why"] for s in states if s.get("why")), None)
    if not out["why"]:                                   # (a viewer, or its log is gone: the run's own first line, when that says more than which step)
        text = pl.error_summary(run_id)
        out["text"] = "" if text.startswith("failed: ") else text
    return out


@router.get("/w/{pid}/pipelines/{pipeline_id:int}/series", response_class=HTMLResponse)
async def pipeline_series(request: Request, pid: str, pipeline_id: int, user: User = Depends(current_user)):
    """Run series: the pipeline's runs over time, how long each took, what its Spark work read and wrote, and the unusual ones."""
    ws = await _workspace(user, pid)
    p = pl.get(pid, pipeline_id)
    try:
        runs = await pl.runs(pipeline_id, limit=60)
    except Exception:                                # noqa: BLE001 — (an empty series)
        runs = []
    return await page(request, "pipeline_series.html", user, ws=ws, p=p, s=sparkadvice.series(runs))


@router.post("/w/{pid}/sparkjobs/{pipeline_id:int}/start")
async def streaming_start(pid: str, pipeline_id: int, user: User = Depends(current_user)):
    """A streaming job: start it and keep it running (streamjobs.py)."""
    await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    try:
        await streamjobs.start(user, pid, p)
    except ApiError as e:
        audit.failed(str(e))
        return flash_redirect(f"/w/{pid}/pipelines/{pipeline_id}", str(e), "error")
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)


@router.post("/w/{pid}/sparkjobs/{pipeline_id:int}/stop")
async def streaming_stop(pid: str, pipeline_id: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    await streamjobs.stop(pid, pl.get(pid, pipeline_id))
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)


async def _grant_box(user, pid: str, p: dict) -> dict | None:
    """"Other workspaces that may start it" (pipelinegrants.py): who may, and, for the workspace's admins, where it can go."""
    if any(s["kind"] in ("alert", "report") for s in p["steps"]):
        return None
    await datagov.workspace_names()
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    have = [{**g, "name": names.get(g["from_pid"]) or pipelinegrants.ws_name(g["from_pid"]), "changed": pipelinegrants.changed(g, p)}
            for g in pipelinegrants.of_pipeline(p["id"])]
    try:
        await svc.require(user, pid, "read_grants", "let other workspaces start pipelines")
        admin = True
    except ApiError:
        admin = False
    if not have and not admin:
        return None
    taken = {g["from_pid"] for g in have} | {pid}
    return {"grants": have, "admin": admin, "others": sorted(((w, n) for w, n in names.items() if w not in taken), key=lambda x: x[1].lower()) if admin else []}


@router.post("/w/{pid}/pipelines/{pipeline_id}/grants")
async def grant_pipeline(pid: str, pipeline_id: int, to: str = Form(...), user: User = Depends(current_user)):
    back = f"/w/{pid}/pipelines/{pipeline_id}#grants"
    try:
        r = await pipelinegrants.grant(user, pid, pipeline_id, to)
    except ApiError as e:
        audit.failed(str(e))
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"{r['with']} may start {r['pipeline']} now: its run runs here, as this workspace's identity.")


@router.post("/w/{pid}/pipelines/{pipeline_id}/grants/{gid}/stop")
async def revoke_pipeline_grant(pid: str, pipeline_id: int, gid: int, user: User = Depends(current_user)):
    back = f"/w/{pid}/pipelines/{pipeline_id}#grants"
    try:
        await pipelinegrants.revoke(user, pid, gid)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, "That workspace can't start it any more.")


@router.post("/w/{pid}/pipelines/notify-test", response_class=HTMLResponse)
async def pipeline_notify_test(pid: str, url: str = Form(...), name: str = Form("pipeline"), id: int = Form(0),
                               user: User = Depends(current_user)):
    """The editor's "Send a test" for the run notification webhook."""
    from .. import notify
    await _writer(user, pid)
    try:
        return HTMLResponse(f'<small class="ok">{escape(await notify.test(url.strip(), name, pid, id))}</small>')
    except Exception as e:                     # noqa: BLE001 — shown to the person
        return HTMLResponse(f'<small class="error">Couldn\'t send: {escape(str(e)[:300])}</small>')


@router.post("/w/{pid}/pipelines/{pipeline_id}/schedules/{n}/switch")
async def switch_schedule(pid: str, pipeline_id: int, n: int, state: str = Form(...), back: str = Form(""),
                          user: User = Depends(current_user)):
    """A schedule's On/Off switch (on the pipeline's page and in the editors that set one schedule)."""
    await _writer(user, pid)
    page_of = f"/w/{pid}/pipelines/{pipeline_id}"
    back = back if back.startswith(f"/w/{pid}/") and "//" not in back and "\\" not in back else page_of + "#schedules"
    try:
        e = pl.switch_schedule(pid, pipeline_id, n, state == "on")
    except ApiError as ex:
        audit.failed(str(ex))
        return flash_redirect(back, str(ex), "error")
    words = schedules.describe_entry({**e, "on": True})
    return flash_redirect(back, f"Schedule on: {words}." if state == "on" else
                          f"Schedule off: {words}. It keeps its settings; switched on again, it runs from then on.")


@router.post("/w/{pid}/pipelines/{pipeline_id}/run")
async def run_pipeline(request: Request, pid: str, pipeline_id: int, user: User = Depends(current_user)):
    """Run now; with the form's p.<name> fields, those values for the pipeline's parameters."""
    await _writer(user, pid)
    form = await request.form()
    values = {k[2:]: str(v) for k, v in form.items() if k.startswith("p.")}
    run_id = await pl.launch(pl.get(pid, pipeline_id), user, values or None)
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}", status_code=303)


@router.post("/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}/cancel")
async def cancel_run(pid: str, pipeline_id: int, run_id: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    await _run_of(pid, pipeline_id, run_id)
    await pl.cancel(run_id)
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}", status_code=303)


@router.post("/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}/explain")
async def explain_run(pid: str, pipeline_id: int, run_id: str, user: User = Depends(current_user)):
    """Why a run failed, by the platform's AI model (whyfailed.py), streamed."""
    from .. import whyfailed
    await _workspace(user, pid)
    p = pl.get(pid, pipeline_id)
    await _run_of(pid, pipeline_id, run_id)
    if not aiconfig.allowed(user) or not await pl.sees_outputs(user, pid):      # (the model reads the run's log and outputs)
        return Response(status_code=403)
    return StreamingResponse(whyfailed.explain(user, pid, p, run_id), media_type="application/x-ndjson",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.post("/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}/resume")
async def resume_run(pid: str, pipeline_id: int, run_id: str, user: User = Depends(current_user)):
    """Rerun from the failed step: the steps that finished are kept, with their outputs."""
    await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    await _run_of(pid, pipeline_id, run_id)
    try:
        new = await pl.rerun_failed(p, run_id, user)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}", str(e), "error")
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}/runs/{new}", status_code=303)


@router.post("/w/{pid}/pipelines/{pipeline_id}/delete")
async def delete_pipeline(pid: str, pipeline_id: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    await recycle.pipeline(pid, pipeline_id, user)
    return RedirectResponse(f"/w/{pid}", status_code=303)


async def _run_of(pid, pipeline_id, run_id):
    if not await pl.run_belongs(run_id, pid, pipeline_id):
        raise ApiError("Run not found.")


@router.get("/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}", response_class=HTMLResponse)
async def run_page(request: Request, pid: str, pipeline_id: int, run_id: str,
                   user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    p = await pl.mark_missing(pid, pl.get(pid, pipeline_id))
    await _run_of(pid, pipeline_id, run_id)
    _, can_write = await nbstore.access(user, pid)
    ctx = {"ws": ws, "p": p, "run_id": run_id, "can_write": can_write, "can_resume": bool(pl.resumable([run_id])),
           "ai_model": aiconfig.describe(aiconfig.model_for("whyfailed")) if aiconfig.allowed(user) and can_write else "",
           **await _run_state(pid, pipeline_id, run_id, full=can_write)}      # (its log and outputs: pl.sees_outputs)
    if request.headers.get("hx-request"):
        return tpl.TemplateResponse(request, "_run_state.html", ctx)
    ctx["approvals"] = [{**a, "why_not": await approvals.may_answer(user, a)} for a in approvals.for_run(run_id)]
    return await page(request, "run.html", user, **ctx)


@router.post("/w/{pid}/approvals/{aid}")
async def answer_approval(pid: str, aid: int, answer: str = Form(...), comment: str = Form(""), user: User = Depends(current_user)):
    """Approve or reject what a run's Approval step asks (approvals.py): the run goes on, or stops there."""
    await _workspace(user, pid)
    a = approvals.get(aid)
    if not a or a["project_id"] != pid:
        raise ApiError("There's no such approval.")
    back = f"/w/{pid}/pipelines/{a['pipeline_id']}/runs/{a['run_id']}"
    try:
        done = await approvals.answer(user, pid, aid, answer == "approve", comment)
    except ApiError as e:
        return flash_redirect(f"{back}#approval-{aid}", str(e), "error")
    went_on = approvals.continued_run(aid) if done.get("paused") else None
    if went_on:                     # (it had paused: the run that goes on now)
        return RedirectResponse(f"/w/{pid}/pipelines/{a['pipeline_id']}/runs/{went_on}", status_code=303)
    return RedirectResponse(f"{back}#approval-{aid}", status_code=303)


async def _run_state(pid, pipeline_id, run_id, steps=None, full: bool = True):
    """A run as its page shows it. Not `full` (a viewer or reader, pl.sees_outputs): its status, times, step states and an
    error summary, without its log, outputs, parameter values, For each values or Spark advice."""
    info, events = await pl.run_info(run_id), await pl.run_events(run_id)
    status = info["status"]
    if status == "FAILURE":                                   # (ended to wait for an answer: it waits, or went on)
        status = approvals.paused_runs([run_id]).get(run_id, status)
    outputs = await pl.outputs(pid, pipeline_id, run_id)
    steps = steps if steps is not None else pl.get(pid, pipeline_id)["steps"]
    states = pl.step_states(steps, status, events, outputs)
    for s in states:
        s["why"] = pl.error_parts(s)
    steps_done = {"n": sum(s["state"] in ("success", "skipped", "failed") for s in states), "of": len(states)}
    waits = rq.why_waiting().get(run_id, "") if status == "QUEUED" else ""
    if not full:
        return {"status": status, "steps_done": steps_done, "waits": waits, "info": {**info, "params": {}}, "handled": pl.handled([run_id]).get(run_id, 0), "events": [], "outputs": [],
                "went_on": approvals.went_on(run_id) if status == "CONTINUED" else None, "failed_items": {},
                "states": pl.bare_states(states), "setup": [], "advice": None, "hidden": pl.OUTPUTS_HIDDEN,
                "summary": pl.error_summary(run_id) if status in ("FAILURE", "CANCELED") else ""}
    moved = pl.moved(steps, events) or rq.moved(rq.get(run_id) or {})
    return {"status": status, "steps_done": steps_done, "waits": waits, "info": info, "moved": moved, "moved_words": pl.moved_words(moved) if moved else None, "handled": pl.handled([run_id]).get(run_id, 0), "events": events, "outputs": outputs,
            "went_on": approvals.went_on(run_id) if status == "CONTINUED" else None,
            "failed_items": pl.failed_items(run_id) if status in ("FAILURE", "CANCELED") else {},
            "states": states, "setup": pl.setup_lines(events, len(steps)),
            "advice": sparkadvice.for_run(run_id)}


@router.get("/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}/outputs/{name}", response_class=HTMLResponse)
async def run_output(pid: str, pipeline_id: int, run_id: str, name: str, code: bool = False,
                     user: User = Depends(current_user)):
    """A run's executed notebook: its results, with its code on request (runoutput.py)."""
    await _workspace(user, pid)
    pl.get(pid, pipeline_id)
    await _run_of(pid, pipeline_id, run_id)
    if not await pl.sees_outputs(user, pid):
        return HTMLResponse(f"<p>{escape(pl.OUTPUTS_HIDDEN)}</p>", status_code=403)
    raw = await pl.read_output(pid, pipeline_id, run_id, name)
    start = (await pl.run_info(run_id)).get("start")
    title = re.sub(r"^\d+-", "", name).removesuffix(".ipynb")                  # (<step>-<notebook>.ipynb, in a For each "<notebook> (item 2)")
    files = {x["name"] for x in await nbstore.list_files(pid)}
    file = next((f for f in (title + ".ipynb", re.sub(r" \([^()]*\)$", "", title) + ".ipynb") if f in files), "")
    run = f"/w/{pid}/pipelines/{pipeline_id}/runs/{run_id}"
    body = await aside(runoutput.render, raw, name=title, run_id=run_id, started=tpl.env.filters["ts"](start) if start else "", back=run,
                                   here=f"{run}/outputs/{quote(name)}", notebook=f"/w/{pid}/nb/{quote(file)}" if file else "", with_code=code,
                                   theme=(db.q("select theme from prefs where sub=?", user.sub) or [{"theme": ""}])[0]["theme"])
    # rendered user content: no scripts, no same-origin access
    return HTMLResponse(body, headers={"Content-Security-Policy": "sandbox; default-src 'none'; "
                                       "style-src 'unsafe-inline'; img-src data:; font-src data:"})
