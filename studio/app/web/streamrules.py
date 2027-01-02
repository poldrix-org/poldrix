"""Streaming alerts (streamrules.py)."""
import json
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from html import escape
from .. import alerts, nbstore, streamrules
from ..auth import User, current_user
from ..services import ApiError
from .common import _action_pipeline, _alert_ctx, _file_new, _part, _streams, _workspace, _writer, page, tpl

router = APIRouter()


# ── streaming alerts (streamrules.py) ──
async def _rule_page(request, user, pid, x, stream=""):
    ws = await _workspace(user, pid)
    can_write = (await nbstore.access(user, pid))[1]
    d = x["definition"] if x else {"kind": "change", "conditions": [], "key": "", "actions": []}
    acts = {a["kind"]: a for a in d["actions"]}
    lines = lambda a: "\n".join(f"{k} = {v if isinstance(v, str) else json.dumps(v)}" for k, v in (a.get("parameters") or {}).items())   # noqa: E731
    a = {"email": acts.get("email", {}).get("to", ""), "pipeline": _action_pipeline(acts.get("pipeline", {})), "pipeline_params": lines(acts.get("pipeline", {})),
         "notebook": acts.get("notebook", {}).get("notebook"), "notebook_params": lines(acts.get("notebook", {}))}
    ctx = await _alert_ctx(user, pid) if can_write else {"mail": False, "pipelines": [], "notebooks": []}
    return await page(request, "streamrule.html", user, ws=ws, x=x, d0=d, text=streamrules.describe(d) if x else "", can_write=can_write, streams=await _streams(pid) if can_write else [], stream=stream,
                      kinds=streamrules.KINDS, ops=streamrules.OPS, fns=streamrules.FNS, a=a, **{k: v for k, v in ctx.items() if k != "endpoints"})


async def _rule_form(request) -> tuple[str, str, dict]:
    f = await request.form()
    g = lambda k: str(f.get(k) or "").strip()                              # noqa: E731
    acts = []
    if g("email"):
        acts.append({"kind": "email", "to": g("email")})
    if g("pipeline"):
        acts.append({"kind": "pipeline", "pipeline": g("pipeline"), "parameters": alerts.parameters(g("pipeline_params"), request.path_params["pid"])})
    if g("notebook"):
        acts.append({"kind": "notebook", "notebook": g("notebook"), "parameters": alerts.parameters(g("notebook_params"), request.path_params["pid"])})
    conds = [{"field": str(a), "op": str(b), "value": str(c)} for a, b, c in zip(f.getlist("c_field"), f.getlist("c_op"), f.getlist("c_value")) if str(a).strip()]
    return g("name"), g("stream"), {"conditions": conds, "actions": acts, **{k: g(k) for k in ("kind", "key", "seconds", "fn", "field", "op", "value", "cooldown", "per_hour", "webhook")}}


@router.get("/w/{pid}/rules/new", response_class=HTMLResponse)
async def new_rule(request: Request, pid: str, stream: str = "", user: User = Depends(current_user)):
    await _writer(user, pid)
    if not await _streams(pid):
        raise ApiError("There's no eventstream in this workspace yet: make one first (+ New item → Eventstream).")
    return await _rule_page(request, user, pid, None, stream)


@router.post("/w/{pid}/rules/test", response_class=HTMLResponse)
async def test_rule(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    _, stream, d = await _rule_form(request)
    if not d["actions"] and not d["webhook"]:
        d["webhook"] = "https://example.invalid"                            # (trying it out needs no action)
    r = await streamrules.test(pid, stream, d)
    many = "" if len(r["fired"]) <= 10 else ", the last 10:"
    return HTMLResponse(f'<p class="notice">{r["events"]:,} events, {r["met"]:,} meet the conditions, {r["keys"]:,} key{"s" if r["keys"] != 1 else ""}. It would have fired <b>{len(r["fired"]):,}</b> times{many}</p>' + "".join(
        f'<div><small>{escape(str(tpl.env.filters["ts"](x["at"])))} {escape(x["key"])} {escape(x["what"])} <code>{escape(json.dumps(x["event"])[:160])}</code></small></div>' for x in r["fired"][-10:]))


@router.post("/w/{pid}/rules")
@router.post("/w/{pid}/rules/{rid:int}")
async def save_rule(request: Request, pid: str, rid: int = 0, user: User = Depends(current_user)):
    await _writer(user, pid)
    name, stream, d = await _rule_form(request)
    on = streamrules.get(pid, rid)["enabled"] if rid else True
    n = await streamrules.save(user, pid, rid or None, name, stream, d, bool(on))
    if not rid:
        _file_new(request, pid, f"streamrule:{n}")
    return RedirectResponse(f"/w/{pid}/rules/{n}", status_code=303)


@router.get("/w/{pid}/rules/{rid}", response_class=HTMLResponse)
async def rule_page(request: Request, pid: str, rid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _rule_page(request, user, pid, streamrules.get(pid, rid))


@router.get("/w/{pid}/rules/{rid}/events", response_class=HTMLResponse)
async def rule_events(request: Request, pid: str, rid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    x = streamrules.get(pid, rid)
    can_write, evs = (await nbstore.access(user, pid))[1], streamrules.with_runs(pid, streamrules.events(rid))
    return _part(request, "_streamrule_events.html", user, pid=pid, x=x, can_write=can_write, tally=streamrules.tally(rid, evs),
                 events=[{**e, "failed": streamrules.failed(e), "shown": streamrules.shown(x["definition"], e) if can_write else {"key": streamrules.said(e["key"])}} for e in evs])     # (an event's values: for writers)


@router.post("/w/{pid}/rules/{rid}/switch")
async def switch_rule(pid: str, rid: int, on: int = Form(...), back: str = Form(""), user: User = Depends(current_user)):
    await _writer(user, pid)
    streamrules.switch(pid, rid, bool(on))
    return RedirectResponse("/alerts" if back == "/alerts" else f"/w/{pid}/rules/{rid}", status_code=303)
