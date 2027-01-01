"""Signing in and out, the second factor, the reports list, guided tours, personal access tokens, health and the tools page."""
import urllib.parse
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import audit, auth, helplinks, tours, services as svc, tokens
from ..auth import User, current_user
from ..services import ApiError, Forbidden
from .common import _part, flash_redirect, page, tpl

router = APIRouter()


# ── auth ──
@router.get("/login")
async def login(request: Request):
    return auth.login_redirect(request)


@router.get("/callback")
async def callback(request: Request):
    return await auth.callback(request)


@router.get("/logout", response_class=HTMLResponse)
async def logout_page(then: str = "/"):
    """Signing out is a POST from Studio's own pages (the Guard checks its origin), so another site can't sign people out
    with a link or an image; a plain visit to /logout (an old bookmark) asks first."""
    import html
    return HTMLResponse('<!doctype html><title>Sign out</title><link rel="stylesheet" href="/static/style.css">'
                        '<main style="padding:2em"><form method="post" action="/logout">'
                        f'<input type="hidden" name="then" value="{html.escape(then)}">'
                        '<p>Sign out of Poldrix?</p><button type="submit">Sign out</button> <a href="/">Cancel</a></form></main>')


@router.post("/logout")
async def logout(request: Request, then: str = Form("/")):
    return auth.logout(request, then)


@router.get("/second-factor", response_class=HTMLResponse)
async def second_factor_page(request: Request, cancelled: str = "", user: User = Depends(auth.current_user_any)):
    """Choose a second factor: a passkey or an authenticator app (docs/onboarding.md)."""
    try:
        await auth.require_second_factor(user)
        return RedirectResponse("/", status_code=303)                # (has one already)
    except (auth.SecondFactorRequired, auth.SecondFactorUnknown):
        pass
    return tpl.TemplateResponse(request, "second_factor.html", {"user": user, "cancelled": bool(cancelled)})


@router.post("/second-factor/start")
async def second_factor_start(method: str = Form(...), user: User = Depends(auth.current_user_any)):
    if method not in auth.SETUP_ACTIONS:
        raise ApiError("Choose a passkey or an authenticator app.")
    what = "recovery codes" if method == "codes" else f"a second factor ({method})"
    audit.record(user.username, user.sub, "studio", f"Started setting up {what}")
    return auth.second_factor_redirect(method)


@router.get("/second-factor/recovery", response_class=HTMLResponse)
async def second_factor_recovery(request: Request, user: User = Depends(current_user)):
    """After a passkey or an authenticator app: the offer of recovery codes, the way back in when that's lost
    (docs/onboarding.md). Whoever has them already goes on."""
    have = await auth.credential_types(user.token)
    if have is None or auth.RECOVERY_CODES in have:
        return RedirectResponse("/", status_code=303)
    return tpl.TemplateResponse(request, "second_factor_recovery.html", {"user": user})


@router.get("/reports", response_class=HTMLResponse)
async def reports(request: Request, user: User = Depends(current_user)):
    return await page(request, "reports.html", user)


# ── guided tours ──
@router.get("/tours", response_class=HTMLResponse)
async def tours_page(request: Request, user: User = Depends(current_user)):
    runs = tours.runs_for(user.sub)
    have = {w["project-id"] for w in await svc.workspaces(user)}
    by_slug = {t.slug: t for t in tours.all_tours()}
    shown = [dict(r, tour=by_slug[r["slug"]]) for r in runs
             if r["slug"] in by_slug and r["pid"] in have and r["status"] != "removed"]
    from .. import jobs, showcases
    gallery = showcases.gallery()
    memory = await showcases.server_memory() if gallery else None
    job = request.query_params.get("job", "")
    job = jobs.get(int(job)) if job.isdigit() else None
    return await page(request, "tours.html", user, tours=list(by_slug.values()), runs=shown,
                      showcases=[dict(s, tight=showcases.tight(s, memory)) for s in gallery],
                      job=job if job and job["kind"] == "showcase" and job["who"] == user.username else None)


@router.post("/showcases/{slug}/import")
async def showcase_import(slug: str, user: User = Depends(current_user)):
    """A showcase into a fresh workspace of the person's own (showcases.py)."""
    from .. import showcases
    try:
        got = await showcases.start(user, slug)
    except ApiError as e:
        return flash_redirect("/tours", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Imported a showcase", got["pid"], detail={"showcase": slug})
    return RedirectResponse(f"/tours?job={got['job']}", status_code=303)


@router.post("/tours/{slug}/start")
async def tour_start(slug: str, user: User = Depends(current_user)):
    try:
        run = await tours.start(user, slug)
    except ApiError as e:
        return flash_redirect("/tours", str(e), "error")
    return RedirectResponse(f"/w/{run['pid']}", status_code=303)


def _tour_ctx(user, rid: int):
    run = tours.get_run(rid, user.sub)
    t = tours.tour(run["slug"])
    return t, tours.Ctx(user, run)


async def _tour_panel(request, user, rid: int, result: dict | None = None, auto_check: bool = True):
    t, ctx = _tour_ctx(user, rid)
    if not any(w["project-id"] == ctx.pid for w in await svc.workspaces(user)):
        tours.set_status(ctx.run, "removed")
        return HTMLResponse("")
    i = max(0, min(ctx.run["step"], len(t.steps) - 1))
    step = t.steps[i]
    if result is None and auto_check and step.check is not None:
        ok, detail = await tours.check(ctx, step)
        result = {"ok": ok, "detail": detail, "auto": True}
    if step.check is None and step.id not in ctx.run["done"]:
        tours.mark_done(ctx.run, step.id)          # a step to read: done once shown
    # after "Do this step for me" started long work (a notebook or pipeline run), keep checking
    polling = step.id in ctx.state.get("polling", [])
    running = polling and not (result and result.get("ok"))
    if polling and result and result.get("ok"):
        ctx.state["polling"] = [x for x in ctx.state["polling"] if x != step.id]
        ctx.save()
    return _part(request, "_tour_panel.html", help=helplinks.menu(user.kind), t=t, run=ctx.run, i=i, step=step,
                 body=ctx.fmt(step.body), where=tours.where(ctx, step), snippets=tours.snippets(ctx, step),
                 mcp=tours.mcp_calls(ctx, t, step),
                 result=result, running=running, done=set(ctx.run["done"]))


@router.get("/tours/run/{rid}/panel", response_class=HTMLResponse)
async def tour_panel(request: Request, rid: int, user: User = Depends(current_user)):
    return await _tour_panel(request, user, rid)


@router.post("/tours/run/{rid}/check", response_class=HTMLResponse)
async def tour_check(request: Request, rid: int, user: User = Depends(current_user)):
    return await _tour_panel(request, user, rid)


@router.post("/tours/run/{rid}/do", response_class=HTMLResponse)
async def tour_do(request: Request, rid: int, user: User = Depends(current_user)):
    t, ctx = _tour_ctx(user, rid)
    step = t.steps[max(0, min(ctx.run["step"], len(t.steps) - 1))]
    try:
        msg = await tours.do(ctx, step)
    except Exception as e:
        return await _tour_panel(request, user, rid, {"ok": False, "detail": tours._readable(e), "did": True})
    ok, detail = await tours.check(ctx, step)
    if not ok:                         # long work started: the panel keeps checking
        ctx.state.setdefault("polling", [])
        if step.id not in ctx.state["polling"]:
            ctx.state["polling"].append(step.id)
        ctx.save()
    return await _tour_panel(request, user, rid, {"ok": ok, "detail": detail, "did": msg})


@router.post("/tours/run/{rid}/step", response_class=HTMLResponse)
async def tour_step(request: Request, rid: int, step: int = Form(...), user: User = Depends(current_user)):
    t, ctx = _tour_ctx(user, rid)
    step = max(0, min(step, len(t.steps) - 1))
    tours.set_step(ctx.run, step)
    target = tours.where(ctx, t.steps[step])
    cur = urllib.parse.urlparse(request.headers.get("hx-current-url", ""))
    tgt = urllib.parse.urlparse(target)
    if target and (urllib.parse.unquote(tgt.path), tgt.query) != (urllib.parse.unquote(cur.path), cur.query):
        return HTMLResponse("", headers={"HX-Redirect": target})
    return await _tour_panel(request, user, rid)


@router.post("/tours/run/{rid}/panel", response_class=HTMLResponse)
async def tour_panel_state(request: Request, rid: int, state: str = Form("open"), user: User = Depends(current_user)):
    run = tours.get_run(rid, user.sub)
    tours.set_panel(run, "min" if state == "min" else "open")
    return await _tour_panel(request, user, rid, auto_check=False)


@router.post("/tours/run/{rid}/exit")
async def tour_exit(rid: int, finished: str = Form(""), user: User = Depends(current_user)):
    run = tours.get_run(rid, user.sub)
    tours.set_status(run, "finished" if finished else "paused")
    return HTMLResponse("", headers={"HX-Redirect": "/tours"})


@router.post("/tours/run/{rid}/resume")
async def tour_resume(rid: int, user: User = Depends(current_user)):
    t, ctx = _tour_ctx(user, rid)
    tours.resume(ctx.run, user.sub)
    target = tours.where(ctx, t.steps[min(ctx.run["step"], len(t.steps) - 1)]) or f"/w/{ctx.pid}"
    return RedirectResponse(target, status_code=303)


# ── personal access tokens (MCP server, scripts) ──
@router.get("/tokens", response_class=HTMLResponse)
async def tokens_page(request: Request, created: str = "", error: str = "", user: User = Depends(current_user)):
    new = tokens.reveal_once(created, user.sub) if created else None
    return await page(request, "tokens.html", user, tokens=tokens.list_for(user.sub), new=new, error=error,
                      lifetimes=list(tokens.LIFETIMES))


@router.post("/tokens")
async def token_new(request: Request, label: str = Form(...), days: str = Form("90"),
                    user: User = Depends(current_user)):
    auth.require_recent_auth(user, auth.TOKEN_SIGN_IN_AGE)      # (a long-lived credential: a sign-in within a day)
    return auth.token_redirect(request, label.strip() or "token", int(days) if days in tokens.LIFETIMES else 90, sid=user.sid)


@router.post("/tokens/{tid}/revoke")
async def token_revoke(tid: str, user: User = Depends(current_user)):
    await tokens.revoke(tid, user.sub)
    return RedirectResponse("/tokens", status_code=303)


@router.get("/healthz")
async def healthz():
    return {"ok": True}


# ── workspaces ──
@router.get("/help/report", response_class=HTMLResponse)
async def help_report(request: Request, user: User = Depends(current_user)):
    """Help & feedback > Report a problem: what to paste, shown before anything leaves (helplinks.report)."""
    from .. import helplinks, status as platform_status
    if not helplinks.menu(user.kind)["report"]:
        raise Forbidden("Links to Poldrix's GitHub are off for you on this platform. Ask a platform admin for help.")
    live = await platform_status.live() if user.kind == "admin" else {}
    asked = request.query_params.get("from", "")
    return await page(request, "help_report.html", user, repo=helplinks.REPO,
                      details=helplinks.report(user.kind, live.get("host"), live.get("groups"), helplinks.route(asked) if asked else ""))


@router.get("/tools", response_class=HTMLResponse)
async def tools_page(request: Request, user: User = Depends(current_user)):
    return await page(request, "tools.html", user)
