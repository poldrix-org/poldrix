"""Apps (apps.py; the builder: chat (appai.py), code, a live preview of the draft, publish)."""
import asyncio
import json
import re
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from .. import agents, aiconfig, apps, audit, dataline, db, nbstore
from ..auth import User, current_user
from .. import writeback
from ..services import ApiError
from .common import _part, _file_new, _json_error, _workspace, _writer, flash_redirect, page
from .governance import _member_of

router = APIRouter()


# ── apps (apps.py; the builder: chat (appai.py), code, a live preview of the draft, publish) ──
async def _app_page(request, user, pid, x, edit: bool = False):
    ws = await _workspace(user, pid)
    if x is None:
        return await page(request, "app_new.html", user, ws=ws, ai_on=aiconfig.allowed(user) and aiconfig.default_model() is not None)
    if edit and (await nbstore.access(user, pid))[1]:
        from .. import appai
        try:                                               # (for starting suggestions: the workspace's tables, as the person)
            tables = sorted(await asyncio.wait_for(appai.tables(user, pid), 8), key=lambda t: t.count("."))[:6] if not x["code"] else []
        except Exception:                                  # noqa: BLE001
            tables = []
        return await page(request, "app_ide.html", user, ws=ws, x=x, host=apps.host_of(pid, x["id"]), chat=apps.chat_of(pid, x["id"]), tables=tables,
                          versions=apps.versions(pid, x["id"]), ai_on=aiconfig.allowed(user) and aiconfig.default_model() is not None,
                          ai_model=aiconfig.describe(aiconfig.model_for("apps")), example=apps.EXAMPLE)
    can_edit = (await nbstore.access(user, pid))[1]
    line = dataline.for_person(dataline.of(pid, dataline.in_code(x["code"]), await _member_of(user)), user.sub, f"app:{pid}:{x['id']}") if x["code"] else None
    return await page(request, "app_view.html", user, ws=ws, x=x, line=line, can_edit=can_edit,
                      writebacks=writeback.actions(x["id"]), to_answer=writeback.to_answer(user, await apps._role(user, pid), pid),
                      use=apps.usage(pid, x["id"]).get(x["id"]) if can_edit else None)


@router.get("/w/{pid}/writebacks", response_class=HTMLResponse)
async def writebacks_page(request: Request, pid: str, app: int = 0, status: str = "", one: int = 0, user: User = Depends(current_user)):
    """What apps ask to write back (writeback.py): the rows, and Approve and Reject for who may answer."""
    ws = await _workspace(user, pid)
    role = await apps._role(user, pid)
    return await page(request, "writebacks.html", user, ws=ws, app=app, status=status, statuses=writeback.STATUSES,
                      requests=writeback.requests(user, role, pid, app or None, status, rows=True, only=one))


@router.post("/w/{pid}/writebacks/{rid}")
async def answer_writeback(pid: str, rid: int, answer: str = Form(...), comment: str = Form(""), user: User = Depends(current_user)):
    await _workspace(user, pid)
    back = f"/w/{pid}/writebacks"
    if answer not in ("approve", "reject"):
        raise ApiError("Approve or reject.")
    try:
        done = await writeback.answer(user, await apps._role(user, pid), pid, rid, answer == "approve", comment)
    except ApiError as e:
        return flash_redirect(f"{back}#request-{rid}", str(e), "error")
    if done["status"] == "failed":
        return flash_redirect(f"{back}#request-{rid}", f"It failed: {done['error']}", "error")
    said = "Rejected: nothing was written." if done["status"] == "rejected" else \
        "The pipeline started." if (done["result"] or {}).get("run_id") else "Written back."
    return flash_redirect(f"{back}#request-{rid}", said)


@router.get("/w/{pid}/apps/rules", response_class=HTMLResponse)
async def app_rules(request: Request, pid: str, user: User = Depends(current_user)):
    """For who builds apps: the company's app rules and the packages an app may import, to read (platform admins change them: /admin/ai-apps)."""
    from .. import appguides, apppackages
    ws = await _writer(user, pid)
    have = {k.lower(): v for k, v in (apppackages.base().get("packages") or {}).items()}
    return await page(request, "app_rules.html", user, ws=ws, docs={k: appguides.as_html(k) for k in ("safety", "guidelines")},
                      modules=sorted(appguides.BANNED_MODULES), calls=sorted(appguides.BANNED_CALLS),
                      base_pkgs=[f"{k} {have[k]}" for k in apppackages.SHOWN if k in have] or list(apppackages.SHOWN),
                      packages=[p for p in apppackages.approved() if p["status"] == "ok"])


@router.get("/w/{pid}/apps/new", response_class=HTMLResponse)
async def new_app(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return await _app_page(request, user, pid, None)


@router.get("/w/{pid}/apps/new/ideas", response_class=HTMLResponse)
async def new_app_ideas(request: Request, pid: str, user: User = Depends(current_user)):
    """What a new app could show, from the workspace's tables (their columns take the SQL engine a second)."""
    await _writer(user, pid)
    from .. import appai
    try:
        found = list(await asyncio.wait_for(appai.tables(user, pid), 8))
        tables = agents.by_trust(found, agents.certification_status(pid, found))[:6]              # (the ones to rely on first)
    except Exception:                                      # noqa: BLE001
        tables = []
    return _part(request, "_app_ideas.html", user, tables=tables)


@router.get("/w/{pid}/apps/{aid}", response_class=HTMLResponse)
async def app_page(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    """The app itself, for everyone who may open it (builders too: they edit from ⋯ > Edit, or the Edit button)."""
    await _workspace(user, pid)
    return await _app_page(request, user, pid, apps.get(pid, aid))


@router.get("/w/{pid}/apps/{aid}/edit", response_class=HTMLResponse)
async def app_edit(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    """The builder: chat, preview, code, publish (contributors and up; others get the app)."""
    await _workspace(user, pid)
    x = apps.get(pid, aid)
    if not (await nbstore.access(user, pid))[1]:
        return RedirectResponse(f"/w/{pid}/apps/{aid}", status_code=303)
    return await _app_page(request, user, pid, x, edit=True)


@router.post("/w/{pid}/apps")
async def create_app(request: Request, pid: str, user: User = Depends(current_user)):
    """A new app: {name} gives a draft to build on; {name, code} publishes that code at once (MCP, scripts)."""
    await _writer(user, pid)
    b = await request.json()
    try:
        if b.get("code"):
            n = await apps.save(user, pid, None, str(b.get("name") or ""), str(b.get("code") or ""))
        else:
            n = await apps.create(user, pid, str(b.get("name") or ""))
    except ApiError as e:
        return _json_error(e)
    _file_new(request, pid, f"app:{n}")
    return {"url": f"/w/{pid}/apps/{n}/edit"}


async def _app_json(request) -> dict:
    if not request.headers.get("content-type", "").startswith("application/json"):
        raise HTTPException(415, "JSON expected")
    b = await request.json()
    return b if isinstance(b, dict) else {}


@router.post("/w/{pid}/apps/{aid}/draft")
async def app_draft(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    """Keep the editor's code as the draft (what Run previews)."""
    await _writer(user, pid)
    try:
        await apps.save_draft(user, pid, aid, str((await _app_json(request)).get("code") or ""))
    except ApiError as e:
        return _json_error(e)
    return {"ok": True}


@router.post("/w/{pid}/apps/{aid}/publish")
async def app_publish(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        b = await _app_json(request)
        if "code" in b:
            await apps.save_draft(user, pid, aid, str(b.get("code") or ""))
        x = await apps.publish(user, pid, aid)
    except ApiError as e:
        return _json_error(e)
    return {"ok": True, "published_at": x["published_at"], "versions": apps.versions(pid, aid)}


@router.post("/w/{pid}/apps/{aid}/rename")
async def app_rename(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    name = " ".join(str((await _app_json(request)).get("name") or "").split())
    if not apps.NAME.match(name):
        return _json_error(ApiError("An app's name: letters, digits, spaces, _ and -, starting with a letter."))
    if db.q("select 1 from apps where project_id=? and lower(name)=lower(?) and id<>?", pid, name, aid):
        return _json_error(ApiError(f"There's an app called {name} already."))
    apps.get(pid, aid)
    db.x("update apps set name=? where project_id=? and id=?", name, pid, aid)
    return {"ok": True, "name": name}


@router.post("/w/{pid}/apps/{aid}/restore")
async def app_restore(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        code = await apps.restore(user, pid, aid, int((await _app_json(request)).get("version") or 0))
    except (ApiError, ValueError) as e:
        return _json_error(ApiError(str(e)))
    return {"code": code}


@router.post("/w/{pid}/apps/{aid}/test")
async def app_test(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    """The editor's code run once, headless, as you: what it showed, what failed."""
    await _writer(user, pid)
    apps.get(pid, aid)
    try:
        t = await apps.test(user, pid, str((await _app_json(request)).get("code") or ""), 60)
    except ApiError as e:
        return _json_error(e)
    return {**t, "summary": apps.summary(t)}


@router.post("/w/{pid}/apps/{aid}/ai")
async def app_ai(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    """Build or change the app by describing it (appai.py), streamed; the conversation is kept with the app."""
    from .. import appai
    await _writer(user, pid)
    if not aiconfig.allowed(user):
        raise HTTPException(403, "AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    apps.get(pid, aid)
    b = await _app_json(request)
    prompt, code = str(b.get("prompt") or "").strip()[:4000], str(b.get("code") or "")
    if not prompt:
        raise HTTPException(400, "Describe what the app should do.")
    history = [{"role": m["role"], "content": m["content"]} for m in apps.chat_of(pid, aid)]
    apps.chat_add(pid, aid, "user", prompt, user.username)
    audit.record(user.username, user.sub, "studio", "Built an app with AI", pid, str(aid), detail={"prompt": prompt[:200]})   # (before: a stopped run counts too)

    async def stream():
        said, made = "", None
        try:
            async for line in appai.generate(user, pid, prompt, code if code.strip() and code.strip() != apps.EXAMPLE.strip() else "", history):
                e = json.loads(line)
                if e.get("t") == "text":
                    said += e.get("v") or ""
                if e.get("t") == "code":
                    made = e
                    try:
                        await apps.save_draft(user, pid, aid, e["v"])
                    except ApiError:
                        pass
                yield line
        finally:                                          # (stopped, or the connection dropped: the chat still says what happened)
            note = re.sub(r"```.*?(```|$)", "", said, flags=re.S).strip()[:2000]
            if made:
                note = (note + "\n\n" if note else "") + f"[app.py: {made.get('summary') or ''}]"
            apps.chat_add(pid, aid, "assistant", note or ("(stopped)" if not made else ""), "AI")
    return StreamingResponse(stream(), media_type="application/x-ndjson", headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.get("/w/{pid}/apps/{aid}/open")
async def open_app(pid: str, aid: int, draft: int = 0, user: User = Depends(current_user)):
    """To the app's own address, with a one-time ticket (apps.py); draft=1: the draft (the builder's preview)."""
    await _workspace(user, pid)
    return RedirectResponse(await apps.ticket(user, pid, aid, bool(draft)), status_code=303)
