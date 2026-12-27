"""Scorecards (scorecards.py)."""
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse
from .. import audit, dataline, scorecards, nbstore, pipelines as pl, semantic
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _part, _workspace, _writer, page
from .governance import _member_of

router = APIRouter()


# ── scorecards (scorecards.py) ──
async def _scorecard_page(request, user, pid, x, message="", error="", again=False):
    ws = await _workspace(user, pid)
    can_write = (await nbstore.access(user, pid))[1]
    goals, failed, own = await scorecards.for_person(user, pid, x, again) if x else ([], [], False)
    if failed and again:
        error = "; ".join(failed[:5])
    line = dataline.for_person(dataline.of(pid, dataline.of_models(pid, {g["model_id"] for g in x["goals"] if g["model_id"]}), await _member_of(user)), user.sub, f"scorecard:{pid}:{x['id']}") if x else None
    return await page(request, "scorecard.html", user, ws=ws, x=x, line=line, no_identity=pl.identity(pid) is None, goals=goals, own=own, can_write=can_write, states=scorecards.STATES, show=scorecards.show,
                      models=[{"id": m["id"], "name": m["name"], "measures": list(semantic.model(m).measures)} for m in semantic.list_for(pid)] if can_write else [],
                      message=message, error=error)


@router.get("/w/{pid}/scorecards/new", response_class=HTMLResponse)
async def new_scorecard(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return await _scorecard_page(request, user, pid, None)


@router.get("/w/{pid}/scorecards/{sid}", response_class=HTMLResponse)
async def scorecard_page(request: Request, pid: str, sid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _scorecard_page(request, user, pid, scorecards.get(pid, sid))


@router.get("/w/{pid}/scorecards/{sid}/newer", response_class=HTMLResponse)
async def scorecard_newer(request: Request, pid: str, sid: int, user: User = Depends(current_user)):
    """Whether data came in after the goals were measured: it asks the engine, so the page loads it after itself."""
    await _workspace(user, pid)
    own = not (await nbstore.access(user, pid))[1]
    text = await scorecards.newer(user, pid, scorecards.board(scorecards.get(pid, sid), user.sub if own else None))
    return _part(request, "_scorecard_newer.html", pid=pid, sid=sid, text=text, own=own)


@router.post("/w/{pid}/scorecards")
@router.post("/w/{pid}/scorecards/{sid}")
async def save_scorecard(request: Request, pid: str, sid: int = 0, user: User = Depends(current_user)):
    await _writer(user, pid)
    b = await request.json()
    try:
        n = scorecards.save(pid, sid or None, str(b.get("name") or ""), str(b.get("description") or ""), b.get("goals") or [], user)
        await scorecards.refresh(pid, n, user, user.username)
    except ApiError as e:
        audit.failed(str(e))
        return JSONResponse({"error": str(e)}, status_code=400)
    if not sid:
        _file_new(request, pid, f"scorecard:{n}")
    return {"url": f"/w/{pid}/scorecards/{n}"}


@router.post("/w/{pid}/scorecards/{sid}/refresh", response_class=HTMLResponse)
async def refresh_scorecard(request: Request, pid: str, sid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    if not (await nbstore.access(user, pid))[1]:                  # a viewer: their own values again
        return await _scorecard_page(request, user, pid, scorecards.get(pid, sid), message="Measured again, as you.", again=True)
    r = await scorecards.refresh(pid, sid, user, user.username)
    return await _scorecard_page(request, user, pid, scorecards.get(pid, sid), message=f"{r['measured']} goal{'s' if r['measured'] != 1 else ''} measured.", error="; ".join(r["failed"][:5]))


@router.post("/w/{pid}/scorecards/{sid}/checkin")
async def checkin_scorecard(pid: str, sid: int, goal: str = Form(...), value: str = Form(""), note: str = Form(""), user: User = Depends(current_user)):
    await scorecards.check_in(user, pid, sid, goal, value, note)
    return RedirectResponse(f"/w/{pid}/scorecards/{sid}", status_code=303)
