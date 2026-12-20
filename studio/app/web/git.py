"""Git (gitsync.py)."""
from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse
from .. import audit, gitsync, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _endpoints, _part, _writer, flash_redirect, page

router = APIRouter()


# ── Git (gitsync.py) ──
async def _git_page(request, user, pid, error="", **extra):
    ws = await _writer(user, pid)
    x, s, commits = gitsync.link(pid), None, []
    if x:
        try:
            s = await gitsync.status(user, pid)
            commits = await gitsync.history(pid)
        except ApiError as e:
            error = error or str(e)
    return await page(request, "git.html", user, ws=ws, link=x, s=s, commits=commits, error=error, lakehouses=await _endpoints(user, pid),
                      can_link="read_grants" in await svc.allowed(user, pid), **extra)


@router.get("/w/{pid}/git", response_class=HTMLResponse)
async def git_page(request: Request, pid: str, user: User = Depends(current_user)):
    return await _git_page(request, user, pid)


@router.get("/w/{pid}/git/diff", response_class=HTMLResponse)
async def git_diff(request: Request, pid: str, path: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return _part(request, "_diff.html", user, path=path, lines=await gitsync.diff(user, pid, path))


@router.post("/w/{pid}/git/link")
async def git_link(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    await svc.require(user, pid, "read_grants", "link a repository")
    f = await request.form()
    s = lambda k: str(f.get(k) or "")                                      # noqa: E731
    names = {a: b.strip().lower() for a, b in zip(map(str, f.getlist("lh")), map(str, f.getlist("to"))) if b.strip() and b.strip().lower() != a}
    try:
        await gitsync.set_link(user, pid, s("repo"), s("branch"), s("folder"), s("token"), names, s("username"))
        n = await gitsync.agree_where_same(user, pid)
    except ApiError as e:
        audit.failed(str(e))
        return await _git_page(request, user, pid, error=str(e))
    return flash_redirect(f"/w/{pid}/git", "Linked." + (f" {n} items are the same already." if n else ""))


@router.post("/w/{pid}/git/unlink")
async def git_unlink(pid: str, user: User = Depends(current_user)):
    await svc.require(user, pid, "read_grants", "unlink a repository")
    await _writer(user, pid)
    gitsync.unlink(pid)
    return flash_redirect(f"/w/{pid}/git", "Unlinked; the token is forgotten.")


@router.post("/w/{pid}/git/commit", response_class=HTMLResponse)
async def git_commit(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    f = await request.form()
    try:
        r = await gitsync.commit(user, pid, [str(p) for p in f.getlist("path")], str(f.get("message") or ""))
    except ApiError as e:
        audit.failed(str(e))
        return await _git_page(request, user, pid, error=str(e))
    return await _git_page(request, user, pid, result=r)


@router.post("/w/{pid}/git/update", response_class=HTMLResponse)
async def git_update(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    f = await request.form()
    try:
        log = await gitsync.update(user, pid, ws["project-name"], [str(p) for p in f.getlist("path")])
    except ApiError as e:
        audit.failed(str(e))
        return await _git_page(request, user, pid, error=str(e))
    return await _git_page(request, user, pid, log=log)
