"""The workspace's own history (localgit.py), and taking things out of it."""
import logging

from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse
from .. import audit, gitsync, historywords, jobs, branch, gitcmd, gitserve, localgit, definitions, db, nbstore, recycle, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _part, _workspace, _writer, flash_redirect, later, page, tpl

router = APIRouter()
log = logging.getLogger("studio.history")


# ── the workspace's own history (localgit.py) ──
async def _in_words(pid, ws, rows):
    try:
        await historywords.words(pid, rows)
    except gitcmd.GitError as e:                              # (the list still shows, with the messages as they were written)
        log.warning("history words of %s: %s", pid, e)
    await historywords.people(pid, rows, {pid: ws["project-name"]})


def _between(a: float, b: float) -> str:
    """When changes were made, from the last to the first: "4 to 7 days ago"."""
    x, y = tpl.env.filters["rel"](a), tpl.env.filters["rel"](b)
    if x == y:
        return x
    (n, unit), (m, unit2) = (v.replace("\u00a0", " ").removesuffix(" ago").partition(" ")[::2] for v in (x, y))
    return f"{n} to {m} {unit2} ago" if unit.rstrip("s") == unit2.rstrip("s") else f"{n} {unit} to {m} {unit2} ago"


async def _history_page(request, user, pid, path="", skip=0, sha="", q="", **extra):
    ws = await _workspace(user, pid)
    can_write = (await nbstore.access(user, pid))[1]
    ctx = {"path": path, "q": q, "name": definitions.split(path)[1] if path else "", "skip": skip, "can_write": can_write, "held": localgit.held(pid), "error": "", "c": None, "admin": "delete" in await svc.allowed(user, pid), "clone": gitserve.url(pid), **extra}
    try:
        if can_write and not ctx["error"]:
            await localgit.settle(pid)                      # (what changed a moment ago is in it)
        if sha:
            _, full = await localgit.resolve(pid, sha)
            ctx["c"] = await localgit.one(pid, full, ids=True)
            await _in_words(pid, ws, [ctx["c"]])
            ctx["rows"] = await localgit.changed(pid, full)
            ctx["since"] = await localgit.since(pid, full) if can_write else []
            ctx["touched"] = {r["path"] for r in ctx["rows"]}
        elif q:
            found = await historywords.search(pid, q, {pid: ws["project-name"]})
            ctx["rows"], ctx["found"], ctx["more"] = found[skip:skip + 50], len(found), len(found) > skip + 50
            await _in_words(pid, ws, ctx["rows"])
        else:
            rows = await localgit.commits(pid, path, 51, skip, ids=True)
            await _in_words(pid, ws, rows[:50])
            ctx["rows"], ctx["more"] = historywords.fold(rows[:50]), len(rows) > 50
            try:
                await historywords.now(pid, ctx["rows"])
            except gitcmd.GitError as e:
                log.warning("history words of %s: %s", pid, e)
            ctx["versions"] = (await localgit.versions(pid))[:20] if not path else []
        ctx["held"] = localgit.held(pid)
    except (ApiError, localgit.GitError, OSError) as e:
        ctx["error"] = ctx["error"] or str(e)
        ctx.setdefault("rows", [])
    return await page(request, "history.html", user, ws=ws, between=_between, **ctx)


@router.get("/w/{pid}/history", response_class=HTMLResponse)
async def workspace_history(request: Request, pid: str, path: str = "", kind: str = "", item: str = "", skip: int = 0, q: str = "", user: User = Depends(current_user)):
    if kind and item:
        path = localgit.path_of(kind, item)
    if path and not definitions.split(path)[0]:
        raise ApiError("This kind of item has no history.")
    if wait := await later(request, user, await _workspace(user, pid), f"History of {definitions.split(path)[1]}" if path else "History"):
        return wait
    return await _history_page(request, user, pid, path, max(0, skip), q="" if path else " ".join(q.split())[:100])


@router.get("/w/{pid}/history/{sha}", response_class=HTMLResponse)
async def history_commit(request: Request, pid: str, sha: str, user: User = Depends(current_user)):
    return await _history_page(request, user, pid, sha=sha)


@router.get("/w/{pid}/history/{sha}/diff", response_class=HTMLResponse)
async def history_diff(request: Request, pid: str, sha: str, path: str, to: str = "before", user: User = Depends(current_user)):
    await _workspace(user, pid)
    if path.startswith("reports/"):
        from .report_page import _no_reader
        await _no_reader(user, pid)
    if to == "now":
        await _writer(user, pid)
    hide = not (await nbstore.access(user, pid))[1]               # (viewers and readers: no step headers or webhooks)
    return _part(request, "_diff_row.html", user, path=path, cols=5 if to == "now" else 4, first=16, lines=await localgit.diff(pid, sha, path, to, hide=hide))


@router.post("/w/{pid}/history/version")
async def history_version(request: Request, pid: str, name: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        v = await localgit.save_version(user, pid, name)
    except ApiError as e:
        audit.failed(str(e))
        return await _history_page(request, user, pid, error=str(e))
    return flash_redirect(f"/w/{pid}/history", f"Version {v['name']} saved.")


@router.post("/w/{pid}/history/keep")
async def history_keep(request: Request, pid: str, path: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    localgit.allow(pid, path, user)
    await localgit.settle(pid)
    return flash_redirect(f"/w/{pid}/history", "Kept.")


@router.post("/w/{pid}/history/{sha}/branch", response_class=HTMLResponse)
async def history_branch(request: Request, pid: str, sha: str, name: str = Form(...), suffix: str = Form(...), data: str = Form("shortcuts"), user: User = Depends(current_user)):
    ws = await _writer(user, pid)          # (the copy holds what only writers see: step headers, alert webhooks)
    await branch.check(user, pid, sha, name, suffix)         # (refused here rather than in the background)

    async def work():
        r = await branch.make(user, pid, ws["project-name"], sha, name, suffix, data)
        db.x("update jobs set url=? where id=?", f"/w/{r['pid']}", jid)
        return branch.summary(r)
    jid = jobs.start(pid, "branch", f"Branch out to {name.strip()[:80]}", "", user.username, work)
    return await page(request, "branched.html", user, ws=ws, job=jobs.get(jid))


@router.post("/w/{pid}/history/{sha}/restore", response_class=HTMLResponse)
async def history_restore(request: Request, pid: str, sha: str, user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    f = await request.form()
    try:
        log_ = await localgit.restore(user, pid, ws["project-name"], sha, [str(p) for p in f.getlist("path")])
    except ApiError as e:
        audit.failed(str(e))
        return await _history_page(request, user, pid, sha=sha, error=str(e))
    return await _history_page(request, user, pid, log=log_)


# ── taking things out of the history (localgit.py): workspace admins ──
async def _history_admin(request, user, pid, **extra):
    ws = await _workspace(user, pid)
    await svc.require(user, pid, "delete", "take things out of the history")
    ctx = {"text": "", "found": None, "done": None, "error": "", "path": "", **extra}
    try:
        items_, total, vers = await localgit.ever(pid), await localgit.count(pid), await localgit.versions(pid)
    except (ApiError, localgit.GitError, OSError) as e:      # (damaged: it can still be wiped)
        items_, total, vers = [], 0, []
        ctx["error"] = ctx["error"] or f"The history can't be read ({str(e)[:150]}). Wiping it makes a new one."
    n = await localgit.count(pid, ctx["path"]) if ctx["path"] in {r["path"] for r in items_} else 0
    return await page(request, "history_admin.html", user, ws=ws, items=items_, total=total, versions=len(vers), n=n, flagged=await localgit.flagged(pid), link=gitsync.link(pid), bin=len(recycle.list_for(pid)), **ctx)


@router.get("/w/{pid}/settings/history", response_class=HTMLResponse)
async def history_admin(request: Request, pid: str, path: str = "", user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    await svc.require(user, pid, "delete", "take things out of the history")
    if wait := await later(request, user, ws, "Take things out of the history"):
        return wait
    return await _history_admin(request, user, pid, path=path)


@router.post("/w/{pid}/settings/history/search", response_class=HTMLResponse)
async def history_search(request: Request, pid: str, text: str = Form(...), user: User = Depends(current_user)):
    await _workspace(user, pid)
    await svc.require(user, pid, "delete", "search the history")
    try:
        await localgit.settle(pid, user)
        return await _history_admin(request, user, pid, text=text, found=await localgit.search(pid, text))
    except (ApiError, localgit.GitError) as e:
        return await _history_admin(request, user, pid, text=text, error=str(e))


@router.post("/w/{pid}/settings/history/remove", response_class=HTMLResponse)
async def history_remove(request: Request, pid: str, path: str = Form(...), reason: str = Form(""), text: str = Form(""), user: User = Depends(current_user)):
    await _workspace(user, pid)
    await svc.require(user, pid, "delete", "take things out of the history")
    try:
        r = await localgit.remove_item(user, pid, path, reason, text)
    except ApiError as e:
        audit.record(user.username, user.sub, "studio", "Took an item out of the history", pid, path, False, {"error": str(e)[:200]})
        return await _history_admin(request, user, pid, text=text, path=path, error=str(e))
    audit.record(user.username, user.sub, "studio", "Took an item out of the history", pid, path, True, {"reason": localgit.check_reason(reason), "commits": r["commits"]})
    found = await localgit.search(pid, text) if len(localgit.clean(text)) >= localgit.MIN_SEARCH else None
    return await _history_admin(request, user, pid, text=text, found=found, done=f"The past of {definitions.split(path)[1]} is out of the history ({r['commits']} commit{'s' if r['commits'] != 1 else ''}"
                                + (f", under {r['names']} names" if r["names"] > 1 else "") + ").")


@router.post("/w/{pid}/settings/history/wipe", response_class=HTMLResponse)
async def history_wipe(request: Request, pid: str, confirm_name: str = Form(""), reason: str = Form(""), text: str = Form(""), user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    await svc.require(user, pid, "delete", "wipe the history")
    try:
        if confirm_name.strip() != ws["project-name"]:
            raise ApiError("Type the workspace's name to confirm.")
        r = await localgit.wipe(user, pid, reason, text)
    except ApiError as e:
        audit.record(user.username, user.sub, "studio", "Wiped the history", pid, "", False, {"error": str(e)[:200]})
        return await _history_admin(request, user, pid, text=text, error=str(e))
    audit.record(user.username, user.sub, "studio", "Wiped the history", pid, "", True, {"reason": localgit.check_reason(reason), "commits": r["commits"], "versions": r["versions"], "unlinked": r["unlinked"]})
    return await _history_admin(request, user, pid, done=f"The history is wiped ({r['commits']} commits, {r['versions']} versions) and starts again with everything as it is now."
                                + (" The external repository is unlinked." if r["unlinked"] else ""))
