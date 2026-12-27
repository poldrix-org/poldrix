"""Lakehouses made and deleted, a workspace's members and invitations, a workspace deleted."""
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import JSONResponse, RedirectResponse
from .. import folders, people, db, recycle, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _workspace, _writer, flash_redirect

router = APIRouter()


@router.post("/w/{pid}/lakehouses")
async def new_lakehouse(request: Request, pid: str, name: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    await svc.create_lakehouse(user, pid, name.strip().lower())
    _file_new(request, pid, f"lakehouse:{name.strip().lower()}")
    return RedirectResponse(f"/w/{pid}/lh/{name.strip().lower()}", status_code=303)


@router.get("/people/suggest")
async def people_suggest(ws: str = "", user: User = Depends(current_user)):
    """Whom a person picker suggests (pickpeople.py; static/people-pick.js): the platform's people (names and e-mail addresses,
    for anybody signed in: the platform is single-tenant), or with ?ws= a workspace's members (e-mail recipients)."""
    from .. import pickpeople
    return JSONResponse({"people": await pickpeople.suggest(user, ws or None)}, headers={"Cache-Control": "private, max-age=60"})


@router.post("/w/{pid}/members")
async def new_member(pid: str, email: str = Form(...), role: str = Form(...),
                     user: User = Depends(current_user)):
    await _workspace(user, pid)
    if role not in svc.ROLE_GRANTS:
        raise ApiError("unknown role")
    from .. import pickpeople
    pickpeople.forget(pid)
    res = await people.invite(user, email, "guest", pid, role)      # adds them if they have an account
    q = f"?notice={people.stash(user.sub, res)}" if res.get("invited") else ""
    return RedirectResponse(f"/w/{pid}/settings{q}#tab-members", status_code=303)


@router.post("/w/{pid}/joins/{rid}")
async def answer_join(pid: str, rid: int, role: str = Form(""), reason: str = Form(""), user: User = Depends(current_user)):
    """Settings › Members › Asking to join: an admin gives who asked a role, or declines saying why (wsrequests.py)."""
    from .. import wsrequests
    await _workspace(user, pid)
    try:
        r = await wsrequests.answer_join(user, pid, rid, role, reason)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/settings#tab-members", str(e), "error")
    return flash_redirect(f"/w/{pid}/settings#tab-members", f"{r['name']} is a {r['role']} here now." if role else f"Declined: {r['name']} reads why.")


@router.post("/w/{pid}/invites/revoke")
async def revoke_invite(pid: str, email: str = Form(...), user: User = Depends(current_user)):
    """Settings → Members → Invitations → Revoke: an invitation nobody has used yet (a mistyped address, say)."""
    await _workspace(user, pid)
    await svc.require(user, pid, "read_grants", "revoke invitations to this workspace")
    res = await people.revoke(email, pid)
    return flash_redirect(f"/w/{pid}/settings#tab-members", f"Invitation to {res['revoked']} revoked.")


@router.post("/w/{pid}/lakehouses/{wid}/delete")
async def del_lakehouse(pid: str, wid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    await recycle.lakehouse(user, pid, wid)
    return RedirectResponse(f"/w/{pid}", status_code=303)


@router.post("/w/{pid}/lh/{catalog}/delete")
async def del_lakehouse_by_name(pid: str, catalog: str, confirm_name: str = Form(""), back: int = Form(0),
                                user: User = Depends(current_user)):
    """⋯ → Delete (the lakehouse page, or its row in the workspace list): its tables, views and Files
    go (typed name required); back to the folder the list was showing."""
    await _writer(user, pid)
    if confirm_name.strip() != catalog:
        raise ApiError(f"Type the lakehouse's name ({catalog}) to delete it.")
    rows = db.q("select warehouse_id from lakehouses where catalog=? and project_id=?", catalog, pid)
    if not rows:
        raise ApiError("No such lakehouse in this workspace.")
    await recycle.lakehouse(user, pid, rows[0]["warehouse_id"])
    try:
        folders.get(pid, back) if back else None
    except ApiError:
        back = 0
    return flash_redirect(f"/w/{pid}?folder={back}" if back else f"/w/{pid}", f"Deleted lakehouse {catalog}: in the recycle bin for {recycle.KEEP_DAYS} days.")


@router.post("/w/{pid}/delete")
async def del_workspace(pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    await recycle.workspace(user, pid, ws["project-name"])
    return RedirectResponse("/", status_code=303)
