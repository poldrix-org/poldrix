"""The recycle bin."""
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import dropped, nbstore, recycle, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _workspace, _writer, flash_redirect, page

router = APIRouter()


# ── recycle bin ──
async def _may_purge(user, pid) -> bool:
    return "delete" in await svc.allowed(user, pid)


@router.get("/w/{pid}/recycle", response_class=HTMLResponse)
async def recycle_page(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    return await page(request, "recycle.html", user, ws=ws, entries=recycle.list_for(pid), tables=await dropped.list_for(user, pid), days=recycle.KEEP_DAYS,
                      can_write=(await nbstore.access(user, pid))[1], can_purge=await _may_purge(user, pid))


@router.post("/w/{pid}/recycle/tables/{tid}/restore")
async def dropped_restore(pid: str, tid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        return flash_redirect(f"/w/{pid}/recycle", f"Restored {await dropped.restore(user, pid, tid)}.")
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/recycle", str(e), "error")


@router.post("/w/{pid}/recycle/tables/{tid}/purge")
async def dropped_purge(pid: str, tid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    await svc.require(user, pid, "delete", "delete things for good")
    try:
        return flash_redirect(f"/w/{pid}/recycle", f"Deleting {await dropped.purge(user, pid, tid)} for good; it's gone in a moment.")
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/recycle", str(e), "error")


@router.post("/w/{pid}/recycle/{rid}/restore")
async def recycle_restore(pid: str, rid: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        return flash_redirect(f"/w/{pid}/recycle", f"Restored {await recycle.restore(user, pid, rid)}.")
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/recycle", str(e), "error")


@router.post("/w/{pid}/recycle/{rid}/purge")
async def recycle_purge(pid: str, rid: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    await svc.require(user, pid, "delete", "delete things for good")
    try:
        return flash_redirect(f"/w/{pid}/recycle", f"Deleted {await recycle.purge(pid, rid, user)} for good.")
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/recycle", str(e), "error")


@router.post("/workspaces/{pid}/restore")
async def workspace_restore(pid: str, user: User = Depends(current_user)):
    try:
        await recycle.restore_workspace(user, pid)
    except ApiError as e:
        return flash_redirect("/workspaces", str(e), "error")
    return RedirectResponse(f"/w/{pid}", status_code=303)


@router.post("/workspaces/{pid}/purge")
async def workspace_purge(pid: str, confirm_name: str = Form(""), user: User = Depends(current_user)):
    try:
        await svc.require(user, pid, "delete", "delete a workspace")
        if confirm_name.strip() != recycle.workspace_row(pid)["name"]:
            raise ApiError("Type the workspace's name to delete it for good.")
        return flash_redirect("/workspaces", f"Deleted {await recycle.purge_workspace(user, pid)} for good.")
    except ApiError as e:
        return flash_redirect("/workspaces", str(e), "error")
