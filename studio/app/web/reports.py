"""Reports (Superset dashboards that belong to the workspace)."""
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import RedirectResponse
from .. import reports as rpt
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _writer

router = APIRouter()


# ── reports (Superset dashboards that belong to the workspace) ──


@router.post("/w/{pid}/reports")
async def new_report(request: Request, pid: str, title: str = Form(...), user: User = Depends(current_user)):
    from .. import nativereports as nr
    await _writer(user, pid)
    if not title.strip() or len(title.strip()) > 250:
        raise ApiError("Give the report a name (up to 250 characters).")
    if nr.use_native():
        dash_id = nr.create_report(pid, title.strip(), user)
        _file_new(request, pid, f"report:{dash_id}")
        return RedirectResponse(f"/w/{pid}/report/{dash_id}", status_code=303)
    async with rpt.Superset(user) as sc:
        dash_id = await sc.create_dashboard(title.strip())
    rpt.link(pid, dash_id, title.strip(), user)
    from .. import brands
    await brands.brand_new_report(pid, dash_id)
    _file_new(request, pid, f"report:{dash_id}")
    return RedirectResponse(f"/w/{pid}/report/{dash_id}?edit=1", status_code=303)


@router.post("/w/{pid}/reports/link")
async def link_report(pid: str, dashboard: int = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    async with rpt.Superset(user) as sc:
        d = await sc.dashboard(dashboard)
    if d is None:
        raise ApiError("Dashboard not found, or you can't see it in Superset.")
    rpt.link(pid, dashboard, d["dashboard_title"], user)
    return RedirectResponse(f"/w/{pid}", status_code=303)


@router.post("/w/{pid}/reports/{dash_id}/unlink")
async def unlink_report(pid: str, dash_id: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    rpt.unlink(pid, dash_id)
    return RedirectResponse(f"/w/{pid}", status_code=303)
