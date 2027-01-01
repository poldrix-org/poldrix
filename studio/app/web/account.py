"""Your account."""
import urllib.parse

from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import config, db, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import page

router = APIRouter()


# ── your account ──
@router.get("/account", response_class=HTMLResponse)
async def account_page(request: Request, saved: int = 0, user: User = Depends(current_user)):
    return await page(request, "account.html", user, email=user.claims.get("email", ""),
                      created=svc.workspaces_created(user), saved=saved,
                      kc_account=f"{config.ISSUER}/account")


@router.post("/account/theme")
async def account_theme(theme: str = Form(""), user: User = Depends(current_user)):
    if theme not in ("", "light", "dark"):
        raise ApiError("theme: light, dark or empty (follow the system)")
    db.x("insert into prefs (sub, theme) values (?,?) on conflict(sub) do update set theme=excluded.theme", user.sub, theme)
    return RedirectResponse("/account?saved=1", status_code=303)


@router.post("/account/status-bar")
async def account_status_bar(request: Request, on: str = Form("0"), user: User = Depends(current_user)):
    """The server's status along the bottom of every page: each platform admin's own choice, off until they turn it on."""
    from .. import status as platform_status
    platform_status.require_admin(user)
    db.x("insert into prefs (sub, theme, status_bar) values (?, '', ?) on conflict(sub) do update set status_bar=excluded.status_bar", user.sub, int(on == "1"))
    back = urllib.parse.urlsplit(request.headers.get("referer", ""))
    path = back.path if back.netloc == config.DOMAIN and back.path.startswith("/") and not back.path.startswith("//") else "/account"
    return RedirectResponse(path + (f"?{back.query}" if back.query and path == back.path else ""), status_code=303)
