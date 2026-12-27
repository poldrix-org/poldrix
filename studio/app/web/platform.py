"""Platform admin: the gateway, the audit log, query insights, capacity, invitations and people's settings."""
import asyncio
import time
import urllib.parse
from fastapi import APIRouter, Depends, Form, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from urllib.parse import quote
from .. import gateway, audit, capacity, datagov, db, insights, nbstore, people, recycle, services as svc, status as platform_status
from ..auth import User, current_user
from ..services import ApiError, Forbidden
from .common import _admin, _workspace, flash_redirect, page

router = APIRouter()


@router.get("/admin/gateway", response_class=HTMLResponse)
async def admin_gateway(request: Request, added: str = "", removed: str = "", host: str = "", port: str = "", note: str = "",
                        user: User = Depends(current_user)):
    """Private servers (LAN) the platform may reach: connections, webhooks, git, S3 shortcuts, notebooks and pipeline runs."""
    _admin(user)
    import os
    from .. import connections as cn, gitcmd
    import asyncio
    shown = await asyncio.to_thread(lambda: [h for h in cn.allow_hosts() if os.environ.get("POLDRIX_CONNECTION_ALLOW_HOSTS") is not None
                                             or cn.is_test_host(h)])      # (what the code lets past its checks now)
    env = {"POLDRIX_CONNECTION_ALLOW_HOSTS": shown,
           "POLDRIX_GIT_ALLOW_HOSTS": sorted(gitcmd.ALLOW())}
    rows = gateway.entries()
    try:
        used = await asyncio.wait_for(asyncio.to_thread(gateway.used_by, rows), 5)
    except TimeoutError:                                         # (a name server that doesn't answer: by the names as they are)
        used = gateway.used_by(rows, resolve=False)
    return await page(request, "admin_gateway.html", user, entries=rows, used=used, names=await datagov.workspace_names(),
                      mine={w["project-id"] for w in await svc.workspaces(user)}, added=added, removed=removed,
                      form={"host": host[:253], "port": port[:5], "note": note[:200]},     # (an entry refused: as it was typed)
                      private_s3=gateway.private_s3(), seen=gateway.firewall_seen(), env=env, max_entries=gateway.MAX)


@router.post("/admin/gateway")
async def admin_gateway_add(host: str = Form(""), port: str = Form(""), note: str = Form(""), user: User = Depends(current_user)):
    _admin(user)
    try:
        r = await gateway.add(host, port, note, user.username)
    except ApiError as e:
        return flash_redirect(f"/admin/gateway?host={quote(host[:253])}&port={quote(port[:5])}&note={quote(note[:200])}#add", str(e), "error")
    return RedirectResponse(f"/admin/gateway?added={quote(r['host'] + ':' + str(r['port']))}", status_code=303)


@router.post("/admin/gateway/remove")
async def admin_gateway_remove(host: str = Form(""), port: int = Form(0), user: User = Depends(current_user)):
    _admin(user)
    gone = gateway.remove(host, port)
    return RedirectResponse(f"/admin/gateway?removed={quote(host + ':' + str(port))}" if gone else "/admin/gateway", status_code=303)


def _audit_filters(who: str = "", q: str = "", since: str = "", until: str = "", via: str = "", failed: str = "", page: int = 0, tests: str = "", kind: str = "", signins: str = ""):
    return {"kind": kind if kind in audit.KINDS else "", "sign_ins": bool(signins), "tests": bool(tests), "who": who, "q": q, "since": since, "until": until, "via": via, "failed": bool(failed), "page": max(0, page)}


async def _audit_page(request, user, f, pid=None, ws=None):
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    if not pid:                                  # (the platform's log: every workspace's name, not only the admin's own)
        from .. import datagov
        names = {**await datagov.workspace_names(), **names}
    base = f"/w/{pid}/audit" if pid else "/admin/audit"
    if pid:                                      # (a workspace's own log shows everything)
        f["tests"] = True
    from .. import shownames
    seen = names if pid else None                # (a workspace's own log names only the workspaces this person sees)
    also = {"people": await shownames.like(f["who"], seen) if f["who"] else [], "items": audit.items_like(f["q"], pid)}
    left_out = 0
    if pid or f["sign_ins"] or f["q"] or f["via"] or f["failed"]:      # (signing in: only the platform's log has it, a line at its end until it's asked for)
        f["sign_ins"] = True
    elif not request.url.path.endswith(".csv") and f["kind"] in ("", "access"):
        left_out = audit.signed(f["who"], f["since"], f["until"], f["tests"], also["people"])
    if request.url.path.endswith(".csv"):
        rows = audit.entries(pid, **{**f, "page": 0}, limit=100_000, **also)
        return Response(audit.to_csv(rows, names), media_type="text/csv; charset=utf-8",
                        headers={"Content-Disposition": f'attachment; filename="audit-{time.strftime("%Y%m%d")}.csv"'})
    got = audit.entries(pid, **f, limit=audit.PAGE + 1, **also)
    rows, more = audit.story(got[:audit.PAGE]), len(got) > audit.PAGE
    if f["page"] or more:
        audit.cut_visits(rows, pid, f, also, newer=bool(f["page"]), older=more)
    shown = await shownames.of({r["sub"] for r in rows} | {r["who"] for r in rows}, seen)
    logins: dict[str, set] = {}
    lakehouses = {x["catalog"] for x in db.q("select catalog from lakehouses")}
    for r in rows:
        if "visit" not in r:
            r["on"], r["more"] = audit.on(r, lakehouses)
        r["person"] = next((shown[k] for k in (r["sub"], r["who"]) if k and shown[k] != k), r["who"])
        logins.setdefault(r["person"], set()).add(r["sub"] or r["who"])
    twins = {p for p, ids in logins.items() if len(ids) > 1}          # (two people of one name: their sign-in names too)
    f["signins"] = request.query_params.get("signins") == "1" and not pid
    keeps = {k: ("1" if v is True else v) for k, v in f.items() if v and k not in ("page", "sign_ins") and not (pid and k == "tests")}
    keep = urllib.parse.urlencode(keeps)
    chips = [("Everything", {}), *((label, {"kind": k}) for k, label in audit.KINDS.items()), ("Refused or failed", {"failed": "1"})]
    chips = [(label, urllib.parse.urlencode({**{k: v for k, v in keeps.items() if k not in ("kind", "failed")}, **c}), c.get("kind", "") == f["kind"] and bool(c.get("failed")) == f["failed"])
             for label, c in chips]
    return await page(request, "audit.html", user, rows=rows, more=more, twins=twins, f=f, names=names, base=base, keep=keep, chips=chips, left_out=left_out,
                      days=audit.KEEP_DAYS, **({"ws": ws} if ws else {}))


@router.get("/admin/audit", response_class=HTMLResponse)
@router.get("/admin/audit.csv")
async def admin_audit(request: Request, f: dict = Depends(_audit_filters), user: User = Depends(current_user)):
    """Who did what, on the whole platform (audit.py)."""
    _admin(user)
    return await _audit_page(request, user, f)


@router.get("/w/{pid}/audit", response_class=HTMLResponse)
@router.get("/w/{pid}/audit.csv")
async def workspace_audit(request: Request, pid: str, f: dict = Depends(_audit_filters), user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    await svc.require(user, pid, "read_grants", "see the audit log")
    return await _audit_page(request, user, f, pid, ws)


async def _insights_page(request, user, pid, ws, view, range, q, person, tests=True, sort="", direction="", own=False, only_mine=False):
    # (opens on what uses the most of the SQL engine; only_mine: this person's own queries, whatever is asked)
    views = {k: v for k, v in insights.VIEWS.items() if not (only_mine and k == "people")}
    person, whose = ("", user.sub or "-") if only_mine else (person, person)
    view, range = view if view in views else "heaviest", insights.chosen(user.sub, range)
    days = insights.RANGES[range][1]
    mine = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)} if pid else None    # (a workspace's page: others' names stay out)
    shown = await insights.names(await asyncio.to_thread(insights.people_in, pid, days, q, whose, tests, own), mine) if sort == "person" else None
    rows = await asyncio.to_thread(insights.rows, view, pid, days, q, whose, tests, sort, direction, own, shown, True)
    total = await asyncio.to_thread(insights.totals, pid, days, q, whose, tests, own)
    common = None if q or person else await asyncio.to_thread(insights.failing, pid, days, tests, whose)
    people_ = await insights.names({r["sub"] for r in rows if r.get("sub")} | ({person} if person else set()), mine)
    columns = [c for c in insights.COLUMNS[view] if c[0] != "people" or any(r["people"] > 1 for r in rows)] if view in insights.GROUPS else insights.COLUMNS[view]
    return await page(request, "insights.html", user, columns=columns, grouped=view in insights.GROUPS, order=insights.ordered(view, sort, direction), text=insights.TEXT, sorted_=sort, rows=rows, total=total, view=view, range=range, q=q, person=person, people=people_,
                      views=views, only_mine=only_mine, titled=insights.titled, ranges=insights.RANGES, label=insights.source_label, days=insights.KEEP_DAYS, tests=tests, own=own, common=common,
                      base=f"/w/{pid}/insights" if pid else "/admin/queries", **({"ws": ws} if ws else {}))


@router.get("/admin/queries", response_class=HTMLResponse)
async def admin_queries(request: Request, view: str = "", range: str = "", q: str = "", person: str = "", tests: str = "", own: str = "", sort: str = "", dir_: str = Query("", alias="dir"), user: User = Depends(current_user)):
    """Every query on the SQL engine (insights.py)."""
    _admin(user)
    return await _insights_page(request, user, None, None, view, range, q, person, bool(tests), sort, dir_, bool(own))


@router.get("/w/{pid}/insights", response_class=HTMLResponse)
async def workspace_queries(request: Request, pid: str, view: str = "", range: str = "", q: str = "", person: str = "", own: str = "", sort: str = "", dir_: str = Query("", alias="dir"), user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    everybodys = "read_grants" in await svc.allowed(user, pid)
    if not everybodys and not (await nbstore.access(user, pid))[1]:          # (a contributor: their own queries only)
        raise Forbidden("You're a viewer in this workspace; ask an admin to see its queries.")
    return await _insights_page(request, user, pid, ws, view, range, q, person, True, sort, dir_, bool(own), only_mine=not everybodys)


@router.get("/admin/capacity", response_class=HTMLResponse)
async def admin_capacity(request: Request, range: str = "", tests: str = "", user: User = Depends(current_user)):
    """What the platform and its workspaces use, over time (capacity.py)."""
    platform_status.require_admin(user)
    range = capacity.chosen(user.sub, range)
    days = capacity.RANGES[range][1]
    mine = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    names = {**await datagov.workspace_names(), **mine}         # (every live workspace, also the ones the admin isn't in)
    known, deleted = datagov.names_known(), recycle.workspaces()
    host, disk = await asyncio.to_thread(capacity.series, "host", days), await asyncio.to_thread(capacity.series, "disk", days)
    try:
        now = await platform_status.collector("/v1/host")
    except platform_status.Unavailable:
        now = {}
    total, disk0 = (now.get("mem") or {}).get("total"), (now.get("fs") or [{}])[0]
    fs = disk0.get("total")
    return await page(request, "capacity.html", user, range=range, ranges=capacity.RANGES, days=capacity.KEEP_DAYS, names=names, mine=mine, known=known,
                      room=capacity.growth(disk, fs, disk0.get("free")), fills=await asyncio.to_thread(capacity.fills, days), cpu=capacity.chart(host, "cpu", 100), mem=capacity.chart(host, "mem", total), disk=capacity.chart(disk, "mem", fs),
                      mem_total=total, disk_total=fs, workspaces=await asyncio.to_thread(capacity.workspaces, days, names, None, bool(tests), deleted, known),
                      services=await asyncio.to_thread(capacity.services, days), items=await asyncio.to_thread(capacity.items, days, names, None, bool(tests)), tests=bool(tests))


@router.post("/admin/invite")
async def admin_invite(email: str = Form(...), kind: str = Form("creator"), user: User = Depends(current_user)):
    _admin(user)
    res = await people.invite(user, email, kind)
    return RedirectResponse(f"/admin/people?notice={people.stash(user.sub, res)}", status_code=303)


@router.post("/admin/people/{sub}/kind")
async def admin_kind(sub: str, kind: str = Form(...), user: User = Depends(current_user)):
    _admin(user)
    await people.set_kind(sub, kind)
    return RedirectResponse("/admin/people", status_code=303)


@router.post("/admin/people/{sub}/quota")
async def admin_quota(sub: str, workspaces: str = Form(""), user: User = Depends(current_user)):
    _admin(user)
    people.set_quota(sub, int(workspaces) if workspaces.strip().isdigit() else None)
    return RedirectResponse("/admin/people", status_code=303)


@router.post("/admin/people/{sub}/enabled")
async def admin_enabled(sub: str, enabled: str = Form(...), user: User = Depends(current_user)):
    _admin(user)
    await people.set_enabled(sub, enabled == "1")
    return RedirectResponse("/admin/people", status_code=303)


@router.post("/admin/people/{sub}/reset-2fa")
async def admin_reset_2fa(sub: str, user: User = Depends(current_user)):
    _admin(user)
    res = await people.reset_second_factor(sub)
    who = res["email"] or res["username"]
    audit.record(user.username, user.sub, "studio", f"Reset the second factor of {who}",
                 detail={"sub": sub, "removed": res["removed"]})
    return flash_redirect("/admin/people", f"{who}: second factor reset ({res['count']} removed). They're signed out; "
                          "at their next sign-in they choose a new one.")


@router.post("/admin/invites/revoke")
async def admin_revoke(email: str = Form(...), user: User = Depends(current_user)):
    _admin(user)
    res = await people.revoke(email)
    return flash_redirect("/admin/people", f"Invitation to {res['revoked']} revoked.")


@router.post("/admin/invites/resend")
async def admin_resend(email: str = Form(...), user: User = Depends(current_user)):
    _admin(user)
    res = await people.resend(email)
    return RedirectResponse(f"/admin/people?notice={people.stash(user.sub, {'invited': email, **res})}", status_code=303)
