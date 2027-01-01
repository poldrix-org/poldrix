"""Platform admin: status, platform alerts, the hub, a workspace's storage and report usage, the catalog."""
import asyncio
import time
import re
from fastapi import APIRouter, Depends, Form, Query, Request
from fastapi.responses import JSONResponse, HTMLResponse
from .. import (
    aiconfig, datagov, audit, jobs, reportusage, overview, privatedata, storageuse, maintenance, marks, db, needs, quality, scorecards,
    items as itm, services as svc, tablesecurity)
from ..auth import User, current_user
from ..services import ApiError
from .common import _part, _workspace, _writer, page, tpl

router = APIRouter()


# ── platform admin: status (status.py; host and container numbers from images/sysmon) ──
# Read-only. The page polls three parts at their own pace: live (host + containers, 5 s),
# activity (20-30 s, cached), storage (5 min, cached). Actions come later as POST routes behind _admin.
from .. import status as platform_status  # noqa: E402


@router.get("/admin/status", response_class=HTMLResponse)
async def status_page(request: Request, user: User = Depends(current_user)):
    platform_status.require_admin(user)
    live = await platform_status.live()
    return await page(request, "status.html", user, live=live, needs=await needs.box(user, live))


@router.get("/admin/status/bar", response_class=HTMLResponse)
async def status_bar(request: Request, user: User = Depends(current_user)):
    """The status along the bottom of every page, for platform admins who turned it on (status.bar)."""
    platform_status.require_admin(user)
    return _part(request, "_status_bar.html", user, bar=await platform_status.bar(user))


@router.get("/admin/status/alerts", response_class=HTMLResponse)
async def status_alerts(request: Request, user: User = Depends(current_user)):
    """The Status page's Alerts card: what's open, what was resolved, the last emails, who gets them."""
    from .. import mailer, platformalerts
    platform_status.require_admin(user)
    try:
        to = await platformalerts.admins()
    except Exception:                                      # noqa: BLE001
        to = []
    return tpl.TemplateResponse(request, "_status_alerts.html", {**platformalerts.recent(), "to": to, "mail_on": mailer.enabled(),
                                                                "lasts": platformalerts.LASTS, "now": time.time()})


@router.post("/admin/status/alerts/test")
async def status_alerts_test(user: User = Depends(current_user)):
    """A test email to the platform admins: does it reach them?"""
    from .. import platformalerts
    platform_status.require_admin(user)
    try:
        n = await platformalerts.test(user.name or user.username)
    except ApiError as e:
        return JSONResponse({"error": str(e)}, status_code=429)
    audit.record(user.username, user.sub, "studio", "Sent a test platform alert", detail={"to": n})
    return JSONResponse({"sent": n})


@router.get("/admin/status/live", response_class=HTMLResponse)
async def status_live(request: Request, user: User = Depends(current_user)):
    platform_status.require_admin(user)
    live = await platform_status.live()
    return _part(request, "_status_live.html", user, live=live, needs=await needs.box(user, live), oob=True)


async def _needs_part(request: Request, user: User):
    live = await platform_status.live()
    return _part(request, "_status_needs.html", user, live=live, needs=await needs.box(user, live))


@router.post("/admin/status/needs/hide", response_class=HTMLResponse)
async def status_needs_hide(request: Request, key: list[str] = Form([]), user: User = Depends(current_user)):
    """Close the "Needs you" box: the problems it showed, for this person."""
    platform_status.require_admin(user)
    needs.hide(user.sub, key)
    return await _needs_part(request, user)


@router.post("/admin/status/needs/show", response_class=HTMLResponse)
async def status_needs_show(request: Request, user: User = Depends(current_user)):
    platform_status.require_admin(user)
    needs.show(user.sub)
    return await _needs_part(request, user)


@router.get("/admin/status/activity", response_class=HTMLResponse)
async def status_activity(request: Request, user: User = Depends(current_user)):
    platform_status.require_admin(user)
    return _part(request, "_status_activity.html", user, a=await platform_status.activity(user))


@router.get("/admin/status/storage", response_class=HTMLResponse)
async def status_storage(request: Request, user: User = Depends(current_user)):
    platform_status.require_admin(user)
    return _part(request, "_status_storage.html", user, s=await platform_status.storage())


# ── platform admin: the run queue (runs.py) ──
async def _names(user: User) -> dict[str, str]:
    names = {}
    try:                                                     # (every live workspace's name: the queue holds them all)
        names = await datagov.workspace_names()
    except Exception:                                        # noqa: BLE001 — shown as ids
        pass
    try:
        names.update({w["project-id"]: w["project-name"] for w in await svc.workspaces(user)})
    except Exception:                                        # noqa: BLE001
        pass
    return names


@router.get("/admin/runs", response_class=HTMLResponse)
async def runs_page(request: Request, user: User = Depends(current_user)):
    """The runs that run and wait across workspaces, the limits, the schedules (platform admins; read-only like Status)."""
    from .pipelines import BY_PERSON
    platform_status.require_admin(user)
    return await page(request, "admin_runs.html", user, q=platform_status.run_queue(await _names(user)), by_person=BY_PERSON)


@router.post("/admin/runs/{run_id}/cancel")
async def runs_cancel(run_id: str, user: User = Depends(current_user)):
    """Cancel any run (step-up: web.common._admin); the audit log names it and its workspace."""
    from .. import runs
    from .common import _admin, flash_redirect
    _admin(user)
    r = runs.get(run_id)
    if r is None:
        return flash_redirect("/admin/runs", "There's no such run.", "error")
    await runs.cancel(run_id)
    audit.record(user.username, user.sub, "studio", "Canceled a pipeline run", r["workspace_id"] or "",
                 r["tags"].get("poldrix/pipeline-name", ""), detail={"run": run_id[:8], "was": r["status"]})
    return flash_redirect("/admin/runs", f"Run {run_id[:8]} canceled.")


@router.get("/alerts", response_class=HTMLResponse)
async def alerts_page(request: Request, ws: str = "", kind: str = "", state: str = "", user: User = Depends(current_user)):
    everything = overview.grouped(await overview.all_alerts(user))
    rows = [a for a in everything if (not ws or a["pid"] == ws) and (not kind or a["kind"] == kind)]
    counts = {}
    for a in rows:
        counts[a["state"]] = counts.get(a["state"], 0) + 1
    state = state if state in overview.STATES else ""
    rows = [{**a, "takes": [t["take"] for t in a.get("tables") or [a] if overview.may_take(user, t)]} for a in rows if not state or a["state"] == state]
    return await page(request, "alerts.html", user, alerts=rows, counts=counts, ws_id=ws, kind=kind, state=state, kinds=overview.KINDS, states=overview.STATES, order=overview.ORDER,
                      workspaces=sorted(await overview.mine(user), key=lambda w: w["name"].lower()))


@router.get("/hub", response_class=HTMLResponse)
async def hub_page(request: Request, q: str = "", user: User = Depends(current_user)):
    rows = [s for s in await overview.streams(user) if q.lower() in f"{s['name']} {s['workspace']}".lower()]
    return await page(request, "hub.html", user, streams=sorted(rows, key=lambda s: (s["workspace"].lower(), s["name"])), q=q)


async def _storage_page(request, user, pid, job=None):
    ws = await _workspace(user, pid)
    return await page(request, "storage.html", user, ws=ws, r=await asyncio.to_thread(storageuse.report, pid), job=job,
                      spark=lambda days: scorecards.spark({"target": days[-1]["value"] if days else 0, "unit": ""}, [{**d} for d in days], text=lambda v: str(tpl.env.filters["filesizeformat"](v))))


@router.get("/w/{pid}/storage", response_class=HTMLResponse)
async def storage_page(request: Request, pid: str, user: User = Depends(current_user)):
    return await _storage_page(request, user, pid)


@router.post("/w/{pid}/storage/count", response_class=HTMLResponse)
async def storage_count(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)

    async def work():
        n = 0
        for r in db.q("select catalog from lakehouses where project_id=?", pid):
            await storageuse.measure(pid, r["catalog"])
            n += 1
        return f"{n} lakehouse{'s' if n != 1 else ''} counted."
    jid = jobs.start(pid, "storage", "Count storage", f"/w/{pid}/storage", user.username, work)
    return await _storage_page(request, user, pid, jobs.get(jid))


@router.get("/w/{pid}/report-usage", response_class=HTMLResponse)
async def report_usage(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    await _writer(user, pid)
    admin = "delete" in await svc.allowed(user, pid)
    rows, error = [], ""
    try:
        rows = await reportusage.report(pid, admin)
    except ApiError as e:
        error = str(e)
    return await page(request, "report_usage.html", user, ws=ws, rows=rows, error=error, admin=admin, days=reportusage.DAYS)


LAYER = re.compile(r"(?:^|_)(gold|silver|bronze)(?:_|$)")


def _trust(t: dict) -> tuple[int, int]:
    """Certified first, then promoted, then the rest; of each gold, silver, what says no layer, then bronze (its schema says, else its lakehouse)."""
    state = t["mark"]["state"] if t["mark"] and marks.endorsed(t["mark"]) else ""
    m = LAYER.search(t["schema"].lower()) or LAYER.search(str(t["lakehouse"]).lower())
    return {"certified": 0, "promoted": 1}.get(state, 2), 0 if t.get("product") else {"gold": 0, "silver": 1, "bronze": 3}.get(m[1] if m else "", 2)


def _product_lines(tables: list[dict]) -> list[dict]:
    """The views of a data product (product_<slug>, one per table and version, in each lakehouse that subscribes) as one line of
    the product's; the rest as it is."""
    from .. import products
    if not any(t["schema"].startswith("product_") for t in tables):
        return tables
    by_schema = {products.view_schema(p): p for p in products.all_products()}
    lines: dict[int, dict] = {}
    out = []
    for t in tables:
        p = by_schema.get(t["schema"]) if t["kind"] == "view" else None
        if p is None:
            out.append(t)
            continue
        line = lines.get(p["id"])
        if line is None:
            line = lines[p["id"]] = {**t, "name": "", "schema": "", "product": p, "views": [], "mark": marks.get(p["project_id"], f"product:{p['id']}"), "domain": datagov.domain_of(p["project_id"]),
                                     "info": {**datagov.EMPTY, "description": p["description"] or "", "owner_name": p["owner_name"] or ""},
                                     "quality": "", "private": [], "limited": False, "uncertified": False}
            out.append(line)
        line["views"].append(t)
    return out


def _not_yet(q: str, domain: str, mine: set[str]) -> list[dict]:
    """Published data products a catalog search finds that none of this person's workspaces has: what the Products page's
    search finds, without their own workspaces' products and those they subscribe to. asked: a request waits for an answer."""
    from .. import products, productsubs
    if not q.split() or domain == "none":
        return []
    subs: dict[int, set[str]] = {}
    for s in productsubs.of_workspaces(mine, ("requested", "waiting", "active")):
        subs.setdefault(s["product_id"], set()).add(s["status"])
    return [{**p, "cert": products.cert(p), "asked": p["id"] in subs} for p in products.search(q, domain or None)
            if p["project_id"] not in mine and "active" not in subs.get(p["id"], ())]


@router.get("/catalog", response_class=HTMLResponse)
async def catalog_page(request: Request, q: str = "", mark: str = "", tag: str = "", quality_: str = Query("", alias="quality"), limited: str = "", private: str = "",
                       domain: str = "", owner: str = "", described: str = "", user: User = Depends(current_user)):
    tables = await itm.catalog_shown(user)
    mine = {w["project-id"] for w in await svc.my_workspaces(user)}     # (others' tables, seen through a share: not linked)
    for t in tables:
        t["open"] = t["pid"] in mine
    by_ws = {pid: marks.all_for(pid) for pid in {t["pid"] for t in tables}}
    infos = {pid: datagov.all_info(pid) for pid in by_ws}
    doms = {pid: datagov.domain_of(pid) for pid in by_ws}
    all_doms = datagov.domains()
    coldocs: dict[str, str] = {}                          # (search also finds column descriptions)
    for pid in by_ws:
        for r in db.q("select ref, group_concat(col || ' ' || coalesce(description, ''), ' ') t from column_info where project_id=? group by ref", pid):
            coldocs[f"{pid}|{r['ref']}"] = r["t"] or ""
    for t in tables:
        ref = f"table:{t['endpoint']}.{t['schema']}.{t['name']}"
        t["mark"] = by_ws[t["pid"]].get(ref)
        t["info"], t["cols_text"] = infos[t["pid"]].get(ref, datagov.EMPTY), coldocs.get(f"{t['pid']}|{ref}", "")
        own = t["info"]["domain_id"]                       # (a table's own domain, else its workspace's)
        t["domain"] = (next((d for d in all_doms if d["id"] == own), None) if own else None) or doms[t["pid"]]
    all_domains = sorted({(t["domain"]["id"], t["domain"]["name"]) for t in tables if t["domain"]}, key=lambda x: x[1].lower())
    states = {pid: {x["name"]: x["state"] for x in quality.list_for(pid)} for pid in by_ws}
    secured = {pid: {f"{x['catalog']}.{x['schema_name']}.{x['table_name']}" for x in tablesecurity.list_for(pid)} for pid in by_ws}
    relied = {pid: marks.relied_on(pid) for pid in by_ws}
    for t in tables:
        n = f"{t['endpoint']}.{t['schema']}.{t['name']}"
        t["quality"], t["limited"] = states[t["pid"]].get(n, ""), n in secured[t["pid"]]
        t["uncertified"] = f"table:{n}" in relied[t["pid"]] and not marks.endorsed(t["mark"])
    if quality_ in ("failing", "broken", "warning", "ok", "none"):
        tables = [t for t in tables if (t["quality"] or "none") == quality_]
    private_of = {pid: privatedata.tables_with(pid) for pid in by_ws}
    for t in tables:
        t["private"] = [privatedata.KINDS[k] for k in private_of[t["pid"]].get(f"{t['endpoint']}.{t['schema']}.{t['name']}", [])]
    if private == "yes":
        tables = [t for t in tables if t["private"]]
    elif private == "unmasked":
        tables = [t for t in tables if t["private"] and not t["limited"]]
    if limited in ("yes", "no"):
        tables = [t for t in tables if t["limited"] == (limited == "yes")]
    all_tags = sorted({x for t in tables for x in (t["mark"] or {}).get("tags", [])})
    if mark in ("promoted", "certified"):
        tables = [t for t in tables if t["mark"] and (t["mark"]["state"] == mark or (mark == "promoted" and t["mark"]["state"] == "certified"))]
    if tag:
        tables = [t for t in tables if t["mark"] and tag in t["mark"]["tags"]]
    if domain:
        tables = [t for t in tables if str((t["domain"] or {}).get("id", "none")) == domain]
    if owner == "none":
        tables = [t for t in tables if not t["info"]["owner_sub"]]
    elif owner == "me":
        tables = [t for t in tables if user.sub in (t["info"]["owner_sub"], t["info"]["steward_sub"])]
    if described == "no":
        tables = [t for t in tables if not t["info"]["description"]]
    if q:
        words = q.lower().split()
        def hay(t):
            i = t["info"]
            return " ".join([t["workspace"], t["lakehouse"], f"{t['schema']}.{t['name']}", i["description"], i["owner_name"], i["steward_name"],
                             i["contact"], (t["domain"] or {}).get("name", ""), " ".join((t["mark"] or {}).get("tags", [])), t["cols_text"]]).lower()
        found = [t for t in tables if all(w in hay(t) for w in words)]
        near = []
        if (len(words) >= 2 or len(found) < 3) and aiconfig.allowed(user):   # (by meaning too, AI on for them: nearest first)
            from .. import meaning
            rest = [t for t in tables if t not in found]
            texts = await meaning.described(rest)
            for i, sim in await meaning.safely(meaning.rank(q, texts), 3):
                near.append({**rest[i], "by_meaning": round(sim, 2)})
        tables = found
    else:
        near = []
    tables = _product_lines(tables)
    tables.sort(key=lambda t: ((0, 0) if q else _trust(t), t["workspace"].lower(), t["lakehouse"], t["schema"], t["name"]))
    tables += near
    facts = maintenance.facts(t["endpoint"] for t in tables)
    from .. import contracts
    broken = contracts.broken_in(sorted({t["endpoint"] for t in tables if t["endpoint"]}))
    for t in tables:
        t["facts"] = facts.get((t["endpoint"], t["schema"], t["name"]))
        t["contract_broken"] = (t["endpoint"], t["schema"], t["name"]) in broken
    # (a filter on what only a table has: tables only)
    not_yet = _not_yet(q, domain, mine) if q and not (mark or tag or quality_ or limited or private or owner or described) else []
    return await page(request, "catalog.html", user, tables=tables, not_yet=not_yet, q=q, mark=mark, tag=tag, all_tags=all_tags, quality=quality_, limited=limited, private=private,
                      dom_filter=domain, owner=owner, described=described, all_domains=all_domains)
