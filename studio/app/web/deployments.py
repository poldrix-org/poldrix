"""Deployment pipelines (deployments.py)."""
from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import audit, deployments, nbstore, services as svc, shownames
from ..auth import User, current_user
from ..services import ApiError
from .common import _part, flash_redirect, page

router = APIRouter()


# ── deployment pipelines (deployments.py) ──
@router.get("/deployments", response_class=HTMLResponse)
async def deployments_page(request: Request, user: User = Depends(current_user)):
    return await page(request, "deployments.html", user, deployments=await deployments.list_for(user), workspaces=await svc.my_workspaces(user))


def _stages(form) -> list[dict]:
    return [{"pid": p, "label": n} for p, n in zip(form.getlist("pid"), form.getlist("label"))]


@router.post("/deployments")
async def new_deployment(request: Request, user: User = Depends(current_user)):
    f = await request.form()
    return RedirectResponse(f"/deployments/{await deployments.save(user, None, str(f.get('name') or ''), _stages(f))}", status_code=303)


async def _deployment_page(request, user, did, step, error="", log=None):
    d = await deployments.get(user, did)
    c, can, ask = None, False, None
    st = d["stages"]
    seen = [bool(a["name"] and b["name"]) for a, b in zip(st, st[1:])]             # (the steps whose two workspaces they have a role in)
    if step is None:
        step = seen.index(True) if True in seen else 0
    if 0 <= step < len(seen) and not seen[step]:
        by = d["created_by"]
        ask = {"stages": [s["label"] for s in st[step:step + 2] if not s["name"]], "by": (await shownames.of([by])).get(by, by) if by and by != user.username else ""}
    else:
        try:
            c = await deployments.compare(user, did, step)
            can = (await nbstore.access(user, c["target"]["pid"]))[1]
        except ApiError as e:
            error = error or str(e)
    return await page(request, "deployment.html", user, d=d, i=step, c=c, ask=ask, can_deploy=can, error=error, log=log, runs=deployments.runs(d),
                      workspaces=await svc.my_workspaces(user))


@router.get("/deployments/{did}", response_class=HTMLResponse)
async def deployment_page(request: Request, did: int, step: int | None = None, user: User = Depends(current_user)):
    return await _deployment_page(request, user, did, step)


@router.get("/deployments/{did}/diff", response_class=HTMLResponse)
async def deployment_diff(request: Request, did: int, path: str, step: int = 0, user: User = Depends(current_user)):
    return _part(request, "_diff.html", user, path=path, lines=await deployments.diff(user, did, step, path))


@router.post("/deployments/{did}")
async def save_deployment(request: Request, did: int, user: User = Depends(current_user)):
    f = await request.form()
    await deployments.save(user, did, str(f.get("name") or ""), _stages(f))
    return flash_redirect(f"/deployments/{did}", "Saved.")


@router.post("/deployments/{did}/mapping")
async def deployment_mapping(request: Request, did: int, user: User = Depends(current_user)):
    f = await request.form()
    i = int(f.get("step") or 0)
    made = await deployments.set_mapping(user, did, i, dict(zip(map(str, f.getlist("lh")), map(str, f.getlist("to")))), bool(f.get("create")))
    return flash_redirect(f"/deployments/{did}?step={i}", "Saved." + (f" Created {', '.join(made)}." if made else ""))


@router.post("/deployments/{did}/deploy", response_class=HTMLResponse)
async def deployment_deploy(request: Request, did: int, user: User = Depends(current_user)):
    f = await request.form()
    i = int(f.get("step") or 0)
    try:
        log = await deployments.deploy(user, did, i, [str(p) for p in f.getlist("path")], [str(p) for p in f.getlist("remove")])
    except ApiError as e:
        audit.failed(str(e))
        return await _deployment_page(request, user, did, i, error=str(e))
    return await _deployment_page(request, user, did, i, log=log)


@router.post("/deployments/{did}/delete")
async def delete_deployment(did: int, user: User = Depends(current_user)):
    return flash_redirect("/deployments", f"Deleted {await deployments.delete(user, did)}.")


# ── hand-overs (handover.py): tables and the items that build them, to the team that owns them ──
def _lakehouses_of(wss: list[dict]) -> list[dict]:
    from .. import db
    names = {w["project-id"]: w["project-name"] for w in wss}
    return [{"catalog": r["catalog"], "workspace": names[r["project_id"]]} for r in db.q("select catalog, project_id from lakehouses order by catalog")
            if r["project_id"] in names]


def _handover_form(f) -> tuple[str, list[str], str, list[str]]:
    got = lambda k: "\n".join(str(x) for x in (f.getlist(k) if hasattr(f, "getlist") else [f.get(k) or ""]))        # noqa: E731
    lines = lambda k: [x.strip() for x in got(k).replace(",", "\n").splitlines() if x.strip()]                       # noqa: E731
    return str(f.get("source") or ""), lines("tables"), str(f.get("target") or ""), lines("items")


async def _handover_tables(user, source: str, ticked: list[str]) -> dict:
    """The "Tables" field of the hand-over form: the lakehouse's tables to tick, for the admins of its workspace. picks None:
    they can't be listed (no such lakehouse, not its admin, Studio knows none), so the names are typed."""
    from .. import datagov, db
    source, picks = source.strip(), None
    row = db.q("select project_id from lakehouses where catalog=?", source)
    if row and "read_grants" in await svc.allowed(user, row[0]["project_id"]):
        pid = row[0]["project_id"]
        try:
            await datagov.refresh(pid, force=True)                 # (a table made a moment ago; at most once a minute)
        except Exception:                                          # noqa: BLE001 — what Studio knows will do
            pass
        picks = [f"{s}.{t}" for c, s, t in datagov.inventory(pid) if c == source and not s.lower().startswith("product_")] or None
    known = {t.lower() for t in picks or []}
    return {"source": source, "picks": picks, "ticked": {t.lower() for t in ticked}, "typed": "\n".join(ticked),
            "unknown": [t for t in ticked if t.lower() not in known]}


@router.get("/handover/tables", response_class=HTMLResponse)
async def handover_tables(request: Request, source: str = "", tables: list[str] = Query([]), user: User = Depends(current_user)):
    """The form's tables again, once its lakehouse is chosen (htmx)."""
    ticked = [x.strip() for x in "\n".join(tables).replace(",", "\n").splitlines() if x.strip()]
    return _part(request, "_handover_tables.html", pick=await _handover_tables(user, source, ticked))


@router.get("/handover", response_class=HTMLResponse)
async def handover_page(request: Request, source: str = "", user: User = Depends(current_user)):
    from .. import handover
    wss = await svc.workspaces(user)
    past = []
    for w in wss:
        if "read_grants" in await svc.allowed(user, w["project-id"]):
            past += [h for h in handover.history(w["project-id"]) if h["id"] not in {x["id"] for x in past}]
    return await page(request, "handover.html", user, lakehouses=_lakehouses_of(wss), plan=None, form={"source": source}, error="", pick=await _handover_tables(user, source, []),
                      past=sorted(past, key=lambda h: -h["at"])[:20], names={w["project-id"]: w["project-name"] for w in wss})


@router.post("/handover", response_class=HTMLResponse)
async def handover_plan_or_apply(request: Request, user: User = Depends(current_user)):
    from .. import handover
    f = await request.form()
    src, tables, dst, items = _handover_form(f)
    wss = await svc.workspaces(user)
    plan, error, done = None, "", None
    try:
        if f.get("apply"):
            done = await handover.apply(user, src, tables, dst, items, str(f.get("plan_id") or ""), bool(f.get("rewrite")))
        else:
            plan = handover.shown(await handover.plan(user, src, tables, dst, items))
    except ApiError as e:
        error = str(e)
    return await page(request, "handover.html", user, lakehouses=_lakehouses_of(wss), plan=plan, done=done, error=error, pick=await _handover_tables(user, src, [] if done else tables),
                      form={"source": src, "tables": "\n".join(tables), "target": dst, "items": "\n".join(items)}, past=[],
                      names={w["project-id"]: w["project-name"] for w in wss})
