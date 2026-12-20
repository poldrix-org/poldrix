"""Deployment pipelines (deployments.py)."""
from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import audit, deployments, nbstore, services as svc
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
    c, can = None, False
    try:
        c = await deployments.compare(user, did, step)
        can = (await nbstore.access(user, c["target"]["pid"]))[1]
    except ApiError as e:
        error = error or str(e)
    return await page(request, "deployment.html", user, d=d, i=step, c=c, can_deploy=can, error=error, log=log, runs=deployments.runs(d),
                      workspaces=await svc.my_workspaces(user))


@router.get("/deployments/{did}", response_class=HTMLResponse)
async def deployment_page(request: Request, did: int, step: int = 0, user: User = Depends(current_user)):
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
    lines = lambda k: [x.strip() for x in str(f.get(k) or "").replace(",", "\n").splitlines() if x.strip()]   # noqa: E731
    return str(f.get("source") or ""), lines("tables"), str(f.get("target") or ""), lines("items")


@router.get("/handover", response_class=HTMLResponse)
async def handover_page(request: Request, source: str = "", user: User = Depends(current_user)):
    from .. import handover
    wss = await svc.workspaces(user)
    past = []
    for w in wss:
        if "read_grants" in await svc.allowed(user, w["project-id"]):
            past += [h for h in handover.history(w["project-id"]) if h["id"] not in {x["id"] for x in past}]
    return await page(request, "handover.html", user, lakehouses=_lakehouses_of(wss), plan=None, form={"source": source}, error="",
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
    return await page(request, "handover.html", user, lakehouses=_lakehouses_of(wss), plan=plan, done=done, error=error,
                      form={"source": src, "tables": "\n".join(tables), "target": dst, "items": "\n".join(items)}, past=[],
                      names={w["project-id"]: w["project-name"] for w in wss})
