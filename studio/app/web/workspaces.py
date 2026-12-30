"""Finding things, the home page, the workspaces list, a workspace's page, its folders and moving items between them."""
import asyncio
import re
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse
from .. import listcache, bundle, datagov, dataroles, folders, finder, monitor as mon, items as itm, nbstore, overview, pipelines as pl, realtime as rt, recycle, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import FOLDER_COOKIE, _asked, _workspace, _writer, flash_redirect, page, tpl

router = APIRouter()


# ── finding things (finder.py) ──
@router.get("/find")
async def find(q: str = "", user: User = Depends(current_user)):
    return JSONResponse({"items": await finder.search(user, q[:200])}, headers={"Cache-Control": "no-store"})


@router.post("/recent/gone")
async def recent_gone(request: Request, user: User = Depends(current_user)):
    """Which of a browser's Recent tabs lead nowhere any more."""
    b = await _asked(request)
    return JSONResponse({"gone": await itm.gone(user, b.get("urls") if isinstance(b.get("urls"), list) else [])}, headers={"Cache-Control": "no-store"})


@router.post("/find/star")
async def find_star(url: str = Form(...), on: str = Form(""), user: User = Depends(current_user)):
    return {"on": await finder.star(user, url[:500], bool(on))}


@router.get("/find/home", response_class=HTMLResponse)
async def find_home(request: Request, user: User = Depends(current_user)):
    return tpl.TemplateResponse(request, "_found.html", await finder.home(user))


@router.get("/find/needs", response_class=HTMLResponse)
async def find_needs(request: Request, user: User = Depends(current_user)):
    """Home's "Needs you", when it wasn't counted in the last minute: after the page, which doesn't wait for it."""
    try:
        needs = await overview.needs(user)
    except Exception as e:                         # noqa: BLE001 — home stays as it is without it
        print(f"studio: what needs {user.username}: {e!r}", flush=True)
        needs = []
    return tpl.TemplateResponse(request, "_needs.html", {"needs": needs})


@router.get("/", response_class=HTMLResponse)
async def home(request: Request, user: User = Depends(current_user)):
    pinned = finder.pinned(user.sub)
    wss = sorted(await svc.my_workspaces(user), key=lambda w: (w["project-id"] not in pinned, w["project-name"].lower()))   # (favorites first)
    try:
        runs = mon.recent({w["project-id"]: w["project-name"] for w in wss})
    except Exception:                              # noqa: BLE001 — the page opens without them
        runs = []
    try:
        to_open = await overview.to_open(user, {w["project-id"]: w["project-name"] for w in wss})
    except Exception:                              # noqa: BLE001 — the page opens without them
        to_open = []
    return await page(request, "home.html", user, workspaces=wss, runs=runs, pinned_ids=pinned, needs=overview.needs_known(user), to_open=to_open)


async def _contents(user, pid: str, name: str) -> list[str]:
    """What's in a workspace, counted as its own page lists it. `user` may be the platform (All workspaces: numbers only, no names)."""
    try:
        async def ask():
            return itm.contents(itm.listed(await asyncio.wait_for(itm.workspace_items(user, pid, name), 8)))
        return await listcache.kept(("contents", user.sub, pid), listcache.COUNTS, ask)
    except Exception:                              # noqa: BLE001 — (not theirs to list, as for a platform admin, or a store that's away)
        books = [f["name"] for f in await nbstore.list_files(pid)]
        return itm.counts(pid, sum(n.endswith(".ipynb") for n in books))


async def _workspace_info(user, wss: list[dict], every: bool = False) -> dict[str, dict]:
    """The Workspaces page's columns: the person's role, members, items, last run and failures. every: for a platform admin's list of
    all of them, whose items are counted as the platform (their own page's number, also of a workspace they aren't in)."""
    names = {w["project-id"]: w["project-name"] for w in wss}
    out = {pid: {} for pid in names}
    try:
        ops = await svc._ops()
    except Exception:                              # noqa: BLE001 — the page opens without roles
        ops = None
    try:
        runs = await asyncio.to_thread(mon.per_workspace, names)
    except Exception:                              # noqa: BLE001
        runs = {}
    gate = asyncio.Semaphore(8)

    async def one(pid):
        d = out[pid]
        async with gate:
            try:
                roles = await dataroles.workspace_roles(pid) if ops else {}      # (cached: my_workspaces just read them)
                d["members"], d["role"] = len(roles), roles.get(user.lakekeeper_id, "")
                d["admin_ids"] = [m for m, r in roles.items() if r == "admin"]
                d["admins"] = len(d["admin_ids"])
            except Exception:                      # noqa: BLE001
                d["members"], d["role"] = None, ""
            try:
                d["contents"] = await _contents(ops if every and ops else user, pid, names[pid])
            except Exception:                      # noqa: BLE001 — (the page opens without it)
                d["contents"] = None
        d.update(runs.get(pid) or {"last": None, "failed": 0})
    await asyncio.gather(*(one(pid) for pid in out))
    return out


@router.get("/workspaces", response_class=HTMLResponse)
async def workspaces_page(request: Request, user: User = Depends(current_user)):
    wss = await svc.my_workspaces(user)
    return await page(request, "workspaces.html", user, workspaces=wss, new=False, info=await _workspace_info(user, wss), deleted=await recycle.mine(user), bin_days=recycle.KEEP_DAYS,
                      pinned_ids=finder.pinned(user.sub))


@router.post("/workspaces/{pid}/pin")
async def pin_workspace(request: Request, pid: str, on: str = Form(""), user: User = Depends(current_user)):
    """The star on the Workspaces page: starred workspaces are pinned under Workspaces in the left nav."""
    if bool(on) and not any(w["project-id"] == pid for w in await svc.my_workspaces(user)):
        raise ApiError("Workspace not found.")
    finder.pin(user.sub, pid, bool(on))
    if request.headers.get("accept", "").startswith("application/json"):
        return {"on": bool(on)}
    return RedirectResponse("/workspaces", status_code=303)


@router.get("/workspaces/new", response_class=HTMLResponse)
async def workspaces_new(request: Request, user: User = Depends(current_user)):
    from .. import workspace_templates as wt
    wss = await svc.my_workspaces(user)
    return await page(request, "workspaces.html", user, workspaces=wss, new=True, info={}, deleted=[], bin_days=recycle.KEEP_DAYS,
                      ws_domains=datagov.domains(), workspace_templates=wt.all_templates())


@router.get("/welcome", response_class=HTMLResponse)
async def welcome(request: Request, user: User = Depends(current_user)):
    from .. import workspace_templates as wt
    return await page(request, "welcome.html", user, ws_domains=datagov.domains(), workspace_templates=wt.all_templates())


async def _whose(user, pid: str, name: str, domain_id: str, second_admin: str) -> tuple[str, str]:
    """A new workspace's domain and second admin: (what was done, what went wrong). The workspace is there and stays,
    whatever goes wrong here."""
    from .. import people, wsrequests
    said, wrong = [], []
    if domain_id:
        d = datagov.domain(domain_id)
        try:
            at_once = await wsrequests.propose_domain(user, pid, name, domain_id)
            said.append(f"It's in {d['name']}." if at_once else f"{d['name']}'s owners were asked to confirm that it holds their data.")
        except Exception as e:                             # noqa: BLE001
            wrong.append(f"its domain wasn't proposed: {str(e).rstrip('.')} (Settings › Governance)")
    if who := second_admin.strip():
        try:
            p = await svc.find_person(user, who)           # (someone who's here already: nobody is invited from this form)
            if not p:
                raise ApiError(f"{who[:80]} isn't on the platform, or hasn't signed in yet")
            if p["id"] != user.lakekeeper_id:
                await people.invite(user, who, "guest", pid, "admin")
                said.append(f"{p.get('name') or who} is an admin too.")
        except Exception as e:                             # noqa: BLE001
            wrong.append(f"there's no second admin yet: {str(e).rstrip('.')} (Settings › Members)")
    return " ".join([f"Made {name}.", *said]) if said else "", f"{name} is made, but {'; and '.join(wrong)}." if wrong else ""


@router.post("/workspaces")
async def new_workspace(name: str = Form(...), template: str = Form(""), domain_id: str = Form(""), second_admin: str = Form(""), user: User = Depends(current_user)):
    from .. import workspace_templates as wt
    if template and template not in wt.TEMPLATES:
        raise ApiError("unknown template")
    if domain_id:
        datagov.domain(domain_id)                          # (checked before anything is made)
    pid = await svc.create_workspace(user, name.strip())
    try:
        await pl.enable(user, pid, name.strip())
    except ApiError as e:     # can be enabled later from the workspace page
        print(f"studio: enabling pipelines for {pid} failed: {e}", flush=True)
    try:
        await rt.enable(pid, pl.identity(pid))
    except Exception as e:   # can be enabled later from the workspace page
        print(f"studio: enabling real-time for {pid} failed: {e!r}", flush=True)
    said, wrong = await _whose(user, pid, name.strip(), domain_id, second_admin)
    if template:             # lakehouse names are global: this copy's get a suffix
        try:
            await bundle.import_(user, pid, name.strip(), wt.bundle(template), f"_{pid.replace('-', '')[-6:]}", "", False)
        except Exception as e:
            print(f"studio: template {template} into {pid} failed: {e!r}", flush=True)
            back = f"/w/{pid}?template_error=1"
            return flash_redirect(back, wrong, "error") if wrong else RedirectResponse(back, status_code=303)
    if wrong:
        return flash_redirect(f"/w/{pid}", wrong, "error")
    return flash_redirect(f"/w/{pid}", said) if said else RedirectResponse(f"/w/{pid}", status_code=303)


def _under(n: dict) -> list[dict]:
    """The items in a folder of the tree and in the folders below it."""
    return n["items"] + [it for c in n["children"] for it in _under(c)]


def _failing(pid: str, name: str, items: list[dict]) -> tuple[dict[str, list[dict]], list[dict]]:
    """What still fails here, by Monitor's rule (its "Still failing", home's card): of each item by its ref, a lakehouse's with its
    maintenance, view refreshes and loads; and what is of no item in the list."""
    refs, of, rest = {it["ref"] for it in items if it.get("ref")}, {}, []
    pipes = {p["id"]: p for p in pl.list_for(pid)}
    for r in mon.failing_now({pid: name}):
        p = pipes.get(r["pipeline_id"])
        lh = re.match(rf"/w/{re.escape(pid)}/lh/(\w+)", r["url"] or "")
        ref = f"pipeline:{r['pipeline_id']}" if p else ""
        if p and ref not in refs and [s["kind"] for s in p["steps"]] == ["notebook"]:
            ref = f"notebook:{p['steps'][0].get('notebook')}"
        elif not p and lh:
            ref = next((it["ref"] for it in items if it["type"] == "lakehouse" and it.get("ref") and (it["url"] or "").endswith(f"/lh/{lh[1]}")), "")
            often = mon.how_long(r)
            what = "maintenance" if r["maintain"] else "refreshing its lake views" if r["kind"] == "lakeview" or r["name"].startswith("Refresh lake views") else r["name"]
            r["said"] = f"{what}, {often}" if often else f"{what} failed"
        if ref in refs:
            of.setdefault(ref, []).append(r)
        else:
            rest.append(r)
    return of, rest


def _last_runs(pid: str, items: list[dict], failing: bool = False) -> dict[str, dict] | None:
    """The last run of every item that runs, by its ref: pipelines and what is one (copy jobs, mirrors, Spark jobs, dataflows,
    alerts), and notebooks by the runs of just that notebook (Run now, its schedule). None: nothing here runs."""
    if not any((it.get("ref") or "").startswith(("pipeline:", "notebook:")) for it in items):
        return {} if failing else None
    try:
        last = mon.latest([pid])
        pipes = pl.list_for(pid)
    except Exception:                              # noqa: BLE001 — the list opens without them
        return None
    out: dict[str, dict] = {}
    for p in pipes:
        if not (rs := last.get(p["id"])):
            continue
        r = {**rs[0], "url": f"/w/{pid}/pipelines/{p['id']}/runs/{rs[0]['run_id']}"}
        refs = [f"pipeline:{p['id']}"]
        if [s["kind"] for s in p["steps"]] == ["notebook"]:
            refs.append(f"notebook:{p['steps'][0].get('notebook')}")
        for ref in refs:
            if ref not in out or (r["start"] or 0) > (out[ref]["start"] or 0):
                out[ref] = r
    return out


@router.get("/w/{pid}", response_class=HTMLResponse)
async def workspace(request: Request, pid: str, folder: int = 0, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    if folder:
        folders.get(pid, folder)                       # (a folder of this workspace)
    items = itm.listed(await itm.workspace_items(user, pid, ws["project-name"]))
    placed = folders.placement(pid)
    fs = folders.all_for(pid)
    here = [it for it in items if (placed.get(it.get("ref")) if placed.get(it.get("ref")) in fs else None) == (folder or None)]
    subs = folders.children(pid, folder or None)
    counts = {}
    for it in items:                                   # items per folder, for the folder rows
        f = placed.get(it.get("ref"))
        counts[f] = counts.get(f, 0) + 1
    for f in fs.values():
        counts[f["id"]] = counts.get(f["id"], 0) + sum(1 for x in fs.values() if x["parent_id"] == f["id"])
    # the folders below this one as a tree, with their items: the list shows them folded, each folder opens in place
    kids: dict = {}
    for f in fs.values():
        kids.setdefault(f["parent_id"], []).append(f)
    inside: dict = {}
    for it in items:
        f = placed.get(it.get("ref"))
        if f in fs:
            inside.setdefault(f, []).append(it)

    def node(f, anc):
        return {"f": f, "anc": anc, "children": [node(c, anc + [f["id"]]) for c in sorted(kids.get(f["id"], []), key=lambda x: x["name"].lower())],
                "items": sorted(inside.get(f["id"], []), key=lambda x: x["name"].lower())}
    tree = [node(f, []) for f in sorted(kids.get(folder or None, []), key=lambda x: x["name"].lower())]
    try:
        failing_of, failing_more = await asyncio.to_thread(_failing, pid, ws["project-name"], items)
    except Exception as e:                             # noqa: BLE001 — the list opens without it
        print(f"studio: what fails in {pid}: {e!r}", flush=True)
        failing_of, failing_more = {}, []
    last_runs = _last_runs(pid, items, bool(failing_of))
    below = [it for n in tree for it in _under(n)]
    failing_more = [] if folder else failing_more
    failing = sum(len(failing_of.get(it.get("ref"), [])) for it in here + below) + len(failing_more)
    groups, builders = (itm.grouped(here), []) if can_write else itm.for_readers(here)
    resp = await page(request, "workspace.html", user, ws=ws, can_write=can_write, items=here, groups=groups, builders=builders, builder_words=itm.contents(builders), failing=failing, failing_of=failing_of, failing_more=failing_more, last_runs=last_runs, all_count=len(items), starred_items=finder.starred_urls(user.sub),
                      subfolders=subs, folder=folder or None, tree=tree, crumbs_path=folders.path(pid, folder or None),
                      folder_counts=counts, move_targets=folders.tree(pid), item_types={**itm.TYPES, **itm.LIST_TYPES}, item_groups=itm.GROUPS, list_groups=itm.LIST_GROUPS if can_write else itm.READER_FILTERS, group_of=itm.GROUP_OF, binned=len(recycle.list_for(pid)),
                      has_realtime=rt.info(pid) is not None, member=await svc.is_member(user, pid))
    resp.set_cookie(FOLDER_COOKIE, f"{pid}:{folder or 0}", max_age=3600, path="/", secure=True, samesite="lax")
    return resp


@router.post("/w/{pid}/folders")
async def folder_create(pid: str, name: str = Form(...), parent: int = Form(0), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        folders.create(pid, parent or None, name)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}?folder={parent}" if parent else f"/w/{pid}", str(e), "error")
    return flash_redirect(f"/w/{pid}?folder={parent}" if parent else f"/w/{pid}", f"Folder {name.strip()} created.")


@router.post("/w/{pid}/folders/{fid}/rename")
async def folder_rename(pid: str, fid: int, name: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    parent = folders.get(pid, fid)["parent_id"]
    back = f"/w/{pid}?folder={parent}" if parent else f"/w/{pid}"
    try:
        old = folders.rename(pid, fid, name)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"Renamed {old} to {name.strip()}.")


@router.post("/w/{pid}/folders/{fid}/delete")
async def folder_delete(pid: str, fid: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    parent = folders.get(pid, fid)["parent_id"]
    back = f"/w/{pid}?folder={parent}" if parent else f"/w/{pid}"
    try:
        name = folders.delete(pid, fid)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, f"Deleted folder {name}; what was in it moved up a level.")


@router.post("/w/{pid}/items/move")
async def item_move(pid: str, ref: str = Form(...), to: int = Form(0), back: int = Form(0),
                    return_to: str = Form(""), user: User = Depends(current_user)):
    """Move an item (or a folder: ref "folder:<id>") into folder `to` (0: the top); back to the
    folder `back` was showing, or to `return_to` (a page of this workspace: the item's own)."""
    await _writer(user, pid)
    if return_to.startswith(f"/w/{pid}/") and "//" not in return_to and "\\" not in return_to:
        back_url = return_to
    else:
        back_url = f"/w/{pid}?folder={back}" if back else f"/w/{pid}"
    dest = folders.path(pid, to or None)
    where = " / ".join(f["name"] for f in dest) or "the top level"
    try:
        if ref.startswith("folder:"):
            folders.move_folder(pid, int(ref.split(":", 1)[1]), to or None)
        else:
            ws = await _workspace(user, pid)
            if not any(it.get("ref") == ref for it in await itm.workspace_items(user, pid, ws["project-name"])):
                raise ApiError("That isn't an item of this workspace.")
            folders.place(pid, ref, to or None)
    except (ApiError, ValueError) as e:
        return flash_redirect(back_url, str(e), "error")
    return flash_redirect(back_url, f"Moved to {where}.")
