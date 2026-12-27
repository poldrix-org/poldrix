"""Platform admin: people, groups, workspaces, and the API page."""
import asyncio
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import config, datagov, audit, groups, leaving, people, db, recycle, services as svc, rest, status as platform_status, tablesecurity
from ..auth import User, current_user
from ..services import ApiError
from .common import _admin, flash_redirect, page
from .workspaces import _workspace_info

router = APIRouter()


# ── platform admin: people (docs/onboarding.md) ──


@router.get("/admin")
async def admin_home(user: User = Depends(current_user)):
    """The first tab: what's running. (People and what else changes things ask for a recent sign-in; looking doesn't.)"""
    platform_status.require_admin(user)
    return RedirectResponse("/admin/status", status_code=303)


@router.get("/admin/people", response_class=HTMLResponse)
async def admin_page(request: Request, user: User = Depends(current_user)):
    _admin(user)
    from .. import directory
    from ..directory import manage
    notice = people.take(user.sub, request.query_params.get("notice")) or {}
    return await page(request, "admin.html", user, people=await leaving.with_counts(await people.people()), mail=people.mail_enabled(),
                      directory=manage.status() if directory.CONNECTED else None, dir_source=directory.SOURCE,
                      default_quota=svc.DEFAULT_WORKSPACE_QUOTA, scim_token=notice.get("scim_token"),
                      invite=notice if "invited" in notice or "added" in notice else None)


@router.get("/admin/people/{sub}/hand-over", response_class=HTMLResponse)
async def admin_hand_over(request: Request, sub: str, to: str = "", user: User = Depends(current_user)):
    """What's in someone's name (tables, products, roles in domains) and, once `to` is picked, what would go to whom. Changes nothing."""
    _admin(user)
    people._sub_or_raise(sub)
    who, error = None, ""
    if to.strip():
        try:
            who = await leaving.receiver(sub, to)
        except ApiError as e:
            error = str(e)
    return await page(request, "admin_hand_over.html", user, p=await leaving.name_of(sub), plan=await leaving.plan(user, sub), to=to.strip(), who=who, error=error,
                      result=people.take(user.sub, request.query_params.get("notice")))


@router.post("/admin/people/{sub}/hand-over")
async def admin_hand_over_do(sub: str, to: str = Form(...), mark: str = Form(...), deleted: str = Form(""), user: User = Depends(current_user)):
    """Hand it over, as the page showed it."""
    _admin(user)
    people._sub_or_raise(sub)
    back = f"/admin/people/{sub}/hand-over"
    try:
        res = await leaving.hand_over(user, sub, to, mark, bool(deleted))
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return RedirectResponse(f"{back}?notice={people.stash(user.sub, res)}", status_code=303)


# ── platform admin: groups, for row and column security (groups.py) ──
@router.get("/admin/groups", response_class=HTMLResponse)
async def admin_groups(request: Request, user: User = Depends(current_user)):
    _admin(user)
    error = ""
    try:                                                  # (as Keycloak has them now, not as of the last minute)
        if await groups.sync():
            await tablesecurity.groups_changed()
    except ApiError as e:
        error = f"{e} Showing the groups as Studio last read them."
    try:
        names = {w["project-id"]: w["project-name"] for w in (await svc.lk(await svc._ops(), "GET", "/project-list"))["projects"]}
    except ApiError:
        names = {}
    gs = groups.listing()
    from .. import directory
    from ..directory import manage
    found, dir_q = None, request.query_params.get("dir_q", "").strip()
    if directory.CONNECTED and dir_q:
        try:
            found = await manage.search_groups(dir_q)
        except ApiError as e:
            error, found = str(e), []
    linked = {r["group_id"]: r for r in manage.status()["groups"]} if directory.CONNECTED else {}
    return await page(request, "admin_groups.html", user, groups=gs, used=groups.used_in(), workspaces=names, error=error,
                      dir_on=directory.CONNECTED, dir_label=directory.LABEL, dir_name=directory.NAME, dir_q=dir_q,
                      dir_found=found, dir_linked=linked,
                      domains=datagov.domains(), greqs=groups.requests(),
                      people=[p for p in await people.people() if p["enabled"]])


def _back(gid: str = "") -> str:
    return "/admin/groups" + (f"#g-{gid}" if gid else "")


@router.post("/admin/groups")
async def admin_group_create(name: str = Form(...), user: User = Depends(current_user)):
    _admin(user)
    try:
        g = await groups.create(user, name)
    except ApiError as e:
        return flash_redirect(_back(), str(e), "error")
    return flash_redirect(_back(g["id"]), f"Group {g['name']} made: add its people, then name it in a table's row rules or masks.")


@router.post("/admin/groups/bring-in")
async def admin_group_bring_in(dir_group: str = Form(...), name: str = Form(""), user: User = Depends(current_user)):
    """A group that follows a directory group (directory/manage.py): its members come from the directory, within a minute."""
    _admin(user)
    from ..directory import manage
    try:
        g = await manage.bring_in(user, dir_group, name.strip())
    except ApiError as e:
        return flash_redirect(_back(), str(e), "error")
    return flash_redirect(_back(g["id"]), f"{g['name']} follows the directory group {g['dir_name']}: its members arrive within a "
                          "minute (people who have an account on the platform).")


@router.post("/admin/directory/sync")
async def admin_directory_sync(user: User = Depends(current_user)):
    _admin(user)
    from ..directory import engine
    try:
        res = await engine.sync_once()
    except Exception as e:                                         # noqa: BLE001 — shown to the admin as it is
        return flash_redirect("/admin/people#directory", f"Applying the directory failed: {e}", "error")
    return flash_redirect("/admin/people#directory", f"Directory applied: {res.get('accounts_made', 0)} accounts made, "
                          f"{res.get('people_changes', 0)} account changes, {res.get('group_changes', 0)} group member changes, "
                          f"{res.get('grant_changes', 0)} workspace role changes, {res.get('domain_role_changes', 0)} domain role changes.")


@router.post("/admin/directory/scim-token")
async def admin_scim_token(user: User = Depends(current_user)):
    """A new SCIM token for the directory, shown once (the one before stays valid until the next is made, or it's retired)."""
    _admin(user)
    from ..directory import scim
    try:
        res = scim.make_token(user)
    except ApiError as e:
        return flash_redirect("/admin/people#directory", str(e), "error")
    return RedirectResponse(f"/admin/people?notice={people.stash(user.sub, {'scim_token': res})}#directory", status_code=303)


@router.post("/admin/directory/scim-token/{tid}/retire")
async def admin_scim_token_retire(tid: int, user: User = Depends(current_user)):
    _admin(user)
    from ..directory import scim
    try:
        scim.retire_token(user, tid)
    except ApiError as e:
        return flash_redirect("/admin/people#directory", str(e), "error")
    return flash_redirect("/admin/people#directory", "Token retired: the directory can't use it any more.")


@router.post("/admin/directory/todos/done")
async def admin_directory_todo_done(key: str = Form(...), user: User = Depends(current_user)):
    _admin(user)
    from ..directory import engine
    engine.done(key, user.username)
    audit.record(user.username, user.sub, "studio", "Directory to-do done", detail={"key": key})
    return flash_redirect("/admin/people#directory", "Marked as done.")


@router.post("/admin/groups/{gid}/rename")
async def admin_group_rename(gid: str, name: str = Form(...), group: str = Form(""), user: User = Depends(current_user)):
    _admin(user)
    try:
        g = await groups.rename(user, gid, name)
    except ApiError as e:
        return flash_redirect(_back(gid), str(e), "error")
    audit.renamed(group, g["name"])
    return flash_redirect(_back(gid), f"Renamed to {g['name']}: the rules that name it keep holding.")


@router.post("/admin/groups/{gid}/delete")
async def admin_group_delete(gid: str, group: str = Form(""), user: User = Depends(current_user)):
    _admin(user)
    try:
        g = await groups.delete(user, gid)
    except ApiError as e:
        return flash_redirect(_back(gid), str(e), "error")
    return flash_redirect(_back(), f"Group {g['name']} deleted.")


@router.post("/admin/groups/{gid}/domain")
async def admin_group_domain(gid: str, domain: str = Form(""), user: User = Depends(current_user)):
    _admin(user)
    try:
        g = groups.set_domain(user, gid, domain or None)
    except ApiError as e:
        return flash_redirect(_back(gid), str(e), "error")
    d = groups.domain(g)
    return flash_redirect(_back(gid), f"{g['name']} is {d['name']}'s now: its owners shape it, its members change by proposal." if d
                          else f"{g['name']} is platform-wide now: platform admins change it.")


@router.post("/admin/groups/{gid}/members")
async def admin_group_add(gid: str, email: str = Form(...), group: str = Form(""), user: User = Depends(current_user)):
    _admin(user)
    try:
        r = await groups.add_member(user, gid, email)
    except ApiError as e:
        return flash_redirect(_back(gid), str(e), "error")
    if r.get("proposed"):
        return flash_redirect(_back(gid), f"Proposed adding {r['person']} to {r['group']}: one of its domain's owners or stewards answers (not you).")
    return flash_redirect(_back(gid), f"{r['added']} is in {r['group']} now: the rules that name it hold for them from the next query.")


@router.post("/admin/groups/{gid}/members/remove")
async def admin_group_remove(gid: str, email: str = Form(...), group: str = Form(""), user: User = Depends(current_user)):
    _admin(user)
    try:
        r = await groups.remove_member(user, gid, email)
    except ApiError as e:
        return flash_redirect(_back(gid), str(e), "error")
    if r.get("proposed"):
        return flash_redirect(_back(gid), f"Proposed taking {r['person']} out of {r['group']}: one of its domain's owners or stewards answers (not you).")
    return flash_redirect(_back(gid), f"{r['removed']} is out of {r['group']}: its rules no longer hold for them, from the next query.")


async def _name_admins(info: dict[str, dict]):
    """Who to call: each workspace's admins by name (admin_names), and whether only service accounts administer it (admin_service)."""
    try:
        ops = await svc._ops()
        users = {u["id"]: u for u in (await svc.lk(ops, "GET", "/user", params={"pageSize": 1000}))["users"]}
    except Exception:                                    # noqa: BLE001 — the page says how many instead
        return
    service = lambda m: (u := users.get(m)) is not None and (u.get("user-type", "human") != "human" or (u.get("name") or "").startswith("service-account-"))  # noqa: E731
    unknown = {m for d in info.values() for m in d.get("admin_ids") or [] if m not in users}
    gate = asyncio.Semaphore(8)

    async def ask(m):                                    # (not signed in yet: a directory's people are in Keycloak before)
        async with gate:
            return m, await people.label(m.split("~", 1)[-1])
    asked = dict(await asyncio.gather(*(ask(m) for m in sorted(unknown)[:50])))

    async def one(pid, d):
        if d.get("admin_ids") is None:
            return
        persons = [m for m in d["admin_ids"] if not service(m)]
        d["admin_names"] = sorted((users[m].get("name") or users[m].get("email") or m) if m in users else (asked.get(m) or ("an unknown account",))[0] for m in persons)
        d["admin_service"] = not persons and bool(d["admin_ids"])
        if not d["admin_ids"]:                           # (roles() leaves the platform's own accounts out: is one of them its admin?)
            async with gate:
                try:
                    a = (await svc.lk(ops, "GET", "/permissions/project/assignments", pid))["assignments"]
                    d["admin_service"] = any(x.get("type") == "project_admin" and "user" in x for x in a)
                except Exception:                        # noqa: BLE001
                    pass
    await asyncio.gather(*(one(pid, d) for pid, d in info.items()))


async def _whom_to_call(info: dict[str, dict], user: User):
    """A workspace no person of its own administers (nobody, a service account, or only the platform's first account): the owners of
    its domain (call), and whether that account is its only admin (platform_only). An owner who's disabled can't be called."""
    first = {user.sub} if user.username == config.ADMIN_USER else {r["sub"] for r in db.q("select distinct sub from sessions where username=?", config.ADMIN_USER)} \
        or {r["sub"] for r in db.q("select sub from audit where who=? and sub != '' order by at desc limit 1", config.ADMIN_USER)}
    alone = {pid for pid, d in info.items() if d.get("admin_ids") is not None and not {m.split("~", 1)[-1] for m in d["admin_ids"]} - first
             or d.get("admin_service")}
    if not alone:
        return
    try:
        away = {p["sub"] for p in await people.people() if not p["enabled"]}
    except Exception:                                    # noqa: BLE001 — (Keycloak away: every owner is named)
        away = set()
    domains = {d["id"]: d for d in datagov.domains()}
    of = {r["project_id"]: domains.get(r["domain_id"]) for r in db.q("select project_id, domain_id from workspace_domains")}
    for pid in alone:
        d, dom = info[pid], of.get(pid)
        d["platform_only"] = bool(d.get("admin_names")) and not d.get("admin_service")
        d["domain"] = dom["name"] if dom else ""
        d["call"] = [datagov.label(p) for p in (dom["owners"] if dom else []) if p["sub"] not in away | first]


@router.get("/admin/workspaces", response_class=HTMLResponse)
async def admin_workspaces(request: Request, user: User = Depends(current_user)):
    """Every workspace, those whose last run failed first: admins, members, contents, table sizes, last run (view only)."""
    _admin(user)
    # every one, as the platform: a platform admin who isn't a member sees it too (that's what Join as admin is for)
    gone = recycle.workspaces()
    wss = [w for w in (await svc.lk(await svc._ops(), "GET", "/project-list"))["projects"] if w["project-id"] not in gone]
    info = await _workspace_info(user, wss)
    await _name_admins(info)
    await _whom_to_call(info, user)
    sizes = {r["project_id"]: (r["b"], r["n"]) for r in db.q(
        "select l.project_id, sum(t.bytes) b, count(*) n from table_maintenance t join lakehouses l on l.catalog = t.catalog group by l.project_id")}
    from .. import wslimits
    return await page(request, "admin_workspaces.html", user, info=info, sizes=sizes,
                      workspaces=sorted(wss, key=lambda w: (((info[w["project-id"]].get("last") or {}).get("status") != "failed"), w["project-name"].lower())),
                      limits=wslimits.all_(), every=(wslimits.all_().get("*") or {}).get("runs"), slots=wslimits.SLOTS,
                      message=request.query_params.get("done", "") in ("joined", "deleted", "limit") and request.query_params.get("done"))


@router.post("/admin/workspaces/{pid}/limit")
async def admin_workspace_limit(pid: str, runs: str = Form(""), user: User = Depends(current_user)):
    """Surge protection: runs at once for a workspace, or for every workspace (pid "*"); "" removes the setting."""
    from .. import wslimits
    _admin(user)
    try:
        wslimits.set_(pid, int(runs) if runs.strip() else None, user.username)
    except ValueError:
        raise ApiError("Runs at once: a number.") from None
    audit.record(user.username, user.sub, "studio", "Set the runs a workspace may have at once" if pid != "*" else "Set the runs every workspace may have at once",
                 pid if pid != "*" else "", detail={"runs": runs or "default"})
    return RedirectResponse("/admin/workspaces?done=limit", status_code=303)


@router.post("/admin/workspaces/{pid}/join")
async def admin_workspace_join(pid: str, reason: str = Form(...), user: User = Depends(current_user)):
    """A platform admin becomes an admin of a workspace (Fabric admin portal: workspace access), with a reason: for one whose admins
    are gone, or to help. Recorded in the audit log and the workspace's history, and the workspace's admins hear of it."""
    _admin(user)
    reason = " ".join((reason or "").split())[:300]
    if len(reason) < 8:
        raise ApiError("Say why (a few words): it goes into the audit log, and to the workspace's admins.")
    names = await datagov.workspace_names(pid)          # (the platform's list: an admin acts on any workspace)
    if pid not in names:
        raise ApiError("No such workspace.")
    ops = await svc._ops()
    if (await svc.roles(ops, pid)).get(user.lakekeeper_id) == "admin":
        raise ApiError("You're an admin there already.")
    await svc.add_member(ops, pid, user.lakekeeper_id, "admin")
    svc.forget_access()
    audit.record(user.username, user.sub, "studio", "Joined a workspace as platform admin", pid, names[pid], detail={"reason": reason})
    try:
        from .. import mailer
        admins = {m for m, r in (await svc.roles(ops, pid)).items() if r == "admin" and m != user.lakekeeper_id}
        to = [u["email"] for u in await svc.known_users(ops) if u.get("id") in admins and u.get("email")]
        if to and mailer.enabled():
            await mailer.send(pid, to, f"A platform admin joined {names[pid]} as admin",
                              f"{user.username} (a platform admin) made themselves an admin of {names[pid]}.\n\nWhy: {reason}")
    except Exception:                                        # noqa: BLE001 — no mail set up: the audit log has it
        pass
    return RedirectResponse("/admin/workspaces?done=joined", status_code=303)


@router.post("/admin/workspaces/{pid}/delete")
async def admin_workspace_delete(pid: str, confirm_name: str = Form(...), user: User = Depends(current_user)):
    """A platform admin deletes a workspace: into the recycle bin, as when its admins do (its admins can restore it)."""
    _admin(user)
    names = await datagov.workspace_names(pid)          # (the platform's list: an admin acts on any workspace)
    if pid not in names:
        raise ApiError("No such workspace.")
    if confirm_name.strip() != names[pid]:
        raise ApiError("Type the workspace's name to confirm.")
    await recycle.workspace(await svc._ops(), pid, names[pid])
    audit.record(user.username, user.sub, "studio", "Deleted a workspace as platform admin", pid, names[pid])
    return RedirectResponse("/admin/workspaces?done=deleted", status_code=303)


def _arg_type(v: dict) -> str:
    """A JSON schema's type in words: text, a number, true or false, a list, an object (or several)."""
    words = {"string": "text", "integer": "a whole number", "number": "a number", "boolean": "true or false", "array": "a list", "object": "an object"}
    ts = [v.get("type")] if v.get("type") else [x.get("type") for x in v.get("anyOf", []) if x.get("type")]
    return " or ".join(dict.fromkeys(words.get(t, t) for t in ts if t != "null")) or "anything"


@router.get("/api", response_class=HTMLResponse)
async def api_page(request: Request, user: User = Depends(current_user)):
    """The REST API and the command line for people: what there is, how to call it (rest.py)."""
    groups: dict = {}
    for t in await rest.tools():
        ann = t.annotations
        groups.setdefault(rest._group(t.name), []).append({
            "name": t.name, "summary": (t.description or "").strip().split("\n")[0], "description": t.description or "",
            "read_only": bool(ann and ann.read_only_hint), "destructive": bool(ann and ann.destructive_hint),
            "args": [{"name": k, "type": _arg_type(v), "required": k in (t.input_schema.get("required") or []),
                      "default": v.get("default"), "about": v.get("description") or ""}
                     for k, v in (t.input_schema.get("properties") or {}).items()]})
    order = ["Workspaces", "Lakehouses", "Pipelines and notebooks", "Real-time", "Reports", "Governance", "AI and data science", "More"]
    return await page(request, "api.html", user, groups=[(g, groups[g]) for g in order if g in groups], n=sum(len(v) for v in groups.values()))
