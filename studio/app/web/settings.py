"""A workspace's environment and settings, export and import, its items (deleted, marked, renamed), members' roles and event and Kafka keys."""
import re
from fastapi import APIRouter, Depends, Form, Request, File, UploadFile
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from .. import (
    datagov, environments, monitoring, wsevents, eventkeys, kafkakeys, bundle, folders, jobs, marks, people, db, items as itm, nbstore,
    pipelines as pl, realtime as rt, recycle, services as svc, directory, groups, wsrequests)
from ..directory import manage as dir_manage
from ..auth import User, current_user
from ..services import ApiError
from .common import _endpoints, _job_part, _workspace, _writer, flash_redirect, page

router = APIRouter()


@router.get("/w/{pid}/environment", response_class=HTMLResponse)
async def environment_page(request: Request, pid: str, saved: int = 0, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    try:
        text = (await nbstore.read(pid, "requirements.txt"))[0].decode()
    except FileNotFoundError:
        text = ""
    try:
        spark = (await nbstore.read(pid, "spark-defaults.conf"))[0].decode()
    except FileNotFoundError:
        spark = ""
    envs = await environments.listing(pid)
    return await page(request, "environment.html", user, ws=ws, text=text, spark=spark, can_write=can_write, saved=saved,
                      libraries=_entries(text), settings=_entries(spark), envs=[{**e, "names": _entries(e["requirements"])} for e in envs])


def _entries(text: str) -> list[str]:
    """What a list of libraries or Spark settings holds, for one line: without comments and pip's options."""
    lines = (ln.split(" #")[0].strip() for ln in text.splitlines())
    return [ln for ln in lines if ln and not ln.startswith(("#", "-"))]


@router.post("/w/{pid}/environment")
async def environment_save(pid: str, text: str = Form(""), spark: str = Form(None), user: User = Depends(current_user)):
    await _writer(user, pid)
    text = environments.clean(text)
    conf = None if spark is None else pl.spark_defaults(spark)          # (checked first: nothing is saved when it's refused)
    await nbstore.write(pid, "requirements.txt", text.encode())
    if conf is not None:
        had = any(f["name"] == "spark-defaults.conf" for f in await nbstore.list_files(pid))
        if conf.strip() or had:                        # (emptied: an empty file, which means none)
            await nbstore.write(pid, "spark-defaults.conf", conf.encode())
    return RedirectResponse(f"/w/{pid}/environment?saved=1", status_code=303)


@router.post("/w/{pid}/environment/named")
async def environment_named(pid: str, name: str = Form(...), text: str = Form(""), do: str = Form("save"), user: User = Depends(current_user)):
    """Save a named environment, resolve its versions again (do=relock), or delete it (do=delete)."""
    await _writer(user, pid)
    try:
        if do == "delete":
            await environments.remove(user, pid, name)
            return flash_redirect(f"/w/{pid}/environment", f"{name} deleted.")
        await environments.save(pid, name, text, by=user.username, relock=do == "relock")
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/environment", str(e), "error")
    return flash_redirect(f"/w/{pid}/environment#env-{name.strip()}", f"{name.strip()} saved. The next run or notebook that uses it installs and locks its versions."
                          if do != "relock" else f"{name.strip()}: the next run or notebook that uses it looks for newer versions, and locks those.")


@router.get("/w/{pid}/settings", response_class=HTMLResponse)
async def settings_page(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    try:
        members = await svc.members(user, pid)
    except ApiError:
        members = None
    try:
        actions = (await svc.lk(user, "GET", "/project/actions", pid)).get("allowed-actions", [])
        can_manage = any((a.get("action") if isinstance(a, dict) else a) == "read_grants" for a in actions) \
            and members is not None
    except ApiError:
        can_manage = False
    _, can_write = await nbstore.access(user, pid)
    writers = {m["id"] for m in members or [] if m["role"] in ("admin", "member", "contributor")}
    left_keys = eventkeys.left_behind(pid, writers) if can_manage else []
    left_kafka = kafkakeys.left_behind(pid, writers) if can_manage else []
    all_keys = eventkeys.all_for(pid) if can_manage else []
    all_kafka = kafkakeys.list_for(pid) if can_manage else []
    made = db.q("select sub, created_at from workspace_owners where project_id=?", pid)
    if made:                                             # (by name: a member's, else as the sign-in knows them)
        known = next((m["name"] for m in members or [] if m["id"] == f"oidc~{made[0]['sub']}"), None) or (await people.label(made[0]["sub"]) or ("",))[0]
        made = {"by": known or "a person who left", "at": made[0]["created_at"]}
    return await page(request, "settings.html", user, made=made or None, ws=ws, members=members, can_manage=can_manage, joins=wsrequests.open_joins(pid) if can_manage else [], proposal=wsrequests.proposal(pid), invites_open=people.pending_for(pid) if can_manage else [], events_on=wsevents.enabled(pid), realtime_on=rt.info(pid) is not None, monitored=monitoring.get(pid), lakehouses_here=await _endpoints(user, pid), left_keys=left_keys, left_kafka=left_kafka, all_keys=all_keys, all_kafka=all_kafka,
                      aliases=svc.aliases(pid), renamed=request.query_params.get("renamed"),
                      can_write=can_write, roles=list(svc.ROLE_GRANTS),
                      invite=people.take(user.sub, request.query_params.get("notice")), identity=pl.identity(pid), realtime=rt.info(pid),
                      domains=datagov.domains(), ws_domain=(d := datagov.domain_of(pid)),
                      domain_free=not d or user.kind == "admin" or "owner" in datagov.roles_of(user.sub).get(d["id"], set()),
                      group_roles=dir_manage.group_roles(pid), all_groups=groups.listing(), dir_on=directory.CONNECTED,
                      dir_name=directory.NAME, dir_source=directory.SOURCE)


@router.get("/w/{pid}/export")
async def export_workspace(pid: str, user: User = Depends(current_user)):
    ws = await _writer(user, pid)          # (it holds what only writers see: saved outputs, step headers, alert webhooks)
    data = await bundle.export(user, pid, ws["project-name"])
    fname = re.sub(r"[^\w.-]+", "_", ws["project-name"]).strip("_") or "workspace"
    return Response(data, media_type="application/zip",
                    headers={"Content-Disposition": f'attachment; filename="{fname}.poldrix.zip"'})


@router.post("/w/{pid}/import", response_class=HTMLResponse)
async def import_workspace(request: Request, pid: str, file: UploadFile = File(...), suffix: str = Form(""),
                           renames: str = Form(""), overwrite: bool = Form(False),
                           user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    data = await file.read(bundle.MAX_BUNDLE + 1)
    log = await bundle.import_(user, pid, ws["project-name"], data, suffix, renames, overwrite)
    return await page(request, "imported.html", user, ws=ws, log=log)


@router.get("/jobs/{jid}", response_class=HTMLResponse)
async def job_badge(request: Request, jid: int, user: User = Depends(current_user)):
    j = jobs.get(jid)
    # a live workspace they have a role in, as Monitor: not one a shared table or a shortcut's source puts in Lakekeeper's list
    if not j or not any(w["project-id"] == j["project_id"] for w in await svc.workspaces(user)) or not await svc.in_workspace(user, j["project_id"]):
        raise ApiError("No such job.")
    return _job_part(request, j)


@router.post("/w/{pid}/items/delete")
async def delete_item(pid: str, ref: str = Form(...), back: int = Form(0), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:                                         # back to the folder the list was showing
        folders.get(pid, back) if back else None
    except ApiError:
        back = 0
    url = f"/w/{pid}?folder={back}" if back else f"/w/{pid}"
    try:
        name = await itm.delete(user, pid, ref)
        return flash_redirect(url, f"Removed the shortcut {name}; its source is untouched." if ref.startswith("shortcut:")
                              else f"Deleted {name}: in the recycle bin for {recycle.KEEP_DAYS} days.")
    except ApiError as e:
        return flash_redirect(url, str(e), "error")


@router.post("/w/{pid}/items/mark")
async def mark_item(pid: str, ref: str = Form(...), state: str = Form(""), tags: str = Form(""), return_to: str = Form(""),
                    tags_only: str = Form(""), user: User = Depends(current_user)):
    """Endorsement and tags (marks.py)."""
    await _writer(user, pid)
    back = return_to if return_to.startswith(f"/w/{pid}") and "\\" not in return_to else f"/w/{pid}"
    try:
        if tags_only:                                       # (the endorsement as it is now, not as the page had it)
            state = marks.get(pid, ref)["state"]
        marks.save(pid, ref, state, tags, user.username, datagov.may_assign(await datagov.powers(user, pid, ref)))
        await datagov.after_certified(pid, ref, user)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return flash_redirect(back, "Saved.")


@router.post("/w/{pid}/items/rename")
async def rename_item(pid: str, ref: str = Form(...), name: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        r = await itm.rename(user, pid, ref, name)
        msg = f"Renamed {r['old']} to {r['new']}." + (
            f" Updated the pipelines that use it: {', '.join(r['pipelines_updated'])}." if r.get("pipelines_updated") else "")
        return flash_redirect(f"/w/{pid}", msg)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}", str(e), "error")


@router.post("/w/{pid}/rename")
async def rename_workspace(pid: str, name: str = Form(...), user: User = Depends(current_user)):
    from urllib.parse import quote
    await _workspace(user, pid)
    try:
        old = await svc.rename_workspace(user, pid, name)
    except ApiError as e:
        msg = str(e)
        if "403" in msg or "Forbidden" in msg:
            msg = "Only workspace admins can rename it."
        return flash_redirect(f"/w/{pid}/settings#tab-general", msg[:300], "error")
    return RedirectResponse(f"/w/{pid}/settings?renamed={quote(old)}#tab-general", status_code=303)


@router.post("/w/{pid}/group-roles")
async def group_role(pid: str, group: str = Form(...), role: str = Form(""), user: User = Depends(current_user)):
    """Settings › Members › Groups: a role for everybody in a group (directory/engine.py: given and taken away as people join
    and leave)."""
    await _workspace(user, pid)
    try:
        r = await dir_manage.set_group_role(user, pid, group, role or None)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/settings#group-roles", str(e), "error")
    return flash_redirect(f"/w/{pid}/settings#group-roles",
                          f"{r['group']}: {r['role'] or 'no role'} here; its {r['members']} {'person gets' if r['members'] == 1 else 'people get'} "
                          "it within a minute." if r["role"] else f"{r['group']} has no role here now: the roles it gave go within a minute.")


@router.post("/w/{pid}/members/role")
async def member_role(pid: str, member: str = Form(...), role: str = Form(...),
                      user: User = Depends(current_user)):
    await _workspace(user, pid)
    await svc.set_role(user, pid, member, role)
    return RedirectResponse(f"/w/{pid}/settings#tab-members", status_code=303)


@router.post("/w/{pid}/kafkakeys/{kid}/{what}")
async def left_kafka_key(pid: str, kid: str, what: str, user: User = Depends(current_user)):
    """Settings → Kafka keys whose maker left: keep (stop asking) or revoke."""
    await _workspace(user, pid)
    await svc.require(user, pid, "read_grants", "decide about Kafka keys")
    if what not in ("keep", "revoke"):
        raise ApiError("Keep or revoke.")
    kafkakeys.keep(pid, kid) if what == "keep" else await kafkakeys.revoke(pid, kid)
    return RedirectResponse(f"/w/{pid}/settings#tab-keys", status_code=303)


@router.post("/w/{pid}/realtime/retire")
async def retire_kafka_password(pid: str, user: User = Depends(current_user)):
    """Settings → Real-time: a new password for the workspace's own Kafka user (the old one was shown before Kafka keys)."""
    await _workspace(user, pid)
    await svc.require(user, pid, "read_grants", "retire the shared Kafka password")
    await kafkakeys.retire_shared_password(pid)
    return RedirectResponse(f"/w/{pid}/settings#realtime", status_code=303)


@router.post("/w/{pid}/eventkeys/{kid}/{what}")
async def left_key(pid: str, kid: str, what: str, user: User = Depends(current_user)):
    """Settings › Event keys: keep one whose maker left (stop asking), or revoke any."""
    await _workspace(user, pid)
    await svc.require(user, pid, "read_grants", "decide about event keys")
    k = db.q("select stream from event_keys where project_id=? and id=?", pid, kid)
    if not k or what not in ("keep", "revoke"):
        raise ApiError("That key is gone already.")
    eventkeys.keep(pid, kid) if what == "keep" else eventkeys.revoke(pid, k[0]["stream"], kid)
    return RedirectResponse(f"/w/{pid}/settings#tab-keys", status_code=303)


@router.post("/w/{pid}/members/remove")
async def member_remove(pid: str, member: str = Form(...), user: User = Depends(current_user)):
    await _workspace(user, pid)
    await svc.remove_member(user, pid, member)
    return RedirectResponse(f"/w/{pid}/settings#tab-members", status_code=303)
