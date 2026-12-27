"""A workspace's shortcuts, connections and mirrored databases."""
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from .. import (
    datagov, audit, shortcuts, connections as cn, items as itm, lakefiles, nbstore, pipelines as pl, realtime as rt, recycle,
    services as svc, sourceguard)
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _workspace, _writer, flash_redirect, page

router = APIRouter()


# ── a workspace's shortcuts, on one page (shortcuts.py) ──
async def _shortcut_rows(user, pid):
    lhs = [lh["name"] for lh in await svc.lakehouses(user, pid)]          # (the lakehouses this person may read, as the item list)
    raw = shortcuts.of_lakehouses(lhs)
    names = await datagov.workspace_names()
    return raw, [shortcuts.describe(pid, s, names) for s in raw]


@router.get("/w/{pid}/shortcuts", response_class=HTMLResponse)
async def shortcuts_page(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    _, rows = await _shortcut_rows(user, pid)
    known = shortcuts.cached(user, pid)
    groups: dict = {}
    for r in sorted(rows, key=lambda r: (r["group"].lower(), r["here"].lower())):
        r["health"] = known.get(r["key"])
        groups.setdefault(r["group"], []).append(r)
    return await page(request, "shortcuts.html", user, ws=ws, can_write=can_write, groups=groups, count=len(rows),
                      sources=sorted({r["to"]["workspace"] for r in rows}, key=str.lower), states=shortcuts.STATES,
                      into=sorted({r["lakehouse"] for r in rows}), checked=bool(rows) and all(r["health"] for r in rows),
                      notice=request.query_params.get("notice"))


@router.get("/w/{pid}/shortcuts/status")
async def shortcuts_status(pid: str, fresh: int = 0, user: User = Depends(current_user)):
    """{key: {state, label, note}} of the workspace's shortcuts, as this person reads them (the page asks after it loads)."""
    await _workspace(user, pid)
    raw, _ = await _shortcut_rows(user, pid)
    got = await shortcuts.check(user, pid, raw, bool(fresh))
    return {k: {**v, "label": shortcuts.STATES[v["state"]][0], "todo": shortcuts.STATES[v["state"]][1]} for k, v in got.items()}


@router.post("/w/{pid}/shortcuts/remove")
async def shortcuts_remove(request: Request, pid: str, user: User = Depends(current_user)):
    """Remove one or more shortcuts (ref "shortcut:<lakehouse>:<kind>:<path>", repeated): the same as the item's Delete,
    never the source's data."""
    await _writer(user, pid)
    refs = [r for r in (await request.form()).getlist("ref") if str(r).startswith("shortcut:")][:500]
    if not refs:
        return flash_redirect(f"/w/{pid}/shortcuts", "Choose the shortcuts to remove.", "error")
    done, failed = [], []
    for ref in refs:
        try:
            done.append(await itm.delete(user, pid, ref))
            if len(refs) > 1:                         # (the request's own entry names the first only)
                audit.record(user.username, user.sub, "studio", "Removed a shortcut", pid, ref.removeprefix("shortcut:"))
        except ApiError as e:
            failed.append(f"{ref.split(':', 3)[-1]}: {e}")
    if failed:
        return flash_redirect(f"/w/{pid}/shortcuts", (f"Removed {len(done)}; " if done else "") + "not removed: " + "; ".join(failed), "error")
    return flash_redirect(f"/w/{pid}/shortcuts", f"Removed the shortcut {done[0]}; its source is untouched." if len(done) == 1
                          else f"Removed {len(done)} shortcuts; their sources are untouched.")


@router.post("/w/{pid}/shortcuts/heal")
async def shortcuts_heal(pid: str, ref: str = Form(...), user: User = Depends(current_user)):
    """Make a stale table shortcut again with its source's columns now (shortcuts.remake)."""
    await _writer(user, pid)
    try:
        name = await shortcuts.heal(user, pid, ref.removeprefix("shortcut:"))
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/shortcuts", str(e), "error")
    return flash_redirect(f"/w/{pid}/shortcuts", f"Made {name} again with its source's columns.")


@router.get("/w/{pid}/connections", response_class=HTMLResponse)
async def connections_page(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    try:                                                  # (workspace admins decide which connections functions may use)
        actions = (await svc.lk(user, "GET", "/project/actions", pid)).get("allowed-actions", [])
        can_manage = any((a.get("action") if isinstance(a, dict) else a) == "read_grants" for a in actions)
    except ApiError:
        can_manage = False
    from .. import datagov
    names = await datagov.workspace_names()
    used: dict = {}
    for g in cn.shares_of(pid):                       # (who uses each of its connections: the owner sees it, and stops it)
        used.setdefault(g["name"], []).append({**g, "label": names.get(g["to_pid"], g["to_pid"])})
    uses = cn.used_in(pid, [g["to_pid"] for gs in used.values() for g in gs])
    seen = {w["project-id"] for w in await svc.my_workspaces(user)}           # (names of pipelines: only of workspaces this person is in)
    for name, gs in used.items():
        for g in gs:
            there = uses.get(name, {}).get("there", {}).get(g["to_pid"], [])
            g["runs_n"], g["runs"] = len(there), there if g["to_pid"] in seen else []
    n = lambda c: len(uses.get(c["name"], {}).get("here", [])) + len(used.get(c["name"], []))      # noqa: E731  (most used first)
    others = []
    if can_manage:                                    # (the workspaces it may be shared with: the ones this admin is in)
        others = sorted([w for w in await svc.workspaces(user) if w["project-id"] != pid], key=lambda w: w["project-name"].lower())
    return await page(request, "connections.html", user, ws=ws, can_write=can_write, can_manage=can_manage,
                      connections=sorted(cn.list_for(pid), key=lambda c: (-n(c), c["name"])), limits_of=sourceguard.of, limits_said=sourceguard.said, kinds=cn.KINDS, for_functions=set(cn.for_functions(pid)), query_kinds=cn.QUERY_KINDS,
                      shared_in=await cn.owner_names(cn.shared_in(pid)), used_by=used, uses=uses, used_words=cn.used_words, others=others, shareable=cn.SHAREABLE,
                      unverified_warning=cn.UNVERIFIED_WARNING)


@router.post("/w/{pid}/connections")
async def connection_save(request: Request, pid: str, name: str = Form(...), kind: str = Form(...), host: str = Form(...),
                          port: int = Form(0), database: str = Form(""), username: str = Form(""),
                          password: str = Form(""), http: str = Form(""), auth: str = Form(""), auth_name: str = Form(""),
                          private_key: str = Form(""), tls_unverified: str = Form(""), user: User = Depends(current_user)):
    await _writer(user, pid)
    if kind == "rest":                                    # (the auth style and its name, kept as username: bearer, header:X-Key, …)
        username = auth if auth in ("none", "bearer") else f"{auth}:{auth_name.strip()}" if auth in ("basic", "header", "query") else "none"
    if kind == "sftp" and private_key.strip():            # (a key, with its line breaks: a password field drops them)
        password = private_key.strip() + "\n"
    await cn.save(pid, kind, name.strip(), host.strip(), port, database.strip(), username.strip(), password, user,
                  http=bool(http), tls_unverified=bool(tls_unverified))
    _file_new(request, pid, f"connection:{name.strip()}")
    if tls_unverified and kind in ("postgres", "mysql"):
        return flash_redirect(f"/w/{pid}/connections", f"{name.strip()} saved. {cn.UNVERIFIED_WARNING}", "error")
    return RedirectResponse(f"/w/{pid}/connections", status_code=303)


@router.post("/w/{pid}/connections/{name}/tls")
async def connection_tls(pid: str, name: str, check: str = Form(""), user: User = Depends(current_user)):
    """Check a Postgres or MySQL connection's certificate again, or stop checking it (writers; tried first, audited)."""
    await _writer(user, pid)
    try:
        await cn.set_tls_check(user, pid, name, check == "1")
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/connections", str(e), "error")
    return flash_redirect(f"/w/{pid}/connections", f"{name}: the server's certificate is checked." if check == "1"
                          else f"{name}: {cn.UNVERIFIED_WARNING}", "ok" if check == "1" else "error")


@router.post("/w/{pid}/connections/{name}/limits")
async def connection_limits(pid: str, name: str, at_once: str = Form(""), seconds: str = Form(""), rows: str = Form(""),
                            closed_from: str = Form(""), closed_to: str = Form(""), closed_days: str = Form("weekdays"), user: User = Depends(current_user)):
    """Workspace admins: how much Poldrix may ask of a connection's database (sourceguard.py)."""
    await _workspace(user, pid)
    try:
        x = await sourceguard.save(user, pid, name, {"at_once": at_once.strip(), "seconds": seconds.strip(), "rows": rows.strip(),
                                                     "closed": {"from": closed_from.strip(), "to": closed_to.strip(), "days": closed_days}})
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/connections", str(e), "error")
    return flash_redirect(f"/w/{pid}/connections", f"{name}: {sourceguard.said(x['limits']) or 'no limits'}.")


@router.post("/w/{pid}/connections/{name}/functions")
async def connection_functions(pid: str, name: str, on: str = Form(""), user: User = Depends(current_user)):
    """Workspace admins: let this workspace's user data functions use a database connection (or stop them)."""
    try:
        x = await cn.set_functions(user, pid, name, on == "1")
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/connections", str(e), "error")
    return flash_redirect(f"/w/{pid}/connections", f"Functions may use {name} now: they run statements on it with its login, for whoever calls them."
                          if x["functions"] else f"Functions can't use {name} any more.")


@router.post("/w/{pid}/connections/{name}/share")
async def connection_share(pid: str, name: str, to: str = Form(""), user: User = Depends(current_user)):
    """Workspace admins: let another workspace use this connection in its Copy steps, copy jobs and mirrors."""
    try:
        x = await cn.share(user, pid, name, to)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/connections", str(e), "error")
    return flash_redirect(f"/w/{pid}/connections", f"{x['with']} can use {name} now, in its Copy steps, copy jobs and mirrors; it never sees the secret."
                          + (f" {x['note']}" if x.get("note") else ""))


@router.post("/w/{pid}/connections/{name}/unshare")
async def connection_unshare(pid: str, name: str, to: str = Form(""), user: User = Depends(current_user)):
    """Workspace admins: stop another workspace using this connection (its next run that needs it is refused)."""
    try:
        x = await cn.unshare(user, pid, name, to)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/connections", str(e), "error")
    return flash_redirect(f"/w/{pid}/connections", f"{x['stopped']} can't use {name} any more.")


@router.post("/w/{pid}/connections/{name}/delete")
async def connection_delete(pid: str, name: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        recycle.connection(pid, name, user)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/connections", str(e), "error")
    return RedirectResponse(f"/w/{pid}/connections", status_code=303)


@router.post("/w/{pid}/mirrors")
async def new_mirror(request: Request, pid: str, name: str = Form(...), connection: str = Form(""), source_schema: str = Form(""),
                     lakehouse: str = Form(""), target: str = Form(""), schedule: str = Form("*/30 * * * *"), mode: str = Form("overwrite"),
                     eventstream: str = Form(""), tables: str = Form(""),
                     user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    if mode == "stream":                        # its changes as events into an eventstream (made if it isn't there, once the rest is right)
        lakehouse, target = "", (eventstream or "").strip().lower()
    if mode == "open":                          # open mirroring: a landing zone in the lakehouse's Files, no connection
        connection, source_schema = "", "Files/" + (source_schema.strip().removeprefix("Files/").strip("/") or "LandingZone")
    steps = [{"kind": "mirror", "connection": connection, "source_url": source_schema.strip(), "lakehouse": lakehouse,
              "target": target.strip(), "mode": mode, **({"tables": pl.mirror_tables(tables)} if tables.strip() and mode != "open" else {})}]
    pl.validate(pid, [dict(x) for x in steps], schedule.strip())
    if mode == "open" and lakefiles.project_of(lakehouse) == pid:      # (the landing zone shows in Files from the start)
        try:
            await lakefiles.mkdir(pid, lakehouse, source_schema.removeprefix("Files/"))
        except Exception:                       # noqa: BLE001 — made by the first files otherwise
            pass
    if mode == "stream" and target not in {t["short"] for t in await rt.topics(pid)}:
        await rt.create_topic(pid, target)
    if pl.identity(pid) is None:
        await pl.enable(user, pid, ws["project-name"])
    pipeline_id = pl.create(pid, name.strip(), steps, schedule.strip(), user)
    _file_new(request, pid, f"pipeline:{pipeline_id}")
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)
