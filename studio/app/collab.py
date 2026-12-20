"""Notebook co-editing (Fabric: notebook co-authoring): one shared JupyterLab server per workspace, where its
members open the same notebook at the same time and see each other's edits, cursors and outputs live
(jupyter-collaboration). Contributors and admins edit and run code; viewers watch (images/notebook-collab: its authorizer
and the read-only rule on the collaboration socket). Readers (data access roles) don't get in.

The server belongs to a hub user that isn't a person, poldrix-ws-<id> (the hub: /hub/api/poldrix/collab makes it and shares
its server with exactly the members Studio names), and runs as the workspace identity: its notebooks read and write as the
workspace's pipelines do. 4 GB / 2 CPUs, stopped after an hour without use (the hub's idle culler); people's own servers
stay as they are.
"""
import asyncio
import hashlib
import time
import urllib.parse

from . import config, db, services as svc
from .services import ApiError, Forbidden

SCHEMA = """create table if not exists collab_servers (project_id text primary key, hub_user text unique, created real);
create table if not exists collab_names (sub text primary key, username text not null);"""
WRITERS = ("admin", "member", "contributor")
READERS = ("viewer",)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def hub_user(pid: str) -> str:
    r = db.q("select hub_user from collab_servers where project_id=?", pid)
    if r:
        return r[0]["hub_user"]
    name = "poldrix-ws-" + hashlib.sha256(pid.encode()).hexdigest()[:12]
    db.x("insert or ignore into collab_servers values (?,?,?)", pid, name, time.time())
    return name


def project_of(name: str) -> str | None:
    r = db.q("select project_id from collab_servers where hub_user=?", name)
    return r[0]["project_id"] if r else None


async def _usernames(subs: list[str]) -> dict[str, str]:
    """sub -> Keycloak username (the hub's user name): from Keycloak (people.py), else as Studio saw them sign in. Never a
    workspace's own co-editing user."""
    out = {}
    try:
        from . import people
        known = {p["sub"]: p.get("username") or "" for p in await people.people()}
    except Exception:                                      # noqa: BLE001 — (Keycloak away: what Studio saw)
        known = {}
    for s in subs:
        name = known.get(s)
        if not name:
            r = db.q("select username from sessions where sub=? and username <> '' order by created_at desc limit 1", s)
            name = r[0]["username"] if r else ""
        if not name:                                       # (once seen, remembered: a signed-out member stays shared)
            r = db.q("select username from collab_names where sub=?", s)
            name = r[0]["username"] if r else ""
        if name and not name.startswith("poldrix-ws-"):
            out[s] = name
            remember(s, name)
    return out


def remember(sub: str, username: str):
    if sub and username and not username.startswith("poldrix-ws-"):
        db.x("insert into collab_names values (?,?) on conflict(sub) do update set username=excluded.username", sub, username)


async def members(pid: str, also: tuple[str, str, str] | None = None) -> tuple[list[str], list[str]]:
    """(writers, readers) by hub user name. also: (sub, username, role) of the person asking (known even before their
    first sign-in is in the sessions table)."""
    from . import dataroles
    roles = await dataroles.workspace_roles(pid)
    by_sub = {k.removeprefix("oidc~"): v for k, v in roles.items()}
    names = await _usernames(list(by_sub))
    if also:
        names[also[0]] = also[1]
        remember(also[0], also[1])
        by_sub.setdefault(also[0], also[2])
    writers = sorted({names[s] for s, r in by_sub.items() if r in WRITERS and s in names})
    readers = sorted({names[s] for s, r in by_sub.items() if r in READERS and s in names})
    return writers, readers


_locks: dict[str, asyncio.Lock] = {}


async def sync(pid: str, also=None) -> dict:
    """Tell the hub who may use the workspace's co-editing server (writers and readers), nobody else; one at a time per
    workspace, from roles read afresh. A workspace in the recycle bin: nobody (the hub stops the server)."""
    from . import dataroles, recycle
    async with _locks.setdefault(pid, asyncio.Lock()):
        dataroles.forget_roles(pid)
        w, r = ([], []) if pid in recycle.workspaces() else await members(pid, also)
        res = await svc.hub("POST", f"/poldrix/collab/{urllib.parse.quote(hub_user(pid), safe='')}", json={"writers": w, "readers": r})
        if res.status_code != 200:
            raise ApiError(f"JupyterHub: {res.status_code} {res.text[:200]}")
        return res.json()


async def reconcile() -> int:
    """Every workspace's co-editing server shared with who's in it now (a sync missed, a hub restart's lost roles)."""
    n = 0
    live = {w["project-id"] for w in (await svc.lk(await svc._ops(), "GET", "/project-list"))["projects"]}
    for row in db.q("select project_id from collab_servers"):
        if row["project_id"] not in live:                  # (a workspace deleted for good: its server stopped, shared with
            try:                                           #  nobody, and forgotten)
                await forget(row["project_id"])
                db.x("delete from collab_servers where project_id=?", row["project_id"])
            except Exception as e:                         # noqa: BLE001
                print(f"studio: co-editing of deleted workspace {row['project_id']}: {e!r}", flush=True)
            continue
        try:
            await sync(row["project_id"])
            n += 1
        except Exception as e:                             # noqa: BLE001
            print(f"studio: co-editing sharing of {row['project_id']}: {e!r}", flush=True)
    return n


async def start(user, pid: str) -> dict:
    """Make sure the workspace's co-editing server runs and this person may use it: {"user", "ready", "url"}."""
    from . import dataroles, pipelines as pl
    from . import recycle
    if pid in recycle.workspaces():
        raise ApiError("This workspace is in the recycle bin.")
    role = await dataroles.role_of(user, pid)
    if role not in WRITERS + READERS:
        raise Forbidden("Co-editing is for the workspace's members (readers with data access roles use their own notebooks).")
    if pl.identity(pid) is None:
        raise ApiError("Co-editing runs as the workspace identity: turn pipelines on first (Settings).")
    await sync(pid, (user.sub, user.username, role))
    name = hub_user(pid)
    st = await svc.spawn_status(name)
    if not st["ready"] and st["pending"] != "spawn":
        tok = await svc.server_token(name, "manage")
        if not tok:
            raise ApiError("JupyterHub didn't give Studio a token to start the co-editing server.")
        import httpx
        async with httpx.AsyncClient(timeout=60) as h:
            r = await h.post(f"{config.HUB_API}/users/{urllib.parse.quote(name, safe='')}/server", headers={"Authorization": f"token {tok}"})
        if r.status_code not in (201, 202, 400):           # (400: it's starting already)
            raise ApiError(f"JupyterHub didn't start the co-editing server: {r.status_code} {r.text[:200]}")
        st = await svc.spawn_status(name)
    return {"user": name, "ready": st["ready"], "role": role, "progress": st.get("progress", 0), "message": st.get("message", "")}


def lab_url(pid: str, path: str) -> str:
    """The notebook in the shared server: the hub gives every user's server its own subdomain (<user>.<notebooks host>)."""
    name = hub_user(pid)
    host = config.NOTEBOOKS_URL.split("://", 1)[1].rstrip("/")
    return f"https://{name}.{host}/user/{urllib.parse.quote(name, safe='')}/lab/tree/{urllib.parse.quote(path)}"


async def token_for(name: str) -> str:
    """The workspace identity's access token, for its co-editing server (the hub asks, on the server's behalf)."""
    from . import pipelines as pl
    pid = project_of(name)
    if not pid:
        raise ApiError("not a co-editing server Studio made")
    return (await pl.identity_token(pid))["access_token"]


async def forget(pid: str):
    """A workspace deleted: nobody is shared its server any more, and the hub stops it (the reconcile tries again if the
    hub doesn't answer now)."""
    if db.q("select 1 from collab_servers where project_id=?", pid):
        res = await svc.hub("POST", f"/poldrix/collab/{urllib.parse.quote(hub_user(pid), safe='')}", json={"writers": [], "readers": []})
        if res.status_code != 200:
            raise ApiError(f"JupyterHub: {res.status_code} {res.text[:200]}")


