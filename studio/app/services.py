"""Calls into the platform. Lakekeeper and Trino are always called *as the user*;
JupyterHub with Studio's service token; OPA through its watched data file."""
import asyncio
import urllib.parse
import json
import os
import re
import tempfile
import time

import httpx
import trino

from . import background, config, db, listcache, sqlguard  # noqa: F401 — (sqlguard: limits every use of sqlglot)
from . import trinotoken  # noqa: E402
from .auth import User
from .errors import ApiError, Forbidden

import logging
log = logging.getLogger("studio.services")

ROLE_GRANTS = {  # workspace role -> Lakekeeper project assignments (detection checks in this order)
    "admin": ["project_admin", "data_admin"],
    "member": ["create", "write", "security_admin"],     # contributor who can also manage people
    "contributor": ["create", "write"],
    "viewer": ["select"],
    "reader": ["describe"],      # sees the workspace; reads what its lakehouses' data access roles give (dataroles.py)
}
ALL_ROLE_TYPES = sorted({t for g in ROLE_GRANTS.values() for t in g})
NAME_RE = re.compile(r"^[a-z][a-z0-9_]{1,40}$")


# One HTTP client per event loop for the platform's own services (Lakekeeper and others), reused: a new client per call
# meant a new TLS context (~3 ms of CPU on the event loop) and a new handshake through the edge every time. It keeps no
# cookies (a jar that refuses them all), so nothing set for one person's call goes with another's; every call gives
# its own headers and timeout.
import weakref as _weakref
from http.cookiejar import CookieJar as _Jar, DefaultCookiePolicy as _Policy
_clients: "_weakref.WeakKeyDictionary" = _weakref.WeakKeyDictionary()


def shared_client() -> httpx.AsyncClient:
    loop = asyncio.get_running_loop()
    c = _clients.get(loop)
    if c is None or c.is_closed:
        c = httpx.AsyncClient(cookies=_Jar(policy=_Policy(allowed_domains=[])),
                              limits=httpx.Limits(max_connections=64, max_keepalive_connections=16, keepalive_expiry=30))
        _clients[loop] = c
    return c


# ── Lakekeeper (management API, as the user) ────────────────────────────
async def keep_fresh(user):
    """A person's access token (five minutes) renewed when it's about to run out: a long call (a hand-over, a schema move,
    a branch) outlives it. Sessions and personal access tokens only (auth.renewed); others are left as they are."""
    if not (getattr(user, "sid", "") or getattr(user, "pat", "")):
        return
    try:
        exp = float(user.claims.get("exp") or 0)
    except Exception:                                                # noqa: BLE001
        return
    if exp and exp - time.time() < 60:
        from . import auth
        try:
            await auth.renewed(user)
        except Exception as e:                                       # noqa: BLE001 — (refused later, and said then)
            log.debug("renewing %s's token: %s", getattr(user, "username", "?"), e)


BUSY_WAITS = (0.4, 1.2)


async def lk(user: User, method: str, path: str, project: str | None = None, **kw):
    await keep_fresh(user)
    headers = {"Authorization": f"Bearer {user.token}"}
    if project:
        headers["x-project-id"] = project
    r = await shared_client().request(method, f"{config.MGMT}{path}", headers=headers, timeout=60, **kw)
    for wait in BUSY_WAITS if method == "GET" else ():       # (its permission service had too much to do for a moment: ask again)
        if r.status_code != 503:
            break
        await asyncio.sleep(wait)
        r = await shared_client().request(method, f"{config.MGMT}{path}", headers=headers, timeout=60, **kw)
    if method != "GET" and not path.endswith("/task/list"):          # (that one only asks, and every lakehouse page does)
        listcache.forget()
    if r.status_code >= 400:
        try:
            msg = r.json()["error"]["message"]
        except Exception:
            msg = r.text[:300]
        raise ApiError(f"{method} {path}: {r.status_code} {msg}")
    return r.json() if r.content else None


# Who sees which workspace and may do what there: asked of Lakekeeper as the person, cached for
# a few seconds (one page load asked up to five times). Studio's own membership, rename, create
# and delete actions clear it at once; a change made elsewhere (Lakekeeper's UI) applies within
# ACCESS_TTL seconds.
ACCESS_TTL = 15
_access_cache: dict = {}


def _cached(key):
    import time
    hit = _access_cache.get(key)
    return hit[1] if hit and hit[0] > time.time() else None


def _remember(key, value):
    import time
    if len(_access_cache) > 20000:
        _access_cache.clear()
    _access_cache[key] = (time.time() + ACCESS_TTL, value)


def forget_access():
    _access_cache.clear()
    listcache.forget()


def _who(user):
    return getattr(user, "sub", None) or repr(user)


async def workspaces(user):
    key = (_who(user), "workspaces")
    v = _cached(key)
    if v is None:
        from . import recycle
        gone = recycle.workspaces()             # deleted, waiting in the recycle bin: hidden from everyone
        v = [w for w in (await lk(user, "GET", "/project-list"))["projects"] if w["project-id"] not in gone]
        _remember(key, v)
    return [dict(w) for w in v]


async def in_workspace(user, pid: str) -> bool:
    """A role in the workspace, or its own identity (dataroles.role_of): what opening its items takes. Being able to
    see it in Lakekeeper's list isn't (a shared table or a shortcut's source puts it there too)."""
    if getattr(user, "kind", "") == "admin":
        return True              # (platform admins open every workspace's items; its data still takes a role: ACCESS_HINT)
    from . import dataroles
    return bool(await dataroles.role_of(user, pid))


async def my_workspaces(user):
    """The workspaces a person belongs to (any role in it), for the lists people see: not the ones they only reach through
    a table shared with them or a shortcut's source, which Lakekeeper lists too (Fabric doesn't show those either).
    Platform admins: every workspace, as before. Access checks and names keep using workspaces()."""
    wss = await workspaces(user)
    if getattr(user, "kind", "") == "admin":
        return wss
    own = {r["project_id"] for r in db.q("select project_id from identities where sa_user_id=? and sa_user_id != ''",
                                         getattr(user, "sub", "") or "")}
    if own:          # a workspace identity (pipeline and notebook runs): its own workspace, reached by grants, not a role
        return [w for w in wss if w["project-id"] in own]
    key = (_who(user), "my_workspaces")
    keep = _cached(key)
    if keep is None:
        from . import dataroles
        uid = user.lakekeeper_id
        roles = await asyncio.gather(*(dataroles.workspace_roles(w["project-id"]) for w in wss), return_exceptions=True)
        keep = {w["project-id"] for w, r in zip(wss, roles) if isinstance(r, BaseException) or r.get(uid)}   # (unknown: shown)
        _remember(key, keep)
    return [w for w in wss if w["project-id"] in keep]


DEFAULT_WORKSPACE_QUOTA = 3


def workspace_quota(user) -> int | None:
    """How many workspaces this person may create (None: no limit). Guests: none."""
    if user.kind == "admin":
        return None
    if user.kind == "guest":
        return 0
    rows = db.q("select workspaces from quotas where sub=?", user.sub)
    return rows[0]["workspaces"] if rows else DEFAULT_WORKSPACE_QUOTA


def workspaces_created(user) -> int:
    return db.q("select count(*) n from workspace_owners where sub=?", user.sub)[0]["n"]


_ops_token: dict = {"value": "", "until": 0.0}


async def _ops():
    """The platform operator (poldrix-ops), for the one thing people can't do in Lakekeeper
    themselves: create a project. Studio checks kind and quota first. (Its token is kept until a minute before it runs out.)"""
    if _ops_token["until"] - time.time() < 60:
        async with httpx.AsyncClient(timeout=30) as h:
            r = await h.post(f"{config.REALM}/token", data={
                "grant_type": "client_credentials", "client_id": "poldrix-ops",
                "client_secret": config.OPS_CLIENT_SECRET, "scope": "openid"})
        r.raise_for_status()
        j = r.json()
        _ops_token.update(value=j["access_token"], until=time.time() + float(j.get("expires_in", 60)))
    return User(sid="", sub="poldrix-ops", username="poldrix-ops", name="", token=_ops_token["value"])


WORKSPACE_NAME = re.compile(r"^[^\x00-\x1f\x7f]{1,100}$")


def aliases(pid: str) -> list[str]:
    """A workspace's earlier names: code that names the workspace (poldrix.lakehouse(..., workspace=),
    poldrix.mlflow(workspace=), MCP tools) keeps working after a rename."""
    return [r["name"] for r in db.q("select name from workspace_aliases where project_id=? order by renamed_at", pid)]


def aliased(name: str, pids) -> list[str]:
    """Of these workspaces (the ones a person can see), those that were once called `name`."""
    pids = set(pids)
    return [r["project_id"] for r in db.q("select project_id from workspace_aliases where lower(name)=lower(?)",
                                          name.strip()) if r["project_id"] in pids]


async def rename_workspace(user, pid: str, new_name: str) -> str:
    """Rename a workspace (Lakekeeper checks the person may: workspace admins). Names are unique
    among the workspaces the person can see, earlier names included; the old name is kept as an
    alias. (Names aren't unique across people: everyone's tour workspace has the same name.)"""
    new = " ".join(new_name.split())
    if not WORKSPACE_NAME.match(new):
        raise ApiError("A workspace name is 1–100 characters.")
    mine = await workspaces(user)
    me = next((p for p in mine if p["project-id"] == pid), None)
    if me is None:
        raise ApiError("Workspace not found.")
    old = me["project-name"]
    if new == old:
        return old
    if any(p["project-name"].lower() == new.lower() and p["project-id"] != pid for p in mine):
        raise ApiError(f"You already have a workspace called {new!r}.")
    if [o for o in aliased(new, (p["project-id"] for p in mine)) if o != pid]:
        raise ApiError(f"{new!r} was the name of another of your workspaces, and code may still use it; pick another name.")
    await lk(user, "POST", "/project/rename", pid, json={"new-name": new})
    forget_access()
    db.x("delete from workspace_aliases where project_id=? and lower(name)=lower(?)", pid, new)   # renamed back
    if old.lower() != new.lower():
        db.x("insert or replace into workspace_aliases values (?,?,?)", old, pid, db.now())
    db.x("update tour_runs set ws_name=? where pid=?", new, pid)
    from . import audit
    audit.renamed(old, new)
    return old


def forget_aliases(pid: str):
    db.x("delete from workspace_aliases where project_id=?", pid)


async def create_workspace(user, name):
    quota = workspace_quota(user)
    if quota == 0:
        raise ApiError("Your account can join workspaces but not create them. Ask a platform admin "
                       "to make you a creator.")
    if quota is not None and workspaces_created(user) >= quota:
        raise ApiError(f"You've reached your limit of {quota} workspaces. Delete one, or ask a "
                       "platform admin for a higher limit.")
    ops = await _ops()
    pid = (await lk(ops, "POST", "/project", json={"project-name": name}))["project-id"]
    # like Fabric: the creator is the workspace Admin, including data access
    await ensure_grants(ops, pid, user.lakekeeper_id, ROLE_GRANTS["admin"])
    db.x("insert or replace into workspace_owners values (?,?,?)", pid, user.sub, db.now())
    from . import testtraces
    testtraces.workspace(pid, user.sub)
    from .reports import membership_changed
    await membership_changed(user.lakekeeper_id, pid, True)
    forget_access()
    return pid


async def lakehouses(user, project):
    whs = (await lk(user, "GET", "/warehouse", project))["warehouses"]
    endpoints = {r["warehouse_id"]: r["catalog"] for r in
                 db.q("select * from lakehouses where project_id=?", project)}
    for w in whs:
        w["sql_endpoint"] = endpoints.get(w["id"]) or (
            w["name"] if config.STATIC_CATALOGS.get(w["name"]) == w["name"] else None)
    return whs


def service_kind(uid: str, name: str, app: bool, identities: set[str]) -> str:
    """What a workspace's member is when it's no person: "identity" (its pipelines and streams run as it), "operator"
    (Studio's own account), "scanner" (the governance catalog's), "program" (another one); "" for a person."""
    if uid == f"oidc~{config.OPS_SUB}":
        return "operator"
    if uid in identities:
        return "identity"
    if app and name.startswith("Governance metadata scanner"):               # (images/metadata/sync.py names it)
        return "scanner"
    return "program" if app or name.startswith("service-account-") else ""


async def members(user, project):
    a = (await lk(user, "GET", "/permissions/project/assignments", project))["assignments"]
    by_user: dict[str, set] = {}
    for x in a:
        if "user" in x:
            by_user.setdefault(x["user"], set()).add(x["type"])
    by_user.pop(TRINO_PRINCIPAL, None)
    identities = {f"oidc~{r['sa_user_id']}" for r in db.q("select sa_user_id from identities where project_id=?", project)}
    gate = asyncio.Semaphore(8)

    async def one(uid, types):                                 # (each person looked up side by side, not one after another)
        app = False
        try:
            async with gate:
                u = await lk(user, "GET", f"/user/{uid}")
            app = u.get("user-type", "human") != "human"
            label, email = u.get("name") or u.get("email") or uid, u.get("email") or ""
        except ApiError:
            label, email = uid, ""
        if label == uid:                                       # (not signed in yet: a directory's people are in Keycloak before)
            from . import people
            label, email = await people.label(uid.split("~", 1)[-1]) or (label, email)
        if label.startswith("service-account-ws-"):           # (its own pipelines and real-time run as it: workspace settings)
            label = "Workspace identity (pipelines and real-time)"
        role = next((r for r, g in ROLE_GRANTS.items() if set(g) <= types), ", ".join(sorted(types)))
        out = {"id": uid, "name": label, "email": email, "role": role}
        if kind := service_kind(uid, label, app, identities):
            out["service"] = kind
        return out
    out = await asyncio.gather(*(one(uid, types) for uid, types in by_user.items()))
    return sorted(out, key=lambda m: m["name"])


async def roles(user, project) -> dict[str, str]:
    """The workspace's people and their roles {user id: role}, without service accounts."""
    return roles_of(project, (await lk(user, "GET", "/permissions/project/assignments", project))["assignments"])


def roles_of(project, a: list[dict]) -> dict[str, str]:
    """roles(), from the workspace's Lakekeeper assignments."""
    by_user: dict[str, set] = {}
    for x in a:
        if "user" in x:
            by_user.setdefault(x["user"], set()).add(x["type"])
    services = {f"oidc~{r['sa_user_id']}" for r in db.q("select sa_user_id from identities where project_id=?", project)}
    services |= {TRINO_PRINCIPAL, f"oidc~{config.OPS_SUB}"}
    return {uid: next((r for r, g in ROLE_GRANTS.items() if set(g) <= types), "")
            for uid, types in by_user.items() if uid not in services}


async def known_users(user):
    """People who can be added to a workspace (service accounts, e.g. workspace identities,
    are left out). Person pickers show them by name and address (pickpeople.everyone)."""
    users = (await lk(user, "GET", "/user", params={"pageSize": 1000}))["users"]
    return [u for u in users if u.get("user-type", "human") == "human"]


async def find_person(user, email: str) -> dict | None:
    """The person with exactly this email (case-insensitive), or None."""
    email = email.strip().lower()
    if "@" not in email:
        return None
    # people may not list the platform's users in Lakekeeper (only server admins can): Studio
    # looks up this one exact address as the operator
    hits = [u for u in await known_users(await _ops()) if (u.get("email") or "").lower() == email]
    return hits[0] if len(hits) == 1 else None


TRINO_PRINCIPAL = "oidc~8c3e7a10-0c10-4c10-8c10-00000000b001"   # Keycloak service-account-trino


async def ensure_grants(user, project, member_id, types):
    current = (await lk(user, "GET", "/permissions/project/assignments", project))["assignments"]
    have = {a["type"] for a in current if a.get("user") == member_id}
    writes = [{"type": t, "user": member_id} for t in types if t not in have]
    if writes:
        await lk(user, "POST", "/permissions/project/assignments", project, json={"writes": writes})
        forget_access()


async def set_role(user, project, member_id, role):
    """Replace a member's workspace role (removes the grants of other roles)."""
    if role not in ROLE_GRANTS:
        raise ApiError("unknown role")
    if member_id == user.lakekeeper_id and role != "admin":
        raise ApiError("You can't demote yourself; ask another admin.")
    current = (await lk(user, "GET", "/permissions/project/assignments", project))["assignments"]
    have = {a["type"] for a in current if a.get("user") == member_id}
    want = set(ROLE_GRANTS[role])
    deletes = [{"type": t, "user": member_id} for t in have & set(ALL_ROLE_TYPES) - want]
    writes = [{"type": t, "user": member_id} for t in want - have]
    if deletes or writes:
        await lk(user, "POST", "/permissions/project/assignments", project,
                 json={"writes": writes, "deletes": deletes})
    from .reports import membership_changed
    await membership_changed(member_id, project, True)


async def remove_member(user, project, member_id):
    if member_id == user.lakekeeper_id:
        raise ApiError("You can't remove yourself.")
    current = (await lk(user, "GET", "/permissions/project/assignments", project))["assignments"]
    deletes = [{"type": a["type"], "user": member_id} for a in current if a.get("user") == member_id]
    if deletes:
        await lk(user, "POST", "/permissions/project/assignments", project, json={"deletes": deletes})
    from .reports import membership_changed
    await membership_changed(member_id, project, False)


async def add_member(user, project, member_id, role):
    """Grant a workspace role; only writes assignments the member doesn't have yet
    (OpenFGA rejects duplicate tuples, and the creator already is project_admin)."""
    await ensure_grants(user, project, member_id, ROLE_GRANTS[role])
    from .reports import membership_changed
    await membership_changed(member_id, project, True)


async def create_lakehouse(user: User, project: str, name: str):
    if not NAME_RE.match(name):
        raise ApiError("Lakehouse names: lowercase letters, digits and _, starting with a letter.")
    from . import dropped, recycle
    if recycle.lakehouse_taken(name):
        raise ApiError(f"A deleted lakehouse called {name!r} is in a recycle bin: restore it, delete it for good, or use another name.")
    if db.q("select 1 from lakehouses where catalog=?", name) or name in config.STATIC_CATALOGS:
        raise ApiError(f"A lakehouse called {name!r} already exists (names are global: "
                       "each one is also a SQL endpoint).")
    body = {
        "warehouse-name": name,
        "delete-profile": dropped.PROFILE,
        "storage-profile": {
            "type": "s3", "bucket": config.S3_BUCKET, "key-prefix": f"ws/{project}/{name}",
            "endpoint": config.S3_ENDPOINT, "region": "us-east-1", "path-style-access": True,
            "flavor": "s3-compat", "sts-enabled": True, "sts-endpoint": config.S3_ENDPOINT,
            "sts-role-arn": config.STS_ROLE_ARN},
        "storage-credential": {
            "type": "s3", "credential-type": "access-key",
            "access-key-id": config.LAKEKEEPER_S3_ACCESS_KEY,
            "secret-access-key": config.LAKEKEEPER_S3_SECRET_KEY},
    }
    # SQL endpoints: Trino is a trusted engine (OPA enforces per-user access), so its
    # service account needs data access and permission introspection in this workspace.
    await ensure_grants(user, project, TRINO_PRINCIPAL, ["data_admin", "security_admin"])
    wh = await lk(user, "POST", "/warehouse", project, json=body)
    db.x("insert into lakehouses values (?,?,?,?,?,?)", name, project, wh["warehouse-id"], name,
         user.username, db.now())
    await create_sql_endpoint(user, name, f"{project}/{name}")
    from .reports import sync_workspaces
    await sync_workspaces([project])
    return wh["warehouse-id"]


async def _rest(user, method, path, **kw):
    await keep_fresh(user)
    r = await shared_client().request(method, f"{config.LAKEKEEPER}/catalog/v1{path}",
                                      headers={"Authorization": f"Bearer {user.token}"}, timeout=120, **kw)
    if method not in ("GET", "HEAD"):
        listcache.forget()
    if r.status_code >= 400 and r.status_code != 404:
        raise ApiError(f"{method} {path}: {r.status_code} {r.text[:200]}")
    return r.json() if r.content and r.status_code < 300 else None


async def _empty_namespace(user, wh_id, ns: list[str]):
    enc = urllib.parse.quote("\x1f".join(ns), safe="")
    children = await _rest(user, "GET", f"/{wh_id}/namespaces", params={"parent": "\x1f".join(ns)}) or {}
    for child in children.get("namespaces", []):
        await _empty_namespace(user, wh_id, child)
    for kind in ("tables", "views"):
        listing = await _rest(user, "GET", f"/{wh_id}/namespaces/{enc}/{kind}") or {}
        for ident in listing.get("identifiers", []):
            params = {"purgeRequested": "true"} if kind == "tables" else {}
            await _rest(user, "DELETE", f"/{wh_id}/namespaces/{enc}/{kind}/{ident['name']}",
                        params=params)
    await _rest(user, "DELETE", f"/{wh_id}/namespaces/{enc}")


async def delete_lakehouse(user, project, warehouse_id):
    """Delete a lakehouse for good (recycle.lakehouse is what people's Delete does)."""
    row = db.q("select catalog, project_id from lakehouses where warehouse_id=?", warehouse_id)
    if (row and row[0]["project_id"] != project) or (not row and warehouse_id not in {w["id"] for w in (await lk(user, "GET", "/warehouse", project))["warehouses"]}):
        raise ApiError("No such lakehouse in this workspace.")      # (an id of another workspace's)
    if row:
        from . import nbstore
        if not (await nbstore.access(user, project))[1]:      # catalogs are dropped as poldrix-ops: check the person
            raise Forbidden("Deleting a lakehouse needs contributor access in its workspace.")
    await purge_lakehouse(user, project, warehouse_id, row[0]["catalog"] if row else "")


async def purge_lakehouse(user, project, warehouse_id, catalog: str):
    """Drop the SQL endpoint, every table and namespace (purged), then the warehouse. The caller
    checked the person; `catalog`: "" when it was made outside Studio."""
    row = [{"catalog": catalog}] if catalog else []
    folder = f"ws/{project}/{catalog}" if catalog and re.fullmatch(r"[0-9a-f-]{36}", project) else None
    if catalog and NAME_RE.match(catalog):
        try:
            await run_sql(await _ops(), f"DROP CATALOG IF EXISTS {catalog}")
        except ApiError:
            pass  # endpoint already gone; carry on with the data
    from . import dropped
    await dropped.purge_all(user, project, warehouse_id)
    top = await _rest(user, "GET", f"/{warehouse_id}/namespaces") or {}
    for ns in top.get("namespaces", []):
        for attempt in range(20):           # (a namespace goes once what was dropped from it is gone)
            try:
                await _empty_namespace(user, warehouse_id, ns)
                break
            except ApiError as e:
                if "not empty" not in str(e).lower() or attempt == 19:
                    raise
                await asyncio.sleep(3)
    # dropped tables are purged by a background task; the warehouse can only go once it's done
    for attempt in range(40):
        try:
            await lk(user, "DELETE", f"/warehouse/{warehouse_id}")
            break
        except ApiError as e:
            if "unfinished tasks" not in str(e).lower() or attempt == 39:
                raise
            await asyncio.sleep(3)
    db.x("delete from lakehouses where warehouse_id=?", warehouse_id)
    if row:
        from . import lakeviews, shortcuts
        lakeviews.forget_lakehouse(row[0]["catalog"])
        from . import openlineage
        openlineage.forget_lakehouse(row[0]["catalog"])
        shortcuts.forget(row[0]["catalog"])
        from . import maintenance
        maintenance.forget_lakehouse(row[0]["catalog"])
        from . import monitoring
        monitoring.forget_lakehouse(row[0]["catalog"])
        from . import privatedata, storageuse
        storageuse.forget_lakehouse(row[0]["catalog"])
        privatedata.forget_lakehouse(row[0]["catalog"])
        from . import history
        history.forget_lakehouse(row[0]["catalog"])
        from . import tablebranch
        tablebranch.forget_lakehouse(row[0]["catalog"])
        from . import tablesecurity
        tablesecurity.forget_lakehouse(row[0]["catalog"])
        from . import sharing
        sharing.forget_lakehouse(row[0]["catalog"])
        from . import dataroles
        dataroles.forget_lakehouse(row[0]["catalog"])
        from . import quality
        quality.forget_lakehouse(row[0]["catalog"])
        from . import folders
        folders.forget(project, f"lakehouse:{row[0]['catalog']}")
    from .reports import sync_workspaces
    await sync_workspaces([project])
    write_opa_data()
    if folder and folder.startswith("ws/"):      # Files/ (and anything else left) of this lakehouse
        from . import objstore
        await objstore.delete_prefix(folder + "/")


async def delete_workspace(user, project):
    names = {r["warehouse_id"]: r["catalog"] for r in db.q("select * from lakehouses where project_id=?", project)}
    for w in (await lk(user, "GET", "/warehouse", project))["warehouses"]:
        await purge_lakehouse(user, project, w["id"], names.get(w["id"], ""))
    await lk(user, "DELETE", "/project", project)
    forget_access()
    db.x("delete from workspace_owners where project_id=?", project)    # frees the creator's quota
    if re.fullmatch(r"[0-9a-f-]{36}", project):          # anything left in the workspace's folder
        from . import objstore
        await objstore.delete_prefix(f"ws/{project}/")


# ── SQL endpoints: Trino catalog + OPA mapping ──────────────────────────
def catalog_map() -> dict:
    m = dict(config.STATIC_CATALOGS)
    for r in db.q("select catalog, project_id, warehouse_name from lakehouses"):
        m[r["catalog"]] = f'{r["project_id"]}/{r["warehouse_name"]}'
    return m


OPA_PUBLISHED = {"sha": "", "failed_since": 0.0, "error": ""}    # (what OPA's file holds now, as far as Studio wrote it)


def opa_payload() -> str:
    from . import tablesecurity
    return json.dumps({"catalogs": catalog_map(), "catalog_managers": [config.OPS_SUB], "security": tablesecurity.opa_data(),
                       "guard": tablesecurity.guard_data(), "upkeep": upkeep_identities()})


def upkeep_identities() -> list[str]:
    """The workspaces' own identities: nightly maintenance runs as them, and only they may change how a query writes."""
    if not db.q("select 1 from sqlite_master where type='table' and name='identities'"):
        return []
    return sorted(r["sa_user_id"] for r in db.q("select sa_user_id from identities where sa_user_id != ''"))


def write_opa_data(force: bool = True):
    """OPA (run with --watch) reloads this file: catalog -> Lakekeeper warehouse, and who may
    create/drop catalogs (poldrix-ops only, deploy/opa-policies.sh). What was last written is remembered (OPA_PUBLISHED):
    a write that failed (a full disk) is tried again by every refresh until the file holds what Studio's database says,
    and the Status page says so meanwhile, instead of a newer, stricter rule waiting unseen for some other change.
    force=False: only when the file doesn't hold it yet."""
    import hashlib
    data = opa_payload()
    sha = hashlib.sha256(data.encode()).hexdigest()
    if not force and sha == OPA_PUBLISHED["sha"]:
        return
    path = config.OPA_DATA_FILE
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path))
        with os.fdopen(fd, "w") as f:
            f.write(data)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except OSError as e:
        OPA_PUBLISHED["failed_since"] = OPA_PUBLISHED["failed_since"] or time.time()
        OPA_PUBLISHED["error"] = str(e)[:200]
        raise
    OPA_PUBLISHED.update(sha=sha, failed_since=0.0, error="")


async def _wait_opa(catalog: str):
    async with httpx.AsyncClient(timeout=5) as h:
        for _ in range(30):
            r = await h.get(f"{config.OPA_URL}/v1/data/poldrix/catalogs/{catalog}")
            if r.status_code == 200 and r.json().get("result"):
                return
            await asyncio.sleep(0.5)
    raise ApiError("Permission bridge (OPA) did not pick up the new SQL endpoint in time.")


async def create_sql_endpoint(user: User, catalog: str, warehouse: str):
    write_opa_data()
    await _wait_opa(catalog)
    props = {
        "iceberg.catalog.type": "rest",
        "iceberg.rest-catalog.uri": f"{config.LAKEKEEPER}/catalog",
        "iceberg.rest-catalog.warehouse": warehouse,
        "iceberg.rest-catalog.security": "OAUTH2",
        "iceberg.rest-catalog.oauth2.credential": "trino:${ENV:POLDRIX_TRINO_CLIENT_SECRET}",
        "iceberg.rest-catalog.oauth2.server-uri": trinotoken.URI,     # (one cached token, not one per table access)
        "iceberg.rest-catalog.oauth2.scope": "openid",
        "iceberg.rest-catalog.oauth2.token-exchange-enabled": "false",
        "iceberg.rest-catalog.vended-credentials-enabled": "false",
        "fs.native-s3.enabled": "true",
        "s3.endpoint": config.S3_INTERNAL_ENDPOINT,
        "s3.region": "us-east-1",
        "s3.path-style-access": "true",
        # resolved by Trino from its own environment: no secrets in the statement
        "s3.aws-access-key": "${ENV:POLDRIX_S3_ACCESS_KEY}",
        "s3.aws-secret-key": "${ENV:POLDRIX_S3_SECRET_KEY}",
    }
    with_ = ",\n".join(f'"{k}" = \'{v}\'' for k, v in props.items())
    # as poldrix-ops, the only identity OPA lets create catalogs: a person who could run CREATE CATALOG
    # could point their endpoint's token URL anywhere and receive Trino's Lakekeeper secret. The
    # person's right to this warehouse was checked when they created it (as themselves) just before.
    if not NAME_RE.match(catalog):
        raise ApiError(f"invalid SQL endpoint name {catalog!r}")
    await run_sql(await _ops(), f"CREATE CATALOG {catalog} USING iceberg WITH ({with_})", catalog=None)


MAX_RESULT = 64 * 1024 * 1024       # of one result held in memory (Studio's is limited)
TOO_LARGE = "The result is too large to show (over 64 MB): select fewer columns or rows, or write it to a table."


from .dbread import weight                                          # noqa: E402 — (of one row)


# ── Trino (as the user) ─────────────────────────────────────────────────
# A SQL editor's run: its id (set by the request) and the cursors running for it, so Stop can cancel them.
import contextvars as _cv
RUN: _cv.ContextVar = _cv.ContextVar("sql_run", default=None)      # (person's sub, run id) or None
_RUNNING: dict[tuple[str, str], set] = {}
SOURCE: _cv.ContextVar = _cv.ContextVar("sql_source", default="poldrix-studio")      # who asks, for query insights (upkeep: insights.UPKEEP, quality checks: insights.checks_source)
_TYPES: _cv.ContextVar = _cv.ContextVar("sql_types", default=None)    # a list to fill with the result's column types


def stop_run(sub: str, run_id: str) -> int:
    """Cancel what a person's editor run has running in the SQL engine; how many statements were stopped."""
    n = 0
    for cur in list(_RUNNING.get((sub, run_id), ())):
        try:
            cur.cancel()
            n += 1
        except Exception:                                   # noqa: BLE001 (it may have just finished)
            pass
    return n


def _run_sql(token, query, catalog, schema, limit, session=None):
    conn = trino.dbapi.connect(host=config.TRINO_HOST, port=443, http_scheme="https",
                               auth=trino.auth.JWTAuthentication(token),
                               catalog=catalog, schema=schema, source=SOURCE.get(), session_properties=session)
    cur = conn.cursor()
    rows, size = [], 0
    run = RUN.get()
    if run:
        _RUNNING.setdefault(run, set()).add(cur)
    try:
        cur.execute(query)
        size = 0
        while not limit or len(rows) < limit:
            row = cur.fetchone()                           # (its client reads a page at a time, and weighs nothing)
            if row is None:
                break
            rows.append(row)
            size += weight(row)
            if size > MAX_RESULT:
                raise ApiError(TOO_LARGE)
        cols = [d[0] for d in cur.description] if cur.description else []
        if (types := _TYPES.get()) is not None:
            types[:] = [str(d[1] or "") for d in cur.description] if cur.description else []
        return cols, rows
    finally:
        if listcache.CHANGES.search(query):
            listcache.forget()
        if run and run in _RUNNING:
            _RUNNING[run].discard(cur)
            if not _RUNNING[run]:
                _RUNNING.pop(run, None)
        if (limit and len(rows) >= limit) or size > MAX_RESULT:     # more rows may be coming: stop Trino producing them
            try:
                cur.cancel()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass


ACCESS_HINT = ("Reading or changing a lakehouse needs a role in the workspace that owns it "
               "(viewer to read, contributor to write; a reader reads what the lakehouse's data access roles give). "
               "Platform admins see every workspace but still need that role for its data: add it under the "
               "workspace's Settings → Members.")


FRESH_ENDPOINT = 180              # seconds a new SQL endpoint may still be refused (OPA's cache)


def _fresh_endpoint(message: str, catalog: str | None) -> str | None:
    """A lakehouse made in the last few minutes that this error is about. OPA caches the
    lakehouse → warehouse lookup by name (~75 s), so a lakehouse recreated under a name used
    before is refused until that entry expires."""
    since = time.time() - FRESH_ENDPOINT
    for r in db.q("select catalog from lakehouses where created_at > ?", since):
        c = r["catalog"]
        if c == catalog or re.search(rf"\b{re.escape(c)}\b", message):
            return c
    return None


def explain(message: str, catalog: str | None = None) -> str:
    """Trino's terse access errors, with what to do about them."""
    if "Access Denied" in message or "PERMISSION_DENIED" in message:
        from . import viewsec
        if owner := viewsec.explain(message):
            return owner
        if fresh := _fresh_endpoint(message, catalog):
            return (f"The SQL endpoint of {fresh} is getting ready: a lakehouse created under a name "
                    "used before can take up to two minutes to open. Try again in a minute.")
        return f"{message} — {ACCESS_HINT}"
    if re.search(r"Schema '?dbo'? does not exist|Table '[^']*\.dbo\.[^']*' does not exist|Schema must be specified", message):
        return f"{message} (A table's name without a schema is looked for in dbo: write it as schema.table.)"
    if "Too many queued queries" in message:
        return "Too many of your queries are waiting already: six run at once, the others in line. Wait for some to end (Monitor shows them)."
    if "Namespace with name " in message and " is not empty" in message:
        return f"{message} Tables dropped from it may still wait in the recycle bin: delete them for good there first."
    return message


MAX_SCRIPT = 5_000_000          # characters of a script of statements
_PLAIN_SQL = re.compile(r"[^'\";/-]*")


def split_sql(text: str) -> list[str]:
    """A script's statements, split at semicolons outside quotes ('…', "…") and comments (--, /* */);
    statements that are only comments are dropped. Trino takes one statement, without a semicolon."""
    if len(text) > MAX_SCRIPT:
        raise ApiError(f"SQL is at most {MAX_SCRIPT:,} characters: load data from a file instead.")
    out, cur, i, n = [], [], 0, len(text)
    while i < n:
        if (j := _PLAIN_SQL.match(text, i).end()) > i:
            cur.append(text[i:j]); i = j
            continue
        c = text[i]
        if c in ("'", '"'):                                  # quoted ('' / "" escape themselves)
            j = i + 1
            while j < n:
                if text[j] == c:
                    if j + 1 < n and text[j + 1] == c:
                        j += 2
                        continue
                    break
                j += 1
            cur.append(text[i:j + 1]); i = j + 1
        elif text.startswith("--", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            cur.append(text[i:j]); i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            j = n if j < 0 else j + 2
            cur.append(text[i:j]); i = j
        elif c == ";":
            out.append("".join(cur)); cur = []; i += 1
        else:
            cur.append(c); i += 1
    out.append("".join(cur))
    code_only = lambda q: re.sub(r"--[^\n]*|/\*.*?(?:\*/|\Z)", "", q, flags=re.S).strip()
    return [q.strip() for q in out if code_only(q)]


MAX_SQL = 2_000_000             # characters of SQL for the query engine (which takes a million in one statement)


def short(sql: str) -> str:
    """The SQL, refused when it's too long to look at."""
    if len(sql or "") > MAX_SQL:
        raise ApiError(f"SQL is at most {MAX_SQL:,} characters: load data from a file instead.")
    return sql


DEFAULT_SCHEMA = "dbo"          # a table's name without a schema, as on Fabric's SQL endpoint


async def query_columns(user, query: str, catalog: str) -> list[tuple[str, str]]:
    """[(name, type)] of what a SELECT gives, without reading its rows (LIMIT 0), as the person."""
    types: list = []
    tok = _TYPES.set(types)
    try:
        cols, _ = await run_sql(user, f"SELECT * FROM ({query}) AS q LIMIT 0", catalog=catalog, limit=1)
    finally:
        _TYPES.reset(tok)
    return list(zip(cols, types + [""] * (len(cols) - len(types))))


async def run_sql(user, query, catalog=None, schema=None, limit=500, _healed=False, _rules_held=False):
    from . import lakeviews
    schema = schema or (DEFAULT_SCHEMA if catalog else None)
    parts = split_sql(short(query))
    if len(parts) == 1:                    # "SELECT 1;" is fine: Trino just doesn't take the semicolon
        query = parts[0]
    from . import procedures
    if catalog and procedures.is_exec(query):      # EXEC <saved query>(…): its statements, in order; the last one's result
        from . import lakefiles
        steps = split_sql(procedures.expand(lakefiles.project_of(catalog) or "", query, catalog))
        from . import procflow
        if procflow.has_flow(steps):                       # IF / WHILE / variables: Studio runs it statement by statement
            return await procflow.run(steps, lambda st: run_sql(user, st, catalog, schema, limit))
        out: tuple = ([], [])
        for k, st in enumerate(steps, start=1):
            try:
                out = await run_sql(user, st, catalog, schema, limit)
            except ApiError as e:
                raise ApiError(f"{'Statement ' + str(k) + ' of ' + str(len(steps)) + ': ' if len(steps) > 1 else ''}{e}") from None
        return out
    if lakeviews.is_statement(query):      # Fabric's materialized lake views (Studio keeps them)
        cols, rows = await lakeviews.execute(user, query, catalog, dialect="trino")   # this path is Trino SQL
        return cols, rows[:limit] if limit else rows
    from . import viewsec
    if view := viewsec.parse(query):      # views run as their reader unless they say otherwise (viewsec.py)
        query = view.sql
        old = await viewsec.replace_definer(lambda q: run_sql(user, q, catalog, schema, 0), view, catalog, schema, _q)
        if old:
            try:
                return await run_sql(user, query, catalog, schema, limit, _healed)
            except ApiError:
                try:
                    await run_sql(user, old, catalog, schema, 0)
                except ApiError as e:
                    log.warning("couldn't put back view %s: %s", ".".join(view.name), e)
                raise
    if not _rules_held:                    # a table with rules renamed: its rules go with it (tablesecurity.rename_with_rules)
        from . import tablesecurity
        if moved := tablesecurity.renamed_by(query, catalog, schema):
            return await tablesecurity.rename_with_rules(lambda: run_sql(user, query, catalog, schema, limit, _healed, True), *moved)
    await keep_fresh(user)
    try:
        try:
            return await asyncio.to_thread(_run_sql, user.token, query, catalog, schema, limit)
        except trino.exceptions.HttpError as e:
            if not refused(e):
                raise
            from . import auth
            was = user.token
            token = await auth.renewed(user)
            if token is None or token == was:
                raise ApiError("The SQL engine doesn't accept your sign-in any more: reload the page and sign in again.") from e
            return await asyncio.to_thread(_run_sql, token, query, catalog, schema, limit)
    except trino.exceptions.TrinoQueryError as e:
        from . import shortcuts
        if not _healed and await shortcuts.heal_stale(e.message):      # a shortcut whose source's columns changed: made again
            return await run_sql(user, query, catalog, schema, limit, _healed=True, _rules_held=_rules_held)
        raise ApiError(await about_drop(user, query, e.message, catalog) or await missing_schema(user, e.message)
                       or explain(e.message, catalog)) from e
    except (trino.exceptions.HttpError, trino.exceptions.TrinoConnectionError, OSError) as e:
        raise ApiError(engine_down(e)) from e


async def about_drop(user, query: str, message: str, catalog: str | None) -> str | None:
    """DROP and TRUNCATE that didn't work, with what they don't say: it's a view, it was dropped already, or a schema still has things in the recycle bin."""
    st = re.match(r"(?>\s|--[^\n]*(?:\n|$)|/\*.*?(?:\*/|\Z))*+(truncate|drop)\s+(\w+)", query, re.I | re.S)
    if not st:
        return None
    if "Cannot truncate a view" in (message or ""):
        return "That's a view: it has no rows of its own to empty. DROP VIEW removes it; the tables it reads stay as they are."
    from . import dropped, lakefiles
    verb = st[1].lower()

    async def waiting(lh):
        pid = lakefiles.project_of(lh)
        return [t for t in await dropped.list_for(user, pid, lh) if t["lakehouse"] == lh] if pid else []
    try:
        if m := re.search(r"Namespace with name '?([^' ]+)'? .*is not empty|Namespace with name '([^']+)' is not empty", message or ""):
            schema = m[1] or m[2]
            named = re.search(r"(?i)drop\s+schema\s+(?:if\s+exists\s+)?\"?([a-z0-9_]+)\"?\.\"?([a-z0-9_]+)\"?", query)
            lh = named[1].lower() if named and named[2].lower() == schema.lower() else catalog or ""
            names = [t["name"] for t in await waiting(lh) if t["schema"] == schema]
            if not names:
                return None
            return (f"Schema {schema} is still there, but what's dropped from it is gone: {len(names)} dropped item{'s' if len(names) != 1 else ''} ({', '.join(names[:5])}{', …' if len(names) > 5 else ''}) "
                    f"wait{'' if len(names) != 1 else 's'} in the recycle bin. Open Recycle bin in the lakehouse's list on the left and delete {'them' if len(names) != 1 else 'it'} for good, then drop the schema; or leave it: {'they go' if len(names) != 1 else 'it goes'} after {dropped.KEEP_DAYS} days.")
        m = re.search(r"(?:Table|View|Materialized view) '([^']+)' does not exist", message or "", re.I)
        if not m or len(p := m[1].split(".")) != 3:
            return None
        was = next((t for t in await waiting(p[0]) if t["schema"] == p[1] and t["name"].lower() == p[2]), None)
        if was:
            return f"{m[1]} was dropped already, and waits in the recycle bin: open Recycle bin in the lakehouse's list on the left to restore it or delete it for good."
    except Exception as e:                                                        # noqa: BLE001 — what Trino said will do
        log.debug("about %s: %s", verb, e)
    return None


_DENIED_ON = re.compile(r"Access Denied: Cannot [^:]*?\b([a-z][a-z0-9_]{0,62})\.([a-z_][a-z0-9_]{0,62})\b")


async def missing_schema(user, message: str) -> str | None:
    """Trino refuses what's in a schema that doesn't exist as "Access Denied" (there's nothing to have access to): say so."""
    m = _DENIED_ON.search(message or "")
    if not m:
        return None
    catalog, schema = m[1], m[2]
    try:
        _, rows = await run_sql(user, f'SHOW SCHEMAS FROM "{catalog}"', limit=5000)
    except Exception:                                    # noqa: BLE001 — can't see the lakehouse: the refusal stands
        return None
    if any(str(r[0]).lower() == schema for r in rows):
        return None
    yours = ', '.join(sorted(str(r[0]) for r in rows if r[0] != 'information_schema')) or 'none yet'
    # (the person sees only the schemas they may read: one they can't read isn't missing)
    try:
        _, every = await run_sql(await _ops(), f'SHOW SCHEMAS FROM "{catalog}"', limit=5000)
    except Exception:                                    # noqa: BLE001 — can't tell: the refusal, as Trino said it
        return None
    if any(str(r[0]).lower() == schema for r in every):
        from . import datagov, lakefiles
        pid = lakefiles.project_of(catalog)
        ws = (await datagov.workspace_names(pid)).get(pid, "") if pid else ""
        whose = f"workspace {ws}" if ws else "its workspace"
        return (f"You can't read {catalog}.{schema}: it's in {whose}, and nothing in it is open to you. Its admins can make you a member, "
                f"or share it with a workspace of yours (a data product's views are read by the subscribing workspace's members). "
                f"Schemas of {catalog} you can read: {yours}.")
    return (f"There's no schema {schema} in {catalog}: create it first (CREATE SCHEMA {catalog}.{schema}), "
            f"or use a schema that's there ({yours}).")


def refused(e: Exception) -> bool:
    """Trino answered that the token isn't valid (nothing has run yet: that comes first)."""
    return "error 401" in str(e)


def engine_down(e: Exception) -> str:
    """Trino unreachable (502 while it restarts, 500 before its OAuth2 client is up)."""
    if refused(e):
        return "The SQL engine doesn't accept your sign-in any more: reload the page and sign in again."
    return ("The SQL engine (Trino) isn't answering right now: it is probably restarting. "
            f"Try again in a minute. ({str(e).splitlines()[0][:160]})")


async def allowed(user, project) -> set[str]:
    """Lakekeeper's project actions for this person (what *they* may do)."""
    key = (_who(user), "actions", project)
    v = _cached(key)
    if v is not None:
        return set(v)
    try:
        acts = (await lk(user, "GET", "/project/actions", project)).get("allowed-actions", [])
    except ApiError:
        return set()
    v = {a["action"] if isinstance(a, dict) else a for a in acts}
    _remember(key, frozenset(v))
    return set(v)


async def require(user, project, action: str, what: str):
    """Refuse before Studio does anything with its own credentials on the person's behalf."""
    if action not in await allowed(user, project):
        raise Forbidden(f"Only workspace admins can {what}.")


async def is_member(user, project) -> bool:
    """Does the person hold a role in the workspace? (Platform admins can see workspaces they
    aren't members of; their data stays closed to them.) Unknown -> True."""
    from . import dataroles
    try:
        return bool(await dataroles.role_of(user, project))      # (the workspace's roles, cached for 30 s; its identity counts)
    except ApiError:
        return True


async def explore_shown(user, catalog):
    """explore() for a page: at most listcache.LISTS seconds old, where nothing changed in Studio."""
    async def ask():
        got = await explore(user, catalog)
        return got if any(s["tables"] for s in got) else listcache.Partial(got)       # (none at all: maybe the engine's answer didn't come)
    return await listcache.kept(("explore", user.sub, catalog), listcache.LISTS, ask)


async def explore(user, catalog):
    """Schemas with their tables and views (kind), as the user."""
    async def tables():
        try:
            return (await run_sql(user, f"SELECT table_schema, table_name, table_type FROM "
                                        f"{_q(catalog)}.information_schema.tables "
                                        f"WHERE table_schema NOT IN ('information_schema', 'system')"))[1]
        except ApiError:
            return []
    (_, schemas), rows = await asyncio.gather(run_sql(user, f"SHOW SCHEMAS FROM {_q(catalog)}"), tables())      # (side by side: every lakehouse page waits for both)
    by_schema: dict[str, list] = {s_: [] for (s_,) in schemas if s_ not in ("information_schema", "system")}
    for sch, name, ttype in rows:
        if name.startswith("_upsert_"):           # a running copy's temporary table
            continue
        by_schema.setdefault(sch, []).append({"name": name, "kind": "view" if ttype == "VIEW" else "table"})
    return [{"schema": k, "tables": sorted(v, key=lambda t: t["name"])} for k, v in sorted(by_schema.items())]


# ── tables, shortcuts ───────────────────────────────────────────────────
TYPE_RE = re.compile(r"^(boolean|integer|int|bigint|smallint|tinyint|real|double|date|uuid|varchar|"
                     r"varbinary|timestamp\(6\)|timestamp\(6\) with time zone|time\(6\)|"
                     r"decimal\(\d{1,2},\s?\d{1,2}\))$")


def _q(*parts):
    return ".".join('"' + p.replace('"', '""') + '"' for p in parts)


async def create_table(user, catalog, schema, table, columns: str):
    for n in (schema, table):
        if not NAME_RE.match(n) and not re.match(r"^[a-z][a-z0-9_]{0,62}$", n):
            raise ApiError(f"invalid name {n!r}")
    cols = []
    for c in [c.strip() for c in columns.split(",") if c.strip()]:
        name, _, typ = c.partition(" ")
        typ = typ.strip().lower()
        if not re.match(r"^[a-z_][a-z0-9_]{0,62}$", name) or not TYPE_RE.match(typ):
            raise ApiError(f"Column {c!r}: use 'name type', types like bigint, double, varchar, "
                           "date, timestamp(6), boolean, decimal(10,2).")
        cols.append(f'"{name}" {typ}')
    if not cols:
        raise ApiError("Add at least one column.")
    await run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {_q(catalog, schema)}")
    await run_sql(user, f"CREATE TABLE {_q(catalog, schema, table)} ({', '.join(cols)})")


async def drop_table(user, catalog, schema, table, view=False):
    await run_sql(user, f"DROP {'VIEW' if view else 'TABLE'} {_q(catalog, schema, table)}")
    from . import datagov, openlineage
    openlineage.forget_table(catalog, schema, table)
    datagov.dropped(catalog, schema, table)
    if view:
        from . import shortcuts
        shortcuts.forget(catalog, "table", f"{schema}.{table}")


async def describe(user, catalog, schema, table):
    _, rows = await run_sql(user, f"DESCRIBE {_q(catalog, schema, table)}")
    return [{"name": r[0], "type": r[1], "comment": r[3] if len(r) > 3 else ""} for r in rows]


async def create_shortcut(user, catalog, schema, name, source: str):
    """Fabric shortcut to a table in another lakehouse (see shortcuts.py)."""
    from . import shortcuts
    await shortcuts.create_table(user, catalog, schema, name, source)


# ── JupyterHub (service token) ──────────────────────────────────────────
async def hub(method, path, **kw):
    async with httpx.AsyncClient(timeout=60) as h:
        return await h.request(method, f"{config.HUB_API}{path}",
                               headers={"Authorization": f"token {config.HUB_TOKEN}"}, **kw)


async def server_headers(username: str) -> dict | None:
    """Authorization for one call to a person's own notebook server: a 60-second hub token that
    can only reach that one server. Studio's hub token never goes to a user server (it runs as the
    same Linux user as notebook code), so a leak there can't touch the hub or anyone else."""
    tok = await server_token(username, "access")
    return {"Authorization": f"token {tok}"} if tok else None


async def server_token(username: str, kind: str = "access") -> str | None:
    """A token of `username` limited to their notebook server, minted by the hub
    (/hub/api/poldrix/server-token): "access" reaches it for 60 s, "manage" starts/stops it for 5 min."""
    r = await hub("POST", f"/poldrix/server-token/{urllib.parse.quote(username, safe='')}", json={"kind": kind})
    return r.json().get("token") if r.status_code == 200 else None


async def spawn_status(username: str) -> dict:
    """Where this person's notebook server is: {"ready", "pending" ("spawn"/"stop"/None),
    "message" (the hub's latest progress line while it starts), "progress" (0-100)}."""
    q = urllib.parse.quote(username, safe="")
    r = await hub("GET", f"/users/{q}")
    srv = (r.json().get("servers") or {}).get("", {}) if r.status_code == 200 else {}
    out = {"ready": bool(srv.get("ready")), "pending": srv.get("pending"), "message": "", "progress": 0,
           "url": (r.json().get("server") if r.status_code == 200 else None) or srv.get("url")}
    if out["pending"] == "spawn":
        # the hub's progress stream (server-sent events): read what's there now, briefly
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(3, read=1.5)) as h:
                async with h.stream("GET", f"{config.HUB_API}/users/{q}/server/progress",
                                    headers={"Authorization": f"token {config.HUB_TOKEN}"}) as s:
                    async for line in s.aiter_lines():
                        if line.startswith("data:"):
                            ev = json.loads(line[5:])
                            out["message"] = ev.get("message") or out["message"]
                            out["progress"] = ev.get("progress") or out["progress"]
                            if ev.get("ready") or ev.get("failed"):
                                break
        except (httpx.HTTPError, ValueError):
            pass                              # (a read timeout just ends the look)
    return out


_prewarm_checked: dict[str, float] = {}


def notebook_used(username: str) -> None:
    db.x("insert into nb_use (username, at) values (?, ?) on conflict(username) do update set at=excluded.at",
         username, time.time())


def prewarm_soon(username: str | None) -> None:
    """Start this person's notebook server in the background if they've used notebooks lately
    (config.NB_PREWARM_DAYS) and it isn't running: by the time they open a notebook it's up, not
    a minute away. Checked at most every 2 minutes per person; idle servers are culled as usual."""
    if not username or config.NB_PREWARM_DAYS <= 0:
        return
    now = time.time()
    if now - _prewarm_checked.get(username, 0) < 120:
        return
    _prewarm_checked[username] = now
    rows = db.q("select at from nb_use where username=?", username)
    if not rows or now - rows[0]["at"] > config.NB_PREWARM_DAYS * 86400:
        return
    background.start(_prewarm(username))


async def _prewarm(username: str) -> None:
    try:
        st = await spawn_status(username)
        if st["ready"] or st["pending"]:
            return
        tok = await server_token(username, "manage")
        if not tok:
            return
        async with httpx.AsyncClient(timeout=30) as h:
            r = await h.post(f"{config.HUB_API}/users/{urllib.parse.quote(username, safe='')}/server",
                             headers={"Authorization": f"token {tok}"})
        log.info("prewarm %s: %s", username, r.status_code)
    except Exception as e:                       # noqa: BLE001 — best effort, never in the way
        log.warning("prewarm %s failed: %s", username, e)


async def stop_notebook_kernel(username: str, path: str) -> str:
    """Shut down the kernel of the notebook at `path` (as JupyterLab names it, shared/<folder>/<name>)
    in this person's server: "stopped", "busy" (left running: it's working), or "none"."""
    r = await hub("GET", f"/users/{urllib.parse.quote(username, safe='')}")
    base = (r.json().get("server") if r.status_code == 200 else None) or ""
    if not base:
        return "none"                                         # no server running
    h = await server_headers(username)
    if not h:
        return "none"
    async with httpx.AsyncClient(timeout=20) as c:
        s = await c.get(f"{base}api/sessions", headers=h)
        if s.status_code != 200:
            return "none"
        for sess in s.json():
            if sess.get("path") != path:
                continue
            if (sess.get("kernel") or {}).get("execution_state") == "busy":
                return "busy"
            await c.delete(f"{base}api/sessions/{sess['id']}", headers=h)
            return "stopped"
    return "none"


def notebook_template(lakehouse: str, workspace: str) -> dict:
    def md(s): return {"cell_type": "markdown", "metadata": {}, "source": s}
    def code(s): return {"cell_type": "code", "metadata": {}, "source": s,
                         "outputs": [], "execution_count": None}
    return {
        "nbformat": 4, "nbformat_minor": 5,
        "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3",
                                    "language": "python"},
                     "poldrix": {"workspace": workspace, "lakehouse": lakehouse}},
        "cells": [
            md(f"# {workspace} · default lakehouse `{lakehouse}`\n\n"
               "Everything here runs as you: the catalog, Trino and Spark all use your login. "
               "As in Fabric, `spark` and `lh` (this lakehouse) are ready in every cell: they attach "
               "on first use, and `%%sql` cells work straight away."),
            md("## SQL endpoint (Trino)"),
            code('lh.sql("SHOW SCHEMAS")'),
            md("## Spark"),
            code('spark.sql("SHOW NAMESPACES").show()'),
            md("Fabric-style code works too: `spark.read.parquet(\"Files/raw/x\")` reads this lakehouse's "
               "Files, `df.write.format(\"delta\").save(\"Tables/sales\")` writes the Iceberg table "
               "`dbo.sales`, `spark.read.table(\"<lakehouse>.sales\")` reads it, and `%%sql` cells run Spark SQL."),
            md("Create a table:\n\n```python\n"
               "spark.sql(\"CREATE NAMESPACE IF NOT EXISTS bronze\")\n"
               "spark.range(10).writeTo(\"bronze.numbers\").createOrReplace()\n```"),
        ],
    }
