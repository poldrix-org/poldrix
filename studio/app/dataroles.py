"""Data access roles (Fabric: OneLake security): what a workspace's *readers* may read in a lakehouse.

A workspace role, reader, sees the workspace and its items but no data by itself (Lakekeeper: describe on the project, no
select). A lakehouse's data access roles give readers some of it: schemas (all their tables, new ones too), single tables, and
Files folders. Viewers and up read everything anyway; a role changes nothing for them.

- Tables and schemas: grants in Lakekeeper (select on the table; on the namespace for a schema), so the same check holds for SQL,
  reports, notebooks, agents and the catalog. Row and column rules (tablesecurity) hold for readers as for viewers.
- Files: Studio's own Files paths (browser, download, REST, MCP, SQL on Files) let a reader into the role's folders only, and
  their Files credentials (S3) reach only those folders, read-only.

Grants made here are noted (data_role_grants) so a role that changes or goes takes back exactly those; the grants follow people
(a member who leaves, or becomes a viewer, loses them: members_changed) and tables (one dropped and made anew gets them again:
reconcile, every 10 minutes with the shared tables)."""
import json
import re
import time
import urllib.parse

from . import db, lakefiles, services as svc
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists data_roles (id integer primary key autoincrement, project_id text, catalog text, name text, tables text,
  folders text, members text, by text, at real, unique (catalog, name));
create table if not exists data_role_grants (catalog text, kind text, object_id text, label text, user_id text,
  primary key (kind, object_id, user_id));
"""
NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9 _-]{0,39}$")
FOLDER_RE = re.compile(r"^[\w .-]+$")                 # (no * or ?: they'd be wildcards in the credentials' S3 policy)
READS_ALL = ("admin", "member", "contributor", "viewer")
READER_CRED_SECONDS = 900                             # (a reader's S3 credentials: 15 minutes, so a removed reader loses them soon)
PART_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
MAX_ITEMS = 100


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _row(r: dict) -> dict:
    return {**r, "tables": json.loads(r["tables"] or "[]"), "folders": json.loads(r["folders"] or "[]"), "members": json.loads(r["members"] or "[]")}


def of_lakehouse(catalog: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from data_roles where catalog=? order by name collate nocase", catalog)]


def of_workspace(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from data_roles where project_id=? order by catalog, name collate nocase", pid)]


def clean_folder(path: str) -> str:
    """"Files/raw/2026" style, ending in "/"; "Files/" is all of Files."""
    p = (path or "").strip().strip("/")
    if p.lower() == "files" or p.lower().startswith("files/"):
        p = p[5:].strip("/")
    parts = [x for x in p.split("/") if x]
    if any(x in (".", "..") or not FOLDER_RE.match(x) for x in parts):
        raise ApiError(f"Not a folder: {path!r} (letters, digits, spaces, . - and _ in its names).")
    return "Files/" + "".join(x + "/" for x in parts)


def in_scope(path: str, scope: list[str] | None) -> bool:
    """Is a Files path (a file or a folder) in one of the folders, or one of them inside it? None: all of Files."""
    if scope is None:
        return True
    p = clean_folder(path)
    return any(p.startswith(f) for f in scope)


def leads_to(path: str, scope: list[str] | None) -> bool:
    """A folder on the way to one of them (shown, to get there, without its other contents)."""
    if scope is None:
        return True
    p = clean_folder(path)
    return any(f.startswith(p) for f in scope)


# ── who is a reader, and what their roles give ────────────────────────────
_roles_cache: dict[str, tuple[float, dict]] = {}


async def workspace_roles(pid: str) -> dict[str, str]:
    """{user id: role} of the workspace (as the platform: a reader may not read the assignments), for 30 seconds."""
    hit = _roles_cache.get(pid)
    if hit and hit[0] > time.time():
        return hit[1]
    roles = await svc.roles(await svc._ops(), pid)
    _roles_cache[pid] = (time.time() + 30, roles)
    return roles


def forget_roles(pid: str):
    _roles_cache.pop(pid, None)


async def role_of(user, pid: str) -> str:
    """Their role in the workspace ("" when they have none: a platform admin looking in); a miss reads the roles again."""
    if db.q("select 1 from identities where project_id=? and 'oidc~' || sa_user_id = ?", pid, user.lakekeeper_id):
        return "contributor"                           # (the workspace's own identity: its pipelines read and write it all)
    roles = await workspace_roles(pid)
    if user.lakekeeper_id not in roles:
        forget_roles(pid)
        roles = await workspace_roles(pid)
    return roles.get(user.lakekeeper_id, "")


async def is_reader(user, pid: str) -> bool:
    return await role_of(user, pid) not in READS_ALL


async def no_eventhouse(user, pid: str):
    """The eventhouse is read as the workspace (one read-only login): not for readers, whose data is what roles give."""
    if await is_reader(user, pid):
        raise Forbidden("Readers don't read the eventhouse: their data is what the lakehouses' data access roles give them.")


async def files_scope(user, pid: str, catalog: str) -> list[str] | None:
    """The Files folders this person may read in the lakehouse: None for all (admins, members, contributors, viewers), else what
    their roles give (perhaps nothing): anyone else, a reader or someone without a role, gets only that (fails closed)."""
    if not await is_reader(user, pid):
        return None
    out: list[str] = []
    for r in of_lakehouse(catalog):
        if user.lakekeeper_id in r["members"]:
            out += r["folders"]
    return sorted(set(out))


async def check_files(user, pid: str, catalog: str, path: str, folder: bool = False):
    """Refuse a reader a Files path outside their roles' folders (a folder on the way to one may be listed)."""
    scope = await files_scope(user, pid, catalog)
    if in_scope(path, scope) or (folder and leads_to(path, scope)):
        return scope
    raise Forbidden("Readers see only the Files folders their data access roles give them, and this isn't one.")


def filter_listing(entries: list[dict], folder: str, scope: list[str] | None) -> list[dict]:
    """A folder's entries a reader may see: those in their folders, and folders on the way to them."""
    if scope is None:
        return entries
    base = clean_folder(folder)
    out = []
    for e in entries:
        p = base + e["name"] + ("/" if e.get("dir") or e.get("is_dir") or e.get("kind") == "folder" else "")
        if in_scope(p, scope) or ((e.get("dir") or e.get("is_dir") or e.get("kind") == "folder") and leads_to(p, scope)):
            out.append(e)
    return out


# ── saving ────────────────────────────────────────────────────────────────
async def save(user, pid: str, catalog: str, name: str, tables: list[str], folders: list[str], members: list[str], role_id: int = 0) -> dict:
    """A role, as a workspace admin (who may see grants): tables ("schema" or "schema.table"), Files folders, members (e-mail
    addresses of the workspace's people). Its grants follow."""
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("That lakehouse isn't in this workspace.")
    await svc.require(user, pid, "read_grants", "set data access roles")
    name = " ".join((name or "").split())
    if not NAME_RE.match(name):
        raise ApiError("A role's name: letters, digits, spaces, - and _, up to 40, starting with a letter.")
    tabs = []
    for t in tables or []:
        t = t.strip().lower()
        if not t:
            continue
        parts = t.split(".")
        if len(parts) > 2 or not all(PART_RE.match(x) for x in parts):
            raise ApiError(f"Not a schema or schema.table: {t!r}.")
        tabs.append(t)
    fols = sorted({clean_folder(f) for f in folders or [] if f and f.strip()})
    if len(tabs) + len(fols) > MAX_ITEMS:
        raise ApiError(f"At most {MAX_ITEMS} tables, schemas and folders in a role.")
    roles = await workspace_roles(pid)
    ids = []
    for m in members or []:
        m = m.strip()
        if not m:
            continue
        if m.startswith("oidc~") and m in roles:
            ids.append(m)
            continue
        p = await svc.find_person(await svc._ops(), m)
        uid = (p["id"] if str(p["id"]).startswith("oidc~") else f"oidc~{p['id']}") if p else None    # (Lakekeeper's ids carry it)
        if not uid or uid not in roles:
            raise ApiError(f"{m} isn't in this workspace: add them under Settings → Members first (as reader).")
        ids.append(uid)
    ids = sorted(set(ids))
    if role_id:
        if not db.q("select 1 from data_roles where id=? and catalog=?", role_id, catalog):
            raise ApiError("No such role.")
        if db.q("select 1 from data_roles where catalog=? and name=? collate nocase and id<>?", catalog, name, role_id):
            raise ApiError(f"There's a role called {name} already.")
        db.x("update data_roles set name=?, tables=?, folders=?, members=?, by=?, at=? where id=?",
             name, json.dumps(sorted(set(tabs))), json.dumps(fols), json.dumps(ids), user.username, time.time(), role_id)
    else:
        if db.q("select 1 from data_roles where catalog=? and name=? collate nocase", catalog, name):
            raise ApiError(f"There's a role called {name} already.")
        role_id = db.x("insert into data_roles (project_id, catalog, name, tables, folders, members, by, at) values (?,?,?,?,?,?,?,?)",
                       pid, catalog, name, json.dumps(sorted(set(tabs))), json.dumps(fols), json.dumps(ids), user.username, time.time())
    missing = await sync(catalog)
    r = _row(db.q("select * from data_roles where catalog=? and name=?", catalog, name)[0])
    return {**r, "missing": missing}


async def delete(user, pid: str, catalog: str, role_id: int) -> dict:
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("That lakehouse isn't in this workspace.")
    await svc.require(user, pid, "read_grants", "set data access roles")
    db.x("delete from data_roles where id=? and catalog=?", role_id, catalog)
    await sync(catalog)
    return {"deleted": role_id}


# ── grants ────────────────────────────────────────────────────────────────
async def _object(ops, wh: str, item: str) -> tuple[str, str] | None:
    """("namespace" | "table", its id) in Lakekeeper, or None when it isn't there (yet)."""
    parts = item.split(".")
    ns = urllib.parse.quote(parts[0], safe="")
    if len(parts) == 1:
        r = await svc._rest(ops, "GET", f"/{wh}/namespaces/{ns}")
        nid = ((r or {}).get("properties") or {}).get("namespace_id")
        return ("namespace", nid) if nid else None
    r = await svc._rest(ops, "GET", f"/{wh}/namespaces/{ns}/tables/{urllib.parse.quote(parts[1], safe='')}")
    tid = ((r or {}).get("metadata") or {}).get("table-uuid")
    return ("table", tid) if tid else None


def _path(kind: str, wh: str, oid: str) -> str:
    return f"/permissions/namespace/{oid}/assignments" if kind == "namespace" else f"/permissions/warehouse/{wh}/table/{oid}/assignments"


async def _assign(ops, pid, kind, wh, oid, writes=(), deletes=()):
    """Writes and deletes of select tuples; when the batch is refused (one already there, or already gone), one at a time,
    each failing on its own. The ones that took: (written, deleted)."""
    body = {k: [{"type": "select", "user": u} for u in v] for k, v in (("writes", writes), ("deletes", deletes)) if v}
    if not body:
        return set(writes), set(deletes)
    try:
        await svc.lk(ops, "POST", _path(kind, wh, oid), pid, json=body)
        return set(writes), set(deletes)
    except ApiError as e:
        if " 404 " in str(e):
            return set(), set(deletes)                # (the object is gone: so are its grants)
    done_w, done_d = set(), set()
    for k, users, done in (("writes", writes, done_w), ("deletes", deletes, done_d)):
        for u in users:
            try:
                await svc.lk(ops, "POST", _path(kind, wh, oid), pid, json={k: [{"type": "select", "user": u}]})
                done.add(u)
            except ApiError as e:
                msg = str(e).lower()
                if "exist" in msg or "duplicate" in msg or ("not found" in msg and k == "deletes") or " 404 " in msg:
                    done.add(u)                       # (already so: as good as done)
    return done_w, done_d


def _shared_wants(kind: str, oid: str) -> set[str]:
    """Who table sharing (sharing.py) holds this very tuple for: never taken back here."""
    if kind != "table":
        return set()
    return {r["user_id"] for r in db.q("select user_id from table_grants where table_id=?", oid)}


async def sync(catalog: str, ops=None) -> list[str]:
    """The lakehouse's grants as its roles want them now (readers who are still in the workspace); only grants made here are
    taken back. What a role names that isn't there (yet) is returned."""
    pid = lakefiles.project_of(catalog)
    wh = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    wh = wh[0]["warehouse_id"] if wh else None
    ops = ops or await svc._ops()
    want: dict[tuple[str, str], set[str]] = {}
    labels: dict[tuple[str, str], str] = {}
    missing: list[str] = []
    unsure: set[str] = set()                          # (looked up with an error: its grants are kept until it can be)
    if pid and wh:
        forget_roles(pid)
        roles = await workspace_roles(pid)
        for r in of_lakehouse(catalog):
            people = {m for m in r["members"] if roles.get(m) == "reader"}
            for item in r["tables"]:
                try:
                    obj = await _object(ops, wh, item)
                except ApiError:
                    unsure.add(item)
                    continue
                if not obj:
                    missing.append(item)
                    continue
                want.setdefault(obj, set()).update(people)
                labels[obj] = item
    have: dict[tuple[str, str], set[str]] = {}
    for g in db.q("select kind, object_id, label, user_id from data_role_grants where catalog=?", catalog):
        if g["label"] in unsure:
            continue
        have.setdefault((g["kind"], g["object_id"]), set()).add(g["user_id"])
    failed = 0
    for obj in set(want) | set(have):
        add, drop = want.get(obj, set()) - have.get(obj, set()), have.get(obj, set()) - want.get(obj, set())
        keep = drop & _shared_wants(*obj)              # (a shared table's grant: sharing still wants it; only our note goes)
        try:
            written, deleted = await _assign(ops, pid, obj[0], wh, obj[1], writes=sorted(add), deletes=sorted(drop - keep))
        except Exception:                              # noqa: BLE001 — one object doesn't stop the others; the next round tries again
            failed += 1
            continue
        for u in (deleted | keep):
            db.x("delete from data_role_grants where kind=? and object_id=? and user_id=?", obj[0], obj[1], u)
        for u in written:
            db.x("insert or ignore into data_role_grants values (?,?,?,?,?)", catalog, obj[0], obj[1], labels.get(obj, ""), u)
    if failed:
        import logging
        logging.getLogger("studio.dataroles").warning("%s: %d grant change(s) didn't take; tried again within 10 minutes", catalog, failed)
    if pid and db.q("select 1 from table_security where catalog=? limit 1", catalog):
        from . import tablesecurity                    # (row and column rules, for the readers they hold for now)
        await tablesecurity.refresh([pid])
    return missing


async def members_changed(pid: str):
    forget_roles(pid)
    if db.q("select 1 from collab_servers where project_id=?", pid):    # (its co-editing server: shared with who's in it now; first,
        from . import collab                                            #  on its own: a failure below doesn't keep it shared)
        try:
            await collab.sync(pid)
        except Exception as e:                             # noqa: BLE001 — (the reconcile, every 10 minutes, tries again)
            print(f"studio: co-editing sharing of {pid}: {e!r}", flush=True)
    for r in db.q("select distinct catalog from data_roles where project_id=?", pid):
        await sync(r["catalog"])


async def reconcile() -> int:
    """Every lakehouse with roles (tables made anew, people who changed role elsewhere): grants changed."""
    n = 0
    for r in db.q("select distinct catalog from data_roles union select distinct catalog from data_role_grants"):
        before = db.q("select count(*) n from data_role_grants where catalog=?", r["catalog"])[0]["n"]
        try:
            await sync(r["catalog"])
        except Exception:                              # noqa: BLE001 — one lakehouse doesn't hold up the others
            import logging
            logging.getLogger("studio.dataroles").exception("data access roles of %s", r["catalog"])
            continue
        n += abs(db.q("select count(*) n from data_role_grants where catalog=?", r["catalog"])[0]["n"] - before)
    return n


def forget_lakehouse(catalog: str):
    db.x("delete from data_roles where catalog=?", catalog)
    db.x("delete from data_role_grants where catalog=?", catalog)


def described(r: dict, names: dict[str, str]) -> dict:
    """A role as pages and tools show it: members by name."""
    shown = bool(names)                                # (members, for who manages roles only)
    return {"id": r["id"], "name": r["name"], "tables": r["tables"], "folders": r["folders"],
            "members": [names.get(m, "someone who left") for m in r["members"]] if shown else [], "member_ids": r["members"] if shown else [],
            "by": r["by"], "at": r["at"]}
