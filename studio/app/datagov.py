"""Governance in Studio (docs/governance.md): Studio is where it lives.

- Domains group workspaces under a business area, with owners (named by platform admins) and stewards (named by
  its owners).
- Tables and items get governance information: description, owner, steward, contact; a table's columns get a
  description and a glossary term. Table and column descriptions are also written to the table as comments
  (Trino COMMENT ON): SQL tools, and the governance catalog's sync, see them there.
- The glossary: terms of a domain, or shared by all. A column links a term of its table's domain, a shared one, or an
  approved term of another domain (a conformed table using a department's meaning; the term stays that domain's).
- Health: what's documented, owned, certified (and whether that has run out), private data left unmasked,
  quality failing, owners who left; and a person's to-do from it.

Being a domain's owner or steward, or a table's owner or steward, lets someone read and change governance
information (metadata), never the data: that stays with workspace roles. Studio checks who may do what itself
(may_*), then writes what's Studio's own; column names of tables a person can't open come from what Studio
recorded (nightly maintenance, or a member opening the table), not from the data."""
import asyncio
import datetime as dt
import json
import re
import sqlite3
import time
import urllib.parse

from . import db
from .services import ApiError, Forbidden

ROLES = ("owner", "steward")
NAME = re.compile(r"^\S(?:.{0,78}\S)?$")
SOON_DAYS = 30                     # a certification that runs out within this is "ends soon"
# how a number column is shown where people read it (Excel through the feed, the add-in, Open in Excel): d3 formats, as a
# semantic model's measures have them ("" = as it is)
NUMBER_TYPES = ("tinyint", "smallint", "integer", "int", "bigint", "real", "double", "decimal")      # (columns that may have one)
LABEL_MOST = 80                    # a column's display name, at most
FORMATS = {"$,.0f": "$1,235", "$,.2f": "$1,234.56", ",.0f": "1,235", ",.2f": "1,234.56", ".1%": "12.3%", ".0%": "12%"}

SCHEMA = """
create table if not exists domains (id integer primary key autoincrement, name text unique collate nocase, description text,
  created_by text, at real);
create table if not exists domain_people (domain_id integer, sub text, name text, role text, by text, at real,
  primary key (domain_id, sub, role));
create table if not exists workspace_domains (project_id text primary key, domain_id integer, by text, at real);
create table if not exists asset_info (project_id text, ref text, description text, owner_sub text, owner_name text,
  steward_sub text, steward_name text, contact text, by text, at real, primary key (project_id, ref));
create table if not exists column_info (project_id text, ref text, col text, description text, term_id integer, by text, at real,
  primary key (project_id, ref, col));
create table if not exists table_columns (catalog text, schema_name text, table_name text, columns text, at real,
  primary key (catalog, schema_name, table_name));
create table if not exists glossary (id integer primary key autoincrement, domain_id integer, name text, definition text,
  synonyms text, status text, by text, at real);
create unique index if not exists ix_glossary_name on glossary (coalesce(domain_id, 0), name collate nocase);
create table if not exists gov_flags (name text primary key, at real);
create table if not exists cert_requests (id integer primary key autoincrement, project_id text, ref text, by_sub text, by_name text,
  note text, at real, status text, decided_by text, decided_at real, answer text);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = {r[1] for r in c.execute("pragma table_info(asset_info)")}
        if "owner_member" not in have:                    # (was the owner a member when named: only then can they "leave")
            c.execute("alter table asset_info add column owner_member integer")
        if "domain_id" not in have:                       # (a table's own domain, when it isn't its workspace's)
            c.execute("alter table asset_info add column domain_id integer")
        have = {r[1] for r in c.execute("pragma table_info(column_info)")}
        if "format" not in have:                          # (how a number column is shown: FORMATS)
            c.execute("alter table column_info add column format text")
        if "label" not in have:                           # (its display name: a header in Excel)
            c.execute("alter table column_info add column label text")
    from . import copyflags
    copyflags.init()                                      # (tables copied from another domain's data: dismissals)


def _clean(text, most: int) -> str:
    return str(text or "").strip()[:most]


# ── people ────────────────────────────────────────────────────────────────
_dir: dict = {"at": 0.0, "v": []}


async def directory() -> list[dict]:
    """Who signed in to Studio (latest per username), for finding someone by their exact username (MCP tools take one).
    Person pickers list the platform's people from pickpeople.everyone()."""
    if time.time() - _dir["at"] < 300:
        known = {p["sub"] for p in _dir["v"]}               # (kept, unless an account new to it signed in since: made anew, its id changed)
        if all(r["sub"] in known for r in db.q("select distinct sub from sessions where created_at >= ? and sub is not null", _dir["at"] - 1)):
            return _dir["v"]
    out: dict[str, dict] = {}
    latest: dict[str, str] = {}                           # a username made anew (the account deleted and created again): its last sign-in
    for r in db.q("select sub, username, name, max(created_at) at from sessions where sub is not null group by sub order by at"):
        if r["username"] and latest.get(r["username"]):
            out.pop(latest[r["username"]], None)
        latest[r["username"] or r["sub"]] = r["sub"]
        out[r["sub"]] = {"sub": r["sub"], "username": r["username"] or "", "name": r["name"] or r["username"] or "", "email": ""}
    _dir.update(at=time.time(), v=sorted(out.values(), key=lambda p: (p["name"] or p["username"]).lower()))
    return _dir["v"]


async def person(text: str) -> dict:
    """A person by their exact e-mail address (as the platform knows them) or exact username; one only."""
    t = str(text or "").strip().lower()
    if not t:
        raise ApiError("Name a person.")
    if "@" in t:
        from . import services as svc
        try:
            u = await svc.find_person(None, t)
        except Exception:                                 # noqa: BLE001
            u = None
        if u:
            return {"sub": str(u["id"]).removeprefix("oidc~"), "username": "", "name": u.get("name") or u.get("email") or t, "email": u.get("email") or t}
        try:
            inv = db.q("select sub, email from invites where email=? and accepted_at is null and sub is not null", t)
        except Exception:                                 # noqa: BLE001 — (no invitations kept here yet)
            inv = []
        if inv:                                           # (invited, not signed in yet: their account is there already)
            return {"sub": inv[0]["sub"], "username": "", "name": inv[0]["email"], "email": inv[0]["email"]}
        raise ApiError(f"Nobody uses {text[:80]!r} on the platform: pick them from the list, or check the address.")
    hits = [p for p in await directory() if t in (p["username"].lower(), p["sub"].lower())]
    if len(hits) != 1:
        raise ApiError(f"Nobody with the username {text[:60]!r}: use their e-mail address." if not hits
                       else f"Several people are {text[:60]!r}: use their e-mail address.")
    return hits[0]


def label(p: dict) -> str:
    return p.get("name") or p.get("username") or p.get("email") or p["sub"][:8]


_ws_names: dict = {"at": 0.0, "v": {}}


async def workspace_names(pid: str | None = None) -> dict[str, str]:
    """{pid: name} of every workspace (the platform operator's list), for governance that spans workspaces. pid: one that must be
    known if it exists (a workspace made a moment ago): the list is read again for it, at most every few seconds."""
    if pid and pid not in _ws_names["v"] and time.time() - _ws_names["at"] > 5:
        _ws_names["at"] = 0
    if time.time() - _ws_names["at"] > 60:
        from . import recycle, services as svc
        try:
            gone = recycle.workspaces()
            _ws_names["v"] = {w["project-id"]: w["project-name"] for w in (await svc.lk(await svc._ops(), "GET", "/project-list"))["projects"]
                              if w["project-id"] not in gone}
            _ws_names["at"] = time.time()
        except Exception:                                 # noqa: BLE001 — names known before, or none
            pass
    return _ws_names["v"]


def names_known() -> bool:
    """Was workspace_names() read a moment ago? Then a workspace that isn't in it is gone; otherwise nobody can say."""
    return time.time() - _ws_names["at"] < 120


# ── domains ───────────────────────────────────────────────────────────────
def domains() -> list[dict]:
    rows = db.q("select * from domains order by name collate nocase")
    people = db.q("select * from domain_people order by role desc, name collate nocase")
    counts = {r["domain_id"]: r["n"] for r in db.q("select domain_id, count(*) n from workspace_domains group by domain_id")}
    for d in rows:
        d["owners"] = [p for p in people if p["domain_id"] == d["id"] and p["role"] == "owner"]
        d["stewards"] = [p for p in people if p["domain_id"] == d["id"] and p["role"] == "steward"]
        d["workspaces"] = counts.get(d["id"], 0)
    return rows


def domain(did) -> dict:
    for d in domains():
        if str(d["id"]) == str(did):
            return d
    raise ApiError("No such domain.")


def save_domain(did, name: str, description: str, who: str) -> int:
    name = " ".join(str(name or "").split())
    if not NAME.match(name):
        raise ApiError("A domain's name: 1 to 80 characters.")
    clash = db.q("select id from domains where name=? collate nocase", name)
    if clash and str(clash[0]["id"]) != str(did or ""):
        raise ApiError(f"There's a domain {name} already.")
    if did:
        domain(did)
        db.x("update domains set name=?, description=? where id=?", name, _clean(description, 2000), int(did))
        return int(did)
    return db.x("insert into domains (name, description, created_by, at) values (?,?,?,?)", name, _clean(description, 2000), who, time.time())


def delete_domain(did):
    d = domain(did)
    if d["workspaces"]:
        raise ApiError(f"{d['name']} still holds {d['workspaces']} workspace(s): move them out first.")
    live = [r["ref"][len("table:"):] for r in db.q("select a.ref from asset_info a where a.domain_id=? and a.ref like 'table:%'", d["id"])
            if db.q("select 1 from table_columns where catalog || '.' || schema_name || '.' || table_name = ? union all "
                    "select 1 from table_maintenance where catalog || '.' || schema_name || '.' || table_name = ?", r["ref"][6:], r["ref"][6:])]
    if live:
        raise ApiError(f"Tables of other workspaces are in {d['name']} ({', '.join(live[:5])}{' …' if len(live) > 5 else ''}): "
                       "give them back to their workspace's domain first.")
    db.x("update asset_info set domain_id=null where domain_id=?", d["id"])     # (tables that are gone: nothing to give back)
    if db.q("select 1 from glossary where domain_id=? limit 1", d["id"]):
        raise ApiError(f"{d['name']} still has glossary terms: delete them, or make them shared, first.")
    db.x("delete from domain_people where domain_id=?", d["id"])
    from . import dlp
    dlp.init()
    db.x("delete from dlp_policy where scope=?", f"domain:{d['id']}")      # (its private data policy goes with it)
    db.x("delete from domains where id=?", d["id"])
    return d["name"]


def set_person(did, p: dict, role: str, on: bool, who: str):
    if role not in ROLES:
        raise ApiError("A domain's owner or steward.")
    d = domain(did)
    if on:
        db.x("insert or replace into domain_people values (?,?,?,?,?,?)", d["id"], p["sub"], label(p), role, who, time.time())
    else:
        if role == "owner" and len(d["owners"]) == 1 and d["owners"][0]["sub"] == p["sub"]:
            raise ApiError("A domain keeps at least one owner: add another first.")
        from .directory import engine
        g = engine.giving_group(d["id"], p["sub"], role)
        if g:
            raise ApiError(f"{label(p)} is a {role} of {d['name']} through the group {g}: take them out of that group, "
                           f"or stop making the group {role}s (Members tab), and the role goes within a minute.")
        db.x("delete from domain_people where domain_id=? and sub=? and role=?", d["id"], p["sub"], role)


def roles_of(sub: str) -> dict[int, set[str]]:
    """{domain id: {"owner", "steward"}} for a person."""
    out: dict[int, set[str]] = {}
    for r in db.q("select domain_id, role from domain_people where sub=?", sub):
        out.setdefault(r["domain_id"], set()).add(r["role"])
    return out


def domain_of(pid: str) -> dict | None:
    r = db.q("select domain_id from workspace_domains where project_id=?", pid)
    if not r:
        return None
    try:
        return domain(r[0]["domain_id"])
    except ApiError:
        return None


def workspaces_of(did) -> list[str]:
    return [r["project_id"] for r in db.q("select project_id from workspace_domains where domain_id=?", int(did))]


def set_workspace_domain(pid: str, did, who: str):
    from . import brands
    before = brands.of_workspace(pid)
    if did in (None, "", 0, "0"):
        db.x("delete from workspace_domains where project_id=?", pid)
        d = None
    else:
        d = domain(did)
        db.x("insert or replace into workspace_domains values (?,?,?,?)", pid, d["id"], who, time.time())
        db.x("update asset_info set domain_id=null where project_id=? and domain_id=?", pid, d["id"])     # (now simply the workspace's)
    try:
        db.x("delete from domain_proposals where project_id=?", pid)      # (settled: wsrequests.py)
    except sqlite3.OperationalError:                      # (not set up)
        pass
    if before or brands.of_workspace(pid):              # (its reports take the new domain's brand, or lose the old one's)
        brands.later([pid])
    return d


# ── who may do what ───────────────────────────────────────────────────────
def table_domain(pid: str, ref: str | None) -> dict | None:
    """The domain a table (or item) is in: its own, when it was given one, else its workspace's."""
    if ref:
        r = db.q("select domain_id from asset_info where project_id=? and ref=? and domain_id is not null", pid, ref)
        if r:
            try:
                return domain(r[0]["domain_id"])
            except ApiError:
                pass
    return domain_of(pid)


def set_table_domain(pid: str, ref: str, did, who: str) -> dict | None:
    """Put a table in a domain other than its workspace's, or back (did None/"" or the workspace's own)."""
    d = domain(did) if did not in (None, "", 0, "0") else None
    ws = domain_of(pid)
    save_info(pid, ref, who, domain_id=None if (d is None or (ws and d["id"] == ws["id"])) else d["id"])
    now = table_domain(pid, ref)
    for r in db.q("select c.col, g.domain_id, g.status from column_info c join glossary g on g.id=c.term_id where c.project_id=? and c.ref=?", pid, ref):
        if not term_fits(r, now):                                        # (draft terms of the domain it left: links go)
            db.x("update column_info set term_id=null where project_id=? and ref=? and col=?", pid, ref, r["col"])
    db.x("delete from column_info where project_id=? and ref=? and term_id is null and coalesce(description, '') = '' and coalesce(format, '') = '' and coalesce(label, '') = ''", pid, ref)
    return now


def domain_pids(did) -> list[str]:
    """The workspaces with tables in a domain: its own, and those with tables given to it."""
    return list(dict.fromkeys(workspaces_of(did) + [r["project_id"] for r in db.q("select distinct project_id from asset_info where domain_id=?", int(did))]))


async def name_people(user, pid: str, ref: str, p: dict, info: dict, keep_empty: bool = False, **names) -> dict:
    """Name a table's owner and steward (names: owner=, steward=, an address or username, or person()'s answer; empty: nobody, or as it is with
    keep_empty). p: powers() for this table. The table's new information."""
    if not may_assign(p):
        raise Forbidden("Only workspace admins and the domain's owners and stewards name a table's owner and steward.")
    who: dict = {}
    for role, text in names.items():
        if isinstance(text, dict):                        # (a person looked up already: many tables, one person)
            who[role] = text
            continue
        cur, text = info[f"{role}_sub"], text.strip()
        if not text:
            if not keep_empty:
                who[role] = None
        elif cur and text in (info[f"{role}_name"], cur):
            who[role] = {"sub": cur, "name": info[f"{role}_name"]}
        else:
            who[role] = await person(text)
    if who.get("owner") and who["owner"]["sub"] != info["owner_sub"]:
        who["owner_member"] = who["owner"]["sub"] in await _roles(pid)
    return save_info(pid, ref, user.username, **who)


async def powers(user, pid: str, ref: str | None = None) -> dict:
    """What this person may do with governance information in a workspace (of one table or item: its domain decides)."""
    from . import nbstore, services as svc
    try:
        read, write = await nbstore.access(user, pid)
        acts = await svc.allowed(user, pid) if read else set()
    except ApiError:
        read, write, acts = False, False, set()
    try:
        member = read and (await svc.is_member(user, pid))
    except Exception:                                     # noqa: BLE001 — as is_member: unknown counts as a member
        member = read
    d = table_domain(pid, ref)
    droles = roles_of(user.sub).get(d["id"], set()) if d else set()
    return {"member": member, "write": bool(write), "admin": "read_grants" in acts, "domain": d, "domain_roles": droles,
            "platform_admin": getattr(user, "kind", "") == "admin", "ws_domain": domain_of(pid)}


def may_see(p: dict, info: dict | None = None, sub: str = "") -> bool:
    """Read a table's governance information: members, the domain's people, platform admins, and the table's own owner and steward."""
    return p["member"] or bool(p["domain_roles"]) or p["platform_admin"] or bool(info and sub and sub in (info.get("owner_sub"), info.get("steward_sub")))


def may_endorse(p: dict) -> bool:
    """Promote (or take an endorsement off): contributors; certifying is may_assign's."""
    return p["write"] or may_assign(p)


def may_view_domain(user, d: dict) -> bool:
    """See a domain's workspaces and what needs attention there: its people and platform admins."""
    return getattr(user, "kind", "") == "admin" or bool(roles_of(user.sub).get(d["id"]))


def may_describe(p: dict, info: dict, sub: str) -> bool:
    return p["write"] or bool(p["domain_roles"]) or sub in (info.get("owner_sub"), info.get("steward_sub"))


def may_assign(p: dict) -> bool:
    """Name owners and stewards; certify."""
    return p["admin"] or bool(p["domain_roles"])


# ── governance information of tables and items ───────────────────────────
def table_ref(catalog: str, schema: str, table: str) -> str:
    return f"table:{catalog}.{schema}.{table}"


EMPTY = {"description": "", "owner_sub": None, "owner_name": "", "owner_member": None, "steward_sub": None, "steward_name": "", "contact": "", "by": "",
         "at": None, "domain_id": None}


def info(pid: str, ref: str) -> dict:
    r = db.q("select * from asset_info where project_id=? and ref=?", pid, ref)
    return {**EMPTY, **{k: v for k, v in (r[0] if r else {}).items() if v is not None}}


def all_info(pid: str) -> dict[str, dict]:
    return {r["ref"]: {**EMPTY, **{k: v for k, v in r.items() if v is not None}} for r in db.q("select * from asset_info where project_id=?", pid)}


def save_info(pid: str, ref: str, who: str, **changes) -> dict:
    """changes: description, contact, owner (person or None), steward (person or None), owner_member (were they a member then).
    What isn't given stays."""
    cur = info(pid, ref)
    row = {k: cur[k] for k in EMPTY}
    if "description" in changes:
        row["description"] = _clean(changes["description"], 20000)
    if "contact" in changes:
        row["contact"] = _clean(changes["contact"], 200)
    for role in ("owner", "steward"):
        if role in changes:
            p = changes[role]
            row[f"{role}_sub"], row[f"{role}_name"] = (p["sub"], label(p)) if p else (None, "")
    if "owner_member" in changes:
        row["owner_member"] = 1 if changes["owner_member"] else 0
    if "domain_id" in changes:
        row["domain_id"] = changes["domain_id"]
    if not any(row[k] for k in ("description", "owner_sub", "steward_sub", "contact", "domain_id")):
        db.x("delete from asset_info where project_id=? and ref=?", pid, ref)
        return info(pid, ref)
    db.x("insert or replace into asset_info (project_id, ref, description, owner_sub, owner_name, steward_sub, steward_name, contact, by, at, owner_member, domain_id) "
         "values (?,?,?,?,?,?,?,?,?,?,?,?)", pid, ref, row["description"], row["owner_sub"], row["owner_name"], row["steward_sub"],
         row["steward_name"], row["contact"], who, time.time(), row["owner_member"], row["domain_id"])
    return info(pid, ref)


def columns_info(pid: str, ref: str) -> dict[str, dict]:
    terms = {t["id"]: t for t in db.q("select g.id, g.name, g.definition, d.name as domain from glossary g left join domains d on d.id = g.domain_id")}
    return {r["col"]: {"description": r["description"] or "", "term_id": r["term_id"], "term": terms.get(r["term_id"]), "format": r["format"] or "",
                     "label": r["label"] or ""}
            for r in db.q("select * from column_info where project_id=? and ref=?", pid, ref)}


def shortcut_source(catalog: str, schema: str, table: str) -> tuple[str, list[str]] | None:
    """A table shortcut's source (its workspace and catalog/schema/table), followed through shortcuts of shortcuts (at most 3)."""
    from . import lakefiles, shortcuts
    parts, seen = None, 0
    while seen < 3:
        s = shortcuts.get(catalog, "table", f"{schema}.{table}")
        src = ((s or {}).get("source") or {}).get("table", "")
        if not src or len(src.split(".")) != 3:
            break
        catalog, schema, table = src.split(".")
        parts, seen = [catalog, schema, table], seen + 1
    pid = lakefiles.project_of(parts[0]) if parts else None
    return (pid, parts) if pid else None


def with_source(pid: str, parts: list[str]) -> tuple[dict, dict, str | None]:
    """(info, columns_info, source table) of a table, a shortcut's empty description, contact and column descriptions and terms taken from
    its source (a shortcut shows what its source is; what the shortcut says itself comes first). Source None: nothing was taken."""
    ref = table_ref(*parts)
    i, cols = info(pid, ref), columns_info(pid, ref)
    src = shortcut_source(*parts)
    if not src:
        return i, cols, None
    sref = table_ref(*src[1])
    si, scols, took = info(src[0], sref), columns_info(src[0], sref), False
    for k in ("description", "contact"):
        if not i[k] and si[k]:
            i, took = {**i, k: si[k]}, True
    for c, sc in scols.items():
        mine = cols.get(c) or {"description": "", "term_id": None, "term": None, "format": "", "label": ""}
        if any(not mine[k] and sc[k] for k in ("description", "term_id", "format", "label")):
            cols[c] = {"description": mine["description"] or sc["description"], "term_id": mine["term_id"] or sc["term_id"],
                       "term": mine["term"] if mine["term_id"] else sc["term"], "format": mine["format"] or sc["format"],
                       "label": mine["label"] or sc["label"]}
            took = True
    return i, cols, ".".join(src[1]) if took else None


def _subscribes(product_id: int, catalog: str) -> bool:
    """Has this lakehouse (ever) subscribed to the product: its views are the product's, whatever the subscription's state."""
    return bool(db.q("select 1 from product_subs where product_id=? and lakehouse=?", product_id, catalog))


def product_view_source(catalog: str, schema: str, table: str) -> list[str] | None:
    """The table a data product's view (product_<slug>.<table>__v<major>_<minor>) shows: a view in the product's own
    lakehouse, or in a lakehouse that subscribes to it; the table as that version publishes it."""
    from . import products
    m = re.fullmatch(r"(.+)__v(\d+)_(\d+)", table)
    if not schema.startswith("product_") or not m:
        return None
    for p in products.all_products():
        if products.view_schema(p) != schema:
            continue
        if p.get("catalog") != catalog and not _subscribes(p["id"], catalog):
            continue
        tables = next((v["tables"] for v in products.versions(p["id"]) if (v["major"], v["minor"]) == (int(m[2]), int(m[3]))), None)
        hit = next((t for t in (tables if tables is not None else p.get("tables") or []) if t.get("table") == m[1]), None)
        return [p["catalog"], hit["schema"], hit["table"]] if hit else None
    return None


def column_formats(catalog: str, schema: str, table: str) -> dict[str, str]:
    """{column: format} of a table as people should see it (column_display)."""
    return {c: v["format"] for c, v in column_display(catalog, schema, table).items() if v["format"]}


def column_labels(catalog: str, schema: str, table: str, columns: list[str]) -> list[str]:
    """Each column's header for people (column_display): its display name, else its own name. Display names alike, or
    like another column's own name (a shortcut's own one beside its source's), give way to the columns' own names: headers
    in Excel are each of their own."""
    show = column_display(catalog, schema, table)
    want = [(show.get(c) or {}).get("label") or c for c in columns]
    named = {c.lower() for c in columns}
    many = {h.lower() for h in want if sum(w.lower() == h.lower() for w in want) > 1}
    return [c if h.lower() != c.lower() and (h.lower() in many or h.lower() in named) else h for c, h in zip(columns, want)]


def column_display(catalog: str, schema: str, table: str) -> dict[str, dict]:
    """{column: {"format", "label"}} of a table as people should see it: its own, else (for each column without one) its
    source's: a shortcut's table, or the table a data product's view shows (followed at most 3 steps)."""
    from . import lakefiles
    out: dict[str, dict] = {}
    parts = [catalog, schema, table]
    for _ in range(4):
        pid = lakefiles.project_of(parts[0])
        if pid:
            for c, v in columns_info(pid, table_ref(*parts)).items():
                o = out.setdefault(c, {"format": "", "label": ""})
                for k in ("format", "label"):
                    o[k] = o[k] or v[k]
        src = shortcut_source(*parts)
        nxt = src[1] if src else product_view_source(*parts)
        if not nxt or nxt == parts:
            break
        parts = nxt
    return out


def term_fits(t: dict, table_dom: dict | None) -> bool:
    """May a column of a table in this domain link the term? Its own domain's, shared, or another domain's approved one."""
    return t["domain_id"] is None or t.get("status") == "approved" or bool(table_dom and t["domain_id"] == table_dom["id"])


def linkable_terms(pid: str, ref: str) -> list[dict]:
    """The terms a table's columns may link (with their domain's name), and those they link already."""
    d = table_domain(pid, ref)
    linked = {r["term_id"] for r in db.q("select term_id from column_info where project_id=? and ref=? and term_id is not null", pid, ref)}
    names = {x["id"]: x["name"] for x in db.q("select id, name from domains")}
    return [{**t, "domain_name": names.get(t["domain_id"], "")} for t in terms() if term_fits(t, d) or t["id"] in linked]


def linkable_by_name(pid: str, ref: str, name: str) -> dict | None:
    """A term by name for a table: of its domain or shared first, else another domain's ("<domain>/<term>" picks one)."""
    want = " ".join(str(name).split()).lower()
    d, every = table_domain(pid, ref), linkable_terms(pid, ref)
    hits = [t for t in every if t["name"].lower() == want]
    if not hits and "/" in want:                           # ("<domain>/<term>"; a term's own name may have a / in it)
        dom_name, _, term_name = want.partition("/")
        hits = [t for t in every if t["name"].lower() == term_name.strip() and t["domain_name"].lower() == dom_name.strip()]
    near = [t for t in hits if t["domain_id"] is None or (d and t["domain_id"] == d["id"])]
    if near or len(hits) == 1:
        return (near or hits)[0]
    if hits:
        raise ApiError(f"Several domains have a term {name!r}: name one as " + " or ".join(f"'{t['domain_name']}/{t['name']}'" for t in hits) + ".")
    return None


def save_column(pid: str, ref: str, col: str, description: str, term_id, who: str, fmt: str | None = None, label: str | None = None):
    """term_id: a term of the table's domain, a shared one, or another domain's approved one (a link it has stays).
    fmt: how the column is shown (FORMATS; "" as it is); label: its display name (a header in Excel; "" none). None keeps
    what it has. A label is checked against the table's other columns by check_labels."""
    description = _clean(description, 2000)
    was = db.q("select format, label from column_info where project_id=? and ref=? and col=?", pid, ref, col)
    if fmt is None:
        fmt = (was[0]["format"] if was else "") or ""
    label = " ".join(str((was[0]["label"] if was else "") or "" if label is None else label).split())[:LABEL_MOST]
    if fmt not in FORMATS and fmt != "":
        raise ApiError(f"No format {fmt!r}: " + ", ".join(f"{k} ({v})" for k, v in FORMATS.items()) + ', or "" for as it is.')
    tid = int(term_id) if str(term_id or "").isdigit() else None
    if tid is not None:
        r = db.q("select domain_id, status from glossary where id=?", tid)
        had = db.q("select 1 from column_info where project_id=? and ref=? and col=? and term_id=?", pid, ref, col, tid)
        if not r or not (had or term_fits(r[0], table_domain(pid, ref))):
            raise ApiError("No such glossary term (a term of this table's domain, a shared one, or another domain's approved one).")
    if not description and tid is None and not fmt and not label:
        db.x("delete from column_info where project_id=? and ref=? and col=?", pid, ref, col)
    else:
        db.x("insert or replace into column_info (project_id, ref, col, description, term_id, by, at, format, label) values (?,?,?,?,?,?,?,?,?)",
             pid, ref, col, description, tid, who, time.time(), fmt or None, label or None)


def check_labels(labels: dict[str, str], columns: list[str], now: dict[str, dict]) -> None:
    """Display names a table would have with these ({column: label, "" none}): each a header of its own, as Excel needs
    (no two alike, nor like another column's own name), else ApiError naming them."""
    heads: dict[str, str] = {}
    cols = columns or list({*now, *labels})
    own = {c.lower(): c for c in cols}
    for c in cols:
        h = " ".join(str(labels[c] if c in labels else (now.get(c) or {}).get("label") or "").split()) or c
        if h.lower() != c.lower() and h.lower() in own:              # ("City" for city is its own name, recapitalised)
            raise ApiError(f"{c}'s display name {h!r} is the name of the column {own[h.lower()]}: another one, please.")
        if h.lower() in heads:
            raise ApiError(f"{c} and {heads[h.lower()]} would both be headed {h!r}: a display name of its own for each.")
        heads[h.lower()] = c


def remember_columns(catalog: str, schema: str, table: str, columns: list):
    """A table's columns as last seen: [(name, type)], so its governance page shows them to people who can't open it. Types
    in the SQL endpoint's spelling whoever read them (the catalog says int and string); a change goes into the table's
    schema history (contracts.py)."""
    from . import contracts
    cols = [[str(c[0]), contracts.spelled(c[1])] for c in columns][:2000]
    before = known_columns(catalog, schema, table)
    db.x("insert or replace into table_columns values (?,?,?,?,?)", catalog, schema, table, json.dumps(cols), time.time())
    try:
        contracts.seen(catalog, schema, table, before, cols)
    except Exception as e:                                # noqa: BLE001 — never in the way of remembering
        print(f"studio: schema history of {catalog}.{schema}.{table}: {e!r}", flush=True)


async def reload_columns(catalog: str, schema: str, table: str) -> bool:
    """One table's columns read again from the catalog, as the platform operator (names and types only). False: not there."""
    import urllib.parse
    from . import services as svc
    lh = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    if not lh:
        return False
    ops = await svc._ops()
    ns = schema.split(".")
    t = await svc._rest(ops, "GET", f"/{lh[0]['warehouse_id']}/namespaces/{urllib.parse.quote(chr(31).join(ns), safe='')}/tables/{urllib.parse.quote(table, safe='')}")
    md = (t or {}).get("metadata", {})
    sch = next((x for x in md.get("schemas", []) if x.get("schema-id") == md.get("current-schema-id")), None)
    if not sch:
        return False
    remember_columns(catalog, schema, table, [(f["name"], _typ(f.get("type"))) for f in sch.get("fields", [])])
    return True


async def is_table(user, catalog: str, schema: str, table: str) -> bool:
    """A table (not a view) in the catalog, as this person can see it: what may join the inventory."""
    import urllib.parse
    from . import services as svc
    r = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    if not r:
        return False
    try:
        t = await svc._rest(user, "GET", f"/{r[0]['warehouse_id']}/namespaces/{urllib.parse.quote(chr(31).join(schema.split('.')), safe='')}"
                                          f"/tables/{urllib.parse.quote(table, safe='')}")
    except Exception:                                     # noqa: BLE001
        return False
    return bool(t and t.get("metadata"))


def known_columns(catalog: str, schema: str, table: str) -> list[list[str]]:
    r = db.q("select columns from table_columns where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    return json.loads(r[0]["columns"]) if r else []


def renamed(pid: str, old: str, new: str):
    for t in ("asset_info", "column_info", "cert_requests"):
        db.x(f"update or replace {t} set ref=? where project_id=? and ref=?", new, pid, old)


def forget(pid: str, ref: str):
    for t in ("asset_info", "column_info", "cert_requests"):
        db.x(f"delete from {t} where project_id=? and ref=?", pid, ref)
    if ref.startswith("lakehouse:"):
        prefix = f"table:{ref[len('lakehouse:'):]}."
        for t in ("asset_info", "column_info", "cert_requests"):
            db.x(f"delete from {t} where project_id=? and substr(ref, 1, ?) = ?", pid, len(prefix), prefix)
        db.x("delete from table_columns where catalog=?", ref[len("lakehouse:"):])


DROPPED_DAYS = 8                   # a dropped table can be restored for 7 days (dropped.py): its information is kept a day longer


def dropped(catalog: str, schema: str, table: str):
    """A table was dropped: it leaves the inventory. Its governance information stays, for when it's restored from the bin, and is
    forgotten DROPPED_DAYS later if the table didn't come back (tidy) — so a new table of that name doesn't inherit it."""
    from . import contracts
    if contracts.contract(catalog, schema, table) and known_columns(catalog, schema, table):
        db.x("insert into schema_changes (catalog, schema_name, table_name, at, added, removed, retyped, breaks, mailed) values (?,?,?,?,?,?,?,?,?)",
             catalog, schema, table, time.time(), "[]", "[]", "[]", json.dumps(["the table was dropped"]), None)
    for t in ("table_columns", "table_maintenance"):
        db.x(f"delete from {t} where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    if db.q("select 1 from sqlite_master where type='table' and name='view_defs'"):
        db.x("delete from view_defs where catalog=? and schema_name=? and view_name=?", catalog, schema, table)
    db.x("insert or ignore into gov_flags values (?, ?)", f"dropped:{catalog}.{schema}.{table}", time.time())


def is_view(catalog: str, schema: str, name: str) -> bool:
    """A view (or a table shortcut, which is one) Studio knows: never in a listing of tables, and not gone because of that."""
    have = {r["name"] for r in db.q("select name from sqlite_master where type='table' and name in ('view_defs', 'shortcuts')")}
    return bool("view_defs" in have and db.q("select 1 from view_defs where catalog=? and schema_name=? and view_name=?", catalog, schema, name)
                or "shortcuts" in have and db.q("select 1 from shortcuts where kind='table' and catalog=? and path=?", catalog, f"{schema}.{name}"))


def not_listed(catalog: str, schema: str, table: str):
    """A listing of the lakehouse's tables no longer has it: dropped, unless it's a view (its page put its columns in the
    inventory). A view only leaves the inventory; its description, owner, steward and contract stay."""
    if is_view(catalog, schema, table):
        db.x("delete from table_columns where catalog=? and schema_name=? and table_name=?", catalog, schema, table)
    else:
        dropped(catalog, schema, table)


def tidy():
    """Governance information of dropped tables that weren't restored in time goes; a table that came back keeps it."""
    from . import lakefiles
    for r in db.q("select name, at from gov_flags where name like 'dropped:%'"):
        full = r["name"][len("dropped:"):]
        c, s, t = (full.split(".") + ["", "", ""])[:3]
        live = db.q("select 1 from table_columns where catalog=? and schema_name=? and table_name=? union all "
                    "select 1 from table_maintenance where catalog=? and schema_name=? and table_name=?", c, s, t, c, s, t)
        if live or is_view(c, s, t):
            db.x("delete from gov_flags where name=?", r["name"])
        elif time.time() - r["at"] > DROPPED_DAYS * 86400:
            pid = lakefiles.project_of(c)
            if pid:
                forget(pid, table_ref(c, s, t))
            from . import contracts
            contracts.forget(c, s, t)
            db.x("delete from gov_flags where name=?", r["name"])


def forget_workspace(pid: str):
    for t in ("asset_info", "column_info", "workspace_domains", "cert_requests"):
        db.x(f"delete from {t} where project_id=?", pid)


# ── into the table itself ─────────────────────────────────────────────────
def _lit(text: str) -> str:
    return "'" + str(text).replace("'", "''") + "'"


def _id(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


async def write_comments(user, pid: str, catalog: str, schema: str, table: str, description: str | None = None,
                         columns: dict[str, str] | None = None, may_write_data: bool = False) -> str:
    """Table and column descriptions as the table's own comments (COMMENT ON), as the person when they may change the
    table, otherwise as the workspace identity (Studio checked who may describe it). "" when written, else why not."""
    from . import maintenance, services as svc, pipelines as pl
    full = ".".join(_id(x) for x in (catalog, schema, table))
    stmts = []
    if description is not None:
        stmts.append(f"COMMENT ON TABLE {full} IS {_lit(description) if description.strip() else 'NULL'}")
    note = ""
    if columns:                                           # (a column comment is a new table schema: a sink stops on it)
        from . import realtime
        try:
            sunk = (catalog.lower(), schema.lower(), table.lower()) in await realtime.sink_tables()
        except Exception:                                 # noqa: BLE001 — not known: don't risk it
            sunk = True
        if sunk:
            columns, note = {}, ("column descriptions kept in Studio only: an eventhouse sink writes this table, and a "
                                 "changed table schema would stop it")
    for col, text in (columns or {}).items():
        stmts.append(f"COMMENT ON COLUMN {full}.{_id(col)} IS {_lit(text) if text.strip() else 'NULL'}")
    if not stmts:
        return note
    try:
        if may_write_data:
            for s in stmts:
                await svc.run_sql(user, s, catalog=catalog)
        elif pl.identity(pid) is not None:
            tok = maintenance.Token(pid)
            for s in stmts:
                await maintenance._sql(tok, s, catalog)
        else:
            return "kept in Studio only: the workspace has no identity to write it into the table (Settings)"
    except Exception as e:                                # noqa: BLE001 — Studio's own copy is what counts
        return f"kept in Studio only: writing it into the table failed ({str(e)[:160]})"
    return note


# ── the glossary ──────────────────────────────────────────────────────────
STATUSES = ("draft", "approved")


def _term(r: dict) -> dict:
    return {**r, "synonyms": json.loads(r["synonyms"] or "[]")}


def terms(domain_id=None, q: str = "") -> list[dict]:
    rows = [_term(r) for r in db.q("select * from glossary order by name collate nocase")]
    if domain_id not in (None, ""):
        rows = [r for r in rows if str(r["domain_id"] or "") in (str(domain_id), "")]
    if q:
        ql = q.lower()
        rows = [r for r in rows if ql in r["name"].lower() or ql in (r["definition"] or "").lower() or any(ql in s.lower() for s in r["synonyms"])]
    return rows


def term(tid) -> dict:
    r = db.q("select * from glossary where id=?", int(tid)) if str(tid).isdigit() else []
    if not r:
        raise ApiError("No such glossary term.")
    return _term(r[0])


def save_term(tid, name: str, definition: str, synonyms, domain_id, status: str, who: str) -> int:
    name = " ".join(str(name or "").split())
    if not NAME.match(name):
        raise ApiError("A term: 1 to 80 characters.")
    if status not in STATUSES:
        raise ApiError("A term is a draft or approved.")
    did = int(domain_id) if str(domain_id or "").isdigit() else None
    if did is not None:
        domain(did)
    syn = list(dict.fromkeys(" ".join(s.split()) for s in (synonyms if isinstance(synonyms, list) else str(synonyms or "").split(",")) if s.strip()))[:20]
    clash = db.q("select id from glossary where coalesce(domain_id, 0)=? and name=? collate nocase", did or 0, name)
    if clash and str(clash[0]["id"]) != str(tid or ""):
        raise ApiError(f"There's a term {name} already" + (" in this domain." if did else " shared by all."))
    if tid:
        old = term(tid)
        if (did is not None and old["domain_id"] != did) or (status != "approved" and old["status"] == "approved"):
            for r in db.q("select project_id, ref, col from column_info where term_id=?", int(tid)):   # (moved, or a draft again: links from tables
                if not term_fits({"domain_id": did, "status": status}, table_domain(r["project_id"], r["ref"])):  # it doesn't fit any more go)
                    db.x("update column_info set term_id=null where project_id=? and ref=? and col=?", r["project_id"], r["ref"], r["col"])
        db.x("update glossary set domain_id=?, name=?, definition=?, synonyms=?, status=?, by=?, at=? where id=?",
             did, name, _clean(definition, 4000), json.dumps(syn), status, who, time.time(), int(tid))
        return int(tid)
    return db.x("insert into glossary (domain_id, name, definition, synonyms, status, by, at) values (?,?,?,?,?,?,?)",
                did, name, _clean(definition, 4000), json.dumps(syn), status, who, time.time())


def delete_term(tid) -> str:
    t = term(tid)
    db.x("update column_info set term_id=null where term_id=?", t["id"])
    db.x("delete from column_info where term_id is null and coalesce(description, '') = '' and coalesce(format, '') = '' and coalesce(label, '') = ''")
    db.x("delete from glossary where id=?", t["id"])
    return t["name"]


def term_uses(tid) -> list[dict]:
    """The columns linked to a term: [{pid, catalog, schema, table, col}]."""
    out = []
    for r in db.q("select project_id, ref, col from column_info where term_id=? order by ref, col", int(tid)):
        _, _, rest = r["ref"].partition(":")
        parts = rest.split(".")
        if len(parts) == 3:
            out.append({"pid": r["project_id"], "catalog": parts[0], "schema": parts[1], "table": parts[2], "col": r["col"]})
    return out


def may_edit_term(user, t_domain_id) -> bool:
    if getattr(user, "kind", "") == "admin":
        return True
    mine = roles_of(user.sub)
    if t_domain_id in (None, ""):
        return any("owner" in r for r in mine.values())
    return bool(mine.get(int(t_domain_id)))


# ── health ────────────────────────────────────────────────────────────────
_roles_cache: dict[str, tuple[float, dict]] = {}


async def _roles(pid: str) -> dict[str, str]:
    """{sub: role} of a workspace, as the platform operator sees it (for "left"); {} when that can't be told."""
    hit = _roles_cache.get(pid)
    if hit and time.time() - hit[0] < 300:
        return hit[1]
    from . import services as svc
    try:
        v = {k.removeprefix("oidc~"): r for k, r in (await svc.roles(await svc._ops(), pid)).items()}
    except Exception:                                     # noqa: BLE001
        v = {}
    _roles_cache[pid] = (time.time(), v)
    return v


_refreshed: dict[str, float] = {}
REFRESH_SECONDS, REFRESH_TABLES, COLUMNS_DAYS = 600, 400, 1
_tasks: set = set()                                       # (background work keeps a reference until it's done)


def _later(coro) -> bool:
    try:
        t = asyncio.get_running_loop().create_task(coro)
    except RuntimeError:
        coro.close()
        return False
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return True


async def _all(ops, path: str, key: str) -> list | None:
    """Every page of a catalog listing; None when it can't be read whole."""
    from . import services as svc
    out, token = [], None
    for _ in range(100):
        r = await svc._rest(ops, "GET", path, params={"pageSize": 1000, **({"pageToken": token} if token else {})})
        if r is None:
            return None
        out += r.get(key, [])
        token = r.get("next-page-token")
        if not token:
            return out
    return None


async def fresh(pid: str):
    """Before health(): the first time a workspace is looked at, its inventory at once; after that in the background when stale."""
    if pid not in _refreshed:
        await refresh(pid)
    elif time.time() - _refreshed[pid] > REFRESH_SECONDS:
        _later(refresh(pid))


def _typ(t) -> str:
    return t if isinstance(t, str) else str((t or {}).get("type", "nested"))


async def refresh(pid: str, force: bool = False):
    """A workspace's tables and their columns from the catalog itself, as the platform operator (names and types only, never data),
    at most every REFRESH_SECONDS: for workspaces nobody opened lately and maintenance doesn't cover (no workspace identity).
    Tables that are gone are forgotten here."""
    if time.time() - _refreshed.get(pid, 0) < (60 if force else REFRESH_SECONDS):
        return
    _refreshed[pid] = time.time()
    tidy()
    from . import pipelines as pl
    if not force and pl.identity(pid) is not None and db.q(
            "select 1 from table_maintenance t join lakehouses l on l.catalog=t.catalog where l.project_id=? limit 1", pid):
        return                                            # (nightly maintenance lists its tables and columns, as the workspace identity)
    import urllib.parse
    from . import services as svc
    try:
        ops = await svc._ops()
    except Exception:                                     # noqa: BLE001 — what Studio knows still shows
        return
    gate = asyncio.Semaphore(6)
    known = {(r["catalog"], r["schema_name"], r["table_name"]): r["at"] for r in
             db.q("select t.catalog, t.schema_name, t.table_name, t.at from table_columns t join lakehouses l on l.catalog=t.catalog where l.project_id=?", pid)}

    async def load(cat, wh, ns, name):
        async with gate:
            t = await svc._rest(ops, "GET", f"/{wh}/namespaces/{urllib.parse.quote(chr(31).join(ns), safe='')}/tables/{urllib.parse.quote(name, safe='')}")
        md = (t or {}).get("metadata", {})
        sch = next((x for x in md.get("schemas", []) if x.get("schema-id") == md.get("current-schema-id")), None)
        if sch:
            remember_columns(cat, ".".join(ns), name, [(f["name"], _typ(f.get("type"))) for f in sch.get("fields", [])])

    for lh in db.q("select catalog, warehouse_id from lakehouses where project_id=?", pid):
        try:
            seen, todo_, whole = set(), [], True
            nss = await _all(ops, f"/{lh['warehouse_id']}/namespaces", "namespaces")
            if nss is None:
                continue                                  # (can't be told: what's known stays)
            for ns in nss:
                enc = urllib.parse.quote(chr(31).join(ns), safe="")
                idents = await _all(ops, f"/{lh['warehouse_id']}/namespaces/{enc}/tables", "identifiers")
                if idents is None:
                    whole = False
                    continue
                for ident in idents:
                    key = (lh["catalog"], ".".join(ns), ident["name"])
                    seen.add(key)
                    if time.time() - (known.get(key) or 0) > COLUMNS_DAYS * 86400 and len(todo_) < REFRESH_TABLES:
                        todo_.append(load(lh["catalog"], lh["warehouse_id"], ns, ident["name"]))
            await asyncio.gather(*todo_, return_exceptions=True)
            if whole:
                for key in [k for k in known if k[0] == lh["catalog"] and k not in seen]:
                    not_listed(*key)
        except Exception as e:                            # noqa: BLE001 — the other lakehouses still
            print(f"studio: governance inventory of {lh['catalog']}: {e!r}", flush=True)


def inventory(pid: str) -> list[tuple[str, str, str]]:
    """A workspace's tables as Studio knows them: from the last maintenance, and the catalog (refresh)."""
    cats = [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=?", pid)]
    out: set[tuple[str, str, str]] = set()
    if cats:
        marks_ = ",".join("?" * len(cats))
        out |= {(r["catalog"], r["schema_name"], r["table_name"]) for r in
                db.q(f"select catalog, schema_name, table_name from table_maintenance where catalog in ({marks_})", *cats)}
        out |= {(r["catalog"], r["schema_name"], r["table_name"]) for r in
                db.q(f"select catalog, schema_name, table_name from table_columns where catalog in ({marks_})", *cats)}
        cuts = {(r["catalog"], r["path"]) for r in db.q(f"select catalog, path from shortcuts where kind='table' and catalog in ({marks_})", *cats)}
        out = {x for x in out if (x[0], f"{x[1]}.{x[2]}") not in cuts}      # (a table shortcut's governance is its source's: with_source)
    return sorted(out)


CHASE_AFTER, CHASE_SPAN = 60, 90


def relied_on_long(pid: str, today: dt.date) -> dict[str, str]:
    """{table ref: since (YYYY-MM-DD)} of tables shared with another domain for CHASE_AFTER days or more, by a share running
    beyond CHASE_SPAN days (renewed, or given a later end): many rely on them, so the domain's to-do asks for certification.
    (Products are chased as products: productwarranty.to_do.)"""
    import sqlite3
    out: dict[str, str] = {}
    try:
        rows = db.q("select catalog, schema_name, table_name, at, until from table_shares where project_id=? and policy='across'", pid)
    except sqlite3.OperationalError:                                  # (sharing not set up: nothing shared)
        return out
    for r in rows:
        since = dt.date.fromtimestamp(r["at"] or 0)
        try:
            end = dt.date.fromisoformat(str(r["until"] or "")[:10])
        except ValueError:
            end = None
        if (today - since).days >= CHASE_AFTER and (end is None or (end - since).days > CHASE_SPAN):
            ref = table_ref(r["catalog"], r["schema_name"], r["table_name"])
            out[ref] = min(out.get(ref, since.isoformat()), since.isoformat())
    return out


def _cert(mark: dict | None, today: dt.date) -> str:
    """"", "certified", "soon" (runs out within SOON_DAYS), "expired"."""
    if not mark or mark.get("state") != "certified":
        return ""
    until = mark.get("until")
    if not until:
        return "certified"
    try:
        d = dt.date.fromisoformat(str(until)[:10])
    except ValueError:
        return "certified"
    return "expired" if d < today else "soon" if (d - today).days <= SOON_DAYS else "certified"


# what can need attention: key -> (short label, serious?, the part of a table's governance page that fixes it), most serious first
ISSUES = {"private": ("Private data not masked", True, "security"), "quality": ("Quality checks fail", True, "quality"),
          "expired": ("Certification ran out", True, "gov-endorse"), "asked": ("Certification asked for", False, "gov-endorse"),
          "copied": ("Copied data", False, "gov-copies"), "left": ("Owner left", False, "gov-people"),
          "soon": ("Certification runs out soon", False, "gov-endorse"),
          "uncertified": ("Relied on across domains, not certified", False, "gov-endorse"), "undescribed": ("No description", False, "gov-about"),
          "owner": ("No owner", False, "gov-people"), "columns": ("Columns without a description", False, "gov-columns")}


# in a list, one line per table: what a badge says, and the one button (most pressing first; the anchor is ISSUES')
NEEDS = {"private": "private data not masked", "quality": "quality checks fail", "expired": "certification ran out", "asked": "certification asked",
         "copied": "copied data", "left": "owner left", "soon": "certification runs out soon", "uncertified": "relied on, not certified",
         "undescribed": "no description", "owner": "no owner", "columns": "columns not described"}
STEPS = {"private": "Mask it", "quality": "See the checks", "asked": "Decide", "expired": "Certify again", "left": "Name an owner", "undescribed": "Describe it",
         "copied": "Look at the copy", "soon": "Certify again", "uncertified": "Certify it", "owner": "Name an owner", "columns": "Describe them"}
ASK = {"private": "Who can mask it", "quality": "Who can fix it"}        # (who isn't in the workspace: its admins are on the table's governance page)


def shown(x: dict, member: bool = True) -> dict:
    """A table that needs something, for a list's line: {"needs": [(label, serious?, href)], "what": what exactly, "act": (label, href)}.
    member: may open the workspace; others get to what they can see, the table's governance page."""
    from . import privatedata
    page = f"/governance/t/{x['pid']}/{x['catalog']}/{x['schema']}/{x['table']}"
    own = f"/w/{x['pid']}/lh/{x['catalog']}?schema={urllib.parse.quote(x['schema'])}&table={urllib.parse.quote(x['table'])}"

    def href(k):
        part = ISSUES[k][2]
        return (f"{own}#{part}" if member else f"{page}#gov-facts") if part in ("quality", "security") else f"{page}#{part}"
    kinds = list(dict.fromkeys(x["kinds"]))
    what = [f"Holds {privatedata.in_words(x['private'])}"] if "private" in kinds and x.get("private") else []
    what += x.get("copies") or [] if "copied" in kinds else []
    said = dict(zip(x["kinds"], x["issues"]))
    what += [said[k] for k in kinds if k in ("asked", "expired", "soon", "left", "columns", "uncertified")]
    if said.get("quality") == "quality checks can't run":
        what.append(said["quality"])
    kinds.sort(key=list(ISSUES).index)                    # (the most serious first; the button is that one's)
    step = kinds[0] if kinds else None
    says = STEPS if member else {**STEPS, **ASK}
    return {"needs": [(NEEDS[k], ISSUES[k][1], href(k)) for k in kinds],
            "what": " · ".join(w[:1].upper() + w[1:] if i == 0 else w for i, w in enumerate(what)), "act": (says[step], href(step)) if step else ("Open", page)}


ADMIN_KINDS = ("asked", "copied")                       # (a workspace's admins see these of its tables too, in any domain)


def issue_counts(problems: list[dict]) -> list[tuple[str, str, int]]:
    """[(key, label, how many tables)] in ISSUES' order, of those that occur."""
    n = {k: sum(1 for p in problems if k in p["kinds"]) for k in ISSUES}
    return [(k, ISSUES[k][0], n[k]) for k in ISSUES if n[k]]


def by_severity(problems: list[dict]) -> list[dict]:
    from . import privatedata
    order = list(ISSUES)
    return sorted(problems, key=lambda p: (min(order.index(k) for k in p["kinds"]), privatedata.worst(p.get("private") or []), -len(p["kinds"])))


async def health(pid: str, today: dt.date | None = None) -> dict:
    """{"tables": n, "described": n, "owned": n, "certified": n, "expired": n, "problems": [{catalog, schema, table, issues: [...]}]}"""
    from . import marks, privatedata, quality, tablesecurity
    today = today or dt.date.today()
    await fresh(pid)
    tables = inventory(pid)
    infos, ms = all_info(pid), marks.all_for(pid)
    q_state = {x["name"]: x["state"] for x in quality.list_for(pid)}
    from . import qualityincidents
    q_open, q_accepted = qualityincidents.failing_tables_open(pid), qualityincidents.accepted_tables(pid)   # (accepted until a date: not to do)
    secured = {f"{x['catalog']}.{x['schema_name']}.{x['table_name']}" for x in tablesecurity.list_for(pid)}
    private = privatedata.tables_with(pid)
    from . import copyflags
    copied = copyflags.open_for(pid)                      # (written from another domain's data, not dismissed)
    roles = await _roles(pid)
    wsd = domain_of(pid)
    doms = {x["id"]: x for x in domains()}
    people_of = {did: {p["sub"] for p in (x["owners"] + x["stewards"])} for did, x in doms.items()}
    cols_doc = {r["ref"]: r["n"] for r in db.q("select ref, count(*) n from column_info where project_id=? and coalesce(description, '') != '' group by ref", pid)}
    asked = {r["ref"]: r["by_name"] for r in db.q("select ref, by_name from cert_requests where project_id=? and status='open'", pid)}
    chase = relied_on_long(pid, today)
    out = {"tables": len(tables), "described": 0, "owned": 0, "certified": 0, "expired": 0, "problems": [], "rows": []}
    for c, s, t in tables:
        name, ref = f"{c}.{s}.{t}", table_ref(c, s, t)
        i, issues, kinds = infos.get(ref, EMPTY), [], []
        did = i["domain_id"] if i["domain_id"] in doms else (wsd["id"] if wsd else None)
        dpeople = people_of.get(did, set())
        row = {"domain_id": did, "described": bool(i["description"]), "owned": bool(i["owner_sub"]), "certified": False, "expired": False}
        out["rows"].append(row)

        def add(kind, text):
            issues.append(text)
            kinds.append(kind)
        if i["description"]:
            out["described"] += 1
        else:
            add("undescribed", "no description")
        if i["owner_sub"]:
            out["owned"] += 1
            if roles and i["owner_member"] and i["owner_sub"] not in roles and i["owner_sub"] not in dpeople:
                add("left", f"owner {i['owner_name']} left")
        else:
            add("owner", "no owner")
        cert = _cert(ms.get(ref), today)
        if cert in ("certified", "soon"):
            out["certified"] += 1
            row["certified"] = True
            ncols = len(known_columns(c, s, t))
            if ncols and cols_doc.get(ref, 0) < ncols:
                add("columns", f"{ncols - cols_doc.get(ref, 0)} of {ncols} columns without a description")
        if cert == "soon":
            add("soon", f"certification runs out on {ms[ref]['until']}")
        elif cert == "expired":
            out["expired"] += 1
            row["expired"] = True
            add("expired", f"certification ran out on {ms[ref]['until']}")
        if asked.get(ref):
            add("asked", f"{asked[ref]} asked for certification")
        if ref in chase and cert not in ("certified", "soon"):
            add("uncertified", f"shared with another domain since {chase[ref]}, for longer than {CHASE_SPAN} days: certify it")
        if private.get(name) and name not in secured:
            add("private", "private data not masked")
        if q_state.get(name) in ("failing", "broken") and (name in q_open or name not in q_accepted):
            add("quality", "quality checks fail" if q_state[name] == "failing" else "quality checks can't run")
        for f in copied.get(name, []):
            add("copied", copyflags.text(f))
        if issues:
            out["problems"].append({"catalog": c, "schema": s, "table": t, "issues": issues, "kinds": kinds, "owner_sub": i["owner_sub"],
                                    "steward_sub": i["steward_sub"], "domain_id": did, "copies": [copyflags.brief(f) for f in copied.get(name, [])],
                                    "private": private.get(name, []) if "private" in kinds else []})
    out["problems"] = by_severity(out["problems"])
    return out


def of_domain(h: dict, did) -> dict:
    """A workspace's health, of only its tables in one domain."""
    rows = [r for r in h["rows"] if r["domain_id"] == did]
    return {"tables": len(rows), "described": sum(r["described"] for r in rows), "owned": sum(r["owned"] for r in rows),
            "certified": sum(r["certified"] for r in rows), "expired": sum(r["expired"] for r in rows),
            "problems": [p for p in h["problems"] if p["domain_id"] == did], "rows": rows}


async def domain_health(did, names: dict[str, str], known: dict[str, dict] | None = None, only: set[str] | None = None) -> dict[str, dict]:
    """{pid: health of its tables in this domain} for every workspace with tables in it (only: of these workspaces); known: health
    already worked out ({pid: health}, filled in)."""
    pids = [p for p in domain_pids(did) if p in names and (only is None or p in only)]
    known = known if known is not None else {}
    left = [p for p in pids if p not in known]
    known.update(zip(left, await asyncio.gather(*(health(p) for p in left))))
    out = {p: of_domain(known[p], int(did)) for p in pids}
    own = set(workspaces_of(did))
    return {p: h for p, h in out.items() if h["tables"] or p in own}


def total(hs) -> dict:
    hs = list(hs)
    return {k: sum(h[k] for h in hs) for k in ("tables", "described", "owned", "certified", "expired")}


def score(h: dict) -> int:
    """One number for a list: documented and owned, out of 100."""
    n = h["tables"]
    return round(100 * (h["described"] + h["owned"]) / (2 * n)) if n else 100


MISSING = {"owner", "undescribed"}                    # (what a whole schema is often missing, and is filled in for all its tables at once)


def in_production(rows: list[dict]) -> list[dict]:
    """Of a to-do, the tables outside dev and test workspaces (deployments.before_production)."""
    from . import deployments
    early = deployments.before_production()
    return [r for r in rows if r["pid"] not in early]


def grouped(rows: list[dict]) -> list[dict]:
    """A to-do for the page: tables of one schema that miss the same (only an owner, a description or both) become one line,
    {"group": [rows], pid, workspace, catalog, schema, kinds, may_assign}, at the first one's place; the rest stays as it is."""
    key = lambda r: (r["pid"], r["catalog"], r["schema"], tuple(sorted(r["kinds"]))) if set(r["kinds"]) <= MISSING else None
    groups: dict[tuple, list[dict]] = {}
    for r in rows:
        if key(r):
            groups.setdefault(key(r), []).append(r)
    out = []
    for r in rows:
        g = groups.get(key(r)) if key(r) else None
        if not g or len(g) < 2:
            out.append(r)
        elif g[0] is r:
            out.append({k: r[k] for k in ("pid", "workspace", "catalog", "schema", "kinds")} | {"group": g, "may_assign": all(x["role"] for x in g)})
    return out


async def todo(user, names: dict[str, str], known: dict[str, dict] | None = None) -> list[dict]:
    """What needs this person: in domains they own or steward, and tables they own or steward anywhere.
    names: {pid: workspace name} of every workspace (the operator's list); known: health already worked out, {pid: health}.
    [{pid, workspace, catalog, schema, table, issues, why}]"""
    mine = roles_of(user.sub)
    pids = {pid: "domain" for did in mine for pid in domain_pids(did)}
    role_of = {did: ("owner" if "owner" in r else "steward") for did, r in mine.items()}
    for r in db.q("select distinct project_id from asset_info where owner_sub=? or steward_sub=?", user.sub, user.sub):
        pids.setdefault(r["project_id"], "table")
    out = []
    from . import copyflags, privatedata
    for p_ in {r["project_id"] for r in db.q("select distinct project_id from cert_requests where status='open'")} | copyflags.pids_with_open():
        if p_ not in pids and (await _roles(p_)).get(user.sub) == "admin":   # (requests reach who can answer them; copies, the admins)
            pids[p_] = "admin"
    pids = {p: v for p, v in pids.items() if p in names}  # (not workspaces in the recycle bin)
    known = known or {}
    left = [p for p in pids if p not in known]
    known = {**known, **dict(zip(left, await asyncio.gather(*(health(p) for p in left))))}
    for pid, h in ((p, known[p]) for p in pids):
        ws_admin = (await _roles(pid)).get(user.sub) == "admin"
        for p in h["problems"]:
            own = user.sub in (p["owner_sub"], p["steward_sub"])
            in_mine = p["domain_id"] in mine                     # (by the table's own domain: a workspace can hold several)
            answers = in_mine or ws_admin
            if pids[pid] == "domain" and not in_mine and not own and not (ws_admin and set(p["kinds"]) & set(ADMIN_KINDS)):
                continue
            if "asked" in p["kinds"] and not answers:          # (who asked, or owns it, can't answer it: not theirs to do)
                keep = [i for i, k in enumerate(p["kinds"]) if k != "asked"]
                p = {**p, "issues": [p["issues"][i] for i in keep], "kinds": [p["kinds"][i] for i in keep]}
                if not p["kinds"]:
                    continue
            if not in_mine and not own:                          # (a workspace admin outside the table's domain: only the requests and copies)
                keep = [i for i, k in enumerate(p["kinds"]) if k in ADMIN_KINDS and ws_admin]
                if not keep:
                    continue
                p = {**p, "issues": [p["issues"][i] for i in keep], "kinds": [p["kinds"][i] for i in keep]}
            out.append({"pid": pid, "workspace": names.get(pid, pid[:8]), **p, "why": "yours" if own else "your domain",
                        "role": role_of.get(p["domain_id"], "") if in_mine else ("admin" if ws_admin else "")})
    order = list(ISSUES)
    return sorted(out, key=lambda r: (r["why"] != "yours", min(order.index(k) for k in r["kinds"]), privatedata.worst(r.get("private") or []), r["workspace"].lower(), r["catalog"], r["schema"], r["table"]))


def todo_domains(rows: list[dict], ds: list[dict], mine: dict) -> list[tuple[int, str, int]]:
    """The to-do per domain, for its chips: [(id, name, tables)] of the domains this person looks after, and any other with tables on it;
    0: tables of no domain."""
    n: dict[int, int] = {}
    for r in rows:
        n[r["domain_id"] or 0] = n.get(r["domain_id"] or 0, 0) + 1
    known = {d["id"] for d in ds}
    out = [(d["id"], d["name"], n.get(d["id"], 0)) for d in ds if d["id"] in mine or n.get(d["id"])]
    left = sum(v for k, v in n.items() if k not in known)
    return out + ([(0, "No domain", left)] if left else [])


def todo_parts(rows: list[dict], sub: str, ds: list[dict], fold: bool = True) -> list[dict]:
    """The to-do for the page, in the order somebody works through it: tables they own or steward, those of the domains they look
    after, those of workspaces they only administer: [{key, title, n, rows (grouped), fold}]. fold: who does it instead, for an owner
    whose domains all have a steward (somebody else); then the part starts closed."""
    own = [r for r in rows if r["why"] == "yours"]
    dom = [r for r in rows if r["why"] != "yours" and r["role"] != "admin"]
    adm = [r for r in rows if r["why"] != "yours" and r["role"] == "admin"]
    by = {d["id"]: d for d in ds}
    others: list[str] = []
    for did in dict.fromkeys(r["domain_id"] for r in dom) if fold else []:
        ss = by.get(did, {}).get("stewards") or []
        if not ss or sub in {p["sub"] for p in ss}:              # (nobody else does it, or it's this person's own work)
            others = []
            break
        others += [p["name"] for p in ss if p["name"] not in others]
    who = "" if not others else others[0] if len(others) == 1 else f"{', '.join(others[:-1])} and {others[-1]}"
    return [{"key": k, "title": t, "n": len(rs), "rows": grouped(rs), "fold": f, "one": len(others) == 1}
            for k, t, rs, f in (("own", "where you are owner or steward", own, ""), ("domain", "in the domains you look after", dom, who),
                                ("admin", "in workspaces you administer", adm, "")) if rs]


def theirs(rows: list[dict], sub: str, ds: list[dict]) -> int:
    """How many tables of a to-do are this person's to do: not those a steward looks after for a domain's owner (todo_parts' folded part)."""
    return sum(p["n"] for p in todo_parts(rows, sub, ds) if not p["fold"])


def listed(rows: list[dict], answers: list[dict]) -> list[dict]:
    """A to-do without what stands under "Waiting for your answer" already: a table this person is asked to certify is there, and in
    the list only when something serious is wrong with it too. answers: waiting.for_person's."""
    asked = {a["url"].partition("#")[0] for a in answers if a["kind"] == "certification"}
    out = []
    for r in rows:
        if "asked" in r["kinds"] and f"/governance/t/{r['pid']}/{r['catalog']}/{r['schema']}/{r['table']}" in asked:
            keep = [i for i, k in enumerate(r["kinds"]) if k != "asked"]
            if not any(ISSUES[r["kinds"][i]][1] for i in keep):
                continue
            r = {**r, "kinds": [r["kinds"][i] for i in keep], "issues": [r["issues"][i] for i in keep]}
        out.append(r)
    return out


_counts: dict[str, tuple[float, int]] = {}
_counting: set[str] = set()


def todo_count(user) -> int:
    """How many tables need this person (the menu's badge, Home, the tab; theirs()): never waits; what was counted last, counted again in the background
    every five minutes at most. Production only: not dev and test workspaces. 0 for people who look after nothing. Table shares ending soon or ended lately count too, for
    the admins of both workspaces (sharing.todo); tables to make a data product of are only a hint (not counted)."""
    import sqlite3
    from . import sharing
    sub = user.sub
    try:
        shares_due = bool(sharing.attention())
    except sqlite3.OperationalError:
        shares_due = False
    if not roles_of(sub) and not shares_due and not db.q("select 1 from asset_info where owner_sub=? or steward_sub=? limit 1", sub, sub):
        return 0
    at, n = _counts.get(sub, (0.0, 0))
    if time.time() - at > 300 and sub not in _counting:
        _counting.add(sub)

        async def count():
            try:
                names = await workspace_names()
                due = len((await sharing.todo(user, names))["shares"]) if shares_due else 0
                _counts[sub] = (time.time(), theirs(in_production(await todo(user, names)), sub, domains()) + due)
            except Exception:                             # noqa: BLE001 — the badge keeps its number
                _counts[sub] = (time.time(), n)
            finally:
                _counting.discard(sub)
        if not _later(count()):
            _counting.discard(sub)
    return n


def counted(sub: str, n: int):
    """The to-do was worked out anyway (the Governance page): the badge has it at once."""
    _counts[sub] = (time.time(), n)


def for_ai(tables) -> tuple[dict[str, str], dict[str, dict[str, str]], list[dict]]:
    """What people wrote about tables ("lakehouse.schema.table"), for the data agent and AI helpers: ({table: description},
    {table: {column: "description (term)"}}, [glossary terms linked to their columns])."""
    from . import lakefiles
    docs, cols, tids = {}, {}, set()
    terms = {t["id"]: t for t in (_term(r) for r in db.q("select * from glossary"))}
    for name in tables:
        parts = name.split(".")
        pid = lakefiles.project_of(parts[0]) if len(parts) == 3 else None
        if not pid:
            continue
        ref = table_ref(*parts)
        i = info(pid, ref)
        if i["description"]:
            docs[name] = i["description"][:600]
        for col, c in columns_info(pid, ref).items():
            text = c["description"][:160]
            if c["term"]:
                tids.add(c["term"]["id"])
                text = f"{text} (term: {c['term']['name']})".strip()
            if text:
                cols.setdefault(name, {})[col] = text
    return docs, cols, [terms[t] for t in sorted(tids) if t in terms]


# ── reminders ─────────────────────────────────────────────────────────────
async def _mail_of(ops, sub: str) -> str:
    from . import services as svc
    try:
        u = await svc.lk(await svc._ops(), "GET", f"/user/oidc~{sub}")       # (a token that's current: the loop can take a while)
    except Exception:                                     # noqa: BLE001 — left, or unknown
        return ""
    return (u or {}).get("email") or ""


async def remind(today: dt.date | None = None) -> int:
    """Certifications that end within SOON_DAYS, and those that ran out: one mail each time, to the table's owner and steward
    and its domain's stewards (or owners). They may not be members, so this isn't mailer.send (members only), but
    its delivery, within the workspace's daily limit."""
    from . import config, mailer, marks, people, services as svc
    if not mailer.enabled():
        return 0
    today = today or dt.date.today()
    names = await workspace_names()
    ops = await svc._ops()
    sent = 0
    for r in db.q("select project_id, ref from item_marks where state='certified' and coalesce(until, '') != '' and ref like 'table:%'"):
        m = marks.get(r["project_id"], r["ref"])
        stage = _cert(m, today)
        if stage not in ("soon", "expired") or r["project_id"] not in names:
            continue
        flag = f"remind:{r['project_id']}:{r['ref']}:{m['until']}:{stage}"
        if db.q("select 1 from gov_flags where name=?", flag):
            continue
        i, d = info(r["project_id"], r["ref"]), table_domain(r["project_id"], r["ref"])
        subs = [x for x in (i["owner_sub"], i["steward_sub"]) if x] + [p["sub"] for p in ((d["stewards"] or d["owners"]) if d else [])]
        to = [a for a in dict.fromkeys([await _mail_of(ops, x) for x in dict.fromkeys(subs)]) if a]
        to = [a for a in to if people.mailable(a)]
        today_n = db.q("select coalesce(sum(n), 0) n from mail_sent where pid=? and at > ?", r["project_id"], time.time() - 86400)[0]["n"]
        if not to or today_n + len(to) > mailer.PER_DAY:
            continue
        table = r["ref"][len("table:"):]
        what = f"runs out on {m['until']}" if stage == "soon" else f"ran out on {m['until']}"
        certifiers = [p["name"] for p in ((d["stewards"] or d["owners"]) if d else [])]
        text = (f"The certification of {table} (workspace {names[r['project_id']]}) {what}.\n\n"
                + (f"It was certified by {m['who']}" + (f" because: {m['reason']}" if m["reason"] else "") + ".\n\n")
                + "Check it's still right, then certify it again with a new end date, or take the certification off"
                + (f" (who can certify: {', '.join(certifiers)}, or a workspace admin)" if certifiers else " (a workspace admin can)")
                + ". On its page, \"Certify again for a year\" renews it in one click:\n"
                + f"https://{config.DOMAIN}/governance/t/{r['project_id']}/{table.replace('.', '/')}#gov-endorse\n")
        delivered = 0
        async with mailer.session() as h:
            for a in to:
                try:
                    await mailer._deliver(h, a, f"Certification of {table} {'runs out soon' if stage == 'soon' else 'ran out'}", text)
                    delivered += 1
                except Exception as e:                    # noqa: BLE001 — the others still
                    print(f"studio: certification reminder to a person failed: {e!r}", flush=True)
        if delivered:                                     # (none delivered: tried again next hour, and nothing counted)
            db.x("insert into mail_sent values (?,?,?,?)", r["project_id"], "", delivered, time.time())
            db.x("insert or replace into gov_flags values (?, ?)", flag, time.time())
        sent += delivered
    return sent


# ── certification requests ────────────────────────────────────────────────
def open_request(pid: str, ref: str) -> dict | None:
    r = db.q("select * from cert_requests where project_id=? and ref=? and status='open' order by id desc limit 1", pid, ref)
    return r[0] if r else None


def last_request(pid: str, ref: str) -> dict | None:
    r = db.q("select * from cert_requests where project_id=? and ref=? order by id desc limit 1", pid, ref)
    return r[0] if r else None


def ask_certification(pid: str, ref: str, user, note: str) -> dict:
    """Someone who looks after a table (or writes in its workspace) asks for it to be certified; one open request per table."""
    from . import marks
    m = marks.get(pid, ref)
    if m["state"] == "certified" and not m["expired"]:
        raise ApiError("It's certified already.")
    if open_request(pid, ref):
        raise ApiError("Certification has been asked for already: it waits for an answer.")
    db.x("insert into cert_requests (project_id, ref, by_sub, by_name, note, at, status) values (?,?,?,?,?,?, 'open')",
         pid, ref, user.sub, user.name or user.username, _clean(note, 1000), time.time())
    return open_request(pid, ref)


def answer_request(pid: str, ref: str, user, certify: bool, reason: str, until: str = "") -> dict:
    """Certify (with why and until when) or decline (saying why) what was asked; the caller checked may_assign."""
    from . import marks
    req = open_request(pid, ref)
    if not req:
        raise ApiError("Nothing waits for an answer here.")
    reason = " ".join(str(reason or "").split())[:300]
    if not reason:
        raise ApiError("Say why: it's what the person who asked reads.")
    if certify:
        until = until or (dt.date.today() + dt.timedelta(days=365)).isoformat()
        marks.save(pid, ref, "certified", marks.get(pid, ref)["tags"], user.username, True, reason=reason, until=until)
    db.x("update cert_requests set status=?, decided_by=?, decided_at=?, answer=? where id=?",
         "certified" if certify else "declined", user.name or user.username, time.time(), reason, req["id"])
    return {**req, "status": "certified" if certify else "declined", "answer": reason, "decided_by": user.name or user.username}


def withdraw_request(pid: str, ref: str, user) -> None:
    req = open_request(pid, ref)
    if not req or req["by_sub"] != user.sub:
        raise Forbidden("Only who asked can take the request back.")
    db.x("update cert_requests set status='withdrawn', decided_at=? where id=?", time.time(), req["id"])


def settled_by_certifying(pid: str, ref: str, user, reason: str) -> dict | None:
    """A table was certified another way (the form, "Certify again", the item menu, MCP) while a request was open: that answers it."""
    req = open_request(pid, ref)
    if not req:
        return None
    who = getattr(user, "name", "") or getattr(user, "username", "") or str(user)
    db.x("update cert_requests set status='certified', decided_by=?, decided_at=?, answer=? where id=?", who, time.time(), reason or "Certified", req["id"])
    return {**req, "status": "certified", "decided_by": who, "answer": reason or "Certified"}


async def after_certified(pid: str, ref: str, user):
    """Whatever certified a table: an open request is answered, and who asked is told."""
    from . import marks
    m = marks.get(pid, ref)
    if not ref.startswith("table:") or m["state"] != "certified":
        return
    req = settled_by_certifying(pid, ref, user, m["reason"])
    if req:
        await tell_requester(req, ref[len("table:"):], (await workspace_names()).get(pid, ""))


async def tell_requester(req: dict, table: str, workspace: str) -> bool:
    """A mail to who asked: certified or declined, and why. False when it couldn't go."""
    from . import config, mailer, people
    if not mailer.enabled():
        return False
    to = await _mail_of(None, req["by_sub"])
    if not to or not people.mailable(to):
        return False
    if db.q("select coalesce(sum(n), 0) n from mail_sent where pid=? and at > ?", req["project_id"], time.time() - 86400)[0]["n"] + 1 > mailer.PER_DAY:
        return False
    ok = req["status"] == "certified"
    text = (f"Your request to certify {table} (workspace {workspace}) was {'granted' if ok else 'declined'} by {req['decided_by']}.\n\n"
            f"{'Why' if ok else 'Their reason'}: {req['answer']}\n\n"
            f"https://{config.DOMAIN}/governance/t/{req['project_id']}/{table.replace('.', '/')}#gov-endorse\n")
    try:
        async with mailer.session() as h:
            await mailer._deliver(h, to, f"{table} {'is certified' if ok else ': certification declined'}".replace(" :", ":"), text)
    except Exception as e:                                # noqa: BLE001
        print(f"studio: certification answer mail failed: {e!r}", flush=True)
        return False
    db.x("insert into mail_sent values (?,?,?,?)", req["project_id"], "", 1, time.time())
    return True
