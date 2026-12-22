"""Groups of people ("Sales managers", "Finance"), for row and column security: a rule names a group instead of its people
one by one, and who's in the group can change without touching any rule.

A group is a Keycloak group under PARENT (/poldrix-groups/<name>): the identity provider's own, so company sign-in brokered
through Keycloak later (Okta, JumpCloud, OneLogin) can fill the same groups, and nothing else gives them a meaning. Platform admins make
them and choose their members (Configuration > People & Groups, or the MCP tools); Studio's Keycloak account (studio-kc) may manage groups
other than the system ones (poldrix-admins, poldrix-test, …: deploy/init.sh) and add only guests and creators to them.

A group belongs to a domain (group_domains; docs/best-practices.md, "Security and rules"), or to none (platform-wide:
platform admins change it, as before). A domain's owners make its groups, rename and delete them. Its members change by
proposal: anyone in one of the domain's workspaces (and its owners and stewards) proposes adding or taking out a person,
and one of the domain's owners or stewards, or a platform admin, approves or declines it; nobody answers their own.
Everything is in the audit log. With the company identity provider filling the groups (tenant switch "studio_groups"
off), Studio changes no members.

Studio keeps a copy of the groups and their members (people_groups, people_group_members): read every minute and at once
after a change made here. Row and column security (tablesecurity.py) turns a group into its members when it works out who
sees what for OPA, so the query engine never needs to know about groups: a change of members holds from the next query,
like any change of a rule. A group gives nobody access: it only says which of a workspace's viewers a rule is for. When
Keycloak can't be read, the last copy stays (a rule is never opened up by a failed read)."""
import logging
import re
import time

from . import db
from .services import ApiError, Forbidden

log = logging.getLogger("studio.groups")
PARENT = "poldrix-groups"
PREFIX = "group:"
# a group's name shows in the groups claim of everybody in it (without its path): it must never be taken for a system group
RESERVED = re.compile(r"^\s*poldrix", re.I)
NAME = re.compile(r"^[^\x00-\x1f\x7f/]{1,80}$")

SCHEMA = """
create table if not exists people_groups (id text primary key, name text, read_at real);
create table if not exists people_group_members (group_id text, sub text, email text, name text, primary key (group_id, sub));
create table if not exists group_domains (group_id text primary key, domain_id integer, by text, at real);
create table if not exists group_requests (id integer primary key autoincrement, group_id text, action text, sub text, email text,
  name text, note text, by_sub text, by_name text, at real, status text default 'open', answered_by_sub text, answered_by text,
  answered_at real, reason text);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


async def _kc(method, path, **kw):
    from . import people
    return await people._kc(method, path, **kw)


# ── what Studio knows ─────────────────────────────────────────────────────
def listing() -> list[dict]:
    """Every group, with its members: [{id, ref, name, members: [{sub, email, name}]}], by name."""
    members: dict[str, list] = {}
    for r in db.q("select * from people_group_members order by lower(coalesce(nullif(name, ''), email))"):
        members.setdefault(r["group_id"], []).append({"sub": r["sub"], "email": r["email"], "name": r["name"] or r["email"] or r["sub"]})
    doms = {r["group_id"]: r["domain_id"] for r in db.q("select group_id, domain_id from group_domains")}
    return [{"id": g["id"], "ref": PREFIX + g["id"], "name": g["name"], "members": members.get(g["id"], []), "domain_id": doms.get(g["id"])}
            for g in db.q("select * from people_groups order by lower(name)")]


def names() -> dict[str, str]:
    """{"group:<id>": name}"""
    return {PREFIX + r["id"]: r["name"] for r in db.q("select id, name from people_groups")}


def membership() -> dict[str, set[str]]:
    """{"oidc~<sub>": {"group:<id>", …}}: who's in which group (what the rules are worked out with)."""
    out: dict[str, set[str]] = {}
    for r in db.q("select group_id, sub from people_group_members"):
        out.setdefault(f"oidc~{r['sub']}", set()).add(PREFIX + r["group_id"])
    return out


def find(name_or_id: str) -> dict | None:
    """A group by its id, "group:<id>" or its name (any case)."""
    v = str(name_or_id or "").strip().removeprefix(PREFIX).strip()
    if not v:
        return None
    return next((g for g in listing() if g["id"] == v or g["name"].lower() == v.lower()), None)


def used_in(gid: str | None = None) -> dict[str, list[dict]]:
    """Where groups are in rules: {"group:<id>": [{project_id, catalog, schema, table, how: rows | columns}]}."""
    import json
    out: dict[str, list[dict]] = {}
    for r in db.q("select project_id, catalog, schema_name, table_name, definition from table_security order by catalog, schema_name, table_name"):
        d = json.loads(r["definition"])
        refs = {("rows", p) for x in d.get("rows", []) for p in x.get("people", [])} | {("columns", p) for x in d.get("columns", []) for p in x.get("except", [])}
        for how, p in sorted(refs):
            if p.startswith(PREFIX) and (gid is None or p == PREFIX + gid):
                place = {"project_id": r["project_id"], "catalog": r["catalog"], "schema": r["schema_name"], "table": r["table_name"]}
                have = out.setdefault(p, [])
                same = next((x for x in have if {k: x[k] for k in place} == place), None)
                if same:
                    same["how"] = "rows and columns"
                else:
                    have.append({**place, "how": how})
    return out


# ── reading Keycloak ──────────────────────────────────────────────────────
_parent: dict[str, str] = {}


async def _parent_id() -> str:
    if "id" not in _parent:
        r = await _kc("GET", f"/group-by-path/{PARENT}")
        if r.status_code != 200:
            raise ApiError(f"Keycloak group {PARENT}: {r.status_code} (poldrix-init creates it and lets Studio manage the groups in it: "
                           "run the deploy once more)")
        _parent["id"] = r.json()["id"]
    return _parent["id"]


async def _members(gid: str) -> list[dict]:
    out, first = [], 0
    while True:
        r = await _kc("GET", f"/groups/{gid}/members", params={"first": first, "max": 500, "briefRepresentation": "true"})
        if r.status_code != 200:
            raise ApiError(f"Keycloak didn't list the group's members: {r.status_code}")
        page = r.json()
        out += [{"sub": u["id"], "email": (u.get("email") or "").lower(), "name": " ".join(x for x in (u.get("firstName"), u.get("lastName")) if x) or u.get("username") or ""}
                for u in page]
        if len(page) < 500:
            return out
        first += 500


async def sync() -> bool:
    """Read the groups and their members from Keycloak into Studio's copy; True when something changed (the caller works
    the rules out again). Raises when Keycloak can't be read: the copy stays as it was."""
    pid = await _parent_id()
    r = await _kc("GET", f"/groups/{pid}/children", params={"max": 1000, "briefRepresentation": "true"})
    if r.status_code != 200:
        raise ApiError(f"Keycloak didn't list the groups: {r.status_code}")
    groups = {g["id"]: g["name"] for g in r.json()}
    members = {gid: await _members(gid) for gid in groups}
    before = (sorted((g["id"], g["name"]) for g in db.q("select id, name from people_groups")),
              sorted((m["group_id"], m["sub"]) for m in db.q("select group_id, sub from people_group_members")))
    now = time.time()
    with db.conn() as c:
        c.execute("delete from people_groups")
        c.execute("delete from people_group_members")
        c.executemany("insert into people_groups (id, name, read_at) values (?,?,?)", [(g, n, now) for g, n in groups.items()])
        c.executemany("insert or replace into people_group_members (group_id, sub, email, name) values (?,?,?,?)",
                      [(g, m["sub"], m["email"], m["name"]) for g, ms in members.items() for m in ms])
    after = (sorted(groups.items()), sorted((g, m["sub"]) for g, ms in members.items() for m in ms))
    return before != after


async def _changed(gid: str):
    """After a change made here: Studio's copy, and the rules that name the group, at once (not only within the minute)."""
    await sync()
    from . import tablesecurity
    await tablesecurity.groups_changed(PREFIX + gid)


# ── who changes them ───────────────────────────────────────────────────────
def _platform_admin(user) -> bool:
    return getattr(user, "kind", "") == "admin"


def _admin(user):
    if not _platform_admin(user):
        raise Forbidden("Only platform admins manage groups.")


def domain(g: dict) -> dict | None:
    from . import datagov
    return next((d for d in datagov.domains() if d["id"] == g.get("domain_id")), None) if g.get("domain_id") else None


def _roles(user, did) -> set[str]:
    from . import datagov
    return datagov.roles_of(user.sub).get(did, set()) if did else set()


def _may_shape(user, g: dict | None, did=None):
    """Make, rename, delete: platform admins; for a domain's group, its owners too."""
    did = g.get("domain_id") if g else did
    if _platform_admin(user) or "owner" in _roles(user, did):
        return
    raise ApiError("A domain's owners make, rename and delete its groups; platform admins the platform-wide ones.")


def may_answer(user, g: dict) -> bool:
    """Approve or decline a proposed member change: the domain's owners and stewards, or a platform admin."""
    return _platform_admin(user) or bool(_roles(user, g.get("domain_id")) & {"owner", "steward"})


async def may_propose(user, g: dict) -> bool:
    """Propose a member change of a domain's group: anyone in one of the domain's workspaces, its owners and stewards,
    platform admins."""
    from . import datagov, services as svc
    if not g.get("domain_id"):
        return _platform_admin(user)
    if may_answer(user, g):
        return True
    own = set(datagov.workspaces_of(g["domain_id"]))
    try:
        return any(w["project-id"] in own for w in await svc.my_workspaces(user))     # (a role there: not a shared table's reach)
    except ApiError:
        return False


async def visible(user) -> list[dict]:
    """The groups this person sees: all for platform admins; else those of domains they're an owner or steward of, or
    whose workspaces they're in."""
    from . import datagov, services as svc
    gs = listing()
    if _platform_admin(user):
        return gs
    try:
        mine = {w["project-id"] for w in await svc.my_workspaces(user)}
    except ApiError:
        mine = set()
    return [g for g in gs if g.get("domain_id") and (_roles(user, g["domain_id"]) or mine & set(datagov.workspaces_of(g["domain_id"])))]


def _from_studio():
    from . import tenant
    if not tenant.on("studio_groups"):
        raise ApiError("Groups come from the company identity provider here: change their members there.")


def set_domain(user, gid: str, did) -> dict:
    """Give a group to a domain (or none: platform-wide). Platform admins."""
    from . import audit, datagov
    _admin(user)
    g = _get(gid)
    if did in ("", None):
        db.x("delete from group_domains where group_id=?", g["id"])
        name = None
    else:
        d = next((x for x in datagov.domains() if str(x["id"]) == str(did) or x["name"].lower() == str(did).strip().lower()), None)
        if d is None:
            raise ApiError(f"No domain {did!r}.")
        db.x("insert or replace into group_domains values (?,?,?,?)", g["id"], d["id"], user.username, time.time())
        name = d["name"]
    audit.record(user.username, user.sub, "studio", "Gave a group to a domain" if name else "Made a group platform-wide",
                 target=g["name"], detail={"domain": name})
    return _get(g["id"])


def _name(name: str, gid: str = "") -> str:
    name = re.sub(r"\s+", " ", str(name or "")).strip()
    if not NAME.fullmatch(name):
        raise ApiError("A group's name is 1 to 80 characters, without / or control characters.")
    if RESERVED.match(name):
        raise ApiError("Names starting with poldrix are the platform's own: choose another.")
    if any(g["name"].lower() == name.lower() and g["id"] != gid for g in listing()):
        raise ApiError(f"There is a group {name} already.")
    return name


async def create(user, name: str, domain_id=None, brought_in: bool = False) -> dict:
    """A platform admin makes any group (in a domain or none); a domain's owner makes their domain's. With a directory
    connected, groups come from it: only bring_in (directory/manage.py) makes one, following a directory group."""
    _may_shape(user, None, domain_id)
    from . import directory
    if directory.CONNECTED and not brought_in:
        raise ApiError(f"Groups come from {directory.NAME} here: bring a directory group in instead (Configuration › People & Groups, or the domain's page).")
    name = _name(name)
    r = await _kc("POST", f"/groups/{await _parent_id()}/children", json={"name": name})
    if r.status_code == 409:
        raise ApiError(f"There is a group {name} already.")
    if r.status_code >= 300:
        raise ApiError(f"Keycloak didn't make the group: {r.status_code} {r.text[:200]}")
    gid = (r.headers.get("Location") or "").rsplit("/", 1)[-1] or (r.json() or {}).get("id", "")
    if domain_id:
        db.x("insert or replace into group_domains values (?,?,?,?)", gid, int(domain_id), user.username, time.time())
    await sync()
    return find(gid) or {"id": gid, "ref": PREFIX + gid, "name": name, "members": []}


def _get(gid: str) -> dict:
    g = find(gid)
    if not g:
        raise ApiError("No such group.")
    return g


async def rename(user, gid: str, name: str) -> dict:
    g = _get(gid)
    _may_shape(user, g)
    name = _name(name, g["id"])
    r = await _kc("PUT", f"/groups/{g['id']}", json={"name": name})
    if r.status_code >= 300:
        raise ApiError(f"Keycloak didn't rename the group: {r.status_code} {r.text[:200]}")
    await sync()
    return _get(g["id"])


async def delete(user, gid: str) -> dict:
    """Only a group no rule names: what its people see would change at once, so the rules are changed first, knowingly."""
    g = _get(gid)
    _may_shape(user, g)
    if used := used_in(g["id"]).get(g["ref"]):
        where = ", ".join(f"{u['catalog']}.{u['schema']}.{u['table']}" for u in used[:5]) + (" and more" if len(used) > 5 else "")
        raise ApiError(f"{g['name']} is in the rules of {where}: take it out of them first.")
    from .directory import manage
    given = manage.grants(g["id"])
    if (given["workspace_roles"] or given["domain_roles"]) and not _platform_admin(user):
        # (its members' roles would go with it: a workspace's admins chose it for their workspace, and only platform admins
        #  name or remove a domain's owners; a domain owner deleting it would strip co-owners and other teams' members)
        what = [f"a {r['role']} role in {r['project_id']}" for r in given["workspace_roles"]]
        what += [f"the {r['role']} role of domain {r['domain_id']}" for r in given["domain_roles"]]
        raise ApiError(f"{g['name']} gives its members {', '.join(what[:5])}{' and more' if len(what) > 5 else ''}: those roles are "
                       "taken off it first (the workspace's admins: set_group_role; a platform admin: set_domain_group), or a "
                       "platform admin deletes it.")
    r = await _kc("DELETE", f"/groups/{g['id']}")
    if r.status_code >= 300 and r.status_code != 404:
        raise ApiError(f"Keycloak didn't delete the group: {r.status_code} {r.text[:200]}")
    db.x("delete from group_domains where group_id=?", g["id"])
    manage.forget_group(g["id"])
    await sync()
    return g


async def _person(who: str) -> dict:
    """A guest or creator by email, username or id (the people Studio's Keycloak account may put in a group)."""
    from . import people
    v = str(who or "").strip().lower().removeprefix("oidc~")
    hit = next((p for p in await people.people() if v and v in (p["sub"].lower(), p["email"].lower(), p["username"].lower())), None)
    if not hit:
        raise ApiError("Nobody by that email among the platform's guests and creators (platform admins are put in groups in Keycloak).")
    return hit


def _not_linked(g: dict):
    from .directory import LABEL, manage
    e = manage.linked(g["id"])
    if e:
        raise ApiError(f"{g['name']} follows the directory group {e['name']}: its members change in {LABEL}, "
                       "and Poldrix follows within a minute.")


async def add_member(user, gid: str, who: str, note: str = "") -> dict:
    """A platform-wide group: a platform admin adds at once. A domain's group: a proposal (propose)."""
    g = _get(gid)
    _not_linked(g)
    _from_studio()
    if g.get("domain_id"):
        return await propose(user, g["id"], "add", who, note)
    _admin(user)
    return await _add(g, await _person(who))


async def _add(g: dict, p: dict) -> dict:
    r = await _kc("PUT", f"/users/{p['sub']}/groups/{g['id']}")
    if r.status_code == 403:
        raise ApiError(f"Keycloak doesn't let Studio put {p['email']} in a group (only guests and creators).")
    if r.status_code >= 300:
        raise ApiError(f"Keycloak didn't add them: {r.status_code} {r.text[:200]}")
    await _changed(g["id"])
    return {"group": g["name"], "added": p["email"] or p["username"]}


def _member(g: dict, who: str) -> dict:
    v = str(who or "").strip().lower().removeprefix("oidc~")
    m = next((m for m in g["members"] if v and v in (m["sub"].lower(), m["email"].lower())), None)
    if not m:
        raise ApiError(f"They aren't in {g['name']}.")
    return m


async def remove_member(user, gid: str, who: str, note: str = "") -> dict:
    """A platform-wide group: a platform admin takes out at once. A domain's group: a proposal (propose)."""
    g = _get(gid)
    _not_linked(g)
    _from_studio()
    if g.get("domain_id"):
        return await propose(user, g["id"], "remove", who, note)
    _admin(user)
    return await _remove(g, _member(g, who))


async def _remove(g: dict, m: dict) -> dict:
    r = await _kc("DELETE", f"/users/{m['sub']}/groups/{g['id']}")
    if r.status_code >= 300 and r.status_code != 404:
        raise ApiError(f"Keycloak didn't take them out: {r.status_code} {r.text[:200]}")
    await _changed(g["id"])
    return {"group": g["name"], "removed": m["email"] or m["sub"]}


# ── a domain's groups: proposed, then approved ─────────────────────────────
def _req(r: dict) -> dict:
    return {k: r[k] for k in ("id", "group_id", "action", "sub", "email", "name", "note", "by_sub", "by_name", "at", "status",
                             "answered_by", "answered_at", "reason")}


def requests(gids=None, status: str = "open") -> list[dict]:
    rows = db.q("select * from group_requests where status=? order by at", status) if status else db.q("select * from group_requests order by at desc")
    return [_req(r) for r in rows if gids is None or r["group_id"] in gids]


async def propose(user, gid: str, action: str, who: str, note: str = "") -> dict:
    """Propose adding (action "add") or taking out ("remove") a person of a domain's group; one of the domain's owners or
    stewards answers (answer)."""
    from . import audit
    _from_studio()
    g = _get(gid)
    _not_linked(g)
    if not g.get("domain_id"):
        raise ApiError(f"{g['name']} is platform-wide: platform admins change it directly.")
    if not await may_propose(user, g):
        raise ApiError(f"People in {domain(g)['name'] if domain(g) else 'its domain'}'s workspaces propose changes to its groups.")
    if action == "add":
        p = await _person(who)
        if any(m["sub"] == p["sub"] for m in g["members"]):
            raise ApiError(f"{p['email'] or p['username']} is in {g['name']} already.")
        sub, email, name = p["sub"], p["email"], p.get("name") or p["email"]
    elif action == "remove":
        m = _member(g, who)
        sub, email, name = m["sub"], m["email"], m["name"]
    else:
        raise ApiError('action: "add" or "remove".')
    if db.q("select 1 from group_requests where group_id=? and sub=? and status in ('open','answering')", g["id"], sub):
        raise ApiError(f"A change for {email or name} in {g['name']} is waiting for an answer already.")
    by = getattr(user, "name", "") or user.username
    db.x("insert into group_requests (group_id, action, sub, email, name, note, by_sub, by_name, at) values (?,?,?,?,?,?,?,?,?)",
         g["id"], action, sub, email, name, " ".join(str(note or "").split())[:500], user.sub, by, time.time())
    rid = db.q("select max(id) id from group_requests")[0]["id"]
    audit.record(user.username, user.sub, "studio", "Proposed a group change", target=g["name"],
                 detail={"action": action, "person": email or name, "note": note[:200] if note else ""})
    await _tell_answerers(g, f"{by} proposes to {'add' if action == 'add' else 'take out'} {email or name} "
                             f"{'to' if action == 'add' else 'of'} {g['name']}")
    return {"group": g["name"], "proposed": action, "person": email or name, "request": rid,
            "waits_for": "one of the domain's owners or stewards (not you)"}


async def _tell_answerers(g: dict, what: str):
    """Mail the domain's owners and stewards (best effort)."""
    try:
        from . import config, datagov, mailer, people
        if not mailer.enabled():
            return
        d = next((x for x in datagov.domains() if x["id"] == g["domain_id"]), None)
        subs = {p["sub"] for p in (d["owners"] + d["stewards"])} if d else set()
        to = sorted({p["email"] for p in await people.people() if p["sub"] in subs and p.get("email")})
        if to:
            await mailer.send("", to, f"{g['name']}: a member change to answer",
                              f"{what}. Answer it on the domain's page: {config.PUBLIC_URL}/governance/domains/{g['domain_id']}#groups\n")
    except Exception as e:                                           # noqa: BLE001
        log.warning("telling %s's answerers: %s", g["name"], e)


async def answer(user, rid: int, approve: bool, reason: str = "") -> dict:
    """Approve (the change is made in Keycloak at once) or decline (with a reason) a proposed member change."""
    from . import audit
    _from_studio()
    rows = db.q("select * from group_requests where id=?", int(rid))
    if not rows or rows[0]["status"] != "open":
        raise ApiError("No such open request.")
    r = rows[0]
    g = _get(r["group_id"])
    if not may_answer(user, g):
        raise ApiError("The domain's owners and stewards (or a platform admin) answer its groups' changes.")
    if r["by_sub"] == user.sub:
        raise ApiError("Nobody answers their own proposal: another owner or steward of the domain does.")
    if approve and r["action"] == "add" and r["sub"] and r["sub"] == user.sub:
        # (else a steward approves their own way into the domain's owners' group, or into a group's workspace role)
        raise ApiError("Nobody approves their own addition to a group: another owner or steward of the domain does.")
    reason = " ".join(str(reason or "").split())[:500]
    if not approve and not reason:
        raise ApiError("Say why it's declined: the person who proposed it sees it.")
    # one answer wins: claimed before the change in Keycloak, so a decline arriving meanwhile is refused, not overwritten
    if not db.claim("update group_requests set status='answering' where id=? and status='open'", r["id"]):
        raise ApiError("Someone answered this request just now.")
    done = None
    try:
        if approve:
            if r["action"] == "add":
                done = await _add(g, {"sub": r["sub"], "email": r["email"], "username": r["name"]})
            else:
                done = await _remove(g, {"sub": r["sub"], "email": r["email"]})
    except BaseException:
        db.x("update group_requests set status='open' where id=? and status='answering'", r["id"])
        raise
    by = getattr(user, "name", "") or user.username
    db.x("update group_requests set status=?, answered_by_sub=?, answered_by=?, answered_at=?, reason=? where id=?",
         "approved" if approve else "declined", user.sub, by, time.time(), reason, r["id"])
    audit.record(user.username, user.sub, "studio", "Approved a group change" if approve else "Declined a group change", target=g["name"],
                 detail={"action": r["action"], "person": r["email"] or r["name"], "proposed_by": r["by_name"], "reason": reason})
    return {"group": g["name"], "request": r["id"], "status": "approved" if approve else "declined", **(done or {})}
