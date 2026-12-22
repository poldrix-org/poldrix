"""The directory (docs/directory.md): one interface between Studio and wherever people and groups come from.

One source at a time, set at install (config.DIRECTORY_SOURCE):
- builtin: Poldrix's own accounts, invitations and Configuration › People & Groups, as before; no copy.
- scim: a customer's directory (Okta, JumpCloud, OneLogin, ...) pushes to /scim/v2 (scim.py).
- sim: the internal test directory (images/directory-sim), SCIM too, plus its sign-in; test sites only.

Every source writes only the copy below (Studio's database); nothing else in Studio reads a source directly. One apply
engine (engine.py) turns the copy into Keycloak accounts, groups and roles, and workspace and domain grants, after every
change and every minute. A person's account is found by the immutable external id in its Keycloak attribute dir_id
(a SCIM externalId = the sign-in's subject); never by e-mail. Accounts without one (the local
break-glass admins) are never touched by any source.
"""
import json
import time

from .. import config, db

SOURCE = config.DIRECTORY_SOURCE
CONNECTED = SOURCE != "builtin"            # (people come from a directory: no invitations, no Disable but for break-glass)
PUSHED = SOURCE in ("scim", "sim")         # (the directory pushes by SCIM; Studio makes the accounts)
LABEL = {"builtin": "Poldrix", "scim": "the directory", "sim": "the test directory"}[SOURCE]
NAME = {"builtin": "Poldrix's own accounts", "scim": "a directory pushing by SCIM",
        "sim": "the test directory (simulator)"}[SOURCE]
ROLE_ADMIN, ROLE_CREATOR = "Poldrix.Admin", "Poldrix.Creator"
IDP = {"scim": "directory", "sim": "directory"}.get(SOURCE, "")   # (Keycloak's identity provider alias)
GROUP = "poldrix-directory"                # (every account that came from the directory: deploy/init.sh)
ATTR = "dir_id"                            # (the account's external id)
RESERVED_PREFIXES = ("poldrix-", "service-account-")   # (the platform's own accounts: poldrix-ws-<id> co-editing servers,
                                                       #  poldrix-ops, Keycloak's service accounts; never a person's name)


def reserved_username(username: str) -> bool:
    """A username the platform keeps for itself: a directory can't give it to a person (a pushed poldrix-ws-<id> would
    sign in to the notebook hub as that workspace's co-editing server and get the workspace identity's token)."""
    return str(username or "").strip().lower().startswith(RESERVED_PREFIXES)

SCHEMA = """
create table if not exists dir_people (id text primary key, ext_id text, source text, username text, email text, name text,
  given text, family text, enabled integer default 1, guest integer default 0, deleted integer default 0, at real);
create unique index if not exists ix_dir_people_ext on dir_people (ext_id) where ext_id is not null and ext_id != '';
create table if not exists dir_roles (person_id text primary key, admin integer, creator integer, at real);
create table if not exists dir_groups (id text primary key, ext_id text, name text, deleted integer default 0, at real);
create table if not exists dir_members (group_id text, member_id text, primary key (group_id, member_id));
create table if not exists dir_adopt_requests (id integer primary key autoincrement, group_id text, dir_group text,
  dir_name text, fp text, plan text, by_sub text, by_name text, at real, status text default 'open', answered_by_sub text,
  answered_by text, answered_at real, reason text);
create table if not exists dir_links (group_id text primary key, dir_group text unique, name text, by text, at real,
  gone integer default 0);
create table if not exists dir_state (k text primary key, v text);
create table if not exists dir_scim (id text primary key, kind text, resource text, created real, modified real, version integer);
create table if not exists dir_scim_tokens (id integer primary key autoincrement, hash text unique, hint text, made_by text,
  at real, last_used real, retired_at real);
create table if not exists dir_disabled (sub text primary key, at real);
create table if not exists dir_admin_asked (sub text primary key, admin integer, at real);
create table if not exists dir_clashes (ext_id text primary key, username text, why text, at real);
create table if not exists dir_signin_ok (sub text primary key, ext_id text, at real);
create index if not exists ix_dir_people_name on dir_people (lower(username));
create index if not exists ix_dir_groups_name on dir_groups (lower(name));
create index if not exists ix_dir_groups_ext on dir_groups (ext_id);
create index if not exists ix_dir_members_member on dir_members (member_id);
create index if not exists ix_dir_scim_kind on dir_scim (kind, created, id);
create table if not exists dir_todos (key text primary key, kind text, text text, at real, done_at real, done_by text);
create table if not exists dir_paused (pipeline_id integer, project_id text, n integer, sub text, at real,
  primary key (pipeline_id, n));
create table if not exists group_roles (project_id text, group_id text, role text, by text, at real,
  primary key (project_id, group_id));
create table if not exists group_grants (project_id text, sub text, role text, at real, primary key (project_id, sub));
create table if not exists domain_group_roles (domain_id integer, group_id text, role text, by text, at real,
  primary key (domain_id, group_id, role));
create table if not exists domain_group_grants (domain_id integer, sub text, role text, at real, primary key (domain_id, sub, role));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)



def state(k: str, default: str = "") -> str:
    r = db.q("select v from dir_state where k=?", k)
    return r[0]["v"] if r else default


def set_state(k: str, v):
    db.x("insert or replace into dir_state values (?,?)", k, str(v))


# ── the copy, as the sources write it ─────────────────────────────────────────────────────────────────────────────────
def put_person(c, pid: str, ext_id: str, *, username: str = "", email: str = "", name: str = "", given: str = "",
               family: str = "", enabled: bool = True, guest: bool = False, deleted: bool = False, source: str = ""):
    c.execute("insert or replace into dir_people (id, ext_id, source, username, email, name, given, family, enabled, guest, "
              "deleted, at) values (?,?,?,?,?,?,?,?,?,?,?,?)",
              (pid, ext_id or None, source or SOURCE, username or "", (email or "").lower(), name or "", given or "", family or "",
               1 if enabled and not deleted else 0, 1 if guest else 0, 1 if deleted else 0, time.time()))


def put_roles(c, pid: str, admin: bool, creator: bool):
    if admin or creator:
        c.execute("insert or replace into dir_roles values (?,?,?,?)", (pid, int(admin), int(creator), time.time()))
    else:
        c.execute("delete from dir_roles where person_id=?", (pid,))


def transitive(group_id: str, direct: dict[str, set[str]], people: set[str], groups: set[str],
               seen: set[str] | None = None) -> set[str]:
    """The people in a group, through nested groups (a loop of groups ends where it started)."""
    seen = seen if seen is not None else set()
    if group_id in seen:
        return set()
    seen.add(group_id)
    out = set()
    for m in direct.get(group_id, ()):
        if m in people:
            out.add(m)
        elif m in groups:
            out |= transitive(m, direct, people, groups, seen)
    return out


def copy() -> dict:
    """The copy as the engine reads it: {people: {ext_id: row}, roles: {ext_id: {admin, creator}}, members: {group id:
    {ext_id}} (transitive), groups: {id: row}}. People without an external id can't be linked to an account: left out."""
    rows = db.q("select * from dir_people")
    by_id = {r["id"]: r for r in rows}
    people = {r["ext_id"]: r for r in rows if r["ext_id"]}
    groups = {g["id"]: g for g in db.q("select * from dir_groups")}
    direct: dict[str, set[str]] = {}
    for m in db.q("select group_id, member_id from dir_members"):
        direct.setdefault(m["group_id"], set()).add(m["member_id"])
    live = {pid for pid, r in by_id.items() if not r["deleted"]}
    members = {gid: {by_id[p]["ext_id"] for p in transitive(gid, direct, live, set(groups)) if by_id[p]["ext_id"]}
               for gid, g in groups.items() if not g["deleted"]}
    roles: dict[str, dict] = {}
    for r in db.q("select * from dir_roles"):
        p = by_id.get(r["person_id"])
        if p and p["ext_id"]:
            roles[p["ext_id"]] = {"admin": bool(r["admin"]), "creator": bool(r["creator"])}
    if PUSHED:                                  # (groups that make admins and creators, for directories that push no roles)
        for gid, g in groups.items():
            for role, names in (("admin", config.DIRECTORY_ADMIN_GROUPS), ("creator", config.DIRECTORY_CREATOR_GROUPS)):
                if not g["deleted"] and (g["name"] or "").lower() in {n.lower() for n in names}:
                    for ext in members.get(gid, ()):
                        roles.setdefault(ext, {"admin": False, "creator": False})[role] = True
    return {"people": people, "roles": roles, "members": members, "groups": groups}


def counts() -> dict:
    c = copy()
    return {"people": sum(1 for p in c["people"].values() if not p["deleted"]),
            "enabled": sum(1 for p in c["people"].values() if p["enabled"] and not p["deleted"]),
            "groups": sum(1 for g in c["groups"].values() if not g["deleted"]),
            "admins": sum(1 for r in c["roles"].values() if r.get("admin")),
            "creators": sum(1 for r in c["roles"].values() if r.get("creator"))}


def last_round() -> dict | None:
    v = state("last")
    return json.loads(v) if v else None
