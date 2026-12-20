"""The apply engine (docs/directory.md): what the copy says, applied to Poldrix, whichever source wrote it. It runs
after every change to the copy (soon()) and every minute.

- accounts (a directory source only): a person disabled or removed in the directory is disabled here the way an admin
  disables someone (signed out everywhere, personal access tokens revoked), gets a hand-over to-do for what they own, and
  the pipelines they made have their schedules paused; enabled again in the directory, enabled again here (only if it was
  the directory that disabled them), schedules back on. Never deleted. With a pushing directory (SCIM), Studio makes the
  accounts too, linked to the directory's sign-in by the external id.
- roles: creator follows the directory (poldrix-creators / poldrix-guests). Platform admin is applied by Keycloak at each
  sign-in (the identity provider's mapper on the token's roles); when it changes in the directory, Studio signs the person
  out everywhere, once, so their next sign-in applies it. Studio's own Keycloak accounts never change the admins' group.
- groups brought in: a Poldrix group follows a directory group (nested groups too): its members are the directory
  group's people who have an enabled account. Row rules, masks, domains and approvals use it like any group.
- workspace roles from groups: a workspace admin gives a group a role; each member gets it, recorded as made by the
  group (group_grants). When someone leaves, or the group's role changes, only grants the group made (and nobody changed
  since) change: a role given by hand stays.
- governance roles from groups: a domain's owner or steward can be a group; each member gets the role, recorded as made
  by the group (domain_group_grants); leaving takes it away. A domain left without an owner that way gets a to-do for the
  platform admins.

Accounts without an external id (the local break-glass admins) are never touched. When the source or Keycloak can't be
read, nothing changes (the last copy stays), and a platform alert says so after ten minutes. The workspace and domain
grants from groups run with every source, Poldrix's own accounts included."""
import asyncio
import json
import logging
import sqlite3
import time

import httpx

from .. import background, config, db
from ..services import ApiError
from . import CONNECTED, LABEL, PUSHED, SOURCE, copy, kc, set_state, state

log = logging.getLogger("studio.directory")
EVERY = 60
ALERT_AFTER = 600
RANK = ["reader", "viewer", "contributor", "member", "admin"]
DOMAIN_ROLES = ("owner", "steward")


# ── accounts ──────────────────────────────────────────────────────────────────────────────────────────────────────────
def plan_people(accts: dict[str, dict], users: dict[str, dict], roles: dict[str, dict], disabled_by_us: set[str],
                admins: set[str], creators: set[str], asked: dict[str, bool] | None = None,
                label: str = LABEL) -> list[tuple[str, str, str]]:
    """What to do to the accounts, as [(action, sub, why)]: disable, enable, creator, guest, signout. Pure: the tests check
    the decisions without Keycloak or a directory. accts {external id: account}; users the copy's people {external id:
    row}; an account whose person the source never listed is left alone (a delta that hasn't reached them yet is no reason
    to lock anybody out). asked {sub: admin} the admin role Studio signed someone out for last: asked once per change
    (a sign-in whose token doesn't carry the role would otherwise be signed out every minute)."""
    out = []
    for ext, a in accts.items():
        sub, u = a["id"], users.get(ext)
        if u is None:
            continue
        r = roles.get(ext, {})
        if u["deleted"] or not u["enabled"]:
            if a.get("enabled", True):
                out.append(("disable", sub, f"deleted in {label}" if u["deleted"] else f"disabled in {label}"))
            continue
        if not a.get("enabled", True) and sub in disabled_by_us:
            out.append(("enable", sub, f"enabled again in {label}"))
        if r.get("creator") and sub not in creators:
            out.append(("creator", sub, f"a creator in {label}"))
        elif not r.get("creator") and sub in creators:
            out.append(("guest", sub, f"no longer a creator in {label}"))
        want = bool(r.get("admin"))
        if want != (sub in admins) and (asked is None or asked.get(sub) is not want):
            out.append(("signout", sub, f"platform admin {'given' if want else 'taken away'} in {label}: applies at their next sign-in"))
    return out


def plan_new_accounts(users: dict[str, dict], accts: dict[str, dict], clashes: set[str]) -> list[str]:
    """The people a pushing directory has that have no account yet (enabled ones; a clash waits until someone links or
    renames, then it's tried again: the clash is forgotten when the person changes)."""
    return [ext for ext, u in users.items() if ext not in accts and u["enabled"] and not u["deleted"] and u["username"]
            and ext not in clashes]


async def make_accounts(accts: dict[str, dict], c: dict) -> int:
    from .. import audit
    with db.conn() as cn:                                # (linked since, by link_directory_accounts: not a clash any more)
        cn.executemany("delete from dir_clashes where ext_id=? and why like 'no account made%'", [(e,) for e in accts])
    clashes = {r["ext_id"] for r in db.q("select ext_id from dir_clashes")}
    n = 0
    for ext in plan_new_accounts(c["people"], accts, clashes):
        p = c["people"][ext]
        try:
            what, v = await kc.make(p, bool(c["roles"].get(ext, {}).get("creator")))
        except ApiError as e:
            log.warning("directory: account of %s: %s", p["username"], e)
            continue
        if what == "clash":
            clash(ext, p["username"], f"no account made: {v}")
            continue
        n += what == "made"
        if what == "made":
            audit.record(f"{LABEL} sync", "", "studio", f"{p['username']}: account made", detail={"sub": v, "dir_id": ext})
    return n


def clash(ext: str, username: str, why: str):
    """A person Studio leaves alone until an admin sorts it out: on the directory panel (and audited once)."""
    from .. import audit
    old = db.q("select why from dir_clashes where ext_id=?", ext)
    db.x("insert or replace into dir_clashes values (?,?,?,?)", ext, username, why, time.time())
    if not old or old[0]["why"] != why:
        audit.record(f"{LABEL} sync", "", "studio", f"{username}: left alone ({why})", ok=False)


TWINS = "accounts have this directory id"


def note_twins(twins: dict[str, list[dict]], c: dict):
    """Ids on more than one account: reported, none of them changed, and no account made for that person."""
    with db.conn() as cn:                                # (sorted out since)
        cn.executemany("delete from dir_clashes where ext_id=? and why like ?",
                       [(r["ext_id"], f"%{TWINS}%") for r in cn.execute("select ext_id from dir_clashes").fetchall()
                        if r["ext_id"] not in twins])
    for ext, us in twins.items():
        names = ", ".join(u.get("username") or u.get("id") or "" for u in us)
        who = (c["people"].get(ext) or {}).get("username") or names
        clash(ext, who, f"{len(us)} {TWINS} ({names}): Studio changes none of them until a platform "
                        "admin takes the id off the wrong ones (Keycloak's console: Users, Attributes, dir_id)")


RELINK_AFTER = 86400


async def ensure_links(accts: dict[str, dict]) -> int:
    """Every account a pushing directory has gets its link to the directory's sign-in (one that failed when the account
    was made, or was removed by hand): checked once a day each, made when missing; one that can't be is a clash. Only a
    link confirmed or made counts as checked: when Keycloak can't say, it's asked again next round."""
    if not kc.IDP:
        return 0
    fresh = {r["sub"]: r["ext_id"] for r in db.q("select * from dir_signin_ok where at > ?", time.time() - RELINK_AFTER)}
    n = 0
    for ext, a in accts.items():
        if fresh.get(a["id"]) == ext:
            continue
        why = await kc.ensure_link(a["id"], ext, a.get("username") or "")
        if why is None:                                  # (Keycloak couldn't say: nothing recorded, asked again next round)
            continue
        if why:
            clash(ext, a.get("username") or "", why)
            continue
        db.x("insert or replace into dir_signin_ok values (?,?,?)", a["id"], ext, time.time())
        db.x("delete from dir_clashes where ext_id=? and why not like 'no account made%'", ext)
        n += 1
    return n


async def apply_people(accts: dict[str, dict], c: dict) -> list[tuple[str, str, str]]:
    from .. import audit
    disabled = {r["sub"] for r in db.q("select sub from dir_disabled")}
    asked = {r["sub"]: bool(r["admin"]) for r in db.q("select sub, admin from dir_admin_asked")}
    admins = set((await kc.group_members("poldrix-admins")).keys())
    creators = set((await kc.group_members("poldrix-creators")).keys())
    acts = plan_people(accts, c["people"], c["roles"], disabled, admins, creators, asked)
    by_sub = {a["id"]: a for a in accts.values()}
    for act, sub, why in acts:
        a = by_sub.get(sub, {})
        name = " ".join(x for x in (a.get("firstName"), a.get("lastName")) if x) or a.get("username") or sub
        try:
            if act == "disable":
                await kc.set_enabled(sub, False)
                db.x("insert or replace into dir_disabled values (?,?)", sub, time.time())
                paused = pause_runs(sub, a.get("username") or "", why)
                handover_todo(sub, name, why, paused)
            elif act == "enable":
                await kc.set_enabled(sub, True)
                db.x("delete from dir_disabled where sub=?", sub)
                resume_runs(sub)
                db.x("update dir_todos set done_at=?, done_by=? where key=? and done_at is null", time.time(), "the directory", f"handover:{sub}")
            elif act in ("creator", "guest"):
                await kc.set_kind(sub, act)
            elif act == "signout" and "taken away" in why:
                await kc.revoke(sub)                     # (PATs and offline tokens too: they'd still carry the role)
                db.x("insert or replace into dir_admin_asked values (?,?,?)", sub, 0, time.time())
            elif act == "signout":
                await kc.signout(sub)
                db.x("insert or replace into dir_admin_asked values (?,?,?)", sub, int("given" in why), time.time())
            audit.record(f"{LABEL} sync", "", "studio", f"{name}: {act} ({why})", detail={"sub": sub})
        except ApiError as e:
            log.warning("directory: %s %s: %s", act, sub, e)
    for sub in [s for s in asked if s in by_sub and (s in admins) == asked[s]]:   # (applied at a sign-in: asked no more)
        db.x("delete from dir_admin_asked where sub=?", sub)
    return acts


async def update_accounts(accts: dict[str, dict], c: dict) -> int:
    """Name and address follow the pushing directory."""
    n = 0
    for ext, a in accts.items():
        p = c["people"].get(ext)
        if p and not p["deleted"]:
            try:
                n += await kc.update(a["id"], a, p)
            except ApiError as e:
                log.warning("directory: update %s: %s", a.get("username"), e)
    from .. import names                       # (the name's copies in Studio: the roles people hold, their sessions)
    names.follow_all({a["id"]: f"{p['given'] or ''} {p['family'] or ''}".strip() for ext, a in accts.items()
                      if (p := c["people"].get(ext)) and not p["deleted"]})
    return n


def pause_runs(sub: str, username: str, why: str) -> int:
    """The schedules of the pipelines a leaver made are switched off, with the reason in the audit log; they come back on
    if the directory enables the person again (and nobody switched them on meanwhile)."""
    if not username:
        return 0
    from .. import audit, pipelines as pl, schedules
    n = 0
    try:
        rows = db.q("select * from pipelines where created_by=?", username)
    except sqlite3.OperationalError:
        return 0
    for p in rows:
        p["settings"] = pl._settings(p.get("settings"))
        for i, e in enumerate(pl.schedules_of(p), start=1):
            if not schedules.is_on(e):
                continue
            try:
                pl.switch_schedule(p["project_id"], p["id"], i, False)
            except ApiError:
                continue
            db.x("insert or replace into dir_paused values (?,?,?,?,?)", p["id"], p["project_id"], i, sub, time.time())
            audit.record(f"{LABEL} sync", "", "studio", f"Pipeline {p['name']}: schedule {i} paused ({username} {why})",
                         pid=p["project_id"], detail={"pipeline_id": p["id"], "sub": sub})
            n += 1
    return n


def resume_runs(sub: str) -> int:
    from .. import audit, pipelines as pl
    n = 0
    for r in db.q("select * from dir_paused where sub=?", sub):
        try:
            p = pl.get(r["project_id"], r["pipeline_id"])
            lst = pl.schedules_of(p)
            if r["n"] <= len(lst) and lst[r["n"] - 1].get("on") is False:
                pl.switch_schedule(r["project_id"], r["pipeline_id"], r["n"], True)
                audit.record(f"{LABEL} sync", "", "studio", f"Pipeline {p['name']}: schedule {r['n']} on again (enabled again)",
                             pid=r["project_id"], detail={"pipeline_id": r["pipeline_id"], "sub": sub})
                n += 1
        except ApiError:
            pass
        db.x("delete from dir_paused where pipeline_id=? and n=?", r["pipeline_id"], r["n"])
    return n


def _count(sql: str, *args) -> int:
    try:
        return db.q(sql, *args)[0]["n"]
    except sqlite3.OperationalError:                     # (a table that module hasn't made yet: nothing of theirs there)
        return 0


def handover_todo(sub: str, name: str, why: str, paused: int):
    owns = {("workspace", "workspaces"): _count("select count(*) n from workspace_owners where sub=?", sub),
            ("table they own or steward", "tables they own or steward"):
                _count("select count(*) n from asset_info where owner_sub=? or steward_sub=?", sub, sub),
            ("domain role", "domain roles"): _count("select count(*) n from domain_people where sub=?", sub)}
    what = ", ".join(f"{n} {k[n != 1]}" for k, n in owns.items() if n)
    text = (f"{name} was {why}. " + (f"Hand over what they look after: {what}. " if what else "They own nothing that needs a "
            "new owner. ") + (f"{paused} pipeline schedule{'s' if paused != 1 else ''} they made {'are' if paused != 1 else 'is'} "
                              "paused until someone takes them over." if paused else ""))
    todo(f"handover:{sub}", "handover", text.strip())


def todo(key: str, kind: str, text: str):
    """A to-do for the platform admins (Configuration › People, the directory panel; directory_status)."""
    db.x("insert or replace into dir_todos values (?,?,?,?,null,null)", key, kind, text, time.time())


def todos(open_only: bool = True) -> list[dict]:
    return db.q("select * from dir_todos" + (" where done_at is null" if open_only else "") + " order by at desc")


def done(key: str, who: str):
    db.x("update dir_todos set done_at=?, done_by=? where key=?", time.time(), who, key)


# ── groups brought in ─────────────────────────────────────────────────────────────────────────────────────────────────
async def apply_groups(accts: dict[str, dict], c: dict) -> int:
    """Groups brought in from the directory: their Poldrix members follow the directory group's people who have an
    enabled account."""
    from .. import groups
    by_ext = {ext: a["id"] for ext, a in accts.items() if a.get("enabled", True)}
    changed = 0
    for g in db.q("select * from dir_links"):
        dg = c["groups"].get(g["dir_group"])
        gone = dg is None or bool(dg["deleted"])
        if gone != bool(g["gone"]):
            db.x("update dir_links set gone=? where group_id=?", int(gone), g["group_id"])
        want = set() if gone else {by_ext[e] for e in c["members"].get(g["dir_group"], ()) if e in by_ext}
        have = {m["sub"] for m in await groups._members(g["group_id"])}
        for sub in want - have:
            r = await kc.call("PUT", f"/users/{sub}/groups/{g['group_id']}")
            changed += r.status_code < 300
        for sub in have - want:
            r = await kc.call("DELETE", f"/users/{sub}/groups/{g['group_id']}")
            changed += r.status_code < 300
    if changed:
        await groups.sync()
        from .. import tablesecurity
        for g in db.q("select group_id from dir_links"):
            await tablesecurity.groups_changed(groups.PREFIX + g["group_id"])
    return changed


# ── workspace roles from groups ───────────────────────────────────────────────────────────────────────────────────────
def plan_grants(desired: dict[str, str], current: dict[str, str], made: dict[str, str]) -> list[tuple[str, str, str | None]]:
    """Workspace roles from groups, as [(action, sub, role)]: add, set, remove, forget (drop the record of a grant someone
    changed by hand). desired {sub: role} from the groups' roles (the highest when in several), current {sub: role} in the
    workspace now, made {sub: role} the grants the groups made. Pure: the tests check it without Lakekeeper."""
    out = []
    for sub, role in desired.items():
        cur, mine = current.get(sub), made.get(sub)
        if cur is None:
            out.append(("add", sub, role))
        elif mine is not None and cur != mine:
            out.append(("forget", sub, None))                 # (changed by hand since: theirs now)
        elif mine is not None and cur != role:
            out.append(("set", sub, role))
    for sub, mine in made.items():
        if sub in desired:
            continue
        out.append(("remove", sub, None) if current.get(sub) == mine else ("forget", sub, None))
    return out


async def apply_grants() -> int:
    from .. import audit, groups, services
    rows = db.q("select * from group_roles")
    if not rows and not db.q("select 1 from group_grants limit 1"):
        return 0
    members = {g["id"]: {m["sub"] for m in g["members"]} for g in groups.listing()}
    by_project: dict[str, dict[str, str]] = {}
    for r in rows:
        for sub in members.get(r["group_id"], set()):
            d = by_project.setdefault(r["project_id"], {})
            if sub not in d or RANK.index(r["role"]) > RANK.index(d[sub]):
                d[sub] = r["role"]
    projects = set(by_project) | {r["project_id"] for r in db.q("select distinct project_id from group_grants")}
    ops = await services._ops()
    n = 0
    for pid in projects:
        try:
            current = {k.removeprefix("oidc~"): v for k, v in (await services.roles(ops, pid)).items()}
        except ApiError as e:
            log.warning("directory: roles of %s: %s", pid, e)
            continue
        made = {r["sub"]: r["role"] for r in db.q("select sub, role from group_grants where project_id=?", pid)}
        for act, sub, role in plan_grants(by_project.get(pid, {}), current, made):
            try:
                if act == "add":
                    await services.add_member(ops, pid, f"oidc~{sub}", role)
                elif act == "set":
                    await services.set_role(ops, pid, f"oidc~{sub}", role)
                elif act == "remove":
                    await services.remove_member(ops, pid, f"oidc~{sub}")
            except ApiError as e:
                log.warning("directory: %s %s in %s: %s", act, sub, pid, e)
                continue
            if act in ("add", "set"):
                db.x("insert or replace into group_grants values (?,?,?,?)", pid, sub, role, time.time())
            else:
                db.x("delete from group_grants where project_id=? and sub=?", pid, sub)
            if act != "forget":
                n += 1
                audit.record("Groups", "", "studio", f"Workspace role from a group: {act} {role or ''}".strip(),
                             pid=pid, detail={"sub": sub})
    if n:
        services.forget_access()
    return n


# ── governance roles from groups ──────────────────────────────────────────────────────────────────────────────────────
Grant = tuple[int, str, str]          # (domain id, sub, role)


def plan_domain_roles(desired: set[Grant], current: set[Grant], made: set[Grant]) -> list[tuple[str, int, str, str]]:
    """Domain owners and stewards from groups, as [(action, domain, sub, role)]: add, remove, forget (drop the record of
    one someone took away, or named by hand as well: theirs now), keep (named by hand already: nothing to record). Pure."""
    out = []
    for g in sorted(desired - current):
        out.append(("add", *g))
    for g in sorted(made - desired):
        out.append(("remove", *g) if g in current else ("forget", *g))
    for g in sorted(made & desired - current):           # (taken away by hand while still in the group: theirs to decide)
        out.remove(("add", *g))
        out.append(("forget", *g))
    return out


def ownerless_after(acts: list[tuple[str, int, str, str]], current: set[Grant]) -> set[int]:
    """The domains these changes leave without an owner (that had one)."""
    left = set(current)
    for act, did, sub, role in acts:
        if act == "add":
            left.add((did, sub, role))
        elif act == "remove":
            left.discard((did, sub, role))
    had = {d for d, _, r in current if r == "owner"}
    return {d for d in had if not any(x == d and r == "owner" for x, _, r in left)}


def desired_domain_roles() -> set[Grant]:
    from .. import groups
    members = {g["id"]: {m["sub"] for m in g["members"]} for g in groups.listing()}
    return {(r["domain_id"], sub, r["role"]) for r in db.q("select * from domain_group_roles")
            for sub in members.get(r["group_id"], set())}


def giving_group(did: int, sub: str, role: str) -> str | None:
    """The group that makes this person the domain's owner or steward (None: no group does): a role a group gives is
    changed in the group, not by taking it off by hand (the group would give it back within a minute)."""
    from .. import groups
    for r in db.q("select group_id from domain_group_roles where domain_id=? and role=?", did, role):
        g = next((x for x in groups.listing() if x["id"] == r["group_id"]), None)
        if g and sub in {m["sub"] for m in g["members"]}:
            return g["name"]
    return None


async def apply_domain_roles() -> int:
    from .. import audit, datagov, groups
    if not db.q("select 1 from domain_group_roles limit 1") and not db.q("select 1 from domain_group_grants limit 1"):
        return 0
    current = {(r["domain_id"], r["sub"], r["role"]) for r in db.q("select domain_id, sub, role from domain_people")}
    made = {(r["domain_id"], r["sub"], r["role"]) for r in db.q("select domain_id, sub, role from domain_group_grants")}
    desired = desired_domain_roles()
    acts = plan_domain_roles(desired, current, made)
    people = {m["sub"]: m for g in groups.listing() for m in g["members"]}
    via = {}
    for r in db.q("select r.domain_id, r.role, g.name from domain_group_roles r join people_groups g on g.id = r.group_id"):
        via.setdefault((r["domain_id"], r["role"]), r["name"])
    names = {d["id"]: d["name"] for d in datagov.domains()}
    n = 0
    for act, did, sub, role in acts:
        if did not in names:
            db.x("delete from domain_group_grants where domain_id=?", did)
            continue
        if act == "add":
            p = people.get(sub, {"sub": sub, "name": sub, "email": ""})
            db.x("insert or replace into domain_people values (?,?,?,?,?,?)", did, sub, datagov.label(p), role,
                 f"group {via.get((did, role), '')}".strip(), time.time())
            db.x("insert or replace into domain_group_grants values (?,?,?,?)", did, sub, role, time.time())
        elif act == "remove":
            db.x("delete from domain_people where domain_id=? and sub=? and role=?", did, sub, role)
            db.x("delete from domain_group_grants where domain_id=? and sub=? and role=?", did, sub, role)
        elif act == "forget":
            db.x("delete from domain_group_grants where domain_id=? and sub=? and role=?", did, sub, role)
        if act in ("add", "remove"):
            n += 1
            audit.record("Groups", "", "studio", f"Domain {names[did]}: {role} {'from' if act == 'add' else 'no longer, left'} "
                         f"the group {via.get((did, role), '')}".strip(), detail={"sub": sub, "domain_id": did})
    for did in ownerless_after(acts, current):
        if did in names:
            todo(f"ownerless:{did}", "ownerless", f"The domain {names[did]} has no owner any more: its last owner left the "
                 "group that made them one. Name a new owner (Governance › Domains), or give the role to a group.")
    return n


# ── the round, and the loop ───────────────────────────────────────────────────────────────────────────────────────────
_wake = asyncio.Event()
_running = asyncio.Lock()
_started = time.time()


def soon():
    """Apply at once (a SCIM push, a first sign-in, a group brought in, a role given), not only within the minute."""
    _wake.set()


async def read_source():
    """Hook for pull-based directory sources; pushing SCIM sources write the copy directly."""
    return None


async def sync_once() -> dict:
    async with _running:
        t0 = time.time()
        res = {"source": SOURCE}
        try:
            if CONNECTED:
                await read_source()
                c = copy()
                twins: dict = {}
                accts = await kc.accounts(twins)
                note_twins(twins, c)
                made = await make_accounts(accts, c) if PUSHED else 0
                if made:
                    accts = await kc.accounts()
                if PUSHED:
                    await ensure_links(accts)
                acts = await apply_people(accts, c)
                updated = await update_accounts(accts, c) if PUSHED else 0
                accts = await kc.accounts()                      # (enabled flags after the round's changes)
                res.update(accounts=len(accts), accounts_made=made, twins=len(twins), people_changes=len(acts), accounts_updated=updated,
                           group_changes=await apply_groups(accts, c))
            res.update(grant_changes=await apply_grants(), domain_role_changes=await apply_domain_roles())
        except (ApiError, httpx.HTTPError) as e:
            set_state("error", str(e)[:500])
            set_state("error_at", time.time())
            raise
        set_state("ok_at", time.time())
        set_state("error", "")
        res["seconds"] = round(time.time() - t0, 1)
        set_state("last", json.dumps(res))
        return res


async def loop():
    if config.DRILL:
        return
    from .. import platformalerts
    while True:
        try:
            await sync_once()
            platformalerts.SYNC_PROBLEMS.pop("directory", None)
        except Exception as e:                                       # (a round that fails changes nothing)
            log.warning("directory sync: %s", e)
            ok = float(state("ok_at", "0") or 0)
            if CONNECTED and time.time() - max(ok, _started) > ALERT_AFTER:
                platformalerts.SYNC_PROBLEMS["directory"] = (
                    f"{LABEL[0].upper() + LABEL[1:]}: Studio hasn't applied the directory for "
                    f"{int((time.time() - max(ok, _started)) / 60)} minutes ({str(e)[:200]}). People disabled there stay "
                    "enabled here until it can.")
        try:
            await asyncio.wait_for(_wake.wait(), EVERY)
        except asyncio.TimeoutError:
            pass
        _wake.clear()


async def signed_in(claims: dict):
    """After a sign-in: one through the directory gets its groups and roles at once; one with a password here while a
    directory is connected is a break-glass sign-in, audited and mailed to the platform admins. How someone signed in
    is the sign-in's own (auth.signed_in_through), never the account's attributes: a directory account that signed in
    with a password (it has none: someone gave it one) is told too, louder."""
    if not CONNECTED:
        return
    from ..auth import signed_in_through
    if signed_in_through(claims) == "directory":
        soon()
        return
    if "poldrix-test" in (claims.get("groups") or []):
        return
    from .. import audit, mailer, platformalerts
    who = claims.get("preferred_username") or claims.get("sub")
    theirs = claims.get("sign_in") == "directory" or bool(claims.get(kc.ATTR))
    what = (f"an account from {LABEL} signed in with a password, not through {LABEL}" if theirs
            else f"a local account (break-glass) signed in while {LABEL} is connected")
    audit.record(who, claims.get("sub", ""), "studio", f"Signed in: {what}")
    if not mailer.enabled():
        return
    text = (f"{who} signed in to Poldrix ({config.DOMAIN}) with a password here, not through {LABEL}, at "
            f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')}.\n\n"
            + (f"The account came from {LABEL} and has no password of its own: someone gave it one. Disable the account "
               "and remove its password in Keycloak's console." if theirs else
               "Local accounts are for emergencies (the directory down or misconfigured). If this wasn't expected, "
               "disable the account and change its password.")
            + f"\n\nThe audit log: https://{config.DOMAIN}/admin/audit")

    async def send():
        try:
            async with mailer.session() as h:
                for r in platformalerts.admin_rows():
                    await mailer._deliver(h, r["email"], "Poldrix: a break-glass sign-in", text)
        except Exception as e:                                       # noqa: BLE001 — never in the way of a sign-in
            log.warning("directory: break-glass mail: %s", e)
    background.start(send())
