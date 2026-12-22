"""What people do with the directory (Configuration › People & Groups, a workspace's Members, a domain's page, MCP):
its status, bringing a directory group in, a workspace role or a domain role for a group, the to-dos."""
import time

from .. import config, db
from ..services import ApiError, Forbidden
from . import CONNECTED, LABEL, NAME, PUSHED, SOURCE, counts, engine, last_round, state

RANK = engine.RANK


def status() -> dict:
    from . import scim
    out = {"source": SOURCE, "connected": CONNECTED, "name": NAME, "last_ok": float(state("ok_at", "0") or 0) or None,
           "error": state("error") or None, "last_round": last_round(), "counts": counts() if CONNECTED else None,
           "clashes": [{"username": r["username"], "why": r["why"], "at": r["at"]}
                       for r in db.q("select * from dir_clashes order by at desc")],
           "todos": [{"key": t["key"], "kind": t["kind"], "text": t["text"], "at": t["at"]} for t in engine.todos()],
           "groups": [{"group_id": g["group_id"], "dir_group": g["dir_group"], "name": g["name"], "gone": bool(g["gone"]),
                       "by": g["by"], "at": g["at"]} for g in db.q("select * from dir_links order by name")]}
    if PUSHED:
        out["scim"] = {"endpoint": f"{config.PUBLIC_URL}/scim/v2", "tokens": scim.tokens(),
                       "last_request": float(state("scim_at", "0") or 0) or None}
    return out


def need_connected():
    if not CONNECTED:
        raise ApiError("No directory is connected to this platform: people and groups are Poldrix's own (Configuration › People & Groups). "
                       "docs/install-your-way.md, Sign-in.")


async def search_groups(term: str) -> list[dict]:
    """The directory's groups whose name has a word starting with `term`, for bringing one in."""
    need_connected()
    term = (term or "").strip()
    if len(term) < 2:
        raise ApiError("Type at least two letters of the group's name.")
    t = term.lower()
    return [{"id": g["id"], "name": g["name"], "description": ""}
            for g in db.q("select * from dir_groups where deleted=0 order by name collate nocase")
            if any(w.startswith(t) for w in (g["name"] or "").lower().split()) or (g["name"] or "").lower().startswith(t)][:25]


async def _dir_group(dir_group: str) -> dict | None:
    r = db.q("select * from dir_groups where (id=? or ext_id=?) and deleted=0", dir_group, dir_group)
    return {"id": r[0]["id"], "name": r[0]["name"]} if r else None


async def bring_in(user, dir_group: str, name: str = "", domain_id=None) -> dict:
    """A Poldrix group that follows a directory group (a platform admin, or a domain's owner for their domain)."""
    from .. import audit, groups
    need_connected()
    groups._may_shape(user, None, domain_id)                         # (refused before the directory is asked anything)
    g = await _dir_group((dir_group or "").strip())
    if not g:
        raise ApiError(f"{LABEL[0].upper() + LABEL[1:]} has no group with that id (search_directory_groups).")
    if db.q("select 1 from dir_links where dir_group=?", g["id"]):
        raise ApiError("That group is in already.")
    made = await groups.create(user, name or g["name"], domain_id, brought_in=True)
    db.x("insert into dir_links values (?,?,?,?,?,0)", made["id"], g["id"], g["name"], user.username, time.time())
    audit.record(user.username, user.sub, "studio", f"Brought in the directory group {g['name']} as {made['name']}",
                 detail={"group_id": made["id"], "dir_group": g["id"]})
    engine.soon()
    return {**made, "dir_group": g["id"], "dir_name": g["name"]}


def grants(gid: str) -> dict:
    """What a group gives its members: workspace roles, domain roles, and the row rules and masks that name it (by id)."""
    from .. import groups
    return {"workspace_roles": [{"project_id": r["project_id"], "role": r["role"]} for r in
                                db.q("select project_id, role from group_roles where group_id=? order by project_id", gid)],
            "domain_roles": [{"domain_id": r["domain_id"], "role": r["role"]} for r in
                             db.q("select domain_id, role from domain_group_roles where group_id=? order by domain_id, role", gid)],
            "rules": groups.used_in(gid).get(groups.PREFIX + gid, [])}


def _fingerprint(gid: str, dir_group: str, given: dict, members: list, to_be: list) -> str:
    """The plan as seen: the two groups, what the group gives, who's in it now and who would be (account ids, sorted).
    A change to any of them between proposal and approval makes a new plan."""
    import hashlib
    import json
    return hashlib.sha256(json.dumps({"group": gid, "dir_group": dir_group, "grants": given,
                                      "members": sorted(members), "to_be": sorted(to_be)}, sort_keys=True,
                                     default=str).encode()).hexdigest()[:16]


async def _shown_grants(given: dict) -> dict:
    """The grants with the workspaces' and domains' names, for people to read."""
    from .. import datagov
    try:
        names = await datagov.workspace_names()
    except Exception:                                               # noqa: BLE001 — ids, then
        names = {}
    doms = {d["id"]: d["name"] for d in datagov.domains()}
    return {"workspace_roles": [{"workspace": names.get(r["project_id"], r["project_id"]), "role": r["role"]}
                                for r in given["workspace_roles"]],
            "domain_roles": [{"domain": doms.get(r["domain_id"], r["domain_id"]), "role": r["role"]} for r in given["domain_roles"]],
            "rules": [{"workspace": names.get(r["project_id"], r["project_id"]), "table": f"{r['catalog']}.{r['schema']}.{r['table']}",
                       "how": r["how"]} for r in given["rules"]]}


async def _adopt_plan(pg: dict, g: dict) -> dict:
    from .. import groups
    from . import copy, kc
    accts = await kc.accounts()
    ext = copy()["members"].get(g["id"], set())
    want = {a["id"]: a for e, a in accts.items() if e in ext and a.get("enabled", True)}
    have = {m["sub"]: m for m in pg["members"]}
    label = lambda a: " ".join(x for x in (a.get("firstName"), a.get("lastName")) if x) or a.get("username") or a["id"]  # noqa: E731
    given = grants(pg["id"])
    held = bool(given["workspace_roles"] or given["domain_roles"] or given["rules"])
    return {"group": pg["name"], "group_id": groups.PREFIX + pg["id"], "dir_group": g["id"], "dir_name": g["name"],
            "join": sorted(label(want[s]) for s in set(want) - set(have)),
            "leave": sorted(have[s]["name"] for s in set(have) - set(want)),
            "stay": len(set(want) & set(have)),
            "rules": len(given["rules"]), "grants": await _shown_grants(given),
            "plan_id": _fingerprint(pg["id"], g["id"], given, list(have), list(want)),
            "needs_approval": held}


def _adoptable(pg: dict, g: dict):
    if linked(pg["id"]):
        raise ApiError(f"{pg['name']} follows a directory group already.")
    if db.q("select 1 from dir_links where dir_group=?", g["id"]):
        raise ApiError("That directory group is in already (as another Poldrix group).")


def _link(pg: dict, g: dict, by: str):
    db.x("insert into dir_links values (?,?,?,?,?,0)", pg["id"], g["id"], g["name"], by, time.time())
    engine.soon()


async def adopt(user, group: str, dir_group: str, apply: bool = False, plan_id: str = "") -> dict:
    """A Poldrix group made here starts following a directory group, keeping its id: every row rule, mask, workspace role
    and domain role that names it stays as it is. Its members become the directory group's people who have an account
    here, and from then on change in the directory only. The plan (apply False) says who would join and who would leave,
    and what the group gives them (its grants), with a plan_id. apply=True needs that plan_id (the plan seen, and nothing
    changed since). A group that gives nothing is linked at once; one that gives roles or is named in rules becomes a
    proposal that someone else answers (answer_adoption): the domain's other owners and stewards, or a platform admin,
    never the one who proposed it, as for a member change. Proposing: a platform admin, or a domain's owners for their
    domain's group."""
    from .. import audit, groups
    need_connected()
    pg = groups.find(group)
    if not pg:
        raise ApiError("No Poldrix group by that name or id (list_groups).")
    groups._may_shape(user, pg)                                       # (refused before the directory is asked anything)
    if linked(pg["id"]):
        raise ApiError(f"{pg['name']} follows a directory group already.")
    g = await _dir_group((dir_group or "").strip())
    if not g:
        raise ApiError(f"{LABEL[0].upper() + LABEL[1:]} has no group with that id (search_directory_groups).")
    _adoptable(pg, g)
    plan = await _adopt_plan(pg, g)
    if not apply:
        return {**plan, "applied": False}
    if (plan_id or "").strip() != plan["plan_id"]:
        raise ApiError("Look at the plan first (without apply) and apply with its plan_id: what the group gives its members, "
                       "or who's in the directory group, changed since." if plan_id else
                       "Look at the plan first (without apply), then apply with its plan_id.")
    if not plan["needs_approval"]:
        _link(pg, g, user.username)
        audit.record(user.username, user.sub, "studio", f"The group {pg['name']} now follows the directory group {g['name']}",
                     detail={"group_id": pg["id"], "dir_group": g["id"], "join": plan["join"], "leave": plan["leave"]})
        return {**plan, "applied": True}
    import json
    if db.q("select 1 from dir_adopt_requests where group_id=? and status='open'", pg["id"]):
        raise ApiError(f"Linking {pg['name']} to a directory group is waiting for an answer already.")
    by = getattr(user, "name", "") or user.username
    db.x("insert into dir_adopt_requests (group_id, dir_group, dir_name, fp, plan, by_sub, by_name, at) values (?,?,?,?,?,?,?,?)",
         pg["id"], g["id"], g["name"], plan["plan_id"], json.dumps(plan, default=str), user.sub, by, time.time())
    rid = db.q("select max(id) id from dir_adopt_requests")[0]["id"]
    audit.record(user.username, user.sub, "studio", f"Proposed that the group {pg['name']} follow the directory group {g['name']}",
                 detail={"group_id": pg["id"], "dir_group": g["id"], "request": rid, "grants": plan["grants"],
                         "join": plan["join"], "leave": plan["leave"]})
    await groups._tell_answerers(pg, f"{by} proposes that {pg['name']} follow the directory group {g['name']} (its members "
                                     f"would then come from the directory; {len(plan['join'])} would join, "
                                     f"{len(plan['leave'])} would leave). Answer it with answer_adoption, request {rid}")
    return {**plan, "applied": False, "proposed": True, "request": rid,
            "waits_for": "another of the domain's owners or stewards, or a platform admin (not you)"}


def adoption_requests(user, status: str = "open") -> list[dict]:
    """Proposed links of groups to directory groups that this person may answer (or proposed)."""
    import json
    from .. import groups
    out = []
    for r in db.q("select * from dir_adopt_requests where status=? order by at", status):
        pg = groups._get(r["group_id"]) if db.q("select 1 from people_groups where id=?", r["group_id"]) else None
        if pg and (groups.may_answer(user, pg) or r["by_sub"] == user.sub):
            plan = json.loads(r["plan"])
            out.append({"request": r["id"], "group": pg["name"], "dir_name": r["dir_name"], "proposed_by": r["by_name"],
                        "at": r["at"], "grants": plan.get("grants"), "join": plan.get("join"), "leave": plan.get("leave"),
                        "status": r["status"], "yours": r["by_sub"] == user.sub})
    return out


async def answer_adoption(user, rid: int, approve: bool, reason: str = "") -> dict:
    """Approve (the group follows the directory group at once) or decline (with a reason) a proposed link. The domain's
    owners and stewards, or a platform admin; never the person who proposed it. Refused when what the group gives, or who's
    in the directory group, changed since it was proposed: then it's proposed again, with the new plan."""
    from .. import audit, groups
    rows = db.q("select * from dir_adopt_requests where id=?", int(rid))
    if not rows or rows[0]["status"] != "open":
        raise ApiError("No such open request.")
    r = rows[0]
    if not db.q("select 1 from people_groups where id=?", r["group_id"]):
        db.x("update dir_adopt_requests set status='gone' where id=?", r["id"])
        raise ApiError("The group is gone.")
    pg = groups._get(r["group_id"])
    if not groups.may_answer(user, pg):
        raise ApiError("The domain's owners and stewards (or a platform admin) answer its groups' links.")
    if r["by_sub"] == user.sub:
        raise ApiError("Nobody answers their own proposal: another owner or steward of the domain, or a platform admin, does.")
    reason = " ".join(str(reason or "").split())[:500]
    if not approve and not reason:
        raise ApiError("Say why it's declined: the person who proposed it sees it.")
    by = getattr(user, "name", "") or user.username
    if approve:
        need_connected()
        g = await _dir_group(r["dir_group"])
        if not g:
            raise ApiError("The directory has no such group any more.")
        _adoptable(pg, g)
        plan = await _adopt_plan(pg, g)
        if plan["plan_id"] != r["fp"]:
            db.x("update dir_adopt_requests set status='outdated', answered_by_sub=?, answered_by=?, answered_at=? where id=?",
                 user.sub, by, time.time(), r["id"])
            raise ApiError("What the group gives its members, or who's in the directory group, changed since it was proposed: "
                           "it needs proposing again, with the new plan.")
        _link(pg, g, r["by_name"])
    db.x("update dir_adopt_requests set status=?, answered_by_sub=?, answered_by=?, answered_at=?, reason=? where id=?",
         "approved" if approve else "declined", user.sub, by, time.time(), reason, r["id"])
    audit.record(user.username, user.sub, "studio",
                 (f"Approved that the group {pg['name']} follow the directory group {r['dir_name']}" if approve else
                  f"Declined that the group {pg['name']} follow the directory group {r['dir_name']}"),
                 detail={"group_id": pg["id"], "dir_group": r["dir_group"], "request": r["id"], "proposed_by": r["by_name"],
                         "reason": reason})
    return {"group": pg["name"], "dir_name": r["dir_name"], "request": r["id"], "status": "approved" if approve else "declined"}


def linked(gid: str) -> dict | None:
    r = db.q("select * from dir_links where group_id=?", gid)
    return r[0] if r else None


def forget_group(gid: str):
    """The Poldrix group is deleted: it no longer follows anything, and gives no workspace or domain role."""
    db.x("delete from dir_links where group_id=?", gid)
    db.x("delete from group_roles where group_id=?", gid)
    db.x("delete from domain_group_roles where group_id=?", gid)
    engine.soon()


async def set_group_role(user, project_id: str, gid: str, role: str | None) -> dict:
    """A workspace admin gives a group a role in their workspace (None takes it away). Its members get the role from the
    next round; grants the group made go again when they leave it."""
    from .. import audit, groups, services
    g = groups.find(gid)
    if not g:
        raise ApiError("No such group.")
    await services.require(user, project_id, "read_grants", "give a group a role in this workspace")
    from .. import dataroles
    if getattr(user, "kind", "") != "admin" and await dataroles.role_of(user, project_id) != "admin":
        # (the grants are made with Studio's own rights, so Lakekeeper doesn't check who may give what: a workspace's
        #  admins give groups roles, not its members, who could otherwise give themselves admin through a group)
        raise ApiError("Only the workspace's admins give groups a role in it.")
    if role is None:
        db.x("delete from group_roles where project_id=? and group_id=?", project_id, g["id"])
    else:
        if role not in RANK:
            raise ApiError(f"role must be one of {', '.join(RANK)}")
        db.x("insert or replace into group_roles values (?,?,?,?,?)", project_id, g["id"], role, user.username, time.time())
    audit.record(user.username, user.sub, "studio", f"Group {g['name']}: workspace role {role or 'taken away'}",
                 pid=project_id, detail={"group_id": g["id"], "role": role})
    engine.soon()
    return {"group": g["name"], "role": role, "members": len(g["members"])}


def group_roles(project_id: str) -> list[dict]:
    from .. import groups
    names = {g["id"]: g for g in groups.listing()}
    return [{"group_id": r["group_id"], "name": names.get(r["group_id"], {}).get("name", "(deleted group)"),
             "members": len(names.get(r["group_id"], {}).get("members", [])), "role": r["role"], "by": r["by"], "at": r["at"],
             "directory": bool(linked(r["group_id"]))}
            for r in db.q("select * from group_roles where project_id=? order by at", project_id)]


async def set_domain_group(user, did, gid: str, role: str, on: bool = True) -> dict:
    """A group as a domain's owners (platform admins name them) or stewards (its owners and platform admins): each member
    gets the role, recorded as made by the group, within a minute; leaving the group takes it away."""
    from .. import audit, datagov, groups
    if role not in engine.DOMAIN_ROLES:
        raise ApiError("A domain's owner or steward.")
    d = datagov.domain(did)
    g = groups.find(gid)
    if not g:
        raise ApiError("No such group (list_groups).")
    mine = datagov.roles_of(user.sub).get(d["id"], set())
    if role == "owner" and user.kind != "admin":
        raise Forbidden("Only platform admins name a domain's owners.")
    if role == "steward" and user.kind != "admin" and "owner" not in mine:
        raise Forbidden("Only the domain's owners and platform admins name its stewards.")
    if on:
        db.x("insert or replace into domain_group_roles values (?,?,?,?,?)", d["id"], g["id"], role, user.username, time.time())
    else:
        db.x("delete from domain_group_roles where domain_id=? and group_id=? and role=?", d["id"], g["id"], role)
    audit.record(user.username, user.sub, "studio", f"Domain {d['name']}: the group {g['name']} {'as' if on else 'no longer'} {role}s",
                 detail={"domain_id": d["id"], "group_id": g["id"], "role": role})
    engine.soon()
    return {"domain": d["name"], "group": g["name"], "role": role, "on": on, "members": len(g["members"])}


def domain_groups(did) -> list[dict]:
    from .. import groups
    names = {g["id"]: g for g in groups.listing()}
    return [{"group_id": r["group_id"], "name": names.get(r["group_id"], {}).get("name", "(deleted group)"),
             "members": len(names.get(r["group_id"], {}).get("members", [])), "role": r["role"], "by": r["by"], "at": r["at"],
             "directory": bool(linked(r["group_id"]))}
            for r in db.q("select * from domain_group_roles where domain_id=? order by role, at", int(did))]


def from_group(did, sub: str, role: str) -> bool:
    """Is this domain role one a group gave (so it goes when they leave the group)?"""
    return bool(db.q("select 1 from domain_group_grants where domain_id=? and sub=? and role=?", int(did), sub, role))
