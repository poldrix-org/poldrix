"""Requests about a workspace that someone else answers:

- joining it: a data product's owner who has no role in the product's workspace (any more) asks its admins, who give them a
  role or say why not (Settings › Members);
- its domain: whoever makes a workspace says whose data it holds, and that domain's owners confirm it (the domain's
  Workspaces tab). Its owners look after the workspace's tables, so it isn't theirs before they said yes.

Who answers is mailed (when mail is set up) and sees it on their home page; the answer is mailed back. Asking and answering
are in the audit log."""
import logging
import time

from . import db
from .services import ApiError

log = logging.getLogger("studio.wsrequests")
SCHEMA = """
create table if not exists join_requests (id integer primary key autoincrement, project_id text, sub text, name text, email text, why text, at real,
  status text default 'open', answered_by_sub text, answered_by text, answered_at real, role text, reason text);
create table if not exists domain_proposals (project_id text primary key, domain_id integer, by_sub text, by_name text, at real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("update join_requests set status='open' where status='answering'")       # (Studio stopped halfway: asked again)


def forget_workspace(pid: str):
    for t in ("join_requests", "domain_proposals"):
        db.x(f"delete from {t} where project_id=?", pid)


def _by(user) -> str:
    return getattr(user, "name", "") or user.username


async def _mail(subs, subject: str, text: str, pid: str = ""):
    """Best effort: a request or an answer stands without its mail."""
    from . import mailer, people
    if not mailer.enabled():
        return
    try:
        to = sorted({p["email"] for p in await people.people() if p["sub"] in set(subs) and p.get("email")})
        if to:
            await mailer.send(pid, to, subject, text)
    except Exception as e:                                           # noqa: BLE001
        log.warning("mailing %s: %s", subject, e)


# ── joining a workspace ─────────────────────────────────────────────────────────────────────────────────────────────
def open_joins(pid: str) -> list[dict]:
    return db.q("select * from join_requests where project_id=? and status='open' order by at", pid)


def asked_by(sub: str) -> dict[str, float]:
    """{workspace id: when} this person asked to join and wasn't answered yet."""
    return {r["project_id"]: r["at"] for r in db.q("select project_id, at from join_requests where sub=? and status='open'", sub)}


async def ask_to_join(user, pid: str, why: str = "") -> bool:
    """Ask a workspace's admins for a role in it; False when that's asked already. The caller checked they have a reason to."""
    from . import audit, config, dataroles, datagov, productsubs
    if await dataroles.role_of(user, pid):
        raise ApiError("You're in that workspace already.")
    if pid in asked_by(user.sub):
        return False
    name = (await datagov.workspace_names(pid)).get(pid)
    if not name:
        raise ApiError("No such workspace.")
    db.x("insert into join_requests (project_id, sub, name, email, why, at) values (?,?,?,?,?,?)",
         pid, user.sub, _by(user), str((getattr(user, "claims", None) or {}).get("email") or ""), " ".join(why.split())[:300], time.time())
    audit.record(user.username, user.sub, "studio", "Asked to join the workspace", pid=pid, detail={"why": why[:200]})
    await productsubs._mail_admins(pid, f"{_by(user)} asks to join {name}",
                                   f"{_by(user)} asks to join the workspace {name}: {why}\n\nGive them a role or say why not, under Settings, Members: "
                                   f"{config.PUBLIC_URL}/w/{pid}/settings#tab-members\n")
    return True


async def answer_join(user, pid: str, rid: int, role: str, reason: str = "") -> dict:
    """An admin of the workspace gives who asked a role (role), or declines (role "") saying why."""
    from . import audit, config, datagov, dataroles, people, pickpeople, services as svc
    await svc.require(user, pid, "read_grants", "answer who asks to join this workspace")
    rows = db.q("select * from join_requests where id=? and project_id=? and status='open'", int(rid), pid)
    if not rows:
        raise ApiError("That request was answered already.")
    r, reason = rows[0], " ".join(str(reason or "").split())[:300]
    if r["sub"] == user.sub:
        raise ApiError("Nobody answers their own request: another admin of the workspace does.")
    if role:
        if role not in svc.ROLE_GRANTS:
            raise ApiError(f"role must be one of {', '.join(svc.ROLE_GRANTS)}")
        await people._check_may_grant(user, pid, role)
    elif not reason:
        raise ApiError("Say why not: they read it.")
    if not db.claim("update join_requests set status='answering' where id=? and status='open'", r["id"]):   # (one answer wins)
        raise ApiError("Someone answered this request just now.")
    try:
        if role:
            await svc.add_member(user, pid, f"oidc~{r['sub']}", role)
    except BaseException:
        db.x("update join_requests set status='open' where id=?", r["id"])
        raise
    db.x("update join_requests set status=?, answered_by_sub=?, answered_by=?, answered_at=?, role=?, reason=? where id=?",
         "approved" if role else "declined", user.sub, _by(user), time.time(), role, reason, r["id"])
    if role:
        dataroles.forget_roles(pid)
        pickpeople.forget(pid)
        db.x("update product_status set owner_left=0 where product_id in (select id from products where project_id=? and owner_sub=?)", pid, r["sub"])
    audit.record(user.username, user.sub, "studio", "Let someone join the workspace" if role else "Declined a request to join the workspace",
                 pid=pid, target=r["name"], detail={"person": r["email"] or r["name"], **({"role": role} if role else {"reason": reason})})
    name = (await datagov.workspace_names()).get(pid, "the workspace")
    await _mail([r["sub"]], f"You're in {name} now" if role else f"{name}: your request to join was declined",
                f"{_by(user)} gave you the role {role} in {name}: {config.PUBLIC_URL}/w/{pid}\n" if role else f"{_by(user)} declined your request to join {name}: {reason}\n", pid)
    return {**r, "status": "approved" if role else "declined", "role": role}


# ── the domain of a new workspace ───────────────────────────────────────────────────────────────────────────────────
def proposal(pid: str) -> dict | None:
    r = db.q("select p.*, d.name domain from domain_proposals p join domains d on d.id=p.domain_id where p.project_id=?", pid)
    return r[0] if r else None


def proposals(did) -> list[dict]:
    return db.q("select * from domain_proposals where domain_id=? order by at", int(did))


async def propose_domain(user, pid: str, name: str, did) -> bool:
    """Put a workspace this person administers in a domain: at once when they own the domain (or are a platform admin; True),
    else its owners are asked to confirm it (False)."""
    from . import audit, config, datagov, services as svc
    await svc.require(user, pid, "read_grants", "choose the workspace's domain")
    d = datagov.domain(did)
    if user.kind == "admin" or "owner" in datagov.roles_of(user.sub).get(d["id"], set()):
        datagov.set_workspace_domain(pid, d["id"], user.username)
        audit.record(user.username, user.sub, "studio", "Chose the workspace's domain", pid=pid, target=d["name"])
        return True
    db.x("insert or replace into domain_proposals values (?,?,?,?,?)", pid, d["id"], user.sub, _by(user), time.time())
    audit.record(user.username, user.sub, "studio", "Proposed the workspace's domain", pid=pid, target=d["name"])
    await _mail([p["sub"] for p in d["owners"]], f"{name}: is it {d['name']}'s?",
                f"{_by(user)} made the workspace {name} and says it holds {d['name']}'s data. Confirm it or decline: "
                f"{config.PUBLIC_URL}/governance/domains/{d['id']}#workspaces\n")
    return False


async def proposer_agrees(pid: str, did) -> bool:
    """Did one of the workspace's admins (still one) propose this domain? Then its owners may take the workspace in."""
    from . import dataroles
    p = proposal(pid)
    if not p or p["domain_id"] != int(did):
        return False
    return (await dataroles.workspace_roles(pid)).get(f"oidc~{p['by_sub']}") == "admin"


async def told(p: dict, user, name: str, yes: bool):
    """Tell who proposed a domain what its owners answered."""
    from . import config
    await _mail([p["by_sub"]], f"{name} is in {p['domain']} now" if yes else f"{name} isn't {p['domain']}'s",
                f"{_by(user)} confirmed that {name} holds {p['domain']}'s data.\n" if yes else
                f"{_by(user)} declined: {name} isn't in {p['domain']}. Choose another domain in its settings: {config.PUBLIC_URL}/w/{p['project_id']}/settings#domain\n", p["project_id"])


async def waiting_for(user) -> list[dict]:
    """The open requests this person answers, for their home page: [{"what", "url"}]."""
    from . import datagov, dataroles
    owns = {did for did, r in datagov.roles_of(user.sub).items() if "owner" in r}
    out = [{"what": "domain", "url": f"/governance/domains/{r['domain_id']}#workspaces"} for r in db.q("select domain_id from domain_proposals") if r["domain_id"] in owns]
    for r in db.q("select project_id, sub from join_requests where status='open'"):
        if r["sub"] != user.sub and (await dataroles.workspace_roles(r["project_id"])).get(f"oidc~{user.sub}") == "admin":
            out.append({"what": "join", "url": f"/w/{r['project_id']}/settings#tab-members"})
    return out
