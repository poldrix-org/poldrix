"""People: invitations and account kinds (docs/onboarding.md).

Invite-only. A platform admin invites anyone (guest or creator); a workspace admin invites a
guest into their workspace. Studio's Keycloak account (studio-kc) may create and manage people
only in the groups poldrix-guests and poldrix-creators (fine-grained admin permissions, poldrix-init):
never admins, other users or clients.

An invitation creates the Keycloak account with "set a password" and "set up 2FA" as required
actions and sends Keycloak's setup email; without outgoing mail yet (no SMTP_HOST), the
inviter gets a one-time temporary password to pass on instead. The workspace role is applied at
the person's first sign-in (accept()).
"""
import re
import secrets
import time
from types import SimpleNamespace


from . import config, db
from .auth import User
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists invites (
  email text primary key, sub text, kind text, project_id text, role text,
  invited_by text, created_at real, accepted_at real, inviter_id text, inviter_platform_admin integer);
"""
KINDS = ("guest", "creator")
GROUP = {"guest": "poldrix-guests", "creator": "poldrix-creators"}
RANK = ["reader", "viewer", "contributor", "member", "admin"]     # workspace roles, lowest first


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        have = [r[1] for r in c.execute("pragma table_info(invites)")]
        for col, typ in (("inviter_id", "text"), ("inviter_platform_admin", "integer")):
            if col not in have:
                c.execute(f"alter table invites add column {col} {typ}")


def may_grant(own: str, role: str) -> bool:
    """Whether someone whose workspace role is `own` may give `role`: only admins give admin, and nobody gives a role
    above their own. (The same rule as a group's role, directory/manage.py.)"""
    if role not in RANK or own not in RANK:
        return False
    return own == "admin" if role == "admin" else RANK.index(role) <= RANK.index(own)


async def _check_may_grant(inviter: User, pid: str, role: str):
    """An invited person's role is applied at their first sign-in with Studio's own rights (Lakekeeper doesn't check who
    may give what then), so Studio checks it: a workspace's member can't make a second account of their own its admin."""
    from . import dataroles
    if getattr(inviter, "kind", "") == "admin":         # (platform admins give any role)
        return
    own = await dataroles.role_of(inviter, pid)
    if not may_grant(own, role):
        raise Forbidden("Only the workspace's admins invite admins, and nobody invites someone with a higher role than "
                        f"their own ({own or 'none'}).")


async def _kc(method, path, **kw):
    from .pipelines import kc_request
    return await kc_request(method, f"{config.KC_ADMIN}{path}", **kw)


def _is_sub(sub) -> bool:
    return isinstance(sub, str) and bool(re.fullmatch(r"[0-9a-f-]{36}", sub))


def _sub_or_raise(sub) -> str:
    """A person's Keycloak id, before it goes into an admin URL (/users/<id>): nothing else gets there."""
    if not _is_sub(sub):
        raise ApiError("Not a person's id.")
    return sub


async def passkey_first(sub: str) -> bool:
    """Ask for somebody's passkey before their authenticator app (which stays, under "Try another way"). Keycloak goes by the
    person's own order of methods. Only for who Studio manages; everybody else's is done at the next deploy (deploy/init.sh)."""
    if not re.fullmatch(r"[0-9a-f-]{36}", sub or ""):
        return False
    r = await _kc("GET", f"/users/{sub}/credentials")
    if r.status_code != 200:
        return False
    kinds = [c["type"] for c in r.json()]
    if "webauthn" not in kinds or "otp" not in kinds or kinds.index("webauthn") < kinds.index("otp"):
        return False
    key = r.json()[kinds.index("webauthn")]["id"]
    return (await _kc("POST", f"/users/{sub}/credentials/{key}/moveToFirst")).status_code == 204


def mail_enabled() -> bool:
    return bool(config.MAIL_ENABLED)


_gids: dict[str, str] = {}


async def _group_id(name: str) -> str:
    """(studio-kc may view only poldrix-guests and poldrix-creators, by path.)"""
    if name not in _gids:
        r = await _kc("GET", f"/group-by-path/{name}")
        if r.status_code != 200:
            raise ApiError(f"Keycloak group {name}: {r.status_code} (poldrix-init creates it and lets Studio see it)")
        _gids[name] = r.json()["id"]
    return _gids[name]


# Reserved names (RFC 2606, 6761) can't receive mail: sending would only bounce and hurt the
# sending domain's reputation. Tests invite such addresses and get the temporary password instead.
NO_MAIL = (".invalid", ".test", ".example", ".localhost", "@example.com", "@example.org", "@example.net")


def mailable(email: str) -> bool:
    return mail_enabled() and not email.strip().lower().endswith(NO_MAIL)


async def _send_setup(sub: str, email: str = "") -> dict:
    """Keycloak's setup email, or (no mail yet, or a test address) a temporary password for the inviter."""
    if mailable(email):
        r = await _kc("PUT", f"/users/{sub}/execute-actions-email",
                      params={"client_id": "studio", "redirect_uri": f"{config.PUBLIC_URL}/",
                              "lifespan": 7 * 86400},
                      json=["UPDATE_PASSWORD"])
        if r.status_code < 300:
            return {"emailed": True}
        print(f"studio: invitation email for {sub} failed: {r.status_code} {r.text[:200]}", flush=True)
    temp = secrets.token_urlsafe(12)
    r = await _kc("PUT", f"/users/{sub}/reset-password",
                  json={"type": "password", "value": temp, "temporary": True})
    if r.status_code >= 300:
        raise ApiError(f"Couldn't set a temporary password: {r.status_code} {r.text[:200]}")
    return {"emailed": False, "temporary_password": temp}


async def invite(inviter: User, email: str, kind: str = "guest", pid: str | None = None,
                 role: str | None = None) -> dict:
    """Invite someone (or just add them, if they already have an account). Returns what
    happened: {"added"} or {"invited", "emailed", "temporary_password"?}."""
    from . import services as svc
    email = email.strip().lower()
    if "@" not in email or len(email) > 254:
        raise ApiError("That doesn't look like an email address.")
    if kind not in KINDS:
        raise ApiError("kind must be guest or creator")
    if pid is None or kind == "creator":
        if inviter.kind != "admin":
            raise Forbidden("Only platform admins invite people without a workspace, or as creators.")
    if pid:
        role = role or "contributor"
        if role not in svc.ROLE_GRANTS:
            raise ApiError(f"role must be one of {', '.join(svc.ROLE_GRANTS)}")
        await svc.require(inviter, pid, "read_grants", "invite people to this workspace")
        await _check_may_grant(inviter, pid, role)
        person = await svc.find_person(inviter, email)
        if person:                                       # already on the platform
            await svc.add_member(inviter, pid, person["id"], role)
            return {"added": person["id"]}
    from . import directory
    if directory.CONNECTED:                              # (people come from the directory: no invitations of Poldrix's own)
        raise ApiError(f"{email} isn't on the platform yet: people come from {directory.NAME} here, so add them there "
                       "(guests too). "
                       "Or give one of their directory groups a role in this workspace (Settings › Members › Groups).")
    pending = db.q("select * from invites where email=?", email)
    if pending and pending[0]["accepted_at"]:
        raise ApiError("That person already has an account.")
    if pending and (pending[0]["project_id"] or None) != (pid or None):
        # one pending invite per person: a second workspace mustn't take it over
        raise ApiError("That person has a pending invitation to another workspace. Add them here by email "
                       "once they've signed in.")
    if pending:
        sub = pending[0]["sub"]
    else:
        r = await _kc("POST", "/users", json={
            "username": email, "email": email, "enabled": True, "emailVerified": False,
            "groups": [GROUP[kind]], "requiredActions": ["UPDATE_PASSWORD"]})
        if r.status_code == 409:
            raise ApiError("That email already has an account (it may belong to a platform admin): "
                           "add them by email once they've signed in.")
        if r.status_code >= 300:
            raise ApiError(f"Couldn't create the account: {r.status_code} {r.text[:200]}")
        sub = r.headers["Location"].rsplit("/", 1)[1]
    db.x("insert or replace into invites (email, sub, kind, project_id, role, invited_by, created_at, accepted_at, inviter_id, "
         "inviter_platform_admin) values (?,?,?,?,?,?,?,null,?,?)", email, sub, kind, pid, role, inviter.username, time.time(),
         inviter.lakekeeper_id, int(getattr(inviter, "kind", "") == "admin"))
    from .reports import SUPERSET_ROLES
    if pid and role in SUPERSET_ROLES:                   # their Superset roles at first sign-in (viewers and up: reports.py)
        db.x("insert or ignore into superset_roles values (?,?)", sub, pid)
    _changed()
    out = await _send_setup(sub, email)
    return {"invited": email, **out}


def _changed():
    """The platform's people changed: person pickers list them anew (pickpeople.py)."""
    from . import pickpeople
    pickpeople.forget()


def pending_for(pid: str) -> list[dict]:
    """A workspace's open invitations (not signed in yet, so not members yet): email, role, by whom, when."""
    return [{"email": r["email"], "role": r["role"], "invited_by": r["invited_by"], "invited_at": r["created_at"]}
            for r in db.q("select * from invites where project_id=? and accepted_at is null order by created_at", pid)]


async def revoke(email: str, pid: str | None = None) -> dict:
    """Take back an invitation nobody has used: the invitation goes, and so does the account it made, while that
    account was never set up (a mistyped address, say). pid: only an invitation into that workspace."""
    email = email.strip().lower()
    rows = db.q("select * from invites where email=? and accepted_at is null", email)
    if not rows or (pid is not None and rows[0]["project_id"] != pid):
        raise ApiError("No open invitation for that email" + (" in this workspace." if pid else "."))
    inv, deleted = rows[0], False
    # (an id that isn't one never reaches Keycloak's admin URLs: only the invitation goes)
    r = await _kc("GET", f"/users/{inv['sub']}") if _is_sub(inv["sub"]) else SimpleNamespace(status_code=404)
    if r.status_code == 200 and r.json().get("requiredActions"):   # never set up: the account was only the invitation
        d = await _kc("DELETE", f"/users/{inv['sub']}")
        if d.status_code >= 300 and d.status_code != 404:
            raise ApiError(f"Couldn't remove the invited account: {d.status_code} {d.text[:200]}")
        deleted = True
    elif r.status_code == 200:                                       # (set up already: the account stays, only the invite goes)
        print(f"studio: revoked the invitation of {email}; its account was set up, so it stays", flush=True)
    db.x("delete from invites where email=?", email)
    if inv["project_id"]:
        db.x("delete from superset_roles where sub=? and project_id=?", inv["sub"], inv["project_id"])
    _changed()
    return {"revoked": email, "account_removed": deleted}


async def _inviter_may_still(inv: dict) -> bool:
    """At the first sign-in the inviter must still be allowed to give the role: one who lost their role since (or a
    member, from an invitation stored without its inviter) doesn't make someone else an admin through it."""
    from . import dataroles
    if inv.get("inviter_platform_admin"):
        return True
    own = await dataroles.role_of(SimpleNamespace(lakekeeper_id=inv["inviter_id"]), inv["project_id"]) \
        if inv.get("inviter_id") else "contributor"
    return may_grant(own, inv["role"])


async def accept(user: User):
    """First sign-in of an invited person: apply the workspace role they were invited with."""
    from . import services as svc
    rows = db.q("select * from invites where sub=? and accepted_at is null", user.sub)
    for inv in rows:
        if inv["project_id"]:
            if inv["role"] not in svc.ROLE_GRANTS or not await _inviter_may_still(inv):
                # (not retried at every sign-in: the inviter adds them by email now that they have an account)
                print(f"studio: the invitation of {user.sub} into {inv['project_id']} as {inv['role']!r} wasn't applied: "
                      f"{inv['invited_by']} may not give that role", flush=True)
                db.x("update invites set accepted_at=? where email=?", time.time(), inv["email"])
                continue
            try:
                ops = await svc._ops()
                await svc.ensure_grants(ops, inv["project_id"], user.lakekeeper_id, svc.ROLE_GRANTS[inv["role"]])
                from .reports import membership_changed
                await membership_changed(user.lakekeeper_id, inv["project_id"], True)
            except Exception as e:
                print(f"studio: applying the invitation of {user.sub} failed: {e!r}", flush=True)
                continue
        db.x("update invites set accepted_at=? where email=?", time.time(), inv["email"])


def landing(user: User) -> str | None:
    """Where an invited person starts: the workspace they were invited to."""
    rows = db.q("select project_id from invites where sub=? and project_id is not null "
                "order by created_at desc limit 1", user.sub)
    return f"/w/{rows[0]['project_id']}" if rows else None


# One-time notices for the inviter (a temporary password must not travel in a URL or a log):
# kept in memory for 10 minutes, shown once, to the person who made the invitation.
_notices: dict[str, tuple[float, str, dict]] = {}


def stash(owner_sub: str, data: dict) -> str:
    now = time.time()
    for k in [k for k, v in _notices.items() if v[0] < now]:
        del _notices[k]
    key = secrets.token_urlsafe(12)
    _notices[key] = (now + 600, owner_sub, data)
    return key


def take(owner_sub: str, key: str | None) -> dict | None:
    v = _notices.get(key or "")
    if not v or v[1] != owner_sub or v[0] < time.time():
        return None
    del _notices[key]
    return v[2]


def _from_directory(u: dict) -> bool:
    """An account that came from the directory (its kind and Disable are the directory's)."""
    a = u.get("attributes") or {}
    return bool((a.get("dir_id") or [""])[0]) or (a.get("sign_in") or [""])[0] == "directory"


# ── platform admin: people, kinds, quotas ──
async def people() -> list[dict]:
    """Guests and creators (studio-kc may see only those), plus pending invitations."""
    out = {}
    for kind, group in GROUP.items():
        gid = await _group_id(group)
        r = await _kc("GET", f"/groups/{gid}/members", params={"max": 2000, "briefRepresentation": "false"})
        for u in (r.json() if r.status_code == 200 else []):
            out[u["id"]] = {"sub": u["id"], "username": u.get("username") or "", "email": u.get("email") or "", "name": " ".join(
                x for x in (u.get("firstName"), u.get("lastName")) if x) or u.get("username"),
                "kind": kind, "enabled": u.get("enabled", True), "pending": bool(u.get("requiredActions")),
                "directory": _from_directory(u)}
    for inv in db.q("select * from invites"):
        p = out.get(inv["sub"])
        if p:
            p["invited_by"], p["invited_at"] = inv["invited_by"], inv["created_at"]
            p["accepted"] = bool(inv["accepted_at"])
    quotas = {r["sub"]: r["workspaces"] for r in db.q("select * from quotas")}
    owned = {r["sub"]: r["n"] for r in db.q("select sub, count(*) n from workspace_owners group by sub")}
    for p in out.values():
        p["quota"] = quotas.get(p["sub"])
        p["created"] = owned.get(p["sub"], 0)
    return sorted(out.values(), key=lambda p: (p["kind"], p["email"]))


async def label(sub: str) -> tuple[str, str] | None:
    """A person's name and email from Keycloak, for one who hasn't signed in yet (the other services learn people at their
    first sign-in: a directory's people are here before that). None when Keycloak doesn't have them."""
    try:
        r = await _kc("GET", f"/users/{sub}")
    except Exception:                                    # (Keycloak away: the caller shows what it has)
        return None
    if r.status_code != 200:
        return None
    u = r.json()
    return (" ".join(x for x in (u.get("firstName"), u.get("lastName")) if x) or u.get("username") or sub, u.get("email") or "")


async def _not_directorys(sub: str, what: str):
    """An account from the directory is the directory's: its kind and whether it's enabled change there."""
    from . import directory
    if not directory.CONNECTED:
        return
    r = await _kc("GET", f"/users/{sub}")
    if r.status_code == 200 and _from_directory(r.json()):
        raise ApiError(f"{r.json().get('username') or 'That account'} comes from {directory.NAME}: {what} there, and Poldrix "
                       "follows within a minute.")


async def set_kind(sub: str, kind: str):
    if kind not in KINDS:
        raise ApiError("kind must be guest or creator")
    _sub_or_raise(sub)
    await _not_directorys(sub, "make them a creator or a guest")
    new, old = await _group_id(GROUP[kind]), await _group_id(GROUP["creator" if kind == "guest" else "guest"])
    r = await _kc("PUT", f"/users/{sub}/groups/{new}")
    if r.status_code >= 300:
        raise ApiError(f"Couldn't change the account kind: {r.status_code}")
    await _kc("DELETE", f"/users/{sub}/groups/{old}")


async def set_enabled(sub: str, enabled: bool):
    _sub_or_raise(sub)
    await _not_directorys(sub, "disable or enable them")
    r = await _kc("PUT", f"/users/{sub}", json={"enabled": enabled})
    if r.status_code >= 300:
        raise ApiError(f"Couldn't {'enable' if enabled else 'disable'} the account: {r.status_code}")
    _changed()
    if not enabled:                     # signed out of Studio, personal access tokens revoked, bearer tokens refused
        end_locally(sub)
        await end_elsewhere(sub, disabled=True)
    else:
        from . import reports
        await reports.enabled_again(sub)


# what a reset of the second factor removes: passkeys, authenticator apps and recovery codes (the password stays)
RESET_TYPES = ("otp", "webauthn", "webauthn-passwordless", "recovery-authn-codes")


async def reset_second_factor(sub: str) -> dict:
    """A person lost their second factor (a new laptop, a lost phone): their passkeys, authenticator apps and recovery codes
    go, they're signed out everywhere, and at the next sign-in Studio asks them to choose one again (their password stays).
    Only for guests and creators, like everything Studio's Keycloak account does to people: a platform admin's is reset
    on the server (./poldrix reset-2fa). The caller checks that it's a platform admin and confirms who it is."""
    _sub_or_raise(sub)
    u = await _kc("GET", f"/users/{sub}")
    r = await _kc("GET", f"/users/{sub}/credentials") if u.status_code == 200 else u
    if r.status_code in (403, 404):
        raise ApiError("Studio may reset only guests' and creators' second factors. A platform admin's: "
                       "./poldrix reset-2fa <username> on the server (docs/operate.md).")
    if r.status_code != 200:
        raise ApiError(f"Keycloak didn't list the credentials: {r.status_code}")
    # (a lost device may be in someone else's hands: what it could still hold ends first, in Studio, before anything at
    #  Keycloak that might fail half-way; then the factors go; then Keycloak's and Superset's sign-outs)
    pats = end_locally(sub)
    gone = []
    for c in r.json():
        if c.get("type") in RESET_TYPES:
            d = await _kc("DELETE", f"/users/{sub}/credentials/{c['id']}")
            if d.status_code >= 300:
                raise ApiError(f"Couldn't remove a {c['type']} credential: {d.status_code} (they're signed out of Studio "
                               "and their tokens are ended already; try the reset again)")
            gone.append(c["type"])
    db.x("delete from second_factor where sub=?", sub)       # (Studio asks again at once, not after its hour)
    notes = await end_elsewhere(sub)
    who = u.json()
    return {"username": who.get("username") or "", "email": who.get("email") or "", "removed": sorted(set(gone)), "count": len(gone),
            "tokens_revoked": pats, **({"note": "; ".join(notes)} if notes else {})}


def end_locally(sub: str) -> int:
    """Everything that lets someone into Studio without a new sign-in, ended in Studio itself (so it holds whatever
    Keycloak or Superset do next): tokens issued until now refused, sessions and personal access tokens gone. A report
    subscription's consent (subs) stays: Studio itself uses it, to send the person's own subscriptions, and nobody holds
    it. The number of personal access tokens ended."""
    from .auth import end_bearer_tokens
    end_bearer_tokens(sub)
    db.x("delete from sessions where sub=?", sub)
    pats = db.q("select count(*) n from tokens where sub=?", sub)[0]["n"]
    db.x("delete from tokens where sub=?", sub)
    return pats


async def end_elsewhere(sub: str, disabled: bool = False) -> list[str]:
    """Keycloak's sign-out and Superset's, each tried whatever the other did; what didn't go through, in words."""
    from . import reports
    notes = []
    try:
        out = await _kc("POST", f"/users/{sub}/logout")
        if out.status_code >= 300:
            notes.append(f"Keycloak's sign-out answered {out.status_code}: their Keycloak sessions may last until they end")
    except Exception as e:                                    # noqa: BLE001 — (said, and Superset's sign-out still tried)
        notes.append(f"Keycloak's sign-out failed ({type(e).__name__}): their Keycloak sessions may last until they end")
    if not await reports.sign_out(sub, disabled=disabled):
        notes.append("Superset didn't take the sign-out yet: Studio sends it again every 10 minutes")
    return notes


def set_quota(sub: str, workspaces: int | None):
    if workspaces is None:
        db.x("delete from quotas where sub=?", sub)
    else:
        db.x("insert or replace into quotas values (?,?)", sub, max(0, min(int(workspaces), 100)))


async def resend(email: str) -> dict:
    rows = db.q("select * from invites where email=? and accepted_at is null", email.strip().lower())
    if not rows:
        raise ApiError("No open invitation for that email.")
    return await _send_setup(rows[0]["sub"], rows[0]["email"])
