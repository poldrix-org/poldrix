"""Keycloak, for the accounts that came from the directory: Studio's own Keycloak account for them, studio-directory
(deploy/init.sh), may make, change, disable, enable and sign out only the accounts in poldrix-directory (directory admins
included, which studio-kc may never touch), and move them between the guests', creators' and rules' groups; never a
local account (poldrix-local), never who is in poldrix-admins (Keycloak's own mappers decide that, at sign-in)."""
import logging
import time

import httpx

from .. import config, db
from ..services import ApiError
from . import ATTR, GROUP, IDP, SOURCE

CLIENT = "studio-directory"
log = logging.getLogger("studio.directory")
_cached: dict = {"value": "", "until": 0.0}


async def _token() -> str:
    if _cached["until"] > time.time():
        return _cached["value"]
    if not config.STUDIO_DIRECTORY_SECRET:
        raise ApiError("STUDIO_DIRECTORY_SECRET isn't set (scripts/gen-env.sh adds it; then ./poldrix setup): Studio can't apply "
                       "the directory's changes to accounts")
    async with httpx.AsyncClient(timeout=30) as h:
        r = await h.post(f"{config.REALM}/token", data={"grant_type": "client_credentials", "client_id": CLIENT,
                                                        "client_secret": config.STUDIO_DIRECTORY_SECRET})
    if r.status_code != 200:
        raise ApiError(f"Keycloak refused {CLIENT} a token: {r.status_code} (poldrix-init makes it: run the deploy again)")
    j = r.json()
    _cached.update(value=j["access_token"], until=time.time() + max(0, int(j.get("expires_in") or 60) - 30))
    return j["access_token"]


async def call(method, path, **kw):
    for attempt in (1, 2):
        async with httpx.AsyncClient(timeout=30) as h:
            r = await h.request(method, f"{config.KC_ADMIN}{path}", headers={"Authorization": f"Bearer {await _token()}"}, **kw)
        if r.status_code != 401 or attempt == 2:
            return r
        _cached["until"] = 0


_gids: dict[str, str] = {}


async def group_id(name: str) -> str:
    if name not in _gids:
        r = await call("GET", f"/group-by-path/{name}")
        if r.status_code != 200:
            raise ApiError(f"Keycloak group {name}: {r.status_code} (poldrix-init makes it: run the deploy again)")
        _gids[name] = r.json()["id"]
    return _gids[name]


async def group_members(name: str) -> dict[str, dict]:
    """{sub: account} of a Keycloak group by name (paged; attributes included)."""
    gid = await group_id(name)
    out, first = {}, 0
    while True:
        r = await call("GET", f"/groups/{gid}/members", params={"first": first, "max": 500, "briefRepresentation": "false"})
        if r.status_code != 200:
            raise ApiError(f"Keycloak didn't list {name}: {r.status_code}")
        page = r.json()
        out.update({u["id"]: u for u in page})
        if len(page) < 500:
            return out
        first += 500


def dir_id(account: dict) -> str:
    """The account's external id (dir_id)."""
    a = account.get("attributes") or {}
    return ((a.get(ATTR) or [""])[0] or "").strip()


def split_twins(members: dict[str, dict]) -> tuple[dict[str, dict], dict[str, list[dict]]]:
    """({dir_id: account}, {dir_id: [accounts]}): the second are ids two or more accounts have (a mistake made by hand, or
    a link made twice), which nothing acts on: whichever account it picked could be the wrong person."""
    by: dict[str, list[dict]] = {}
    for u in members.values():
        if o := dir_id(u):
            by.setdefault(o, []).append(u)
    return ({o: us[0] for o, us in by.items() if len(us) == 1},
            {o: sorted(us, key=lambda u: u.get("username") or "") for o, us in by.items() if len(us) > 1})


async def accounts(twins: dict | None = None) -> dict[str, dict]:
    """{dir_id: account} of every account that came from the directory. An id on more than one account is left out (and
    put in twins, when given): the engine reports it and changes none of them."""
    one, two = split_twins(await group_members(GROUP))
    if twins is not None:
        twins.update(two)
    return one


async def revoke(sub: str):
    """Everything that keeps someone in without a new sign-in, ended: Studio's sessions and personal access tokens, and
    Keycloak's sessions (its logout also makes every refresh token issued before it invalid: the other apps' and the
    admin pages' proxy, which checks every minute) and offline tokens (revoking each app's consent ends them). The access
    tokens already out (a notebook's lives up to two hours) are refused at Studio's bearer API from now on."""
    from ..auth import end_bearer_tokens
    end_bearer_tokens(sub)                   # (first: it holds even when Keycloak's sign-out below fails)
    db.x("delete from sessions where sub=?", sub)
    db.x("delete from tokens where sub=?", sub)
    from .. import reports                   # (reports: roles away now; a disabled account inactive, see set_enabled)
    await reports.sign_out(sub)
    r = await call("POST", f"/users/{sub}/logout")
    if r.status_code >= 300:
        raise ApiError(f"Keycloak didn't sign them out: {r.status_code}")
    c = await call("GET", f"/users/{sub}/consents")
    for x in (c.json() if c.status_code == 200 else []):
        if x.get("clientId"):
            await call("DELETE", f"/users/{sub}/consents/{x['clientId']}")


async def set_enabled(sub: str, enabled: bool):
    """As people.set_enabled (an admin's Disable): signed out of Studio and Keycloak, personal access tokens and offline
    tokens revoked (revoke)."""
    from .. import people
    r = await call("PUT", f"/users/{sub}", json={"enabled": enabled})
    if r.status_code >= 300:
        raise ApiError(f"Couldn't {'enable' if enabled else 'disable'} the account: {r.status_code}")
    people._changed()
    from .. import reports
    await (reports.enabled_again(sub) if enabled else reports.sign_out(sub, disabled=True))
    if not enabled:
        try:
            await revoke(sub)
        except ApiError as e:                # (disabled all the same: Keycloak renews nothing for a disabled account)
            log.warning("directory: sign-out after disabling %s: %s", sub, e)


async def set_kind(sub: str, kind: str):
    new, old = await group_id("poldrix-creators" if kind == "creator" else "poldrix-guests"), \
        await group_id("poldrix-guests" if kind == "creator" else "poldrix-creators")
    r = await call("PUT", f"/users/{sub}/groups/{new}")
    if r.status_code >= 300:
        raise ApiError(f"Couldn't change the account kind: {r.status_code}")
    await call("DELETE", f"/users/{sub}/groups/{old}")


async def signout(sub: str):
    """Out of Studio and Keycloak everywhere, for a role given (their next sign-in brings it). Personal access tokens stay:
    the role isn't in them until that sign-in, and nothing is taken away. A role taken away: revoke."""
    db.x("delete from sessions where sub=?", sub)
    r = await call("POST", f"/users/{sub}/logout")
    if r.status_code >= 300:
        raise ApiError(f"Keycloak didn't sign them out: {r.status_code}")


async def make(p: dict, creator: bool) -> tuple[str, str]:
    """An account for a person the directory pushed: no password (they sign in through the directory), the external id,
    and its link to the directory's sign-in (Keycloak's identity provider), by that id: their first sign-in is them.
    ("made", sub) or ("clash", why) when an account with that username or address exists and isn't theirs."""
    from . import reserved_username
    if reserved_username(p["username"]):           # (a pushed name: never one of the platform's own accounts)
        return "clash", (f"The username {p['username']} starts with a name the platform keeps for its own accounts "
                         "(poldrix-, service-account-): give the person another one in the directory.")
    # (only for people without an account in poldrix-directory: the engine asks; Studio's account may not search all
    # accounts, and an account with their id outside that group answers as a clash below, by its username)
    body = {"username": p["username"], "email": p["email"] or None, "firstName": p["given"] or None,
            "lastName": p["family"] or None, "enabled": True, "emailVerified": False,
            "attributes": {ATTR: [p["ext_id"]], "sign_in": ["directory"]},
            "groups": [GROUP, "poldrix-creators" if creator else "poldrix-guests"]}
    r = await call("POST", "/users", json={k: v for k, v in body.items() if v is not None})
    if r.status_code == 409:
        return "clash", (f"An account with the username {p['username']} or the address {p['email']} is on the platform "
                         "already and isn't linked to the directory: link it (link_directory_accounts) or rename one of them.")
    if r.status_code >= 300:
        raise ApiError(f"Couldn't make the account of {p['username']}: {r.status_code} {r.text[:200]}")
    sub = r.headers["Location"].rsplit("/", 1)[1]
    try:
        await link_sign_in(sub, p["ext_id"], p["username"])
    except ApiError as e:                    # (the account is there: every round tries its link again, ensure_link)
        log.warning("directory: %s", e)
    return "made", sub


async def linked_to(sub: str) -> str | None:
    """The directory id the account's sign-in link goes to ("" when it has none; None when Keycloak can't say)."""
    r = await call("GET", f"/users/{sub}/federated-identity")
    if r.status_code != 200:
        return None
    return next((x.get("userId") or "" for x in r.json() if x.get("identityProvider") == IDP), "")


async def link_sign_in(sub: str, ext_id: str, username: str):
    """The account's link to the directory's sign-in: Keycloak finds it by the provider's subject (= the external id).
    Keycloak's "exists already" is fine only when the link there is this account's, to this id: one the provider's subject
    has with another account is a failure (two accounts for one person)."""
    if not IDP:
        return
    r = await call("POST", f"/users/{sub}/federated-identity/{IDP}",
                   json={"identityProvider": IDP, "userId": ext_id, "userName": username})
    if r.status_code == 409 and await linked_to(sub) == ext_id:
        return
    if r.status_code == 409:
        raise ApiError(f"{username}'s directory sign-in is linked to another account already (or this account to another "
                       "directory id): unlink the wrong one in Keycloak's console (Users, Identity provider links).")
    if r.status_code >= 300:
        raise ApiError(f"Couldn't link {username}'s account to the directory's sign-in: {r.status_code} {r.text[:200]}")


async def ensure_link(sub: str, ext_id: str, username: str) -> str | None:
    """"" when the account's sign-in link is confirmed there (or made now), None when Keycloak can't say (nothing is
    known: asked again next round, never taken as fine), else why not (a clash to show)."""
    have = await linked_to(sub)
    if have is None:
        return None
    if have == ext_id:
        return ""
    if have:
        return (f"{username}'s account is linked to another directory sign-in ({have}): unlink it in Keycloak's console "
                "(Users, Identity provider links), the next round links it to the right one.")
    try:
        await link_sign_in(sub, ext_id, username)
    except ApiError as e:
        return str(e)
    return ""


async def update(sub: str, account: dict, p: dict) -> bool:
    """Name and address follow the directory (the username stays as made: notebook servers go by it). An address the
    directory sent is never marked verified: it proves nothing to Keycloak (no password is ever set by mail for it)."""
    want = {"email": p["email"] or account.get("email"), "firstName": p["given"] or account.get("firstName"),
            "lastName": p["family"] or account.get("lastName")}
    if all((account.get(k) or "") == (v or "") for k, v in want.items()):
        return False
    if (want["email"] or "") != (account.get("email") or ""):
        want["emailVerified"] = False
    r = await call("PUT", f"/users/{sub}", json=want)
    return r.status_code < 300
