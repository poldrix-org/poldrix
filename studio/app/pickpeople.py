"""Whom a person picker suggests (static/people-pick.js).

The platform is single-tenant: everybody signed in may see who else is on it (names and e-mail addresses only), so fields that
name a person (owner, steward, members, recipients…) pick from a list instead of asking for an exact address.

everyone(): the platform's people: every person who signed in once (Lakekeeper knows them), and the guests and creators who were
invited but haven't signed in yet (marked invited). Never service accounts (workspace identities and the like), the automated
test accounts (group poldrix-test, testtraces.py), disabled accounts, deleted accounts (Lakekeeper keeps whoever signed in once;
when Keycloak's guests, creators and admins could be read, who is in none of them is gone) or addresses at the reserved test
domains (.invalid, .test, .example, .localhost: nobody real has one, and no mail reaches it). Each {"value": e-mail address, "label": name}, plus
"invited": true for who hasn't signed in yet.

suggest(user, pid): a workspace's members only, for the fields the server holds to them (e-mail recipients: mailer.check)."""
import asyncio
import time

from . import db, services as svc
from .services import ApiError, Forbidden

TTL = 300
EVERYONE_TTL = 60
MAX_WORKSPACES = 40          # (whose people a field without a workspace suggests: at most so many of the person's workspaces)
_cache: dict = {}


def _people(members: list[dict]) -> list[dict]:
    out = {}
    for m in members:
        email = (m.get("email") or "").strip()
        if not email or "@" not in email:                 # (service accounts, the workspace identity: no address)
            continue
        out[email.lower()] = {"value": email, "label": m.get("name") or email}
    return sorted(out.values(), key=lambda p: p["label"].lower())


async def _members(user, pid: str) -> list[dict]:
    key = ("ws", pid)
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < TTL:
        return hit[1]
    got = _people(await svc.members(user, pid))
    _cache[key] = (time.time(), got)
    return got


async def suggest(user, pid: str | None = None) -> list[dict]:
    """With a workspace: its members (it must be one of the person's). Without: everyone()."""
    if not pid:
        return await everyone()
    if pid not in {w["project-id"] for w in await svc.my_workspaces(user)}:
        raise Forbidden("Workspace not found, or you don't have access to it.")
    return await _members(user, pid)


def _test_subs() -> set[str]:
    try:
        return {r["sub"] for r in db.q("select sub from test_people")}
    except Exception:                                     # noqa: BLE001 — (no such table yet: nobody)
        return set()


RESERVED_TLDS = ("invalid", "test", "example", "localhost")   # (RFC 2606 / 6761: test addresses, never a person's)


def _reserved(email: str) -> bool:
    return email.lower().rsplit("@", 1)[-1].rstrip(".").rsplit(".", 1)[-1] in RESERVED_TLDS


async def _accounts() -> list[dict] | None:
    """Guests and creators as Keycloak has them (whether they're enabled, their username); None when it can't be read."""
    from . import people
    try:
        return await people.people()
    except Exception:                                     # noqa: BLE001 — (the list then goes without what only Keycloak knows)
        return None


async def _admins() -> dict[str, bool] | None:
    """The platform admins (account id -> enabled): studio-kc may read the admins' group (never change it), so a disabled
    admin isn't offered and an admin isn't taken for a deleted account. None when it can't be read."""
    from . import people
    try:
        gid = await people._group_id("poldrix-admins")
        r = await people._kc("GET", f"/groups/{gid}/members", params={"max": 2000, "briefRepresentation": "false"})
        if r.status_code != 200:
            return None
        return {u["id"]: u.get("enabled", True) for u in r.json()}
    except Exception:                                     # noqa: BLE001 — (then the list goes as Lakekeeper has it)
        return None


async def everyone() -> list[dict]:
    """The platform's people for any signed-in person to pick from (see the module's text)."""
    hit = _cache.get(("everyone",))
    if hit and time.time() - hit[0] < EVERYONE_TTL:
        return hit[1]
    from . import testtraces
    got_accounts, admins = await _accounts(), await _admins()
    accounts = got_accounts or []
    by_sub = {a["sub"]: a for a in accounts}
    off = {a["sub"] for a in accounts if not a.get("enabled", True)} | {s for s, on in (admins or {}).items() if not on}
    tests = _test_subs() | {a["sub"] for a in accounts if a.get("username") in testtraces.NAMES}
    # who Keycloak has (both lists read): a Lakekeeper user outside them was deleted. Unknown: everyone Lakekeeper has
    exists = set(by_sub) | set(admins) if got_accounts is not None and admins is not None else None
    out: dict[str, dict] = {}

    def add(sub: str, email: str, name: str, invited: bool = False):
        email = (email or "").strip()
        if not email or "@" not in email or sub in off or sub in tests or email.lower() in out or _reserved(email):
            return
        if (name or "").startswith("service-account-") or (by_sub.get(sub, {}).get("username") or "").startswith("service-account-"):
            return
        out[email.lower()] = {"value": email.lower(), "label": (name or "").strip() or email.lower(), **({"sub": sub} if sub else {}),
                              **({"invited": True} if invited else {})}

    for u in await svc.known_users(await svc._ops()):          # (people only: service accounts are left out there already)
        sub = str(u.get("id") or "").removeprefix("oidc~")
        if exists is None or sub in exists:
            add(sub, u.get("email") or "", u.get("name") or "")
    signed_in = set(out)
    for a in accounts:                                         # (invited, not signed in yet: Lakekeeper doesn't know them)
        if a["email"].lower() not in signed_in:
            add(a["sub"], a["email"], a["name"] if a.get("name") != a.get("username") else "", invited=True)
    try:
        open_invites = db.q("select email, sub from invites where accepted_at is null")
    except Exception:                                          # noqa: BLE001 — (no invitations kept yet)
        open_invites = []
    for r in open_invites:
        add(r["sub"] or "", r["email"], "", invited=True)
    got = sorted(out.values(), key=lambda p: p["label"].lower())
    _cache[("everyone",)] = (time.time(), got)
    return got


def forget(pid: str | None = None):
    """Membership or the platform's people changed: suggest anew."""
    if pid:
        _cache.pop(("ws", pid), None)
    _cache.pop(("everyone",), None)
