"""Personal access tokens: how agents and scripts (the MCP server at /mcp) act as a person.

Creating one sends the browser through Keycloak once more, asking for an *offline* refresh
token (it survives the SSO session; Keycloak drops it after 30 days without use). Studio keeps
it encrypted next to a hash of the token it shows the person, once:

    poldrix_pat_<id>_<secret>

A request with that bearer token is turned into a short-lived Keycloak access token for the
same person (refreshed as needed), so Lakekeeper, Trino/OPA, Superset and everything else decide
access exactly as they do for that person's browser session. Revoking deletes the row, so
nothing can use it any more; Keycloak is told when that can't end anything else (close).
"""
import hashlib
import hmac
import re
import secrets
import time

import httpx
from cryptography.fernet import InvalidToken

from . import crypto, config, db
from .auth import User, _claims

SCHEMA = """
create table if not exists tokens (
  id text primary key, hash text, sub text, username text, name text, label text,
  refresh_enc text, created_at real, last_used real, expires_at real, shown text);
create table if not exists ended_tokens (sub text primary key, refresh_enc text, at real);
"""
PREFIX = "poldrix_pat_"
TOKEN_RE = re.compile(r"^poldrix_pat_([a-z0-9]{10})_([A-Za-z0-9_-]{20,})$")
LIFETIMES = {"30": 30, "90": 90, "365": 365}
_cache: dict[str, tuple[str, float]] = {}       # token id -> (access token, expires at)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)



def _hash(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


def list_for(sub: str) -> list[dict]:
    return db.q("select id, label, created_at, last_used, expires_at from tokens where sub=? "
                "order by created_at desc", sub)


def create(tok: dict, label: str, days: int) -> str:
    """Store a new token for the person in `tok` (a Keycloak token response with an offline
    refresh token); returns the token id. The plaintext is kept until shown once."""
    claims = _claims(tok["access_token"])
    tid = "".join(secrets.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(10))
    secret = secrets.token_urlsafe(32)
    plain = f"{PREFIX}{tid}_{secret}"
    db.x("insert into tokens values (?,?,?,?,?,?,?,?,?,?,?)", tid, _hash(secret), claims["sub"],
         claims.get("preferred_username", claims["sub"]),
         claims.get("name") or claims.get("preferred_username", ""), label.strip()[:80] or "token",
         crypto.seal(tok["refresh_token"]), time.time(), None,
         time.time() + days * 86400, crypto.seal(plain))
    _cache[tid] = (tok["access_token"], time.time() + tok["expires_in"])
    return tid


def reveal_once(tid: str, sub: str) -> str | None:
    rows = db.q("select shown from tokens where id=? and sub=?", tid, sub)
    if not rows or not rows[0]["shown"]:
        return None
    db.x("update tokens set shown=null where id=?", tid)
    return crypto.unseal(rows[0]["shown"])


async def revoke(tid: str, sub: str):
    rows = db.q("select refresh_enc from tokens where id=? and sub=?", tid, sub)
    if not rows:
        return
    db.x("delete from tokens where id=?", tid)
    _cache.pop(tid, None)
    ended(sub, rows[0]["refresh_enc"])


IDLE = 30 * 86400                          # Keycloak drops what isn't used for this long by itself


def ended(sub: str, refresh_enc: str):
    """An offline token nobody uses any more (a revoked access token, a withdrawn permission)."""
    db.x("insert or replace into ended_tokens values (?,?,?)", sub, refresh_enc, time.time())


async def close():
    """Tell Keycloak about ended tokens. Revoking one there ends everything this person has through Studio (the
    sign-in, every other access token and permission), so only once there's none of that left."""
    now = time.time()
    db.x("delete from ended_tokens where at<?", now - IDLE)
    for e in db.q("select * from ended_tokens e where not exists (select 1 from sessions s where s.sub=e.sub and s.expires_at>?) "
                  "and not exists (select 1 from tokens t where t.sub=e.sub and t.expires_at>?) and not exists (select 1 from offline_grants g where g.sub=e.sub)",
                  now - IDLE, now):
        try:
            async with httpx.AsyncClient(timeout=15) as h:
                r = await h.post(f"{config.REALM}/revoke", data={"token": crypto.unseal(e["refresh_enc"]), "token_type_hint": "refresh_token",
                                                                 "client_id": config.CLIENT_ID, "client_secret": config.CLIENT_SECRET})
            if r.status_code >= 500:
                continue
        except InvalidToken:
            pass
        except httpx.HTTPError:
            continue
        db.x("delete from ended_tokens where sub=? and at=?", e["sub"], e["at"])


class Invalid(Exception):
    pass


async def user_for(token: str) -> User:
    """The person behind a personal access token, with a current Keycloak access token."""
    m = TOKEN_RE.match(token)
    if not m:
        raise Invalid("not a personal access token")
    tid, secret = m.groups()
    rows = db.q("select * from tokens where id=?", tid)
    if not rows or not hmac.compare_digest(rows[0]["hash"], _hash(secret)):
        raise Invalid("unknown or revoked token")
    t = rows[0]
    if t["expires_at"] < time.time():
        raise Invalid("token expired: create a new one in Studio (Access tokens)")
    access, exp = _cache.get(tid, ("", 0))
    if exp < time.time() + 60:
        import asyncio
        async with _locks.setdefault(tid, asyncio.Lock()):    # parallel MCP calls: one refresh
            access, exp = await _refreshed(tid)
    if not t["last_used"] or t["last_used"] < time.time() - 300:
        db.x("update tokens set last_used=? where id=?", time.time(), tid)
    return User(sid="", sub=t["sub"], username=t["username"], name=t["name"], token=access, pat=tid)


_locks: dict = {}


async def renewed(tid: str, refused: str) -> str:
    """A new access token for a personal access token whose current one a service refused (it ran out during a long call)."""
    import asyncio
    async with _locks.setdefault(tid, asyncio.Lock()):
        access, _ = _cache.get(tid, ("", 0))
        if access == refused:                      # (else another call renewed it already)
            _cache.pop(tid, None)
        if not db.q("select 1 from tokens where id=?", tid):
            raise Invalid("unknown or revoked token")
        return (await _refreshed(tid))[0]


async def _refreshed(tid) -> tuple[str, float]:
    access, exp = _cache.get(tid, ("", 0))
    if exp >= time.time() + 60:                     # another call refreshed it meanwhile
        return access, exp
    t = db.q("select * from tokens where id=?", tid)[0]
    refresh = crypto.unseal(t["refresh_enc"])
    async with httpx.AsyncClient(timeout=15) as h:
        r = await h.post(f"{config.REALM}/token", data={
            "grant_type": "refresh_token", "refresh_token": refresh,
            "client_id": config.CLIENT_ID, "client_secret": config.CLIENT_SECRET})
    if r.status_code != 200:
        raise Invalid("Keycloak no longer accepts this token (unused for 30 days, or the "
                      "account changed): create a new one in Studio")
    tok = r.json()
    access, exp = tok["access_token"], time.time() + tok["expires_in"]
    _cache[tid] = (access, exp)
    if tok.get("refresh_token") and tok["refresh_token"] != refresh:
        db.x("update tokens set refresh_enc=? where id=?",
             crypto.seal(tok["refresh_token"]), tid)
    return access, exp
