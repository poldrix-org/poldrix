"""The test directory (docs/directory.md, "The test directory"): people, groups and roles defined on a page or
through an API, an OpenID Connect sign-in (a password form) that Keycloak brokers as the `directory` provider, and every
change pushed to Studio by SCIM at once, as a customer's directory would. Internal: tests, films, staging's personas,
proofs of concept. It refuses to start unless the installation is a test site (POLDRIX_TEST_SITE=1).

  POLDRIX_TEST_SITE=1              a test installation (./poldrix setup --test-site); else it doesn't start
  DOMAIN                           the platform's; the sign-in comes back only to https://auth.<domain>
  DIRECTORY_SIM_ISSUER             its own address, as browsers reach it (default https://directory.<domain>)
  DIRECTORY_OIDC_CLIENT_ID/SECRET  Keycloak's client at this directory (the same .env keys init.sh gives Keycloak)
  DIRECTORY_SIM_ADMIN_TOKEN        bearer token of /api (tests, films, scripts)
  DIRECTORY_SIM_SCIM_TOKEN         its token at Studio's SCIM endpoint (Studio accepts it with DIRECTORY_SOURCE=sim)
  DIRECTORY_SIM_SCIM_URL           Studio's SCIM endpoint (default http://studio:8000/scim/v2)
  DIRECTORY_SIM_DB                 its state (default /data/directory.db: a volume of its own)

Identity: a person's id here (a UUID that never changes) is their OIDC subject and their SCIM externalId, so Poldrix
finds their account by it (dir_id), never by name or address. Roles (admin, creator) given to a person or a group reach
Poldrix as the SCIM user's roles (Poldrix.Admin, Poldrix.Creator) and as the ID token's `roles` claim. Groups reach it
with their people (nested groups resolved: who's in them through another group too).

Page /admin (Traefik lets platform admins only through, signed in at Keycloak: nobody signs in to the directory through
the directory) and API /api (bearer DIRECTORY_SIM_ADMIN_TOKEN), the same operations:
  GET /api/people | POST /api/people {username, email, given, family, password?, enabled?, admin?, creator?, groups?}
  PATCH /api/people/{id or username} {email, given, family, password, enabled, admin, creator} | DELETE it
  GET /api/groups | POST /api/groups {name, members?: [usernames or group names], admin?, creator?}
  PATCH /api/groups/{id or name} {name, add: [...], remove: [...], admin, creator} | PUT .../members [...] | DELETE it
  GET /api/roles | PUT /api/roles {principal: username or group name, role: admin|creator, on: true|false}
  POST /api/import {people: [...], groups: [...]} (the export of `python -m app.directory.link export`; passwords made
       for new people, answered once) | POST /api/resync (everything pushed again) | GET /api/status
A password made here is answered once (the API's answer, the page's notice) and kept hashed (PBKDF2).
"""
import base64
import contextlib
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import sqlite3
import sys
import threading
import time
import urllib.parse
import uuid

TEST_SITE_TEXT = ("The test directory runs only on a test installation (POLDRIX_TEST_SITE=1, ./poldrix setup --test-site): "
                  "it lets whoever holds its admin token decide who signs in. Connect your own directory instead (SCIM).")


def refuse_unless_test_site(env=os.environ):
    """Never on a real installation: exits with what to do instead."""
    if env.get("POLDRIX_TEST_SITE", "") != "1":
        raise SystemExit(TEST_SITE_TEXT)


refuse_unless_test_site()

import httpx  # noqa: E402
import jwt  # noqa: E402
from cryptography.hazmat.primitives import serialization  # noqa: E402
from cryptography.hazmat.primitives.asymmetric import rsa  # noqa: E402
from fastapi import FastAPI, HTTPException, Request  # noqa: E402
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse  # noqa: E402
from starlette.concurrency import run_in_threadpool  # noqa: E402

DOMAIN = os.environ.get("DOMAIN", "data.example.com")
ISSUER = (os.environ.get("DIRECTORY_SIM_ISSUER") or f"https://directory.{DOMAIN}").rstrip("/")
CLIENT_ID = os.environ.get("DIRECTORY_OIDC_CLIENT_ID", "poldrix")
CLIENT_SECRET = os.environ.get("DIRECTORY_OIDC_CLIENT_SECRET", "")
REDIRECTS = [f"https://auth.{DOMAIN}/realms/poldrix/broker/directory/endpoint"]
LOGOUT_TO = (f"https://auth.{DOMAIN}/", f"https://{DOMAIN}/")
ADMIN_TOKEN = os.environ.get("DIRECTORY_SIM_ADMIN_TOKEN", "")
SCIM_URL = os.environ.get("DIRECTORY_SIM_SCIM_URL", "http://studio:8000/scim/v2").rstrip("/")
SCIM_TOKEN = os.environ.get("DIRECTORY_SIM_SCIM_TOKEN", "")
DB = os.environ.get("DIRECTORY_SIM_DB", "/data/directory.db")
ROLE_CLAIMS = {"admin": "Poldrix.Admin", "creator": "Poldrix.Creator"}
USER = "urn:ietf:params:scim:schemas:core:2.0:User"
GROUP = "urn:ietf:params:scim:schemas:core:2.0:Group"
TOKEN_TTL = 300
SIGNIN_DAYS = 7           # (a sign-in is remembered this long in the browser, like Entra's or Okta's "stay signed in")
SIGNIN_COOKIE = "directory_signin"
ISSUER_ORIGIN = "/".join(ISSUER.split("/")[:3])

@contextlib.asynccontextmanager
async def lifespan(_app):
    init()
    threading.Thread(target=_first_push, daemon=True).start()
    yield


app = FastAPI(title="Test directory", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
_lock = threading.RLock()
CODES: dict[str, dict] = {}            # (sign-in codes: two minutes each, at most CAP)
FAILS: dict[str, list[float]] = {}     # (wrong passwords by username: ten minutes, at most CAP usernames)
NOTES: dict[str, dict] = {}            # (the admin page's one-time notes, a password among them: shown once, then gone)
CAP = 5000
STATUS = {"last_push": None, "last_ok": None, "error": "", "pushed": 0}
CLIENT = None           # (Studio's SCIM endpoint, as base_url of an httpx client; the tests put Studio's own router here)


# ── state ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
def conn() -> sqlite3.Connection:
    c = sqlite3.connect(DB, timeout=30, isolation_level=None, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c


def init():
    os.makedirs(os.path.dirname(DB) or ".", exist_ok=True)
    with conn() as c:
        c.executescript("""
            create table if not exists people (id text primary key, username text unique collate nocase, email text,
              given text, family text, password text, enabled integer default 1, at real);
            create table if not exists groups (id text primary key, name text unique collate nocase, at real);
            create table if not exists members (group_id text, member_id text, primary key (group_id, member_id));
            create table if not exists roles (principal_id text, role text, primary key (principal_id, role));
            create table if not exists pushed (id text primary key, kind text, scim_id text, digest text);
            create table if not exists settings (k text primary key, v text);
            create table if not exists signins (id text primary key, person_id text, at real, until real);""")
        if not c.execute("select 1 from settings where k='key'").fetchone():
            pem = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
            c.execute("insert into settings values ('key', ?)", (pem,))
            c.execute("insert into settings values ('kid', ?)", (secrets.token_hex(8),))
        # (the admin page's form tokens: their own random key, never derived from the signing key)
        c.execute("insert or ignore into settings values ('csrf', ?)", (secrets.token_hex(32),))


def _bounded(d: dict, keep_after: float, at=lambda v: v["at"]):
    """Old entries out; still over CAP: the oldest out (a flood of wrong usernames or unused codes can't fill memory)."""
    for k in [k for k, v in d.items() if at(v) < keep_after]:
        d.pop(k, None)
    if len(d) > CAP:
        for k in sorted(d, key=lambda k: at(d[k]))[:len(d) - CAP]:
            d.pop(k, None)


def _setting(k: str) -> str:
    with conn() as c:
        r = c.execute("select v from settings where k=?", (k,)).fetchone()
    return r["v"] if r else ""


def hash_password(pw: str) -> str:
    salt = secrets.token_bytes(16)
    return "pbkdf2$%s$%s" % (base64.b64encode(salt).decode(), base64.b64encode(hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, 200_000)).decode())


def check_password(pw: str, stored: str | None) -> bool:
    try:
        _, salt, want = (stored or "").split("$")
    except ValueError:
        return False
    got = hashlib.pbkdf2_hmac("sha256", pw.encode(), base64.b64decode(salt), 200_000)
    return hmac.compare_digest(base64.b64encode(got).decode(), want)


def new_password() -> str:
    return "-".join(secrets.token_urlsafe(4) for _ in range(4))


def _person(c, ref: str):
    return c.execute("select * from people where id=? or username=?", (ref, ref)).fetchone()


def _group(c, ref: str):
    return c.execute("select * from groups where id=? or name=?", (ref, ref)).fetchone()


def _principal(c, ref: str):
    return _person(c, ref) or _group(c, ref)


def transitive(c, gid: str, seen=None) -> set[str]:
    """The people in a group, through its groups too (a loop counts once)."""
    seen = seen if seen is not None else set()
    if gid in seen:
        return set()
    seen.add(gid)
    out = set()
    for (m,) in c.execute("select member_id from members where group_id=?", (gid,)).fetchall():
        out |= transitive(c, m, seen) if c.execute("select 1 from groups where id=?", (m,)).fetchone() else {m}
    return out


def roles_of(c, pid: str) -> set[str]:
    """A person's roles: their own and their groups' (nested ones too)."""
    out = {r["role"] for r in c.execute("select role from roles where principal_id=?", (pid,))}
    for g in c.execute("select g.id, r.role from groups g join roles r on r.principal_id = g.id").fetchall():
        if pid in transitive(c, g["id"]):
            out.add(g["role"])
    return out


def _person_out(c, p) -> dict:
    groups = [g["name"] for g in c.execute("select id, name from groups order by name").fetchall() if p["id"] in transitive(c, g["id"])]
    own = {r["role"] for r in c.execute("select role from roles where principal_id=?", (p["id"],))}
    return {"id": p["id"], "username": p["username"], "email": p["email"], "given": p["given"], "family": p["family"],
            "enabled": bool(p["enabled"]), "admin": "admin" in own, "creator": "creator" in own,
            "roles": sorted(roles_of(c, p["id"])), "groups": groups}


def _group_out(c, g) -> dict:
    ms = c.execute("select member_id from members where group_id=?", (g["id"],)).fetchall()
    names = []
    for (m,) in ms:
        x = c.execute("select username n from people where id=? union all select name n from groups where id=?", (m, m)).fetchone()
        if x:
            names.append(x["n"])
    own = {r["role"] for r in c.execute("select role from roles where principal_id=?", (g["id"],))}
    return {"id": g["id"], "name": g["name"], "members": sorted(names), "people": len(transitive(c, g["id"])),
            "admin": "admin" in own, "creator": "creator" in own}


# ── changes (the page and the API alike) ──────────────────────────────────────────────────────────────────────────────
class Refused(Exception):
    pass


def _set_role(c, pid: str, role: str, on):
    if on is None:
        return
    if role not in ROLE_CLAIMS:
        raise Refused(f"No role {role}: admin or creator.")
    if on:
        c.execute("insert or ignore into roles values (?,?)", (pid, role))
    else:
        c.execute("delete from roles where principal_id=? and role=?", (pid, role))


def add_person(c, d: dict) -> dict:
    u = (d.get("username") or "").strip()
    if not u or any(ch.isspace() for ch in u):
        raise Refused("A username is needed, without spaces.")
    if _person(c, u) or _group(c, u):
        raise Refused(f"{u} is taken already: pick another username.")
    pw = d.get("password") or new_password()
    pid = str(uuid.uuid4())
    c.execute("insert into people values (?,?,?,?,?,?,?,?)", (pid, u, (d.get("email") or "").strip().lower(), d.get("given") or "",
              d.get("family") or "", hash_password(pw), 0 if d.get("enabled") is False else 1, time.time()))
    for r in ROLE_CLAIMS:
        _set_role(c, pid, r, d.get(r))
    for g in d.get("groups") or []:
        gr = _group(c, g) or _group(c, add_group(c, {"name": g})["id"])
        c.execute("insert or ignore into members values (?,?)", (gr["id"], pid))
    out = _person_out(c, _person(c, pid))
    if not d.get("password"):
        out["password"] = pw                                  # (made here: answered this once)
    return out


def change_person(c, ref: str, d: dict) -> dict:
    p = _person(c, ref)
    if not p:
        raise Refused(f"No person {ref}.")
    u = (d.get("username") or "").strip()
    if u and u != p["username"]:
        if any(ch.isspace() for ch in u):
            raise Refused("A username can't have spaces.")
        other = _person(c, u) or _group(c, u)
        if other and other["id"] != p["id"]:
            raise Refused(f"{u} is taken already: pick another username.")
        c.execute("update people set username=? where id=?", (u, p["id"]))
    for k in ("email", "given", "family"):
        if k in d:
            c.execute(f"update people set {k}=? where id=?", ((d[k] or "").strip().lower() if k == "email" else d[k] or "", p["id"]))
    if "enabled" in d:
        c.execute("update people set enabled=? where id=?", (1 if d["enabled"] else 0, p["id"]))
        if not d["enabled"]:
            forget_signins(c, p["id"])
    if d.get("password"):
        c.execute("update people set password=? where id=?", (hash_password(d["password"]), p["id"]))
        forget_signins(c, p["id"])
    for r in ROLE_CLAIMS:
        _set_role(c, p["id"], r, d.get(r))
    return _person_out(c, _person(c, p["id"]))


def delete_person(c, ref: str):
    p = _person(c, ref)
    if not p:
        raise Refused(f"No person {ref}.")
    c.execute("delete from people where id=?", (p["id"],))
    c.execute("delete from members where member_id=?", (p["id"],))
    c.execute("delete from roles where principal_id=?", (p["id"],))
    forget_signins(c, p["id"])


def forget_signins(c, pid: str):
    c.execute("delete from signins where person_id=?", (pid,))


def _signin_key(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()     # (only the hash is kept: the database alone signs nobody in)


def remember_signin(pid: str) -> str:
    token, now = secrets.token_urlsafe(32), time.time()
    with conn() as c:
        c.execute("delete from signins where until < ?", (now,))
        c.execute("insert into signins values (?, ?, ?, ?)", (_signin_key(token), pid, now, now + SIGNIN_DAYS * 86400))
    return token


def remembered(token: str | None, max_age: str = ""):
    """The person this browser signed in as and when (the sign-in's time, for the ID token's auth_time), if that sign-in
    still holds (not expired, account enabled, not older than the client's max_age)."""
    if not token:
        return None
    with conn() as c:
        s_ = c.execute("select * from signins where id=?", (_signin_key(token),)).fetchone()
        if not s_ or s_["until"] < time.time():
            return None
        if max_age.isdigit() and time.time() - s_["at"] > int(max_age):
            return None
        p = _person(c, s_["person_id"])
        return (p, s_["at"]) if p and p["enabled"] else None


def add_group(c, d: dict) -> dict:
    n = (d.get("name") or "").strip()
    if not n:
        raise Refused("A group needs a name.")
    if _group(c, n) or _person(c, n):
        raise Refused(f"{n} is taken already: pick another name.")
    gid = str(uuid.uuid4())
    c.execute("insert into groups values (?,?,?)", (gid, n, time.time()))
    _members(c, gid, d.get("members") or [], add=True)
    for r in ROLE_CLAIMS:
        _set_role(c, gid, r, d.get(r))
    return _group_out(c, _group(c, gid))


def _members(c, gid: str, refs: list[str], add: bool):
    for ref in refs:
        m = _principal(c, ref)
        if not m:
            raise Refused(f"No person or group {ref}.")
        if m["id"] == gid:
            raise Refused("A group can't be in itself.")
        if add:
            c.execute("insert or ignore into members values (?,?)", (gid, m["id"]))
        else:
            c.execute("delete from members where group_id=? and member_id=?", (gid, m["id"]))


def change_group(c, ref: str, d: dict) -> dict:
    g = _group(c, ref)
    if not g:
        raise Refused(f"No group {ref}.")
    if d.get("name") and d["name"] != g["name"]:
        if _group(c, d["name"]) or _person(c, d["name"]):
            raise Refused(f"{d['name']} is taken already.")
        c.execute("update groups set name=? where id=?", (d["name"].strip(), g["id"]))
    if "members" in d:
        c.execute("delete from members where group_id=?", (g["id"],))
        _members(c, g["id"], d["members"] or [], add=True)
    _members(c, g["id"], d.get("add") or [], add=True)
    _members(c, g["id"], d.get("remove") or [], add=False)
    for r in ROLE_CLAIMS:
        _set_role(c, g["id"], r, d.get(r))
    return _group_out(c, _group(c, g["id"]))


def delete_group(c, ref: str):
    g = _group(c, ref)
    if not g:
        raise Refused(f"No group {ref}.")
    for q in ("delete from groups where id=?", "delete from members where group_id=? or member_id=?", "delete from roles where principal_id=?"):
        c.execute(q, (g["id"],) * q.count("?"))


def import_export(c, data: dict) -> dict:
    """Studio's export (python -m app.directory.link export): people (new ones get a password, answered once; who's here
    already keeps theirs, their details updated), then groups with their members, and roles."""
    made, updated = {}, []
    for p in data.get("people") or []:
        d = {"username": p.get("username"), "email": p.get("email"), "given": p.get("given") or "", "family": p.get("family") or "",
             "enabled": p.get("enabled", True), "admin": bool(p.get("admin")), "creator": bool(p.get("creator"))}
        if _person(c, d["username"] or ""):
            change_person(c, d["username"], {k: v for k, v in d.items() if k != "username"})
            updated.append(d["username"])
        else:
            made[d["username"]] = add_person(c, d)["password"]
    for g in data.get("groups") or []:
        if _group(c, g["name"]):
            change_group(c, g["name"], {"members": g.get("members") or []})
        else:
            add_group(c, {"name": g["name"], "members": g.get("members") or []})
    return {"passwords": made, "updated": updated}


# ── the push to Studio (SCIM) ─────────────────────────────────────────────────────────────────────────────────────────
def _scim():
    global CLIENT
    if CLIENT is None:
        CLIENT = httpx.Client(base_url=SCIM_URL, timeout=20)
    return CLIENT


def _call(method: str, path: str, body=None) -> httpx.Response:
    return _scim().request(method, path, json=body,
                           headers={"Authorization": f"Bearer {SCIM_TOKEN}", "Content-Type": "application/scim+json"})


def desired(c) -> tuple[dict, dict]:
    """What Studio should have: users and groups as SCIM resources, by our id."""
    users = {}
    for p in c.execute("select * from people order by username").fetchall():
        users[p["id"]] = {"schemas": [USER], "externalId": p["id"], "userName": p["username"], "active": bool(p["enabled"]),
                          "name": {"givenName": p["given"], "familyName": p["family"]},
                          "displayName": " ".join(x for x in (p["given"], p["family"]) if x) or p["username"],
                          "emails": [{"value": p["email"], "type": "work", "primary": True}] if p["email"] else [],
                          "roles": [{"value": ROLE_CLAIMS[r]} for r in sorted(roles_of(c, p["id"]))]}
    groups = {g["id"]: {"schemas": [GROUP], "externalId": g["id"], "displayName": g["name"], "_people": sorted(transitive(c, g["id"]))}
              for g in c.execute("select * from groups order by name").fetchall()}
    return users, groups


def _digest(res: dict) -> str:
    return hashlib.sha256(json.dumps(res, sort_keys=True).encode()).hexdigest()


def _find(kind: str, ext: str) -> str | None:
    r = _call("GET", f"/{kind}?" + urllib.parse.urlencode({"filter": f'externalId eq "{ext}"'}))
    r.raise_for_status()
    found = r.json().get("Resources") or []
    return found[0]["id"] if found else None


def _put_or_post(kind: str, ext: str, scim_id: str | None, res: dict) -> str:
    if scim_id:
        r = _call("PUT", f"/{kind}/{scim_id}", res)
        if r.status_code != 404:
            r.raise_for_status()
            return scim_id
    scim_id = _find(kind, ext)
    if scim_id:
        _call("PUT", f"/{kind}/{scim_id}", res).raise_for_status()
        return scim_id
    r = _call("POST", f"/{kind}", res)
    if r.status_code == 409:
        raise RuntimeError(f"Studio has another {kind[:-1].lower()} named {res.get('userName') or res.get('displayName')} already: "
                           f"{r.json().get('detail', '')}")
    r.raise_for_status()
    return r.json()["id"]


def push(everything: bool = False) -> dict:
    """Studio made to match: what changed since the last push (everything: all again, found by externalId). Returns
    {pushed, removed, error}; a failure leaves the rest for the next push (the next change, or Push everything again)."""
    with _lock:
        STATUS["last_push"] = time.time()
        n = removed = 0
        try:
            if not SCIM_TOKEN:
                raise RuntimeError("No SCIM token (DIRECTORY_SIM_SCIM_TOKEN in .env): nothing reaches Studio.")
            with conn() as c:
                users, groups = desired(c)
                done = {r["id"]: dict(r) for r in c.execute("select * from pushed")}
                ids = {}
                for kind, items in (("Users", users), ("Groups", groups)):
                    for lid, res in items.items():
                        if kind == "Groups":
                            res = {**{k: v for k, v in res.items() if k != "_people"},
                                   "members": [{"value": ids[m]} for m in res["_people"] if m in ids]}
                        d, was = _digest(res), done.get(lid)
                        if everything or not was or was["digest"] != d:
                            sid = _put_or_post(kind, lid, None if everything else (was or {}).get("scim_id"), res)
                            c.execute("insert or replace into pushed values (?,?,?,?)", (lid, kind, sid, d))
                            n += 1
                        else:
                            sid = was["scim_id"]
                        ids[lid] = sid
                for lid, was in done.items():
                    if lid not in users and lid not in groups:
                        r = _call("DELETE", f"/{was['kind']}/{was['scim_id']}")
                        if r.status_code not in (204, 404):
                            r.raise_for_status()
                        c.execute("delete from pushed where id=?", (lid,))
                        removed += 1
            STATUS.update(last_ok=time.time(), error="", pushed=n)
            return {"pushed": n, "removed": removed, "error": ""}
        except Exception as e:                    # (Studio away, refusing, or answering oddly: said, tried again later)
            resp = getattr(e, "response", None)
            detail = f"{resp.status_code} {resp.text[:300]}" if resp is not None else str(e) or type(e).__name__
            STATUS["error"] = f"Studio didn't take the push: {detail}"
            return {"pushed": n, "removed": removed, "error": STATUS["error"]}


def change(fn, *args) -> dict:   # (blocking: the handlers run it in a worker thread)
    """A change, then its push at once."""
    with _lock:
        with conn() as c:
            c.execute("begin immediate")      # (waits its turn: a sign-in writes outside this lock)
            try:
                out = fn(c, *args)
                c.execute("commit")
            except BaseException:
                c.execute("rollback")
                raise
        res = push()
    out = out if isinstance(out, dict) else {}
    return {**out, "push": res}


# ── OpenID Connect ────────────────────────────────────────────────────────────────────────────────────────────────────
def _key():
    return serialization.load_pem_private_key(_setting("key").encode(), None)


def _b64(n: int) -> str:
    return base64.urlsafe_b64encode(n.to_bytes((n.bit_length() + 7) // 8, "big")).rstrip(b"=").decode()


def sign(claims: dict) -> str:
    return jwt.encode(claims, _key(), algorithm="RS256", headers={"kid": _setting("kid")})


@app.get("/.well-known/openid-configuration")
def discovery():
    return {"issuer": ISSUER, "authorization_endpoint": f"{ISSUER}/authorize", "token_endpoint": f"{ISSUER}/token",
            "jwks_uri": f"{ISSUER}/jwks", "userinfo_endpoint": f"{ISSUER}/userinfo", "end_session_endpoint": f"{ISSUER}/logout",
            "response_types_supported": ["code"], "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"], "scopes_supported": ["openid", "profile", "email"],
            "token_endpoint_auth_methods_supported": ["client_secret_post", "client_secret_basic"],
            "code_challenge_methods_supported": ["S256"], "claims_supported": [
                "sub", "preferred_username", "email", "email_verified", "name", "given_name", "family_name", "roles"]}


@app.get("/jwks")
def jwks():
    pub = _key().public_key().public_numbers()
    return {"keys": [{"kty": "RSA", "use": "sig", "alg": "RS256", "kid": _setting("kid"), "n": _b64(pub.n), "e": _b64(pub.e)}]}


def _page(title: str, body: str, status: int = 200) -> HTMLResponse:
    return HTMLResponse(f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><title>{html.escape(title)} · Test directory</title>
<meta name="viewport" content="width=device-width, initial-scale=1"><style>
:root{{--ink:#1d1b26;--muted:#5f5b6e;--line:#e4e0ee;--card:#fff;--bg:#f6f4fb;--accent:#6929c4;--accent-bg:#efe7fc;--ok:#1a7f37;--ok-bg:#dafbe1;--bad:#b3261e;--bad-bg:#ffebe9}}
*{{box-sizing:border-box}} body{{font:15px/1.5 system-ui,sans-serif;margin:0;color:var(--ink);background:var(--bg)}}
main{{max-width:1100px;margin:0 auto;padding:0 20px 48px}}
.band{{background:#8a3ffc;color:#fff;padding:7px 20px;font-weight:600;letter-spacing:.01em}}
h1{{font-size:1.6rem;margin:.6em 0 .2em;display:flex;gap:.5em;align-items:center;flex-wrap:wrap}} h2{{font-size:1.05rem;margin:0 0 .6em}}
a{{color:var(--accent)}} .muted{{color:var(--muted)}} .who{{margin:.3em 0 0;font-size:.85rem}}
.top{{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;border-bottom:1px solid var(--line);padding-top:12px}}
.tabs{{display:flex;gap:4px}} .tabs a{{padding:8px 14px;border-radius:8px 8px 0 0;text-decoration:none;color:var(--ink);font-weight:600;border-bottom:3px solid transparent}}
.tabs a.on{{border-bottom-color:var(--accent);color:var(--accent)}} .count{{background:var(--line);border-radius:10px;padding:0 7px;font-size:.8rem;margin-left:4px}}
.sync{{display:flex;gap:10px;align-items:center;font-size:.85rem;padding-bottom:6px}} .bad{{color:var(--bad)}}
.bar{{display:flex;gap:12px;align-items:flex-start;margin:12px 0;flex-wrap:wrap}} .bar form[role=search]{{flex:1;min-width:240px}}
input,select,button,.btn{{font:inherit;padding:6px 10px;border:1px solid var(--line);border-radius:8px;background:#fff;color:var(--ink)}}
input[type=search]{{width:100%}} input:focus-visible,select:focus-visible,button:focus-visible,a:focus-visible,summary:focus-visible{{outline:2px solid var(--accent);outline-offset:2px}}
button,.btn{{cursor:pointer;text-decoration:none;display:inline-block;white-space:nowrap}} button:hover,.btn:hover{{border-color:var(--accent)}}
.primary{{background:var(--accent);color:#fff;border-color:var(--accent)}} .ghost{{background:transparent}}
.danger{{color:var(--bad);border-color:#f3c1bd}} button.danger{{background:var(--bad);color:#fff;border-color:var(--bad)}}
details.add{{position:relative}} details.add summary{{list-style:none}} details.add summary::-webkit-details-marker{{display:none}}
details.add[open] form{{position:absolute;right:0;z-index:2;width:340px;margin-top:6px;box-shadow:0 8px 24px rgba(30,20,60,.15)}}
.card{{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:16px 18px}} section.card.danger{{border-color:#f3c1bd;background:#fffafa;margin:12px 0}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(420px,1fr));gap:16px;margin-top:12px}}
.stack{{display:flex;flex-direction:column;gap:10px}} .stack label{{display:flex;flex-direction:column;gap:3px;font-weight:600;font-size:.9rem}}
.stack label.check{{flex-direction:row;align-items:center;gap:8px;font-weight:400}} .stack button{{align-self:flex-start}}
.row{{display:flex;gap:10px;align-items:flex-end;flex-wrap:wrap;margin-top:12px}} .row .grow{{flex:1;display:flex;flex-direction:column;gap:3px;font-weight:600;font-size:.9rem}}
table{{border-collapse:collapse;width:100%}} td,th{{padding:8px 10px;text-align:left;vertical-align:top;border-bottom:1px solid var(--line)}}
table.list{{background:var(--card);border:1px solid var(--line);border-radius:12px;overflow:hidden}} table.list th{{background:#faf9fd;font-size:.85rem;color:var(--muted)}}
table.list tr:hover td{{background:#fbf9ff}} table.plain td{{padding:7px 4px}} table.plain tr:last-child td{{border-bottom:0}}
td.n,th.n{{text-align:right}} td.act{{text-align:right;white-space:nowrap}}
.chip{{display:inline-block;background:#f0eef5;border-radius:12px;padding:1px 9px;margin:1px 3px 1px 0;font-size:.82rem}}
.chip.ok{{background:var(--ok-bg);color:var(--ok)}} .chip.off{{background:var(--bad-bg);color:var(--bad)}} .chip.role{{background:var(--accent-bg);color:var(--accent)}}
.note{{background:#fff8c5;padding:10px 14px;border-radius:8px}} .err{{background:var(--bad-bg);padding:10px 14px;border-radius:8px}}
.back{{display:inline-block;margin-top:14px;text-decoration:none}} form.inline{{display:inline}}
.home{{font-weight:700;font-size:1.35rem;color:var(--ink);text-decoration:none;padding:8px 0}}
.board{{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.15fr);gap:18px;margin-top:10px;transition:opacity .15s}} .board.busy{{opacity:.65;pointer-events:none}}
.pane{{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:14px 16px;min-height:300px}}
.pane-head{{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px}} .pane-head h2{{margin:0}}
.cards,.groups,.members{{list-style:none;margin:10px 0 0;padding:0}}
.pcard{{display:flex;gap:8px;align-items:flex-start;padding:6px 10px;border:1px solid var(--line);border-radius:10px;margin-bottom:6px;background:#fff;cursor:grab}}
.pcard:hover,.member:hover{{border-color:var(--accent)}} .pcard .who{{display:flex;flex-direction:column}} .tags{{display:flex;flex-wrap:wrap;gap:4px;align-items:center;margin-top:2px}}
.grip{{color:#b9b3c9;cursor:grab;user-select:none;letter-spacing:-2px;padding-top:2px}} .small{{font-size:.8rem}}
.dragging{{opacity:.4}} body.dragging-member #people-pane{{outline:2px dashed var(--bad);outline-offset:-4px}} body.dragging-member #people-pane .hint{{color:var(--bad)}}
.gbox{{border:1px solid var(--line);border-radius:10px;margin-bottom:8px;background:#fff;transition:border-color .1s,background .1s}}
body.dragging-person .gbox,body.dragging-member .gbox{{border-style:dashed}} .gbox.over{{border:2px solid var(--accent);background:var(--accent-bg)}} #people-pane.over{{background:var(--bad-bg)}}
.gbox summary{{display:flex;align-items:center;gap:8px;padding:10px 12px;cursor:pointer;list-style:none}} .gbox summary::-webkit-details-marker{{display:none}}
.gbox summary::before{{content:"▸";color:var(--muted);transition:transform .15s}} .gbox details[open] summary::before{{transform:rotate(90deg)}}
.gname{{font-weight:600}} .gbox .open{{margin-left:auto;font-size:.85rem}} .gbox .members{{margin:0;padding:0 12px 4px 30px}}
.member{{display:flex;align-items:center;gap:8px;padding:5px 8px;border:1px solid transparent;border-radius:8px;cursor:grab}} .member.sub{{cursor:default}}
.member form.inline{{margin-left:auto}} button.x{{border:0;background:transparent;color:var(--muted);padding:2px 6px}} button.x:hover{{color:var(--bad)}}
.member.empty{{cursor:default;font-style:italic}} .add-member{{padding:4px 12px 12px 30px;margin:0}} .add-member select{{flex:1}}
.note.live{{background:var(--ok-bg);color:var(--ok)}}
@media (max-width:820px){{.board{{grid-template-columns:1fr}}}}
@media (max-width:640px){{.grid{{grid-template-columns:1fr}} details.add[open] form{{position:static;width:auto}}}}
</style></head><body><div class="band">Test directory · for tests and demonstrations, not a real directory</div><main>{body}</main></body></html>""",
                        status_code=status)


def _redirect_ok(uri: str) -> bool:
    return uri in REDIRECTS


@app.get("/authorize", response_class=HTMLResponse)
def authorize(request: Request):
    q = dict(request.query_params)
    if q.get("client_id") != CLIENT_ID or not _redirect_ok(q.get("redirect_uri", "")):
        return _page("Sign-in refused", "<h1>Sign-in refused</h1><p>This sign-in didn't come from Poldrix (an unknown client or "
                     "return address). Start again from Poldrix's own page.</p>", 400)
    if q.get("response_type") != "code":
        return _page("Sign-in refused", "<h1>Sign-in refused</h1><p>Only the authorization code flow is offered.</p>", 400)
    prompt = (q.get("prompt") or "").split()
    if "login" not in prompt:
        held = remembered(request.cookies.get(SIGNIN_COOKIE), q.get("max_age", ""))
        if held:
            return _code_for(*held, q)
        if "none" in prompt:
            return _to_client(q, {"error": "login_required"})
    return _form(q)


def _form(q: dict, error: str = "") -> HTMLResponse:
    hidden = "".join(f'<input type="hidden" name="{html.escape(k)}" value="{html.escape(v)}">' for k, v in q.items()
                     if k not in ("username", "password"))
    err = f'<p class="err">{html.escape(error)}</p>' if error else ""
    return _page("Sign in", f"""<h1>Sign in</h1>{err}<form method="post" action="/authorize">{hidden}
<p><label>Username<br><input name="username" autocomplete="username" required value="{html.escape(q.get('username', ''))}"></label></p>
<p><label>Password<br><input name="password" type="password" autocomplete="current-password" required></label></p>
<p><button>Sign in</button></p></form><p class="muted">Then Poldrix asks for your second factor. This browser stays
signed in here for {SIGNIN_DAYS} days, or until you sign out of Poldrix.</p>""", 401 if error else 200)


def _too_many(username: str) -> bool:
    now = time.time()
    left = [t for t in FAILS.get(username, []) if now - t < 600]
    if left:
        FAILS[username] = left
    else:
        FAILS.pop(username, None)
    return len(left) >= 10


def _failed(username: str):
    FAILS.setdefault(username, []).append(time.time())
    _bounded(FAILS, time.time() - 600, at=lambda v: v[-1])


def _checked(username: str, password: str):
    with conn() as c:
        p = _person(c, username)
    return p if p and check_password(password, p["password"]) else None


@app.post("/authorize")
async def authorize_post(request: Request):
    f = {k: str(v) for k, v in (await request.form()).items()}
    if f.get("client_id") != CLIENT_ID or not _redirect_ok(f.get("redirect_uri", "")):
        return _page("Sign-in refused", "<h1>Sign-in refused</h1><p>Start again from Poldrix's own page.</p>", 400)
    user = (f.get("username") or "").strip().lower()
    if _too_many(user):
        return _form(f, "Too many wrong passwords for this username: wait ten minutes and try again.")
    p = await run_in_threadpool(_checked, user, f.get("password", ""))   # (PBKDF2: off the event loop)
    if not p:
        _failed(user)
        return _form(f, "That username and password don't match.")
    if not p["enabled"]:
        return _form(f, "This account is disabled in the test directory: an admin of the directory can enable it.")
    FAILS.pop(user, None)
    r = _code_for(p, time.time(), f)
    token = await run_in_threadpool(remember_signin, p["id"])
    r.set_cookie(SIGNIN_COOKIE, token, max_age=SIGNIN_DAYS * 86400, httponly=True, secure=ISSUER.startswith("https:"),
                 samesite="lax", path="/")
    return r


def _to_client(f: dict, params: dict) -> RedirectResponse:
    params = {**params, **({"state": f["state"]} if f.get("state") else {})}
    return RedirectResponse(f["redirect_uri"] + ("&" if "?" in f["redirect_uri"] else "?") + urllib.parse.urlencode(params), 302)


def _code_for(p, signed_in_at: float, f: dict) -> RedirectResponse:
    code = secrets.token_urlsafe(32)
    _bounded(CODES, time.time() - 120)
    CODES[code] = {"sub": p["id"], "redirect_uri": f["redirect_uri"], "nonce": f.get("nonce"), "at": time.time(),
                   "auth_time": int(signed_in_at),
                   "challenge": f.get("code_challenge"), "method": f.get("code_challenge_method", "plain")}
    return _to_client(f, {"code": code})


def _client_ok(request: Request, f: dict) -> bool:
    cid, sec = f.get("client_id"), f.get("client_secret")
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("basic "):
        try:
            cid, _, sec = base64.b64decode(auth[6:]).decode().partition(":")
            cid, sec = urllib.parse.unquote(cid), urllib.parse.unquote(sec)
        except ValueError:
            return False
    return bool(CLIENT_SECRET) and cid == CLIENT_ID and hmac.compare_digest(sec or "", CLIENT_SECRET)


def _err(code: str, text: str, status: int = 400):
    return JSONResponse({"error": code, "error_description": text}, status_code=status)


def claims_of(c, p) -> dict:
    return {"sub": p["id"], "preferred_username": p["username"], "email": p["email"], "email_verified": True,
            "given_name": p["given"], "family_name": p["family"],
            "name": " ".join(x for x in (p["given"], p["family"]) if x) or p["username"],
            "roles": [ROLE_CLAIMS[r] for r in sorted(roles_of(c, p["id"]))]}


@app.post("/token")
async def token(request: Request):
    f = {k: str(v) for k, v in (await request.form()).items()}
    if not _client_ok(request, f):
        return _err("invalid_client", "Unknown client or wrong secret.", 401)
    if f.get("grant_type") != "authorization_code":
        return _err("unsupported_grant_type", "Only authorization_code.")
    c_ = CODES.pop(f.get("code", ""), None)
    if not c_ or time.time() - c_["at"] > 120 or c_["redirect_uri"] != f.get("redirect_uri"):
        return _err("invalid_grant", "The code is unknown, used or expired.")
    if c_["challenge"]:
        v = f.get("code_verifier", "")
        got = base64.urlsafe_b64encode(hashlib.sha256(v.encode()).digest()).rstrip(b"=").decode() if c_["method"] == "S256" else v
        if not hmac.compare_digest(got, c_["challenge"]):
            return _err("invalid_grant", "The code verifier doesn't match.")
    with conn() as c:
        p = _person(c, c_["sub"])
        if not p or not p["enabled"]:
            return _err("invalid_grant", "The account is disabled or gone.")
        cl = claims_of(c, p)
    now = int(time.time())
    base = {"iss": ISSUER, "aud": CLIENT_ID, "iat": now, "nbf": now, "exp": now + TOKEN_TTL}
    # auth_time: when the person typed their password. Keycloak passes Studio's max_age on (the step-up before admin pages
    # and new tokens) and refuses an ID token without it: "User not re-authenticated by the target OpenID Provider".
    idt = sign({**base, **cl, "auth_time": c_["auth_time"], **({"nonce": c_["nonce"]} if c_["nonce"] else {})})
    at = sign({**base, "sub": p["id"], "scope": "openid profile email", "typ": "access"})
    return {"token_type": "Bearer", "expires_in": TOKEN_TTL, "access_token": at, "id_token": idt}


@app.get("/userinfo")
def userinfo(request: Request):
    auth = request.headers.get("authorization", "")
    try:
        claims = jwt.decode(auth[7:], _key().public_key(), algorithms=["RS256"], audience=CLIENT_ID, issuer=ISSUER)
    except jwt.PyJWTError:
        return JSONResponse({"error": "invalid_token"}, 401, headers={"WWW-Authenticate": "Bearer"})
    with conn() as c:
        p = _person(c, claims["sub"])
        if not p or not p["enabled"]:
            return JSONResponse({"error": "invalid_token"}, 401)
        return claims_of(c, p)


@app.get("/logout")
def logout(request: Request, post_logout_redirect_uri: str = "", state: str = ""):
    token = request.cookies.get(SIGNIN_COOKIE)
    if token:
        with conn() as c:
            c.execute("delete from signins where id=?", (_signin_key(token),))
    if post_logout_redirect_uri.startswith(LOGOUT_TO):
        if state:
            post_logout_redirect_uri += ("&" if "?" in post_logout_redirect_uri else "?") + urllib.parse.urlencode({"state": state})
        r = RedirectResponse(post_logout_redirect_uri, 302)
    else:
        r = _page("Signed out", "<h1>Signed out</h1>")
    r.delete_cookie(SIGNIN_COOKIE, path="/")
    return r


@app.get("/healthz")
def healthz():
    return {"ok": True}


@app.get("/", response_class=HTMLResponse)
def home():
    return _page("Test directory", f"""<h1>Test directory</h1><p>People sign in to Poldrix here, with a username and a
password, and Poldrix asks for their second factor next. Platform admins change people, groups and roles on
<a href="/admin">the admin page</a>; tests and films use the API.</p><p class="muted">Issuer {html.escape(ISSUER)}</p>""")


# ── the API ───────────────────────────────────────────────────────────────────────────────────────────────────────────
def _api(request: Request):
    auth = request.headers.get("authorization", "")
    if not ADMIN_TOKEN or not auth.lower().startswith("bearer ") or not hmac.compare_digest(auth[7:].strip(), ADMIN_TOKEN):
        raise HTTPException(401, "The test directory's admin token is needed (DIRECTORY_SIM_ADMIN_TOKEN in .env).")


async def _do(fn, *args):
    """A change and its push, in a worker thread: the push waits for Studio, sign-ins (/authorize, /token) don't wait for it."""
    try:
        return await run_in_threadpool(change, fn, *args)
    except Refused as e:
        raise HTTPException(400, str(e))


@app.get("/api/people")
def api_people(request: Request):
    _api(request)
    with conn() as c:
        return [_person_out(c, p) for p in c.execute("select * from people order by username").fetchall()]


@app.post("/api/people")
async def api_add_person(request: Request):
    _api(request)
    return await _do(add_person, await request.json())


@app.patch("/api/people/{ref}")
async def api_change_person(ref: str, request: Request):
    _api(request)
    return await _do(change_person, ref, await request.json())


@app.delete("/api/people/{ref}")
async def api_delete_person(ref: str, request: Request):
    _api(request)
    return await _do(delete_person, ref)


@app.get("/api/groups")
def api_groups(request: Request):
    _api(request)
    with conn() as c:
        return [_group_out(c, g) for g in c.execute("select * from groups order by name").fetchall()]


@app.post("/api/groups")
async def api_add_group(request: Request):
    _api(request)
    return await _do(add_group, await request.json())


@app.patch("/api/groups/{ref}")
async def api_change_group(ref: str, request: Request):
    _api(request)
    return await _do(change_group, ref, await request.json())


@app.put("/api/groups/{ref}/members")
async def api_group_members(ref: str, request: Request):
    _api(request)
    return await _do(change_group, ref, {"members": await request.json()})


@app.delete("/api/groups/{ref}")
async def api_delete_group(ref: str, request: Request):
    _api(request)
    return await _do(delete_group, ref)


@app.get("/api/roles")
def api_roles(request: Request):
    _api(request)
    with conn() as c:
        rows = c.execute("""select r.role, coalesce(p.username, g.name) principal, case when p.id is null then 'group' else 'person' end kind
                            from roles r left join people p on p.id = r.principal_id left join groups g on g.id = r.principal_id
                            order by 2, 1""").fetchall()
    return [dict(r) for r in rows]


def _role(c, d: dict):
    m = _principal(c, d.get("principal") or "")
    if not m:
        raise Refused(f"No person or group {d.get('principal')}.")
    _set_role(c, m["id"], d.get("role") or "", bool(d.get("on", True)))


@app.put("/api/roles")
async def api_set_role(request: Request):
    _api(request)
    return await _do(_role, await request.json())


@app.post("/api/import")
async def api_import(request: Request):
    _api(request)
    return await _do(import_export, await request.json())


@app.post("/api/resync")
def api_resync(request: Request):
    _api(request)
    return push(everything=True)


@app.get("/api/status")
def api_status(request: Request):
    _api(request)
    with conn() as c:
        n = {k: c.execute(f"select count(*) from {k}").fetchone()[0] for k in ("people", "groups", "pushed")}
    return {**STATUS, **n, "issuer": ISSUER, "scim": SCIM_URL}


# ── the admin page (Traefik: platform admins only, signed in at Keycloak; deploy/traefik-dynamic.yml) ──────────────────
def _admin(request: Request) -> str:
    who = request.headers.get("x-auth-request-user") or request.headers.get("x-auth-request-email") or ""
    if not who:
        raise HTTPException(403, "The admin page is for platform admins, through Poldrix's sign-in (directory.<domain>/admin).")
    return who


def _csrf(who: str) -> str:
    """The admin page's form token for this admin: keyed by a random secret of its own (settings 'csrf')."""
    return hmac.new(bytes.fromhex(_setting("csrf")), who.encode(), "sha256").hexdigest()


def _same_origin(request: Request) -> bool:
    """A form post from this page itself: the browser says so (Sec-Fetch-Site), or its Origin is ours. Neither said: no."""
    site = request.headers.get("sec-fetch-site")
    if site is not None and site != "same-origin":
        return False
    origin = request.headers.get("origin")
    if origin is not None and origin.rstrip("/") != ISSUER_ORIGIN:
        return False
    return site is not None or origin is not None


def _bool(v) -> bool | None:
    return None if v is None else v in ("1", "on", "true")


# ── the admin page: People and Groups tabs, a page for each person and group ─────────────────────────────────────────
_E = html.escape
_TO = re.compile(r"^/admin(/(people|groups)/[0-9a-f-]{36})?(\?tab=(people|groups))?$")


def _via(c, gid: str) -> dict[str, list[str]]:
    """{person id: how they're in this group}: "" when directly, else the groups in between ("Leads › Sales")."""
    out: dict[str, list[str]] = {}

    def walk(g, chain, seen):
        for (m,) in c.execute("select member_id from members where group_id=?", (g,)).fetchall():
            sub = c.execute("select id, name from groups where id=?", (m,)).fetchone()
            if sub:
                if sub["id"] not in seen:
                    walk(sub["id"], chain + [sub["name"]], seen | {sub["id"]})
            else:
                out.setdefault(m, []).append(" › ".join(chain))
    walk(gid, [], {gid})
    return out


def _how(paths: list[str]) -> str:
    return "Direct" if "" in paths else "through " + ", ".join(sorted(set(paths)))


def _chips(items, cls="") -> str:
    return "".join(f'<span class="chip {cls}">{_E(x)}</span>' for x in items) or '<span class="muted">none</span>'


def _shell(who: str, tab: str, body: str, note: str = "", err: str = "", title: str = "") -> HTMLResponse:
    st = STATUS
    sync = (f'<span class="bad">{_E(st["error"])}</span>' if st["error"] else
            f'Pushed to Poldrix {time.strftime("%H:%M:%S", time.localtime(st["last_ok"]))}' if st["last_ok"] else "Not pushed yet")
    return _page(title or "People and groups", f"""<header class="top"><a class="home" href="/admin">People and groups</a>
<div class="sync"><span class="muted" id="sync">{sync}</span><form method="post" action="/admin/resync">{_hid(who)}<button class="ghost">Push everything again</button></form></div></header>
<p class="muted who">Signed in as {_E(who)}. Every change reaches Poldrix at once (SCIM); Poldrix follows within a minute.</p>
<div id="flash">{f'<p class="note" role="status">{_E(note)}</p>' if note else ''}{f'<p class="err" role="alert">{_E(err)}</p>' if err else ''}</div>{body}""")


def _hid(who: str, to: str = "") -> str:
    return (f'<input type="hidden" name="csrf" value="{_csrf(who)}">'
            + (f'<input type="hidden" name="to" value="{_E(to)}">' if to else ""))


def _post(who, action, label, fields: dict | None = None, to="", cls="", extra=""):
    hidden = "".join(f'<input type="hidden" name="{k}" value="{_E(str(v))}">' for k, v in (fields or {}).items())
    return (f'<form class="inline" method="post" action="/admin/{action}">{_hid(who, to)}{hidden}{extra}'
            f'<button{f" class={cls!r}" if cls else ""}>{label}</button></form>')


def _name(p) -> str:
    return (f"{p['given'] or ''} {p['family'] or ''}").strip() or p["username"]


def _board(c, who: str, q: str = "") -> str:
    """The board: people on the left, groups on the right (each opens to its members). Drag a person onto a group to add
    them, a member onto another group to move them, or back to the people to take them out; buttons do the same."""
    people = c.execute("select * from people order by lower(coalesce(nullif(trim(given || ' ' || family), ''), username))").fetchall()
    groups = c.execute("select * from groups order by lower(name)").fetchall()
    direct = {}                                                             # (person id: the groups they're directly in)
    for r in c.execute("select group_id, member_id from members").fetchall():
        direct.setdefault(r["member_id"], set()).add(r["group_id"])
    ql = q.lower().strip()
    cards = []
    for p in people:
        o = _person_out(c, p)
        find = " ".join(x or "" for x in (_name(p), p["username"], p["email"])).lower()
        hidden = " hidden" if ql and ql not in find else ""
        n = len(direct.get(p["id"], ()))
        cards.append(f"""<li class="pcard" draggable="true" data-person="{p['id']}" data-name="{_E(_name(p))}" data-find="{_E(find)}"{hidden}>
<span class="grip" aria-hidden="true">⋮⋮</span><span class="who"><span><a href="/admin/people/{p['id']}"><b>{_E(_name(p))}</b></a> <span class="muted">{_E(p['username'])}</span></span>
<span class="tags">{'' if p['enabled'] else '<span class="chip off">Disabled</span>'}{''.join(f'<span class="chip role">{r.title()}</span>' for r in o['roles'])}
<span class="muted small">{n} group{'s' if n != 1 else ''}</span></span></span></li>""")
    shown = sum(1 for x in cards if " hidden>" not in x.split("\n")[0])
    pane_people = f"""<section class="pane" id="people-pane" data-out="1" aria-labelledby="ph"><div class="pane-head"><h2 id="ph">People <span class="count">{len(people)}</span></h2>
<details class="add"><summary class="btn primary">Add a person</summary><form method="post" action="/admin/people/add" class="card stack">{_hid(who)}
<label>Username <input name="username" required pattern="\\S+" autocomplete="off"></label><label>Email <input name="email" type="email"></label>
<label>First name <input name="given"></label><label>Last name <input name="family"></label>
<label class="check"><input type="checkbox" name="creator" value="1"> Creator (may make workspaces)</label>
<p class="muted"><small>A password is made for them and shown once.</small></p><button class="primary">Add</button></form></details></div>
<form method="get" action="/admin" role="search"><input type="search" name="q" id="find" value="{_E(q)}" placeholder="Find a person: name, username or address" aria-label="Find a person"></form>
<ul class="cards" id="people">{''.join(cards)}</ul>{'' if people else '<p class="muted">No people yet.</p>'}
<p class="muted none"{'' if ql and not shown else ' hidden'}>Nobody matches “{_E(q)}”.</p>
<p class="muted hint"><small>Drag a person onto a group to add them. Drag a member out of a group, back here, to take them out.</small></p></section>"""
    boxes = []
    for g in groups:
        o = _group_out(c, g)
        rows = c.execute("""select p.id, coalesce(nullif(trim(p.given || ' ' || p.family), ''), p.username) n, 'person' k, p.enabled e
                              from members m join people p on p.id = m.member_id where m.group_id=?
                            union all select x.id, x.name, 'group', 1 from members m join groups x on x.id = m.member_id where m.group_id=?
                            order by 3 desc, 2""", (g["id"], g["id"])).fetchall()
        inside = {r["id"] for r in rows}
        mem = "".join(
            (f'<li class="member" draggable="true" data-person="{r["id"]}" data-from="{g["id"]}" data-name="{_E(r["n"])}"><span class="grip" aria-hidden="true">⋮⋮</span>'
             f'<a href="/admin/people/{r["id"]}">{_E(r["n"])}</a>{"" if r["e"] else " <span class=\"chip off\">Disabled</span>"}'
             + _post(who, "groups/remove", "✕", {"ref": g["id"], "member": r["id"]}, "/admin", "x", "")
             .replace("<button class='x'>", f'<button class="x" aria-label="Take {_E(r["n"])} out of {_E(g["name"])}" title="Take out">') + "</li>")
            if r["k"] == "person" else
            f'<li class="member sub"><span class="chip">Group</span> <a href="/admin/groups/{r["id"]}">{_E(r["n"])}</a></li>' for r in rows)
        opts = "".join(f'<option value="{p["id"]}">{_E(_name(p))}</option>' for p in people if p["id"] not in inside)
        add = (f"""<form method="post" action="/admin/groups/add" class="row add-member">{_hid(who, "/admin")}<input type="hidden" name="ref" value="{g['id']}">
<select name="member" aria-label="Add a person to {_E(g['name'])}">{opts}</select><button>Add</button></form>""" if opts else "")
        roles = "".join(f'<span class="chip role">{r.title()}s</span>' for r in ("admin", "creator") if o[r])
        boxes.append(f"""<li class="gbox" data-group="{g['id']}" data-name="{_E(g['name'])}"><details data-group="{g['id']}"><summary>
<span class="gname">{_E(g['name'])}</span> <span class="count" title="people in it, through its groups too">{o['people']}</span>{roles}
<a class="open" href="/admin/groups/{g['id']}" title="Open {_E(g['name'])}">Details</a></summary>
<ul class="members">{mem or '<li class="muted empty">Drop people here.</li>'}</ul>{add}</details></li>""")
    pane_groups = f"""<section class="pane" id="groups-pane" aria-labelledby="gh"><div class="pane-head"><h2 id="gh">Groups <span class="count">{len(groups)}</span></h2>
<details class="add"><summary class="btn primary">Add a group</summary><form method="post" action="/admin/groups/new" class="card stack">{_hid(who)}
<label>Name <input name="name" required autocomplete="off"></label><button class="primary">Add</button></form></details></div>
<ul class="groups" id="groups">{''.join(boxes)}</ul>{'' if groups else '<p class="muted">No groups yet.</p>'}</section>"""
    return f'<div class="board" id="board" data-csrf="{_csrf(who)}">{pane_people}{pane_groups}</div>'


_BOARD_JS = """<script>
(() => {
  const $ = (s, el = document) => el.querySelector(s), $$ = (s, el = document) => [...el.querySelectorAll(s)];
  const OPEN = "directory-open-groups";
  const openSet = () => new Set(JSON.parse(sessionStorage.getItem(OPEN) || "[]"));
  const restore = () => { const o = openSet(); $$("#groups details").forEach(d => { d.open = o.has(d.dataset.group); }); };
  document.addEventListener("toggle", e => {
    const d = e.target; if (!d.matches || !d.matches("#groups details")) return;
    const o = openSet(); d.open ? o.add(d.dataset.group) : o.delete(d.dataset.group);
    sessionStorage.setItem(OPEN, JSON.stringify([...o]));
  }, true);
  const flash = (text, bad) => { $("#flash").innerHTML = ""; const p = document.createElement("p");
    p.className = bad ? "err" : "note live"; p.setAttribute("role", bad ? "alert" : "status"); p.textContent = text; $("#flash").append(p); };
  async function live(data) {
    const board = $("#board"); if (!board) return;
    const fd = new FormData(); fd.append("csrf", board.dataset.csrf);
    for (const [k, v] of Object.entries(data)) fd.append(k, v);
    board.classList.add("busy");
    try {
      const r = await fetch("/admin/live", { method: "POST", body: fd, headers: { Accept: "application/json" }, credentials: "same-origin" });
      const j = await r.json().catch(() => ({ error: "The answer wasn't readable: open the page again." }));
      if (j.html) { board.outerHTML = j.html; restore(); filter(); }
      if (j.error) flash(j.error, true);
      else flash(`${j.what}: saved and pushed to Poldrix in ${j.ms} ms` + (j.push_error ? ` (push failed: ${j.push_error})` : ""), !!j.push_error);
      if (j.sync) $("#sync").textContent = j.sync;
    } finally { const b = $("#board"); if (b) b.classList.remove("busy"); }
  }
  // the buttons and menus without a page reload (they post normally without script)
  document.addEventListener("submit", e => {
    const f = e.target, a = f.getAttribute("action") || "";
    if (!f.closest("#groups") || !/^\\/admin\\/groups\\/(add|remove)$/.test(a)) return;
    e.preventDefault();
    const add = a.endsWith("/add");
    live({ action: add ? "add" : "remove", group: f.ref.value, member: f.member.value });
  });
  // dragging
  let drag = null, opener = null;
  document.addEventListener("dragstart", e => {
    const el = e.target.closest && e.target.closest("[data-person][draggable]"); if (!el) return;
    drag = { member: el.dataset.person, from: el.dataset.from || "", name: el.dataset.name };
    e.dataTransfer.effectAllowed = "move"; e.dataTransfer.setData("text/plain", drag.name);
    el.classList.add("dragging"); document.body.classList.add(drag.from ? "dragging-member" : "dragging-person");
  });
  document.addEventListener("dragend", e => {
    $$(".dragging, .over").forEach(x => x.classList.remove("dragging", "over"));
    document.body.classList.remove("dragging-member", "dragging-person"); drag = null; clearTimeout(opener);
  });
  const targetOf = el => el.closest && (el.closest(".gbox") || (drag && drag.from && el.closest("#people-pane")));
  document.addEventListener("dragover", e => {
    if (!drag) return; const t = targetOf(e.target); if (!t) return;
    e.preventDefault(); e.dataTransfer.dropEffect = "move";
  });
  document.addEventListener("dragenter", e => {
    if (!drag) return; const t = targetOf(e.target);
    $$(".over").forEach(x => x !== t && x.classList.remove("over"));
    if (!t) return; t.classList.add("over");
    clearTimeout(opener);
    const d = t.querySelector && t.querySelector("details");
    if (d && !d.open) opener = setTimeout(() => { d.open = true; }, 600);     // (hold over a closed group: it opens)
  });
  document.addEventListener("drop", e => {
    if (!drag) return; const t = targetOf(e.target); if (!t) return;
    e.preventDefault(); const d = drag; t.classList.remove("over");
    if (t.id === "people-pane") { if (d.from) live({ action: "remove", group: d.from, member: d.member }); return; }
    const g = t.dataset.group; if (g === d.from) return;
    live(d.from ? { action: "move", from: d.from, group: g, member: d.member } : { action: "add", group: g, member: d.member });
  });
  // finding people as you type
  function filter() {
    const box = $("#find"); if (!box) return; const q = box.value.trim().toLowerCase(); let n = 0;
    $$("#people .pcard").forEach(li => { const show = !q || li.dataset.find.includes(q); li.hidden = !show; n += show; });
    const none = $("#people-pane .none"); if (none) { none.hidden = !(q && !n); none.textContent = `Nobody matches “${box.value.trim()}”.`; }
  }
  document.addEventListener("input", e => { if (e.target.id === "find") filter(); });
  document.addEventListener("keydown", e => { if (e.target.id === "find" && e.key === "Enter") e.preventDefault(); });
  restore();
})();
</script>"""


@app.get("/admin", response_class=HTMLResponse)
def admin_page(request: Request, n: str = "", q: str = "", tab: str = ""):
    who = _admin(request)
    note, err = _note(who, n)
    with conn() as c:
        board = _board(c, who, q)
    return _shell(who, "", f"{board}{_BOARD_JS}", note, err)


def regroup(c, member: str, group: str, action: str, frm: str = "") -> dict:
    """A person into a group, out of one, or from one to another (one change, one push)."""
    p = _person(c, member)
    g = _group(c, group)
    if not p:
        raise Refused("No such person here any more: open the page again.")
    if not g:
        raise Refused("No such group here any more: open the page again.")
    if action == "add":
        _members(c, g["id"], [p["id"]], add=True)
        what = f"{_name(p)} added to {g['name']}"
    elif action == "remove":
        _members(c, g["id"], [p["id"]], add=False)
        what = f"{_name(p)} taken out of {g['name']}"
    elif action == "move":
        f = _group(c, frm)
        if not f:
            raise Refused("No such group here any more: open the page again.")
        _members(c, f["id"], [p["id"]], add=False)
        _members(c, g["id"], [p["id"]], add=True)
        what = f"{_name(p)} moved from {f['name']} to {g['name']}"
    else:
        raise Refused("Add, remove or move.")
    return {"what": what}


@app.post("/admin/live")
async def admin_live(request: Request):
    """The board's changes, answered with the board itself and how long saving and pushing to Poldrix took."""
    f = await _admin_form(request)
    t0 = time.perf_counter()
    try:
        r = await run_in_threadpool(change, regroup, f.get("member", ""), f.get("group", ""), f.get("action", ""), f.get("from", ""))
    except Refused as e:
        with conn() as c:
            return JSONResponse({"error": str(e), "html": _board(c, f["_who"])}, 400)
    ms = round((time.perf_counter() - t0) * 1000)
    with conn() as c:
        board = _board(c, f["_who"])
    st = STATUS
    sync = st["error"] or (f'Pushed to Poldrix {time.strftime("%H:%M:%S", time.localtime(st["last_ok"]))}' if st["last_ok"] else "")
    return JSONResponse({"what": r["what"], "ms": ms, "push_error": (r.get("push") or {}).get("error") or "", "html": board, "sync": sync})


def _confirm(who, kind, ref, name, to_back, what):
    return (f"""<section class="card danger" role="alertdialog" aria-labelledby="cf"><h2 id="cf">Delete {_E(name)}?</h2><p>{what}</p>
<div class="row">{_post(who, f"{kind}/delete", f"Delete {_E(name)}", {"ref": ref}, "/admin", "danger")}
<a class="btn" href="{to_back}">Keep {_E(name)}</a></div></section>""")


@app.get("/admin/people/{pid}", response_class=HTMLResponse)
def admin_person(pid: str, request: Request, n: str = "", confirm: str = ""):
    who = _admin(request)
    note, err = _note(who, n)
    with conn() as c:
        p = c.execute("select * from people where id=?", (pid,)).fetchone()
        if not p:
            raise HTTPException(404, "No such person here (deleted?): back to /admin.")
        me = f"/admin/people/{pid}"
        own = {r["role"] for r in c.execute("select role from roles where principal_id=?", (pid,))}
        groups = c.execute("select * from groups order by lower(name)").fetchall()
        ways = {g["id"]: _via(c, g["id"]).get(pid) for g in groups}
        given = {}                                                          # (role: the groups it comes through)
        for g in groups:
            if ways[g["id"]]:
                for (r,) in c.execute("select role from roles where principal_id=?", (g["id"],)).fetchall():
                    given.setdefault(r, []).append(g["name"])
    roles = []
    for r, label, what in (("admin", "Admin", "platform admin in Poldrix"), ("creator", "Creator", "may make workspaces")):
        via = given.get(r, [])
        state = ("own" if r in own else "") or ("group" if via else "")
        roles.append(f"""<tr><td><b>{label}</b><div class="muted"><small>{what}</small></div></td><td>{
            '<span class="chip ok">Yes</span>' if state else '<span class="chip">No</span>'}{
            f' <span class="muted">through {_E(", ".join(via))}</span>' if via else ''}</td><td class="act">{
            _post(who, "people/role", f"Remove {label.lower()}" if r in own else f"Make {label.lower()}", {"ref": pid, "role": r, "on": "0" if r in own else "1"}, me)
            }</td></tr>""")
    grows = []
    for g in groups:
        w = ways[g["id"]]
        if not w:
            continue
        leave = _post(who, "people/leave", "Remove", {"ref": pid, "group": g["id"]}, me) if "" in w else ""
        grows.append(f'<tr><td><a href="/admin/groups/{g["id"]}">{_E(g["name"])}</a></td><td>{_E(_how(w))}</td><td class="act">{leave}</td></tr>')
    join_opts = "".join(f'<option value="{g["id"]}">{_E(g["name"])}</option>' for g in groups if not (ways[g["id"]] and "" in ways[g["id"]]))
    join = (f"""<form class="row" method="post" action="/admin/people/join">{_hid(who, me)}<input type="hidden" name="ref" value="{pid}">
<label class="grow">Add to a group <select name="group">{join_opts}</select></label><button>Add</button></form>""" if join_opts else "")
    status = ('<span class="chip ok">Active</span>' if p["enabled"] else '<span class="chip off">Disabled</span>')
    body = f"""<a class="back" href="/admin">← People and groups</a><h1>{_E(_name(p))} {status}</h1>
<p class="muted">{_E(p['username'])}{' · ' + _E(p['email']) if p['email'] else ''}</p>
{_confirm(who, "people", pid, _name(p), me, "They can't sign in any more, and in Poldrix their account is disabled: what they made stays, and its owners get a hand-over to-do. This can't be undone here.") if confirm == "delete" else ""}
<div class="grid"><section class="card"><h2>Details</h2><form method="post" action="/admin/people/edit" class="stack">{_hid(who, me)}
<input type="hidden" name="ref" value="{pid}"><label>Username <input name="username" value="{_E(p['username'])}" required pattern="\\S+" autocomplete="off"></label>
<label>Email <input name="email" type="email" value="{_E(p['email'] or '')}"></label><label>First name <input name="given" value="{_E(p['given'] or '')}"></label>
<label>Last name <input name="family" value="{_E(p['family'] or '')}"></label><p class="muted"><small>Poldrix keeps the username it made at their
first sign-in; their name and address follow these.</small></p><button class="primary">Save</button></form></section>
<section class="card"><h2>Access</h2><table class="plain"><tr><td><b>Sign-in</b><div class="muted"><small>{'may sign in' if p['enabled'] else
'signed out of Poldrix; their tokens stop'}</small></div></td><td>{status}</td><td class="act">{_post(who, "people/enable", "Disable" if p["enabled"] else "Enable",
{"ref": pid, "on": "0" if p["enabled"] else "1"}, me)}</td></tr>{''.join(roles)}</table></section>
<section class="card"><h2>Groups ({len(grows)})</h2>{f'<table class="plain">{"".join(grows)}</table>' if grows else '<p class="muted">In no group.</p>'}{join}</section>
<section class="card"><h2>Password and removal</h2><p class="muted"><small>A new password is shown once; their old one stops working.</small></p>
<div class="row">{_post(who, "people/password", "New password", {"ref": pid}, me)}<a class="btn danger" href="{me}?confirm=delete">Delete…</a></div></section></div>"""
    return _shell(who, "people", body, note, err, _name(p))


@app.get("/admin/groups/{gid}", response_class=HTMLResponse)
def admin_group(gid: str, request: Request, n: str = "", confirm: str = ""):
    who = _admin(request)
    note, err = _note(who, n)
    with conn() as c:
        g = c.execute("select * from groups where id=?", (gid,)).fetchone()
        if not g:
            raise HTTPException(404, "No such group here (deleted?): back to /admin.")
        o, me = _group_out(c, g), f"/admin/groups/{gid}"
        direct = c.execute("""select p.id, coalesce(nullif(trim(p.given || ' ' || p.family), ''), p.username) n, p.username u, 'person' k
                                from members m join people p on p.id = m.member_id where m.group_id=?
                              union all select x.id, x.name, '', 'group' from members m join groups x on x.id = m.member_id where m.group_id=?
                              order by 4 desc, 2""", (gid, gid)).fetchall()
        via = _via(c, gid)
        everyone = sorted(((c.execute("select * from people where id=?", (pid,)).fetchone(), w) for pid, w in via.items()),
                          key=lambda x: _name(x[0]).lower() if x[0] else "")
        parents = c.execute("select x.id, x.name from members m join groups x on x.id = m.group_id where m.member_id=? order by x.name", (gid,)).fetchall()
        inside = {r for r in via} | {gid} | {x["id"] for x in direct}
        under = set()                                                       # (groups this one is in, at any depth: adding one would loop)
        todo = [gid]
        while todo:
            for (pg,) in c.execute("select group_id from members where member_id=?", (todo.pop(),)).fetchall():
                if pg not in under:
                    under.add(pg)
                    todo.append(pg)
        people_opts = [(p["id"], f"{_name(p)} ({p['username']})") for p in c.execute("select * from people order by lower(username)").fetchall()
                       if p["id"] not in {x["id"] for x in direct}]
        group_opts = [(x["id"], x["name"]) for x in c.execute("select id, name from groups order by lower(name)").fetchall()
                      if x["id"] not in inside and x["id"] not in under]
    drows = "".join(
        f'<tr><td><a href="/admin/{"people" if m["k"] == "person" else "groups"}/{m["id"]}">{_E(m["n"])}</a>{
        f" <span class=muted>{_E(m['u'])}</span>" if m["u"] else ""}</td><td><span class="chip">{"Person" if m["k"] == "person" else "Group"}</span></td>'
        f'<td class="act">{_post(who, "groups/remove", "Remove", {"ref": gid, "member": m["id"]}, me)}</td></tr>' for m in direct)
    opts = "".join(f'<optgroup label="{label}">{"".join(f'<option value="{i}">{_E(t)}</option>' for i, t in xs)}</optgroup>'
                   for label, xs in (("People", people_opts), ("Groups", group_opts)) if xs)
    add = (f"""<form class="row" method="post" action="/admin/groups/add">{_hid(who, me)}<input type="hidden" name="ref" value="{gid}">
<label class="grow">Add a member <select name="member">{opts}</select></label><button>Add</button></form>""" if opts else "")
    erows = "".join(f'<tr><td><a href="/admin/people/{p["id"]}">{_E(_name(p))}</a> <span class="muted">{_E(p["username"])}</span>{
        "" if p["enabled"] else " <span class=\"chip off\">Disabled</span>"}</td><td>{_E(_how(w))}</td></tr>' for p, w in everyone if p)
    roles = []
    for r, label, what in (("admin", "Admins", "every person in it is a platform admin in Poldrix"), ("creator", "Creators", "every person in it may make workspaces")):
        roles.append(f"""<tr><td><b>{label}</b><div class="muted"><small>{what}</small></div></td><td>{'<span class="chip ok">Yes</span>' if o[r] else
            '<span class="chip">No</span>'}</td><td class="act">{_post(who, "groups/role", "Stop" if o[r] else "Make them " + label.lower(),
            {"ref": gid, "role": r, "on": "0" if o[r] else "1"}, me)}</td></tr>""")
    plinks = ", ".join(f'<a href="/admin/groups/{x["id"]}">{_E(x["name"])}</a>' for x in parents)
    body = f"""<a class="back" href="/admin">← People and groups</a><h1>{_E(g['name'])}</h1>
<p class="muted">{o['people']} {'person' if o['people'] == 1 else 'people'} in it · {len(direct)} direct member{'s' if len(direct) != 1 else ''}{
f' · in {plinks}' if plinks else ''}</p>
{_confirm(who, "groups", gid, g['name'], me, "Its members leave it. In Poldrix, a group brought in from it then has nobody in it (within a minute), so the access it gave ends. This can't be undone here.") if confirm == "delete" else ""}
<div class="grid"><section class="card"><h2>Direct members ({len(direct)})</h2>{f'<table class="plain">{drows}</table>' if drows else '<p class="muted">No members yet.</p>'}{add}</section>
<section class="card"><h2>Everyone in it ({sum(1 for p, _ in everyone if p)})</h2>{f'<table class="plain">{erows}</table>' if erows else '<p class="muted">Nobody yet.</p>'}
<p class="muted"><small>People in its groups are in it too: this is who Poldrix sees as its members.</small></p></section>
<section class="card"><h2>Roles</h2><table class="plain">{''.join(roles)}</table></section>
<section class="card"><h2>Name and removal</h2><form method="post" action="/admin/groups/rename" class="row">{_hid(who, me)}<input type="hidden" name="ref" value="{gid}">
<label class="grow">Name <input name="name" value="{_E(g['name'])}" required autocomplete="off"></label><button>Rename</button></form>
<p class="muted"><small>In Poldrix, a group brought in keeps following it under its new name.</small></p><a class="btn danger" href="{me}?confirm=delete">Delete…</a></section></div>"""
    return _shell(who, "groups", body, note, err, g["name"])


async def _admin_form(request: Request) -> dict:
    who = _admin(request)
    if not _same_origin(request):
        raise HTTPException(403, "Changes are made from the admin page itself (directory.<domain>/admin): open it and try there.")
    f = {k: str(v) for k, v in (await request.form()).items()}
    if not hmac.compare_digest(f.get("csrf", ""), _csrf(who)):
        raise HTTPException(403, "The page was too old: open it again.")
    f["_who"] = who
    return f


def _back(who: str, res: dict | None = None, note: str = "", err: str = "", to: str = "/admin") -> RedirectResponse:
    """Back to the page, its note kept here (a password among them, never in an address: history and logs keep those),
    shown once to the admin who made the change."""
    if res and res.get("push", {}).get("error"):
        err = err or res["push"]["error"]
    to = to if _TO.match(to or "") else "/admin"                   # (only this page's own addresses)
    if not note and not err:
        return RedirectResponse(to, 303)
    _bounded(NOTES, time.time() - 300)
    key = secrets.token_urlsafe(16)
    NOTES[key] = {"who": who, "note": note, "err": err, "at": time.time()}
    return RedirectResponse(f"{to}{'&' if '?' in to else '?'}n={key}", 303)


def _note(who: str, key: str) -> tuple[str, str]:
    n = NOTES.get(key) if key else None
    if not n or n["who"] != who or time.time() - n["at"] > 300:
        return "", ""
    NOTES.pop(key, None)
    return n["note"], n["err"]


@app.post("/admin/{what}/{action}")
async def admin_post(what: str, action: str, request: Request):
    f = await _admin_form(request)
    ref, who = f.get("ref", ""), f["_who"]

    to = f.get("to", "")

    def back(res=None, note="", err="", dest=None):
        return _back(who, res, note, err, dest or to or "/admin")

    def apply(fn, *args):                        # (the change and its push in a worker thread: sign-ins don't wait for Studio)
        return run_in_threadpool(change, fn, *args)
    try:
        if (what, action) == ("people", "add"):
            r = await apply(add_person, {"username": f.get("username"), "email": f.get("email"), "given": f.get("given"),
                                    "family": f.get("family"), "creator": _bool(f.get("creator")) or False})
            return back(r, f"{r['username']} added. Their password, shown this once: {r['password']}", dest=f"/admin/people/{r['id']}")
        if (what, action) == ("people", "edit"):
            return back(await apply(change_person, ref, {k: f.get(k, "") for k in ("username", "email", "given", "family")}), "Saved.")
        if (what, action) in (("people", "join"), ("people", "leave")):
            return back(await apply(change_group, f.get("group", ""), {"add" if action == "join" else "remove": [ref]}))
        if (what, action) == ("groups", "rename"):
            return back(await apply(change_group, ref, {"name": f.get("name", "")}), "Renamed.")
        if (what, action) == ("people", "enable"):
            return back(await apply(change_person, ref, {"enabled": f.get("on") == "1"}))
        if (what, action) == ("people", "role"):
            return back(await apply(change_person, ref, {f.get("role", ""): f.get("on") == "1"}))
        if (what, action) == ("people", "password"):
            pw = new_password()
            r = await apply(change_person, ref, {"password": pw})
            return back(r, f"{r['username']}'s new password, shown this once: {pw}")
        if (what, action) == ("people", "delete"):
            return back(await apply(delete_person, ref), "Deleted here; in Poldrix their account is disabled (what they made stays).",
                        dest="/admin")
        if (what, action) == ("groups", "new"):
            r = await apply(add_group, {"name": f.get("name")})
            return back(r, dest=f"/admin/groups/{r['id']}")
        if (what, action) in (("groups", "add"), ("groups", "remove")):
            return back(await apply(change_group, ref, {action: [f.get("member", "")]}))
        if (what, action) == ("groups", "role"):
            return back(await apply(change_group, ref, {f.get("role", ""): f.get("on") == "1"}))
        if (what, action) == ("groups", "delete"):
            return back(await apply(delete_group, ref), "Group deleted.", dest="/admin")
    except Refused as e:
        return back(err=str(e))
    raise HTTPException(404)




@app.post("/admin/resync")
async def admin_resync(request: Request):
    f = await _admin_form(request)
    r = await run_in_threadpool(push, True)
    return _back(f["_who"], None, "" if r["error"] else f"Pushed everything again ({r['pushed']}).", r["error"])


def _first_push():
    """Everything once at start (Studio may still be starting: tried again for up to ten minutes)."""
    end = time.time() + 600
    while time.time() < end:
        if not push(everything=True)["error"]:
            return
        time.sleep(15)


if __name__ == "__main__":
    import uvicorn
    print("[directory-sim] test directory at", ISSUER, file=sys.stderr)
    uvicorn.run(app, host="0.0.0.0", port=8000, proxy_headers=True, forwarded_allow_ips="*")
