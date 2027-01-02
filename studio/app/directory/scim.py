"""The SCIM 2.0 endpoint (RFC 7643, 7644; docs/directory.md): a customer's directory (Okta, Google, JumpCloud,
OneLogin, Entra itself) or the test directory pushes its people and groups to /scim/v2, and each request writes the
directory's copy at once (the engine applies it within seconds). Only when DIRECTORY_SOURCE is scim or sim.

  GET /scim/v2/ServiceProviderConfig, /Schemas, /ResourceTypes
  GET /scim/v2/Users[?filter=userName eq "..."&startIndex&count], /Users/{id}; POST, PUT, PATCH, DELETE /Users/{id}
  the same for /Groups (?excludedAttributes=members)

- Bearer token, made in Configuration › People (scim_token): shown once, kept hashed; making a new one keeps the one
  before valid too (two at once, while the directory is switched over); older ones stop working.
- Filters: userName, externalId, displayName, id with eq, joined by and; members[value eq "..."] for groups.
- A person's externalId is immutable once set (the account's link to the directory's sign-in): a PUT or PATCH that
  changes it is refused (400, scimType mutability); delete and create the person anew instead.
- PATCH: add, replace, remove, with or without a path, in the forms the directories send them: Entra's capitalised ops and
  booleans as the strings "True"/"False", Okta's replace of {"active": false} without a path, member removal by a value
  filter (members[value eq "..."]) or by a list of values.
- DELETE of a person disables them (the copy keeps them as deleted; their account and what they own stay); of a group,
  it goes from the copy (a group brought in from it then has nobody).
- Attributes Studio doesn't keep are left out quietly, as the RFC expects; payloads over 1 MB and more than 1,200 requests
  a minute are refused. Every change is audited (via "scim", with the client's name).
"""
import functools
import hashlib
import hmac
import json
import re
import secrets
import time
import uuid

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from starlette.concurrency import run_in_threadpool

from .. import config, db
from ..services import ApiError
from . import PUSHED, ROLE_ADMIN, ROLE_CREATOR, engine, put_person, put_roles, set_state

router = APIRouter()
BASE = "/scim/v2"
CT = "application/scim+json"
USER = "urn:ietf:params:scim:schemas:core:2.0:User"
GROUP = "urn:ietf:params:scim:schemas:core:2.0:Group"
LIST = "urn:ietf:params:scim:api:messages:2.0:ListResponse"
ERROR = "urn:ietf:params:scim:api:messages:2.0:Error"
PATCHOP = "urn:ietf:params:scim:api:messages:2.0:PatchOp"
MAX_BODY = 1024 * 1024
PER_MINUTE = 1200
MAX_COUNT = 200
MAX_START = 2**31          # (a startIndex past every result is an empty page; one past SQLite's 64-bit integers overflowed: 500)
PREFIX = "poldrix_scim_"


class ScimError(Exception):
    def __init__(self, status: int, detail: str, scim_type: str = ""):
        super().__init__(detail)
        self.status, self.detail, self.scim_type = status, detail, scim_type


def _json(body, status: int = 200, headers: dict | None = None) -> Response:
    return Response(json.dumps(body), status_code=status, media_type=CT, headers=headers)


def _error(e: ScimError) -> Response:
    body = {"schemas": [ERROR], "status": str(e.status), "detail": e.detail}
    if e.scim_type:
        body["scimType"] = e.scim_type
    return _json(body, e.status, {"Retry-After": "60"} if e.status == 429 else None)


# ── tokens ────────────────────────────────────────────────────────────────────────────────────────────────────────────
def _hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def make_token(user) -> dict:
    """A new bearer token for the directory, shown once. The newest one before it stays valid (the directory switches over
    without a gap); any older one stops working now."""
    from .. import audit
    if not PUSHED:
        raise ApiError("This platform doesn't take SCIM: DIRECTORY_SOURCE is " + config.DIRECTORY_SOURCE + " (docs/directory.md).")
    token = PREFIX + secrets.token_urlsafe(32)
    now = time.time()
    keep = db.q("select id from dir_scim_tokens where retired_at is null order by id desc limit 1")
    db.x("update dir_scim_tokens set retired_at=? where retired_at is null and id not in (" + ",".join("?" * len(keep)) + ")"
         if keep else "update dir_scim_tokens set retired_at=? where retired_at is null", now, *[k["id"] for k in keep])
    tid = db.x("insert into dir_scim_tokens (hash, hint, made_by, at) values (?,?,?,?)", _hash(token), token[-4:], user.username, now)
    audit.record(user.username, user.sub, "studio", "Made a SCIM token for the directory" + (" (the one before stays valid until "
                 "the next is made, or it's retired)" if keep else ""), detail={"token": tid})
    return {"token": token, "id": tid, "endpoint": f"{config.PUBLIC_URL}{BASE}",
            "note": "Shown only now: put it in your directory's provisioning settings as the bearer token (secret token)."
                    + (" The token before this one stays valid until you retire it or make another." if keep else "")}


def retire_token(user, tid: int) -> dict:
    from .. import audit
    r = db.q("select * from dir_scim_tokens where id=? and retired_at is null", int(tid))
    if not r:
        raise ApiError("No such valid token.")
    db.x("update dir_scim_tokens set retired_at=? where id=?", time.time(), int(tid))
    audit.record(user.username, user.sub, "studio", f"Retired SCIM token …{r[0]['hint']}", detail={"token": tid})
    return {"retired": int(tid)}


def tokens() -> list[dict]:
    return [{"id": r["id"], "hint": "…" + r["hint"], "made_by": r["made_by"], "at": r["at"], "last_used": r["last_used"]}
            for r in db.q("select * from dir_scim_tokens where retired_at is null order by id desc")]


def check_token(header: str) -> dict:
    """The valid token row for an Authorization header, or ScimError 401."""
    if not header.lower().startswith("bearer "):
        raise ScimError(401, "A bearer token is needed (Configuration › People › Directory: Make a SCIM token).")
    h = _hash(header[7:].strip())
    for r in db.q("select * from dir_scim_tokens where retired_at is null"):
        if hmac.compare_digest(r["hash"], h):
            if not r["last_used"] or time.time() - r["last_used"] > 60:
                db.x("update dir_scim_tokens set last_used=? where id=?", time.time(), r["id"])
            return r
    if config.SIM_SCIM_TOKEN and hmac.compare_digest(_hash(config.SIM_SCIM_TOKEN), h):
        return {"id": 0, "hint": "the test directory's (.env)"}
    raise ScimError(401, "That token isn't valid (made anew, or retired): make a new one in Configuration › People.")


_hits: dict[int, list[float]] = {}


def _rate(tid: int):
    now = time.time()
    lst = [t for t in _hits.get(tid, []) if now - t < 60]
    if len(lst) >= PER_MINUTE:
        raise ScimError(429, f"More than {PER_MINUTE} requests a minute: wait a little and try again.")
    lst.append(now)
    _hits[tid] = lst


# ── stored resources ──────────────────────────────────────────────────────────────────────────────────────────────────
def _iso(t: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


def _stored(kind: str, rid: str) -> dict | None:
    r = db.q("select * from dir_scim where id=? and kind=?", rid, kind)
    if not r:
        return None
    if kind == "User" and db.q("select 1 from dir_people where id=? and deleted=1", rid):
        return None
    if kind == "Group" and db.q("select 1 from dir_groups where id=? and deleted=1", rid):
        return None
    return {**json.loads(r[0]["resource"]), "_created": r[0]["created"], "_modified": r[0]["modified"], "_version": r[0]["version"]}


def _members_of(gids: list[str]) -> dict[str, list[dict]]:
    """{group id: [member]} of these groups only, their names joined in (one query, whatever the directory's size)."""
    out: dict[str, list[dict]] = {g: [] for g in gids}
    for i in range(0, len(gids), 500):
        part = gids[i:i + 500]
        for m in db.q("select m.group_id, m.member_id, p.username, g.name from dir_members m "
                      "left join dir_people p on p.id = m.member_id left join dir_groups g on g.id = m.member_id "
                      f"where m.group_id in ({','.join('?' * len(part))}) order by m.group_id, m.member_id", *part):
            user = m["username"] is not None
            out[m["group_id"]].append({"value": m["member_id"], "display": m["username"] if user else (m["name"] or ""),
                                       "type": "User" if user else "Group",
                                       "$ref": f"{config.PUBLIC_URL}{BASE}/{'Users' if user else 'Groups'}/{m['member_id']}"})
    return out


def _out(kind: str, rid: str, res: dict, excluded: set[str] = frozenset(), members: dict | None = None) -> dict:
    meta = {"resourceType": kind, "created": _iso(res["_created"]), "lastModified": _iso(res["_modified"]),
            "location": f"{config.PUBLIC_URL}{BASE}/{kind}s/{rid}", "version": f'W/"{res["_version"]}"'}
    body = {"schemas": [USER if kind == "User" else GROUP], "id": rid,
            **{k: v for k, v in res.items() if not k.startswith("_")}, "meta": meta}
    if kind == "Group" and "members" not in excluded:
        body["members"] = (members if members is not None else _members_of([rid]))[rid]
    for k in excluded:
        body.pop(k, None)
    return body


def _truthy(v) -> bool:
    """SCIM's booleans, also as Entra sends them ("True", "False")."""
    if isinstance(v, str):
        return v.strip().lower() not in ("false", "0", "no", "off", "")
    return bool(v)


USER_KEEP = ("userName", "externalId", "name", "displayName", "emails", "active", "userType", "roles", "title")


def _clean_user(d: dict) -> dict:
    """The attributes Studio keeps (others are left out quietly; a password never)."""
    out = {}
    for k, v in d.items():
        key = next((x for x in USER_KEEP if x.lower() == str(k).lower()), None)
        if key is None:
            continue
        if key == "active":
            v = _truthy(v)
        elif key == "name":
            if v is None:
                continue
            if not isinstance(v, dict):
                raise ScimError(400, 'name is an object: {"givenName": "...", "familyName": "..."}.', "invalidValue")
            v = {n: v[n] for n in ("givenName", "familyName", "formatted", "middleName") if isinstance(v.get(n), str)}
        elif key in ("emails", "roles"):
            v = [x if isinstance(x, dict) else {"value": str(x)} for x in (v if isinstance(v, list) else [v]) if x not in (None, "")]
            if any(not isinstance(x.get("value", ""), (str, int, float, bool)) for x in v):
                raise ScimError(400, f"Each of {key}' values is text.", "invalidValue")
        elif key in ("userName", "externalId") and v is not None and not isinstance(v, str):
            raise ScimError(400, f"{key} is text.", "invalidValue")
        elif not isinstance(v, (str, bool)):
            continue
        out[key] = v
    return out


def _email(res: dict) -> str:
    es = res.get("emails") or []
    pick = next((e for e in es if _truthy(e.get("primary", False))), None) or next((e for e in es if e.get("type") == "work"), None) \
        or (es[0] if es else {})
    return str(pick.get("value") or "")


def _role_flags(res: dict) -> tuple[bool, bool]:
    vals = {str(r.get("value") or r.get("display") or "").strip().lower() for r in res.get("roles") or []}
    return bool(vals & {ROLE_ADMIN.lower(), "admin"}), bool(vals & {ROLE_CREATOR.lower(), "creator"})


def _save_user(c, rid: str, res: dict, created: float | None = None, version: int = 0):
    now = time.time()
    if not isinstance(res.get("userName"), str) or not res["userName"].strip():
        raise ScimError(400, "userName is required (text).", "invalidValue")
    from . import reserved_username
    if reserved_username(res["userName"]):
        raise ScimError(400, f"userName {res['userName'][:80]} starts with a name the platform keeps for its own accounts "
                        "(poldrix-, service-account-): give the person another one.", "invalidValue")
    if not str(res.get("externalId") or "").strip():
        # (the account's link to the directory's sign-in is this id: without it the person could never sign in)
        raise ScimError(400, "externalId is required: it's the directory's immutable id for the person (the subject its "
                        "sign-in sends). Map it in the directory's provisioning (Entra: objectId; Okta: id; Google via "
                        "Okta/JumpCloud: their user id).", "invalidValue")
    clash = c.execute("select id from dir_people where lower(username)=lower(?) and id!=? and deleted=0", (res["userName"], rid)).fetchone()
    if clash:
        raise ScimError(409, f"A user with the userName {res['userName']} exists already.", "uniqueness")
    ext = str(res.get("externalId") or "").strip()
    had = c.execute("select ext_id from dir_people where id=? and coalesce(ext_id, '') != ''", (rid,)).fetchone()
    if had and had[0] != ext:
        # (the account is linked to the directory's sign-in by this id: a new one would leave the old account, its sign-in
        # link and its access in place, unknown to the copy and never disabled; immutable, as RFC 7643 lets a server say)
        raise ScimError(400, f"externalId can't change: this user's is {had[0]}, the directory's immutable id for the person "
                        "(the subject its sign-in sends). If the directory really has a new id for them, delete this user "
                        "and create them anew: the old account is disabled and a new one made.", "mutability")
    if ext:
        other = c.execute("select id, deleted from dir_people where ext_id=? and id!=?", (ext, rid)).fetchone()
        if other and not other[1]:
            raise ScimError(409, f"A user with the externalId {ext} exists already.", "uniqueness")
        if other:                                          # (a deleted person comes back: the old row gives way)
            c.execute("update dir_people set ext_id=null where id=?", (other[0],))
    n = res.get("name") or {}
    given, family = n.get("givenName") or "", n.get("familyName") or ""
    shown = res.get("displayName") or n.get("formatted") or " ".join(x for x in (given, family) if x) or res["userName"]
    put_person(c, rid, ext, username=res["userName"], email=_email(res), name=shown, given=given, family=family,
               enabled=res.get("active", True), guest=str(res.get("userType") or "").lower() == "guest")
    admin, creator = _role_flags(res)
    put_roles(c, rid, admin, creator)
    c.execute("insert or replace into dir_scim values (?,?,?,?,?,?)", (rid, "User", json.dumps(res), created or now, now, version + 1))
    c.execute("delete from dir_clashes where ext_id=?", (ext,))      # (changed: tried again)


def _save_group(c, rid: str, res: dict, members: list[str] | None, created: float | None = None, version: int = 0):
    now = time.time()
    if not res.get("displayName"):
        raise ScimError(400, "displayName is required.", "invalidValue")
    c.execute("insert or replace into dir_groups values (?,?,?,0,?)", (rid, str(res.get("externalId") or "") or None, res["displayName"], now))
    c.execute("insert or replace into dir_scim values (?,?,?,?,?,?)", (rid, "Group", json.dumps(res), created or now, now, version + 1))
    if members is not None:
        c.execute("delete from dir_members where group_id=?", (rid,))
        _add_members(c, rid, members)


def _add_members(c, rid: str, members: list[str]):
    for m in members:
        if m == rid:
            continue
        if not c.execute("select 1 from dir_people where id=? and deleted=0 union all "
                         "select 1 from dir_groups where id=? and deleted=0", (m, m)).fetchone():
            raise ScimError(400, f"No user or group with the id {m}: make it first.", "invalidValue")
        c.execute("insert or ignore into dir_members values (?,?)", (rid, m))


def _member_ids(v) -> list[str]:
    items = v if isinstance(v, list) else [v]
    return [str(x.get("value") if isinstance(x, dict) else x) for x in items if x not in (None, "") and
            (not isinstance(x, dict) or x.get("value"))]


# ── filters ───────────────────────────────────────────────────────────────────────────────────────────────────────────
CLAUSE = re.compile(r'\s*([A-Za-z][\w.:]*)(?:\[value\s+eq\s+"((?:[^"\\]|\\.)*)"\])?\s+eq\s+"((?:[^"\\]|\\.)*)"\s*|'
                    r'\s*members\[value\s+eq\s+"((?:[^"\\]|\\.)*)"\]\s*', re.I)


def _unquote(v: str) -> str:
    """A filter's quoted value (JSON's escapes); one that isn't valid is the client's mistake: 400."""
    try:
        out = json.loads(f'"{v}"')
        out.encode("utf-8")
    except (ValueError, UnicodeEncodeError):
        raise ScimError(400, f"The filter's value {v[:100]!r} has an escape that isn't valid (\\\" and \\\\ are).", "invalidFilter")
    return out


def parse_filter(f: str) -> list[tuple[str, str]]:
    """[(attribute, value)] of a filter of eq clauses joined by `and`; members[value eq "x"] as ("members", x)."""
    out = []
    for part in re.split(r"(?<!\s)\s+and\s+", (f or "").strip(), flags=re.I):
        m = CLAUSE.fullmatch(part)
        if not m:
            raise ScimError(400, f'Filters Studio understands: userName, externalId, displayName or id eq "...", joined by and; '
                            f'members[value eq "..."]. Not: {f[:200]}', "invalidFilter")
        if m.group(4) is not None:
            out.append(("members", _unquote(m.group(4))))
        else:
            out.append((m.group(1), _unquote(m.group(3))))
    return out


def _matches(kind: str, rid: str, res: dict, clauses: list[tuple[str, str]]) -> bool:
    """The clauses SQL didn't answer (_where): a person's displayName and emails."""
    for attr, v in clauses:
        a = attr.lower().split(":")[-1]
        if a == "displayname":
            ok = str(res.get("displayName") or "").lower() == v.lower()
        elif a in ("emails", "emails.value"):
            ok = any(str(e.get("value") or "").lower() == v.lower() for e in res.get("emails") or [])
        else:
            raise ScimError(400, f"Studio doesn't filter on {attr}.", "invalidFilter")
        if not ok:
            return False
    return True


def _where(kind: str, clauses: list[tuple[str, str]]) -> tuple[str, list, list[tuple[str, str]]]:
    """The filter as SQL on indexed columns where it can be (id, userName, externalId, a group's displayName, members),
    and the clauses left for _matches."""
    sql, args, rest = [], [], []
    for attr, v in clauses:
        a = attr.lower().split(":")[-1]
        if a == "id":
            sql.append("s.id = ?")
        elif a == "username" and kind == "User":
            sql.append("lower(x.username) = lower(?)")
        elif a == "externalid":
            sql.append("x.ext_id = ?")
        elif a == "displayname" and kind == "Group":
            sql.append("lower(x.name) = lower(?)")
        elif a == "members" and kind == "Group":
            sql.append("exists (select 1 from dir_members m where m.group_id = s.id and m.member_id = ?)")
        elif a in ("displayname", "emails", "emails.value") and kind == "User":
            rest.append((attr, v))
            continue
        else:
            raise ScimError(400, f"Studio doesn't filter on {attr}.", "invalidFilter")
        args.append(v)
    return " and ".join(sql), args, rest


def _page(kind: str, clauses: list[tuple[str, str]], start: int, count: int, excluded: set[str]) -> dict:
    """A list request's answer: the filter in SQL, only the page's resources read (and its groups' members)."""
    table = "dir_people" if kind == "User" else "dir_groups"
    where, args, rest = _where(kind, clauses)
    base = (f"from dir_scim s join {table} x on x.id = s.id where s.kind = ? and x.deleted = 0"
            + (f" and {where}" if where else ""))
    if not rest:
        total = db.q(f"select count(*) n {base}", kind, *args)[0]["n"]
        ids = [r["id"] for r in db.q(f"select s.id {base} order by s.created, s.id limit ? offset ?", kind, *args, count, start - 1)]
    else:                                                    # (a person's displayName or address: checked on the narrowed rows)
        ids = [r["id"] for r in db.q(f"select s.id {base} order by s.created, s.id", kind, *args)]
        ids = [i for i in ids if (res := _stored(kind, i)) is not None and _matches(kind, i, res, rest)]
        total, ids = len(ids), ids[start - 1:start - 1 + count]
    found = [(i, r) for i in ids if (r := _stored(kind, i)) is not None]
    members = _members_of([i for i, _ in found]) if kind == "Group" and "members" not in excluded else None
    return {"schemas": [LIST], "totalResults": total, "startIndex": start, "itemsPerPage": len(found),
            "Resources": [_out(kind, i, r, excluded, members) for i, r in found]}


# ── PATCH ─────────────────────────────────────────────────────────────────────────────────────────────────────────────
PATH = re.compile(r'^(?:urn:[^ ]{0,200}:)?([A-Za-z]\w*)(?:\[(.+)\])?(?:\.([A-Za-z]\w*))?$')


def patch(kind: str, res: dict, members: list[str] | None, ops: list) -> tuple[dict, list[str] | None]:
    """Apply PatchOp operations to a resource (and, for a group, its members); (resource, members) as they are after."""
    res = json.loads(json.dumps(res))
    for op in ops:
        if not isinstance(op, dict):
            raise ScimError(400, "Each operation is an object with op, path and value.", "invalidSyntax")
        name = str(op.get("op") or "").lower()
        if name not in ("add", "replace", "remove"):
            raise ScimError(400, f"op is add, replace or remove, not {op.get('op')!r}.", "invalidSyntax")
        path, value = op.get("path"), op.get("value")
        if not path:
            if name == "remove":
                raise ScimError(400, "A remove needs a path.", "noTarget")
            if not isinstance(value, dict):
                raise ScimError(400, "Without a path, the value is an object of attributes.", "invalidValue")
            for k, v in value.items():
                res, members = _patch_path(kind, res, members, name, str(k), v)
        else:
            res, members = _patch_path(kind, res, members, name, str(path), value)
    return res, members


def _patch_path(kind, res, members, op, path, value):
    m = PATH.match(path.strip())
    if not m:
        raise ScimError(400, f"Studio doesn't understand the path {path[:200]}.", "invalidPath")
    attr, flt, sub = m.group(1), m.group(2), m.group(3)
    a = attr.lower()
    if kind == "Group" and a == "members":
        ids = _member_ids(value) if value is not None else []
        if flt:
            fm = re.fullmatch(r'\s*value\s+eq\s+"((?:[^"\\]|\\.)*)"\s*', flt, re.I)
            if not fm:
                raise ScimError(400, f"Studio filters members by value only: {flt[:200]}", "invalidFilter")
            ids = [_unquote(fm.group(1))]
        cur = list(members or [])
        if op == "remove":
            members = [] if not ids and not flt else [x for x in cur if x not in set(ids)]
        elif op == "add":
            members = cur + [x for x in ids if x not in cur]
        else:
            members = ids
        return res, members
    if kind == "Group" and a in ("id", "meta", "schemas"):
        return res, members
    if kind == "User" and a == "name" and sub is None and not flt:
        if op == "remove":
            res.pop("name", None)
        else:
            res["name"] = {**((res.get("name") or {}) if op == "add" else {}), **_clean_user({"name": value}).get("name", {})}
        return res, members
    if kind == "User" and a == "name" and sub:
        n = dict(res.get("name") if isinstance(res.get("name"), dict) else {})
        if op == "remove":
            n.pop(sub, None)
        elif isinstance(value, str):
            n[sub] = value
        elif value is not None:
            raise ScimError(400, f"name.{sub} is text.", "invalidValue")
        res["name"] = n
        return res, members
    if kind == "User" and a in ("emails", "roles") and (flt or sub):
        key = "emails" if a == "emails" else "roles"
        lst = [dict(x) for x in res.get(key) or []]
        which = lambda x: True                                                     # noqa: E731
        if flt:
            fm = re.fullmatch(r'\s*(\w+)\s+eq\s+"((?:[^"\\]|\\.)*)"\s*', flt, re.I)
            if not fm:
                raise ScimError(400, f"Studio doesn't understand the filter {flt[:200]}.", "invalidFilter")
            fk, fv = fm.group(1), _unquote(fm.group(2))
            which = lambda x: str(x.get(fk) or "").lower() == fv.lower()          # noqa: E731
        hit = [x for x in lst if which(x)]
        if op == "remove":
            lst = [x for x in lst if not which(x)] if not sub else [{k: v for k, v in x.items() if k != sub} if which(x) else x for x in lst]
        elif sub:
            if hit:
                for x in hit:
                    x[sub] = value
            else:
                new = {sub: value}
                if flt:
                    new[fk] = fv
                lst.append(new)
        elif isinstance(value, dict):
            lst = [({**x, **value} if which(x) else x) for x in lst]
        res[key] = lst
        return res, members
    keep = next((x for x in USER_KEEP if x.lower() == a), None) if kind == "User" else \
        ("displayName" if a == "displayname" else "externalId" if a == "externalid" else None)
    if keep is None:
        return res, members                                  # (an attribute Studio doesn't keep: left out quietly)
    if op == "remove":
        res.pop(keep, None)
    elif kind == "User" and keep in ("emails", "roles") and op == "add":
        add = _clean_user({keep: value}).get(keep, [])
        res[keep] = (res.get(keep) or []) + [x for x in add if x not in (res.get(keep) or [])]
    else:
        cleaned = _clean_user({keep: value}) if kind == "User" else ({keep: value} if isinstance(value, str) else {})
        if keep in cleaned:
            res[keep] = cleaned[keep]
    return res, members


# ── the endpoint ──────────────────────────────────────────────────────────────────────────────────────────────────────
async def _start(request: Request) -> dict:
    if not PUSHED:
        raise ScimError(404, "This platform doesn't take SCIM: its people come from " + config.DIRECTORY_SOURCE +
                        " (DIRECTORY_SOURCE; docs/directory.md).")
    tok = check_token(request.headers.get("authorization", ""))
    _rate(tok["id"])
    agent = (request.headers.get("user-agent") or "a SCIM client")[:60]
    return {"token": tok, "client": f"SCIM ({agent}, token …{tok['hint']})"}


async def _body(request: Request) -> dict:
    raw = await request.body()
    if len(raw) > MAX_BODY:
        raise ScimError(413, f"The request is over {MAX_BODY // 1024} KB.", "tooLarge")
    try:
        d = json.loads(raw or b"{}")
    except ValueError:
        raise ScimError(400, "The body isn't JSON.", "invalidSyntax")
    if not isinstance(d, dict):
        raise ScimError(400, "The body is a JSON object.", "invalidSyntax")
    return d


def _changed(ctx: dict, what: str, detail: dict | None = None):
    from .. import audit
    audit.record(ctx["client"], "", "scim", what, detail=detail)
    set_state("scim_at", time.time())
    engine.soon()


def _handle(fn):
    @functools.wraps(fn)
    async def run(request: Request, **kw):
        try:
            return await fn(request, **kw)
        except ScimError as e:
            return _error(e)
    return run


@router.get(BASE + "/ServiceProviderConfig")
async def scim_config(request: Request):
    try:
        await _start(request)
    except ScimError as e:
        return _error(e)
    return _json({"schemas": ["urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig"],
                  "documentationUri": f"{config.PUBLIC_URL}/docs/directory",
                  "patch": {"supported": True}, "bulk": {"supported": False, "maxOperations": 0, "maxPayloadSize": MAX_BODY},
                  "filter": {"supported": True, "maxResults": MAX_COUNT}, "changePassword": {"supported": False},
                  "sort": {"supported": False}, "etag": {"supported": False},
                  "authenticationSchemes": [{"type": "oauthbearertoken", "name": "Bearer token", "primary": True,
                                             "description": "A token made in Configuration › People (scim_token)."}],
                  "meta": {"resourceType": "ServiceProviderConfig", "location": f"{config.PUBLIC_URL}{BASE}/ServiceProviderConfig"}})


def _schema_attr(name, typ="string", multi=False, required=False, uniqueness="none", sub=None):
    a = {"name": name, "type": typ, "multiValued": multi, "required": required, "caseExact": False, "mutability": "readWrite",
         "returned": "default", "uniqueness": uniqueness}
    if sub:
        a["subAttributes"] = sub
    return a


SCHEMAS = [
    {"id": USER, "name": "User", "description": "A person", "attributes": [
        _schema_attr("userName", required=True, uniqueness="server"), {**_schema_attr("externalId"), "mutability": "immutable"},
        _schema_attr("name", "complex", sub=[_schema_attr("givenName"), _schema_attr("familyName"), _schema_attr("formatted")]),
        _schema_attr("displayName"), _schema_attr("active", "boolean"), _schema_attr("userType"), _schema_attr("title"),
        _schema_attr("emails", "complex", True, sub=[_schema_attr("value"), _schema_attr("type"), _schema_attr("primary", "boolean")]),
        _schema_attr("roles", "complex", True, sub=[_schema_attr("value"), _schema_attr("display"), _schema_attr("type")])]},
    {"id": GROUP, "name": "Group", "description": "A group of people (and groups)", "attributes": [
        _schema_attr("displayName", required=True), _schema_attr("externalId"),
        _schema_attr("members", "complex", True, sub=[_schema_attr("value"), _schema_attr("display"), _schema_attr("type")])]},
]


@router.get(BASE + "/Schemas")
async def scim_schemas(request: Request):
    try:
        await _start(request)
    except ScimError as e:
        return _error(e)
    res = [{**s, "schemas": ["urn:ietf:params:scim:schemas:core:2.0:Schema"],
            "meta": {"resourceType": "Schema", "location": f"{config.PUBLIC_URL}{BASE}/Schemas/{s['id']}"}} for s in SCHEMAS]
    return _json({"schemas": [LIST], "totalResults": len(res), "startIndex": 1, "itemsPerPage": len(res), "Resources": res})


@router.get(BASE + "/ResourceTypes")
async def scim_resource_types(request: Request):
    try:
        await _start(request)
    except ScimError as e:
        return _error(e)
    res = [{"schemas": ["urn:ietf:params:scim:schemas:core:2.0:ResourceType"], "id": k, "name": k, "endpoint": f"/{k}s",
            "schema": s, "meta": {"resourceType": "ResourceType", "location": f"{config.PUBLIC_URL}{BASE}/ResourceTypes/{k}"}}
           for k, s in (("User", USER), ("Group", GROUP))]
    return _json({"schemas": [LIST], "totalResults": 2, "startIndex": 1, "itemsPerPage": 2, "Resources": res})


def _excluded(request: Request) -> set[str]:
    return {x.strip() for x in (request.query_params.get("excludedAttributes") or "").split(",") if x.strip()}


async def _list(request: Request, kind: str):
    await _start(request)
    clauses = parse_filter(request.query_params["filter"]) if request.query_params.get("filter") else []
    try:
        start = max(1, min(MAX_START, int(request.query_params.get("startIndex") or 1)))
        count = max(0, min(MAX_COUNT, int(request.query_params.get("count") or 100)))
    except ValueError:
        raise ScimError(400, "startIndex and count are numbers.", "invalidValue")
    return _json(await run_in_threadpool(_page, kind, clauses, start, count, _excluded(request)))


async def _get(request: Request, kind: str, rid: str):
    await _start(request)
    res = _stored(kind, rid)
    if res is None:
        raise ScimError(404, f"No {kind.lower()} with the id {rid}.")
    return _json(_out(kind, rid, res, _excluded(request)))


async def _create(request: Request, kind: str):
    ctx = await _start(request)
    d = await _body(request)
    rid = str(uuid.uuid4())
    with db.conn() as c:
        if kind == "User":
            res = _clean_user(d)
            res.setdefault("active", True)
            ext = str(res.get("externalId") or "")
            back = c.execute("select id from dir_people where ext_id=? and deleted=1", (ext,)).fetchone() if ext else None
            rid = back[0] if back else rid                 # (deleted before, pushed again: the same person, enabled)
            _save_user(c, rid, res)
            what = f"Person {res['userName']} {'back' if back else 'added'}"
        else:
            res = {k: d[k] for k in ("displayName", "externalId") if isinstance(d.get(k), str)}
            if c.execute("select 1 from dir_groups where lower(name)=lower(?) and deleted=0", (res.get("displayName") or "",)).fetchone():
                raise ScimError(409, f"A group named {res.get('displayName')} exists already.", "uniqueness")
            _save_group(c, rid, res, _member_ids(d.get("members") or []))
            what = f"Group {res['displayName']} added"
    _changed(ctx, what, {"id": rid})
    return _json(_out(kind, rid, _stored(kind, rid)), 201, {"Location": f"{config.PUBLIC_URL}{BASE}/{kind}s/{rid}"})


async def _replace(request: Request, kind: str, rid: str):
    ctx = await _start(request)
    d = await _body(request)
    old = _stored(kind, rid)
    if old is None:
        raise ScimError(404, f"No {kind.lower()} with the id {rid}.")
    with db.conn() as c:
        if kind == "User":
            res = _clean_user(d)
            res.setdefault("active", True)
            _save_user(c, rid, res, old["_created"], old["_version"])
            what = f"Person {res['userName']} replaced" + ("" if res["active"] else " (inactive)")
        else:
            res = {k: d[k] for k in ("displayName", "externalId") if isinstance(d.get(k), str)}
            _save_group(c, rid, res, _member_ids(d["members"]) if "members" in d else None, old["_created"], old["_version"])
            what = f"Group {res['displayName']} replaced"
    _changed(ctx, what, {"id": rid})
    return _json(_out(kind, rid, _stored(kind, rid)))


async def _patch(request: Request, kind: str, rid: str):
    ctx = await _start(request)
    d = await _body(request)
    old = _stored(kind, rid)
    if old is None:
        raise ScimError(404, f"No {kind.lower()} with the id {rid}.")
    ops = d.get("Operations") or d.get("operations")
    if not isinstance(ops, list):
        raise ScimError(400, "A PATCH carries Operations (urn:ietf:params:scim:api:messages:2.0:PatchOp).", "invalidSyntax")
    res = {k: v for k, v in old.items() if not k.startswith("_")}
    members = [m["member_id"] for m in db.q("select member_id from dir_members where group_id=?", rid)] if kind == "Group" else None
    new, new_members = patch(kind, res, members, ops)
    with db.conn() as c:
        if kind == "User":
            _save_user(c, rid, new, old["_created"], old["_version"])
            what = f"Person {new.get('userName')} changed" + ("" if new.get("active", True) else " (inactive)")
        else:
            _save_group(c, rid, new, new_members if new_members != members else None, old["_created"], old["_version"])
            gone, came = set(members or []) - set(new_members or []), set(new_members or []) - set(members or [])
            what = f"Group {new.get('displayName')} changed" + (f": {len(came)} in" if came else "") + (f", {len(gone)} out" if gone else "")
    _changed(ctx, what, {"id": rid})
    return _json(_out(kind, rid, _stored(kind, rid)))


async def _delete(request: Request, kind: str, rid: str):
    ctx = await _start(request)
    old = _stored(kind, rid)
    if old is None:
        raise ScimError(404, f"No {kind.lower()} with the id {rid}.")
    with db.conn() as c:
        if kind == "User":                                  # (never deleted: disabled; their account and what they own stay)
            c.execute("update dir_people set deleted=1, enabled=0, at=? where id=?", (time.time(), rid))
            c.execute("delete from dir_members where member_id=?", (rid,))
            what = f"Person {old.get('userName')} deleted in the directory: disabled here"
        else:
            c.execute("update dir_groups set deleted=1, at=? where id=?", (time.time(), rid))
            c.execute("delete from dir_members where group_id=? or member_id=?", (rid, rid))
            what = f"Group {old.get('displayName')} deleted"
    _changed(ctx, what, {"id": rid})
    return Response(status_code=204)


for _kind in ("User", "Group"):
    def _routes(kind):
        async def lst(request: Request):
            return await _list(request, kind)

        async def one(request: Request, rid: str):
            return await _get(request, kind, rid)

        async def create(request: Request):
            return await _create(request, kind)

        async def replace(request: Request, rid: str):
            return await _replace(request, kind, rid)

        async def change(request: Request, rid: str):
            return await _patch(request, kind, rid)

        async def delete(request: Request, rid: str):
            return await _delete(request, kind, rid)
        low = kind.lower()
        for fn, name in ((lst, f"scim_{low}s"), (one, f"scim_{low}"), (create, f"scim_{low}_create"), (replace, f"scim_{low}_replace"),
                         (change, f"scim_{low}_patch"), (delete, f"scim_{low}_delete")):
            fn.__name__ = name
        router.add_api_route(f"{BASE}/{kind}s", _handle(lst), methods=["GET"])
        router.add_api_route(f"{BASE}/{kind}s", _handle(create), methods=["POST"])
        router.add_api_route(f"{BASE}/{kind}s/{{rid}}", _handle(one), methods=["GET"])
        router.add_api_route(f"{BASE}/{kind}s/{{rid}}", _handle(replace), methods=["PUT"])
        router.add_api_route(f"{BASE}/{kind}s/{{rid}}", _handle(change), methods=["PATCH"])
        router.add_api_route(f"{BASE}/{kind}s/{{rid}}", _handle(delete), methods=["DELETE"])
    _routes(_kind)


@router.get(BASE + "/{rest:path}")
async def scim_unknown(rest: str):
    return JSONResponse({"schemas": [ERROR], "status": "404", "detail": f"No SCIM resource {rest[:100]} (Users, Groups)."},
                        status_code=404, media_type=CT)
