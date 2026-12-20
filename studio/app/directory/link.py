"""Linking the accounts of an installation that already runs to a directory (docs/directory.md, "Moving an existing
installation onto a directory"): the first, admin-driven form of switching an existing installation. Accounts keep their
identity (their Keycloak sub), so everything they own, every grant and every audit line stays theirs.

1. export: the platform's people and groups (username, address, names, enabled, admin or creator, groups), to load into
   the directory (the simulator's /api/import takes it as it is).
2. plan: each account is matched to a directory person by its username (exactly, any case; a lookalike written with
   other characters, such as the Kelvin sign for K, is reported, not linked). Never by e-mail alone: an address that
   matches with another username is reported, not linked; a linked pair whose addresses differ is flagged. A directory
   id another account has already is never given to a second one. Accounts without a match stay local (the
   break-glass admins). The plan also says what the directory would change once they're linked (who'd be disabled, who'd
   become a guest or a creator), so a switch that should change nothing can be checked before it's applied.
3. apply (with the plan's check value, so what's applied is what was previewed): each matched account gets dir_id = the
   directory's id for them, joins poldrix-directory (and leaves poldrix-local), and is linked to the directory's sign-in.

Runs as Studio's own Keycloak account (MCP link_directory_accounts: guests and creators; directory admins who aren't
local) or, for everybody, on the server with Keycloak's admin (./poldrix link-directory, which runs this module).
"""
import asyncio
import hashlib
import json
import sys
import unicodedata

from . import ATTR, GROUP, IDP
from .kc import dir_id

KINDS = ("poldrix-admins", "poldrix-creators", "poldrix-guests")


def _kind(sub: str, members: dict[str, set[str]]) -> str:
    return "admin" if sub in members.get("poldrix-admins", set()) else "creator" if sub in members.get("poldrix-creators", set()) \
        else "guest"


def _key(s: str) -> str:
    """What two usernames or addresses are compared by: Unicode's compatibility form, any case."""
    return unicodedata.normalize("NFKC", (s or "").strip()).casefold()


def _same(a: str, b: str) -> bool:
    """The same username: exactly, or in another case of plain letters. Two that only compare equal through Unicode's
    folding (U+212A KELVIN SIGN and K, a long s and s, ...) are lookalikes, never the same person by that alone."""
    a, b = (a or "").strip(), (b or "").strip()
    return a == b or (a.isascii() and b.isascii() and a.lower() == b.lower())


def _kept(a: dict, keep) -> bool:
    return _key(a.get("username") or "") in {_key(k) for k in keep if k}


def people_of(accounts: dict[str, dict], members: dict[str, set[str]], groups: dict[str, set[str]], keep=()) -> dict:
    """The export: {people: [...], groups: [{name, members: [usernames]}]} from Keycloak's accounts {sub: account}, the
    kinds' members {group: {sub}} and the rules' groups {name: {sub}}. keep: usernames that stay local accounts (the
    break-glass admins): left out, so the directory never has them."""
    accounts = {s: a for s, a in accounts.items() if not _kept(a, keep)}
    out = []
    for sub, a in sorted(accounts.items(), key=lambda x: (x[1].get("username") or "").lower()):
        out.append({"username": a.get("username") or "", "email": a.get("email") or "", "given": a.get("firstName") or "",
                    "family": a.get("lastName") or "", "enabled": a.get("enabled", True),
                    "admin": sub in members.get("poldrix-admins", set()), "creator": sub in members.get("poldrix-creators", set()),
                    "groups": sorted(n for n, subs in groups.items() if sub in subs), "dir_id": dir_id(a) or None})
    names = {sub: a.get("username") or "" for sub, a in accounts.items()}
    return {"people": out, "groups": [{"name": n, "members": sorted(names[s] for s in subs if s in names)}
                                      for n, subs in sorted(groups.items())]}


def plan(accounts: dict[str, dict], people: list[dict], members: dict[str, set[str]] | None = None, keep=()) -> dict:
    """Which account goes with which directory person. accounts {sub: account}; people [{id, username, email}] (id: the
    directory's immutable id for them, the dir_id to be); keep: usernames that stay local whatever the directory has (the
    break-glass admins; an account that has a directory id already is shown as it is). Pure: the tests check it without
    Keycloak."""
    by_name: dict[str, list[dict]] = {}
    for p in people:
        if p.get("id") and p.get("username"):
            by_name.setdefault(_key(p["username"]), []).append(p)
    by_mail: dict[str, list[dict]] = {}
    for p in people:
        if p.get("email"):
            by_mail.setdefault(_key(p["email"]), []).append(p)
    held: dict[str, list[str]] = {}                       # (directory id -> the accounts that have it)
    for sub, a in accounts.items():
        if have := dir_id(a):
            held.setdefault(have, []).append(a.get("username") or sub)
    link, already, conflict, email_only, local, duplicate = [], [], [], [], [], []
    used = set()
    for sub, a in sorted(accounts.items(), key=lambda x: _key(x[1].get("username") or "")):
        name = a.get("username") or ""
        if _key(name).startswith("service-account-"):
            continue
        hits = by_name.get(_key(name), [])
        have = dir_id(a)
        row = {"sub": sub, "username": name, "email": a.get("email") or "",
               "kind": _kind(sub, members or {}), "enabled": a.get("enabled", True)}
        if _kept(a, keep) and not have:
            local.append({**row, "why": "kept local (a break-glass account): never linked"})
            continue
        if len(hits) > 1:
            duplicate.append({**row, "why": f"{len(hits)} people in the directory have this username"})
            continue
        if hits:
            p = hits[0]
            used.add(p["id"])
            row.update(directory_username=p["username"], directory_email=p.get("email") or "",
                       email_differs=_key(a.get("email") or "") != _key(p.get("email") or ""))
            others = [n for n in held.get(p["id"], []) if n != name]
            if not _same(name, p["username"]):
                conflict.append({**row, "directory_id": p["id"], "why": "the directory's username only looks like this one "
                                 "(other characters): never linked (rename one, then plan again)"})
            elif have == p["id"]:
                already.append({**row, "dir_id": have})
            elif have:
                conflict.append({**row, "dir_id": have, "directory_id": p["id"],
                                 "why": "linked to another directory id already: left as it is"})
            elif others:
                conflict.append({**row, "directory_id": p["id"], "why": f"that directory id is another account's already "
                                 f"({', '.join(others)}): never given to a second one"})
            else:
                link.append({**row, "dir_id": p["id"]})
            continue
        same_mail = [p for p in by_mail.get(_key(a.get("email") or ""), []) if p["id"] not in used] if a.get("email") else []
        if same_mail and not have:
            email_only.append({**row, "directory_username": same_mail[0]["username"],
                               "why": "the same address with another username: never linked by address alone (rename one, then plan again)"})
        if not have:
            local.append(row)
    twice = {x["dir_id"] for x in link if sum(y["dir_id"] == x["dir_id"] for y in link) > 1}
    for x in [x for x in link if x["dir_id"] in twice]:   # (two accounts for one person: neither)
        link.remove(x)
        conflict.append({**x, "directory_id": x.pop("dir_id"), "why": "another account matches the same directory person: neither is linked"})
    new = [{"username": p["username"], "id": p["id"]} for p in people if p.get("id") and p["id"] not in used
           and p["id"] not in held]
    check = hashlib.sha256(json.dumps(sorted((x["sub"], x["dir_id"]) for x in link)).encode()).hexdigest()[:16]
    differ = sum(1 for x in link if x["email_differs"])
    return {"link": link, "already": already, "conflict": conflict, "email_only": email_only, "local": local,
            "duplicate": duplicate, "new": new, "check": check,
            "summary": f"{len(link)} to link{f' ({differ} with another address in the directory: check them)' if differ else ''}, "
                       f"{len(already)} linked already, {len(local)} stay local, {len(conflict) + len(duplicate) + len(email_only)} "
                       f"to look at, {len(new)} new in the directory (they get accounts once the directory is connected)"}


def after(p: dict, copy: dict, admins: set[str], creators: set[str]) -> list[dict]:
    """What the directory would change once the plan's accounts are linked (the engine's own decisions on them)."""
    from .engine import plan_people
    accts = {x["dir_id"]: {"id": x["sub"], "enabled": x["enabled"], "username": x["username"]} for x in p["link"] + p["already"]}
    names = {x["sub"]: x["username"] for x in p["link"] + p["already"]}
    return [{"username": names.get(sub, sub), "change": act, "why": why}
            for act, sub, why in plan_people(accts, copy["people"], copy["roles"], set(), admins, creators, {})]


# ── against Keycloak (call: async (method, path, **kw) -> response, under /admin/realms/poldrix) ─────────────────────
async def _members(call, name: str) -> dict[str, dict]:
    r = await call("GET", f"/group-by-path/{name}")
    if r.status_code != 200:
        return {}
    gid, out, first = r.json()["id"], {}, 0
    while True:
        page = await call("GET", f"/groups/{gid}/members", params={"first": first, "max": 500, "briefRepresentation": "false"})
        if page.status_code != 200:
            raise RuntimeError(f"Keycloak didn't list {name}: {page.status_code}")
        rows = page.json()
        out.update({u["id"]: u for u in rows})
        if len(rows) < 500:
            return out
        first += 500


async def read(call) -> tuple[dict[str, dict], dict[str, set[str]], dict[str, set[str]]]:
    """(accounts {sub: account} of the admins, creators and guests; their kinds {group: {sub}}; the rules' groups {name: {sub}})."""
    members = {k: await _members(call, k) for k in KINDS}
    test = set(await _members(call, "poldrix-test"))
    accounts = {s: a for m in members.values() for s, a in m.items() if s not in test}
    groups: dict[str, set[str]] = {}
    r = await call("GET", "/group-by-path/poldrix-groups")
    if r.status_code == 200:
        kids = await call("GET", f"/groups/{r.json()['id']}/children", params={"max": 1000, "briefRepresentation": "true"})
        for g in (kids.json() if kids.status_code == 200 else []):
            groups[g["name"]] = set(await _members(call, f"poldrix-groups/{g['name']}"))
    return accounts, {k: set(v) for k, v in members.items()}, groups


async def _link(call, x: dict) -> int:
    """The sign-in link: Keycloak's "exists already" counts only when the link there is this account's, to this id."""
    f = await call("POST", f"/users/{x['sub']}/federated-identity/{IDP}",
                   json={"identityProvider": IDP, "userId": x["dir_id"], "userName": x["username"]})
    if f.status_code != 409:
        return f.status_code
    g = await call("GET", f"/users/{x['sub']}/federated-identity")
    mine = g.status_code == 200 and any(i.get("identityProvider") == IDP and i.get("userId") == x["dir_id"] for i in g.json())
    return 204 if mine else 409


async def apply(call, p: dict, check: str) -> list[dict]:
    """Link the plan's accounts (check: the plan's own check value, so what's applied is what was previewed)."""
    if check != p["check"]:
        raise ValueError("The accounts changed since that plan (or the check value is another's): make the plan again and "
                         "apply with its check value.")
    gid = (await call("GET", f"/group-by-path/{GROUP}")).json()["id"]
    loc = await call("GET", "/group-by-path/poldrix-local")
    loc_id = loc.json()["id"] if loc.status_code == 200 else None
    out = []
    for x in p["link"]:
        steps = []
        r = await call("GET", f"/users/{x['sub']}")
        if r.status_code != 200:
            out.append({**x, "ok": False, "why": f"Keycloak: {r.status_code} (Studio may not change this account: use "
                                                  "./poldrix link-directory on the server)"})
            continue
        u = r.json()
        attrs = {**(u.get("attributes") or {}), ATTR: [x["dir_id"]]}
        r = await call("PUT", f"/users/{x['sub']}", json={**{k: u[k] for k in ("username", "email", "firstName", "lastName", "enabled")
                                                              if k in u}, "attributes": attrs})
        steps.append(("dir_id", r.status_code))
        if r.status_code < 300:
            steps.append((GROUP, (await call("PUT", f"/users/{x['sub']}/groups/{gid}")).status_code))
            if loc_id:
                d = await call("DELETE", f"/users/{x['sub']}/groups/{loc_id}")
                steps.append(("poldrix-local", d.status_code if d.status_code != 404 else 204))
            if IDP:
                steps.append(("sign-in", await _link(call, x)))
        bad = [f"{what}: {code}" for what, code in steps if code >= 300]
        why = ("the directory's sign-in for this id is linked to another account already (or this account to another id): "
               "unlink the wrong one in Keycloak's console (Users, Identity provider links), then plan again"
               if ("sign-in", 409) in steps else "Keycloak refused " + ", ".join(bad) + " (Studio may not change this "
               "account: use ./poldrix link-directory on the server)")
        out.append({**x, "ok": not bad, **({"why": why} if bad else {})})
    return out


# ── on the server: python -m app.directory.link export|plan|apply <check> [people.json] (Keycloak admin's password on stdin)
def _admin_call(password: str):
    import httpx
    from .. import config
    base = config.KC_ADMIN
    root = base.split("/admin/")[0]
    tok = {"v": ""}

    async def call(method, path, **kw):
        async with httpx.AsyncClient(timeout=30) as h:
            if not tok["v"]:
                r = await h.post(f"{root}/realms/master/protocol/openid-connect/token",
                                 data={"grant_type": "password", "client_id": "admin-cli", "username": "admin", "password": password})
                if r.status_code != 200:
                    raise SystemExit("Keycloak's admin sign-in failed (KEYCLOAK_ADMIN_PASSWORD in .env)")
                tok["v"] = r.json()["access_token"]
            return await h.request(method, f"{base}{path}", headers={"Authorization": f"Bearer {tok['v']}"}, **kw)
    return call


def _people_file(path: str) -> list[dict]:
    with open(path) as f:
        return _people_json(json.load(f))


def _people_json(d) -> list[dict]:
    """The directory's people: a list, or {"people": [...]} (the test directory's GET /api/people answers a list)."""
    rows = d.get("people", d) if isinstance(d, dict) else d
    return [{"id": r.get("id") or r.get("dir_id"), "username": r.get("username"), "email": r.get("email")} for r in rows]


def _copy_people() -> list[dict]:
    from .. import db
    return [{"id": r["ext_id"], "username": r["username"], "email": r["email"]}
            for r in db.q("select * from dir_people where ext_id is not null and deleted=0")]


async def main(argv: list[str], password: str) -> dict:
    call = _admin_call(password)
    keep = []
    while "--keep" in argv:                   # (usernames that stay local: ./poldrix link-directory keeps the first admin)
        i = argv.index("--keep")
        keep.append(argv[i + 1])
        argv = argv[:i] + argv[i + 2:]
    what = argv[0] if argv else "plan"
    accounts, members, groups = await read(call)
    if what == "export":
        return people_of(accounts, members, groups, keep)
    if "--people" in argv:                    # (./poldrix link-directory: the file's content after the password, on stdin)
        i = argv.index("--people")
        src, argv = argv[i + 1], argv[:i] + argv[i + 2:]
        people = _people_json(json.load(sys.stdin) if src == "-" else json.load(open(src)))
    else:
        people = _people_file(argv[-1]) if len(argv) > 1 and argv[-1].endswith(".json") else _copy_people()
    if not people:
        raise SystemExit("No directory people to match: connect the directory first (DIRECTORY_SOURCE, its first push), "
                         "or give the directory's people as a JSON file")
    p = plan(accounts, people, members, keep)
    from . import copy
    c = copy()
    p["after_linking"] = after(p, c, members.get("poldrix-admins", set()), members.get("poldrix-creators", set())) if c["people"] else []
    if what == "apply":
        if len(argv) < 2:
            raise SystemExit("apply <check>: the check value of the plan you previewed")
        p["applied"] = await apply(call, p, argv[1])
    return p


if __name__ == "__main__":
    pw = sys.stdin.readline().strip()
    try:
        print(json.dumps(asyncio.run(main(sys.argv[1:], pw)), indent=1))
    except ValueError as e:
        raise SystemExit(str(e))
