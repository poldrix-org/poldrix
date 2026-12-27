"""What a person looks after, and handing it to someone else (Configuration › People): the tables they own or are steward of,
their data products, and their roles in domains.

Handing over goes table by table and product by product through what their own pages use (datagov.name_people,
productsubs.decides and productwarranty.set_owner), with those pages' checks and an audit entry for each, refused ones too. Of
someone who left (their account is disabled or gone, asked of Keycloak each time) a platform admin hands over everything: nobody
else may be there to do it, and the audit entry says it was done as platform admin. That's for this page only: it gives no right to
certify, to answer subscribers or to name owners elsewhere. Of someone who can still sign in, a platform admin who may not name a
table's owner on its page may not here either, and the page says so before anything changes. Roles in domains stay where they're
given: the domain's page, or the group they come from."""
import asyncio
import hashlib
import json

from . import audit, datagov, db, people
from .services import ApiError

NAMED = audit.NAMES["POST /governance/t/{pid}/{catalog}/{schema}/{table}/people"]
HANDED = "Handed a data product to someone"             # (as the product's page calls it)
_LIVE = "project_id not in (select project_id from recycle where kind='workspace')"


def counts() -> dict[str, dict[str, int]]:
    """{person's id: {"owner": tables, "steward": tables, "products": n, "domains": n}} for everyone who looks after something."""
    out: dict[str, dict[str, int]] = {}
    for what, sql in (("owner", f"select owner_sub sub, count(*) n from asset_info where owner_sub is not null and ref like 'table:%' and {_LIVE} group by owner_sub"),
                      ("steward", f"select steward_sub sub, count(*) n from asset_info where steward_sub is not null and ref like 'table:%' and {_LIVE} group by steward_sub"),
                      ("products", f"select owner_sub sub, count(*) n from products where owner_sub is not null and {_LIVE} group by owner_sub"),
                      ("domains", "select sub, count(*) n from domain_people where domain_id in (select id from domains) group by sub")):
        for r in db.q(sql):
            if r["sub"]:
                out.setdefault(r["sub"], {"owner": 0, "steward": 0, "products": 0, "domains": 0})[what] = r["n"]
    return out


def _n(n: int, one: str) -> str:
    return f"{n} {one}{'' if n == 1 else 's'}"


def words(c: dict[str, int] | None) -> str:
    """"14 tables, 2 products, steward of 3 tables"; "" for nothing."""
    c = c or {}
    return ", ".join(x for x in (c.get("owner") and _n(c["owner"], "table"), c.get("products") and _n(c["products"], "product"),
                                 c.get("steward") and f"steward of {_n(c['steward'], 'table')}", c.get("domains") and _n(c["domains"], "domain role")) if x)


def _kept_names() -> dict[str, str]:
    """{id: name} as kept next to what they look after: for someone whose account is gone."""
    out = {}
    for sql in ("select owner_sub sub, owner_name name from asset_info where owner_sub is not null group by owner_sub",
                "select steward_sub sub, steward_name name from asset_info where steward_sub is not null group by steward_sub",
                "select owner_sub sub, owner_name name from products where owner_sub is not null group by owner_sub", "select sub, name from domain_people group by sub"):
        for r in db.q(sql):
            if r["name"]:
                out.setdefault(r["sub"], r["name"])
    return out


async def with_counts(everyone: list[dict]) -> list[dict]:
    """The People page's rows: each with what they look after ("after"; of someone who left "still", what is in their name, and "also", their other roles). Who can't
    sign in any more and still looks after something comes first, also someone whose account is gone."""
    n, known = counts(), {p["sub"] for p in everyone}
    admins = {r["sub"] for r in db.q("select sub from platform_admins")}
    names, gate = _kept_names(), asyncio.Semaphore(8)

    async def deleted(sub):                              # (only when Keycloak says so: not when it doesn't answer)
        async with gate:
            try:
                return sub, (await people._kc("GET", f"/users/{sub}")).status_code == 404
            except Exception:                            # noqa: BLE001
                return sub, False
    gone = [s for s, is_gone in await asyncio.gather(*(deleted(s) for s in sorted(set(n) - known - admins)[:50] if people._is_sub(s))) if is_gone]
    rows = [{**p, "gone": False} for p in everyone] + [{"sub": s, "name": names.get(s) or s[:8], "email": "", "enabled": False, "gone": True} for s in gone]
    for p in rows:
        c = n.get(p["sub"])
        own = {k: v for k, v in (c or {}).items() if k in ("owner", "products")}
        still = words(own) or words(c)
        p["after"], p["still"] = words(c), "" if p["enabled"] else still
        p["also"] = words({k: v for k, v in (c or {}).items() if k not in own}) if p["still"] and still != words(c) else ""
    return sorted(rows, key=lambda p: not p["still"])


async def name_of(sub: str) -> dict:
    """{name, email, enabled, gone} of the person whose things these are."""
    p = next((p for p in await people.people() if p["sub"] == sub), None)
    if p:
        return {"sub": sub, "name": p["name"] or p["email"], "email": p["email"], "enabled": p["enabled"], "listed": True}
    known = await people.label(sub)
    return {"sub": sub, "name": known[0] if known else _kept_names().get(sub) or sub[:8], "email": known[1] if known else "", "enabled": bool(known), "listed": False}


async def left(sub: str) -> bool:
    """Their account is disabled or gone. Only when Keycloak says so: no answer is no."""
    if not people._is_sub(sub):
        return False
    try:
        r = await people._kc("GET", f"/users/{sub}")
        return r.status_code == 404 or (r.status_code == 200 and r.json().get("enabled") is False)
    except Exception:                                    # noqa: BLE001
        return False


async def plan(user, sub: str) -> dict:
    """What is in this person's name now, each with whether `user` may hand it over (else why not; "as_admin": only because they
    left and `user` is a platform admin), and a fingerprint of the list."""
    from . import products as pr, productsubs, recycle
    from .directory import engine
    binned = recycle.workspaces()
    names = await datagov.workspace_names()
    may: dict[tuple, bool] = {}
    gone = getattr(user, "kind", "") == "admin" and await left(sub)
    tables = []
    for r in db.q(f"select project_id, ref, owner_sub, steward_sub from asset_info where (owner_sub=? or steward_sub=?) and ref like 'table:%' and {_LIVE} order by project_id, ref", sub, sub):
        dom = datagov.table_domain(r["project_id"], r["ref"])
        key = (r["project_id"], dom["id"] if dom else None)
        if key not in may:                               # (the same answer for every table of a workspace in one domain)
            may[key] = datagov.may_assign(await datagov.powers(user, r["project_id"], r["ref"]))
        tables.append({"pid": r["project_id"], "workspace": names.get(r["project_id"], ""), "ref": r["ref"], "name": r["ref"].removeprefix("table:"), "domain": dom["name"] if dom else "",
                       "roles": [k for k in ("owner", "steward") if r[f"{k}_sub"] == sub], "may": may[key] or gone, "as_admin": gone and not may[key]})
    tables.sort(key=lambda t: (t["workspace"].lower(), t["name"]))
    prods = []
    for p in pr.all_products():
        if p["owner_sub"] == sub and p["project_id"] not in binned:
            d = pr.domain(p)
            own = await productsubs.decides(user, p)
            prods.append({"id": p["id"], "name": p["name"], "pid": p["project_id"], "workspace": names.get(p["project_id"], ""), "domain": d["name"] if d else "",
                          "may": own or gone, "as_admin": gone and not own})
    roles = [{"id": d["id"], "domain": d["name"], "role": role, "group": engine.giving_group(d["id"], sub, role)}
             for d in datagov.domains() for role in ("owner", "steward") if any(p["sub"] == sub for p in d[f"{role}s"])]
    mark = hashlib.sha256(json.dumps([sub, [(t["pid"], t["ref"], t["roles"]) for t in tables], [p["id"] for p in prods]]).encode()).hexdigest()[:24]
    refused: dict[tuple, dict] = {}                      # (what this person can't hand over, by workspace and domain: who can)
    for kind, things in (("tables", tables), ("products", prods)):
        for x in things:
            if not x["may"]:
                refused.setdefault((x["workspace"] or "a workspace", x["domain"], x["pid"]), {"tables": 0, "products": 0})[kind] += 1
    return {"tables": tables, "products": prods, "roles": roles, "mark": mark,
            "can": sum(t["may"] for t in tables) + sum(p["may"] for p in prods), "as_admin": sum(x["as_admin"] for x in tables + prods),
            "refused": [{"workspace": w, "domain": d, "pid": pid, "what": " and ".join(_n(v[k], k[:-1]) for k in ("tables", "products") if v[k]), "products": v["products"]}
                        for (w, d, pid), v in sorted(refused.items())]}


async def receiver(sub: str, text: str) -> dict:
    """The person it goes to: someone else, who can sign in."""
    who = await datagov.person(text)
    if who["sub"] == sub:
        raise ApiError("That's the same person: pick someone else.")
    p = next((p for p in await people.people() if p["sub"] == who["sub"]), None)
    if p and not p["enabled"]:
        raise ApiError(f"{datagov.label(who)} is disabled: pick someone who can sign in.")
    return who


async def hand_over(user, sub: str, to: str, mark: str) -> dict:
    """Give what's in this person's name to someone else: {"to", "done": how many, "failed": {why: [names]}, "roles"}. `mark`: plan()'s, of the
    list that was looked at; another list by now changes nothing."""
    from . import products as pr, productsubs, productwarranty
    who, now = await receiver(sub, to), await plan(user, sub)
    if now["mark"] != mark:
        raise ApiError("What they look after has changed since you looked: nothing was handed over. Look again.")
    if not now["tables"] and not now["products"]:
        raise ApiError("There's nothing in their name to hand over.")
    done, failed = {"tables": 0, "products": 0}, {}
    name = datagov.label(who)
    for t in now["tables"]:
        target, said = " / ".join(t["name"].split(".", 2)), {"person": to.strip(), "role": ", ".join(t["roles"]), **({"as": "platform admin"} if t["as_admin"] else {})}
        try:
            p, info = await datagov.powers(user, t["pid"], t["ref"]), datagov.info(t["pid"], t["ref"])
            mine = [k for k in t["roles"] if info[f"{k}_sub"] == sub]          # (someone else named meanwhile stays)
            if not mine:
                raise ApiError("It's in someone else's name by now.")
            if t["as_admin"]:                            # (they left: plan() asked just now)
                p = {**p, "admin": True}
            await datagov.name_people(user, t["pid"], t["ref"], p, info, keep_empty=True, **{k: who for k in mine})
            audit.record(user.username, user.sub, "studio", NAMED, t["pid"], target, detail=said)
            done["tables"] += 1
        except ApiError as e:
            audit.record(user.username, user.sub, "studio", NAMED, t["pid"], target, ok=False, detail={**said, "error": str(e)})
            failed.setdefault(str(e), []).append(t["name"])
    for x in now["products"]:
        said = {"product": x["name"], "to": name, **({"as": "platform admin"} if x["as_admin"] else {})}
        try:
            p = pr.get(x["id"])
            if p["owner_sub"] != sub:
                raise ApiError("It's in someone else's name by now.")
            if not x["as_admin"] and not await productsubs.decides(user, p):
                raise ApiError("Its owner, or the domain's owners, hand it to someone else.")
            productwarranty.set_owner(p, who)
            audit.record(user.username, user.sub, "studio", HANDED, pid=x["pid"], detail=said)
            done["products"] += 1
        except ApiError as e:
            audit.record(user.username, user.sub, "studio", HANDED, pid=x["pid"], ok=False, detail={**said, "error": str(e)})
            failed.setdefault(str(e), []).append(x["name"])
    return {"to": name, "done": " and ".join(_n(done[k], k[:-1]) for k in done if done[k]), "failed": failed}
