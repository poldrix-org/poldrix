"""A data product's warranty, measured (docs/data-products.md).

A published version's warranty promises:
- freshness, one of two ways, as its owner picks: by a daily deadline (fresh_at "HH:MM" in the platform's time zone,
  weekdays only or every day): after each deadline, every table has changed since the deadline before it; or by a
  maximum age (fresh_hours): every table's last change is at most that many hours old. A table's last change is its last
  commit that isn't a compaction (as the quality checks' "fresh" reads it), from the catalog's metadata, or a later moment
  it was confirmed current: a pipeline load that found nothing new, a lake view refresh that found nothing it reads changed
  while what it reads was current (current_since);
- quality: checks picked from the ones on its tables (the Quality tab). One whose last run failed breaks it; one that's
  gone too. And/or a minimum quality score (min_score, %): the product's score (its tables' scores averaged,
  qualityscores.py) below it breaks it;
- a stable interface: every published version's columns still in the tables, with their types (a column gone or
  retyped breaks those versions' views).

Every 10 minutes Studio measures each published product: "kept" or "degraded" with what's wrong and since when, or "not
measured" when the version promises nothing measurable. A product that becomes degraded mails its owner once (the
domain's owners when its owner has left the workspace), and the people who asked to hear it on a subscription; it
recovering, once again. The status shows on the product, in the catalog and over MCP.

Its owner leaving: when the owner is no longer in the product's workspace, the domain's owners act for it (alerts,
requests) and are asked to hand it to someone (set_owner).
"""
import asyncio
import datetime as dt
import json
import logging
import time
import urllib.parse
from zoneinfo import ZoneInfo

from . import db, products as pr
from .services import ApiError

log = logging.getLogger("studio.productwarranty")
EVERY = 600
SCHEMA = """
create table if not exists product_status (product_id integer primary key, state text, problems text, since real, checked real,
  owner_left integer default 0, mailed text);
create table if not exists product_watchers (sub_id integer, person_sub text, name text, at real, primary key (sub_id, person_sub));
"""
STATES = {"kept": "Warranty kept", "degraded": "Degraded", "unmeasured": "Stated, not yet measured"}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "changed" not in {r[1] for r in c.execute("pragma table_info(product_status)")}:      # (its stalest table's last change, promised or not)
            c.execute("alter table product_status add column changed real")


# ── the promise ─────────────────────────────────────────────────────────────────────────────────────────────────────
def promise(w: dict) -> dict:
    """What of a warranty can be measured: {"fresh": None | ("deadline", "07:00", weekdays) | ("age", hours), "checks": [ids]}."""
    fresh = None
    mode = (w or {}).get("fresh_mode") or ""
    if mode == "deadline" and _hhmm(w.get("fresh_at")):
        fresh = ("deadline", w["fresh_at"], bool(w.get("weekdays")))
    elif mode == "age":
        try:
            h = float(w.get("fresh_hours") or 0)
        except (TypeError, ValueError):
            h = 0
        if h > 0:
            fresh = ("age", h)
    checks = [int(c) for c in (w or {}).get("checks") or [] if isinstance(c, int) or str(c).isdigit()]
    try:
        least = float((w or {}).get("min_score") or 0)
    except (TypeError, ValueError):
        least = 0
    return {"fresh": fresh, "checks": checks, "min_score": least if 0 < least <= 100 else None}


def _hhmm(s) -> tuple[int, int] | None:
    try:
        h, m = str(s or "").split(":")
        h, m = int(h), int(m)
    except ValueError:
        return None
    return (h, m) if 0 <= h < 24 and 0 <= m < 60 else None


def describe(w: dict) -> str:
    p = promise(w)
    if p["fresh"] is None:
        return ""
    if p["fresh"][0] == "deadline":
        return f"every {'weekday' if p['fresh'][2] else 'day'} by {p['fresh'][1]}"
    return f"never older than {_hours(p['fresh'][1])}"


def _hours(h: float, digits: int | None = None) -> str:
    n = round(h, digits) if digits is not None else h
    return f"{n:g} hour{'' if n == 1 else 's'}"


def deadlines(now: float, at: str, weekdays: bool, tz: str) -> tuple[float, float]:
    """(the last deadline passed, the one before it), as times."""
    h, m = _hhmm(at)
    z = ZoneInfo(tz)
    day = dt.datetime.fromtimestamp(now, z).date()
    found: list[float] = []
    for back in range(0, 15):
        d = day - dt.timedelta(days=back)
        if weekdays and d.weekday() >= 5:
            continue
        t = dt.datetime(d.year, d.month, d.day, h, m, tzinfo=z).timestamp()
        if t <= now:
            found.append(t)
            if len(found) == 2:
                break
    return found[0], found[1]


# ── what the tables say ─────────────────────────────────────────────────────────────────────────────────────────────
async def table_now(catalog: str, schema: str, table: str) -> dict | None:
    """{"columns": [[name, type]], "changed": last non-compaction commit (s) or None} from the catalog, as the platform
    operator; a table shortcut's are its source's, a view's its own columns and its stalest input's change (productviews).
    None: no such table."""
    from . import datagov, productviews, services as svc
    if productviews.is_view(catalog, schema, table):
        return await productviews.now(catalog, schema, table)
    src = datagov.shortcut_source(catalog, schema, table)
    if src:
        catalog, schema, table = src[1]
    lh = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    if not lh:
        return None
    ops = await svc._ops()
    t = await svc._rest(ops, "GET", f"/{lh[0]['warehouse_id']}/namespaces/{urllib.parse.quote(chr(31).join(schema.split('.')), safe='')}"
                                    f"/tables/{urllib.parse.quote(table, safe='')}")
    md = (t or {}).get("metadata")
    if not md:
        return None
    sch = next((x for x in md.get("schemas", []) if x.get("schema-id") == md.get("current-schema-id")), None) or {}
    from . import contracts
    cols = [[f["name"], contracts.spelled(datagov._typ(f.get("type")))] for f in sch.get("fields", [])]
    changed = [s.get("timestamp-ms") for s in md.get("snapshots") or [] if (s.get("summary") or {}).get("operation") != "replace"]
    return {"columns": cols, "changed": await current_since(catalog, schema, table, max(changed) / 1000 if changed else None)}


async def current_since(catalog: str, schema: str, table: str, written: float | None, seen: frozenset = frozenset(), known: dict | None = None) -> float | None:
    """When a table was last known to be current: its last write; or later, a pipeline load of it that succeeded and found
    nothing new (pipelines.table_loads); or, for a lake view, a refresh that found nothing it reads changed, as current as
    what it reads in its own lakehouse that has such a signal (a load, or a lake view): so a failed load upstream still
    shows. Another team's product it reads isn't counted (its own warranty covers it), nor a table no pipeline loads."""
    from . import lakeviews, pipelines
    best = written
    if (load := pipelines.last_load(catalog, schema, table)) and (best is None or load > best):
        best = load
    lv = lakeviews.get(catalog, schema, table)
    key = (catalog, schema, table)
    if not lv or key in seen or lv.get("status") != "success" or not str(lv.get("message") or "").startswith("unchanged") \
            or not lv.get("refreshed_at") or (best is not None and lv["refreshed_at"] <= best):
        return best
    upto = lv["refreshed_at"]
    for c, sch, t in lv["deps"]:
        if c != catalog or sch.startswith("product_") or (not lakeviews.get(c, sch, t) and pipelines.last_load(c, sch, t) is None):
            continue
        known = {} if known is None else known             # (each once: views read each other's inputs again and again)
        if (c, sch, t) not in known:
            known[c, sch, t] = await current_since(c, sch, t, await _written(c, sch, t), seen | {key}, known)
        under = known[c, sch, t]
        if under is None:
            return best
        upto = min(upto, under)
    return upto if best is None or upto > best else best


async def _written(catalog: str, schema: str, table: str) -> float | None:
    """A table's last write that isn't a compaction (None: never written, or no such table)."""
    from . import services as svc
    lh = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    if not lh:
        return None
    t = await svc._rest(await svc._ops(), "GET", f"/{lh[0]['warehouse_id']}/namespaces/{urllib.parse.quote(chr(31).join(schema.split('.')), safe='')}"
                                                f"/tables/{urllib.parse.quote(table, safe='')}")
    snaps = ((t or {}).get("metadata") or {}).get("snapshots") or []
    changed = [x.get("timestamp-ms") for x in snaps if (x.get("summary") or {}).get("operation") != "replace"]
    return max(changed) / 1000 if changed else None


def check_results(ids: list[int]) -> dict[int, dict | None]:
    """{check id: {"name", "ok", "at", "text"} of its last run, or None when the check is gone}."""
    from . import quality
    out: dict[int, dict | None] = {}
    for cid in ids:
        r = db.q("select c.*, t.catalog, t.schema_name, t.table_name from quality_checks c join quality_tables t on t.id=c.table_id where c.id=?", cid)
        if not r:
            out[cid] = None
            continue
        c = {**r[0], "columns": json.loads(r[0]["columns"]), "params": json.loads(r[0]["params"])}
        last = db.q("select at, ok, text from quality_results where check_id=? order by id desc limit 1", cid)
        out[cid] = {"name": f"{r[0]['table_name']}: {quality.describe(c)}", "ok": bool(last[0]["ok"]) if last else None,
                    "at": last[0]["at"] if last else None, "text": last[0]["text"] if last else ""}
    return out


def checks_for(p: dict, tables: list[dict] | None = None) -> list[dict]:
    """The quality checks on a product's tables (a shortcut: its source's), for the owner to pick: [{id, table, text}]."""
    from . import datagov, quality
    out = []
    for t in tables if tables is not None else p["tables"]:
        cat, sch, tab = p["catalog"], t["schema"], t["table"]
        if src := datagov.shortcut_source(cat, sch, tab):
            cat, sch, tab = src[1]
        for r in db.q("select id from quality_tables where catalog=? and schema_name=? and table_name=?", cat, sch, tab):
            out += [{"id": c["id"], "table": t["table"], "text": quality.describe(c)} for c in quality._checks(r["id"])]
    return out


# ── measuring ───────────────────────────────────────────────────────────────────────────────────────────────────────
def judge(p: dict, versions: list[dict], now_tables: dict[str, dict | None], checks: dict[int, dict | None], now: float, tz: str,
          score: float | None = None) -> dict:
    """{"state", "problems": [{"kind", "text", "since"}]} of a product from what its tables and checks say now (pure)."""
    v = versions[0]
    pm = promise(v["warranty"])
    problems: list[dict] = []
    if pm["fresh"] is not None:
        if pm["fresh"][0] == "deadline":
            due, before = deadlines(now, pm["fresh"][1], pm["fresh"][2], tz)
            for t in v["tables"]:
                st = now_tables.get(t["table"])
                if st and (st["changed"] is None or st["changed"] < before):
                    problems.append({"kind": "late", "text": f"{t['table']} has no new data since the deadline before {_clock(due, tz)}", "since": due})
        else:
            hours = pm["fresh"][1]
            for t in v["tables"]:
                st = now_tables.get(t["table"])
                if st and (st["changed"] is None or now - st["changed"] > hours * 3600):
                    age = "never changed" if st["changed"] is None else f"last changed {_hours((now - st['changed']) / 3600, 0)} ago"
                    problems.append({"kind": "late", "text": f"{t['table']}: {age} (promised within {_hours(hours)})",
                                     "since": (st["changed"] or now) + hours * 3600 if st["changed"] else now})
    for cid in pm["checks"]:
        c = checks.get(cid)
        if c is None:
            problems.append({"kind": "check", "text": f"a promised quality check (#{cid}) no longer exists", "since": now})
        elif c["ok"] is False:
            problems.append({"kind": "check", "text": f"quality check failing: {c['name']}" + (f" ({c['text']})" if c["text"] else ""), "since": c["at"] or now})
    if pm["min_score"] is not None and score is not None and score < pm["min_score"]:
        problems.append({"kind": "check", "text": f"quality score {score:g}% is below the promised {pm['min_score']:g}%", "since": now})
    for t in {t["table"] for x in versions for t in x["tables"]}:
        st = now_tables.get(t)
        if st is None:
            problems.append({"kind": "interface", "text": f"{t} is gone", "since": now})
            continue
        have = {n: typ for n, typ in st["columns"]}
        broken: dict[str, list[str]] = {}
        from . import contracts
        for x in versions:
            for vt in x["tables"]:
                if vt["table"] != t:
                    continue
                for n, typ in vt["columns"]:
                    if n not in have:
                        broken.setdefault(f"{n} is gone", []).append(f"{x['major']}.{x['minor']}")
                    elif contracts.kind(have[n]) != contracts.kind(typ):
                        broken.setdefault(f"{n} is {have[n]}, was {typ}", []).append(f"{x['major']}.{x['minor']}")
        for what, vs in broken.items():
            problems.append({"kind": "interface", "text": f"{t}.{what} (versions {', '.join(sorted(set(vs)))})", "since": now})
    return {"state": "degraded" if problems else "kept", "problems": problems}            # (the interface is always measured)


def _clock(t: float, tz: str) -> str:
    return dt.datetime.fromtimestamp(t, ZoneInfo(tz)).strftime("%a %H:%M")


def status(product_id: int) -> dict:
    r = db.q("select * from product_status where product_id=?", product_id)
    if not r:
        return {"state": "", "problems": [], "since": None, "checked": None, "owner_left": False, "changed": None}
    s = dict(r[0])
    s["problems"] = json.loads(s["problems"] or "[]")
    s["owner_left"] = bool(s["owner_left"])
    return s


def shown(p: dict) -> dict:
    """{"state", "label", "problems", "since", "checked", "owner_left"} for pages and MCP."""
    s = status(p["id"])
    v = pr.latest(p["id"])
    if v is None:
        return {**s, "state": "", "label": "", "columns_only": False}
    st = s["state"] or "unmeasured"
    pm = promise(v["warranty"])
    only = not (pm["fresh"] or pm["checks"] or pm["min_score"])      # (its columns and their types: always promised)
    if st == "kept" and only:
        label = "Columns kept, nothing else promised"
    else:
        label = STATES.get(st, st)
    return {**s, "state": st, "label": label, "columns_only": only}


async def owner_left(p: dict) -> bool:
    from . import dataroles
    try:
        roles = await dataroles.workspace_roles(p["project_id"])
    except Exception:                                                # noqa: BLE001 — unknown: not "left"
        return False
    return bool(roles) and f"oidc~{p['owner_sub']}" not in roles


async def measure(p: dict, now: float | None = None) -> dict:
    """Measure one published product, store it, and mail on a change of state. Its status."""
    from . import schedules
    from . import productlife
    now = now or time.time()
    vs = productlife.live(p["id"])                                    # (a retired version's views are gone: nothing to keep)
    if not vs:
        return status(p["id"])
    names = {t["table"]: t for x in vs for t in x["tables"]}
    tables = {}
    for name, t in names.items():
        try:
            tables[name] = await table_now(p["catalog"], t["schema"], t["table"])
        except ApiError as e:
            log.warning("reading %s.%s.%s: %s", p["catalog"], t["schema"], t["table"], e)
            return status(p["id"])                                    # (the catalog didn't answer: no verdict this round)
    score = None
    if promise(vs[0]["warranty"])["min_score"] is not None:
        from . import qualityscores
        score = qualityscores.product({**p, "tables": vs[0]["tables"]})["score"]
    j = judge(p, vs, tables, check_results(promise(vs[0]["warranty"])["checks"]), now, schedules.TZ, score)
    left = await owner_left(p)
    before = status(p["id"])
    since = before["since"] if before["state"] == j["state"] else min([x["since"] for x in j["problems"]] or [now])
    ages = [(tables.get(t["table"]) or {}).get("changed") for t in vs[0]["tables"]]
    db.x("insert or replace into product_status (product_id, state, problems, since, checked, owner_left, mailed, changed) values (?,?,?,?,?,?,?,?)",
         p["id"], j["state"], json.dumps(j["problems"]), since, now, 1 if left else 0, before.get("mailed") or "", min(ages) if ages and all(ages) else None)
    from . import productscore
    productscore.logged(p["id"], j["state"], j["problems"], now)
    if before["state"] and before["state"] != j["state"] and {before["state"], j["state"]} == {"kept", "degraded"}:
        await _tell(p, j, left)
    elif not before["state"] and j["state"] == "degraded":
        await _tell(p, j, left)
    return status(p["id"])


async def _tell(p: dict, j: dict, left: bool):
    """Once per change: the owner (the domain's owners when the owner left), and the people who asked to hear it."""
    from . import config, mailer, people
    if not mailer.enabled():
        return
    try:
        everyone = {x["sub"]: x for x in await people.people()}
        to = set()
        if left:
            d = pr.domain(p)
            to |= {everyone[o["sub"]]["email"] for o in (d or {}).get("owners", []) if everyone.get(o["sub"], {}).get("email")}
        elif everyone.get(p["owner_sub"], {}).get("email"):
            to.add(everyone[p["owner_sub"]]["email"])
        for w in db.q("select w.person_sub from product_watchers w join product_subs s on s.id=w.sub_id where s.product_id=? and s.status='active'", p["id"]):
            if everyone.get(w["person_sub"], {}).get("email"):
                to.add(everyone[w["person_sub"]]["email"])
        if not to:
            return
        link = f"{config.PUBLIC_URL}/products/{p['id']}"
        if j["state"] == "degraded":
            subject = f"{p['name']} is degraded: {j['problems'][0]['text']}"
            text = f"The data product {p['name']} doesn't keep its warranty:\n\n" + "\n".join(f"- {x['text']}" for x in j["problems"]) + f"\n\n{link}\n"
        else:
            subject, text = f"{p['name']} keeps its warranty again", f"The data product {p['name']} keeps its warranty again.\n\n{link}\n"
        await mailer.send(p["project_id"], sorted(to), subject, text)
    except Exception as e:                                           # noqa: BLE001 — the status stands
        log.warning("mailing about %s: %s", p["name"], e)


async def measure_all() -> int:
    n = 0
    for r in db.q("select distinct product_id from product_versions"):
        try:
            p = pr.get(r["product_id"])
        except ApiError:
            continue
        try:
            await measure(p)
            n += 1
        except Exception as e:                                       # noqa: BLE001 — the others go on
            log.warning("measuring %s: %s", p["name"], e)
    return n


async def loop():
    await asyncio.sleep(120)
    while True:
        try:
            await measure_all()
        except Exception as e:                                       # noqa: BLE001
            log.warning("measuring products: %s", e)
        try:
            from . import productlife, productscore
            await productlife.tick()                                 # (deprecation reminders, retirements on their date)
            await productscore.refresh()                             # (what's built on products, at most hourly)
        except Exception as e:                                       # noqa: BLE001
            log.warning("products' life and scorecard: %s", e)
        await asyncio.sleep(EVERY)


# ── who hears it, who owns it ───────────────────────────────────────────────────────────────────────────────────────
def watch(sub: dict, user, on: bool):
    if on:
        db.x("insert or replace into product_watchers values (?,?,?,?)", sub["id"], user.sub, getattr(user, "name", "") or user.username, time.time())
    else:
        db.x("delete from product_watchers where sub_id=? and person_sub=?", sub["id"], user.sub)


def watching(sub_id: int, sub: str) -> bool:
    return bool(db.q("select 1 from product_watchers where sub_id=? and person_sub=?", sub_id, sub))


def may_hand_over(user, p: dict) -> bool:
    """Its owner, or one of the domain's owners."""
    return user.sub == p["owner_sub"] or "owner" in pr._domain_roles(user, p)


def set_owner(p: dict, person: dict) -> dict:
    db.x("update products set owner_sub=?, owner_name=? where id=?", person["sub"], person.get("name") or person.get("username") or person["sub"], p["id"])
    db.x("update product_status set owner_left=0 where product_id=?", p["id"])
    return pr.get(p["id"])


CHASE_SUBS, CHASE_DAYS = 3, 60


def to_do(user) -> list[dict]:
    """Products needing this person: degraded ones they own (or act for), ones they own without being
    in the workspace, ones in their domains whose owner left it, and, for
    the domain's owners and stewards, products many rely on (CHASE_SUBS or more subscribers) still uncertified
    CHASE_DAYS after they were first published, and public ones whose certification ran out."""
    from . import datagov
    roles = datagov.roles_of(user.sub)
    mine_dom = {did for did, r in roles.items() if "owner" in r}
    certifies = {did for did, r in roles.items() if r & {"owner", "steward"}}
    out = []
    if certifies:
        n_subs = {r["product_id"]: r["n"] for r in db.q("select product_id, count(*) n from product_subs where status='active' group by product_id")}
        first = {r["product_id"]: r["at"] for r in db.q("select product_id, min(at) at from product_versions group by product_id")}
        for p in pr.all_products():
            if p["id"] not in first or (d := pr.domain(p)) is None or d["id"] not in certifies or pr.certified(p):
                continue
            c = pr.cert(p)
            if p.get("public") and c["state"] == "certified":
                out.append({"product": p, "why": f"certification ran out on {c['until']}: certify it again (it's public)", "kind": "certify"})
            elif n_subs.get(p["id"], 0) >= CHASE_SUBS and time.time() - first[p["id"]] >= CHASE_DAYS * 86400:
                out.append({"product": p, "why": f"{n_subs[p['id']]} workspaces subscribe, and it isn't certified: certify it", "kind": "certify"})
    try:                                                              # (views that can't run as the workspace: productdefiner.py)
        from . import productdefiner
        for p in pr.all_products():
            d = pr.domain(p)
            if p["owner_sub"] != user.sub and not (d is not None and d["id"] in mine_dom):
                continue
            if probs := productdefiner.problems(p):
                live = bool(db.q("select 1 from product_subs where product_id=? and status='active' and coalesce(runs_as, '') <> 'definer' limit 1", p["id"]))
                out.append({"product": p, "kind": "access",
                            "why": ("SUBSCRIBERS STILL READ THE TABLES UNDERNEATH: " if live else "") + f"its views can't run as the workspace "
                                   f"({probs[0]['version']} {probs[0]['view']}): {probs[0]['problem']}"})
    except Exception as e:                                            # noqa: BLE001 — (not set up)
        log.warning("products' views in the to-do: %s", e)
    for r in db.q("select * from product_status where state='degraded' or owner_left=1"):
        try:
            p = pr.get(r["product_id"])
        except ApiError:
            continue
        d = pr.domain(p)
        acting = bool(r["owner_left"]) and d is not None and d["id"] in mine_dom
        if r["owner_left"] and p["owner_sub"] == user.sub:
            out.append({"product": p, "why": "you own it but aren't in its workspace: ask to join it, or have it handed over", "kind": "owner"})
        elif r["owner_left"] and acting:
            out.append({"product": p, "why": "owner isn't in its workspace any more: hand it to someone", "kind": "owner"})
        if r["state"] == "degraded" and ((p["owner_sub"] == user.sub and not r["owner_left"]) or acting):
            out.append({"product": p, "why": json.loads(r["problems"] or "[]")[0]["text"] if r["problems"] else "degraded", "kind": "degraded"})
    return out
