"""Who an incident touches: what reads its table directly (lineage), as far as the person looking may see it, and telling the
owners of those things, once somebody confirms.

- Lake views and tables written from it, semantic models, data agents, reports (Superset knows which charts use the table's
  dataset) and published data products that show it or are built on it, with how each depends on it.
- An item of a workspace the person isn't in is only counted: neither its name nor its owner is shown, and they aren't told.
  Published data products are everybody's to see.
- Telling: each owner gets one mail that names their items and the checks that fail, no data. Mail goes by the item's
  workspace (mailer.send: its members only, its daily limit)."""
import asyncio
import json
import logging
import time

from . import config, datagov, db, governance, lakefiles, openlineage, products, productviews, reports
from .services import ApiError

log = logging.getLogger("studio.qualityaffected")
KINDS = {"product": "data product", "report": "report", "semantic": "semantic model", "agent": "data agent", "lakeview": "lake view", "table": "table"}


async def of(user, i: dict, visible: set[str]) -> dict:
    """{"items": [{kind, name, how, url, pid, owner_sub, owner}], "hidden": n, "reports": False when Superset didn't answer}."""
    names = (i["catalog"], i["schema_name"], i["table_name"])
    full = ".".join(names)
    found: list[dict] = _products(names)
    dashboards = await _reports(user, names)
    found += dashboards or []
    for m in db.q("select id, project_id, name, definition, updated_by from semantic_models"):
        if full in {str(t.get("table")) for t in _json(m["definition"], {}).get("tables") or [] if isinstance(t, dict)}:
            found.append({"kind": "semantic", "name": m["name"], "how": "reads this table live", "pid": m["project_id"], "url": f"/w/{m['project_id']}/models/{m['id']}", "username": m["updated_by"]})
    for a in db.q("select id, project_id, name, tables, created_by from agents"):
        if full in _json(a["tables"], []):
            found.append({"kind": "agent", "name": a["name"], "how": "reads this table live", "pid": a["project_id"], "url": f"/w/{a['project_id']}/agents/{a['id']}", "username": a["created_by"]})
    views = set()
    for v in db.q("select catalog, schema_name, name, deps, refreshed_at from lake_views where deps like ?", f"%{names[2]}%"):
        if list(names) in _json(v["deps"], []):
            to = (v["catalog"], v["schema_name"], v["name"])
            views.add(to)
            found.append({"kind": "lakeview", "how": "refreshed from it", "at": v["refreshed_at"], **_table(to)})
    wrote: dict[tuple, dict] = {}
    for w in openlineage.out_of(*names):                                  # (the last writer first)
        to = (w["out_catalog"], w["out_schema"], w["out_table"])
        if w["out_schema"] and to != names and to not in views:
            wrote.setdefault(to, w)
    for to, w in wrote.items():
        found.append({"kind": "table", "how": f"written by {_writer(w, visible)}", **_table(to)})
    out = [x for x in found if x["kind"] == "product" or x["pid"] in visible]
    return {"items": out, "hidden": len(found) - len(out), "reports": dashboards is not None}


def _json(text, empty):
    try:
        return json.loads(text or "null") or empty
    except ValueError:
        return empty


def _table(to: tuple[str, str, str]) -> dict:
    pid = lakefiles.project_of(to[0]) or ""
    info = datagov.info(pid, datagov.table_ref(*to)) if pid else {}
    who = "owner" if info.get("owner_sub") else "steward"
    return {"name": ".".join(to), "pid": pid, "url": f"/w/{pid}/lh/{to[0]}?schema={to[1]}&table={to[2]}", "owner_sub": info.get(f"{who}_sub"), "owner": info.get(f"{who}_name") or ""}


def _writer(w: dict, visible: set[str]) -> str:
    if w["via_kind"] == "pipeline":
        p = w["via"].partition(":")[0]
        r = db.q("select project_id from pipelines where id=?", int(p)) if p.isdigit() else []
        if r and r[0]["project_id"] not in visible:
            return "a pipeline of another workspace"
    return governance.via_label(w["via_kind"], w["via"]).removeprefix("pipeline ")


def _products(names: tuple[str, str, str]) -> list[dict]:
    subs = {r["product_id"]: r["n"] for r in db.q("select product_id, count(distinct to_pid) as n from product_subs where status='active' group by product_id")}
    out = []
    for p in products.all_products():
        if p["catalog"] != names[0]:
            continue
        v = products.latest(p["id"])
        if v is None:                                                      # (a draft: nobody reads it yet)
            continue
        shows = any((t["schema"], t["table"]) == names[1:] for t in v["tables"])
        if shows or tuple(x.lower() for x in names[1:]) in productviews.reach(p, v["tables"])["tables"]:
            n = subs.get(p["id"], 0)
            how = f"{n} workspace{'' if n == 1 else 's'} subscribe{'s' if n == 1 else ''}" if n else "nobody subscribes yet"
            out.append({"kind": "product", "name": p["name"], "how": how, "pid": p["project_id"], "url": f"/products/{p['slug']}", "owner_sub": p.get("owner_sub"), "owner": p.get("owner_name") or ""})
    return out


async def _reports(user, names: tuple[str, str, str]) -> list[dict] | None:
    """The reports with a chart on this table; None when Superset didn't answer."""
    from . import nativereports as nr
    target_ref = ".".join(names).lower()
    nr._ensure_tables()
    ids: set[int] = {r["dashboard_id"] for r in db.q("select distinct dashboard_id from native_charts where lower(table_ref)=?", target_ref)}
    sets = db.q("select distinct dataset_id from datasets where catalog=? and schema_name=? and table_name=?", *names)
    if sets:
        try:
            async with asyncio.timeout(8), reports.Superset(user) as sc:
                for d in sets:
                    r = await sc.call("GET", f"/api/v1/dataset/{d['dataset_id']}/related_objects")
                    ids |= {x["id"] for x in ((r or {}).get("dashboards") or {}).get("result") or []}
        except Exception as e:                                                 # noqa: BLE001 — the rest still shows
            log.info("reports on %s: %s", ".".join(names), e)
            if not ids:
                return None
    if not ids:
        return []
    return [{"kind": "report", "name": r["title"], "how": "reads this table live", "pid": r["project_id"], "url": f"/w/{r['project_id']}/report/{r['dashboard_id']}", "username": r["created_by"]}
            for r in db.q("select * from reports order by title") if r["dashboard_id"] in ids]


async def named(items: list[dict], visible: set[str], but: str = "") -> int:
    """Give each item the name of who answers for it ("answers": its owner, or who made it; "" when nobody does). How many people that is, without
    the one who asks and those who can't sign in any more."""
    from . import people, shownames
    keys = [x.get("owner_sub") or x.get("username") or "" for x in items]
    try:
        spaces = {k: v for k, v in (await datagov.workspace_names()).items() if k in visible}
    except ApiError:
        spaces = {}
    said = await shownames.of(set(keys), spaces)
    for x, k in zip(items, keys):
        x["answers"] = x.get("owner") if x.get("owner") and said.get(k, k) == k else said.get(k, "")
    try:
        everyone = {k: p["sub"] for p in await people.people() if p.get("enabled", True) for k in (p["sub"], p.get("username")) if k}
    except Exception:                                                      # noqa: BLE001 — (Keycloak away: the names still show)
        everyone = {k: k for k in keys if k}
    return len({everyone[k] for k in keys if k in everyone} - {but})


def message(i: dict, items: list[dict]) -> str:
    """What to paste in a chat where there is no mail: the checks that fail and the items, with who answers for each. No data."""
    return (f"Checks fail on {i['catalog']}.{i['schema_name']}.{i['table_name']}, and these use it:\n"
            + "\n".join(f"- {KINDS[x['kind']]} {x['name']}{' (' + x['answers'] + ')' if x.get('answers') else ''}: {config.PUBLIC_URL}{x['url']}" for x in items)
            + "\n\nWhat fails:\n" + "\n".join(f"- {c['title']}" for c in i["checks"] if c["failing"])
            + f"\n\nThe incident (for members of its workspace): {config.PUBLIC_URL}/w/{i['project_id']}/quality/incidents/{i['id']}")


# ── telling their owners ────────────────────────────────────────────────────────────────────────────────────────────
async def owners(items: list[dict], but: str = "") -> dict:
    """{"tell": [{sub, name, items}], "nobody": [items without an owner that can be mailed]}, each person once; but: the one who asks."""
    from . import people
    everyone = await people.people()
    by_sub, by_name = {x["sub"]: x for x in everyone}, {x["username"]: x for x in everyone if x["username"]}
    tell: dict[str, dict] = {}
    nobody = []
    for x in items:
        p = by_sub.get(x["owner_sub"]) if x.get("owner_sub") else by_name.get(x.get("username") or "")
        if p and p["sub"] == but:
            continue
        if not p or not p.get("email") or not p.get("enabled", True):
            nobody.append(x)
            continue
        tell.setdefault(p["sub"], {"sub": p["sub"], "name": p["name"], "email": p["email"], "items": []})["items"].append(x)
    return {"tell": sorted(tell.values(), key=lambda t: t["name"].lower()), "nobody": nobody}


async def tell(user, i: dict, visible: set[str], subs: set[str], note: str = "") -> dict:
    """Mail the owners the person confirmed (subs), as far as they still own something affected. {"sent": [names], "failed": [(name, why)]}."""
    from . import mailer
    if not mailer.enabled():
        raise ApiError("Email isn't set up on this platform, so nothing was sent.")
    if i["state"] == "closed":
        raise ApiError("This incident is closed.")
    to = [t for t in (await owners((await of(user, i, visible))["items"], user.sub))["tell"] if t["sub"] in subs]
    if not to:
        raise ApiError("Nobody to tell: choose at least one owner.")
    me, note = user.name or user.username, " ".join(str(note or "").split())[:500]
    wrong = [f"- {c['title']}" for c in i["checks"] if c["failing"]]
    table = f"{i['catalog']}.{i['schema_name']}.{i['table_name']}"
    sent, failed = [], []
    for t in to:
        mine = "\n".join(f"- {KINDS[x['kind']]} {x['name']}: {config.PUBLIC_URL}{x['url']}" for x in t["items"])
        text = (f"{me} asked to let you know: checks fail on {table}, and something of yours uses it.\n\nYours:\n{mine}\n\nWhat fails:\n" + "\n".join(wrong)
                + (f"\n\n{me} adds: {note}" if note else "")
                + f"\n\nThe incident (for members of its workspace): {config.PUBLIC_URL}/w/{i['project_id']}/quality/incidents/{i['id']}\n")
        try:
            await mailer.send(t["items"][0]["pid"], [t["email"]], f"Data quality: {i['table_name']}, which you use, has failing checks", text)
            sent.append(t["name"])
        except ApiError as e:
            failed.append((t["name"], str(e)))
    if sent:
        db.x("update quality_incidents set told_at=?, told_by=? where id=?", time.time(), me, i["id"])
    return {"sent": sent, "failed": failed}
