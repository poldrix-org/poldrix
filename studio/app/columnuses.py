"""A column's origin and uses, for its row on the Columns tab: what it's made of, and the views, measures, checks, products, agents
and reports that use it (columnlineage.py, as over MCP; the reports from their charts, reportnumbers.py).

Names only as far as the person may see them: what is in a workspace they aren't in is a count."""
import asyncio
import json
import logging
from urllib.parse import quote

from . import columnlineage, db, lakefiles, products, productsubs, reportnumbers, tablestate
from .services import ApiError

log = logging.getLogger("studio.columnuses")
MOST = 25                # uses named
REPORTS = 12             # reports whose charts are looked at


def _link(table: str, tab: str = "columns") -> str:
    cat, sch, tab_ = table.split(".", 2)
    return f"/w/{lakefiles.project_of(cat)}/lh/{cat}?schema={quote(sch)}&table={quote(tab_)}#{tab}"


def _views() -> set[str]:
    return {f"{r['catalog']}.{r['schema_name']}.{r['name']}".lower() for r in db.q("select catalog, schema_name, name from lake_views")}


async def of(user, catalog: str, schema: str, table: str, column: str, visible: set[str]) -> dict:
    """{"column", "made": [{name, how, url}], "made_hidden", "made_unknown", "used": [the same], "more", "hidden", "reports": False when
    Superset didn't answer}."""
    me = f"{catalog}.{schema}.{table}".lower()
    if not columnlineage.TARGET_RE.match(f"{me}.{column}"):
        raise ApiError("What uses a column with such a name can't be looked up.")
    x = await asyncio.to_thread(columnlineage.lineage_of, f"{me}.{column}", allowed_projects=visible, needs=False)
    views, down = _views(), x["downstream"]
    short = lambda t: t.split(".", 1)[1] if t.startswith(f"{catalog.lower()}.") else t                                   # noqa: E731
    made = []
    for u in x["upstream_columns"]:
        how = "lake view" if u["table"] in views else ""
        if not how:
            src = tablestate._source(u["table"], visible, True)
            how = f"landed from {src['name']}" if src else "table"
        made.append({"name": short(u["table"]) + (f".{u['column']}" if u["column"] != "*" else ""), "how": how, "url": _link(u["table"])})

    used, seen = [], set()
    for d in sorted(down["downstream_columns"], key=lambda d: d["hop"]):
        if d["table"] not in seen:
            seen.add(d["table"])
            used.append({"name": short(d["table"]), "how": "lake view" + (", filters or joins on it" if d["kind"] == "filter" else ""), "url": _link(d["table"])})
    for d in down["downstream_tables_unparsed"]:
        used.append({"name": short(d["table"]), "how": "table written from it; which columns it takes isn't known", "url": _link(d["table"])})
    models: dict[int, dict] = {}
    for s in down["semantic_models"]:
        m = models.setdefault(s["model_id"], {"name": s["name"], "url": f"/w/{s['project_id']}/models/{s['model_id']}", "items": []})
        what = "a relationship" if s["item_kind"] == "relationship" else s["item_name"]
        if what not in m["items"]:
            m["items"].append(what)
    used += [{"name": m["name"], "how": "semantic model: " + ", ".join(m["items"][:6]) + (f" and {len(m['items']) - 6} more" if len(m["items"]) > 6 else ""), "url": m["url"]} for m in models.values()]
    carries = {me: {column.lower()}}                         # the tables that carry the column on, with what it's called there
    for d in down["downstream_columns"]:
        carries.setdefault(d["table"], set()).add(d["column"])
    used += await _products(user, down["data_products"], carries)
    reports, hidden = await _reports(user, {t: c for t, c in carries.items() if lakefiles.project_of(t.split(".")[0]) in visible}, visible)
    used += reports or []
    used += [{"name": a["name"], "how": "data agent, reads the table", "url": f"/w/{a['project_id']}/agents/{a['agent_id']}"} for a in down["data_agents"]]
    used += [{"name": q["description"], "how": "check" + (f" on {short(q['table'])}" if q["table"] != me else ""), "url": _link(q["table"], "quality")} for q in down["quality_checks"]]
    return {"column": column, "made": made[:MOST], "made_hidden": x["upstream_hidden"], "made_unknown": x["upstream_unknown"],
            "used": used[:MOST], "more": max(0, len(used) - MOST), "hidden": down["hidden"] + hidden, "reports": reports is not None}


async def _products(user, hits: list[dict], carries: dict[str, set[str]]) -> list[dict]:
    """The data products that show the column (or one made of it): not those that publish the table without it."""
    out = {}
    for h in hits:
        if h["product_id"] in out:
            continue
        p = next((p for p in products.all_products() if p["id"] == h["product_id"]), None)
        if not p:
            continue
        shown = next((t.get("columns") for t in p["tables"] if f"{p['catalog']}.{t['schema']}.{t['table']}".lower() == h["table"]), None)
        cols = carries.get(h["table"], {"*"})
        if shown and "*" not in cols and not cols & {str(c[0] if isinstance(c, list) else c).lower() for c in shown}:
            continue
        how = "data product"
        if (await products.powers(user, p))["see_draft"] or await productsubs.decides(user, p):
            n = len({s["to_pid"] for s in productsubs.of_product(p["id"], ("active",))})
            how += f", {n} workspace{' subscribes' if n == 1 else 's subscribe'}" if n else ", no subscribers yet"
        out[h["product_id"]] = {"name": h["name"], "how": how, "url": f"/products/{h['product_id']}"}
    return list(out.values())


async def _reports(user, carries: dict[str, set[str]], visible: set[str]) -> tuple[list[dict] | None, int]:
    """The reports with a chart on the column, and how many more are in workspaces the person isn't in; None when Superset didn't answer."""
    from . import nativereports as nr, reports as rpt
    known = {r["dashboard_id"]: r for r in db.q("select * from reports order by title")}
    out, hidden = [], 0
    seen_ids: set[int] = set()
    # Native reports: read directly from SQLite in <1 ms
    nr._ensure_tables()
    for did, row in known.items():
        if not nr.is_native(did):
            continue
        forms, tbls = nr.forms_and_tables(did)
        hit = [c["name"] or "a chart" for c in forms
               if (t := (tbls.get(reportnumbers.dataset_of(c["form"])) or "").lower()) in carries
               and reportnumbers.columns(c["form"]) & carries[t]]
        if not hit:
            continue
        seen_ids.add(did)
        if row["project_id"] not in visible:
            hidden += 1
            continue
        out.append({"name": row["title"], "how": f"report: {', '.join(hit[:3])}" + (f" and {len(hit) - 3} more" if len(hit) > 3 else ""), "url": f"/w/{row['project_id']}/report/{did}"})

    sets = {r["dataset_id"]: t for r in db.q("select distinct dataset_id, catalog, schema_name, table_name from datasets where lower(catalog || '.' || schema_name || '.' || table_name) "
                                             "in (select value from json_each(?))", json.dumps(sorted(carries)))
            if (t := f"{r['catalog']}.{r['schema_name']}.{r['table_name']}".lower()) in carries}
    if not sets:
        return out, hidden
    try:
        async with asyncio.timeout(10), rpt.Superset(user) as sc:
            rel = await asyncio.gather(*(sc.call("GET", f"/api/v1/dataset/{d}/related_objects") for d in list(sets)[:REPORTS]))
            ids = sorted(({x["id"] for r in rel for x in ((r or {}).get("dashboards") or {}).get("result") or []} & set(known)) - seen_ids)[:REPORTS]
            for i, charts in zip(ids, await asyncio.gather(*(sc.forms(i) for i in ids))):
                hit = [c["name"] or "a chart" for c in charts if (t := sets.get(reportnumbers.dataset_of(c["form"]))) and reportnumbers.columns(c["form"]) & carries[t]]
                if not hit:
                    continue
                if known[i]["project_id"] not in visible:
                    hidden += 1
                    continue
                out.append({"name": known[i]["title"], "how": f"report: {', '.join(hit[:3])}" + (f" and {len(hit) - 3} more" if len(hit) > 3 else ""), "url": f"/w/{known[i]['project_id']}/report/{i}"})
    except Exception as e:                                    # noqa: BLE001 — the rest still shows
        log.info("reports on %s: %s", ", ".join(sorted(carries))[:200], e)
        return (out, hidden) if out else (None, 0)
    return out, hidden
