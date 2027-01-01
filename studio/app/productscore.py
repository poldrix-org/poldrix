"""Data products' scorecard (docs/data-products.md): for product governance, per product and per domain.

- Warranty kept: the share of measurements in the last 30 days that found it kept, times it broke, interface breaks.
- Adoption: active subscribers per version; queries through its views in the last 30 days (Trino's query log: queries
  naming a view in a product_<slug> schema) per workspace; what's built on it: reports (Superset datasets on its views),
  pipelines and notebooks (the queries' source), data agents (their tables, or its model's copy).
- Unused: published more than 30 days ago, no active subscriber and no query in 30 days: a candidate to retire.
- Extensions of retirement dates (how often, how long).
- Coverage (a domain's): of its tables other workspaces read (shared with them), how many are in a published product.
What's built on products is worked out at most hourly (refresh) and kept; the rest is read when asked.
"""
import json
import logging
import re
import time

from . import db, lakefiles, products as pr
from .services import ApiError

log = logging.getLogger("studio.productscore")
DAYS = 30
SCHEMA = """
create table if not exists product_status_log (product_id integer, at real, state text, kinds text);
create index if not exists ix_product_status_log on product_status_log(product_id, at);
create table if not exists product_usage (product_id integer primary key, at real, data text);
"""
_last = {"at": 0.0}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def logged(product_id: int, state: str, problems: list[dict], at: float):
    """A measurement, for the warranty-kept share (kept 400 days)."""
    db.x("insert into product_status_log values (?,?,?,?)", product_id, at, state, ",".join(sorted({x["kind"] for x in problems})))
    db.x("delete from product_status_log where product_id=? and at < ?", product_id, at - 400 * 86400)


def warranty(product_id: int, now: float | None = None) -> dict:
    now = now or time.time()
    rows = db.q("select at, state, kinds from product_status_log where product_id=? and at >= ? order by at", product_id, now - DAYS * 86400)
    breaks = sum(1 for a, b in zip([{"state": "kept"}] + rows, rows) if a["state"] != "degraded" and b["state"] == "degraded")
    iface = sum(1 for a, b in zip([{"kinds": ""}] + rows, rows) if "interface" in (b["kinds"] or "") and "interface" not in (a["kinds"] or ""))
    kept = sum(1 for r in rows if r["state"] == "kept")
    return {"kept_pct": round(100 * kept / len(rows), 1) if rows else None, "measurements": len(rows), "breaks": breaks, "interface_breaks": iface}


def in_list(now: float | None = None) -> dict[int, dict]:
    """For the list of products, {product id: {"kept_pct", "measurements", "used_by": workspaces with an active subscription}}, in two questions for all."""
    since = (now or time.time()) - DAYS * 86400
    out = {r["product_id"]: {"kept_pct": round(100 * r["kept"] / r["n"], 1), "measurements": r["n"], "used_by": 0} for r in db.q(
        "select product_id, count(*) as n, sum(state='kept') as kept from product_status_log where at >= ? group by product_id", since)}
    for r in db.q("select product_id, count(distinct to_pid) as n from product_subs where status='active' group by product_id"):
        out.setdefault(r["product_id"], {"kept_pct": None, "measurements": 0, "used_by": 0})["used_by"] = r["n"]
    return out


_COUNTED = "upper(ltrim(sql)) not like 'CREATE%' and upper(ltrim(sql)) not like 'DROP%' and upper(ltrim(sql)) not like 'SHOW%'"   # (reads, not Studio making views)


def _usage_of(p: dict, datasets: list[dict], now: float) -> dict:
    schema = pr.view_schema(p)
    first = (db.q("select min(at) at from product_versions where product_id=?", p["id"])[0]["at"]) or now
    since = max(now - DAYS * 86400, first)                          # (not before it was published: a product removed and made again under the same name starts from nothing)
    rows = db.q("select sub, source, projects, sql from trino_queries where at >= ? and (sql like ? or sql like ?) and " + _COUNTED, since, f'%"{schema}"%', f"%.{schema}.%")
    named = re.compile(r'(?<![A-Za-z0-9_])"?([A-Za-z0-9_]+)"?\s*\.\s*"?' + re.escape(schema) + r'"?\s*\.', re.I)
    per_ws: dict[str, int] = {}
    for r in rows:
        # the workspace whose lakehouse holds the views it names: not every workspace the query reached through them (a
        # product that's a view over another team's product touches that team's tables too, without them using it)
        holders = {lakefiles.project_of(c.lower()) for c in named.findall(r["sql"] or "")} - {None}
        touched = [x for x in (r["projects"] or "").split(",") if x and x != p["project_id"]]
        for pid in sorted(holders) or touched or [p["project_id"]]:
            per_ws[pid] = per_ws.get(pid, 0) + 1
    pipelines = sorted({r["source"].split(":")[1] for r in rows if (r["source"] or "").startswith("pipeline:") and len(r["source"].split(":")) > 1})
    notebooks = sorted({r["source"].split(":", 2)[2] for r in rows if (r["source"] or "").startswith("pipeline:") and r["source"].count(":") >= 2})
    reports = sorted({d["dash"] for d in datasets if f".{schema}." in (d.get("name") or "") or f'"{schema}"' in (d.get("sql") or "")})
    copies = [r["id"] for r in db.q("select m.id from semantic_models m join product_subs s on s.id=m.product_sub_id where s.product_id=?", p["id"])]
    agents = db.q("select name, project_id from agents where tables like ?" + (f" or model_id in ({','.join('?' * len(copies))})" if copies else ""),
                  f"%{schema}%", *copies)
    return {"queries": len(rows), "queries_by_workspace": per_ws, "pipelines": pipelines, "notebooks": notebooks, "reports": reports,
            "agents": [a["name"] for a in agents]}


async def refresh(force: bool = False) -> int:
    """What's built on each published product, at most hourly."""
    if not force and time.time() - _last["at"] < 3600:
        return 0
    _last["at"] = time.time()
    from . import reports as rpt
    datasets: list[dict] = []
    ids = [r["dashboard_id"] for r in db.q("select dashboard_id from reports")]
    if ids:
        try:
            got = await rpt._sync_answer({"report_export": ids}) or {}
            for dash, d in (got.get("reports") or {}).items():
                datasets += [{**x, "dash": int(dash)} for x in d.get("datasets") or []]
        except Exception as e:                                       # noqa: BLE001 — reports unknown this round
            log.warning("reports for the products' scorecard: %s", e)
    n, now = 0, time.time()
    for r in db.q("select distinct product_id from product_versions"):
        try:
            p = pr.get(r["product_id"])
        except ApiError:
            continue
        db.x("insert or replace into product_usage values (?,?,?)", p["id"], now, json.dumps(_usage_of(p, datasets, now)))
        n += 1
    return n


def forget(product_id: int):
    """A subscription started, moved or ended: what's built on the product is worked out again when next asked."""
    db.x("delete from product_usage where product_id=?", product_id)


def _queried_since(p: dict, at: float) -> bool:
    """Someone read the product's views after its usage was worked out (a query, a notebook or a report run a minute ago)."""
    schema = pr.view_schema(p)
    return bool(db.q("select 1 from trino_queries where at > ? and (sql like ? or sql like ?) and " + _COUNTED + " limit 1", at, f'%"{schema}"%', f"%.{schema}.%"))


async def refresh_product(p: dict, older_than: float = 300) -> bool:
    """One product's usage now, when what's kept is missing or older than older_than seconds (the product page and its
    scorecard ask): only the reports of its own and its subscribers' workspaces are read."""
    r = db.q("select at from product_usage where product_id=?", p["id"])
    if r and time.time() - (r[0]["at"] or 0) < older_than and not _queried_since(p, r[0]["at"] or 0):
        return False
    from . import nativereports as nr, productsubs as ps, reports as rpt
    pids = {p["project_id"]} | {s["to_pid"] for s in ps.of_product(p["id"], ("active",))}
    ids = [x["dashboard_id"] for pid in pids for x in rpt.linked(pid)]
    native_ids = [i for i in ids if nr.is_native(i)]
    superset_ids = [i for i in ids if i not in native_ids]
    datasets: list[dict] = []
    for dash in native_ids:
        for t in nr.tables_of(dash):
            if t.count(".") == 2 and not t.startswith(rpt.LIVE + "."):
                lh, sch, tbl = t.split(".")
                datasets.append({"dash": dash, "database": "Lakehouses", "name": t,
                                 "sql": f'SELECT * FROM "{lh}"."{sch}"."{tbl}"'})
    if superset_ids:
        try:
            got = await rpt._sync_answer({"report_export": superset_ids}) or {}
            for dash, d in (got.get("reports") or {}).items():
                datasets += [{**x, "dash": int(dash)} for x in d.get("datasets") or []]
        except Exception as e:                                       # noqa: BLE001 — reports unknown this time
            log.warning("reports for %s's scorecard: %s", p["name"], e)
    now = time.time()
    db.x("insert or replace into product_usage values (?,?,?)", p["id"], now, json.dumps(_usage_of(p, datasets, now)))
    return True


def usage(product_id: int) -> dict:
    r = db.q("select at, data from product_usage where product_id=?", product_id)
    return {**json.loads(r[0]["data"]), "at": r[0]["at"]} if r else {"queries": 0, "queries_by_workspace": {}, "pipelines": [], "notebooks": [],
                                                                     "reports": [], "agents": [], "at": None}


def _not_ready(p: dict, v: dict | None) -> list[dict]:
    """The readiness gaps of the published version's tables (readiness.py)."""
    from . import readiness
    try:
        return readiness.of_product(p, v["tables"]) if v else []
    except Exception:                                              # noqa: BLE001 — the rest of the card still counts
        return []


def card(p: dict, now: float | None = None) -> dict:
    """One product's scorecard."""
    from . import productlife, productsubs as ps
    now = now or time.time()
    subs = ps.of_product(p["id"], ("active",))
    by_version: dict[str, int] = {}
    for s in subs:
        by_version[s["version"]] = by_version.get(s["version"], 0) + 1
    first = db.q("select min(at) at from product_versions where product_id=?", p["id"])[0]["at"]
    u = usage(p["id"])
    ext = db.q("select version, was, now, reason, by, at from product_extensions where product_id=? order by at", p["id"])
    unused = bool(first and now - first > DAYS * 86400 and not subs and not u["queries"])
    from . import qualityscores
    v = pr.latest(p["id"])
    q = qualityscores.product({**p, "tables": v["tables"]}) if v else None
    return {"warranty": warranty(p["id"], now), "quality": {k: q[k] for k in ("score", "dimensions", "tables", "tables_passing", "checks", "passing", "broken", "trend")} if q else None,
            "subscribers": len(subs), "subscribers_by_version": by_version, "usage": u,
            "unused": unused, "extensions": ext, "not_ready": _not_ready(p, v), "versions": [{"version": x["mm"], "state": x["state"], "retire_on": x["retire_on"]} for x in productlife.lines(p["id"])]}


def domain_card(did, now: float | None = None) -> dict:
    """A domain's products together, and its coverage."""
    from . import datagov
    now = now or time.time()
    pids = set(datagov.domain_pids(did))                                 # (workspaces with tables in it: for coverage)
    own = set(datagov.workspaces_of(did))                                # (a product is its workspace's domain's)
    mine = [p for p in pr.all_products() if p["project_id"] in own and pr.latest(p["id"])]
    cards = {p["id"]: card(p, now) for p in mine}
    kept = [c["warranty"]["kept_pct"] for c in cards.values() if c["warranty"]["kept_pct"] is not None]
    in_products = set()
    for p in mine:
        for t in pr.latest(p["id"])["tables"]:
            in_products.add((p["catalog"], t["schema"].lower(), t["table"].lower()))
    shared = {(r["catalog"], r["schema_name"], r["table_name"]) for r in db.q("select catalog, schema_name, table_name from table_shares where project_id in "
                                                                              f"({','.join('?' * len(pids)) or 'null'}) and by != 'data product'", *pids)} if pids else set()
    return {"products": [{"id": p["id"], "name": p["name"], **{k: cards[p["id"]][k] for k in ("subscribers", "unused")},
                          "kept_pct": cards[p["id"]]["warranty"]["kept_pct"], "queries": cards[p["id"]]["usage"]["queries"]} for p in mine],
            "kept_pct": round(sum(kept) / len(kept), 1) if kept else None, "subscribers": sum(c["subscribers"] for c in cards.values()),
            "queries": sum(c["usage"]["queries"] for c in cards.values()), "unused": sum(1 for c in cards.values() if c["unused"]),
            "coverage": {"shared_tables": len(shared), "in_a_product": len(shared & in_products),
                         "pct": round(100 * len(shared & in_products) / len(shared), 1) if shared else None,
                         "shared_directly": sorted(".".join(x) for x in shared - in_products)[:50]}}
