"""Switching a workspace from plain table shares to a data product it subscribes to (docs/sharing.md, "Data products
before table shares").

A workspace that read another team's tables through shares, and now subscribes to the product holding them, still reads
the tables: its table shortcuts point at them, its items may name them in full, and the plain shares stay. Switching:

- its table shortcuts that read a product table read the subscription's view of it instead (same names: its queries,
  reports and Trino readers notice nothing, Spark ones fail: see below; the product's column choice, terms and warranty now apply);
- its items that name a product table in full name the view;
- its lake views that name a product table in full read the view instead (made again; what they store from then on
  is what the product shows, so the product's rules on its model hold in them too, as for whoever refreshes them);
- the plain shares of those tables with it end: the subscription reads the product's views, which run as the producing
  workspace (productdefiner.py), so it needs nothing underneath (a subscription whose version's views can't run as the
  workspace yet keeps them as the subscription's, ending with it; and while anything wasn't switched, they stay as they were).

The plan comes first and changes nothing. Shortcuts that would lose columns (the product shows fewer than the table has)
are listed; nothing is switched while one would break a column an item of the workspace uses — that's the person's call
(switch with `lose_columns`). Spark can't read a product's view, so Spark notebooks that read a shortcut being switched are
listed too, and nothing is switched while there are any: they read it through the SQL endpoint first (or `spark_breaks`)."""
import hashlib
import json
import re
import time

from . import db, lakefiles, products as pr, productsubs, services as svc
from .services import ApiError, Forbidden


def _views(p: dict, s: dict) -> dict[tuple, dict]:
    """{(schema, table) of the product: {"view": lh.schema.view, "columns": [..] or None}} for the subscription's version."""
    v = productsubs.version_of(p, s["major"], s["minor"])
    out = {}
    for t in v["tables"]:
        out[(t["schema"].lower(), t["table"].lower())] = {
            "view": f"{s['lakehouse']}.{pr.view_schema(p)}.{pr.view_name(t['table'], s['major'], s['minor'])}",
            "columns": [c[0] if isinstance(c, (list, tuple)) else c for c in t["columns"]] if t.get("columns") else None}
    return out


async def plan(user, product: str, pid: str) -> dict:
    from . import datagov, definitions as df, handover, nbstore, sharing
    p = pr.get(product)
    s = productsubs.current(p["id"], pid)
    if not s or s["status"] != "active":
        raise ApiError(f"The workspace has no active subscription to {p['name']}: subscribe first (subscribe_product).")
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You need contributor access in the subscribing workspace.")
    views = _views(p, s)
    mine = {r["catalog"] for r in db.q("select catalog from lakehouses where project_id=?", pid)}
    cuts, lost = [], []
    for r in db.q("select catalog, path, source from shortcuts where kind='table'"):
        if r["catalog"] not in mine:
            continue
        src = (json.loads(r["source"] or "{}").get("table") or "").lower().split(".")
        if len(src) != 3 or src[0] != p["catalog"] or (src[1], src[2]) not in views:
            continue
        v = views[(src[1], src[2])]
        cuts.append({"shortcut": f"{r['catalog']}.{r['path']}", "reads": ".".join(src), "will_read": v["view"]})
        if v["columns"]:
            have = {c[0] if isinstance(c, (list, tuple)) else c for c in datagov.known_columns(*src) or []}
            gone = sorted(have - {c.lower() for c in v["columns"]})
            if gone:
                lost.append({"shortcut": f"{r['catalog']}.{r['path']}", "columns": gone})
    files, _ = await df.export(user, pid, items_only=True)
    items = []
    for path, data in files.items():
        if path.startswith(("tables/", "lakehouses/")) or path == "workspace.json":
            continue
        text = data.decode("utf-8", "replace")
        hit = [f"{p['catalog']}.{a}.{b}" for (a, b) in views if handover.references(text, p["catalog"], a, b)]
        if hit:
            items.append({"item": path, "names": hit})
    spark = spark_readers(files, [c["shortcut"] for c in cuts])
    from . import lakeviews, productrules
    lvs = []
    for cat in sorted(mine):
        for lv in lakeviews.list_for(cat):
            hit = sorted({(d[1].lower(), d[2].lower()) for d in lv.get("deps") or []
                          if len(d) == 3 and d[0].lower() == p["catalog"] and (d[1].lower(), d[2].lower()) in views})
            if hit:
                lvs.append({"lake_view": f"{cat}.{lv['schema']}.{lv['name']}", "reads": [f"{p['catalog']}.{a}.{b}" for a, b in hit],
                            "will_read": [views[k]["view"] for k in hit]})
    rules = productrules.get(p["id"])
    shares = [{"id": r["id"], "table": f"{r['catalog']}.{r['schema_name']}.{r['table_name']}", "by": r["by"], "policy": r.get("policy")}
              for r in db.q("select * from table_shares where catalog=? and to_pid=? and by<>?", p["catalog"], pid, productsubs.BY)
              if (r["schema_name"], r["table_name"]) in views]
    others = [f"{r['catalog']}.{r['schema_name']}.{r['table_name']}" for r in sharing.shared_with(pid) if r["catalog"] == p["catalog"]
              and (r["schema_name"], r["table_name"]) not in views]
    out = {"product": p["name"], "version": f"{s['major']}.{s['minor']}", "workspace_lakehouse": s["lakehouse"], "shortcuts": cuts,
           "columns_lost": lost, "items": items, "spark_readers": spark, "lake_views": lvs, "shares_to_subscription": shares, "still_shared_outside_the_product": sorted(set(others))}
    if lvs and (rules["rows"] or rules["columns"]):
        out["lake_views_note"] = (f"{p['name']} has rules ({', '.join(r['name'] for r in rules['rows'] + rules['columns'])}): the lake views store "
                                  "what the product shows whoever refreshes them, so rows or columns those rules hold back from them aren't "
                                  "in what they keep from then on.")
    if spark:
        out["spark_readers_note"] = ("Spark can't read a data product's view: these notebooks read a shortcut with Spark and would fail once it "
                                     "reads the view. Have them read it through the SQL endpoint first (poldrix.lakehouse('<lakehouse>').sql(...) "
                                     "into pandas, or a Python-kernel notebook's %%sql), then switch; or switch anyway with spark_breaks.")
    out["plan_id"] = hashlib.sha256(json.dumps(out, sort_keys=True, default=str).encode()).hexdigest()[:16]
    out["_s"], out["_p"] = s, p
    return out


def spark_readers(files: dict[str, bytes], shortcuts: list[str]) -> list[dict]:
    """Notebooks that read any of these shortcuts (lh.schema.table) with Spark, naming it in full or as schema.table (their
    lakehouse's): every cell of a Spark SQL kernel, %%sql cells of a PySpark one, and in its Python the text of a
    spark.sql(...) / spark.table(...) / spark.read.table(...) call (the nearest call before the name). A name in a
    lakehouse's .sql(...) goes through the SQL endpoint, as does all of a Python-kernel notebook."""
    pats = {sc: re.compile(r"(?<![\w$.`\"])" + r"\.".join(map(re.escape, sc.split(".")[1:])) + r"(?![\w$])", re.I) for sc in shortcuts}
    call = re.compile(r"([\w.]+)\.(sql|table)\s*\(")
    out = []
    for path, data in sorted(files.items()):
        if not path.startswith("notebooks/") or not path.endswith(".ipynb"):
            continue
        try:
            nb = json.loads(data)
        except ValueError:
            continue
        kernel = ((nb.get("metadata") or {}).get("kernelspec") or {}).get("name")
        if kernel == "poldrix-python":
            continue
        hit = set()
        for c in nb.get("cells") or []:
            if c.get("cell_type") != "code":
                continue
            code = c["source"] if isinstance(c.get("source"), str) else "".join(c.get("source") or [])
            whole = code.lstrip().startswith("%%sql") or (kernel == "poldrix-sql" and not code.lstrip().startswith("%"))
            for sc in shortcuts:
                spots = [m.start() for m in _full(sc).finditer(code)] + [m.start() for m in pats[sc].finditer(code)]
                for at in spots:
                    calls = list(call.finditer(code, 0, at))
                    if whole or (calls and "spark" in calls[-1][1].lower()):
                        hit.add(sc)
        if hit:
            out.append({"notebook": path.removeprefix("notebooks/").removesuffix(".ipynb"), "reads": sorted(hit)})
    return out


def _full(sc: str) -> re.Pattern:
    from . import handover
    return handover._ref_re(*sc.split("."))


def shown(x: dict) -> dict:
    return {k: v for k, v in x.items() if not k.startswith("_")}


async def apply(user, product: str, pid: str, plan_id: str = "", lose_columns: bool = False, spark_breaks: bool = False) -> dict:
    from . import audit, definitions as df, handover, sharing
    x = await plan(user, product, pid)
    if not plan_id:
        raise ApiError("Look at the plan first (plan_switch_to_product), then pass its plan_id.")
    if plan_id != x["plan_id"]:
        raise ApiError("Things changed since that plan: look at it again.")
    if x["columns_lost"] and not lose_columns:
        raise ApiError("Some shortcuts would lose columns the product doesn't show: "
                       + "; ".join(f"{c['shortcut']}: {', '.join(c['columns'][:8])}" for c in x["columns_lost"]) + " (lose_columns to switch anyway)")
    if x["spark_readers"] and not spark_breaks:
        raise ApiError("Spark can't read a data product's view, and these notebooks read a shortcut that would switch: "
                       + "; ".join(f"{n['notebook']} ({', '.join(n['reads'])})" for n in x["spark_readers"])
                       + ". Have them read it through the SQL endpoint first (poldrix.lakehouse(...).sql), or spark_breaks to switch anyway.")
    s, p, log = x["_s"], x["_p"], []
    for c in x["shortcuts"]:
        lh, sch, name = c["shortcut"].split(".")
        db.x("update shortcuts set source=? where catalog=? and kind='table' and path=?", json.dumps({"table": c["will_read"]}), lh, f"{sch}.{name}")
        try:
            await handover._remake(lh, sch, name, user)
            log.append(f"{c['shortcut']} reads {c['will_read']}")
        except Exception as e:                                       # noqa: BLE001
            db.x("update shortcuts set source=? where catalog=? and kind='table' and path=?", json.dumps({"table": c["reads"]}), lh, f"{sch}.{name}")
            log.append(f"{c['shortcut']}: NOT switched ({str(e)[:200]})")
    if x["lake_views"]:
        from . import lakeviews
        moves = {(p["catalog"], a, b): tuple(v["view"].split(".")) for (a, b), v in _views(p, s).items()}
        for lv in x["lake_views"]:
            cat, sch, name = lv["lake_view"].split(".")
            v = lakeviews.get(cat, sch, name)
            try:
                await lakeviews.execute(await lakeviews.as_owner(cat, user), handover.lake_view_statement(v, (cat, sch, name), moves), cat, dialect="trino")
                log.append(f"lake view {lv['lake_view']} reads {', '.join(lv['will_read'])}")
            except Exception as e:                                   # noqa: BLE001 — it keeps reading the tables
                log.append(f"lake view {lv['lake_view']}: NOT switched ({str(e)[:200]})")
    if x["items"]:
        views = _views(p, s)
        files, _ = await df.export(user, pid, items_only=True)
        changed = {}
        for it in x["items"]:
            text = files.get(it["item"], b"").decode("utf-8", "replace")
            for (a, b), v in views.items():
                text = handover.rewrite_reference(text, (p["catalog"], a, b), tuple(v["view"].split(".")))
            changed[it["item"]] = text.encode()
        names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
        for r in await df.apply(user, pid, names.get(pid, pid), changed, schedules=True):
            log.append(f"{r['path']}: {'names the views' if r['ok'] else 'NOT changed (' + r['message'] + ')'}")
    left = [line for line in log if "NOT " in line]
    definer = s.get("runs_as") == "definer"                          # (the subscription reads the product's views only:
    for sh in x["shares_to_subscription"]:                           #  productdefiner.py)
        if definer and left:
            log.append(f"{sh['table']}: still shared as it was (something above wasn't switched and may still read it)")
            continue
        db.x("update table_shares set by=?, policy='exempt', reason=null, until=null where id=?", productsubs.BY, sh["id"])
        cat, sch, tbl = sh["table"].split(".")
        db.x("insert or ignore into product_shares values (?,?,?,?,?)", s["id"], cat, sch, tbl, pid)
        log.append(f"{sh['table']}: " + ("no longer shared: the workspace reads the product's views, which run as the producing workspace"
                                         if definer else "shared for the subscription now (ends with it)"))
    if definer and not left and x["shares_to_subscription"]:
        await productsubs.drop_base_shares(s, await svc._ops())
    audit.record(user.username, user.sub, "studio", "Switched to a data product", pid=pid, target=p["name"],
                 detail={"shortcuts": len(x["shortcuts"]), "lake_views": len(x["lake_views"]), "items": len(x["items"]), "shares": len(x["shares_to_subscription"])})
    return {"product": p["name"], "log": log, "still_shared_outside_the_product": x["still_shared_outside_the_product"]}
