"""The lakehouse explorer and its SQL endpoint."""
import asyncio
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse
from html import escape
from .. import audit, dataroles, datagov, lakeviews, maintenance, marks, quality, shortcuts, dropped, filesql, lakefiles, nbstore, pipelines as pl, productviews, reports as rpt, results, services as svc, tablesecurity
from ..auth import User, current_user
from ..services import ApiError
from .common import _part, _sql_target, _workspace, _writer, page, tpl
from .querystudio import _query_lens

LENSES = ("visual", "sql", "ask")
from .recycle import _may_purge

router = APIRouter()


# ── lakehouse explorer + SQL endpoint ──
async def _lh_dropped(user, catalog: str) -> list[dict] | None:
    """What was dropped from a lakehouse and waits (None: it can't be said right now)."""
    pid = lakefiles.project_of(catalog)
    try:
        return await dropped.list_for(user, pid, catalog, strict=True) if pid else []
    except Exception as e:                                  # noqa: BLE001 — the tables are there without it
        print(f"studio: dropped tables of {catalog}: {e!r}", flush=True)
        return None


async def _bin_pane(request, user, pid: str, catalog: str, said: str = "", error: bool = False, without: set | None = None):
    rows = await _lh_dropped(user, catalog)
    return _part(request, "_lh_bin.html", pid=pid, catalog=catalog, tables=sorted([t for t in rows or [] if t["id"] not in (without or ())], key=lambda t: (t["schema"], t["name"])), failed=rows is None,
                 can_write=(await nbstore.access(user, pid))[1], can_purge=await _may_purge(user, pid), days=dropped.KEEP_DAYS, said=said, said_error=error)


async def _bin_of(user, pid: str, catalog: str):
    await _writer(user, pid)
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("That lakehouse isn't in this workspace.")


@router.get("/w/{pid}/lh/{catalog}/bin", response_class=HTMLResponse)
async def lh_bin(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("That lakehouse isn't in this workspace.")
    return await _bin_pane(request, user, pid, catalog)


@router.post("/w/{pid}/lh/{catalog}/bin/empty", response_class=HTMLResponse)
async def lh_bin_empty(request: Request, pid: str, catalog: str, schema: str = Form(...), user: User = Depends(current_user)):
    await _bin_of(user, pid, catalog)
    await svc.require(user, pid, "delete", "delete things for good")
    ids = {t["id"] for t in await dropped.list_for(user, pid, catalog) if t["schema"] == schema}
    try:
        left = await dropped.purge_many(user, pid, catalog, ids)
    except ApiError as e:
        audit.failed(str(e))
        return await _bin_pane(request, user, pid, catalog, str(e), True)
    said = f"Deleted {len(ids) - len(left)} from {schema} for good." + (f" {len(left)} still being deleted." if left else "")
    return await _bin_pane(request, user, pid, catalog, said, without=ids)


@router.post("/w/{pid}/lh/{catalog}/bin/{tid}/{what}", response_class=HTMLResponse)
async def lh_bin_one(request: Request, pid: str, catalog: str, tid: str, what: str, user: User = Depends(current_user)):
    await _bin_of(user, pid, catalog)
    if what not in ("restore", "purge") or not any(t["id"] == tid for t in await dropped.list_for(user, pid, catalog)):
        raise ApiError("That isn't in this lakehouse's recycle bin (any more).")
    try:
        if what == "restore":
            return await _bin_pane(request, user, pid, catalog, f"Restored {await dropped.restore(user, pid, tid)}.", without={tid})
        await svc.require(user, pid, "delete", "delete things for good")
        name = await dropped.purge(user, pid, tid)
        await dropped.settled(user, pid, catalog, {tid})
        return await _bin_pane(request, user, pid, catalog, f"Deleted {name} for good.", without={tid})
    except ApiError as e:
        audit.failed(str(e))
        return await _bin_pane(request, user, pid, catalog, str(e), True)


# The layers of a lakehouse, in the order people look for their tables; those that are only plumbing are folded where there is anything else.
LAYERS = ("gold", "silver", "other", "bronze", "product", "monitoring")
FOLDED = ("bronze", "product", "monitoring")


def _layer(schema: str) -> str:
    return "monitoring" if schema == "monitoring" else next((x for x in ("gold", "silver", "bronze", "product") if schema.split("_")[0] == x), "other")


async def _lh_tree(user, catalog: str):
    """A lakehouse's schemas with their tables and views, as the explorer lists them."""
    tree, bin_ = await asyncio.gather(svc.explore_shown(user, catalog), _lh_dropped(user, catalog))
    mlv = {(v["schema"], v["name"]) for v in lakeviews.list_for(catalog)}
    sc = {s["path"]: s["source"]["table"] for s in shortcuts.list_for(catalog, "table")}
    for s_ in tree:
        for t in s_["tables"]:
            t["mlv"] = (s_["schema"], t["name"]) in mlv
            t["shortcut"] = sc.get(f"{s_['schema']}.{t['name']}")
        top, old = productviews.newest(s_["schema"], [t["name"] for t in s_["tables"]])
        for t in s_["tables"]:
            t["shown"], t["version"] = top.get(t["name"]) or (t["name"], "")
        s_["older"] = [t for t in s_["tables"] if t["name"] in set(old)]          # (a product's earlier versions: folded, still there)
    has = any(s_["tables"] and _layer(s_["schema"]) not in FOLDED for s_ in tree)
    for s_ in tree:
        s_["folded"] = has and _layer(s_["schema"]) in FOLDED
    tree.sort(key=lambda s_: (LAYERS.index(_layer(s_["schema"])), not s_["tables"]))                       # (as given within a layer; empty ones last)
    return tree, mlv, bin_ or []


def _overview(pid: str, catalog: str, tree: list[dict]) -> dict:
    """The lakehouse's tables as they stand, from what Studio keeps (no query on the lakehouse): those whose checks fail, can't run
    or warn first, then by layer, certified ones first, then by name. Product views are counted, not listed.
    groups: the same rows under a heading each; is_: what the chips above the list pick them by."""
    facts, checks, infos, marked = maintenance.facts([catalog]), quality.briefs(pid, catalog), datagov.all_info(pid), marks.all_for(pid)
    rows, views = [], 0
    for s_ in tree:
        for t in s_["tables"]:
            if s_["schema"].startswith("product_") and t["kind"] == "view":
                views += 1
                continue
            ref, f = datagov.table_ref(catalog, s_["schema"], t["name"]), facts.get((catalog, s_["schema"], t["name"])) or {}
            m = marked.get(ref) or {}
            rows.append({"schema": s_["schema"], "name": t["name"], "kind": t["kind"], "mark": m, "checks": checks.get((s_["schema"], t["name"])),
                         "rows": f.get("rows"), "changed": f.get("changed"), "owner": (infos.get(ref) or {}).get("owner_name") or ""})
    look = ("failing", "broken", "warning")
    for r in rows:
        r["state"] = state = (r["checks"] or {}).get("state") or ""
        r["group"] = "look" if state in look else _layer(r["schema"])
        r["is_"] = [state] * (state in look) + ["noowner"] * (not r["owner"]) + ["nochecks"] * (not r["checks"])
    order, names = ("look", *LAYERS), {"look": "Needs a look", "product": "Data products", "other": "Other schemas"}
    rows.sort(key=lambda r: (order.index(r["group"]), look.index(r["state"]) if r["group"] == "look" else 0,
                             not (r["mark"].get("state") == "certified" and not r["mark"].get("expired")), r["schema"], r["name"]))
    have = [k for k in order if any(r["group"] == k for r in rows)]
    groups = [{"key": k, "name": names.get(k, k.capitalize()), "rows": [r for r in rows if r["group"] == k], "folded": k in FOLDED and not set(have) <= {"look", *FOLDED}} for k in have]
    chips = [(k, word, sum(k in r["is_"] for r in rows), tone) for k, word, tone in (
        ("failing", "Failing", "bad"), ("broken", "Can't run", "bad"), ("warning", "Warning", "warn"), ("noowner", "No owner", ""), ("nochecks", "No checks", ""))]
    return {"rows": rows, "groups": groups, "chips": [c for c in chips if c[2]], "views": views, "failing": sum(r["state"] == "failing" for r in rows),
            "measured": max((f["at"] for f in facts.values() if f.get("at")), default=None)}


@router.get("/w/{pid}/lh/{catalog}/overview", response_class=HTMLResponse)
async def lh_overview(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    tree, _, _ = await _lh_tree(user, catalog)
    return _part(request, "_lh_overview.html", user, P=pid, catalog=catalog, o=_overview(pid, catalog, tree))


@router.get("/w/{pid}/lh/{catalog}/tree", response_class=HTMLResponse)
async def lakehouse_tree(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    tree, _, bin_ = await _lh_tree(user, catalog)
    return _part(request, "_lh_tree.html", P=pid, catalog=catalog, tree=tree, bin=bin_)


@router.get("/w/{pid}/lh/{catalog}", response_class=HTMLResponse)
async def lakehouse(request: Request, pid: str, catalog: str, schema: str = "", table: str = "", pane: str = "", path: str = "",
                    sql: str = "", lens: str = "", user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    tree, mlv, bin_ = await _lh_tree(user, catalog)
    if sql and pane in ("", "sql") and not table:          # a shared link: the SQL editor with its query (nothing runs until Run)
        pane = ""
    return await page(request, "lakehouse.html", user, ws=ws, P=pid, catalog=catalog, tree=tree, bin=bin_, has_mlv=bool(mlv),
                      can_write=can_write, open_schema=schema, open_table=table, open_path=path if pane == "files" else "", query=sql[:6000],
                      o=_overview(pid, catalog, tree) if not (sql or table or pane) else None, open_lens=lens if lens in LENSES else "",
                      open_pane=pane if pane in ("lakeviews", "files", "sql", "files-sql", "maintenance", "bin", "access", "excel") else "")


@router.get("/w/{pid}/lh/{catalog}/excel", response_class=HTMLResponse)
async def lh_excel_pane(request: Request, pid: str, catalog: str, schema: str = "", table: str = "", user: User = Depends(current_user)):
    """Use in Excel: the OData feed of one of the lakehouse's schemas (odata.py), with what the private data policy will do to it."""
    from .. import config, dlp, tenant
    await _workspace(user, pid)
    tree, _, _ = await _lh_tree(user, catalog)
    names = [s_["schema"] for s_ in tree if s_["tables"]]
    if schema not in names:
        schema = next((n for n in names if n.startswith(("gold", "product_"))), names[0] if names else "")
    tables = next((s_["tables"] for s_ in tree if s_["schema"] == schema), [])
    private = [(t["name"], sorted(um)) for t in tables if (um := dlp.unmasked(catalog, schema, t["name"], sub=user.sub))]     # (what they see unmasked themselves)
    policy = max((dlp.for_table(pid, catalog, schema, t) for t, _ in private), key=dlp.LEVELS.index) if private else "off"
    if policy != "block":                                  # (a product's masks hold for its readers too; a blocking policy doesn't count them)
        mine = {t: {c.lower() for c in (tablesecurity.for_person(user.sub, f"{catalog}.{schema}.{t}") or {}).get("masked", {})} for t, _ in private}
        private = [(t, left) for t, cs in private if (left := [c for c in cs if c not in mine[t]])]
    return _part(request, "_lh_excel.html", user, P=pid, catalog=catalog, schemas=names, schema=schema, tables=tables,
                 url=f"{config.PUBLIC_URL}/odata/lakehouses/{catalog}/{schema}/" if schema else "", private=private, policy=policy,
                 downloads=tenant.on("downloads"), table=table if any(t["name"] == table for t in tables) else "")


@router.get("/w/{pid}/lh/{catalog}/sql", response_class=HTMLResponse)
async def lh_sql_pane(request: Request, pid: str, catalog: str, sql: str = "", lens: str = "", user: User = Depends(current_user)):
    """lens: open in that view (a tour's link to the SQL editor) without changing the one the person last used."""
    await _workspace(user, pid)
    return _part(request, "_lh_sql.html", user, pid=pid, catalog=catalog, query=sql[:6000], ai=tpl.env.globals["ai_for"](user, "sql"),
                 lens=lens if lens in LENSES else _query_lens(user),
                 promote=_promote_ctx(pid, (await nbstore.access(user, pid))[1]))


def _promote_ctx(pid: str, can_write: bool) -> dict:
    """What Query Studio's Promote offers: the workspace's pipelines and reports (writers only make things)."""
    return {"can_write": can_write, "pipelines": [{"id": p["id"], "name": p["name"]} for p in pl.list_for(pid) if not (p.get("settings") or {}).get("dataflow")] if can_write else [],
            "reports": [{"id": r["dashboard_id"], "title": r["title"]} for r in rpt.linked(pid)] if can_write else []}


@router.get("/w/{pid}/lh/{catalog}/files-sql", response_class=HTMLResponse)
async def files_sql_pane(request: Request, pid: str, catalog: str, path: str = "", user: User = Depends(current_user)):
    await _sql_target(user, pid, f"files:{catalog}")
    return _part(request, "_files_sql.html", user, pid=pid, catalog=catalog, query=filesql.example(path), can_write=(await nbstore.access(user, pid))[1])


@router.get("/w/{pid}/lh/{catalog}/files-sql/list", response_class=HTMLResponse)
async def files_sql_list(request: Request, pid: str, catalog: str, path: str = "", user: User = Depends(current_user)):
    """One folder of the lakehouse's files, as the person may see it, beside SQL on Files: each file with a first query for it."""
    await _sql_target(user, pid, f"files:{catalog}")
    error, entries = "", []
    try:
        spid, scat, spath = await shortcuts.resolve(user, pid, catalog, path)
        entries = shortcuts.decorate(catalog, path, await lakefiles.listing(spid, scat, spath), listed_from=scat if scat != catalog else None)
        entries = dataroles.filter_listing(entries, "Files/" + spath, await dataroles.files_scope(user, spid, scat))
    except ApiError as e:
        error, entries = str(e), []                          # (nothing unfiltered: what a reader may see couldn't be said)
    for e in entries:
        e["path"] = f"{path}/{e['name']}".strip("/")
        e["example"], e["quoted"] = filesql.example(e["path"]), "'Files/" + e["path"].replace("'", "''") + "'"
    return _part(request, "_files_sql_list.html", user, pid=pid, catalog=catalog, path=path, entries=entries[:500], more=max(0, len(entries) - 500), error=error)


@router.post("/w/{pid}/lh/{catalog}/files-sql", response_class=HTMLResponse)
async def files_sql(request: Request, pid: str, catalog: str, query: str = Form(...), user: User = Depends(current_user)):
    await _sql_target(user, pid, f"files:{catalog}")
    target = f"files:{catalog}"
    cols, rows = await results.noted(user, pid, target, query, filesql.run(user, pid, catalog, query))
    return tpl.TemplateResponse(request, "_results.html", {"cols": cols, "rows": rows, "download": {"url": f"/w/{pid}/sql-download", "sql": query, "target": target}})


@router.post("/w/{pid}/lh/{catalog}/files-sql/save", response_class=HTMLResponse)
async def files_sql_save(request: Request, pid: str, catalog: str, query: str = Form(...), schema: str = Form(...), table: str = Form(...),
                         mode: str = Form("overwrite"), user: User = Depends(current_user)):
    await _writer(user, pid)
    await _sql_target(user, pid, f"files:{catalog}")
    n = await filesql.save(user, pid, catalog, query, schema, table, mode)
    return HTMLResponse(f'<p class="notice">{n:,} rows written to <code>{escape(catalog)}.{escape(schema.strip().lower())}.{escape(table.strip().lower())}</code>.</p>')
