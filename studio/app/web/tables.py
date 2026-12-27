"""A lakehouse table's tabs: unusual values, security, quality, lineage, history, maintenance; materialized lake views, new tables."""
import datetime as dt
import re
import time
from fastapi import APIRouter, Depends, Form, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from html import escape
from urllib.parse import quote
from zoneinfo import ZoneInfo
from .. import dataroles, readiness
from .. import (
    audit, governance, groups as grp, history, jobs, anomalies, privatedata, lakeviews, mailer, maintenance, marks, dropped, db, sharing,
    quality, items as itm, lakefiles, nbstore, pipelines as pl, plainwhy, realtime as rt, schedules, services as svc, tablesecurity, tablestate)
from ..auth import User, current_user
from ..services import ApiError
from .common import _alert_ctx, _file_new, _part, _workspace, _writer, flash_redirect, page, tpl
from .governance import _member_of

router = APIRouter()


async def _quality_tab(request, user, pid, catalog, schema, table, message="", error=""):
    from .. import connections, qualityrules
    can_write = (await nbstore.access(user, pid))[1]
    q = quality.find(pid, catalog, schema, table)
    try:
        columns = await svc.describe(user, catalog, schema, table) if can_write else []
    except ApiError as e:                            # (dropped: its checks can still be removed)
        columns, error = [], error or str(e)
    if q:
        q["checks"] = quality.worst_first(q["checks"])
    conns = [c["name"] for c in connections.list_for(pid) if c["kind"] in connections.QUERY_KINDS] if can_write else []
    return _part(request, "_table_quality.html", user, g=_grouped(q) if q else None, pid=pid, catalog=catalog, schema=schema, table=table, q=q, columns=columns, can_write=can_write,
                 message=message, error=error, mail=mailer.enabled(), connections=conns,
                 kinds=qualityrules.KINDS, cant_run=quality.cant_run, dimensions=qualityrules.DIMENSIONS, incidents=_open_incidents(pid, q))


def _grouped(q: dict) -> dict:
    """The checks as the tab lists them: bad (fail, warn or can't run), good, new (not run yet); and dims, each dimension's %
    (coloured by its height, as on Data quality)."""
    out = {"bad": [], "good": [], "new": []}
    for c in q["checks"]:
        out["new" if not c["last"] else "good" if c["last"]["ok"] and not c["broken"] else "bad"].append(c)
    return {**out, "dims": list(((q.get("score") or {}).get("dimensions") or {}).items())}


def _open_incidents(pid, q) -> list:
    from .. import qualityincidents
    return qualityincidents.open_for_table(q["id"]) if q and hasattr(qualityincidents, "open_for_table") else []


def check_from_form(f) -> dict:
    """A check as the Quality tab's form gives it (qualityrules.clean says what's missing)."""
    g = lambda k: (str(f.get(k)).strip() if f.get(k) is not None else "")
    kind = g("kind")
    raw = {"kind": kind, "severity": g("severity") or "fail", "dimension": g("dimension") or None, "weight": g("weight") or 2,
           "name": g("name"), "target": "learned" if g("target_learned") else g("target"), "where": g("where"), "slice": g("slice")}
    cols = [str(c) for c in f.getlist("columns")]
    if kind in ("not_null", "unique") and g("expression"):
        raw["expression"], cols = g("expression"), []
    raw["columns"] = cols
    for k in ("min", "max", "hours", "pattern", "condition", "tolerance", "tolerance_pct", "population", "what"):
        if g(k):
            raw[k] = g(k)
    if kind == "volume":
        raw["learned"] = bool(f.get("learned")) or not (g("min") or g("max"))
    if g("values"):
        raw["values"] = [v.strip() for v in g("values").replace("\n", ",").split(",") if v.strip()]
    if kind == "reference":
        raw["table"], raw["ref_columns"] = g("ref_table"), [x.strip() for x in g("ref_columns").split(",") if x.strip()] or cols
    if kind in ("reconcile", "aggregate"):
        raw["other"] = {"connection": g("connection"), "sql": g("other_sql")} if g("source") == "connection" else {"table": g("other_table")}
        raw["compare"] = [x.strip() for x in g("compare").split(",") if x.strip()]
        raw["measures"] = [m.strip() for m in g("measures").split(";") if m.strip()] or None
    if kind in ("sql", "ratio", "query_rule"):
        raw["sql"] = g("sql")
    return raw


def _last_night(at) -> bool:
    """Was it in the night before today (from ten in the evening to six in the morning, the platform's time)?"""
    if not at:
        return False
    zone = ZoneInfo(schedules.TZ)
    t, day = dt.datetime.fromtimestamp(at, zone), dt.datetime.now(zone).replace(hour=0, minute=0, second=0, microsecond=0)
    return day - dt.timedelta(hours=2) <= t < day + dt.timedelta(hours=6)


async def _security_tab(request, user, pid, catalog, schema, table, message="", error=""):
    x = tablesecurity.get(pid, catalog, schema, table)
    wss = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    admin, people_, columns = "read_grants" in await svc.allowed(user, pid), [], []
    limited = bool(x) and not (await nbstore.access(user, pid))[1]
    if admin:
        ops = await svc._ops()
        roles = await svc.roles(ops, pid)
        people_ = [m for m in await svc.members(ops, pid) if m["id"] in roles]
        try:
            columns = await svc.describe(user, catalog, schema, table)
        except ApiError as e:
            error = error or str(e)
    private = privatedata.columns_of(catalog, schema, table, all_=True)
    types = {c["name"]: c["type"] for c in columns}
    for c in private:                                   # (the mask that fits what was found, first; only masks its type takes)
        typ = types.get(c["column_name"], "varchar")
        inside = bool(c["json_paths"])
        c["masks"] = [(k, v) for k, v in tablesecurity.MASKS.items() if tablesecurity.fits(k, typ) and (not inside or k in tablesecurity.WHOLE_MASKS)]
        c["suggest"] = tablesecurity.suggested(c["kind"], typ, inside)
    groups_ = []
    if admin:                                           # (a group: those of its people who view this workspace; how many that is, here)
        viewers = {m["id"] for m in people_ if m["id"] in roles and roles[m["id"]] not in tablesecurity.WRITERS}
        # (single-tenant: a workspace admin writing a rule sees who is in each group, and which of them view this workspace)
        groups_ = [{**g, "here": sum(f"oidc~{m['sub']}" in viewers for m in g["members"]),
                    "people": sorted(({"name": m.get("name") or m.get("email"), "here": f"oidc~{m['sub']}" in viewers} for m in g["members"]),
                                     key=lambda m: (not m["here"], (m["name"] or "").lower()))} for g in grp.listing()]
    names = {**{g["ref"]: g["name"] for g in groups_}, **{m["id"]: m["name"] for m in people_}}
    ruled = bool(x and (x["definition"].get("rows") or x["definition"].get("columns") or x["definition"].get("model")))
    try:                                                # (names for who sees the workspace's members on Data access too; others a count)
        who = tablestate.readers(roles if admin else await dataroles.workspace_roles(pid), catalog, schema, table, ruled, {m["id"]: m["name"] for m in people_})
    except ApiError:
        who = None
    shares = sharing.of_table(catalog, schema, table)
    looked = privatedata.last_look(catalog, schema, table)
    today = dt.date.today()
    terms = {"today": today.isoformat(), "default": (today + dt.timedelta(days=sharing.POLICY_DAYS)).isoformat(), "first": (today + dt.timedelta(days=1)).isoformat(),
             "last": (today + dt.timedelta(days=sharing.MOST_DAYS)).isoformat(), "soon": sharing.SOON_DAYS, "days": sharing.POLICY_DAYS}
    return _part(request, "_table_security.html", user, pid=pid, catalog=catalog, schema=schema, table=table, x=x, admin=admin, limited=limited, who=who, ruled=ruled, looked=looked, last_night=_last_night(looked and looked["at"]), through=sharing.through_products(catalog, schema, table), people=people_, columns=columns, groups=groups_,
                 private=private, can_write=(await nbstore.access(user, pid))[1], shares=[sharing.listed(s, wss, today) for s in shares],
                 ended=[sharing.listed(s, wss, today) for s in sharing.ended_of_table(catalog, schema, table)], flags=sharing.flags(catalog, schema, table, shares), terms=terms,
                 share_to=sorted(((p, n, sharing.crosses(pid, catalog, schema, table, p)) for p, n in wss.items() if p != pid), key=lambda x: x[1].lower()),
                 masks=tablesecurity.MASKS, names=names, message=message, error=error,
                 not_ready=[m for x in readiness.of_tables(pid, [(catalog, schema, table)]) for m in x["missing"]] if admin else [])


# ── unusual values (anomalies.py) ──
@router.get("/w/{pid}/lh/{catalog}/anomalies", response_class=HTMLResponse)
async def anomalies_page(request: Request, pid: str, catalog: str, schema: str, table: str, look: str = "", user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    columns, r, error = await svc.describe(user, catalog, schema, table), None, ""
    d = {"time": "", "grain": "day", "agg": "count", "measure": "", "group": "", "sense": "normal", "season": "", "gaps": False}
    try:
        d = anomalies.clean({**d, **dict(request.query_params)}, columns)
        if look:
            r = await anomalies.look(user, catalog, schema, table, d)
    except ApiError as e:
        error = str(e)
        d = {**d, **{k: v for k, v in request.query_params.items() if k in d}}
    return await page(request, "anomalies.html", user, ws=ws, catalog=catalog, schema=schema, table=table, d=d, r=r, error=error, ch=anomalies.choices(columns), grains=anomalies.GRAINS, aggs=anomalies.AGGS,
                      sense=anomalies.SENSE, seasons=anomalies.SEASONS, least=4 if d["season"] else anomalies.LEAST, can_write=(await nbstore.access(user, pid))[1])


async def _anomaly(request, user, pid, catalog):
    ws = await _writer(user, pid)
    f = {k: str(v) for k, v in (await request.form()).items()}
    schema, table = f.get("schema", ""), f.get("table", "")
    return ws or await _workspace(user, pid), schema, table, anomalies.clean(f, await svc.describe(user, catalog, schema, table))


@router.post("/w/{pid}/lh/{catalog}/anomalies/alert", response_class=HTMLResponse)
async def anomalies_alert(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    """A new alert's form, filled in (nothing is made yet)."""
    ws, schema, table, d = await _anomaly(request, user, pid, catalog)
    return await page(request, "new_item.html", user, ws=ws, type="alert", label=itm.TYPES["alert"][0], desc=itm.TYPES["alert"][1], realtime=rt.info(pid),
                      identity=pl.identity(pid), a=anomalies.alert(catalog, schema, table, d), **await _alert_ctx(user, pid))


@router.post("/w/{pid}/lh/{catalog}/anomalies/query")
async def anomalies_query(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    _, schema, table, d = await _anomaly(request, user, pid, catalog)
    qid = itm.save_query(pid, None, anomalies.name_of(schema, table, d)[:100], f"lakehouse:{catalog}", anomalies.sql(catalog, schema, table, d, "bad"), user)
    _file_new(request, pid, f"query:{qid}")
    return RedirectResponse(f"/w/{pid}/queries/{qid}", status_code=303)


@router.get("/w/{pid}/lh/{catalog}/table/security", response_class=HTMLResponse)
async def table_security(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _security_tab(request, user, pid, catalog, schema, table)


@router.post("/w/{pid}/lh/{catalog}/table/share", response_class=HTMLResponse)
async def table_share(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), to: str = Form(""), stop: int = Form(0),
                      renew: int = Form(0), reason: str = Form(""), until: str = Form(""), user: User = Depends(current_user)):
    """Share a table read-only with another workspace (sharing.py; across domains with a reason and an end date), renew a share,
    or stop."""
    await _workspace(user, pid)
    try:
        if stop:
            s = await sharing.unshare(user, pid, stop)
            msg = (f"Kept for a data product subscription: that workspace subscribes to a product whose views read {s['schema_name']}.{s['table_name']}, "
                   "so the share stays as the subscription's and goes when the subscription ends." if s.get("kept_for_subscription") else
                   f"No longer shared: people of that workspace can't read {s['schema_name']}.{s['table_name']} any more (shortcuts to it stop working).")
        elif renew:
            s = await sharing.renew(user, pid, renew, until=until or None, reason=reason or None)
            msg = f"Renewed: shared until {s['until']}."
        else:
            s = await sharing.share(user, pid, catalog, schema, table, to, reason=reason, until=until or None)
            msg = f"Shared with {s['with']}: its people can read it (read-only), through a shortcut in one of their lakehouses (New shortcut)." \
                + (f" Until {s['until']} (renewable)." if s.get("until") else "") + (f" Note: {s['warning']}" if s.get("warning") else "")
    except ApiError as e:
        audit.failed(str(e))
        return await _security_tab(request, user, pid, catalog, schema, table, error=str(e))
    return await _security_tab(request, user, pid, catalog, schema, table, message=msg)


@router.post("/w/{pid}/lh/{catalog}/table/security", response_class=HTMLResponse)
async def table_security_save(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    f = await request.form()
    schema, table = str(f.get("schema") or ""), str(f.get("table") or "")
    have = tablesecurity.get(pid, catalog, schema, table)
    d = have["definition"] if have else {"rows": [], "columns": []}
    what = str(f.get("what") or "")
    if what == "row":
        d["rows"].append({"people": [str(p) for p in f.getlist("people")], "filter": str(f.get("filter") or "")})
    elif what == "column":
        d["columns"] = [c for c in d["columns"] if c["column"] != str(f.get("column"))] + [{"column": str(f.get("column") or ""), "mask": str(f.get("mask") or ""), "except": [str(p) for p in f.getlist("except")]}]
    elif what == "unrow":
        i = str(f.get("index"))
        d["rows"] = [r for k, r in enumerate(d["rows"]) if str(k) != i]
    elif what == "uncolumn":
        d["columns"] = [c for c in d["columns"] if c["column"] != str(f.get("column"))]
    try:
        await tablesecurity.save(user, pid, catalog, schema, table, d)
    except ApiError as e:
        audit.failed(str(e))
        return await _security_tab(request, user, pid, catalog, schema, table, error=str(e))
    return await _security_tab(request, user, pid, catalog, schema, table, message="Saved: it holds from the next query on.")


@router.get("/w/{pid}/quality", response_class=HTMLResponse)
async def quality_page(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    from .. import items, qualityincidents, qualityscores
    tables = quality.list_for(pid)
    have = {t["name"] for t in tables}
    try:                                                  # (as this person sees them; the subscribed products' views are checked by their owners)
        without = [t for t in await items.catalog(user, pid) if t["kind"] == "table" and f"{t['endpoint']}.{t['schema']}.{t['name']}" not in have]
    except Exception:                                     # noqa: BLE001 — the page is about those with checks
        without = []
    return await page(request, "quality.html", user, ws=ws, tables=tables, without=without, rollup=qualityscores.workspace(pid), unusual=quality.unusual(pid),
                      now=qualityincidents.open_by_table(pid), mine={pid, *await _member_of(user)}, closed=[i for i in qualityincidents.for_workspace(pid) if i["state"] == "closed"])


@router.get("/w/{pid}/lh/{catalog}/table/quality", response_class=HTMLResponse)
async def table_quality(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _quality_tab(request, user, pid, catalog, schema, table)


@router.post("/w/{pid}/lh/{catalog}/table/private", response_class=HTMLResponse)
async def table_private(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), what: str = Form("scan"), column: str = Form(""), user: User = Depends(current_user)):
    """Look at a table for private data, or say that a column isn't (or is after all)."""
    await _writer(user, pid)
    try:
        if what == "scan":
            found = await privatedata.now(user, pid, catalog, schema, table)
            message = f"{len(found)} column{'s' if len(found) != 1 else ''} look{'s' if len(found) == 1 else ''} like private data."
        else:
            await privatedata.dismiss(user, pid, catalog, schema, table, column, what == "dismiss")
            message = ""
    except ApiError as e:
        audit.failed(str(e))
        return await _security_tab(request, user, pid, catalog, schema, table, error=str(e))
    return await _security_tab(request, user, pid, catalog, schema, table, message=message)


async def _quality_change(request, user, pid, catalog, schema, table, change):
    await _writer(user, pid)
    q = quality.find(pid, catalog, schema, table) or {"checks": [], "schedule": "", "emails": "", "webhook": ""}
    try:
        message = await change(q)
    except ApiError as e:
        audit.failed(str(e))
        return await _quality_tab(request, user, pid, catalog, schema, table, error=str(e))
    return await _quality_tab(request, user, pid, catalog, schema, table, message=message)


@router.post("/w/{pid}/lh/{catalog}/table/quality/add", response_class=HTMLResponse)
async def table_quality_add(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    f = await request.form()
    import json as _json
    one = _json.loads(f["check_json"]) if f.get("check_json") else check_from_form(f)       # (a suggestion taken as it was measured)
    one.setdefault("columns", [])
    # (no empty values on several columns: a check each)
    new = [{**one, "columns": [c]} for c in one["columns"]] if one["kind"] == "not_null" and len(one["columns"]) > 1 else [one]
    schema, table = str(f.get("schema") or ""), str(f.get("table") or "")

    async def change(q):
        await quality.save(user, pid, catalog, schema, table, [*q["checks"], *new], q["schedule"], q["emails"], q["webhook"])
        return "Added. Check now to see its %."
    return await _quality_change(request, user, pid, catalog, schema, table, change)


@router.post("/w/{pid}/lh/{catalog}/table/quality/suggest", response_class=HTMLResponse)
async def table_quality_suggest(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), ask: str = Form(""),
                                user: User = Depends(current_user)):
    """AI: checks drafted from what's asked (or from the table's columns), each measured on the data, for the person to add."""
    from .. import qualityai
    if not (await nbstore.access(user, pid))[1]:
        return HTMLResponse('<p class="notice error">Writers of the workspace add checks.</p>')
    try:
        got = await qualityai.suggest(user, pid, catalog, schema, table, ask)
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>')
    return _part(request, "_quality_suggest.html", user, got=got, pid=pid, catalog=catalog, schema=schema, table=table)


@router.get("/w/{pid}/lh/{catalog}/table/quality/odcs")
async def table_quality_odcs(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """The table's checks as the quality of an Open Data Contract Standard (v3) document (YAML)."""
    from fastapi.responses import Response
    from .. import qualityodcs
    await _workspace(user, pid)
    text = qualityodcs.export(quality.find(pid, catalog, schema, table), catalog, schema, table)
    return Response(text, media_type="application/yaml", headers={"Content-Disposition": f'attachment; filename="{table}.odcs.yaml"'})


@router.post("/w/{pid}/lh/{catalog}/table/quality/odcs", response_class=HTMLResponse)
async def table_quality_odcs_import(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), text: str = Form(""),
                                    user: User = Depends(current_user)):
    """Checks from an ODCS document's quality, added to the table's (those it has already stay as they are)."""
    from .. import qualityodcs
    skipped: list[str] = []

    async def change(q):
        new, skip = qualityodcs.parse(text, catalog, schema, table)
        skipped.extend(skip)
        have = {quality._key(quality.qr.clean(c)) for c in q["checks"]}
        add = [c for c in new if quality._key(quality.qr.clean(c)) not in have]
        if not add:
            raise ApiError("Nothing new in it" + (f"; skipped: {'; '.join(skip[:5])}" if skip else "") + ".")
        await quality.save(user, pid, catalog, schema, table, [*q["checks"], *add], q["schedule"], q["emails"], q["webhook"])
        return f"Imported {len(add)} check{'s' if len(add) != 1 else ''}." + (f" Skipped {len(skip)}: {'; '.join(skip[:5])}" if skip else "")
    return await _quality_change(request, user, pid, catalog, schema, table, change)


@router.post("/w/{pid}/lh/{catalog}/table/quality/preview", response_class=HTMLResponse)
async def table_quality_preview(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    """A check as it would come out now, before it's added: its %, the % per slice and some failing rows."""
    f = await request.form()
    schema, table = str(f.get("schema") or ""), str(f.get("table") or "")
    try:
        got = await quality.preview(user, pid, catalog, schema, table, check_from_form(f))
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>')
    return _part(request, "_quality_preview.html", user, p=got, pid=pid, catalog=catalog)


@router.get("/w/{pid}/lh/{catalog}/table/quality/check", response_class=HTMLResponse)
async def table_quality_check(request: Request, pid: str, catalog: str, schema: str, table: str, check: int, result: int | None = None,
                              user: User = Depends(current_user), explained: dict | None = None):
    """One check: its history, the % per slice, and its failing rows (as they were at that run, under the viewer's security)."""
    await _workspace(user, pid)
    q = quality.find(pid, catalog, schema, table)
    c = next((x for x in (q or {}).get("checks", []) if x["id"] == check), None)
    if not c:
        return HTMLResponse('<p class="notice error">That check isn\'t there any more.</p>')
    full = [quality._result(h) for h in db.q("select id, run, at, ok, value, text, via, who, in_scope, passed, pct, slices, extra, snapshot, broken, "
                                               "sample is not null as sample from quality_results where check_id=? order by id desc limit 60", check)]
    chosen = next((h for h in full if h["id"] == result), full[0] if full else None)
    try:
        rows = quality.failing_first({**c, "catalog": catalog, "schema_name": schema, "table_name": table},
                                     await quality.failing_rows(user, pid, check, chosen["id"]), q["checks"]) if chosen and not chosen["ok"] else None
    except ApiError as e:
        rows = {"error": str(e)}
    from .. import qualityexplain
    can_write = (await nbstore.access(user, pid))[1]
    if not can_write:                      # (slices and the cached explanation were read with full rights: values a viewer's
        for h in full:                     #  rules may hide; a viewer sees the overall result and their own failing rows)
            h["slices"] = None
    return _part(request, "_quality_check.html", user, pid=pid, catalog=catalog, schema=schema, table=table, c=c, history=full, chosen=chosen,
                 rows=rows, why=explained or (qualityexplain.cached(check) if chosen and not result and can_write else None), can_write=can_write)


@router.post("/w/{pid}/lh/{catalog}/table/quality/accept-values", response_class=HTMLResponse)
async def table_quality_accept_values(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), check: int = Form(...),
                                      user: User = Depends(current_user)):
    """What a picklist check found is fine: it becomes what's usual, and the table is checked again."""
    await _writer(user, pid)
    try:
        await quality.accept_values(user, pid, check)
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>')
    return await table_quality_check(request, pid, catalog, schema, table, check, None, user)


@router.post("/w/{pid}/lh/{catalog}/table/quality/explain", response_class=HTMLResponse)
async def table_quality_explain(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), check: int = Form(...),
                                user: User = Depends(current_user)):
    """Why a check fails: where the failures are, since when, what's around the table (read as the person)."""
    from .. import qualityexplain
    await _workspace(user, pid)
    try:
        got = await qualityexplain.explain(user, pid, check)           # (read as the person: theirs to see)
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>')
    return await table_quality_check(request, pid, catalog, schema, table, check, None, user, explained=got)


@router.get("/w/{pid}/quality/incidents/{iid}", response_class=HTMLResponse)
async def quality_incident(request: Request, pid: str, iid: int, user: User = Depends(current_user)):
    from .. import qualityincidents
    ws = await _workspace(user, pid)
    i = qualityincidents.get(iid)
    if not i or i["project_id"] != pid:
        return flash_redirect(f"/w/{pid}/quality", "That incident isn't there.", "error")
    hist = {c["check_id"]: [r["pct"] for r in reversed(db.q("select pct from quality_results where check_id=? and pct is not null order by id desc limit 30", c["check_id"]))]
            for c in i["checks"]}
    return await page(request, "quality_incident.html", user, ws=ws, i=i, hist=hist, may=await qualityincidents.may_act(user, i),
                      explains=bool(_to_explain(pid, i)) and (await nbstore.access(user, pid))[1],
                      failing={c["check_id"]: c for c in _to_explain(pid, i)})


def _to_explain(pid: str, i: dict) -> list[dict]:
    """The checks an incident is about that fail and can run, of this workspace's tables: what "Explain why it fails" looks into."""
    if i["state"] == "closed":
        return []
    here = {t["id"] for t in db.q("select id from quality_tables where project_id=?", pid)}
    return [c for c in i["checks"] if c["role"] == "cause" and c["failing"] and not c["broken"] and c["table_id"] in here][:3]


@router.post("/w/{pid}/quality/incidents/{iid}/explain", response_class=HTMLResponse)
async def quality_incident_explain(request: Request, pid: str, iid: int, user: User = Depends(current_user)):
    """Why its checks fail: the explanation the table's Quality tab gives (table_quality_explain), one card per check."""
    from .. import qualityincidents
    await _workspace(user, pid)
    i = qualityincidents.get(iid)
    if not i or i["project_id"] != pid:
        raise HTTPException(404, "That incident isn't there.")
    cards = [(await table_quality_explain(request, pid, c["catalog"], c["schema_name"], c["table_name"], c["check_id"], user)).body.decode() for c in _to_explain(pid, i)]
    return HTMLResponse("".join(cards) or '<p class="notice">None of its checks fails now.</p>')


async def _affected(request, user, pid: str, iid: int, tell: bool = False, msg: str = "", bad: bool = False):
    """The card "Who is affected" (qualityaffected.py): made after the page, as it asks Superset for the reports."""
    from .. import mailer, qualityaffected, qualityincidents
    await _workspace(user, pid)
    i = qualityincidents.get(iid)
    if not i or i["project_id"] != pid:
        raise HTTPException(404, "That incident isn't there.")
    visible = await _member_of(user)
    a = await qualityaffected.of(user, i, visible)
    others = await qualityaffected.named(a["items"], visible, user.sub)
    may, mail = await qualityincidents.may_act(user, i), mailer.enabled()
    who = await qualityaffected.owners(a["items"], user.sub) if tell and may and mail else None
    return _part(request, "_quality_affected.html", user, i=i, a=a, may=may, mail=mail, who=who, others=others, message=qualityaffected.message(i, a["items"]) if may and not mail else "", kinds=qualityaffected.KINDS, msg=msg, msg_bad=bad)


@router.get("/w/{pid}/quality/incidents/{iid}/affected", response_class=HTMLResponse)
async def quality_incident_affected(request: Request, pid: str, iid: int, tell: int = 0, user: User = Depends(current_user)):
    return await _affected(request, user, pid, iid, bool(tell))


@router.post("/w/{pid}/quality/incidents/{iid}/tell", response_class=HTMLResponse)
async def quality_incident_tell(request: Request, pid: str, iid: int, sub: list[str] = Form([]), note: str = Form(""), user: User = Depends(current_user)):
    """The owners the person ticked get a mail; nothing goes out before this."""
    from .. import audit, qualityaffected, qualityincidents
    await _workspace(user, pid)
    i = qualityincidents.get(iid)
    try:
        if not i or i["project_id"] != pid or not await qualityincidents.may_act(user, i):
            raise ApiError("Its owner, the table's steward and the workspace's writers tell them.")
        got = await qualityaffected.tell(user, i, await _member_of(user), set(sub), note)
    except ApiError as e:
        return await _affected(request, user, pid, iid, msg=str(e), bad=True)
    audit.noted("told", ", ".join(got["sent"]) or "nobody")
    said = ([f"Told {', '.join(got['sent'])}."] if got["sent"] else []) + [f"{n} wasn't told: {why}" for n, why in got["failed"]]
    return await _affected(request, user, pid, iid, msg=" ".join(said), bad=bool(got["failed"]))


@router.post("/w/{pid}/quality/incidents/{iid}")
async def quality_incident_act(pid: str, iid: int, action: str = Form(...), until: str = Form(""), note: str = Form(""),
                               user: User = Depends(current_user)):
    from .. import qualityincidents
    await _workspace(user, pid)
    i = qualityincidents.get(iid)
    back = f"/w/{pid}/quality/incidents/{iid}"
    try:
        if not i or i["project_id"] != pid or not await qualityincidents.may_act(user, i):
            raise ApiError("Its owner, the table's steward and the workspace's writers act on it.")
        if action == "accept":
            qualityincidents.accept(user, iid, until, note)
            return flash_redirect(back, f"Accepted until {until}: it leaves the to-do, and comes back if it gets worse or the date passes.")
        if action == "reopen":
            qualityincidents.reopen(user, iid)
            return flash_redirect(back, "Open again.")
        if action == "take":
            qualityincidents.assign(iid, user.sub, user.name or user.username)
            return flash_redirect(back, "It's yours.")
        raise ApiError("Accept, reopen or take it.")
    except ApiError as e:
        return flash_redirect(back, str(e), "error")


@router.post("/w/{pid}/lh/{catalog}/table/quality/repair", response_class=HTMLResponse)
async def table_quality_repair(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    """A check that can't run (its schema was renamed, say): what it reads, corrected; then the table is checked again."""
    f = await request.form()
    schema, table, cid = str(f.get("schema") or ""), str(f.get("table") or ""), str(f.get("check") or "")

    async def change(q):
        if not cid.isdigit() or not any(c["id"] == int(cid) for c in q["checks"]):
            raise ApiError("That check isn't there any more.")
        await quality.repair(user, pid, int(cid), {k: str(v) for k, v in f.items()})
        got = await quality.run(pid, q["id"], user, "manual", user.name or user.username)
        one = next((c for c in got["checks"] if c["id"] == int(cid)), None)
        return f"Saved, and checked: {one['found']}." if one else "Saved."
    return await _quality_change(request, user, pid, catalog, schema, table, change)


@router.post("/w/{pid}/lh/{catalog}/table/quality/remove", response_class=HTMLResponse)
async def table_quality_remove(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), check: int = Form(...),
                               user: User = Depends(current_user)):
    async def change(q):
        quality.remove(pid, catalog, schema, table, check)
        return "Removed."
    return await _quality_change(request, user, pid, catalog, schema, table, change)


@router.post("/w/{pid}/lh/{catalog}/table/quality/settings", response_class=HTMLResponse)
async def table_quality_settings(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), schedule: str = Form(""),
                                 emails: str = Form(""), webhook: str = Form(""), user: User = Depends(current_user)):
    async def change(q):
        if not q["checks"]:
            raise ApiError("Add a check first.")
        await quality.save(user, pid, catalog, schema, table, q["checks"], schedule, emails, webhook)
        return "Saved."
    return await _quality_change(request, user, pid, catalog, schema, table, change)


@router.post("/w/{pid}/lh/{catalog}/table/quality/run", response_class=HTMLResponse)
async def table_quality_run(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), user: User = Depends(current_user)):
    async def change(q):
        if not q.get("id"):
            raise ApiError("Add a check first.")
        await quality.run(pid, q["id"], user, "manual", user.name or user.username)
        return ""
    return await _quality_change(request, user, pid, catalog, schema, table, change)


@router.get("/w/{pid}/lh/{catalog}/table/lineage", response_class=HTMLResponse)
async def lh_table_lineage(request: Request, pid: str, catalog: str, schema: str, table: str,
                           user: User = Depends(current_user)):
    await _workspace(user, pid)
    lin = await governance.lineage(catalog, schema, table)
    try:
        prods = await governance.products_of(user, catalog, schema, table)
    except Exception as e:                           # noqa: BLE001 — the rest of the tab still shows, and says so
        print(f"studio: products of {catalog}.{schema}.{table}: {e!r}", flush=True)
        prods = None
    from .. import products
    wss = await svc.workspaces(user)
    mine = {w["project-id"] for w in wss}
    folder_pid = {f: p for p, f in nbstore.folder_names(wss).items()}
    where = {r["catalog"]: r["project_id"] for r in db.q("select catalog, project_id from lakehouses")}
    report_ws = {r["dashboard_id"]: r["project_id"] for r in db.q("select dashboard_id, project_id from reports")}
    for side in ("upstream", "downstream"):
        for it in lin[side]:
            if it.get("dash_id"):                    # a report: its page, where the person can go
                if report_ws.get(it["dash_id"]) in mine:
                    it["url"] = f"/w/{report_ws[it['dash_id']]}/report/{it['dash_id']}"
                continue
            if it.get("via_kind") == "notebook":     # the notebook that wrote it
                parts = (it.get("via_ref") or "").split("/")
                if len(parts) == 3 and folder_pid.get(parts[1]) in mine:
                    it["via_url"] = f"/w/{folder_pid[parts[1]]}/nb/{quote(parts[2])}"
            elif it.get("via_kind") == "pipeline":
                p_id = (it.get("via_ref") or "").split(":")[0]
                row = db.q("select project_id from pipelines where id=?", int(p_id)) if p_id.isdigit() else []
                if row and row[0]["project_id"] in mine:
                    it["via_url"] = f"/w/{row[0]['project_id']}/pipelines/{p_id}"
            if it.get("kind") == "files":            # "<lh> · Files/<path>": the lakehouse's Files
                lh = it["name"].split(" · ", 1)[0]
                if where.get(lh) in mine:
                    it["url"] = f"/w/{where[lh]}/lh/{lh}?pane=files"
                continue
            if it.get("kind") == "external":
                continue
            lh, _, rest = it["name"].partition(".")
            s, _, t = rest.partition(".")
            if where.get(lh) in mine:                # a link only where the person can go
                it["url"], it["checked"] = f"/w/{where[lh]}/lh/{lh}?schema={quote(s)}&table={quote(t)}", True
                if s.startswith("product_") and re.search(r"__v\d+_\d+$", t):      # (a view of a product they subscribe to: its schema says no more)
                    it["product_view"], it["shown"] = True, t
                    it["product"] = next((p["name"] for p in products.all_products() if products.view_schema(p) == s), "")
            if lh == catalog:                        # (the lakehouse only where it's another one)
                it.setdefault("shown", rest)
    lin["downstream"].sort(key=lambda it: not it.get("dash_id"))         # (reports, after the products; then tables)
    ups = lin["upstream"]
    stand = tablestate.checks(it["name"] for it in ups if it.get("checked"))
    for it in ups:
        it["checks"], it["checked"] = stand.get(it["name"]), bool(it.get("checked")) and not it.get("product_view")
    ups.sort(key=lambda it: tablestate.WORST.get((it["checks"] or {}).get("state"), 9))          # (what fails first)
    for n, it in enumerate(ups):
        it["at_row"] = n
    return _part(request, "_table_lineage.html", user=user, pid=pid, catalog=catalog, schema=schema, table=table, lin=lin, products=prods,
                 reaches=governance.reaches(lin["downstream"], prods or []))


@router.get("/w/{pid}/lh/{catalog}/table/lineage/when", response_class=HTMLResponse)
async def lh_table_lineage_when(request: Request, pid: str, catalog: str, schema: str, table: str, n: list[str] = Query([]), user: User = Depends(current_user)):
    """The slow part of the Lineage tab, after it: when the tables it's built from ("row:name") changed, asked of each, and the way
    the newest data came."""
    await _workspace(user, pid)
    mine, me = await _member_of(user), f"{catalog}.{schema}.{table}"
    rows = [(i, name) for i, _, name in (x.partition(":") for x in n[:tablestate.MOST]) if i.isdigit() and name.count(".") == 2
            and lakefiles.project_of(name.split(".")[0]) in mine]
    times = await tablestate.changed(user, [name for _, name in rows] + [me])
    way = await tablestate.chain(user, me, mine, dict(times)) if pid in mine else None
    return _part(request, "_table_lineage_when.html", user, catalog=catalog, way=way, times=[(i, times[name]) for i, name in rows if name in times])


@router.get("/w/{pid}/lh/{catalog}/table/column-uses", response_class=HTMLResponse)
async def lh_column_uses(request: Request, pid: str, catalog: str, schema: str, table: str, column: str, user: User = Depends(current_user)):
    """What a column is made of and what uses it (columnlineage.py): a row under it on the Columns tab."""
    from .. import columnuses
    await _workspace(user, pid)
    try:
        u, error = await columnuses.of(user, catalog, schema, table, column, await _member_of(user)), ""
    except ApiError as e:
        u, error = None, str(e)
    return _part(request, "_column_uses.html", user, u=u, error=error)


# ── table history (history.py) ──
async def _history(request, user, pid, catalog, schema, table, message="", error=False):
    _, can_write = await nbstore.access(user, pid)
    h = None
    try:
        h = await history.listing(user, catalog, schema, table)
    except ApiError as e:                                   # (a view, say: it has no history)
        message, error = message or str(e), True
    return _part(request, "_table_history.html", user, pid=pid, catalog=catalog, schema=schema, table=table, h=h, can_write=can_write,
                 keep=maintenance.settings(catalog)["keep_days"], warning=history.warnings(catalog, schema, table), message=message, error=error)


@router.get("/w/{pid}/lh/{catalog}/table/history", response_class=HTMLResponse)
async def lh_table_history(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _history(request, user, pid, catalog, schema, table)


@router.get("/w/{pid}/lh/{catalog}/table/history/preview", response_class=HTMLResponse)
async def lh_table_history_preview(request: Request, pid: str, catalog: str, schema: str, table: str, snapshot: str,
                                   user: User = Depends(current_user)):
    await _workspace(user, pid)
    try:
        cols, rows = await history.preview(user, catalog, schema, table, snapshot)
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>')
    return HTMLResponse("<h4>As it was then (first 100 rows)</h4>" + tpl.get_template("_results.html").render(cols=cols, rows=rows))


@router.post("/w/{pid}/lh/{catalog}/table/history/restore", response_class=HTMLResponse)
async def lh_table_restore(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...),
                           snapshot: str = Form(...), expected: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        await history.restore(user, catalog, schema, table, snapshot, expected)
    except ApiError as e:
        return await _history(request, user, pid, catalog, schema, table, str(e), True)
    return await _history(request, user, pid, catalog, schema, table, "Restored.")


@router.post("/w/{pid}/lh/{catalog}/table/history/copy", response_class=HTMLResponse)
async def lh_table_history_copy(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...),
                                snapshot: str = Form(...), new: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        name = await history.copy(user, catalog, schema, table, snapshot, new)
    except ApiError as e:
        return await _history(request, user, pid, catalog, schema, table, str(e), True)
    s, _, t = name.partition(".")
    return HTMLResponse("", headers={"HX-Redirect": f"/w/{pid}/lh/{catalog}?schema={quote(s)}&table={quote(t)}"})


# ── table maintenance (maintenance.py) ──
def _said(t: dict) -> dict:
    """A table's last maintenance in words (`said`), and the engine's own text when that's something else (`full`)."""
    full = plainwhy.whole(t["message"]) if t["status"] != "success" else t["message"] or ""
    said = plainwhy.cut(plainwhy.plain(full), 200) if t["status"] != "success" else full
    return {"said": said, "full": full if full != said else ""}


def _maintenance_pane(request, user, pid, catalog, can_write, **ctx):
    # what failed first, then the most small files; a night is what was maintained within half a day of the newest
    rows = [{**t, **_said(t), "cleaned": any(w in (t["message"] or "") for w in ("compacted", "expired", "rewritten", "cleaned"))} for t in maintenance.tables_for(catalog)]
    rows.sort(key=lambda t: (t["status"] == "success", -(t["small"] or 0), -(t["files"] or 0)))
    last = max((t["at"] or 0 for t in rows), default=0)
    fresh = [t for t in rows if last and (t["at"] or 0) > last - 43200]
    night = {"n": len(fresh), "day": tpl.env.filters["ts"](last)[:10] if last else "", "cleaned": sum(t["cleaned"] for t in fresh),
             "failed": sum(t["status"] != "success" for t in rows), "older": len(rows) - len(fresh)}
    return _part(request, "_maintenance.html", user, pid=pid, catalog=catalog, can_write=can_write, s=maintenance.settings(catalog),
                 tables=rows, night=night, identity=pl.identity(pid) is not None, start=maintenance.START,
                 end=maintenance.END, orphan_days=maintenance.ORPHAN_DAYS, max_days=maintenance.MAX_KEEP_DAYS, **ctx)


@router.get("/w/{pid}/lh/{catalog}/maintenance", response_class=HTMLResponse)
async def lh_maintenance(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return _maintenance_pane(request, user, pid, catalog, (await nbstore.access(user, pid))[1])


@router.post("/w/{pid}/lh/{catalog}/maintenance", response_class=HTMLResponse)
async def lh_maintenance_save(request: Request, pid: str, catalog: str, keep_days: str = Form(...),
                              user: User = Depends(current_user)):
    """Anyone who can write to the lakehouse may change its retention."""
    await _writer(user, pid)
    maintenance.set_settings(catalog, keep_days, user.username)
    return _maintenance_pane(request, user, pid, catalog, True, message="Saved.")


@router.post("/w/{pid}/lh/{catalog}/maintenance/run", response_class=HTMLResponse)
async def lh_maintenance_run(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return _maintenance_pane(request, user, pid, catalog, True, job=jobs.get(maintenance.start(pid, catalog, user.username)))


async def _table_maintenance(request, user, pid, catalog, schema, table, can_write, job=None):
    st, error = None, ""
    try:
        if pl.identity(pid) is None:
            raise ApiError("Maintenance runs as the workspace identity: create it first (Settings).")
        st = await maintenance.stats(maintenance.Token(pid), catalog, schema, table)
    except Exception as e:                                # noqa: BLE001 — e.g. a view
        error = str(getattr(e, "message", "") or e)[:300]
    last = [t for t in maintenance.tables_for(catalog) if (t["schema_name"], t["table_name"]) == (schema, table)]
    return _part(request, "_table_maintenance.html", user, pid=pid, catalog=catalog, schema=schema, table=table, st=st, error=error,
                 last={**last[0], **_said(last[0])} if last else None, keep=maintenance.settings(catalog)["keep_days"], can_write=can_write and not error, job=job)


@router.get("/w/{pid}/lh/{catalog}/table/maintenance", response_class=HTMLResponse)
async def lh_table_maintenance(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _table_maintenance(request, user, pid, catalog, schema, table, (await nbstore.access(user, pid))[1])


@router.post("/w/{pid}/lh/{catalog}/table/maintenance", response_class=HTMLResponse)
async def lh_table_maintain(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    job = jobs.get(maintenance.start(pid, catalog, user.username, (schema, table)))
    return await _table_maintenance(request, user, pid, catalog, schema, table, True, job)


async def _lakeviews_pane(request, user, pid, catalog, message="", error=False, job=None):
    _, can_write = await nbstore.access(user, pid)
    views = lakeviews.list_for(catalog)
    schedules = [p for p in pl.list_for(pid) if any(
        s.get("kind") == "sql" and s.get("lakehouse") == catalog and lakeviews.is_statement(s.get("sql", ""))
        for s in p["steps"])]
    from .. import shownames
    runs = lakeviews.runs_for(catalog, 10)
    names = await shownames.of({r["who"] for r in runs}, {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)})
    return _part(request, "_lakeviews.html", pid=pid, catalog=catalog, views=views, can_write=can_write, watch=lakeviews.watching(catalog),
                 lineage=lakeviews.lineage(catalog) if views else [], runs=runs, names=names,
                 schedules=schedules, message=message, error=error,
                 job=job, job_elapsed=int(time.time() - job["started"]) if job else 0)


@router.post("/w/{pid}/lh/{catalog}/lakeviews/onchange", response_class=HTMLResponse)
async def lh_lakeviews_onchange(request: Request, pid: str, catalog: str, on: str = Form(""), user: User = Depends(current_user)):
    await _writer(user, pid)
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    if on and pl.identity(pid) is None:
        return await _lakeviews_pane(request, user, pid, catalog, "Refreshing on change runs as the workspace identity: turn on pipelines first (Settings).", error=True)
    lakeviews.set_on_change(catalog, bool(on), user.username)
    audit.record(user.username, user.sub, "studio", "Set lake views to refresh on change" if on else "Stopped refreshing lake views on change", pid, catalog)
    return await _lakeviews_pane(request, user, pid, catalog, "They refresh within a few minutes of a change to what they read." if on else "No longer refreshed on change.")


@router.get("/w/{pid}/lh/{catalog}/lakeviews", response_class=HTMLResponse)
async def lh_lakeviews(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _lakeviews_pane(request, user, pid, catalog)


@router.post("/w/{pid}/lh/{catalog}/lakeviews/refresh", response_class=HTMLResponse)
async def lh_lakeviews_refresh(request: Request, pid: str, catalog: str, view: str = Form(""),
                               user: User = Depends(current_user)):
    await _writer(user, pid)
    if not view:                                   # every view, in lineage order: a background job
        async def work():
            r = await lakeviews.refresh(user, catalog, None, trigger="job")
            bad = [d for d in r["views"] if d["status"] != "success"]
            if bad:
                raise RuntimeError(f"{len(bad)} of {len(r['views'])} view(s) didn't refresh: "
                                   + "; ".join(f"{d['view']}: {d['message']}" for d in bad))
            return f"Refreshed {len(r['views'])} view(s)."
        jid = jobs.start(pid, "lakeviews", f"Refresh lake views ({catalog})",
                         f"/w/{pid}/lh/{catalog}?pane=lakeviews", user.username, work)
        return await _lakeviews_pane(request, user, pid, catalog, job=jobs.get(jid))
    names = [lakeviews.resolve(view, catalog)] if view else None
    r = await lakeviews.refresh(user, catalog, names)
    bad = [d for d in r["views"] if d["status"] != "success"]
    msg = (f"Refreshed {len(r['views'])} view(s)." if not bad else
           f"{len(bad)} of {len(r['views'])} view(s) didn't refresh: " + "; ".join(f"{d['view']}: {d['message']}" for d in bad))
    return await _lakeviews_pane(request, user, pid, catalog, msg, error=bool(bad))


@router.post("/w/{pid}/lh/{catalog}/lakeviews/schedule", response_class=HTMLResponse)
async def lh_lakeviews_schedule(request: Request, pid: str, catalog: str, schedule: str = Form(""),
                                user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    if pl.identity(pid) is None:
        await pl.enable(user, pid, ws["project-name"])
    try:
        pl.create(pid, f"Refresh lake views ({catalog})", [{"kind": "sql", "lakehouse": catalog,
                                                           "sql": "REFRESH MATERIALIZED LAKE VIEWS"}], schedule, user)
    except ApiError as e:
        return await _lakeviews_pane(request, user, pid, catalog, str(e), error=True)
    return await _lakeviews_pane(request, user, pid, catalog,
                                 f"Scheduled: {schedules.describe(schedule)}." if schedule
                                 else "Pipeline created: run it from its page.")


@router.post("/w/{pid}/lh/{catalog}/lakeviews/schedule/{pipeline_id}", response_class=HTMLResponse)
async def lh_lakeviews_reschedule(request: Request, pid: str, catalog: str, pipeline_id: int,
                                  schedule: str = Form(""), user: User = Depends(current_user)):
    await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    if not any(s.get("kind") == "sql" and s.get("lakehouse") == catalog and lakeviews.is_statement(s.get("sql", ""))
               for s in p["steps"]):
        raise ApiError("That pipeline doesn't refresh this lakehouse's lake views.")
    try:
        pl.update(pid, pipeline_id, p["name"], p["steps"], schedule)
    except ApiError as e:
        return await _lakeviews_pane(request, user, pid, catalog, str(e), error=True)
    return await _lakeviews_pane(request, user, pid, catalog, f"{p['name']}: {schedules.describe(schedule)}.")


@router.get("/w/{pid}/lh/{catalog}/new-table", response_class=HTMLResponse)
async def lh_new_table_form(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return _part(request, "_new_table.html", pid=pid, catalog=catalog, form={}, error=None, schemas=await _own_schemas(user, catalog))


async def _own_schemas(user, catalog: str) -> list[str]:
    """The schemas a new table may go in, those with tables first, by layer; not a product's or the platform's."""
    from .lakehouse import LAYERS, _layer
    try:
        have = [s for s in await svc.explore(user, catalog) if _layer(s["schema"]) not in ("product", "monitoring") and not s.get("denied")]
    except ApiError:                                        # (the form works without the list)
        return []
    return [s["schema"] for s in sorted(have, key=lambda s: (not s["tables"], LAYERS.index(_layer(s["schema"])), s["schema"]))]


@router.post("/w/{pid}/lh/{catalog}/new-table", response_class=HTMLResponse)
async def lh_new_table(request: Request, pid: str, catalog: str, schema: str = Form(""), new_schema: str = Form(""),
                       table: str = Form(...), columns: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    schema = schema or new_schema.strip()                   # ("A new schema…" in the list: its name beside it)
    try:
        await svc.create_table(user, catalog, schema, table, columns)
    except ApiError as e:
        return _part(request, "_new_table.html", pid=pid, catalog=catalog, error=str(e), schemas=await _own_schemas(user, catalog),
                     form={"schema": schema, "table": table, "columns": columns})
    return HTMLResponse("", headers={"HX-Redirect": f"/w/{pid}/lh/{catalog}?schema={schema}&table={table}"})


@router.post("/w/{pid}/lh/{catalog}/drop")
async def lh_drop(pid: str, catalog: str, schema: str = Form(...), table: str = Form(...),
                  kind: str = Form("table"), user: User = Depends(current_user)):
    await _writer(user, pid)
    await svc.drop_table(user, catalog, schema, table, view=(kind == "view"))
    marks.forget(pid, f"table:{catalog}.{schema}.{table}")
    return flash_redirect(f"/w/{pid}/lh/{catalog}", f"Dropped {schema}.{table}: restorable for {dropped.KEEP_DAYS} days (Recycle bin).")
