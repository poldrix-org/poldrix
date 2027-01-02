"""Query Studio: the SQL editors' helpers and the Visual view (sqltools.py, visualquery.py)."""
import asyncio
import contextlib
import re
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import JSONResponse, HTMLResponse
from .. import datagov, marks, db, productviews, results, semantic, services as svc, tablesecurity
from ..auth import User, current_user
from ..services import ApiError
from .common import _download, _file_new, _part, _sql_target, _workspace, _writer, tpl

router = APIRouter()


# ── Query Studio: the SQL editors' helpers and the Visual view (sqltools.py, visualquery.py) ──
EDITOR_ROWS = 10_000          # rows an editor's result may show at most (Show more)


def _editor_text(sql: str, form) -> str:
    """What runs: the selection or the statement at the cursor when the editor sends one (only), else all of it."""
    only = str(form.get("only") or "")
    return only if only.strip() else sql


def _editor_limit(form) -> int:
    try:
        n = int(form.get("limit") or results.SHOWN)
    except ValueError:
        n = results.SHOWN
    return max(1, min(n, EDITOR_ROWS))


@contextlib.contextmanager
def _editor_run(user, form):
    """The run's id (from the editor) while it runs, so its Stop can cancel it (services.stop_run)."""
    rid = str(form.get("run") or "")
    tok = svc.RUN.set((user.sub, rid)) if re.fullmatch(r"[A-Za-z0-9_-]{6,40}", rid) else None
    try:
        yield
    finally:
        if tok is not None:
            svc.RUN.reset(tok)


@contextlib.contextmanager
def svc_types():
    """The column types of the result run in this block (a list, filled when it's done)."""
    types: list = []
    tok = svc._TYPES.set(types)
    try:
        yield types
    finally:
        svc._TYPES.reset(tok)


def _limits_for(user, catalog: str, sql: str) -> list[str]:
    """What the tables' rules hide of a query's result from this person: rows, masked columns (in words)."""
    import sqlglot
    from sqlglot import exp
    try:
        tree = sqlglot.parse_one(sql, read="trino")
    except Exception:                                      # noqa: BLE001 (no notice is better than a wrong one)
        return []
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    out, seen = [], set()
    for t in tree.find_all(exp.Table):
        if not t.name or (not t.db and t.name.lower() in ctes):
            continue
        name = f"{(t.catalog or catalog).lower()}.{(t.db or svc.DEFAULT_SCHEMA).lower()}.{t.name.lower()}"
        if name in seen:
            continue
        seen.add(name)
        lim = tablesecurity.for_person(user.sub, name)
        if not lim:
            continue
        short = name.split(".", 1)[1]
        prod = [w for w in lim.get("why") or [] if "data product" in w]
        if lim.get("rows"):
            by = next((w.split(": ", 1)[1] for w in prod if w.startswith("rows: ")), "")
            out.append(f"Row rules on {short} show you only some of its rows" + (f" ({by})." if by else "."))
        if lim.get("masked"):
            by = sorted({w.split(" by ", 1)[1] for w in prod if not w.startswith("rows: ")})
            out.append(f"Masked for you in {short}: {', '.join(sorted(lim['masked']))}" + (f" ({'; '.join(by)})." if by else "."))
    return out


def _result_extras(user, pid: str, target: str, sql: str, types: list, limit: int) -> dict:
    """What an editor's result needs besides its rows: its query and types (profiles, Show more), the rules that limit it."""
    lake = target.startswith("lakehouse:")
    return {"qs_result": {"pid": pid, "target": target, "sql": sql, "types": list(types), "limit": limit,
                   "profile": lake and results.reads(sql) and re.match(r"^[\s(]*(select|with)\b", sql, re.I) is not None,
                   "more": results.reads(sql) and limit < EDITOR_ROWS,
                   "limits": _limits_for(user, target.split(":", 1)[1], sql) if lake else []}}


@router.post("/w/{pid}/sql-stop")
async def sql_stop(pid: str, run: str = Form(...), user: User = Depends(current_user)):
    """Stop what an editor's run has running (the person's own only: runs are kept by person)."""
    await _workspace(user, pid)
    return JSONResponse({"stopped": svc.stop_run(user.sub, run)})


@router.post("/w/{pid}/sql-format")
async def sql_format(pid: str, sql: str = Form(...), target: str = Form(""), user: User = Depends(current_user)):
    from .. import sqltools
    await _workspace(user, pid)
    return JSONResponse({"sql": await asyncio.to_thread(sqltools.format_sql, sql, "eventhouse" if target == "eventhouse" else "trino")})


@router.get("/w/{pid}/sql-schema")
async def sql_schema(pid: str, target: str, user: User = Depends(current_user)):
    """The tables and columns an editor's target has, as the person: for completion and the table list."""
    from .. import sqlai
    await _sql_target(user, pid, target)
    tables = await sqlai.tables_of(user, pid, target)
    start = {}
    if target.startswith("lakehouse:"):
        lh, mark = target.split(":", 1)[1], marks.all_for(pid)
        start = _start_groups(tables, {t for t in tables if (m := mark.get(datagov.table_ref(lh, *t.split(".", 1)))) and m.get("state") == "certified" and not m.get("expired")})
    return JSONResponse({"tables": {t: [c.split(" ", 1) if " " in c else [c, ""] for c in cols] for t, cols in tables.items()}, "start": start},
                        headers={"Cache-Control": "private, max-age=60"})


def _start_groups(names, certified=()) -> dict:
    """What a new visual query may start from: {"main", "products", "other"}, each [{"schema", "tables"}]. main: the gold and the
    certified tables (all but the products' when there are none); products: each view once, its newest version."""
    schemas: dict[str, list[str]] = {}
    for t in sorted(names):
        schema, _, name = t.partition(".")
        if schema not in ("dataflow_staging", "information_schema"):
            schemas.setdefault(schema, []).append(name)
    out: dict[str, list] = {"main": [], "products": [], "other": []}
    for schema, ts in schemas.items():
        top, old = productviews.newest(schema, ts)
        parts: dict[str, list] = {}
        for n in ts:
            if n in old:
                continue
            shown, version = top.get(n) or (n, "")
            ok = f"{schema}.{n}" in certified
            part = "products" if schema.startswith("product_") else "main" if ok or schema.startswith("gold") else "other"
            parts.setdefault(part, []).append({"name": f"{schema}.{n}", "shown": shown, "version": version, "certified": ok})
        for part, rows in parts.items():
            out[part].append({"schema": schema, "tables": rows})
    return out if out["main"] else {**out, "main": out["other"], "other": []}


@router.get("/w/{pid}/sql-explorer", response_class=HTMLResponse)
async def sql_explorer(request: Request, pid: str, target: str, user: User = Depends(current_user)):
    """The table list beside an editor: tables and views with their columns, certified or promoted, described, and what
    the table rules mask for this person."""
    from .. import sqlai
    await _sql_target(user, pid, target)
    if target == "eventhouse":
        tables, lh = await sqlai.tables_of(user, pid, target), ""
    else:
        lh = target.split(":", 1)[1]
        tables = await sqlai.tables_of(user, pid, target)
    infos, mark = datagov.all_info(pid), marks.all_for(pid)
    out = []
    for t, cols in sorted(tables.items()):
        if t.startswith(("dataflow_staging.", "information_schema.")):
            continue
        ref = datagov.table_ref(lh, *t.split(".", 1)) if lh else ""
        info, m = infos.get(ref) or {}, mark.get(ref) or {}
        lim = tablesecurity.for_person(user.sub, f"{lh}.{t}") if lh else None
        ci = datagov.columns_info(pid, ref) if ref else {}
        split = [c.split(" ", 1) if " " in c else [c, ""] for c in cols]
        out.append({"name": t, "description": (info.get("description") or "").strip()[:300],
                    "state": "" if m.get("expired") else (m.get("state") or ""), "rows_limited": bool(lim and lim.get("rows")),
                    "columns": [{"name": n, "type": ty, "masked": bool(lim and n in (lim.get("masked") or {})),
                                 "description": ((ci.get(n) or {}).get("description") or "")[:200]} for n, ty in split]})
    schemas: dict[str, list] = {}
    for t in out:
        schemas.setdefault(t["name"].rpartition(".")[0], []).append(t)
    out = []
    for schema, ts in schemas.items():                                        # (a product's earlier versions after its newest, folded)
        top, old = productviews.newest(schema if lh else "", [t["name"].rpartition(".")[2] for t in ts])
        for t in ts:
            name = t["name"].rpartition(".")[2]
            t["shown"], t["version"] = top.get(name) or (name, "")
            t["older"], t["schema"] = name in old, schema
        out += sorted(ts, key=lambda t: t["older"])
    measures = []
    if lh:
        for mdl in semantic.list_for(pid):
            for ms in mdl["definition"].get("measures") or []:
                measures.append({"model": mdl["name"], "model_id": mdl["id"], "name": ms["name"], "expression": ms.get("expression") or "",
                                 "table": next((t.get("table") for t in mdl["definition"].get("tables") or [] if t.get("name") == ms.get("table")), ""),
                                 "description": (ms.get("description") or "")[:200]})
    return _part(request, "_sql_explorer.html", user, pid=pid, target=target, tables=out, measures=measures[:200])


@router.post("/w/{pid}/sql-profile")
async def sql_profile(pid: str, sql: str = Form(...), target: str = Form(...), exact: str = Form(""), user: User = Depends(current_user)):
    """A result's columns profiled (sqltools.py): its query again, as the person; on a sample past a million rows."""
    from .. import sqltools
    await _sql_target(user, pid, target)
    if not target.startswith("lakehouse:") or not results.reads(sql):
        raise ApiError("Profiles are of one query that reads, on a lakehouse.")
    cat, q = target.split(":", 1)[1], (svc.split_sql(sql) or [sql])[0]
    cols = await svc.query_columns(user, q, cat)
    _, n = await svc.run_sql(user, sqltools.count_sql(q), catalog=cat, limit=1)
    sample = sqltools.sample_for(int(n[0][0] or 0) if n else 0, bool(exact))
    _, row = await svc.run_sql(user, sqltools.profile_sql(q, cols[:60], sample), catalog=cat, limit=1)
    prof = sqltools.parse_profile(cols[:60], list(row[0]), sample)
    prof["rows"] = int(n[0][0] or 0) if n else prof["rows"]
    ranges = sqltools.numbers_of(prof)
    if ranges and (hq := sqltools.histogram_sql(q, ranges, sample)):
        _, h = await svc.run_sql(user, hq, catalog=cat, limit=1)
        hist = sqltools.parse_histograms(ranges, list(h[0]) if h else [])
        for c in prof["columns"]:
            if c["name"] in hist:
                c["histogram"] = hist[c["name"]]
    return JSONResponse(prof)


@router.post("/w/{pid}/sql-refine")
async def sql_refine(pid: str, sql: str = Form(...), column: str = Form(""), op: str = Form("="), value: str = Form(None),
                     low: str = Form(None), high: str = Form(None), last: str = Form(""), sort: str = Form(""), desc: str = Form(""),
                     type: str = Form(""), user: User = Depends(current_user)):
    """A click on a result's profile (or column) as the SQL that does it: a filter or a sort."""
    from .. import sqltools
    await _workspace(user, pid)
    action = {"sort": sort, "desc": bool(desc)} if sort else {"filter": column, "op": op, "value": value, "low": low, "high": high, "last": bool(last)}
    return JSONResponse({"sql": sqltools.refine(sql, action, type)})


@router.post("/w/{pid}/sql-explain", response_class=HTMLResponse)
async def sql_explain(request: Request, pid: str, sql: str = Form(...), target: str = Form(...), only: str = Form(""),
                      user: User = Depends(current_user)):
    """The plan of a query (EXPLAIN), as a tree, with what it reads: the tables, the filters pushed to them, estimates, and
    how many data files and bytes each table has."""
    from .. import sqltools
    await _sql_target(user, pid, target)
    if not target.startswith("lakehouse:"):
        raise ApiError("Plans are of queries on a lakehouse.")
    cat = target.split(":", 1)[1]
    parts = svc.split_sql(svc.short(only if only.strip() else sql))
    if len(parts) != 1:
        raise ApiError("Select one statement to see its plan.")
    _, rows = await svc.run_sql(user, sqltools.explain_sql(parts[0]), catalog=cat, limit=5)
    tree = sqltools.plan_tree(rows[0][0] if rows else "")
    io = {"tables": []}
    with contextlib.suppress(ApiError):
        _, r2 = await svc.run_sql(user, sqltools.io_sql(parts[0]), catalog=cat, limit=5)
        io = sqltools.io_summary(r2[0][0] if r2 else "")
    for t in io["tables"]:
        bits = t["table"].split(".")
        if len(bits) == 3:
            with contextlib.suppress(ApiError):
                _, f = await svc.run_sql(user, f"SELECT count(*), sum(file_size_in_bytes), sum(record_count) FROM {svc._q(bits[0], bits[1], bits[2] + '$files')}", catalog=cat, limit=1)
                t["files"], t["stored"], t["records"] = (f[0][0], f[0][1], f[0][2]) if f else (None, None, None)
    return _part(request, "_explain.html", user, tree=tree, io=io, size=sqltools.size)


# the Visual view
async def _visual_args(request, user, pid: str) -> dict:
    await _workspace(user, pid)
    try:
        body = await request.json()
    except ValueError:
        raise ApiError("Send the query as JSON.") from None
    if not isinstance(body, dict):
        raise ApiError("Send the query as JSON.")
    if body.get("dataflow") not in (None, ""):                # (a dataflow's editor: its own, writers only)
        from .. import dataflows
        await _writer(user, pid)
        d = str(body["dataflow"])
        body["df_id"] = int(d) if d.isdigit() else None
        if body["df_id"]:
            dataflows.get(pid, body["df_id"])
        body["is_df"] = True
    else:
        body["df_id"], body["is_df"] = None, False
    return body


@router.post("/w/{pid}/qs/check")
async def qs_check(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import visualquery as vq
    b = await _visual_args(request, user, pid)
    return JSONResponse(await vq.check(user, pid, b.get("spec") or {}, b["df_id"], b["is_df"]))


@router.post("/w/{pid}/qs/counts")
async def qs_counts(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import visualquery as vq
    b = await _visual_args(request, user, pid)
    return JSONResponse(await vq.counts(user, pid, b.get("spec") or {}, b["df_id"], b["is_df"]))


@router.post("/w/{pid}/qs/preview", response_class=HTMLResponse)
async def qs_preview(request: Request, pid: str, user: User = Depends(current_user)):
    """The rows after a step of a visual query (a result like the SQL view's, with profiles)."""
    from .. import visualquery as vq
    b = await _visual_args(request, user, pid)
    spec = vq.clean(b.get("spec") or {}, b["is_df"])
    at = int(b.get("at") if b.get("at") is not None else len(spec["steps"]))
    if not vq.in_engine(spec):                              # (a file or a connection: its rows as the dataflow's preview has them)
        from .. import dataflows
        dst = spec.get("destination") or {}
        out = await dataflows.preview(user, pid, {**spec, "destination": {**dst, "table": dst.get("table") or "dataflow_preview.x"}}, at, b["df_id"])
        return tpl.TemplateResponse(request, "_results.html", {"cols": out["columns"], "rows": out["rows"], "download": None,
                                                               "sql_shown": "" if out["engine"] == "trino" else f"(the first rows of the {'file' if out['engine'] == 'duckdb' else 'connection'}: a run reads all of it)"})
    query = await vq.rows_query(user, pid, spec, at, b["df_id"], b["is_df"])
    lh = spec["source"].get("lakehouse") or spec["destination"]["lakehouse"]
    target, limit = f"lakehouse:{lh}", _editor_limit(b)
    with _editor_run(user, b), svc_types() as types:
        cols, rows = await results.noted(user, pid, target, query, svc.run_sql(user, query, catalog=lh, limit=limit))
    return tpl.TemplateResponse(request, "_results.html", {"cols": cols, "rows": rows, "download": _download(pid, target, query),
                                                           **_result_extras(user, pid, target, query, types, limit)})


@router.post("/w/{pid}/qs/from-sql")
async def qs_from_sql(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import visualquery as vq
    b = await _visual_args(request, user, pid)
    return JSONResponse(await vq.from_sql(user, pid, str(b.get("target") or ""), str(b.get("sql") or ""), b.get("spec")))


@router.post("/w/{pid}/qs/ask")
async def qs_ask(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import visualquery as vq
    b = await _visual_args(request, user, pid)
    return JSONResponse(await vq.ask(user, pid, b.get("spec") or {}, str(b.get("ask") or ""), b["df_id"], b["is_df"]))


@router.post("/w/{pid}/qs/promote")
async def qs_promote(request: Request, pid: str, user: User = Depends(current_user)):
    """A query made into a view, materialized lake view, table, dataflow or pipeline step (querypromote.py); notebook code
    comes back as text to copy."""
    from .. import querypromote as qp, visualquery as vq
    f = {k: str(v) for k, v in (await request.form()).items()}
    kind = f.get("kind") or ""
    if kind == "notebook":
        await _workspace(user, pid)
    else:
        await _writer(user, pid)
    lh, query, spec = await qp.query_of(user, pid, f.get("target") or "", f.get("mode") or "sql", f.get("sql") or "", f.get("spec") or "null")
    if kind == "notebook":
        if spec:
            _, _, stats = await vq.compiled(user, pid, spec)
            code = qp.pyspark(spec, stats["cols"])
        else:
            code = qp.pyspark_sql(query, lh)
        return JSONResponse({"code": code})
    url, text = await qp.make(user, pid, kind, lh, query, spec, f)
    if kind == "dataflow":
        _file_new(request, pid, f"dataflow:{url.rsplit('/', 1)[-1]}")
    return JSONResponse({"url": url, "text": text})


@router.post("/me/query-lens")
async def query_lens(lens: str = Form(...), user: User = Depends(current_user)):
    """The view (Visual or SQL) the person used last: a new query opens in it."""
    if lens in ("visual", "sql"):
        db.x("insert into prefs (sub, theme, query_lens) values (?, '', ?) on conflict(sub) do update set query_lens=excluded.query_lens", user.sub, lens)
    return JSONResponse({"ok": True})


def _query_lens(user) -> str:
    r = db.q("select query_lens from prefs where sub=?", user.sub)
    return (r[0]["query_lens"] if r else "") or "visual"
