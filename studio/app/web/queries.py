"""Saved SQL queries."""
import asyncio
import json
import re
import time
import urllib.parse
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from .. import (
    queryschedule, audit, procedures, items as itm, lakefiles, nbstore, realtime as rt, recycle, reports as rpt, results,
    services as svc)
from ..auth import User, current_user
from ..services import ApiError
from .common import _download, _endpoints, _file_new, _part, _sql_target, _workspace, _writer, flash_redirect, page, tpl
from .lakehouse import _promote_ctx
from .querystudio import _editor_limit, _editor_run, _editor_text, _query_lens, _result_extras, svc_types

router = APIRouter()


# ── saved SQL queries ──
@router.post("/w/{pid}/queries")
async def new_query(request: Request, pid: str, name: str = Form(...), target: str = Form(...), sql: str = Form("SELECT 1"),
                    query: str = Form(""), mode: str = Form(""), spec: str = Form(""), user: User = Depends(current_user)):
    """A new saved query: empty (in the view the person used last), or what an editor has (its SQL, or its steps)."""
    await _writer(user, pid)
    sql = query or sql
    steps = None
    if mode == "visual" and spec.strip():
        from .. import visualquery as vq
        steps = vq.clean(spec)
        sql, _, _ = await vq.compiled(user, pid, steps)
        target = f"lakehouse:{steps['source']['lakehouse']}"
    visual = steps is not None or (mode != "sql" and target.startswith("lakehouse:") and sql.strip().upper() in ("SELECT 1", "") and _query_lens(user) == "visual")
    qid = itm.save_query(pid, None, name, target, sql, user, mode="visual" if visual else "sql", spec=steps)
    _file_new(request, pid, f"query:{qid}")
    return RedirectResponse(f"/w/{pid}/queries/{qid}", status_code=303)


@router.get("/w/{pid}/queries/{qid}", response_class=HTMLResponse)
async def query_page(request: Request, pid: str, qid: int, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    q = itm.get_query(pid, qid)
    from .. import querysets
    copy_to = []
    if can_write:                                          # (Copy…: to a workspace the person may write in)
        for w in await svc.workspaces(user):
            if w["project-id"] == pid or (await nbstore.access(user, w["project-id"]))[1]:
                copy_to.append({"id": w["project-id"], "name": w["project-name"]})
    spec = json.loads(q["spec"]) if q.get("spec") else None
    return await page(request, "query.html", user, ws=ws, q=q, can_write=can_write, params=procedures.params_of(q), types=procedures.TYPES,
                      endpoints=await _endpoints(user, pid), realtime=rt.info(pid), copy_to=copy_to,
                      qs=querysets.tabs(q["sql"]) if querysets.is_set(q) else None,
                      mode=(q.get("mode") or "sql") if q["target"].startswith("lakehouse:") else "sql", spec=spec,
                      promote=_promote_ctx(pid, can_write) if q["target"].startswith("lakehouse:") else None,
                      sched=queryschedule.of(pid, qid) if q["target"].startswith("lakehouse:") else None)


@router.post("/w/{pid}/queries/{qid}/copy")
async def copy_query(request: Request, pid: str, qid: int, name: str = Form(""), to_workspace: str = Form(""), lakehouse: str = Form(""),
                     user: User = Depends(current_user)):
    """A saved query copied with its context (SQL, parameters, what it runs on), here or into another workspace."""
    await _workspace(user, pid)
    to = to_workspace or pid
    await _writer(user, to)
    try:
        n = itm.copy_query(itm.get_query(pid, qid), to, name, lakehouse, user)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/queries/{qid}", str(e), "error")
    from .. import visualquery
    await visualquery.recompile(user, to, n)
    _file_new(request, to, f"query:{n}")
    return RedirectResponse(f"/w/{to}/queries/{n}", status_code=303)


@router.post("/w/{pid}/queries/{qid}")
async def save_query(request: Request, pid: str, qid: int, name: str = Form(...), target: str = Form(...), sql: str = Form(...),
                     user: User = Depends(current_user)):
    await _writer(user, pid)
    itm.get_query(pid, qid)
    f = await request.form()
    mode, spec = str(f.get("mode") or "") or None, None
    try:
        if mode == "visual":                                 # (its steps are what's kept; the SQL is them compiled)
            from .. import visualquery as vq
            raw = json.loads(str(f.get("spec") or "null") or "null")
            if isinstance(raw, dict) and isinstance(raw.get("source"), dict) and raw["source"].get("kind"):
                spec = vq.clean(raw)
                sql, _, _ = await vq.compiled(user, pid, spec)
                target = f"lakehouse:{spec['source']['lakehouse']}"
            elif target.startswith("lakehouse:"):
                sql = "SELECT 1"
    except (ApiError, ValueError) as e:
        return flash_redirect(f"/w/{pid}/queries/{qid}", "The steps: " + str(e), "error")
    params = [{"name": n, "type": str(f.get(f"ptype.{n}") or "text"), "default": str(f.get(f"pdefault.{n}") or "")} for n in procedures.placeholders(sql)]
    try:
        itm.save_query(pid, qid, name, target, sql, user, params, mode, spec)
        if "schedule" in f:                                  # (the page's schedule: saved with it)
            await queryschedule.save(user, pid, qid, str(f.get("schedule") or ""),
                                     {"mode": f.get("sched_mode"), "table": f.get("sched_table"), "write": f.get("sched_write")})
        else:
            await queryschedule.resync(pid, qid)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/queries/{qid}", str(e), "error")
    return RedirectResponse(f"/w/{pid}/queries/{qid}", status_code=303)


@router.post("/w/{pid}/queries/{qid}/run", response_class=HTMLResponse)
async def run_saved_query(request: Request, pid: str, qid: int, target: str = Form(...), sql: str = Form(...),
                          user: User = Depends(current_user)):
    await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    form = await request.form()
    sql, limit = _editor_text(sql, form), _editor_limit(form)
    if len(sql) > MAX_SCRIPT:
        raise ApiError(f"A script is at most {MAX_SCRIPT:,} characters.")
    with _editor_run(user, form):
        return await _run_saved_query(request, user, pid, qid, target, sql, can_write, limit)


MAX_SCRIPT = 5_000_000                # characters (the engine takes a million in one statement)


async def _run_saved_query(request, user, pid, qid, target, sql, can_write, limit):
    if procedures.placeholders(sql):                      # a procedure: run with the values given (or the defaults)
        f = await request.form()
        q = {**itm.get_query(pid, qid), "sql": sql}
        q["params"] = json.dumps([{"name": n, "type": str(f.get(f"ptype.{n}") or "text"), "default": str(f.get(f"pdefault.{n}") or "")} for n in procedures.placeholders(sql)])
        procedures.check_text(sql)
        sql = procedures.render(q, {n: f.get(f"pvalue.{n}") for n in procedures.placeholders(sql)})
    parts = svc.split_sql(sql) if target != "eventhouse" else [sql]
    from .. import procflow
    if target != "eventhouse" and procflow.has_flow(parts):   # IF / WHILE / variables (procflow.py): the last result
        cols, rows = await results.noted(user, pid, target, sql, procflow.run(parts, lambda st: itm.run_query(user, pid, target, st, can_write)))
        return tpl.TemplateResponse(request, "_results.html", {"cols": cols, "rows": rows, "download": None})
    if len(parts) > 1:                                    # a script: each statement in turn, each with its result
        out = []
        for st in parts:
            try:
                cols, rows = await results.noted(user, pid, target, st, itm.run_query(user, pid, target, st, can_write))
                out.append({"sql": st, "cols": cols, "rows": rows, "download": _download(pid, target, st)})
            except ApiError as e:
                out.append({"sql": st, "error": str(e)})
                break
        return tpl.TemplateResponse(request, "_results_multi.html", {"results": out, "total": len(parts)})
    with svc_types() as types:
        cols, rows = await results.noted(user, pid, target, sql, itm.run_query(user, pid, target, sql, can_write, limit))
    from .. import querysets
    chart = querysets.chart(cols, [list(r) for r in rows]) if (await request.form()).get("chart") else None
    return tpl.TemplateResponse(request, "_results.html", {"cols": cols, "rows": rows, "download": _download(pid, target, sql), "chart": chart,
                                                           **_result_extras(user, pid, target, sql, types, limit)})


@router.post("/w/{pid}/queries/{qid}/run-all", response_class=HTMLResponse)
async def run_queryset(request: Request, pid: str, qid: int, sql: str = Form(...), user: User = Depends(current_user)):
    """A KQL queryset's tabs (querysets.py), each on the eventhouse, a result each (a failing one doesn't stop the others)."""
    from .. import querysets
    await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    out = []
    for t in querysets.tabs(sql):
        try:
            if not t["sql"].strip():
                raise ApiError("empty")
            cols, rows = await results.noted(user, pid, "eventhouse", t["sql"], itm.run_query(user, pid, "eventhouse", t["sql"], can_write))
            out.append({"name": t["name"], "cols": cols, "rows": rows, "download": _download(pid, "eventhouse", t["sql"]),
                        "chart": querysets.chart(cols, [list(r) for r in rows])})
        except ApiError as e:
            out.append({"name": t["name"], "error": str(e)})
    return tpl.TemplateResponse(request, "_queryset_results.html", {"results": out})


async def _to_report(user, pid: str, query: str) -> dict | None:
    """What the "to a report" form under a result needs; None: it isn't offered."""
    if not (results.reads(query) and re.match(r"^[\s(]*(select|with)\b", query, re.I) and (await nbstore.access(user, pid))[1]):
        return None
    return {"pid": pid, "reports": [{"id": r["dashboard_id"], "title": r["title"]} for r in rpt.linked(pid)]}


@router.post("/w/{pid}/sql-download")
async def sql_download(pid: str, query: str = Form(...), target: str = Form(...), format: str = Form("csv"), user: User = Depends(current_user)):
    """A query's result as CSV or Excel (the query runs again, as the person)."""
    await _sql_target(user, pid, target)
    if format not in results.TYPES:
        raise ApiError("CSV or Excel.")
    from .. import dlp, tenant
    tenant.require("downloads")
    warned = await dlp.check_download_now(pid, query, target.split(":", 1)[1], svc.DEFAULT_SCHEMA, sub=user.sub) \
        if target.startswith("lakehouse:") else ""
    cols, rows = await results.fetch(user, pid, target, query, (await nbstore.access(user, pid))[1])
    if warned:                                             # (the private data policy only warns: kept in the audit log)
        audit.record(user.username, user.sub, "studio", "Downloaded unmasked private data", pid=pid, detail={"why": warned[:500]})
    data = await asyncio.to_thread(results.as_csv if format == "csv" else results.as_xlsx, cols, rows)
    return Response(data, media_type=results.TYPES[format], headers={
        "Content-Disposition": f'attachment; filename="result-{time.strftime("%Y%m%d-%H%M%S")}.{format}"', "X-Content-Type-Options": "nosniff"})


@router.post("/w/{pid}/sql-report")
async def sql_report(request: Request, pid: str, query: str = Form(...), target: str = Form(...), name: str = Form(...), report: str = Form("new"), user: User = Depends(current_user)):
    """A query's result as a view, ready to be charted on a report (a new one, or one of the workspace's)."""
    await _writer(user, pid)
    await _sql_target(user, pid, target)
    if not target.startswith("lakehouse:"):
        raise ApiError("Queries on a lakehouse can be put in a report this way.")
    if not results.reads(query):
        raise ApiError("One query that reads (SELECT or WITH) can be put in a report.")
    cat, n = target.split(":", 1)[1], name.strip().lower()
    parts = n.split(".") if "." in n else ["reports", n]
    if len(parts) != 2 or not all(lakefiles.IDENT.match(x) for x in parts):
        raise ApiError("Name the view <name> or <schema>.<name>: lowercase letters, digits and _.")
    if report != "new" and not (report.isdigit() and any(r["dashboard_id"] == int(report) for r in rpt.linked(pid))):
        raise ApiError("This report isn't part of the workspace.")
    await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {svc._q(cat, parts[0])}")
    sql = (svc.split_sql(query) or [query])[0]
    # (as whoever looks: a viewer sees what they may read of the tables underneath)
    await svc.run_sql(user, f"CREATE VIEW {svc._q(cat, *parts)} SECURITY INVOKER AS\n{sql}", catalog=cat)
    if report == "new":
        from .. import nativereports as nr
        rtitle = parts[1].replace("_", " ").capitalize()
        if nr.use_native():
            dash = nr.create_report(pid, rtitle, user)
            _file_new(request, pid, f"report:{dash}")
        else:
            try:
                async with rpt.Superset(user) as sc:
                    dash = await sc.create_dashboard(rtitle)
            except Exception:                                # (nothing left behind: the same name can be tried again)
                await svc.run_sql(user, f"DROP VIEW {svc._q(cat, *parts)}", catalog=cat)
                raise
            rpt.link(pid, dash, rtitle, user)
            from .. import brands
            await brands.brand_new_report(pid, dash)
            _file_new(request, pid, f"report:{dash}")
    else:
        dash = int(report)
    return RedirectResponse(f"/w/{pid}/report/{dash}?chart={urllib.parse.quote(f'{cat}.{parts[0]}.{parts[1]}')}", status_code=303)


@router.get("/w/{pid}/sql-history", response_class=HTMLResponse)
async def sql_history(request: Request, pid: str, target: str, editor: str, user: User = Depends(current_user)):
    await _sql_target(user, pid, target)
    return _part(request, "_query_history.html", user, pid=pid, target=target, editor=editor, items=results.history(user, pid, target))


@router.post("/w/{pid}/sql-history/clear", response_class=HTMLResponse)
async def sql_history_clear(request: Request, pid: str, target: str = Form(...), editor: str = Form(...), user: User = Depends(current_user)):
    await _sql_target(user, pid, target)
    results.clear(user, pid, target)
    return _part(request, "_query_history.html", user, pid=pid, target=target, editor=editor, items=[])


@router.post("/w/{pid}/queries/{qid}/delete")
async def delete_query(pid: str, qid: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    recycle.query(pid, qid, user)
    return RedirectResponse(f"/w/{pid}", status_code=303)


@router.post("/w/{pid}/lh/{catalog}/sql", response_class=HTMLResponse)
async def sql(request: Request, pid: str, catalog: str, query: str = Form(...),
              user: User = Depends(current_user)):
    """The lakehouse SQL editor. A script (statements separated by ;) runs one statement after
    the other, each with its result; the first failure stops it (as in Fabric's editor). A statement that would break a
    table's contract is stopped first (contracts.py). Only the selection, or the statement at the cursor, runs when the
    editor sends it (only)."""
    await _sql_target(user, pid, f"lakehouse:{catalog}")             # (a member of this workspace, on one of its lakehouses)
    form = await request.form()
    with _editor_run(user, form):
        return await _lh_sql(request, user, pid, catalog, _editor_text(query, form), _editor_limit(form))


async def _lh_sql(request, user, pid, catalog, query, limit):
    from .. import contracts
    contracts.check_sql(query, catalog, svc.DEFAULT_SCHEMA)
    parts = svc.split_sql(query)
    if len(parts) <= 1:
        with svc_types() as types:
            cols, rows = await results.noted(user, pid, f"lakehouse:{catalog}", query, svc.run_sql(user, query, catalog=catalog, limit=limit))
        return tpl.TemplateResponse(request, "_results.html", {"cols": cols, "rows": rows, "download": _download(pid, f"lakehouse:{catalog}", query), "to_report": await _to_report(user, pid, query),
                                                               **_result_extras(user, pid, f"lakehouse:{catalog}", query, types, limit)})
    out = []
    for q in parts:
        try:
            cols, rows = await results.noted(user, pid, f"lakehouse:{catalog}", q, svc.run_sql(user, q, catalog=catalog))
            out.append({"sql": q, "cols": cols, "rows": rows, "download": _download(pid, f"lakehouse:{catalog}", q)})
        except ApiError as e:
            out.append({"sql": q, "error": str(e)})
            break
    return tpl.TemplateResponse(request, "_results_multi.html",
                                {"results": out, "total": len(parts)})
