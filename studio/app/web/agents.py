"""Data agents (agents.py), AI for SQL, a lakehouse table's page."""
import asyncio
import re
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from .. import agents, aiconfig, datagov, dataline, maintenance, quality, sharing, items as itm, lakefiles, nbstore, semantic, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _part, _workspace, _writer, flash_redirect, page, tpl
from .governance import _gov_table, _member_of

router = APIRouter()


# ── data agents (agents.py) ──
async def _agent_page(request, user, pid, a):
    ws = await _workspace(user, pid)
    can_write = (await nbstore.access(user, pid))[1]
    tables = []
    if can_write:
        try:
            tables = sorted(f"{t['lakehouse']}.{t['schema']}.{t['name']}" for t in await itm.catalog(user) if t["pid"] == pid)
        except ApiError:
            pass
        tables = sorted({*tables, *sharing.refs_shared_with(pid), *(a["tables"] if a else [])})      # (shared with it: named directly)
    models = semantic.list_for(pid, shared=True)
    cert_map = agents.certification_status(pid, tables or (a["tables"] if a else []))
    has_certified = any(v.get("certified") for v in cert_map.values())
    line = dataline.of(pid, [*a["tables"], *dataline.of_models(pid, [a["model_id"]])], await _member_of(user)) if a else None
    return await page(request, "agent.html", user, ws=ws, a=a, line=line, can_write=can_write, tables=tables, models=models,
                      cert_map=cert_map, has_certified=has_certified, model=tpl.env.globals["ai_for"](user, "agents"))


@router.get("/w/{pid}/agents/new", response_class=HTMLResponse)
async def new_agent(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return await _agent_page(request, user, pid, None)


@router.get("/w/{pid}/agents/{aid}", response_class=HTMLResponse)
async def agent_page(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _agent_page(request, user, pid, agents.get(pid, aid))


@router.post("/w/{pid}/agents")
@router.post("/w/{pid}/agents/{aid}")
async def save_agent(request: Request, pid: str, aid: int = 0, name: str = Form(...), tables: list[str] = Form([]), instructions: str = Form(""),
                     examples: str = Form(""), model_id: int = Form(0), certified_only: bool = Form(False), user: User = Depends(current_user)):
    await _writer(user, pid)
    n = agents.save(pid, aid or None, name, tables, instructions, examples, user, model_id or None, certified_only=certified_only)
    if not aid:
        _file_new(request, pid, f"agent:{n}")
    return flash_redirect(f"/w/{pid}/agents/{n}", "Saved.")


@router.post("/w/{pid}/agents/{aid}/ask")
async def ask_agent(request: Request, pid: str, aid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    a = agents.get(pid, aid)
    if not aiconfig.allowed(user):
        raise HTTPException(403, "AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    if not request.headers.get("content-type", "").startswith("application/json"):
        raise HTTPException(415, "JSON expected")
    body = await request.json()
    question = str(body.get("question") or "").strip()
    if not question:
        raise HTTPException(400, "Ask something.")
    msgs = [m for m in body.get("messages") or [] if isinstance(m, dict)]
    cert_override = body.get("certified_only") if isinstance(body.get("certified_only"), bool) else None
    return StreamingResponse(agents.ask(user, pid, a, question, msgs, certified_only=cert_override, via="studio"), media_type="application/x-ndjson",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.post("/w/{pid}/sql-ai")
async def sql_ai(request: Request, pid: str, user: User = Depends(current_user)):
    """Ask AI beside a SQL editor (sqlai.py), streamed; `target`: lakehouse:<name> or eventhouse."""
    from .. import sqlai
    await _workspace(user, pid)
    if not aiconfig.allowed(user):
        raise HTTPException(403, "AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    if not request.headers.get("content-type", "").startswith("application/json"):
        raise HTTPException(415, "JSON expected")
    body = await request.json()
    s = lambda k: str(body.get(k) or "")                                   # noqa: E731
    target, question = s("target"), s("question").strip()
    if target != "eventhouse":
        if not target.startswith("lakehouse:") or lakefiles.project_of(target.split(":", 1)[1]) != pid:
            raise HTTPException(400, "Not a lakehouse of this workspace.")
    if not question:
        raise HTTPException(400, "Ask something.")
    msgs = [m for m in body.get("messages") or [] if isinstance(m, dict)]
    return StreamingResponse(sqlai.ask(user, pid, target, question, s("sql"), s("selection"), s("error"), msgs),
                             media_type="application/x-ndjson", headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.get("/w/{pid}/lh/{catalog}/columns.json")
async def lh_columns_json(pid: str, catalog: str, table: str, user: User = Depends(current_user)):
    """A table's column names (schema.table), for picking key columns; none when it doesn't exist."""
    await _workspace(user, pid)
    m = re.match(r"^([a-z][a-z0-9_]{0,62})\.([a-z][a-z0-9_]{0,62})$", table)
    if not m or lakefiles.project_of(catalog) != pid:
        return []
    try:
        return [c["name"] for c in await svc.describe(user, catalog, m[1], m[2])]
    except ApiError:
        return []


@router.get("/w/{pid}/lh/{catalog}/table", response_class=HTMLResponse)
async def lh_table(request: Request, pid: str, catalog: str, schema: str, table: str,
                   user: User = Depends(current_user)):
    await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    columns = await svc.describe(user, catalog, schema, table)
    kinds = {t["name"]: t["kind"] for s_ in await svc.explore(user, catalog) if s_["schema"] == schema
             for t in s_["tables"]}
    if kinds.get(table, "table") == "table":                # (governance's inventory is of tables: views come and go with their queries)
        datagov.remember_columns(catalog, schema, table, [(c["name"], c["type"]) for c in columns])
    kind = kinds.get(table, "table")

    async def changed():                                    # (from the table itself: maintenance's measure is last night's)
        if kind != "table":
            return None
        try:
            _, r = await asyncio.wait_for(svc.run_sql(user, "SELECT to_unixtime(max(committed_at) FILTER (WHERE operation <> 'replace')) "
                                                            f"FROM {svc._q(catalog, schema, table + '$snapshots')}", limit=1), 5)
            return float(r[0][0]) if r and r[0][0] else None
        except (ApiError, asyncio.TimeoutError, ValueError, TypeError):      # (not theirs to read, or slow: the measure stands)
            return None

    async def preview():
        try:
            return (*await svc.run_sql(user, f"SELECT * FROM {svc._q(catalog, schema, table)} LIMIT 100"), None)
        except ApiError as e:
            return [], [], str(e)
    (cols, rows, error), newest = await asyncio.gather(preview(), changed())
    return _part(request, "_table.html", user=user, pid=pid, catalog=catalog, schema=schema, table=table,
                 facts=maintenance.facts([catalog]).get((catalog, schema, table)),
                 changed=newest, checks=quality.briefs(pid, catalog, schema, table).get((schema, table)),
                 kind=kind, columns=columns, cols=cols, rows=rows, error=error,
                 can_write=can_write, gov=datagov.info(pid, datagov.table_ref(catalog, schema, table)))


@router.get("/w/{pid}/lh/{catalog}/table/about", response_class=HTMLResponse)
async def lh_table_about(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """The table page's About and Columns tabs: its governance information (datagov.py); the columns part comes out of
    band into the Columns tab."""
    await _workspace(user, pid)                 # (the lakehouse belongs to pid: LakehouseScope)
    return await _gov_table(request, user, pid, catalog, schema, table, split=True)
