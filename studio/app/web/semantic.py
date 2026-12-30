"""Semantic models (semantic.py, ossie.py), sharing items, a workspace's monitoring and events."""
from fastapi import APIRouter, Depends, Form, HTTPException, Request, File, UploadFile
from fastapi.responses import JSONResponse, HTMLResponse, Response
from .. import agents, datagov, itemshares, monitoring, wsevents, audit, modeling, sharing, ossie, items as itm, nbstore, semantic, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _asked, _endpoints, _file_new, _workspace, _writer, flash_redirect, page, tpl

router = APIRouter()


# ── semantic models (semantic.py) ──
async def _model_page(request, user, pid, x):
    ws = await _workspace(user, pid)
    can_write = (await nbstore.access(user, pid))[1] and not (x or {}).get("shared_from")      # (shared with this workspace: read-only)
    tables, cols, error = [], {}, ""
    kept = modeling.draft(pid, x["id"] if x else 0, user.sub) if can_write else None
    try:
        tables = sorted({f"{t['endpoint'] or t['lakehouse']}.{t['schema']}.{t['name']}".lower() for t in await itm.catalog_shown(user) if t["pid"] == pid}
                        | sharing.refs_shared_with(pid)) if can_write else []
        cols = await semantic.columns_shown(user, x["definition"]) if x else {}
        if kept and isinstance(kept["definition"].get("tables"), list):        # (tables only the draft has)
            more = [t for t in kept["definition"]["tables"] if isinstance(t, dict) and semantic.TABLE.match(str(t.get("table"))) and t["table"] in tables and t.get("name") not in cols]
            cols = {**cols, **(await semantic.columns(user, {"tables": more}) if more else {})}
    except ApiError as e:
        error = str(e)
    certs = agents.certification_status(pid, tables)
    tables = agents.by_trust(tables, certs)
    newest = set(agents.newest_versions(tables))
    sharing_ = await _share_box(user, pid, "model", x["id"], [t.get("table", "") for t in x["definition"].get("tables", [])]) if x and not x.get("shared_from") else None
    shared_from = (await datagov.workspace_names(x["shared_from"])).get(x["shared_from"], "another workspace") if x and x.get("shared_from") else ""
    return await page(request, "semantic.html", user, ws=ws, x=x, can_write=can_write, tables=tables, error=error, sharing=sharing_, shared_from=shared_from,
                      excel=_excel(pid, x, cols) if x else None, data={
        "pid": pid, "mid": x["id"] if x else 0, "name": x["name"] if x else "", "definition": x["definition"] if x else None, "base": x["updated_at"] if x else 0, "tables": tables, "certified": [t for t in tables if certs[t]["certified"]], "older": [t for t in tables if t not in newest], "by_product": [t for t in tables if certs[t].get("source") == "product"], "columns": {t: list(c.items()) for t, c in cols.items()},          # (pairs: tojson sorts an object's names)

        "draft": kept, "write": can_write, "yaml": modeling.to_yaml(x["definition"], x["name"]) if x and not can_write else "", "lakehouses": await _endpoints(user, pid), "times": list(semantic.TIMES.items()), "ops": list(semantic.OPS), "ai": can_write and bool(tpl.env.globals["ai_for"](user, "modeling")),
        "published": {"views": x["published"], "lakehouse": x["lakehouse"], "schema": x["schema_name"]} if x else {"views": [], "lakehouse": "", "schema": ""}})


def _excel(pid: str, x: dict, cols: dict) -> dict:
    """Use in Excel (odata.py): the model's feed, and what a question of it can be built from."""
    import urllib.parse
    from .. import config, tenant
    d = x["definition"]
    hidden = set(d.get("hidden") or [])
    fields = [(n["name"], "dimension") for n in d.get("dimensions") or []]
    fields += [(f"{t}.{c}", t) for t, cs in cols.items() for c in cs if f"{t}.{c}" not in hidden]
    return {"base": f"{config.PUBLIC_URL}/odata/models/{pid}/{urllib.parse.quote(x['name'])}/", "workbook": f"/odata-workbook/models/{pid}/{urllib.parse.quote(x['name'])}/", "views": [v["name"] for v in d.get("views") or []],
            "measures": [m["name"] for m in d.get("measures") or []], "fields": fields[:400], "times": list(semantic.TIMES.items()) if (d.get("time") or {}).get("date") else [],
            "downloads": tenant.on("downloads")}


async def _share_box(user, pid: str, kind: str, ref, tables: list[str]) -> dict | None:
    """The Share box of a model or report, for the workspace's admins: who has it, where it can go, what they can't read."""
    try:
        await svc.require(user, pid, "read_grants", "share")
    except ApiError:
        return None
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    shares = itemshares.of_item(kind, ref)
    for sh in shares:
        sh["name"] = names.get(sh["to_pid"]) or (await datagov.workspace_names(sh["to_pid"])).get(sh["to_pid"], "a workspace")
        sh["unreadable"] = await itemshares.unreadable_details(user, tables, sh["to_pid"])
        for u in sh["unreadable"]:                       # (a shortcut's source: whose it is)
            if u.get("owner_pid"):
                u["owner"] = names.get(u["owner_pid"]) or (await datagov.workspace_names(u["owner_pid"])).get(u["owner_pid"], "another workspace")
    taken = {sh["to_pid"] for sh in shares} | {pid}
    return {"kind": kind, "ref": ref, "shares": shares, "others": sorted(((p, n) for p, n in names.items() if p not in taken), key=lambda x: x[1].lower())}


@router.post("/w/{pid}/shares")
async def share_item(request: Request, pid: str, kind: str = Form(...), ref: str = Form(...), to: str = Form(...), user: User = Depends(current_user)):
    back = f"/w/{pid}/models/{ref}" if kind == "model" else f"/w/{pid}/report/{ref}"
    try:
        r = await itemshares.share(user, pid, kind, ref, to)
    except ApiError as e:
        audit.failed(str(e))
        return flash_redirect(back + "#share", str(e), "error")
    return flash_redirect(back + "#share", f"Shared with {r['with']}: its people can open it there, read-only.")


@router.post("/w/{pid}/shares/{sid}/stop")
async def unshare_item(pid: str, sid: int, user: User = Depends(current_user)):
    try:
        s = await itemshares.unshare(user, pid, sid)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}", str(e), "error")
    back = f"/w/{pid}/models/{s['ref']}" if s["kind"] == "model" else f"/w/{pid}/report/{s['ref']}"
    return flash_redirect(back + "#share", "Not shared there any more.")


@router.post("/w/{pid}/settings/monitoring")
async def workspace_monitoring_switch(pid: str, lakehouse: str = Form(""), now: str = Form(""), user: User = Depends(current_user)):
    """Settings → Monitoring: the workspace's activity, queries and runs as tables of one of its lakehouses (monitoring.py)."""
    ws = await _workspace(user, pid)
    try:
        if now:
            await svc.require(user, pid, "read_grants", "export the workspace's monitoring")
            out = await monitoring.export(pid)
            if out.get("error"):
                raise ApiError(f"The export didn't work: {out['error']}")
            return flash_redirect(f"/w/{pid}/settings#monitoring", ("Exported: " + ", ".join(f"{n} new in {t}" for t, n in out.items()) + ".") if out else "Monitoring is off.")
        m = await monitoring.switch(user, pid, lakehouse or None, ws["project-name"])
    except ApiError as e:
        audit.failed(str(e))
        return flash_redirect(f"/w/{pid}/settings#monitoring", str(e), "error")
    return flash_redirect(f"/w/{pid}/settings#monitoring", f"Monitored into {m['lakehouse']}.{monitoring.NAMESPACE}: the first rows come within 15 minutes." if m else "Monitoring is off (its tables stay).")


@router.post("/w/{pid}/settings/events")
async def workspace_events_switch(pid: str, on: str = Form(""), user: User = Depends(current_user)):
    """Settings → Workspace events: what happens here goes to the eventstream workspace_events (wsevents.py)."""
    try:
        await wsevents.switch(user, pid, bool(on))
    except ApiError as e:
        audit.failed(str(e))
        return flash_redirect(f"/w/{pid}/settings#events", str(e), "error")
    return flash_redirect(f"/w/{pid}/settings#events", "Its events go to the eventstream workspace_events now." if on else "No more workspace events.")


@router.get("/w/{pid}/models/new", response_class=HTMLResponse)
async def new_model(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return await _model_page(request, user, pid, None)


@router.get("/w/{pid}/models/{mid:int}", response_class=HTMLResponse)
async def semantic_model_page(request: Request, pid: str, mid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _model_page(request, user, pid, semantic.readable(pid, mid))


@router.post("/w/{pid}/models")
@router.post("/w/{pid}/models/{mid:int}")
async def save_model(request: Request, pid: str, mid: int = 0, user: User = Depends(current_user)):
    await _writer(user, pid)
    b = await request.json()
    try:
        if mid and b.get("base") and (now := semantic.get(pid, mid))["updated_at"] > float(b["base"]) + 0.001:
            return JSONResponse({"error": f"{now['updated_by']} saved this model after you opened it.", "conflict": True}, status_code=409)
        n = await semantic.save(user, pid, mid or None, str(b.get("name") or ""), b.get("definition"))
    except (ApiError, ValueError, TypeError) as e:
        audit.failed(str(e))
        return JSONResponse({"error": str(e) if isinstance(e, ApiError) else "That isn't a model."}, status_code=400)
    modeling.drop_draft(pid, mid, user.sub)
    if not mid:
        _file_new(request, pid, f"semantic:{n}")
    return {"url": f"/w/{pid}/models/{n}", "id": n, "base": semantic.get(pid, n)["updated_at"]}


async def _json_or(fn):
    """What building a model asks for, or why not (shown beside what was typed)."""
    try:
        return JSONResponse(await fn())
    except ApiError as e:
        return JSONResponse({"error": semantic._why(e)}, status_code=400)
    except (ValueError, TypeError, KeyError, AttributeError):
        return JSONResponse({"error": "That isn't a model."}, status_code=400)


def _mark_tour_asked(user: User, pid: str):
    """Record that the user actually ran Ask in the UI so Step 9 of the semanticmodel tour can pass."""
    from .. import tours
    run = tours.active_run(user.sub)
    if run and run["slug"] == "semanticmodel" and run["pid"] == pid and not run["state"].get("asked"):
        ctx = tours.Ctx(user, run)
        ctx.state["asked"] = True
        ctx.save()


@router.post("/w/{pid}/models/{mid}/ask")
async def ask_model(request: Request, pid: str, mid: int, user: User = Depends(current_user)):
    """A saved model, for anybody in the workspace."""
    await _workspace(user, pid)
    x, b = semantic.readable(pid, mid), await _asked(request)
    res = await _json_or(lambda: modeling.run(user, x["project_id"], x["definition"], b.get("measures"), b.get("by"), b.get("filters"), b.get("order") or "", b.get("desc", True), b.get("limit") or 200))
    if res.status_code < 400:
        _mark_tour_asked(user, pid)
    return res


@router.post("/w/{pid}/modeling/{what}")
async def modeling_call(request: Request, pid: str, what: str, user: User = Depends(current_user)):
    """Building a model (modeling.py): nothing here changes what others see."""
    await _writer(user, pid)
    b = await _asked(request)
    d = b.get("definition") or {}

    async def code():
        if "yaml" in b:
            name, got = modeling.from_yaml(b["yaml"])
            got = semantic.clean(got)
            modeling.mine(pid, [t["table"] for t in got["tables"]])
            return {"name": name, "definition": got, "columns": await modeling.columns(user, got)}
        return {"yaml": modeling.to_yaml(d, str(b.get("name") or ""))}

    async def kept():
        mid = int(b.get("mid") or 0)
        if mid:
            semantic.get(pid, mid)
        if b.get("discard"):
            modeling.drop_draft(pid, mid, user.sub)
            return {}
        return {"at": modeling.keep_draft(pid, mid, user.sub, str(b.get("name") or ""), d, float(b.get("base") or 0), b.get("suggestions"), b.get("yaml"))}

    async def columns():
        refs = modeling.mine(pid, b.get("tables") or [])
        names = modeling.aliases(refs, [str(t) for t in b.get("taken") or []])
        got = await semantic.columns(user, {"tables": [{"name": n, "table": r} for n, r in names.items()]})
        return {"tables": [{"name": n, "table": r, "description": "", "columns": {}} for n, r in names.items()], "columns": got}
    calls = {"suggest": lambda: modeling.suggest(user, pid, d), "evidence": lambda: modeling.evidence(user, pid, str(b.get("a") or ""), str(b.get("b") or "")),
             "peek": lambda: modeling.peek(user, pid, str(b.get("table") or ""), str(b.get("column") or ""), bool(b.get("many"))), "field": lambda: modeling.checked(user, pid, d, str(b.get("name") or "")),
             "run": lambda: modeling.run(user, pid, d, b.get("measures"), b.get("by"), b.get("filters"), b.get("order") or "", b.get("desc", True), b.get("limit") or 200),
             "value": lambda: modeling.value(user, pid, d, str(b.get("name") or "")), "code": code, "draft": kept, "columns": columns,
             "words": lambda: modeling.words(user, pid, d, str(b.get("words") or ""), str(b.get("name") or ""), str(b.get("current") or ""))}
    if what not in calls:
        raise HTTPException(404)
    res = await _json_or(calls[what])
    if what == "run" and res.status_code < 400:
        _mark_tour_asked(user, pid)
    return res


# ── semantic models as Apache Ossie (ossie.py) ──
@router.get("/w/{pid}/models/{mid}/ossie")
async def model_ossie(pid: str, mid: int, user: User = Depends(current_user)):
    """The model as Apache Ossie YAML, as the person (their columns and what they may read of governance)."""
    await _workspace(user, pid)
    x = semantic.readable(pid, mid)
    return Response(await ossie.export(user, x), media_type="application/yaml",
                    headers={"Content-Disposition": f'attachment; filename="{x["name"]}.ossie.yaml"'})


def _sources(text: str) -> dict[str, str]:
    """dataset = lakehouse.schema.table, a line each."""
    out = {}
    for line in (text or "").splitlines():
        a, sep, b = line.partition("=")
        if sep and a.strip() and b.strip():
            out[a.strip()] = b.strip()
    return out


@router.post("/w/{pid}/models/ossie", response_class=HTMLResponse)
async def model_ossie_in(request: Request, pid: str, file: UploadFile | None = File(None), text: str = Form(""), name: str = Form(""), lakehouse: str = Form(""),
                         sources: str = Form(""), go: str = Form(""), user: User = Depends(current_user)):
    """Upload an Ossie file: first what it would make (nothing saved, nothing run), then made on "Import"."""
    ws = await _writer(user, pid)
    if file is not None and file.filename:
        raw = await file.read(ossie.MAX_TEXT + 1)
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise ApiError("That file isn't text (an .ossie.yaml).") from None
    if not go:
        p = await ossie.plan(user, pid, text, lakehouse, _sources(sources), name)
        s = ossie.summary(p)
        name = (name or s["model"] or "").strip().lower()
        have = next((x for x in semantic.list_for(pid) if x["name"] == name), None)
        return await page(request, "semantic_import.html", user, ws=ws, s=s, text=text, name=name, lakehouse=lakehouse, sources=sources, have=have,
                          lakehouses=await _endpoints(user, pid))
    name = name.strip().lower()
    have = next((x for x in semantic.list_for(pid) if x["name"] == name), None)
    r = await ossie.import_model(user, pid, name, text, lakehouse, _sources(sources), have and have["id"])
    if not have:
        _file_new(request, pid, f"semantic:{r['id']}")
    drafts = r["draft_measures"]
    return flash_redirect(f"/w/{pid}/models/{r['id']}", f"Imported {r['measures']} measure{'s' if r['measures'] != 1 else ''}." +
                          (f" {len(drafts)} draft measure{'s' if len(drafts) != 1 else ''} to confirm: {', '.join(x['name'] for x in drafts[:8])}." if drafts else "") +
                          "".join(" " + n for n in r["notes"][:3]))


@router.post("/w/{pid}/models/{mid}/drafts/{measure}")
async def model_draft_measure(pid: str, mid: int, measure: str, expression: str = Form(""), discard: str = Form(""), user: User = Depends(current_user)):
    """Confirm a draft measure (with the expression as it's given) or drop it."""
    await _writer(user, pid)
    try:
        r = await semantic.confirm(user, pid, mid, measure, expression if expression.strip() else None, None, bool(discard))
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/models/{mid}#drafts", f"{measure}: {semantic._why(e)}", "error")
    return flash_redirect(f"/w/{pid}/models/{mid}#drafts", f"{r['measure']} " + ("dropped." if discard else "is a measure now: reports, agents and SQL use it."))


@router.post("/w/{pid}/models/{mid}/publish")
async def publish_model(pid: str, mid: int, lakehouse: str = Form(...), schema: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    r = await semantic.publish(user, pid, mid, lakehouse, schema.strip().lower())
    return flash_redirect(f"/w/{pid}/models/{mid}", f"Published {len(r['views'])} view{'s' if len(r['views']) != 1 else ''}." + "".join(" " + n for n in r["notes"]))
