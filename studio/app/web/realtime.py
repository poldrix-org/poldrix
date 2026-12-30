"""Real-time (Kafka event streams + RisingWave eventhouse)."""
import json
from fastapi import APIRouter, Depends, Form, Query, Request
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse
from html import escape
from urllib.parse import quote
from .. import (
    streamsources, dataroles, audit, eventkeys, kafkakeys, retention, connections as cn, samples, lakefiles, nbstore,
    pipelines as pl, realtime as rt, results, streamrules, services as svc)
from ..auth import User, current_user
from ..services import ApiError, Forbidden
from .common import _download, _endpoints, _file_new, _part, _workspace, _writer, flash_redirect, page, tpl
from .querystudio import _editor_text

router = APIRouter()


# ── real-time (Kafka event streams + RisingWave eventhouse) ──
async def _rt(user, pid, write=False):
    ws = await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    if write and not can_write:
        raise Forbidden("You're a viewer in this workspace.")
    info = rt.info(pid)
    if info is None and not write:
        raise ApiError("Real-time isn't enabled for this workspace yet.")
    return ws, can_write, info


@router.post("/w/{pid}/realtime/enable")
async def enable_realtime(pid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    await svc.require(user, pid, "read_grants", "enable real-time")
    if pl.identity(pid) is None:
        await pl.enable(user, pid, ws["project-name"])
    await rt.enable(pid, pl.identity(pid))
    return RedirectResponse(f"/w/{pid}/eventhouse", status_code=303)


@router.get("/w/{pid}/realtime")
async def realtime_page(pid: str, user: User = Depends(current_user)):
    return RedirectResponse(f"/w/{pid}/eventhouse", status_code=303)


@router.get("/w/{pid}/eventhouse", response_class=HTMLResponse)
async def eventhouse_page(request: Request, pid: str, user: User = Depends(current_user)):
    ws, can_write, info = await _rt(user, pid)
    from .. import rtlake
    return await page(request, "eventhouse.html", user, ws=ws, can_write=can_write, rt=info, lake_tables=await rtlake.list_for(pid),
                      topics=await rt.topics(pid), objects=await rt.objects(pid, can_write),
                      endpoints=await _endpoints(user, pid), keep=retention.list_for(pid), keep_tables=await _keep_tables(pid) if can_write else {}, arrival=retention.ARRIVAL)


def _transform_combine(form) -> dict:
    """The union, expand and join of a no-code transformation, from the page's first form (rttransform.combine)."""
    g = lambda k: str(form.get(k) or "").strip()                       # noqa: E731
    out = {}
    if (union := [str(u) for u in form.getlist("union") if str(u).strip()]):
        out["union"] = union
    if g("ex_col"):
        out["expand"] = {"column": g("ex_col"), "as": g("ex_as"),
                         "fields": [{"key": g(f"ex{i}_key"), "as": g(f"ex{i}_as"), "type": g(f"ex{i}_type") or "text"} for i in range(4) if g(f"ex{i}_key")]}
    if g("jn_with"):
        out["join"] = {"with": g("jn_with"), "kind": g("jn_kind") or "inner",
                       "on": [{"left": g(f"jn{i}_left"), "right": g(f"jn{i}_right")} for i in range(2) if g(f"jn{i}_left") or g(f"jn{i}_right")],
                       "columns": [c.strip() for c in g("jn_cols").split(",") if c.strip()]}
        if g("jn_within"):
            out["join"].update({"within": g("jn_within"), "time": g("jn_time"), "other_time": g("jn_other_time")})
    return out


def _transform_spec(form) -> dict:
    """The no-code transformation from its form (rttransform.py); the union, expand and join come with it (a hidden field)."""
    g = lambda k: str(form.get(k) or "").strip()                       # noqa: E731
    try:
        combine = json.loads(g("combine") or "{}")
    except ValueError:
        combine = {}
    spec = {**{k: v for k, v in (combine if isinstance(combine, dict) else {}).items() if k in ("union", "expand", "join")},
            "source": g("source"), "name": g("name"),
            "filters": [{"column": g(f"f{i}_col"), "op": g(f"f{i}_op") or "=", "value": g(f"f{i}_val")} for i in range(4) if g(f"f{i}_col")],
            "fields": [{"column": k[3:], "as": g("as_" + k[3:])} for k in form if k.startswith("fd_")]}
    if g("agg"):
        spec["aggregate"] = {"time": g("time"), "window": g("window"), "group_by": [k[3:] for k in form if k.startswith("gb_")],
                             "measures": [{"fn": g(f"m{i}_fn"), "column": g(f"m{i}_col"), "as": g(f"m{i}_as")} for i in range(3) if g(f"m{i}_fn")]}
    return spec


@router.post("/w/{pid}/eventhouse/lake")
async def eventhouse_lake_add(request: Request, pid: str, lakehouse: str = Form(...), table: str = Form(...), name: str = Form(""),
                              user: User = Depends(current_user)):
    """A lakehouse table read by the eventhouse (Fabric: an eventhouse shortcut), to join with what's arriving."""
    from .. import rtlake
    await _rt(user, pid, write=True)
    try:
        out = await rtlake.create(user, pid, lakehouse, table, name)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/eventhouse", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Read a lakehouse table in the eventhouse", pid, f"{lakehouse}.{out['table']}", detail={"name": out["name"]})
    return flash_redirect(f"/w/{pid}/eventhouse", f"The eventhouse reads {lakehouse}.{out['table']} as {out['name']}: join it in queries.")


@router.post("/w/{pid}/eventhouse/lake/{name}/delete")
async def eventhouse_lake_remove(pid: str, name: str, user: User = Depends(current_user)):
    from .. import rtlake
    await _rt(user, pid, write=True)
    try:
        await rtlake.remove(pid, name)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/eventhouse", str(e), "error")
    audit.record(user.username, user.sub, "studio", "Stopped reading a lakehouse table in the eventhouse", pid, name)
    return flash_redirect(f"/w/{pid}/eventhouse", f"{name} removed from the eventhouse (the lakehouse table is as it was).")


@router.get("/w/{pid}/eventhouse/transform", response_class=HTMLResponse)
async def eventhouse_transform(request: Request, pid: str, source: str = "", user: User = Depends(current_user)):
    """No-code transformations: filter, pick and rename fields, aggregate per time window (Fabric eventstreams)."""
    from .. import rttransform
    ws, can_write, info = await _rt(user, pid, write=True)
    rels = await rt.relations(pid)
    source = source if source in rels else (rels[0] if rels else "")
    source_cols = await rt.columns(pid, source) if source else []
    combine, cols, combine_error = _transform_combine(request.query_params), source_cols, ""
    if combine and source:
        try:
            cols = await rttransform.combined_columns(pid, {**combine, "source": source})
        except ApiError as e:
            combine_error = str(e)
    return await page(request, "rt_transform.html", user, ws=ws, rels=rels, source=source, cols=cols, source_cols=source_cols,
                      ops=list(rttransform.OPS), fns=rttransform.FNS, windows=list(rttransform.WINDOWS), key_types=list(rttransform.KEY_TYPES),
                      combine=combine, combine_json=json.dumps(combine if not combine_error else {}), combine_error=combine_error)


@router.post("/w/{pid}/eventhouse/transform/preview", response_class=HTMLResponse)
async def eventhouse_transform_preview(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import rttransform
    await _rt(user, pid, write=True)
    try:
        out = await rttransform.preview(pid, _transform_spec(await request.form()))
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error" role="alert">{escape(str(e))}</p>')
    return tpl.TemplateResponse(request, "_results.html", {"cols": out["columns"], "rows": out["rows"], "download": None,
                                                           "sql_shown": out["sql"]})


@router.post("/w/{pid}/eventhouse/transform")
async def eventhouse_transform_create(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import rttransform
    await _rt(user, pid, write=True)
    form = await request.form()
    try:
        out = await rttransform.create(pid, _transform_spec(form))
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/eventhouse/transform?source={quote(str(form.get('source') or ''))}", str(e), "error")
    _file_new(request, pid, f"eventhouse:{out['name']}")
    return flash_redirect(f"/w/{pid}/eventhouse", f"Made {out['name']}: it stays up to date as events arrive.")


@router.get("/w/{pid}/eventstreams/{short}", response_class=HTMLResponse)
async def eventstream_page(request: Request, pid: str, short: str, user: User = Depends(current_user)):
    ws, can_write, info = await _rt(user, pid)
    topic = info["prefix"] + short
    if not any(t["name"] == topic for t in await rt.topics(pid)):
        raise ApiError("Eventstream not found.")
    return await page(request, "eventstream.html", user, ws=ws, can_write=can_write, rt=info,
                      short=short, topic=topic, tables_from_topic=await rt.tables_for_topic(pid, topic, can_write), fed_by=await rt.feeding_stream(pid, topic),
                      sample=samples.status(topic), sample_kinds=samples.KINDS,
                      rules=[{**x, "text": streamrules.describe(x["definition"])} for x in streamrules.list_for(pid, short)],
                      event_keys=eventkeys.list_for(pid, short) if can_write else [],
                      new_key=eventkeys.reveal_once(pid, short, user.sub) if can_write else None,
                      kafka_keys=kafkakeys.list_for(pid, short) if can_write else [],
                      new_kafka=kafkakeys.reveal_once(pid, user.sub) if can_write else None,
                      outside=streamsources.list_for(pid, short),
                      source_conns=[c for c in cn.list_for(pid) if c["kind"] in cn.STREAM_KINDS] if can_write else [])


@router.api_route("/w/{pid}/eventstreams/{short}/schema", methods=["GET", "POST"], response_class=HTMLResponse)
async def eventstream_schema(request: Request, pid: str, short: str, user: User = Depends(current_user)):
    """The event schema (eventschema.py): GET the kept one; POST infers it from the latest events and keeps a new version."""
    from .. import eventschema
    _, can_write, info = await _rt(user, pid)
    kept, error, schema = None, "", None
    if request.method == "POST":
        if not can_write:
            raise ApiError("Viewers can't read raw topics; query the eventhouse instead.")
        form = await request.form()
        try:
            msgs = await rt.peek(pid, info["prefix"] + short, 200)
            schema = eventschema.infer(msgs, str(form.get("discriminator") or "").strip(), short)
            if schema["events"]:
                kept = eventschema.keep(pid, short, schema, user.username)
            else:
                error = "No JSON events to look at yet: send some first."
        except ApiError as e:
            error = str(e)
    versions = eventschema.versions(pid, short)
    if schema is None and versions:
        schema = versions[0]["schema"]
    if not can_write:                                  # (the examples are real events' values: what viewers can't read)
        schema, versions = eventschema.without_examples(schema), eventschema.without_examples(versions)
    return _part(request, "_event_schema.html", user, P=pid, short=short, schema=schema, versions=versions[:10], kept=kept, error=error,
                 can_write=can_write)


@router.post("/w/{pid}/eventstreams/{short}/sources")
async def eventstream_source_add(pid: str, short: str, connection: str = Form(...), source: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    out = await streamsources.add(user, pid, short, connection, source)
    return RedirectResponse(f"/w/{pid}/pipelines/{out['pipeline']}", status_code=303)


@router.get("/w/{pid}/eventstreams/{short}/numbers", response_class=HTMLResponse)
async def eventstream_numbers(request: Request, pid: str, short: str, row: int = 0, user: User = Depends(current_user)):
    _, _, info = await _rt(user, pid)
    n, error = None, ""
    try:
        if not any(t["name"] == info["prefix"] + short for t in await rt.topics(pid)):
            raise ApiError("Eventstream not found.")
        n = await rt.numbers(pid, info["prefix"] + short)
    except Exception as e:                                   # noqa: BLE001 — the page keeps working
        error = f"The numbers aren't available right now ({str(e)[:120]})."
    if row:                                                  # the real-time hub's
        return JSONResponse({"error": error} if n is None else {"minute": n["minute"], "hour": n["hour"], "day": n["day"], "newest": str(tpl.env.filters["rel"](n["newest"])) if n["newest"] else "never",
                                                                "behind": ", ".join(f"{x['group']}: {x['behind']:,}" for x in n["readers"] if x["behind"]) or ("none" if n["readers"] else "")})
    return _part(request, "_stream_numbers.html", user, n=n, error=error)


@router.get("/w/{pid}/eventstreams/{short}/flow", response_class=HTMLResponse)
async def eventstream_flow(request: Request, pid: str, short: str, range_: str = Query("day", alias="range"), user: User = Depends(current_user)):
    _, _, info = await _rt(user, pid)
    f, error, range_ = None, "", range_ if range_ in rt.FLOW else "day"
    try:
        if not any(t["name"] == info["prefix"] + short for t in await rt.topics(pid)):
            raise ApiError("Eventstream not found.")
        f = await rt.flow(pid, info["prefix"] + short, range_)
    except Exception as e:                                   # noqa: BLE001 — the page keeps working
        error = f"This isn't available right now ({str(e)[:120]})."
    problems = [{"name": r["name"], "url": f"/w/{pid}/rules/{r['id']}", "text": r["error"]} for r in streamrules.list_for(pid) if r["stream"] == short and r["enabled"] and r["error"]]
    return _part(request, "_stream_flow.html", user, f=f, error=error, range=range_, ranges=rt.FLOW, url=f"/w/{pid}/eventstreams/{short}/flow", problems=problems)


async def _stream_of(user, pid, short):
    _, _, info = await _rt(user, pid, write=True)
    if info is None or not any(t["name"] == info["prefix"] + short for t in await rt.topics(pid)):
        raise ApiError("Eventstream not found.")


@router.post("/w/{pid}/eventstreams/{short}/keys")
async def new_event_key(pid: str, short: str, label: str = Form(""), user: User = Depends(current_user)):
    await _stream_of(user, pid, short)
    eventkeys.create(pid, short, label, user)
    return RedirectResponse(f"/w/{pid}/eventstreams/{short}#http", status_code=303)


@router.post("/w/{pid}/eventstreams/{short}/kafkakeys")
async def create_kafka_key(pid: str, short: str, label: str = Form(...), scope: str = Form("stream"), user: User = Depends(current_user)):
    await _stream_of(user, pid, short)
    await kafkakeys.create(pid, "" if scope == "all" else short, label, user)
    return RedirectResponse(f"/w/{pid}/eventstreams/{short}#kafka", status_code=303)


@router.post("/w/{pid}/eventstreams/{short}/kafkakeys/{kid}/revoke")
async def revoke_kafka_key(pid: str, short: str, kid: str, user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    await kafkakeys.revoke(pid, kid)
    return RedirectResponse(f"/w/{pid}/eventstreams/{short}#kafka", status_code=303)


@router.post("/w/{pid}/eventstreams/{short}/keys/{kid}/revoke")
async def revoke_event_key(pid: str, short: str, kid: str, user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    eventkeys.revoke(pid, short, kid)
    return RedirectResponse(f"/w/{pid}/eventstreams/{short}#http", status_code=303)


@router.post("/w/{pid}/eventstreams/{short}/sample")
async def eventstream_sample(pid: str, short: str, kind: str = Form(""), minutes: int = Form(30),
                             action: str = Form("start"), user: User = Depends(current_user)):
    ws, can_write, info = await _rt(user, pid, write=True)
    if info is None:
        raise ApiError("Real-time isn't enabled for this workspace yet.")
    topic = info["prefix"] + short
    if action == "stop":
        samples.stop(topic)
    else:
        await samples.start(pid, topic, kind, minutes)
    return RedirectResponse(f"/w/{pid}/eventstreams/{short}", status_code=303)


@router.post("/w/{pid}/realtime/topics")
async def new_topic(request: Request, pid: str, name: str = Form(...), partitions: int = Form(1),
                    user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    await rt.create_topic(pid, name.strip(), max(1, min(partitions, 12)))
    _file_new(request, pid, f"eventstream:{name.strip()}")
    return RedirectResponse(f"/w/{pid}/eventstreams/{name.strip()}", status_code=303)


@router.post("/w/{pid}/realtime/produce", response_class=HTMLResponse)
async def produce(pid: str, topic: str = Form(...), value: str = Form(...),
                  user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    await rt.produce(pid, topic, value)
    return HTMLResponse("<small>sent ✓</small>")


@router.get("/w/{pid}/realtime/peek", response_class=HTMLResponse)
async def peek(request: Request, pid: str, topic: str, user: User = Depends(current_user)):
    _, can_write, _ = await _rt(user, pid)
    if not can_write:
        raise ApiError("Viewers can't read raw topics; query the eventhouse instead.")
    short = topic.removeprefix(rt.info(pid)["prefix"])
    first = [f for x in streamrules.list_for(pid, short) for f in streamrules.tested(x["definition"])]
    return tpl.TemplateResponse(request, "_peek.html", {"t": rt.event_table(await rt.peek_at(pid, topic), first)})


@router.post("/w/{pid}/realtime/sql", response_class=HTMLResponse)
async def realtime_sql(request: Request, pid: str, query: str = Form(...),
                       user: User = Depends(current_user)):
    _, can_write, _ = await _rt(user, pid)
    await dataroles.no_eventhouse(user, pid)
    query = _editor_text(query, await request.form())
    cols, rows = await results.noted(user, pid, "eventhouse", query, rt.sql(pid, can_write, query))
    resp = tpl.TemplateResponse(request, "_results.html", {"cols": cols, "rows": rows, "download": _download(pid, "eventhouse", query)})
    if not cols or any(k in query.lower() for k in ("create ", "drop ", "alter ")):
        resp.headers["HX-Trigger"] = "eh-changed"
    return resp


@router.post("/w/{pid}/realtime/ingest")
async def realtime_ingest(pid: str, topic: str = Form(...), table: str = Form(...),
                          columns: str = Form(...), user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    await rt.ingest_topic(pid, topic, table.strip(), columns)
    return RedirectResponse(f"/w/{pid}/eventhouse", status_code=303)


async def _keep_tables(pid) -> dict:
    try:
        return await retention.tables(pid)
    except ApiError:                                        # (the engine is away: the rest of the page still works)
        return {}


@router.post("/w/{pid}/realtime/retention")
async def realtime_retention(pid: str, table: str = Form(...), column: str = Form(""), hours: str = Form("0"), unit: str = Form("hours"), user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    try:
        h = float(hours or 0) * (24 if unit == "days" else 1)
    except ValueError:
        raise ApiError("How long: a number.")
    await retention.save(pid, table, column, h, user)
    return RedirectResponse(f"/w/{pid}/eventhouse", status_code=303)


@router.post("/w/{pid}/realtime/derive")
async def realtime_derive(request: Request, pid: str, source: str = Form(...), stream: str = Form(...), mode: str = Form("append-only"), key: str = Form(""), user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    stream = stream.strip().lower()
    await rt.derive_stream(pid, source, stream, mode, key)
    _file_new(request, pid, f"eventstream:{stream}")
    return RedirectResponse(f"/w/{pid}/eventstreams/{stream}", status_code=303)


@router.post("/w/{pid}/realtime/sink")
async def realtime_sink(pid: str, source: str = Form(...), lakehouse: str = Form(...),
                        target: str = Form(...), mode: str = Form("append-only"),
                        primary_key: str = Form(""), user: User = Depends(current_user)):
    await _rt(user, pid, write=True)
    if target.count(".") != 1:
        raise ApiError("Target table as <schema>.<table>, e.g. bronze.events")
    ns, tbl = target.strip().split(".")
    if lakefiles.project_of(lakehouse) != pid:
        raise ApiError(f"Lakehouse {lakehouse!r} isn't part of this workspace.")
    # the namespace must exist; create it as the user (OPA/OpenFGA apply)
    await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {svc._q(lakehouse, ns)}")
    await rt.sink_to_lakehouse(pid, source, lakehouse, ns, tbl, mode, primary_key)
    return RedirectResponse(f"/w/{pid}/eventhouse", status_code=303)
