"""A report's page: in other sites (embed.py), alerts from charts, subscriptions, charts added."""
import json
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from html import escape
from .. import (
    apps, datagov, itemshares, auth, chartalerts, mailer, subs, config, items as itm, lakefiles, nbstore, pipelines as pl,
    realtime as rt, recycle, reports as rpt, semantic, services as svc)
from ..auth import User, current_user
from ..services import ApiError, Forbidden
from .common import _alert_ctx, _part, _workspace, _writer, chart_params, flash_redirect, number_format, page, tpl, with_format
from .governance import _member_of
from .semantic import _share_box

router = APIRouter()


# ── reports in other sites (embed.py) ──
@router.get("/embed/w/{pid}/report/{dash_id}", response_class=HTMLResponse)
async def embed_report(request: Request, pid: str, dash_id: int):
    """The page another site puts in an iframe: the report as the person sees it, or a "Sign in" button."""
    from .. import embed
    csp = {"Content-Security-Policy": f"frame-ancestors {embed.frame_ancestors()}", "Cache-Control": "no-store"}
    try:
        user = await auth.user_from_sid(request.cookies.get(auth.COOKIE))
    except auth.LoginRequired:
        return tpl.TemplateResponse(request, "embed.html", {"signin": True, "title": "", "src": "", "public": config.PUBLIC_URL}, headers=csp)
    try:
        await _workspace(user, pid)
        await _no_reader(user, pid)
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
            raise ApiError("This report isn't part of the workspace.")
        async with rpt.Superset(user) as sc:
            d = await sc.dashboard(dash_id)
        if d is None:
            raise ApiError("You can't see this report.")
    except (ApiError, HTTPException) as e:
        msg = str(getattr(e, "detail", "") or e) or "You can't see this report."
        return tpl.TemplateResponse(request, "embed.html", {"signin": False, "error": msg, "title": "", "src": "", "public": config.PUBLIC_URL},
                                    headers=csp, status_code=403)
    return tpl.TemplateResponse(request, "embed.html", {"signin": False, "title": d["dashboard_title"], "public": config.PUBLIC_URL,
                                                        "src": rpt.go(f"/superset/dashboard/{dash_id}/?standalone=3")}, headers=csp)


async def _no_reader(user, pid):
    """Readers don't get the workspace's Superset role (reports.SUPERSET_ROLES): say so rather than "not found"."""
    from .. import dataroles
    if await dataroles.role_of(user, pid) == "reader":           # (a platform admin without a role: Superset's Admin)
        raise Forbidden("Readers don't open the workspace's reports (a report can read its eventhouse, which readers don't): "
                        "ask an admin for the viewer role.")


@router.get("/embed/signed-in", response_class=HTMLResponse)
async def embed_signed_in(request: Request):
    """Where the sign-in pop-up of an embedded report ends: tells the frame that opened it, then closes."""
    return HTMLResponse(f"""<!doctype html><meta charset="utf-8"><title>Signed in</title><p>Signed in: you can close this window.</p>
<script>try {{ if (window.opener) window.opener.postMessage("poldrix-signed-in", {json.dumps(config.PUBLIC_URL)}); }} catch (e) {{}} window.close();</script>""")


@router.get("/w/{pid}/report/{dash_id}", response_class=HTMLResponse)
async def report(request: Request, pid: str, dash_id: int, edit: int = 0,
                 user: User = Depends(current_user)):
    from .. import embed
    ws = await _workspace(user, pid)
    await _no_reader(user, pid)
    shared = None
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
        shared = itemshares.is_shared("report", dash_id, pid)        # (another workspace's, shared with this one: read-only)
        if not shared:
            raise ApiError("This dashboard isn't part of the workspace.")
        edit = 0
        await rpt.sync_person(user, force=True)                      # (its Superset role sees the dashboard now)
    async with rpt.Superset(user) as sc:
        d = await sc.dashboard(dash_id)
    if d is None:
        raise ApiError("Dashboard not found, or you can't see it in Superset.")
    path = f"/superset/dashboard/{dash_id}/"
    import json as _json
    refresh = _json.loads(d.get("json_metadata") or "{}").get("refresh_frequency", 0)
    _, can_write = await nbstore.access(user, pid)
    can_write = can_write and not shared
    tables = []
    if can_write:
        try:
            tables = sorted(f"{t['lakehouse']}.{t['schema']}.{t['name']}" for t in await itm.catalog_shown(user)
                            if t["pid"] == pid)
        except ApiError:
            tables = []
        try:
            tables += [f"{rpt.LIVE}.public.{n}" for n in await rt.relations(pid)]
        except ApiError:
            pass
    from .. import brands, dataline
    brand = brands.of_workspace(shared["project_id"] if shared else pid) or {}
    rpt_tables = await rpt.tables_of(user, dash_id)
    return await page(request, "report.html", user, ws=ws, title=d["dashboard_title"],
                      src=rpt.go(path + "?edit=true" if edit else path + "?standalone=2"), edit=edit, open_url=rpt.go(path),
                      dash_id=dash_id, refresh=refresh, can_write=can_write, tables=tables, line=dataline.for_person(dataline.of(pid, rpt_tables, await _member_of(user)), user.sub, f"report:{pid}:{dash_id}"),
                      chart_of=request.query_params.get("chart") if request.query_params.get("chart") in tables else "", added=request.query_params.get("added"),
                      member=await svc.is_member(user, pid),
                      sharing=None if shared else await _share_box(user, pid, "report", dash_id, rpt_tables),
                      logo=brands.data_uri(brand["logo"]) if brand.get("logo") else "", brand=brand.get("name") or "", public_url=config.PUBLIC_URL, embed_sites=embed.sites(),
                      shared_from=(await datagov.workspace_names(shared["project_id"])).get(shared["project_id"], "another workspace") if shared else "")


@router.get("/w/{pid}/report/{dash_id}/numbers", response_class=HTMLResponse)
async def report_numbers(request: Request, pid: str, dash_id: int, user: User = Depends(current_user)):
    """"About these numbers": what each number of the report means, its table and who answers for it (reportnumbers.py)."""
    from .. import dataline, reportnumbers
    await _workspace(user, pid)
    await _no_reader(user, pid)
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)) and not itemshares.is_shared("report", dash_id, pid):
        raise ApiError("This dashboard isn't part of the workspace.")
    visible, got, line, error = await _member_of(user), None, None, ""
    editor = (await nbstore.access(user, pid))[1]
    try:
        async with rpt.Superset(user) as sc:
            charts, tables = await sc.forms(dash_id), await sc.datasets(dash_id)
        got = reportnumbers.of(pid, charts, tables, visible, editor)
        line = dataline.of(pid, sorted(set(tables.values())), visible)
    except Exception as e:                                       # noqa: BLE001 — (Superset away, or not theirs to see)
        error = str(e) if isinstance(e, ApiError) else "The report's charts couldn't be read just now: try again in a moment."
    return _part(request, "_report_numbers.html", user, got=got, line=line, editor=editor, error=error)


@router.post("/data-line")
async def data_line(item: str = Form(...), problems: str = Form(""), open: str = Form(""), user: User = Depends(current_user)):
    """Close the warning about the data above a report, app, agent or scorecard, for this person (dataline.py); or open it again."""
    from .. import dataline
    if open:
        dataline.reopen(user.sub, item)
    else:
        dataline.close(user.sub, item, problems)
    return Response(status_code=204)


# ── an alert from a chart (chartalerts.py) ──
@router.get("/w/{pid}/report/{dash_id}/alert", response_class=HTMLResponse)
async def chart_alert_menu(request: Request, pid: str, dash_id: int, chart: int = 0, user: User = Depends(current_user)):
    await _writer(user, pid)
    charts, columns, error = [], [], ""
    try:
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
            raise ApiError("This dashboard isn't part of the workspace.")
        async with rpt.Superset(user) as sc:
            charts = sorted(await sc.charts(dash_id), key=lambda c: (c["name"] or "").lower())
        chart = chart or (charts[0]["id"] if charts else 0)
        if chart:
            columns = await chartalerts.columns(user, await chartalerts.query(user, pid, dash_id, chart))
    except ApiError as e:
        error = str(e)
    return _part(request, "_chart_alert.html", user, pid=pid, dash_id=dash_id, charts=charts, chart=chart, columns=columns, error=error, ops=chartalerts.OPS)


@router.post("/w/{pid}/report/{dash_id}/alert", response_class=HTMLResponse)
async def chart_alert_form(request: Request, pid: str, dash_id: int, chart: int = Form(...), column: str = Form(...), op: str = Form(">"), value: str = Form(...),
                           user: User = Depends(current_user)):
    """A new alert's form, filled in for a chart (nothing is made yet)."""
    ws = await _writer(user, pid)
    a = await chartalerts.prefill(user, pid, dash_id, chart, column, op, value)
    return await page(request, "new_item.html", user, ws=ws, type="alert", label=itm.TYPES["alert"][0], desc=itm.TYPES["alert"][1], realtime=rt.info(pid),
                      identity=pl.identity(pid), a=a, **await _alert_ctx(user, pid))


# ── report subscriptions (subs.py) ──
async def _subscriber(user, pid) -> bool:
    """Members subscribe: contributors anybody in the workspace, viewers themselves (subs.viewer_checks). True: may write."""
    from .. import dataroles
    await _workspace(user, pid)
    if await dataroles.is_reader(user, pid):
        raise Forbidden("Readers (data access roles) don't get reports by email: ask a contributor.")
    return (await nbstore.access(user, pid))[1]


async def _report_of(user, pid, dash_id):
    ws = await _workspace(user, pid)
    r = next((r for r in rpt.linked(pid) if r["dashboard_id"] == dash_id), None)
    if r is None:
        raise ApiError("This dashboard isn't part of the workspace.")
    return ws, r["title"]


@router.get("/w/{pid}/report/{dash_id}/subscriptions", response_class=HTMLResponse)
async def report_subscriptions(request: Request, pid: str, dash_id: int, edit: int = 0, user: User = Depends(current_user)):
    ws, title = await _report_of(user, pid, dash_id)
    lst = [{**s, "to": json.loads(s["recipients"])} for s in subs.list_for(pid, dash_id)]
    e = next((s for s in lst if s["pipeline_id"] == edit and s["owner_sub"] == user.sub), None)
    return await page(request, "report_subs.html", user, ws=ws, title=title, dash_id=dash_id, subs=lst, e=e, formats=subs.FORMATS,
                      granted=subs.granted(user.sub), mail=mailer.enabled(), can_write=(await nbstore.access(user, pid))[1])


@router.post("/w/{pid}/report/{dash_id}/subscriptions/allow")
async def allow_subscriptions(pid: str, dash_id: int, user: User = Depends(current_user)):
    await _subscriber(user, pid)
    return auth.consent_redirect(f"/w/{pid}/report/{dash_id}/subscriptions")


@router.post("/w/{pid}/report/{dash_id}/subscriptions/withdraw")
async def withdraw_subscriptions(pid: str, dash_id: int, user: User = Depends(current_user)):
    await subs.withdraw(user.sub)
    return flash_redirect(f"/w/{pid}/report/{dash_id}/subscriptions", "Withdrawn: your subscriptions won't be sent.")


@router.post("/w/{pid}/report/{dash_id}/subscriptions")
async def save_subscription(request: Request, pid: str, dash_id: int, to: str = Form(...), schedule: str = Form(...), format: str = Form("png"),
                            note: str = Form(""), id: int = Form(0), user: User = Depends(current_user)):
    writer = await _subscriber(user, pid)
    ws, title = await _report_of(user, pid, dash_id)
    try:
        await subs.save(user, pid, dash_id, title, to, format, schedule, note, id or None, writer=writer)
    except rpt.OAuth2Needed as e:                           # (it's opened as them: Superset needs their permission once)
        return await page(request, "authorize.html", user, ws=ws, url=e.url, retry=f"/w/{pid}/report/{dash_id}/subscriptions", again="subscribe again")
    return flash_redirect(f"/w/{pid}/report/{dash_id}/subscriptions", await _saved(pid, to, user))


async def _saved(pid: str, to: str, user, app: bool = False) -> str:
    """Saved, and who won't get it as things are (each recipient gets it opened as them: subs.plan)."""
    try:
        left = (await subs.plan(pid, to, user.sub, app))[1]
    except Exception:                                      # noqa: BLE001 — the run says so then
        left = []
    return "Saved." + (f" Not sent, as things are, to: {'; '.join(left)}." if left else "")


# ── app subscriptions: a snapshot of the app, as each recipient sees it (subs.py, apps.py) ──
@router.get("/w/{pid}/apps/{aid}/subscriptions", response_class=HTMLResponse)
async def app_subscriptions(request: Request, pid: str, aid: int, edit: int = 0, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    x = apps.get(pid, aid)
    lst = [{**s, "to": json.loads(s["recipients"])} for s in subs.list_for(pid, 0, aid)]
    e = next((s for s in lst if s["pipeline_id"] == edit and s["owner_sub"] == user.sub), None)
    return await page(request, "report_subs.html", user, ws=ws, title=x["name"], dash_id=0, subs=lst, e=e, formats=subs.FORMATS,
                      granted=subs.granted(user.sub), mail=mailer.enabled(), can_write=(await nbstore.access(user, pid))[1],
                      what="app", item=f"/w/{pid}/apps/{aid}", base=f"/w/{pid}/apps/{aid}/subscriptions")


@router.post("/w/{pid}/apps/{aid}/subscriptions/allow")
async def allow_app_subscriptions(pid: str, aid: int, user: User = Depends(current_user)):
    await _subscriber(user, pid)
    return auth.consent_redirect(f"/w/{pid}/apps/{aid}/subscriptions")


@router.post("/w/{pid}/apps/{aid}/subscriptions/withdraw")
async def withdraw_app_subscriptions(pid: str, aid: int, user: User = Depends(current_user)):
    await subs.withdraw(user.sub)
    return flash_redirect(f"/w/{pid}/apps/{aid}/subscriptions", "Withdrawn: your subscriptions won't be sent.")


@router.post("/w/{pid}/apps/{aid}/subscriptions")
async def save_app_subscription(pid: str, aid: int, to: str = Form(...), schedule: str = Form(...), format: str = Form("png"),
                                note: str = Form(""), id: int = Form(0), user: User = Depends(current_user)):
    writer = await _subscriber(user, pid)
    await subs.save_app(user, pid, aid, to, format, schedule, note, id or None, writer=writer)
    return flash_redirect(f"/w/{pid}/apps/{aid}/subscriptions", await _saved(pid, to, user, app=True))


@router.post("/w/{pid}/apps/{aid}/subscriptions/{pipeline_id}/delete")
async def delete_app_subscription(pid: str, aid: int, pipeline_id: int, user: User = Depends(current_user)):
    writer = await _subscriber(user, pid)
    s = subs.get(pipeline_id)
    if not s or s["project_id"] != pid or s["app_id"] != aid:
        raise ApiError("No such subscription.")
    if not writer and s["owner_sub"] != user.sub:
        raise Forbidden("Viewers remove their own subscriptions only.")
    await recycle.pipeline(pid, pipeline_id, user)
    return flash_redirect(f"/w/{pid}/apps/{aid}/subscriptions", "Removed.")


@router.post("/w/{pid}/report/{dash_id}/subscriptions/{pipeline_id}/delete")
async def delete_subscription(pid: str, dash_id: int, pipeline_id: int, user: User = Depends(current_user)):
    writer = await _subscriber(user, pid)
    s = subs.get(pipeline_id)
    if not s or s["project_id"] != pid or s["dashboard_id"] != dash_id:
        raise ApiError("No such subscription.")
    if not writer and s["owner_sub"] != user.sub:
        raise Forbidden("Viewers remove their own subscriptions only.")
    await recycle.pipeline(pid, pipeline_id, user)
    return flash_redirect(f"/w/{pid}/report/{dash_id}/subscriptions", "Removed.")


@router.get("/w/{pid}/report/{dash_id}/columns", response_class=HTMLResponse)
async def report_columns(pid: str, dash_id: int, table: str, user: User = Depends(current_user)):
    """<option>s for the Add chart form: the chosen table's columns."""
    await _workspace(user, pid)
    parts = table.split(".")
    if len(parts) != 3:
        return HTMLResponse("")
    cols = await (rt.columns(pid, parts[2]) if parts[0] == rpt.LIVE else svc.describe(user, *parts))
    ms = "".join(f'<option value="measure:{escape(m["name"])}" data-num="1" data-measure="1">{escape(m["name"])} · measure</option>' for m in semantic.measures_of(*parts))
    return HTMLResponse(ms + "".join(f'<option value="{escape(c["name"])}" data-num="{int(_numeric(c["type"]))}">'
                                f'{escape(c["name"])} · {escape(c["type"])}</option>' for c in cols))


def _numeric(trino_type: str) -> bool:
    return trino_type.split("(")[0] in ("tinyint", "smallint", "integer", "bigint", "real", "double", "decimal", "numeric", "double precision")


@router.post("/w/{pid}/report/{dash_id}/charts")
async def report_add_chart(request: Request, pid: str, dash_id: int, table: str = Form(...), viz: str = Form(...),
                           name: str = Form(""), dim: str = Form(""), dim2: str = Form(""), agg: str = Form("SUM"),
                           measure: str = Form(""), limit: int = Form(15), grain: str = Form("P1M"),
                           fmt: str = Form("SMART_NUMBER"), fmt_custom: str = Form(""),
                           user: User = Depends(current_user)):
    from urllib.parse import quote as q
    await _writer(user, pid)
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
        raise ApiError("This dashboard isn't part of the workspace.")
    back = f"/w/{pid}/report/{dash_id}"
    try:
        lh, schema, tbl = table.split(".")
        if lh != rpt.LIVE and lakefiles.project_of(lh) is None:
            raise ApiError(f"There's no lakehouse {lh[:80]}.")
        model_measure = measure[8:] if measure.startswith("measure:") else ""
        if model_measure and model_measure not in {m["name"] for m in semantic.measures_of(lh, schema, tbl)}:
            raise ApiError(f"{schema}.{tbl} has no measure {model_measure}.")
        label = name.strip() or model_measure or (f"{agg.title()} of {measure}" if measure else "Count")
        viz_type, params = chart_params(viz, dim, agg, measure, label, max(1, min(limit, 1000)), grain, dim2)
        params = with_format(viz_type, params, label, *number_format(fmt, fmt_custom))
        if agg in ("SUM", "AVG") and measure and not model_measure:
            types = {c["name"]: c["type"] for c in await (rt.columns(pid, tbl) if lh == rpt.LIVE else svc.describe(user, lh, schema, tbl))}
            if measure in types and not _numeric(types[measure]):
                raise ApiError(f"{agg} needs a number column, and {measure} is {types[measure]}. Use COUNT or "
                               f"COUNT_DISTINCT for it, or pick a number column to {agg.lower()}.")
        async with rpt.Superset(user) as sc:
            if lh == rpt.LIVE and (schema != "public" or tbl not in await rt.relations(pid)):
                raise ApiError(f"There's no {tbl} in this workspace's eventhouse.")
            ds = await sc.ensure_dataset(f"{rpt.LIVE}:{pid}" if lh == rpt.LIVE else lh, schema, tbl, [x for x in (dim, dim2, "" if model_measure else measure) if x])
            rpt.remember_dataset(pid, ds, lh, schema, tbl)
            if model_measure:
                await semantic.give(user, ds, lh, schema, tbl)
            chart = await sc.create_chart(label, viz_type, ds, dash_id, params)
            try:
                check = await sc.chart_data(chart)
            except ApiError as e:        # Superset answers a failing query with a 400
                check = {"error": str(e)}
            except rpt.OAuth2Needed:     # this person's first: ask, without leaving the chart behind
                await sc.delete("chart", chart)
                raise
            if check.get("error"):       # don't leave a broken chart on the report
                await sc.delete("chart", chart)
                raise ApiError("The chart's query failed, so it wasn't added: " + rpt.chart_error(str(check["error"])))
            await _place(sc, dash_id)
    except (ApiError, ValueError) as e:
        return flash_redirect(back, "Couldn't add the chart: " + str(e)[:300], "error")
    except rpt.OAuth2Needed as e:
        return await page(request, "authorize.html", user, ws=await _workspace(user, pid), url=e.url, retry=back, again="add the chart again")
    return RedirectResponse(f"{back}?added={q(label)}", status_code=303)


async def _place(sc, dash_id):
    """Lay the new chart out next to the others; a layout we can't write isn't worth failing for."""
    try:
        await sc.place_charts(dash_id)
    except ApiError as e:
        print(f"studio: laying out dashboard {dash_id} failed: {e}", flush=True)


@router.post("/w/{pid}/report/{dash_id}/refresh")
async def report_refresh(pid: str, dash_id: int, seconds: int = Form(0), user: User = Depends(current_user)):
    await _writer(user, pid)
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
        raise ApiError("This dashboard isn't part of the workspace.")
    async with rpt.Superset(user) as sc:
        await sc.set_refresh(dash_id, max(0, min(seconds, 86400)))
    return RedirectResponse(f"/w/{pid}/report/{dash_id}", status_code=303)


@router.get("/w/{pid}/lh/{catalog}/visualize", response_class=HTMLResponse)
async def visualize(request: Request, pid: str, catalog: str, schema: str, table: str,
                    user: User = Depends(current_user)):
    """Table -> Superset dataset (created once, as the user) -> chart builder in Studio."""
    ws = await _workspace(user, pid)
    try:
        async with rpt.Superset(user) as sc:
            ds = await sc.ensure_dataset(catalog, schema, table)
    except rpt.OAuth2Needed as e:
        return await page(request, "authorize.html", user, ws=ws, url=e.url, retry=str(request.url))
    rpt.remember_dataset(pid, ds, catalog, schema, table)
    src = rpt.go(f"/explore/?datasource_type=table&datasource_id={ds}")
    return await page(request, "report.html", user, ws=ws, title=f"{schema}.{table}", src=src,
                      open_url=src)
