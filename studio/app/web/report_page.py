"""A report's page: in other sites (embed.py), alerts from charts, subscriptions, charts added."""
import json
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from html import escape
from .. import (
    apps, datagov, itemshares, auth, chartalerts, mailer, nativereports as nr, reportusage, subs, config, items as itm,
    lakefiles, nbstore, pipelines as pl, realtime as rt, recycle, reports as rpt, semantic, services as svc, tenant)
from ..auth import User, current_user
from ..services import ApiError, Forbidden
from .common import _alert_ctx, _asked, _json_error, _part, _workspace, _writer, chart_params, flash_redirect, number_format, page, tpl, with_format
from .governance import _member_of
from .semantic import _share_box

router = APIRouter()


# ── reports in other sites (embed.py) ──
@router.get("/embed/w/{pid}/report/{dash_id}", response_class=HTMLResponse)
async def embed_report(request: Request, pid: str, dash_id: int, t: str = ""):
    """The page another site puts in an iframe: the report as the person sees it, or a "Sign in" button.
    Also accepts a one-time subscriber ticket (?t=...) for emailed native report snapshots (B2)."""
    from .. import embed
    csp = {"Content-Security-Policy": f"frame-ancestors {embed.frame_ancestors()}", "Cache-Control": "no-store"}
    sub_sid = None
    if t and nr.is_native(dash_id):
        try:
            user, sub_sid = await nr.redeem_subscriber_ticket(t, pid, dash_id)
        except ApiError as e:
            return tpl.TemplateResponse(request, "embed.html", {"signin": False, "error": str(e), "title": "", "src": "", "public": config.PUBLIC_URL},
                                        headers=csp, status_code=403)
    else:
        try:
            user = await auth.user_from_sid(request.cookies.get(auth.COOKIE))
        except auth.LoginRequired:
            return tpl.TemplateResponse(request, "embed.html", {"signin": True, "title": "", "src": "", "public": config.PUBLIC_URL}, headers=csp)
    try:
        await _workspace(user, pid)
        await _no_reader(user, pid)
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
            raise ApiError("This report isn't part of the workspace.")
        if nr.is_native(dash_id):
            d = nr.get_report(dash_id)
            if d is None:
                raise ApiError("You can't see this report.")
            if not sub_sid:
                reportusage.record_open(dash_id, user)
            spec = nr.report_spec_for_ui(dash_id, pid)
            from .. import brands
            brand = brands.of_workspace(pid) or {}
            resp = tpl.TemplateResponse(request, "report_native_embed.html", {
                "request": request, "user": user, "embedded": True,
                "ws": {"project-id": pid, "project-name": ""}, "title": d["title"],
                "dash_id": dash_id, "can_write": False, "can_download": tenant.on("downloads") and not sub_sid,
                "spec": spec, "tables": [], "chart_types": nr.NATIVE_CHART_TYPES,
                "refresh": d["refresh_frequency"], "edit": 0, "chart_of": "", "added": "",
                "logo": brands.data_uri(brand["logo"]) if brand.get("logo") else "",
                "brand": brand.get("name") or "", "public_url": config.PUBLIC_URL,
                "embed_sites": [], "sharing": None, "shared_from": "", "member": True, "line": None,
            }, headers=csp)
            if sub_sid:
                resp.set_cookie(nr.SUB_COOKIE, sub_sid, httponly=True, secure=True, samesite="lax",
                                max_age=900, path=f"/w/{pid}/report/{dash_id}")
            return resp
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
        if not nr.is_native(dash_id):
            await rpt.sync_person(user, force=True)                  # (its Superset role sees the dashboard now)
    if nr.is_native(dash_id):
        d = nr.get_report(dash_id)
        if d is None:
            raise ApiError("Report not found.")
        reportusage.record_open(dash_id, user)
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
        brand_pid = shared["project_id"] if shared else pid
        brand = brands.of_workspace(brand_pid) or {}
        rpt_tables = nr.tables_of(dash_id)
        spec = nr.report_spec_for_ui(dash_id, brand_pid)
        return await page(
            request, "report_native.html", user, ws=ws, title=d["title"], embedded=False,
            dash_id=dash_id, refresh=d["refresh_frequency"], edit=edit, can_write=can_write,
            can_download=tenant.on("downloads"), tables=tables, chart_types=nr.NATIVE_CHART_TYPES,
            spec=spec, line=dataline.for_person(dataline.of(pid, rpt_tables, await _member_of(user)), user.sub, f"report:{pid}:{dash_id}"),
            chart_of=request.query_params.get("chart") if request.query_params.get("chart") in tables else "",
            added=request.query_params.get("added"), member=await svc.is_member(user, pid),
            sharing=None if shared else await _share_box(user, pid, "report", dash_id, rpt_tables),
            logo=brands.data_uri(brand["logo"] or brand["icon"]) if (brand.get("logo") or brand.get("icon")) else "", brand=brand.get("name") or "",
            public_url=config.PUBLIC_URL, embed_sites=embed.sites(),
            shared_from=(await datagov.workspace_names(shared["project_id"])).get(shared["project_id"], "another workspace") if shared else "",
        )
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
                      logo=brands.data_uri(brand["logo"] or brand["icon"]) if (brand.get("logo") or brand.get("icon")) else "", brand=brand.get("name") or "", public_url=config.PUBLIC_URL, embed_sites=embed.sites(),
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
        if nr.is_native(dash_id):
            charts, tables = nr.forms_and_tables(dash_id)
        else:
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
        if nr.is_native(dash_id):
            charts = sorted(nr.list_charts(dash_id), key=lambda c: (c["name"] or "").lower())
        else:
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
    await _no_reader(user, pid)
    parts = table.split(".")
    if len(parts) != 3:
        return HTMLResponse("")
    cols = await (rt.columns(pid, parts[2]) if parts[0] == rpt.LIVE else svc.describe(user, *parts))
    ms = "".join(f'<option value="measure:{escape(m["name"])}" data-num="1" data-measure="1">{escape(m["name"])} · measure</option>' for m in semantic.measures_of(*parts))
    return HTMLResponse(ms + "".join(f'<option value="{escape(c["name"])}" data-num="{int(_numeric(c["type"]))}">'
                                f'{escape(c["name"])} · {escape(c["type"])}</option>' for c in cols))


def _numeric(trino_type: str) -> bool:
    return trino_type.split("(")[0].strip().lower() in ("tinyint", "smallint", "integer", "bigint", "real", "double", "decimal", "numeric", "double precision")


def _temporal(trino_type: str) -> bool:
    base = trino_type.split("(")[0].strip().lower()
    return base in ("date", "timestamp", "timestamp with time zone", "timestamp without time zone", "timestamptz", "time", "time with time zone", "time without time zone")


def _conflict_if_stale(dash_id: int, pid: str, body: dict) -> JSONResponse | None:
    """M6 optimistic concurrency check: if expected_updated_at does not match the current report,
    return 409 Conflict along with the latest spec so the UI can cleanly reload it."""
    exp_ts = body.get("expected_updated_at")
    if exp_ts is None:
        return None
    r = nr.get_report(dash_id)
    if not r or r.get("updated_at") is None:
        return None
    try:
        if abs(float(exp_ts) - float(r["updated_at"])) > 1e-4:
            return JSONResponse(
                {
                    "error": "Someone else updated this report — reloaded the latest version.",
                    "spec": nr.report_spec_for_ui(dash_id, pid),
                },
                status_code=409,
            )
    except (ValueError, TypeError):
        pass
    return None


@router.post("/w/{pid}/report/{dash_id}/charts")
async def report_add_chart(request: Request, pid: str, dash_id: int, user: User = Depends(current_user)):
    from urllib.parse import quote as q
    await _writer(user, pid)
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
        raise ApiError("This dashboard isn't part of the workspace.")
    back = f"/w/{pid}/report/{dash_id}"
    is_json = "application/json" in (request.headers.get("content-type") or "").lower()
    if is_json and nr.is_native(dash_id):
        try:
            body = await _asked(request)
            conflict = _conflict_if_stale(dash_id, pid, body)
            if conflict is not None:
                return conflict
            name = str(body.get("name") or "Chart").strip()
            viz_type = str(body.get("viz_type") or "echarts_timeseries_bar").strip()
            table_ref = str(body.get("table_ref") or "").strip()
            params = body.get("params") if isinstance(body.get("params"), dict) else {}
            if viz_type not in ("markdown", "note"):
                if not table_ref or table_ref.count(".") != 2:
                    raise ApiError("Pick a table for this chart.")
                lh, schema, tbl = table_ref.split(".")
                if lh == rpt.LIVE:
                    if schema != "public" or tbl not in await rt.relations(pid):
                        raise ApiError(f"There's no {tbl} in this workspace's eventhouse.")
                elif lakefiles.project_of(lh) is None:
                    raise ApiError(f"There's no lakehouse {lh[:80]}.")
                res = await nr.run_chart_query(user, pid, {"viz_type": viz_type, "table_ref": table_ref, "params": params})
                if res.get("error"):
                    raise ApiError("The chart's query failed, so it wasn't added: " + rpt.chart_error(str(res["error"])))
                check = {"rows": res["rowcount"], "sample": [dict(zip(res["columns"], r)) for r in res["rows"][:5]], "error": None}
            else:
                res = {"columns": [], "rows": [], "rowcount": 0, "sql": None, "dimensions": [], "metrics": [], "measure_formats": {}, "elapsed_ms": 0, "error": None}
                check = {"rows": 0, "sample": [], "error": None}
            cid = nr.create_chart(dash_id, name, viz_type, table_ref, params)
            if body.get("width") or body.get("height"):
                nr.resize_chart(dash_id, cid, int(body.get("width") or rpt.CHART_WIDTH), int(body.get("height") or 0))
            if body.get("page_id"):
                r_cur = nr.get_report(dash_id)
                pages = list((r_cur["settings"] or {}).get("pages") or [])
                pid_pg = str(body["page_id"])
                for pg in pages:
                    if str(pg.get("id")) == pid_pg:
                        cids = list(pg.get("chart_ids") or [])
                        if cid not in cids:
                            cids.append(cid)
                        pg["chart_ids"] = cids
                        nr.set_settings(dash_id, {"pages": pages})
                        break
            return JSONResponse({"chart": nr.get_chart(dash_id, cid), "spec": nr.report_spec_for_ui(dash_id, pid), "check": check, "data": res})
        except ApiError as e:
            return _json_error(e)

    form = await request.form()
    table = str(form.get("table") or "")
    viz = str(form.get("viz") or "")
    name = str(form.get("name") or "")
    dim = str(form.get("dim") or "")
    dim2 = str(form.get("dim2") or "")
    agg = str(form.get("agg") or "SUM")
    measure = str(form.get("measure") or "")
    limit = int(form.get("limit") or 15)
    grain = str(form.get("grain") or "P1M")
    fmt = str(form.get("fmt") or "SMART_NUMBER")
    fmt_custom = str(form.get("fmt_custom") or "")
    try:
        if viz in ("markdown", "note") and nr.is_native(dash_id):
            label = name.strip() or "Note"
            cid = nr.create_chart(dash_id, label, "markdown", "", {"markdown": str(form.get("markdown") or dim or "")})
            return RedirectResponse(f"{back}?added={q(label)}", status_code=303)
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
        if nr.is_native(dash_id):
            if lh == rpt.LIVE and (schema != "public" or tbl not in await rt.relations(pid)):
                raise ApiError(f"There's no {tbl} in this workspace's eventhouse.")
            check = await nr.validate_chart_query(user, pid, table, viz_type, params)
            if check.get("error"):
                raise ApiError("The chart's query failed, so it wasn't added: " + rpt.chart_error(str(check["error"])))
            nr.create_chart(dash_id, label, viz_type, table, params)
            return RedirectResponse(f"{back}?added={q(label)}", status_code=303)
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
    if nr.is_native(dash_id):
        nr.set_refresh(dash_id, seconds)
        return RedirectResponse(f"/w/{pid}/report/{dash_id}", status_code=303)
    async with rpt.Superset(user) as sc:
        await sc.set_refresh(dash_id, max(0, min(seconds, 86400)))
    return RedirectResponse(f"/w/{pid}/report/{dash_id}", status_code=303)


@router.post("/w/{pid}/report/{dash_id}/convert-native")
async def report_convert_native(pid: str, dash_id: int, mode: str = Form("copy"), user: User = Depends(current_user)):
    """Convert a legacy Superset report to a Poldrix Native Report (side-by-side copy or in-place replace)."""
    await _writer(user, pid)
    replace = mode.strip().lower() == "replace"
    try:
        res = await nr.convert_from_superset(user, pid, dash_id, replace=replace)
    except ApiError as e:
        return flash_redirect(f"/w/{pid}/report/{dash_id}", f"Couldn't convert report: {e}", "error")
    msg = (f"Converted in place to Native Report ({res['charts']} chart{'s' if res['charts'] != 1 else ''})."
           if replace else
           f"Created native copy “{res['title']}” ({res['charts']} chart{'s' if res['charts'] != 1 else ''}) — compare side by side with the legacy report.")
    return flash_redirect(f"/w/{pid}/report/{res['dashboard_id']}", msg)


# ── Native report JSON/data/edit endpoints ──

async def _native_read_access(user: User, pid: str, dash_id: int) -> tuple[str, bool, bool]:
    """Verify viewer access to a native report (own or shared read-only). Returns (data_pid, can_write, is_shared)."""
    await _workspace(user, pid)
    await _no_reader(user, pid)
    if not nr.is_native(dash_id):
        raise ApiError("Not a native report.")
    shared = None
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
        shared = itemshares.is_shared("report", dash_id, pid)
        if not shared:
            raise ApiError("This report isn't part of the workspace.")
    _, writer = await nbstore.access(user, pid)
    return (shared["project_id"] if shared else pid), (writer and not shared), bool(shared)


async def _native_read_user(request: Request, pid: str, dash_id: int) -> User:
    """Normal session user OR report-scoped subscriber ticket cookie (B2, read-only for this report)."""
    sub_u = await nr.subscriber_user_from_cookie(request.cookies.get(nr.SUB_COOKIE), pid, dash_id)
    if sub_u is not None:
        return sub_u
    return await current_user(request)


def _restrict_shared_filters(dash_id: int, chart: dict, filters: list | None, is_shared: bool) -> list | None:
    """B1: On shared reports (especially live eventhouse charts), only allow filtering on configured
    slicer columns or dimensions already shown by charts on this report."""
    if not filters:
        return filters
    if not is_shared and not str(chart.get("table_ref") or "").startswith(rpt.LIVE + "."):
        return filters
    allowed = nr.allowed_filter_columns(dash_id)
    return [f for f in filters if isinstance(f, dict) and str(f.get("column") or "").strip().lower() in allowed]


@router.get("/w/{pid}/report/{dash_id}/spec")
async def native_report_spec(pid: str, dash_id: int, user: User = Depends(current_user)):
    try:
        data_pid, _, _ = await _native_read_access(user, pid, dash_id)
        return JSONResponse(nr.report_spec_for_ui(dash_id, data_pid))
    except ApiError as e:
        return _json_error(e)


@router.get("/w/{pid}/report/{dash_id}/table-columns")
async def native_table_columns(pid: str, dash_id: int, table: str, user: User = Depends(current_user)):
    """JSON columns + semantic measures for the native Chart Inspector drawer (authors only)."""
    try:
        data_pid, can_write, is_shared = await _native_read_access(user, pid, dash_id)
        if not can_write or is_shared:
            raise Forbidden("Only workspace contributors and admins can inspect table schemas for editing.")
        parts = table.split(".")
        if len(parts) != 3:
            return JSONResponse({"columns": [], "measures": []})
        cols = await (rt.columns(data_pid, parts[2]) if parts[0] == rpt.LIVE else svc.describe(user, *parts))
        measures = [] if parts[0] == rpt.LIVE else [
            {"name": m["name"], "format": m.get("format") or "", "description": m.get("description") or ""}
            for m in semantic.measures_of(*parts)
        ]
        return JSONResponse({
            "columns": [{"name": c["name"], "type": c["type"], "numeric": _numeric(c["type"]), "temporal": _temporal(c["type"])} for c in cols],
            "measures": measures,
        })
    except ApiError as e:
        return _json_error(e)


@router.post("/w/{pid}/report/{dash_id}/charts/preview")
async def native_preview_chart(request: Request, pid: str, dash_id: int, user: User = Depends(current_user)):
    """Non-destructive live preview query for the Chart Inspector (does not persist changes)."""
    try:
        await _writer(user, pid)
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)) or not nr.is_native(dash_id):
            raise ApiError("This report isn't part of the workspace.")
        body = await _asked(request)
        viz_type = str(body.get("viz_type") or "echarts_timeseries_bar").strip()
        table_ref = str(body.get("table_ref") or "").strip()
        params = body.get("params") if isinstance(body.get("params"), dict) else {}
        filters = body.get("filters") if isinstance(body.get("filters"), list) else None
        if viz_type not in ("markdown", "note"):
            if not table_ref or table_ref.count(".") != 2:
                raise ApiError("Pick a table for this chart.")
            lh, schema, tbl = table_ref.split(".")
            if lh == rpt.LIVE:
                if schema != "public" or tbl not in await rt.relations(pid):
                    raise ApiError(f"There's no {tbl} in this workspace's eventhouse.")
            elif lakefiles.project_of(lh) is None:
                raise ApiError(f"There's no lakehouse {lh[:80]}.")
        res = await nr.run_chart_query(user, pid, {"viz_type": viz_type, "table_ref": table_ref, "params": params}, extra_filters=filters)
        if res.get("error"):
            res = {**res, "error": rpt.chart_error(str(res["error"]))}
        return JSONResponse(res)
    except ApiError as e:
        return _json_error(e)


@router.put("/w/{pid}/report/{dash_id}/charts/{chart_id}")
async def native_update_chart(request: Request, pid: str, dash_id: int, chart_id: int, user: User = Depends(current_user)):
    try:
        await _writer(user, pid)
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)) or not nr.is_native(dash_id):
            raise ApiError("This report isn't part of the workspace.")
        existing = nr.get_chart(dash_id, chart_id)
        if existing is None:
            raise ApiError("That chart isn't on this report.")
        body = await _asked(request)
        conflict = _conflict_if_stale(dash_id, pid, body)
        if conflict is not None:
            return conflict
        name = str(body["name"]).strip() if "name" in body else existing["name"]
        viz_type = str(body["viz_type"]).strip() if "viz_type" in body else existing["viz_type"]
        table_ref = str(body["table_ref"]).strip() if "table_ref" in body else existing["table_ref"]
        params = body["params"] if isinstance(body.get("params"), dict) else existing["params"]
        if viz_type not in ("markdown", "note"):
            if not table_ref or table_ref.count(".") != 2:
                raise ApiError("Pick a table for this chart.")
            lh, schema, tbl = table_ref.split(".")
            if lh == rpt.LIVE:
                if schema != "public" or tbl not in await rt.relations(pid):
                    raise ApiError(f"There's no {tbl} in this workspace's eventhouse.")
            elif lakefiles.project_of(lh) is None:
                raise ApiError(f"There's no lakehouse {lh[:80]}.")
            res = await nr.run_chart_query(user, pid, {"viz_type": viz_type, "table_ref": table_ref, "params": params})
            if res.get("error"):
                raise ApiError("The chart's query failed, so it wasn't saved: " + rpt.chart_error(str(res["error"])))
            check = {"rows": res["rowcount"], "sample": [dict(zip(res["columns"], r)) for r in res["rows"][:5]], "error": None}
        else:
            res = {"columns": [], "rows": [], "rowcount": 0, "sql": None, "dimensions": [], "metrics": [], "measure_formats": {}, "elapsed_ms": 0, "error": None}
            check = {"rows": 0, "sample": [], "error": None}
        updated = nr.update_chart(
            dash_id, chart_id, name=name, viz_type=viz_type, table_ref=table_ref, params=params,
            width=int(body["width"]) if body.get("width") else None,
            height=int(body["height"]) if body.get("height") else None,
        )
        return JSONResponse({"chart": updated, "spec": nr.report_spec_for_ui(dash_id, pid), "check": check, "data": res})
    except ApiError as e:
        return _json_error(e)


@router.post("/w/{pid}/report/{dash_id}/charts/{chart_id}/duplicate")
async def native_duplicate_chart(pid: str, dash_id: int, chart_id: int, user: User = Depends(current_user)):
    try:
        await _writer(user, pid)
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)) or not nr.is_native(dash_id):
            raise ApiError("This report isn't part of the workspace.")
        c = nr.duplicate_chart(dash_id, chart_id)
        return JSONResponse({"chart": c, "spec": nr.report_spec_for_ui(dash_id, pid)})
    except ApiError as e:
        return _json_error(e)


@router.delete("/w/{pid}/report/{dash_id}/charts/{chart_id}")
async def native_delete_chart(pid: str, dash_id: int, chart_id: int, user: User = Depends(current_user)):
    try:
        await _writer(user, pid)
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)) or not nr.is_native(dash_id):
            raise ApiError("This report isn't part of the workspace.")
        if not nr.delete_chart(dash_id, chart_id):
            raise ApiError("That chart isn't on this report.")
        return JSONResponse({"deleted": chart_id, "spec": nr.report_spec_for_ui(dash_id, pid)})
    except ApiError as e:
        return _json_error(e)


@router.api_route("/w/{pid}/report/{dash_id}/charts/{chart_id}/data", methods=["GET", "POST"])
async def native_chart_data(request: Request, pid: str, dash_id: int, chart_id: int):
    try:
        user = await _native_read_user(request, pid, dash_id)
        data_pid, _, is_shared = await _native_read_access(user, pid, dash_id)
        chart = nr.get_chart(dash_id, chart_id)
        if chart is None:
            raise ApiError("That chart isn't on this report.")
        filters = None
        drill = None
        if request.method == "POST":
            body = await _asked(request)
            if isinstance(body.get("filters"), list):
                filters = body["filters"]
            if isinstance(body.get("drill"), list):
                drill = body["drill"]
        elif request.query_params.get("filters"):
            try:
                filters = json.loads(request.query_params["filters"])
            except ValueError:
                filters = None
        filters = _restrict_shared_filters(dash_id, chart, filters, is_shared)
        res = await nr.run_chart_query(user, data_pid, chart, extra_filters=filters, drill=drill)
        return JSONResponse(res)
    except ApiError as e:
        return _json_error(e)


@router.get("/w/{pid}/report/{dash_id}/charts/{chart_id}/csv")
async def native_chart_csv(request: Request, pid: str, dash_id: int, chart_id: int, user: User = Depends(current_user)):
    data_pid, _, is_shared = await _native_read_access(user, pid, dash_id)
    chart = nr.get_chart(dash_id, chart_id)
    if chart is None:
        raise ApiError("That chart isn't on this report.")
    filters = None
    drill = None
    if request.query_params.get("filters"):
        try:
            filters = json.loads(request.query_params["filters"])
        except ValueError:
            filters = None
    if request.query_params.get("drill"):
        try:
            d = json.loads(request.query_params["drill"])
            if isinstance(d, list):
                drill = d
        except ValueError:
            drill = None
    filters = _restrict_shared_filters(dash_id, chart, filters, is_shared)
    filename, data = await nr.chart_csv(user, data_pid, dash_id, chart_id, extra_filters=filters, drill=drill)
    return Response(content=data, media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{filename}"', "Cache-Control": "no-store"})


@router.put("/w/{pid}/report/{dash_id}/layout")
async def native_save_layout(request: Request, pid: str, dash_id: int, user: User = Depends(current_user)):
    """Save drag-and-drop / resize layout (`rows`) and/or dashboard `settings` (slicers, cross-filters, refresh).
    Honors optional `expected_updated_at` for optimistic concurrency (M6)."""
    try:
        await _writer(user, pid)
        if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)) or not nr.is_native(dash_id):
            raise ApiError("This report isn't part of the workspace.")
        body = await _asked(request)
        conflict = _conflict_if_stale(dash_id, pid, body)
        if conflict is not None:
            return conflict
        r = nr.get_report(dash_id)
        if isinstance(body.get("rows"), list):
            by_id = {c["id"]: c for c in r["charts"]}
            pos = {
                "DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
                "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": r["title"]}},
            }
            seen = set()
            for idx, row in enumerate(body["rows"]):
                if not isinstance(row, list):
                    continue
                rid = f"ROW-poldrix-{idx}"
                kids = []
                for item in row:
                    if not isinstance(item, dict):
                        continue
                    cid = int(item.get("chart_id") or 0)
                    if cid not in by_id or cid in seen:
                        continue
                    seen.add(cid)
                    w = max(1, min(int(item.get("width") or rpt.CHART_WIDTH), rpt.GRID_COLUMNS))
                    h = max(12, min(int(item.get("height") or rpt.CHART_HEIGHT), 200))
                    ck = f"CHART-poldrix-{cid}"
                    pos[ck] = {"type": "CHART", "id": ck, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                               "meta": {"chartId": cid, "width": w, "height": h, "sliceName": by_id[cid]["name"]}}
                    kids.append(ck)
                if kids:
                    pos[rid] = {"type": "ROW", "id": rid, "children": kids, "parents": ["ROOT_ID", "GRID_ID"],
                                "meta": {"background": "BACKGROUND_TRANSPARENT"}}
                    pos["GRID_ID"]["children"].append(rid)
            nr.set_layout(dash_id, pos)
            nr.place_charts(dash_id)
        if isinstance(body.get("settings"), dict):
            allowed = {k: v for k, v in body["settings"].items()
                       if k in ("refresh_frequency", "filters", "cross_filters_enabled", "filter_bar_orientation", "pages", "label_colors")}
            if allowed:
                nr.set_settings(dash_id, allowed)
        return JSONResponse({"spec": nr.report_spec_for_ui(dash_id, pid)})
    except ApiError as e:
        return _json_error(e)


@router.get("/w/{pid}/report/{dash_id}/filter-values")
async def native_filter_values(pid: str, dash_id: int, table: str, column: str, user: User = Depends(current_user)):
    try:
        data_pid, can_write, is_shared = await _native_read_access(user, pid, dash_id)
        table_clean = (table or "").strip()
        col_clean = (column or "").strip()
        configured = nr.configured_filter_pairs(dash_id)
        # B1: Viewers & shared report readers may ONLY read distinct values for slicers configured on this report!
        if (table_clean, col_clean.lower()) not in configured:
            if not can_write or is_shared:
                raise Forbidden("That column isn't a configured filter on this report.")
            # Even for workspace authors editing a chart filter, verify live eventhouse tables belong to this workspace
            parts = table_clean.split(".")
            if len(parts) != 3:
                raise ApiError("Invalid table reference.")
            if parts[0] == rpt.LIVE:
                if parts[1] != "public" or parts[2] not in await rt.relations(data_pid):
                    raise Forbidden("That eventhouse table isn't in this workspace.")
        vals, truncated = await nr.filter_values_info(user, data_pid, table_clean, col_clean)
        return JSONResponse({"values": vals, "truncated": truncated})
    except ApiError as e:
        return _json_error(e)


@router.get("/api/v1/internal/native-reports")
async def internal_native_reports(request: Request):
    """H8: Metadata-only listing of native reports & charts for OpenMetadata lineage sync (authenticated by shared secret)."""
    import hmac
    import os
    want = os.environ.get("OPENMETADATA_SYNC_SECRET", "")
    got = request.headers.get("x-poldrix-sync", "")
    if not want or not got or not hmac.compare_digest(got, want):
        raise HTTPException(403, "Forbidden")
    nr._ensure_tables()
    from .. import db as _db
    reports = _db.q("select dashboard_id, project_id, title from native_reports order by dashboard_id")
    charts = _db.q("select id, dashboard_id, name, viz_type, table_ref from native_charts order by id")
    by_dash: dict[int, list[dict]] = {}
    for c in charts:
        by_dash.setdefault(int(c["dashboard_id"]), []).append({
            "id": int(c["id"]), "name": c["name"], "viz_type": c["viz_type"], "table_ref": c["table_ref"] or "",
        })
    return JSONResponse({
        "reports": [
            {"id": int(r["dashboard_id"]), "project_id": r["project_id"], "title": r["title"],
             "charts": by_dash.get(int(r["dashboard_id"]), [])}
            for r in reports
        ]
    })


@router.get("/w/{pid}/lh/{catalog}/visualize", response_class=HTMLResponse)
@router.post("/w/{pid}/lh/{catalog}/visualize", response_class=HTMLResponse)
async def visualize(request: Request, pid: str, catalog: str, schema: str, table: str,
                    user: User = Depends(current_user)):
    """Table -> native report chart builder (or Superset Explore when REPORTS_ENGINE=superset). Only the button (a POST)
    makes a report: a link somebody else wrote opens the one there is, or the table."""
    from urllib.parse import quote as q
    ws = await _workspace(user, pid)
    if nr.use_native():
        _, can_write = await nbstore.access(user, pid)
        if can_write:
            title = f"{schema}.{table}"
            have = next((r for r in rpt.linked(pid) if r["title"].lower() == title.lower() and nr.is_native(r["dashboard_id"])), None)
            if not have and request.method != "POST":
                return RedirectResponse(f"/w/{pid}/lh/{catalog}?schema={q(schema)}&table={q(table)}", status_code=303)
            dash_id = have["dashboard_id"] if have else nr.create_report(pid, title, user)
            return RedirectResponse(f"/w/{pid}/report/{dash_id}?chart={q(f'{catalog}.{schema}.{table}')}", status_code=303)
    try:
        async with rpt.Superset(user) as sc:
            ds = await sc.ensure_dataset(catalog, schema, table)
    except rpt.OAuth2Needed as e:
        return await page(request, "authorize.html", user, ws=ws, url=e.url, retry=str(request.url))
    rpt.remember_dataset(pid, ds, catalog, schema, table)
    src = rpt.go(f"/explore/?datasource_type=table&datasource_id={ds}")
    return await page(request, "report.html", user, ws=ws, title=f"{schema}.{table}", src=src,
                      open_url=src)
