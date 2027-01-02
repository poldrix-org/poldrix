"""What Studio's pages share: the templates (tpl) with their filters and globals, page(), toasts after a redirect, access checks (_workspace, _writer, _admin) and helpers more than one area uses."""
import json
import re
import time
import urllib.parse
from markupsafe import Markup, escape
from fastapi import HTTPException
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from .. import (
    aiconfig, dataroles, datagov, alerts, audit, auth, folders, finder, monitor as mon, mailer, marks, subs, tours, triggers,
    config, db, pipelinegrants, items as itm, lakefiles, nbstore, pipelines as pl, plainwhy, realtime as rt, results, schedules,
    services as svc, status as platform_status)
from ..auth import User
from ..services import ApiError, Forbidden


tpl = Jinja2Templates(directory="app/templates")
tpl.env.filters["schedule"] = schedules.describe
tpl.env.filters["run_word"] = lambda x: pl.word(x)


def _breakable(name) -> Markup:
    """A long dotted name (lakehouse.schema.table, pipeline_names) that may wrap at its dots and underscores."""
    text = str(escape("" if name is None else name))
    # (after each dot and underscore; a product view's version, __v1_3, stays in one piece)
    cut = re.sub(r"__v\d+_\d+\b|[._]", lambda m: m[0] + "<wbr>" if len(m[0]) == 1 else "<wbr>" + m[0], text)
    # (in one element: in a flex box, such as a list's name with its icon, each piece would be an item, with the gap between them)
    return Markup(f"<span>{cut}</span>" if cut != text else text)


tpl.env.filters["leading_int"] = lambda s: int(m[0]) if (m := re.match(r"\d+", str(s))) else 0          # ("3 lakehouses": 3)
tpl.env.filters["plain_why"] = plainwhy.plain                                                                 # (a failure Studio knows, in plain words)
tpl.env.filters["breakable"] = _breakable


def _first_sentence(text) -> str:
    """The first sentence of a description ("Invoiced sales, one row per line."); a full stop in a number or in "e.g." doesn't end it."""
    line = next((x.strip() for x in str(text or "").splitlines() if x.strip()), "")
    return re.split(r"(?<=[.!?])(?<!e\.g\.)(?<!i\.e\.)(?<!etc\.)\s+(?=[A-Z0-9\"'(])", line, maxsplit=1)[0]


tpl.env.filters["first_sentence"] = _first_sentence


def _initial(name: str) -> str:
    """An item's letter for its tile: of its name without the type prefix the naming convention gives it (app_, rpt_…) or
    a layer (gold_…), so app_executive_cockpit is E, not A."""
    from .. import bestpractice
    n = (name or "").strip()
    low = n.lower()
    for pre in sorted(set(bestpractice.PREFIXES.values()) | set(bestpractice.OLD_PREFIXES), key=len, reverse=True):
        if low.startswith(pre) and len(n) > len(pre):
            n, low = n[len(pre):], low[len(pre):]
            break
    for pre in bestpractice.LAYERS:
        if low.startswith(pre) and len(n) > len(pre):
            n = n[len(pre):]
            break
    return next((c.upper() for c in n if c.isalnum()), (name or "?")[:1].upper())


tpl.env.filters["initial"] = _initial
tpl.env.globals["is_item"] = lambda url: finder.is_item(url)
tpl.env.globals["item_key"] = lambda url: finder.key(url)
tpl.env.globals["ai_for"] = lambda user, feature="": aiconfig.describe(aiconfig.model_for(feature) if feature else aiconfig.default_model()) if aiconfig.allowed(user) else ""
tpl.env.globals["marks_for"] = marks.all_for
from .. import helplinks, tenant as _tenant
tpl.env.globals["external_links"] = helplinks.external
tpl.env.globals["tenant_on"] = _tenant.on
tpl.env.globals["mail_on"] = lambda: mailer.enabled()
tpl.env.globals["mark_of"] = marks.get
tpl.env.globals["gov_shown"] = datagov.shown
from .. import privatedata as _private                                # noqa: E402
tpl.env.filters["private_words"] = _private.in_words
tpl.env.globals["alert_actions"] = alerts.step_actions
tpl.env.globals["report_sub"] = subs.get
tpl.env.globals["alert_events"] = alerts.events
tpl.env.globals["mirror_status"] = pl.mirror_status
tpl.env.globals["now"] = time.time
tpl.env.globals["trigger_lines"] = pl.trigger_lines
tpl.env.globals["pl_schedules"] = pl.schedules_of
tpl.env.globals["schedule_on"] = schedules.is_on
tpl.env.tests["switched_on"] = schedules.is_on
tpl.env.globals["schedule_next"] = lambda e: next(iter(t.timestamp() for t in schedules.next_of(e, 1)), None)
tpl.env.globals["schedule_words"] = lambda e: schedules.describe_entry({**e, "on": True})
tpl.env.globals["trigger_error"] = triggers.error
tpl.env.filters["tourhtml"] = tours.safe_html
tpl.env.filters["tourcredit"] = tours.credit_text
tpl.env.globals["renamable"] = itm.RENAMABLE
tpl.env.globals["qs"] = lambda d, **kw: urllib.parse.urlencode({k: v for k, v in {**d, **kw}.items() if v})


def _dur(s) -> str:
    """Seconds as "45 s", "3 min 20 s", "2 h 5 min", "6 days 20 h" (days from 48 hours on)."""
    if s is None:
        return ""
    s = int(round(s))
    if s < 60:
        return f"{s} s"
    if s < 3600:
        return f"{s // 60} min" + (f" {s % 60} s" if s % 60 and s < 600 else "")
    if s < 48 * 3600:
        return f"{s // 3600} h" + (f" {s % 3600 // 60} min" if s % 3600 // 60 else "")
    return f"{s // 86400} days" + (f" {s % 86400 // 3600} h" if s % 86400 // 3600 else "")


def _rel(t) -> str:
    """A timestamp relative to now: "in 3 h", "12 min ago"."""
    if not t:
        return ""
    d = t - time.time()
    word = _dur(abs(d)).split(" ")
    word = " ".join(word[:2])                       # the biggest unit is enough here
    out = f"in {word}" if d > 0 else f"{word} ago"
    return out.replace(" ", "\u00a0")              # (one unit: never broken over two lines in a table cell)


tpl.env.filters["dur"] = _dur
tpl.env.filters["lasted"] = lambda s: " ".join(_dur(max(0, s)).split(" ")[:2])        # (how long something lasts: the biggest unit)
tpl.env.filters["rel"] = _rel


def _dur1(s):
    """Seconds as people say them, with a decimal when short."""
    s = float(s or 0)
    return f"{s * 1000:.0f} ms" if s < 1 else f"{s:.1f} s" if s < 60 else f"{s / 60:.1f} min" if s < 3600 else f"{s / 3600:.1f} h"


tpl.env.filters["dur1"] = _dur1
tpl.env.globals["folder_info"] = lambda pid, ref: (folders.tree(pid), folders.placement(pid).get(ref))
tpl.env.globals["folder_path"] = lambda pid, ref: folders.path(pid, folders.placement(pid).get(ref))
tpl.env.globals["deletable"] = itm.DELETABLE
tpl.env.globals["item_type_labels"] = {k: v[0] for k, v in {**itm.TYPES, **itm.LIST_TYPES}.items()}   # (an item's kind in words: its ⋯ menu)
# static files change with every deploy: a content hash in their URLs so browsers fetch the new copy
tpl.env.globals["static_v"] = __import__("hashlib").sha1(b"".join(
    f.read_bytes() for g in ("*", "excel-addin/*") for f in sorted(__import__("pathlib").Path("app/static").glob(g)) if f.is_file())).hexdigest()[:10]
def _json_object(text) -> dict:
    try:
        v = json.loads(text) if isinstance(text, str) else text
    except ValueError:
        return {}
    return v if isinstance(v, dict) else {}


tpl.env.globals["schedule_tz"] = schedules.TZ
tpl.env.globals["drill"] = config.DRILL
tpl.env.filters["ts"] = lambda t: __import__("datetime").datetime.fromtimestamp(     # (the platform's time zone, not the server's)
    float(t), __import__("zoneinfo").ZoneInfo(schedules.TZ)).strftime("%Y-%m-%d\u00a0%H:%M")   # (date and time stay on one line)
tpl.env.globals.update(number_formats=lambda: NUMBER_FORMATS, domain=config.DOMAIN, notebooks_url=config.NOTEBOOKS_URL, chart_types={"big_number_total": "Big number", "bar": "Bar (top N)", "line": "Line over time", "pie": "Pie", "table": "Table"},
                       superset_url=config.SUPERSET_URL, step_summary=pl.step_summary, step_line=pl.step_line, kind_labels=pl.KIND_LABELS,
                       pl_layout=pl.layout, pl_deps=pl.deps, pl_followers=pl.followers, pl_step_name=pl.step_name, pl_inner=pl.inner_steps, pl_cases=pl.cases_of,
                       json_keys=lambda t: list(_json_object(t)), json_items=lambda t: list(_json_object(t).items()))


FLASH = "__Host-poldrix_flash"      # (__Host-: see auth.COOKIE)


def flash_redirect(url: str, text: str, kind: str = "ok") -> RedirectResponse:
    """Redirect and show `text` once as a toast on the next page (a short-lived cookie, so the
    message doesn't stick to the URL and come back on reload)."""
    if kind == "error":
        audit.failed(text)
    r = RedirectResponse(url, status_code=303)
    r.set_cookie(FLASH, urllib.parse.quote(json.dumps({"text": text[:400], "kind": kind})), max_age=60,
                 path="/", secure=True, httponly=False, samesite="lax")
    return r


WS_TAB = re.compile(r"^/w/([0-9a-f-]{36})(?:/(quality|history|storage|report-usage|settings|git|audit|insights|recycle|best-practices)(?:/.*)?)?/?$")


async def later(request, user, ws, heading: str):
    """A page that takes a second or more opens at once with its heading, and asks for itself when it's there (later.html). None:
    this request wants the whole page (anything but a browser opening it, or ?whole=1, where an error shows as a page)."""
    if request.headers.get("sec-fetch-dest") != "document" or request.query_params.get("whole"):
        return None
    query = request.url.query
    return await page(request, "later.html", user, ws=ws, heading=heading, url=request.url.path + ("?" + query if query else ""),
                      again=request.url.path + "?" + (query + "&" if query else "") + "whole=1")


async def page(request, template, user, **ctx):
    try:
        nav = await svc.my_workspaces(user) if user else []
    except Exception:
        nav = []
    if user and "gov_todo" not in ctx:
        try:
            ctx["gov_todo"] = datagov.todo_count(user)
        except Exception:                                    # noqa: BLE001
            ctx["gov_todo"] = 0
    if user and "products_todo" not in ctx:
        try:
            from .. import products, productsubs
            from .. import productwarranty
            ctx["products_todo"] = len(products.to_review(user)) + len(productsubs.to_decide(user)) + len(productwarranty.to_do(user))
        except Exception:                                    # noqa: BLE001
            ctx["products_todo"] = 0
    if user and "monitor_failures" not in ctx:
        try:
            ctx["monitor_failures"] = await mon.unseen_failures(user, {w["project-id"]: w["project-name"] for w in nav})
        except Exception:
            ctx["monitor_failures"] = 0
    quota = svc.workspace_quota(user) if user else 0
    left = None if quota is None or not user else max(0, quota - svc.workspaces_created(user))
    prefs = (db.q("select theme, status_bar from prefs where sub=?", user.sub) if user else []) or [{"theme": "", "status_bar": 0}]
    theme = prefs[0]["theme"]
    if user:
        ctx.setdefault("help_menu", helplinks.menu(user.kind))
        ctx.setdefault("status_bar", bool(prefs[0]["status_bar"]) and user.kind == "admin")
    if user:
        svc.prewarm_soon(user.username)      # notebooks open at once for people who use them
    if user and request.method == "GET" and finder.is_item(request.url.path) and "ws" in ctx:
        finder.opened(user.sub, request.url.path)
        ctx["starred"] = finder.key(request.url.path) in finder.starred_urls(user.sub)
    elif user and request.method == "GET" and "ws" in ctx and request.url.path == f"/w/{ctx['ws']['project-id']}":
        ctx["starred"], ctx["star_pin"] = ctx["ws"]["project-id"] in finder.pinned(user.sub), ctx["ws"]["project-id"]   # the workspace's star: pinned in the menu
    tab = WS_TAB.match(request.url.path)
    if user and tab and "ws" in ctx:
        ctx["ws_tab"] = {None: "items", "storage": "usage", "report-usage": "usage", "git": "history", "audit": "settings", "insights": "usage", "recycle": "items", "best-practices": "settings"}.get(tab[2], tab[2])
        ctx["ws_part"] = tab[2] or ""
        try:
            ctx["ws_write"] = (await nbstore.access(user, tab[1]))[1]
        except Exception:                                    # noqa: BLE001
            ctx["ws_write"] = False
        try:                                                 # (query insights, beside Storage: for who may see everybody's queries)
            ctx["ws_admin"] = ctx["ws_tab"] == "usage" and "read_grants" in await svc.allowed(user, tab[1])
        except Exception:                                    # noqa: BLE001
            ctx["ws_admin"] = False
    ctx.setdefault("tour_run", tours.active_run(user.sub) if user else None)
    flash = None
    if request.cookies.get(FLASH):
        try:
            flash = json.loads(urllib.parse.unquote(request.cookies[FLASH]))
        except ValueError:
            flash = None
    pins = finder.pinned(user.sub) if user else set()
    ctx.setdefault("pinned_ws", sorted((w for w in (nav or []) if w["project-id"] in pins), key=lambda w: w["project-name"].lower()))
    resp = tpl.TemplateResponse(request, template, {"user": user, "nav_workspaces": nav, "theme": theme,
                                                    "can_create": left is None or left > 0, "flash": flash,
                                                    "quota_left": left, "account_kind": user.kind if user else "", **ctx})
    if request.cookies.get(FLASH):
        resp.delete_cookie(FLASH, path="/", secure=True, samesite="lax")
    return resp


async def _workspace(user, pid):
    ws = next((w for w in await svc.workspaces(user) if w["project-id"] == pid), None)
    if not ws or not await svc.in_workspace(user, pid):          # (seen through a shared table only: not opened)
        raise Forbidden("Workspace not found, or you don't have access to it.")
    return ws


FOLDER_COOKIE = "__Host-poldrix_folder"     # the folder last open in a workspace: new items are filed there


def _file_new(request, pid: str, ref: str):
    """A new item goes into the folder its workspace was last browsed in (Fabric: New item inside a folder)."""
    w, _, f = (request.cookies.get(FOLDER_COOKIE) or "").partition(":")
    if w == pid and f.isdigit() and int(f):
        try:
            folders.place(pid, ref, int(f))
        except ApiError:
            pass                                       # the folder is gone: top level


async def _endpoints(user, pid):
    return [lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint")]


def _alert_step(form, pid: str = "") -> dict:
    """An alert's step from its form."""
    f = lambda k: str(form.get(k) or "").strip()                           # noqa: E731
    acts = []
    if f("email"):
        acts.append({"kind": "email", "to": f("email")})
    if f("pipeline"):
        acts.append({"kind": "pipeline", "pipeline": f("pipeline"), "parameters": alerts.parameters(f("pipeline_params"), pid)})
    if f("notebook"):
        acts.append({"kind": "notebook", "notebook": f("notebook"), "parameters": alerts.parameters(f("notebook_params"), pid)})
    step = {"kind": "alert", "lakehouse": f("lakehouse"), "sql": f("sql").rstrip(";"), "source_url": f("webhook"), "mode": f("mode")}
    if acts:
        step["actions"] = json.dumps(alerts.clean(acts, pid))
    return {k: v for k, v in step.items() if v}


async def _granted_to(pid: str) -> list[dict]:
    """Other workspaces' pipelines this one may start (pipelinegrants.py)."""
    await datagov.workspace_names()
    return pipelinegrants.granted_to(pid)


def _action_pipeline(a: dict):
    """What an alert's form shows as its pipeline: an id, or "<workspace id>/<pipeline id>" for another workspace's."""
    return f"{a['workspace']}/{a.get('pipeline')}" if a.get("workspace") else a.get("pipeline")


async def _alert_ctx(user, pid, own: int = 0) -> dict:
    return {"endpoints": await _endpoints(user, pid), "mail": mailer.enabled(),
            "pipelines": [p for p in pl.list_for(pid) if not pl.is_alert(p) and p["id"] != own]
                         + [{"id": g["ref"], "name": f"{g['pipeline']} ({g['workspace']})"} for g in await _granted_to(pid)],
            "notebooks": [f["name"] for f in await nbstore.list_files(pid) if f["name"].endswith(".ipynb")]}


def _job_part(request, j):
    end = j["finished"] or time.time()
    return _part(request, "_job.html", j=j, elapsed=int(end - j["started"]))
def _admin(user: User):
    if user.kind != "admin":
        raise Forbidden("Platform admins only.")
    auth.require_recent_auth(user, 86400)     # step-up: password + 2FA within the last 24 hours (docs/onboarding.md)

tpl.env.filters["bytes"] = platform_status.fmt_bytes
tpl.env.globals["spark"] = platform_status.spark


def _part(request, name, user: User | None = None, **ctx):
    return tpl.TemplateResponse(request, name, {"domain": config.DOMAIN, "account_kind": user.kind if user else "", **ctx})


async def _asked(request) -> dict:
    try:
        b = await request.json()
    except ValueError:
        b = None
    if not isinstance(b, dict):
        raise HTTPException(400, "JSON, please.")
    return b


def _json_error(e: ApiError):
    audit.failed(str(e))
    return JSONResponse({"error": str(e)}, status_code=403 if isinstance(e, Forbidden) else 400)


def _download(pid: str, target: str, sql: str) -> dict | None:
    from .. import tenant
    return {"url": f"/w/{pid}/sql-download", "target": target, "sql": sql} if results.reads(sql) and tenant.on("downloads") else None


async def _sql_target(user, pid: str, target: str):
    """A SQL editor's target the person may use: this workspace's lakehouse or eventhouse."""
    await _workspace(user, pid)
    if target != "eventhouse" and (not target.startswith(("lakehouse:", "files:")) or lakefiles.project_of(target.split(":", 1)[1]) != pid):
        raise ApiError("Not a lakehouse of this workspace.")
    if target.startswith("files:") and (scope := await dataroles.files_scope(user, pid, target.split(":", 1)[1])) is not None and "Files/" not in scope:
        raise Forbidden("SQL on Files reads all of a lakehouse's Files: readers need a data access role with all of Files.")
async def _writer(user, pid):
    ws = await _workspace(user, pid)
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    return ws


CHART_TYPES = {"big_number_total": "Big number", "bar": "Bar (top N)", "line": "Line over time",
               "pie": "Pie", "table": "Table"}


# Number formats: Superset's d3-format strings, plus currency (Superset's currency_format)
NUMBER_FORMATS = {"SMART_NUMBER": "Automatic (1.23M)", ",d": "1,234", ",.1f": "1,234.5", ",.2f": "1,234.57",
                  ".3s": "1.23k / 4.56M", ".1%": "12.3 % (from 0.123)", "EUR": "€ 1,234.57", "USD": "$ 1,234.57",
                  "custom": "Custom…"}
_D3 = re.compile(r"^(.?[<>=^])?[-+( ]?[$#]?0?\d{0,3},?(\.\d{1,2})?~?[eEfgGrsx%pbodcXn]?$")


def number_format(fmt: str, custom: str = "") -> tuple[str, dict | None]:
    """(d3 format, currency_format or None) from the form's choice."""
    if fmt in ("EUR", "USD"):
        return ",.2f", {"symbol": fmt, "symbolPosition": "prefix"}
    if fmt == "custom":
        fmt = custom.strip()
        if not fmt or not _D3.match(fmt):
            raise ApiError(f"{fmt!r} isn't a number format. Examples: ,.0f (1,235) · .2s (1.2M) · .0% (12 %) · +,.2f (+1,234.57).")
    elif fmt not in NUMBER_FORMATS:
        fmt = "SMART_NUMBER"
    return fmt, None


def with_format(viz_type: str, params: dict, label: str, fmt: str, currency: dict | None) -> dict:
    """Put the number format where each Superset chart type reads it."""
    if fmt == "SMART_NUMBER" and not currency:
        return params
    if viz_type == "table":
        cc = {"d3NumberFormat": fmt, **({"currencyFormat": currency} if currency else {})}
        return {**params, "column_config": {label: cc}}
    key = "number_format" if viz_type == "pie" else "y_axis_format"
    return {**params, key: fmt, **({"currency_format": currency} if currency else {})}


def chart_params(viz: str, dim: str, agg: str, measure: str, label: str, limit: int, grain: str, dim2: str = ""):
    """(viz_type, params) for the Add chart form: the shapes MCP's add_chart documents."""
    if viz in ("markdown", "note"):
        return "markdown", {"markdown": dim or ""}
    if measure.startswith("measure:"):                   # a semantic model's: the dataset's saved metric
        metric = measure[8:]
        label = metric
    elif agg == "COUNT" and not measure:
        metric = {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": label}
    else:
        if not measure:
            raise ApiError("Pick a column to aggregate.")
        metric = {"expressionType": "SIMPLE", "column": {"column_name": measure}, "aggregate": agg, "label": label}
    if viz != "big_number_total" and not dim:
        raise ApiError("Pick the column to group by.")
    dim2 = "" if dim2 == dim or viz in ("big_number_total", "pie") else dim2
    series = {"groupby": [dim2]} if dim2 else {}
    if viz == "big_number_total":
        return viz, {"metric": metric}
    if viz == "bar":
        sort = {} if dim2 else {"x_axis_sort": label, "x_axis_sort_asc": False}
        return "echarts_timeseries_bar", {"x_axis": dim, "metrics": [metric], "row_limit": limit,
                                          "order_desc": True, **sort, **series}
    if viz == "line":
        return "echarts_timeseries_line", {"x_axis": dim, "time_grain_sqla": grain or "P1D", "metrics": [metric],
                                           **series}
    if viz == "area":
        return "echarts_area", {"x_axis": dim, "time_grain_sqla": grain or "P1D", "metrics": [metric],
                                **series}
    if viz == "scatter":
        return "echarts_timeseries_scatter", {"x_axis": dim, "metrics": [metric], "row_limit": limit, **series}
    if viz == "heatmap_v2":
        if not dim2:
            raise ApiError("Heatmap needs both an X column and a Y column.")
        return "heatmap_v2", {"all_columns_x": dim, "all_columns_y": dim2, "metric": metric, "row_limit": max(limit, 500)}
    if viz == "pie":
        return "pie", {"groupby": [dim], "metric": metric, "row_limit": limit}
    if viz == "table":
        return "table", {"query_mode": "aggregate", "groupby": [dim] + ([dim2] if dim2 else []), "metrics": [metric], "order_desc": True,
                         "row_limit": limit}
    raise ApiError("unknown chart type")


async def _streams(pid) -> list[str]:
    try:
        return [t["short"] for t in await rt.topics(pid)] if rt.info(pid) else []
    except Exception:                        # the broker is down: no stream triggers to pick, the rest works
        return []
