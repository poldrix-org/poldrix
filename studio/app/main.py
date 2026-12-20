"""Poldrix Studio: the FastAPI app. Its pages' routes are in app/web/ (one module per area), the API's in api.py, rest.py
and livy.py; here: the app, its middleware, the error pages and the routers in their order."""
import importlib
import json
import logging
import urllib.parse
from html import escape

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from . import api, audit, auth, config, gitserve, limits, mcp_server, ml, nbstore, pipelines as pl, services as svc  # noqa: F401
from .auth import LoginRequired
from .services import ApiError, Forbidden
from .web.common import page
from .web.startup import lifespan

# Studio's own warnings (loggers "studio.*") into the container's log: without a handler they went nowhere
_h = logging.StreamHandler()
_h.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
logging.getLogger("studio").addHandler(_h)
logging.getLogger("studio").setLevel(logging.INFO if __import__("os").environ.get("STUDIO_LOG_INFO") else logging.WARNING)
logging.getLogger("studio").propagate = False

app = FastAPI(title="Poldrix Studio", lifespan=lifespan, docs_url=None, redoc_url=None)
class _Static(StaticFiles):
    """Static files; those asked for with ?v=<version> (every link Studio writes) are kept by browsers for a year: a new
    version is a new address."""
    async def get_response(self, path, scope):
        r = await super().get_response(path, scope)
        if r.status_code == 200 and b"v=" in (scope.get("query_string") or b""):
            r.headers["Cache-Control"] = "public, max-age=31536000, immutable"
        return r


app.mount("/static", _Static(directory="app/static"), name="static")
app.include_router(api.router)
from . import rest  # noqa: E402
app.include_router(rest.router)
from . import odata  # noqa: E402
app.include_router(odata.router)
from . import addin  # noqa: E402
app.include_router(addin.router)
from .directory import scim  # noqa: E402
app.include_router(scim.router)                      # (SCIM 2.0 for a directory that pushes: docs/directory.md)
from . import livy  # noqa: E402
app.include_router(livy.router)
app.include_router(gitserve.router)
app.include_router(ml.router)
from . import trinotoken  # noqa: E402
app.include_router(trinotoken.router)               # (Trino's Lakekeeper token, cached: trinotoken.py)
app.add_middleware(mcp_server.Dispatch)
from .web.middleware import AppHosts, Guard, LakehouseScope  # noqa: E402
app.add_middleware(LakehouseScope)
app.add_middleware(Guard)
app.add_middleware(limits.BodyLimit)
app.add_middleware(audit.Middleware)
app.add_middleware(AppHosts)               # (outermost: an app's own address never reaches Studio's checks)


@app.exception_handler(LoginRequired)
async def _login(request: Request, _):
    if request.headers.get("hx-request"):
        return HTMLResponse("", headers={"HX-Redirect": "/login"})
    return RedirectResponse(f"/login?next={request.url.path}")


@app.exception_handler(auth.SecondFactorRequired)
async def _second_factor(request: Request, _):
    """No second factor yet: the page to choose one (an API call gets the reason instead of a page)."""
    if request.url.path.startswith(("/api/", "/mcp")):
        return JSONResponse({"error": f"Set up a second factor first: {config.PUBLIC_URL}/second-factor"}, status_code=403)
    if request.headers.get("hx-request"):
        return HTMLResponse("", headers={"HX-Redirect": "/second-factor"})
    return RedirectResponse("/second-factor", status_code=303)


@app.exception_handler(auth.SecondFactorUnknown)
async def _second_factor_unknown(request: Request, _):
    """Keycloak couldn't say whether the person has a second factor, and they never showed one here: try again shortly."""
    msg = "Studio couldn't check your second factor just now (the sign-in service didn't answer). Try again in a minute."
    if request.url.path.startswith(("/api/", "/mcp")):
        return JSONResponse({"error": msg}, status_code=503, headers={"Retry-After": "60"})
    return HTMLResponse(f"<!doctype html><title>Try again</title><p>{msg}</p><p><a href=\"{escape(auth._local(request.url.path), quote=True)}\">Try again</a>"
                        " · <form method=\"post\" action=\"/logout\" style=\"display:inline\"><button type=\"submit\">Sign out</button></form></p>", status_code=503, headers={"Retry-After": "60"})


@app.exception_handler(auth.StepUpRequired)
async def _step_up(request: Request, e: auth.StepUpRequired):
    audit.failed("asked to sign in again first")
    back = request.url.path if request.method == "GET" else (request.headers.get("referer") or "/")
    back = auth._local(urllib.parse.urlparse(back).path or "/")
    url = f"/login?{urllib.parse.urlencode({'next': back, 'max_age': e.max_age})}"
    if request.headers.get("hx-request"):
        return HTMLResponse("", headers={"HX-Redirect": url})
    return RedirectResponse(url, status_code=303)


@app.exception_handler(ApiError)
async def _api_error(request: Request, e: ApiError):
    audit.failed(str(e))
    if request.headers.get("hx-request"):     # a toast; whatever the request would have replaced stays
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>', headers={
            "HX-Reswap": "none", "HX-Trigger": json.dumps({"toast": {"text": str(e), "kind": "error"}})})
    try:
        user = await auth.current_user(request)
    except Exception:
        user = None
    refused = isinstance(e, Forbidden)                  # (a missing role or right: 403, said as such)
    resp = await page(request, "error.html", user, error=str(e), refused=refused)
    resp.status_code = 403 if refused else 400
    return resp


# Studio's pages, by area (app/web/): each area's router, in the order their routes were written in, which is the order
# FastAPI tries them in (tests/unit/fixtures/routes.json)
AREAS = ("signin", "workspaces", "sqldatabases", "alerts", "sources", "sparkjobs", "ml", "settings", "account", "admin",
         "observatory", "platform", "admin_ai", "status", "monitor", "members", "recycle", "lakehouse", "history", "git",
         "deployments", "semantic", "streamrules", "scorecards", "apps", "functions", "agents", "governance", "products",
         "tables", "lhfiles", "queries", "querystudio", "reports", "dataflows", "report_page", "pipelines", "realtime",
         "notebooks")
for _area in AREAS:
    app.include_router(importlib.import_module(f".web.{_area}", __package__).router)

# reached as main.X (by the tests, too)
from .web.common import (  # noqa: E402,F401
    FOLDER_COOKIE, _action_pipeline, _admin, _alert_ctx, _alert_step, _asked, _download, _endpoints, _file_new, _granted_to,
    _job_part, _json_error, _part, _sql_target, _streams, _workspace, _writer, chart_params, flash_redirect, number_format,
    tpl, with_format)
from .web.dataflows import _df_describe, _df_step  # noqa: E402,F401
from .web.governance import _all_workspaces  # noqa: E402,F401
from .web.notebooks import _file_snippet, _nb_lakehouses, _nb_sources, _parameter_value, _table_snippets, notebook_parameters  # noqa: E402,F401
from .web.pipelines import STEP_KEYS  # noqa: E402,F401
from .web.realtime import _transform_combine, _transform_spec  # noqa: E402,F401
from .web.sparkjobs import _spark_form_values  # noqa: E402,F401
