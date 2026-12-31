"""Studio's own ASGI middleware: cross-site requests and framing (Guard), a lakehouse in its own workspace's URLs (LakehouseScope), apps' own addresses (AppHosts)."""
import re
import urllib.parse
from .. import apps, config, lakefiles, listcache
from ..services import ApiError


class Guard:
    """Cross-site request forgery + framing. A state-changing request that rides the session
    cookie must come from Studio's own pages: a browser sends Origin (or at least Referer) on
    such requests, and a forged one carries the other site's. Bearer-token API calls are not
    cookie-authenticated and pass. Every response may only be framed by Studio itself."""
    SAFE = {"GET", "HEAD", "OPTIONS"}
    # sent as a change, but no list a page keeps (listcache.py) changes with it: what every page asks as it opens, the engine's and
    # runs' reports, questions with a body. (What an assistant changes at /mcp goes through services, which says so.)
    QUIET = re.compile(r"/(mcp|recent/gone$|data-line$|find/star$|me/|account/theme$|mlflow/|git/[^/]+/git-upload-pack$|tours/run/[^/]+/(check|panel|step)$|"
                       r"api/v1/(internal|openlineage|trino-events|events|pipelines/runs|ai)\b|w/[^/]+/(sql-(ai|download|explain|format|profile|refine|stop)$|"
                       r"report/[^/]+/charts/([^/]+/data|preview)$|"
                       r"qs/(ask|check|counts|from-sql|preview)$|nb/[^/]+/(ai|complete)$|(agents|models)/[^/]+/ask$|storage/count$))")

    def __init__(self, app):
        self.app = app
        self.origin = config.PUBLIC_URL.encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        h = dict(scope["headers"])
        if scope["method"] not in self.SAFE and not h.get(b"authorization", b"").lower().startswith(b"bearer "):
            origin, referer = h.get(b"origin"), h.get(b"referer")
            if (origin and origin != self.origin) or (not origin and referer
                                                       and not referer.startswith(self.origin + b"/")):
                body = b"Cross-site request refused."
                await send({"type": "http.response.start", "status": 403,
                            "headers": [(b"content-type", b"text/plain"), (b"content-length", str(len(body)).encode())]})
                await send({"type": "http.response.body", "body": body})
                return

        async def send_with_headers(message):
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                names = {k.lower() for k, _ in headers}
                if b"content-security-policy" not in names:
                    headers.append((b"content-security-policy", b"frame-ancestors 'self'"))
                headers += [(b"x-content-type-options", b"nosniff"),
                            (b"referrer-policy", b"strict-origin-when-cross-origin")]
                message = {**message, "headers": headers}
            await send(message)
        if scope["method"] in self.SAFE or self.QUIET.match(scope["path"]):
            return await self.app(scope, receive, send_with_headers)
        try:
            return await self.app(scope, receive, send_with_headers)
        finally:
            listcache.forget()


class LakehouseScope:
    """Every /w/<workspace>/lh/<lakehouse>/... URL: the lakehouse must belong to that workspace.
    Routes check the person's access to the *workspace*; lakehouse names are global, so without
    this a member of any workspace could point a route at another workspace's lakehouse."""
    PATH = re.compile(r"^/w/([0-9a-f-]{36})/lh/([^/]+)(/|$)")

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            m = self.PATH.match(scope.get("path", ""))
            if m:
                try:
                    lakefiles.lakehouse_key(m[1], urllib.parse.unquote(m[2]))
                except ApiError:
                    body = b"No such lakehouse in this workspace."
                    await send({"type": "http.response.start", "status": 404,
                                "headers": [(b"content-type", b"text/plain"), (b"content-length", str(len(body)).encode())]})
                    await send({"type": "http.response.body", "body": body})
                    return
        return await self.app(scope, receive, send)


class AppHosts:
    """An app's own address (app-<id>-<workspace>.<host>): only that app (apps.serve), none of Studio's routes or cookies.
    Outermost, so Studio's checks for its own address don't apply there."""
    def __init__(self, inner):
        self.inner = inner

    async def __call__(self, scope, receive, send):
        if scope["type"] in ("http", "websocket"):
            host = dict(scope.get("headers") or []).get(b"host", b"").decode("latin-1")
            if host.lower().startswith("app-"):
                x = apps.app_of_host(host)
                if x is None:
                    if scope["type"] == "websocket":
                        await receive()
                        return await send({"type": "websocket.close", "code": 4404})
                    return await apps._plain(send, 404, "No such app.")
                return await apps.serve(scope, receive, send, x)
        return await self.inner(scope, receive, send)
