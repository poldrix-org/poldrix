"""Jupyter server extension: GET <base>/poldrix/session for Studio's notebook shell (through
poldrix-embed.js, same origin, the person's own login). Read-only numbers about this server:

    {"mem_used", "mem_limit", "oom_kills", "cull_idle_timeout",
     "kernels": [{"id", "rss", "spark", "shared", "state", "last_activity"}],
     "shared": {"running", "lakehouse", "heap", "rss", "kernels", "spark_ui", …}}

mem_used: the container's memory in use (cgroup, without reclaimable file cache); a kernel's rss
includes its children (a Spark driver is a JVM child of the kernel); spark: one is running; shared: the kernel
uses the Spark session the person's notebooks share (poldrix_shared_spark, its own JVM, counted in "shared")."""
import json

import psutil
from jupyter_server.base.handlers import APIHandler, JupyterHandler
from jupyter_server.utils import url_path_join
from tornado import web

CGROUP = "/sys/fs/cgroup"


def _read(name: str) -> str:
    try:
        with open(f"{CGROUP}/{name}") as f:
            return f.read().strip()
    except OSError:
        return ""


def memory() -> tuple[int | None, int | None]:
    cur, top = _read("memory.current"), _read("memory.max")
    stat = dict(line.split() for line in _read("memory.stat").splitlines() if line.count(" ") == 1)
    used = int(cur) - int(stat.get("inactive_file", 0)) if cur.isdigit() else None
    return used, (int(top) if top.isdigit() else None)


def oom_kills() -> int:
    """How often a program here was stopped because the container was out of memory."""
    events = dict(line.split() for line in _read("memory.events").splitlines() if line.count(" ") == 1)
    return int(events.get("oom_kill", 0))


UI_PORTS = range(4040, 4100)


def _ui_port(proc) -> int | None:
    """The Spark UI port the driver JVM listens on (4040-4099, loopback or any)."""
    try:
        for c in proc.net_connections(kind="tcp"):
            if c.status == psutil.CONN_LISTEN and c.laddr and c.laddr.port in UI_PORTS:
                return c.laddr.port
    except (psutil.Error, AttributeError):
        pass
    return None


def _tree(pid: int) -> tuple[int, bool, int | None]:
    rss, spark, ui = 0, False, None
    try:
        root = psutil.Process(pid)
        for p in [root, *root.children(recursive=True)]:
            try:
                rss += p.memory_info().rss
                if p.name() == "java" and any("SparkSubmit" in a for a in p.cmdline()):
                    spark = True
                    ui = ui or _ui_port(p)
            except psutil.Error:
                continue
    except psutil.Error:
        pass
    return rss, spark, ui


class SessionHandler(APIHandler):
    @web.authenticated
    def get(self):
        km = self.kernel_manager
        kernels = []
        try:
            import poldrix_shared_spark
            shared = poldrix_shared_spark.status()
            on_shared = set(poldrix_shared_spark.clients()) if shared.get("running") else set()
        except Exception:                  # noqa: BLE001 — the chip still shows the rest
            shared, on_shared = {"running": False}, set()
        for kid in km.list_kernel_ids():
            k = km.get_kernel(kid)
            proc = getattr(getattr(k, "provisioner", None), "process", None)
            rss, spark, ui = _tree(proc.pid) if getattr(proc, "pid", None) else (0, False, None)
            la = getattr(k, "last_activity", None)
            kernels.append({"id": kid, "rss": rss, "spark": spark, "spark_ui": ui, "state": getattr(k, "execution_state", ""),
                            "shared": getattr(proc, "pid", None) in on_shared,
                            "last_activity": la.isoformat() if la else None})
        used, limit = memory()
        self.set_header("Cache-Control", "no-store")
        self.finish(json.dumps({"mem_used": used, "mem_limit": limit, "oom_kills": oom_kills(), "kernels": kernels, "shared": shared,
                                "cull_idle_timeout": getattr(km, "cull_idle_timeout", 0)}))


class SparkUIHandler(JupyterHandler):
    """GET <base>/poldrix/sparkui/<port>/<path>: a kernel's Spark UI (its driver runs in this
    container, on 127.0.0.1:<port>, with spark.ui.proxyBase set to this path so its links come
    back here). Your own login, GET only (the UI's kill links are off), ports 4040-4099 only."""

    @web.authenticated
    async def get(self, port: str, path: str = ""):
        from tornado.httpclient import AsyncHTTPClient, HTTPClientError
        # (the server's authorizer: everyone on a person's own server; on a workspace's co-editing server only its writers,
        #  as the UI's Environment tab shows the session's settings)
        if not self.authorizer.is_authorized(self, self.current_user, "read", "sparkui"):
            raise web.HTTPError(403, "The Spark UI is for those who may run code here.")
        p = int(port)
        if p not in UI_PORTS:
            raise web.HTTPError(404)
        url = f"http://127.0.0.1:{p}/{path}"
        if self.request.query:
            url += "?" + self.request.query
        try:
            r = await AsyncHTTPClient().fetch(url, follow_redirects=False, raise_error=False, request_timeout=30)
        except (OSError, HTTPClientError):
            raise web.HTTPError(502, "The Spark UI isn't running (the kernel's Spark session stopped).")
        if r.code == 599:
            raise web.HTTPError(502, "The Spark UI isn't running (the kernel's Spark session stopped).")
        self.set_status(r.code)
        base = url_path_join(self.base_url, f"poldrix/sparkui/{p}")
        for k in ("Content-Type", "Cache-Control"):
            if r.headers.get(k):
                self.set_header(k, r.headers[k])
        loc = r.headers.get("Location")
        if loc:            # Spark redirects to http://127.0.0.1:<port>/…, or to its proxyBase path
            for host in (f"http://127.0.0.1:{p}", f"http://localhost:{p}"):
                if loc.startswith(host):
                    path_ = loc[len(host):] or "/"
                    loc = path_ if path_.startswith(base) else base + path_
                    break
            self.set_header("Location", loc)
        self.finish(r.body or b"")

    @property
    def content_security_policy(self):    # the UI's own inline scripts and styles, nothing from elsewhere
        return "frame-ancestors 'self'; default-src 'self' 'unsafe-inline' data:"


def _jupyter_server_extension_points():
    return [{"module": "poldrix_session"}]


def _quiet_git():
    """jupyterlab-git asks every folder the file browser shows whether it's in a repository
    (git rev-parse). Workspace folders (shared/…) aren't on disk (poldrix_contents.py), so git
    can't even start there and the extension logs 500s in the browser console: answer "not a
    repository" for a folder that doesn't exist, as git does for an ordinary folder."""
    import functools
    import os
    try:
        from jupyterlab_git_core.git import Git
    except ImportError:
        return
    for name in ("show_top_level", "show_prefix"):
        orig = getattr(Git, name, None)
        if orig is None or getattr(orig, "_poldrix", False):
            continue

        @functools.wraps(orig)
        async def wrapped(self, path, *a, __orig=orig, **k):
            if not os.path.isdir(path):
                return {"code": 0, "path": None}
            return await __orig(self, path, *a, **k)
        wrapped._poldrix = True
        setattr(Git, name, wrapped)


def _load_jupyter_server_extension(app):
    _quiet_git()
    app.web_app.add_handlers(".*$", [
        (url_path_join(app.base_url, "poldrix/session"), SessionHandler),
        (url_path_join(app.base_url, r"poldrix/sparkui/(\d+)/?(.*)"), SparkUIHandler),
    ])
