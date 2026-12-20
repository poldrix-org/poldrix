"""Livy API (Fabric: Livy endpoint): Spark batch jobs and interactive sessions over REST, in Apache Livy's JSON shapes,
so Livy clients (curl, sparkmagic, Airflow's LivyOperator, livy-python) work against a workspace.

    /api/livy/w/<workspace>/batches                         POST submit · GET list
    /api/livy/w/<workspace>/batches/<id>                    GET · DELETE (cancel; it goes from the list)
    /api/livy/w/<workspace>/batches/<id>/state | /log       GET
    /api/livy/w/<workspace>/sessions                        POST start · GET list (your own)
    /api/livy/w/<workspace>/sessions/<id>                   GET · DELETE (stops its kernel)
    /api/livy/w/<workspace>/sessions/<id>/state | /log      GET
    /api/livy/w/<workspace>/sessions/<id>/statements        POST run code · GET list
    /api/livy/w/<workspace>/sessions/<id>/statements/<n>    GET (state, output)
    /api/livy/w/<workspace>/sessions/<id>/statements/<n>/cancel   POST
    (each also under /api/livy/w/<workspace>/lakehouses/<lakehouse>/…: that lakehouse instead of the body's or the only one)

Authorization: Bearer <personal access token> (Studio > Access tokens) or a Keycloak access token, as for /api/rest: the
caller's own workspace roles. Viewers may read the workspace's batches; submitting, cancelling and sessions need a
contributor (or admin). A session is its owner's alone.

A batch is a run of the workspace's Spark job definition "Livy: <file>" (made on first use, in the folder "Livy"): `file` (a .py file of the
workspace), `args`, `conf` (Spark settings, checked as a Spark job definition's) and the lakehouse; it runs as the workspace
identity like every pipeline run and shows in Monitor. Its id is Livy's (a number); appId is the run's id.

A session is a kernel in the caller's own notebook server (started if it isn't running), as the caller: kind pyspark
(the default: `spark` and `lh` on the lakehouse, `sc` too), python (no Spark) or sql (each statement Spark SQL). Statements
run in order; their output is Livy's (text/plain, application/json for SQL; ename/evalue/traceback on errors). An idle
session ends with its kernel (the notebook server's idle-kernel timeout).
"""
import asyncio
import json
import logging
import re
import time
import urllib.parse
import uuid

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from . import audit, config, db, nbstore
from .services import ApiError

router = APIRouter()
log = logging.getLogger("studio.livy")

SCHEMA = """
create table if not exists livy_batches (
  id integer primary key autoincrement, project_id text, pipeline_id integer, run_id text, name text, file text,
  lakehouse text, args text, conf text, sub text, username text, created_at real, deleted integer default 0);
create table if not exists livy_sessions (
  id integer primary key autoincrement, project_id text, sub text, username text, name text, kind text, lakehouse text,
  conf text, kernel_id text, state text, log text, created_at real, last_used real, deleted integer default 0);
create table if not exists livy_statements (
  session_id integer, id integer, code text, kind text, state text, output text, started real, completed real,
  primary key (session_id, id));
"""
MAX_SESSIONS = 2                 # live sessions a person may have at once (each a kernel in their 2 GB notebook server)
MAX_CODE = 1_000_000             # a statement's code, characters
MAX_OUTPUT = 1_000_000           # a statement's text output, characters (the rest cut)
MAX_JSON = 16 * 2**20            # a statement's JSON result (SQL), bytes as sent: a larger one isn't kept
SERVER_WAIT = 240                # seconds for a notebook server to start
KINDS = {"pyspark": "python3", "python": "poldrix-python", "sql": "python3"}
LIVE = ("not_started", "starting", "idle", "busy")
FILE_RE = re.compile(r"^[^/\\\x00]{1,200}\.py$")
# Livy fields we take, ignore (one machine: no executors, queues), or refuse
IGNORED = {"executorMemory", "executorCores", "numExecutors", "driverCores", "queue", "heartbeatTimeoutInSecond", "ttl"}
REFUSED = {"className": "a main class (Scala/Java): batches run a Python file",
           "jars": "jars: put Maven packages in conf spark.jars.packages",
           "pyFiles": "pyFiles: import helpers from the workspace's .py files instead",
           "files": "files: read them from the lakehouse's Files/",
           "archives": "archives"}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        # Studio restarted: what was on the way can't report back any more
        c.execute("update livy_statements set state='error', completed=?, output=? where state in ('waiting','running')",
                  (time.time(), json.dumps(_error_output("Studio restarted while this statement ran."))))
        c.execute("update livy_sessions set state='error' where state in ('not_started','starting')")


class LivyError(Exception):
    def __init__(self, status: int, msg: str):
        super().__init__(msg)
        self.status, self.msg = status, msg


def _err(status: int, msg: str) -> JSONResponse:
    return JSONResponse({"msg": msg}, status_code=status)


# ── who, where ─────────────────────────────────────────────────────────────
async def _caller(request: Request, workspace: str, write: bool):
    """(user, workspace, can_write) for the bearer token's person; 401 / 404 / 403 otherwise."""
    from . import mcp_server as M, rest
    user = await rest._user(request)                     # 401 without a valid token (never logged)
    with M.acting_as(user):
        try:
            w = await M._find_ws(workspace)
        except M.ToolError as e:
            raise LivyError(404, str(e))
    _, can_write = await nbstore.access(user, w["project-id"])
    if write and not can_write:
        raise LivyError(403, "You're a viewer in this workspace: submitting and sessions need a contributor or admin.")
    return user, w, can_write


def routes(method: str, path: str, **kw):
    """The route under /api/livy/w/<workspace> and under …/lakehouses/<lakehouse> (Fabric's Livy URLs name one)."""
    def deco(fn):
        for prefix in ("/api/livy/w/{workspace}", "/api/livy/w/{workspace}/lakehouses/{lakehouse}"):
            router.add_api_route(prefix + path, _wrap(fn), methods=[method], **kw)
        return fn
    return deco


def _wrap(fn):
    import functools

    @functools.wraps(fn)
    async def call(*a, **kw):
        try:
            return await fn(*a, **kw)
        except LivyError as e:
            return _err(e.status, e.msg)
        except ApiError as e:
            return _err(400, str(e))
    return call


async def _json(request: Request) -> dict:
    try:
        raw = await request.body()
        body = json.loads(raw) if raw.strip() else {}
    except ValueError:
        raise LivyError(400, "The body is a JSON object.")
    if not isinstance(body, dict):
        raise LivyError(400, "The body is a JSON object.")
    return body


def _page(request: Request, total: int, default_size: int = 100) -> tuple[int, int]:
    try:
        frm = int(request.query_params.get("from", 0))
        size = int(request.query_params.get("size", default_size))
    except ValueError:
        raise LivyError(400, "from and size are whole numbers.")
    return max(0, frm), max(0, min(size, 1000))


async def _lakehouse(user, pid: str, asked: str) -> str:
    from . import services as svc
    mine = [lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint")]
    if asked:
        if asked not in mine:
            raise LivyError(400, f"No lakehouse {asked!r} in this workspace ({', '.join(mine) or 'it has none'}).")
        return asked
    if len(mine) == 1:
        return mine[0]
    raise LivyError(400, "Say which lakehouse: \"lakehouse\" in the body (or the URL …/lakehouses/<name>/…), one of: "
                    + (", ".join(mine) or "none here yet"))


def clean_request(body: dict, batch: bool) -> dict:
    """A Livy request's fields as we use them: file/kind, args, conf (driverMemory folded in), name, lakehouse."""
    for k, why in REFUSED.items():
        if body.get(k) not in (None, "", [], {}):
            if batch or k != "jars":
                raise LivyError(400, f"Not supported here: {why}.")
    if body.get("proxyUser"):
        raise LivyError(400, "proxyUser isn't supported: everything runs as the token's person (a batch: as the workspace identity).")
    conf = body.get("conf") or {}
    if not isinstance(conf, dict):
        raise LivyError(400, "conf is an object of Spark settings.")
    conf = {str(k): str(v) for k, v in conf.items()}
    if body.get("driverMemory"):
        conf["spark.driver.memory"] = str(body["driverMemory"])
    shared = conf.pop("spark.poldrix.sharedSession", "").strip().lower() in ("true", "1", "yes")
    out = {"name": str(body.get("name") or "")[:200], "lakehouse": str(body.get("lakehouse") or "").strip(), "conf": conf, "shared": shared}
    if batch:
        f = str(body.get("file") or "").strip().removeprefix("./").removeprefix("/")
        if not FILE_RE.match(f):
            raise LivyError(400, "file: the name of a .py file of the workspace (Studio's workspace files, write_workspace_file).")
        args = body.get("args") or []
        if not isinstance(args, list):
            raise LivyError(400, "args is a list of texts.")
        out.update(file=f, args=[str(a) for a in args])
    else:
        kind = str(body.get("kind") or "pyspark").lower()
        if kind in ("spark", "scala", "sparkr", "r"):
            raise LivyError(400, "Scala and R sessions aren't supported: kind pyspark, python or sql.")
        if kind not in KINDS:
            raise LivyError(400, "kind: pyspark, python or sql.")
        out["kind"] = kind
    from . import pipelines as pl
    out["conf"] = json.loads(pl.spark_job_json({"args": out.get("args", []), "conf": conf}, "Livy"))["conf"]
    if "spark.driver.memory" in out["conf"]:
        m = re.fullmatch(r"(\d+)([mMgG])", out["conf"]["spark.driver.memory"])
        if not m or int(m.group(1)) * (2**20 if m.group(2) in "mM" else 2**30) > pl.MAX_DRIVER:
            raise LivyError(400, "driverMemory like 2g or 1536m, at most 3g (a notebook server's memory).")
    return out


# ── batches ────────────────────────────────────────────────────────────────
STATES = {"QUEUED": "starting", "NOT_STARTED": "starting", "STARTING": "starting", "MANAGED": "starting",
          "STARTED": "running", "SUCCESS": "success", "FAILURE": "dead", "CANCELING": "shutting_down", "CANCELED": "killed"}


def batch_state(run_status: str | None) -> str:
    return STATES.get(str(run_status or "").upper(), "starting" if run_status is None else "dead")


def _batch_out(b: dict, status: str | None, log_tail: list[str] | None = None) -> dict:
    url = f"{config.PUBLIC_URL}/w/{b['project_id']}/pipelines/{b['pipeline_id']}/runs/{b['run_id']}" if b.get("run_id") else None
    return {"id": b["id"], "name": b["name"] or None, "owner": b["username"], "proxyUser": None, "state": batch_state(status),
            "appId": b["run_id"], "appInfo": {"driverLogUrl": url, "sparkUiUrl": None},
            "file": b["file"], "lakehouse": b["lakehouse"], "log": log_tail or []}


async def _statuses(run_ids: list[str]) -> dict[str, str]:
    from . import runs as rq
    ids = [r for r in run_ids if r]
    if not ids:
        return {}
    return {r["id"]: r["status"] for r in rq.find(ids=ids, limit=len(ids))}


async def run_log(run_id: str) -> list[str]:
    """A run's log as lines people read (the platform's own chatter left out)."""
    from . import pipelines as pl
    lines = []
    for e in await pl.run_events(run_id):
        msg = str(e.get("message") or "")
        if not msg or pl.internal(msg):
            continue
        lines.extend(re.sub(r"^\s*\| ?", "", x) for x in (pl.readable(msg).splitlines() or [""]))     # (the file's own output: "  | …")
    return lines


def _batch(pid: str, batch_id: int) -> dict:
    rows = db.q("select * from livy_batches where id=? and project_id=? and deleted=0", batch_id, pid)
    if not rows:
        raise LivyError(404, f"Batch {batch_id} not found in this workspace.")
    return rows[0]


def file_in_livy_folder(pid: str, pipeline_id: int):
    """A new "Livy: <file>" definition goes in the workspace's top-level folder "Livy" (made when needed), out of the way."""
    from . import folders
    try:
        found = next((f for f in folders.children(pid, None) if f["name"].lower() == "livy"), None)
        folders.place(pid, f"pipeline:{pipeline_id}", found["id"] if found else folders.create(pid, None, "Livy"))
    except ApiError as e:                                # (folders are only tidiness: the batch runs anyway)
        log.warning("livy: %s not filed in a folder: %s", pipeline_id, e)


async def job_pipeline(user, w: dict, file: str, lakehouse: str) -> dict:
    """The workspace's Spark job definition "Livy: <file>" (made on first use; pipelines enabled if they aren't yet)."""
    from . import pipelines as pl
    pid = w["project-id"]
    if pl.identity(pid) is None:
        await pl.enable(user, pid, w["project-name"])
    label = f"Livy: {file}"
    p = pl.same_name(pid, label, None)
    if p is not None and not pl.is_spark_job(p):
        raise LivyError(409, f"{label!r} is a pipeline, not a Spark job definition: rename it to submit {file}.")
    if p is None:
        step = {"kind": "script", "name": "job", "script": file, "lakehouse": lakehouse, "parameters": pl.spark_job_json({}), "retries": "0"}
        pl.create(pid, label, [step], "", user, {"spark_job": True})
        p = pl.same_name(pid, label, None)
        file_in_livy_folder(pid, p["id"])
    return p


@routes("POST", "/batches")
async def submit_batch(workspace: str, request: Request, lakehouse: str = ""):
    from . import pipelines as pl
    user, w, _ = await _caller(request, workspace, write=True)
    pid = w["project-id"]
    req = clean_request(await _json(request), batch=True)
    if req["file"] not in {f["name"] for f in await nbstore.list_files(pid)}:
        raise LivyError(400, f"No .py file {req['file']!r} in this workspace (write_workspace_file, or Studio's workspace files).")
    lh = await _lakehouse(user, pid, lakehouse or req["lakehouse"])
    p = await job_pipeline(user, w, req["file"], lh)
    params = pl.spark_job_json({"args": req["args"], "conf": req["conf"]})
    bid = db.x("insert into livy_batches (project_id, pipeline_id, name, file, lakehouse, args, conf, sub, username, created_at) "
               "values (?,?,?,?,?,?,?,?,?,?)", pid, p["id"], req["name"], req["file"], lh, json.dumps(req["args"]),
               json.dumps(req["conf"]), user.sub, user.username, time.time())
    step = {**p["steps"][0], "script": req["file"], "lakehouse": lh, "parameters": params, "retries": "0"}
    try:
        run_id = await pl.launch({**p, "steps": [step]}, user, trigger="livy", tags={"poldrix/livy-batch": str(bid)})
    except Exception as e:
        db.x("delete from livy_batches where id=?", bid)
        audit.record(user.username, user.sub, "api", "Submitted a Spark batch (Livy)", pid, req["file"], ok=False, detail={"error": str(e)})
        raise
    db.x("update livy_batches set run_id=? where id=?", run_id, bid)
    audit.record(user.username, user.sub, "api", "Submitted a Spark batch (Livy)", pid, req["file"], detail={"batch": bid, "lakehouse": lh})
    return JSONResponse(_batch_out(_batch(pid, bid), None), status_code=201)


@routes("GET", "/batches")
async def list_batches(workspace: str, request: Request, lakehouse: str = ""):
    _, w, _ = await _caller(request, workspace, write=False)
    rows = db.q("select * from livy_batches where project_id=? and deleted=0" + (" and lakehouse=?" if lakehouse else "") + " order by id",
                w["project-id"], *([lakehouse] if lakehouse else []))
    frm, size = _page(request, len(rows))
    part = rows[frm:frm + size]
    st = await _statuses([b["run_id"] for b in part])
    return {"from": frm, "total": len(rows), "sessions": [_batch_out(b, st.get(b["run_id"])) for b in part]}


@routes("GET", "/batches/{batch_id}")
async def get_batch(workspace: str, batch_id: int, request: Request, lakehouse: str = ""):
    _, w, can_write = await _caller(request, workspace, write=False)
    b = _batch(w["project-id"], batch_id)
    st = await _statuses([b["run_id"]])
    tail = (await run_log(b["run_id"]))[-20:] if b["run_id"] and can_write else []     # (a run's log: pipelines.sees_outputs)
    return _batch_out(b, st.get(b["run_id"]), tail)


@routes("GET", "/batches/{batch_id}/state")
async def batch_state_of(workspace: str, batch_id: int, request: Request, lakehouse: str = ""):
    _, w, _ = await _caller(request, workspace, write=False)
    b = _batch(w["project-id"], batch_id)
    return {"id": b["id"], "state": batch_state((await _statuses([b["run_id"]])).get(b["run_id"]))}


def log_page(lines: list[str], request: Request, ident) -> dict:
    """Livy's log page: `size` lines from `from`; without `from`, the last `size`."""
    try:
        size = max(0, min(int(request.query_params.get("size", 100)), 10_000))
        frm = int(request.query_params["from"]) if "from" in request.query_params else max(0, len(lines) - size)
    except ValueError:
        raise LivyError(400, "from and size are whole numbers.")
    frm = max(0, frm)
    return {"id": ident, "from": frm, "total": len(lines), "log": lines[frm:frm + size]}


@routes("GET", "/batches/{batch_id}/log")
async def batch_log(workspace: str, batch_id: int, request: Request, lakehouse: str = ""):
    _, w, can_write = await _caller(request, workspace, write=False)
    if not can_write:                                    # (a run's log: for contributors, members and admins, pipelines.sees_outputs)
        from .pipelines import OUTPUTS_HIDDEN
        raise LivyError(403, OUTPUTS_HIDDEN)
    b = _batch(w["project-id"], batch_id)
    return log_page(await run_log(b["run_id"]) if b["run_id"] else [], request, b["id"])


@routes("DELETE", "/batches/{batch_id}")
async def delete_batch(workspace: str, batch_id: int, request: Request, lakehouse: str = ""):
    from . import pipelines as pl
    user, w, _ = await _caller(request, workspace, write=True)
    b = _batch(w["project-id"], batch_id)
    status = (await _statuses([b["run_id"]])).get(b["run_id"])
    if b["run_id"] and batch_state(status) in ("starting", "running"):
        await pl.cancel(b["run_id"])
    db.x("update livy_batches set deleted=1 where id=?", b["id"])
    audit.record(user.username, user.sub, "api", "Cancelled a Spark batch (Livy)", w["project-id"], b["file"], detail={"batch": b["id"]})
    return {"msg": "deleted"}


# ── sessions: a kernel in the person's own notebook server ─────────────────────
class Kernels:
    """The person's notebook server, through the hub (short-lived tokens for that one server; services.server_headers)."""

    @staticmethod
    async def base(username: str, start: bool) -> str:
        from . import monitor, services as svc
        import httpx
        deadline = time.time() + SERVER_WAIT
        asked = False
        while True:
            st = await svc.spawn_status(username)
            if st["ready"] and st.get("url"):
                return monitor._abs(st["url"])
            if not start:
                raise LivyError(409, "Your notebook server isn't running (the session ended with it).")
            if not st["pending"] and not asked:
                tok = await svc.server_token(username, "manage")
                if not tok:
                    raise LivyError(503, "Couldn't start your notebook server.")
                async with httpx.AsyncClient(timeout=30) as h:
                    await h.post(f"{config.HUB_API}/users/{urllib.parse.quote(username, safe='')}/server",
                                 headers={"Authorization": f"token {tok}"})
                asked = True
            if time.time() > deadline:
                raise LivyError(504, "Your notebook server didn't start in time.")
            await asyncio.sleep(3)

    @staticmethod
    async def _call(username: str, method: str, path: str, **kw):
        from . import services as svc
        import httpx
        base = await Kernels.base(username, start=False)
        h = await svc.server_headers(username)
        if not h:
            raise LivyError(503, "Couldn't reach your notebook server.")
        async with httpx.AsyncClient(timeout=60) as c:
            return await c.request(method, f"{base}{path}", headers=h, **kw)

    @staticmethod
    async def start(username: str, kernel: str) -> str:
        await Kernels.base(username, start=True)
        r = await Kernels._call(username, "POST", "api/kernels", json={"name": kernel})
        if r.status_code not in (200, 201):
            raise LivyError(502, f"Your notebook server didn't start a kernel ({r.status_code}).")
        return r.json()["id"]

    @staticmethod
    async def alive(username: str, kid: str) -> bool:
        try:
            r = await Kernels._call(username, "GET", f"api/kernels/{kid}")
        except LivyError:
            return False
        return r.status_code == 200

    @staticmethod
    async def interrupt(username: str, kid: str):
        await Kernels._call(username, "POST", f"api/kernels/{kid}/interrupt")

    @staticmethod
    async def shutdown(username: str, kid: str):
        try:
            await Kernels._call(username, "DELETE", f"api/kernels/{kid}")
        except LivyError:
            pass                                         # (no server: no kernel either)

    @staticmethod
    async def execute(username: str, kid: str, code: str) -> dict:
        """Run code in the kernel (Jupyter's messaging over its WebSocket); Livy's output object."""
        from . import services as svc
        from websockets.asyncio.client import connect
        base = await Kernels.base(username, start=False)
        h = await svc.server_headers(username)
        if not h:
            raise LivyError(503, "Couldn't reach your notebook server.")
        url = re.sub(r"^http", "ws", base) + f"api/kernels/{kid}/channels"
        msg_id, request = execute_request(code)
        out = Output()                                   # (kept as it comes, within its limits: never every message in memory)
        async with connect(url, additional_headers=h, max_size=64 * 2**20, open_timeout=30, ping_interval=30) as ws:
            await ws.send(json.dumps(request))

            async def messages():
                async for raw in ws:
                    if isinstance(raw, bytes):
                        continue
                    m = json.loads(raw)
                    if (m.get("parent_header") or {}).get("msg_id") != msg_id:
                        continue
                    out.add(m, len(raw))
                    if m.get("msg_type") == "status" and (m.get("content") or {}).get("execution_state") == "idle":
                        return
            await messages()
        return out.result()


def execute_request(code: str) -> tuple[str, dict]:
    mid = uuid.uuid4().hex
    return mid, {"header": {"msg_id": mid, "username": "livy", "session": uuid.uuid4().hex, "msg_type": "execute_request",
                            "version": "5.3", "date": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())},
                 "parent_header": {}, "metadata": {}, "channel": "shell", "buffers": [],
                 "content": {"code": code, "silent": False, "store_history": True, "user_expressions": {},
                             "allow_stdin": False, "stop_on_error": True}}


ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def _error_output(evalue: str, ename: str = "Error", traceback: list | None = None, n: int = 0) -> dict:
    return {"status": "error", "execution_count": n, "ename": ename, "evalue": evalue, "traceback": traceback or []}


class Output:
    """Jupyter replies to one execute_request, taken one at a time -> Livy's statement output: text/plain (printed text,
    then the result), application/json when the code showed one (SQL), or the error. Only what the output keeps is kept:
    text up to MAX_OUTPUT, the last JSON result up to MAX_JSON, the error's start and the end of its traceback, so a kernel
    that prints for hours never fills Studio's memory."""

    def __init__(self):
        self.text, self.size, self.cut, self.data, self.count, self.error, self.dropped = [], 0, False, {}, 0, None, 0

    def _say(self, x: str):
        if self.size >= MAX_OUTPUT:
            self.cut = True
            return
        self.text.append(x[:MAX_OUTPUT - self.size + 1])
        self.size += len(self.text[-1])

    def add(self, m: dict, size: int | None = None):
        t, c = m.get("msg_type") or (m.get("header") or {}).get("msg_type"), m.get("content") or {}
        if t == "stream":
            self._say(str(c.get("text", "")))
        elif t in ("execute_result", "display_data"):
            d = c.get("data") or {}
            if "application/json" in d:
                n = size if size is not None else len(json.dumps(d["application/json"], default=str))
                if n > MAX_JSON:
                    self.data.pop("application/json", None)
                    self.dropped = n
                else:
                    self.data["application/json"], self.dropped = d["application/json"], 0
            if "text/plain" in d:
                p = str(d["text/plain"])
                self._say(p + ("\n" if not p.endswith("\n") else ""))
            self.count = c.get("execution_count") or self.count
        elif t == "execute_input":
            self.count = c.get("execution_count") or self.count
        elif t == "error":
            self.error = self._error(c)
        elif t == "execute_reply":
            self.count = c.get("execution_count") or self.count
            if c.get("status") == "error" and self.error is None:
                self.error = self._error(c)

    @staticmethod
    def _error(c: dict) -> dict:
        return {"evalue": str(c.get("evalue", ""))[:10_000], "ename": str(c.get("ename", "Error"))[:200],
                "traceback": [str(x)[:10_000] for x in (c.get("traceback") or [])[-100:]]}

    def result(self) -> dict:
        if self.error is not None:
            return _error_output(self.error["evalue"], self.error["ename"], [ANSI.sub("", x) for x in self.error["traceback"]], self.count)
        out = "".join(self.text)
        if self.cut or len(out) > MAX_OUTPUT:
            out = out[:MAX_OUTPUT] + "\n… (cut: the output was longer)"
        if self.dropped:
            out += f"\n… (its result, {self.dropped / 2**20:.0f} MB, is more than a statement keeps: limit the rows)"
        return {"status": "ok", "execution_count": self.count, "data": {"text/plain": out.rstrip("\n"), **self.data}}


def collect(messages: list[dict]) -> dict:
    """Output for a list of replies (they're taken one at a time as they come: Output)."""
    out = Output()
    for m in messages:
        out.add(m)
    return out.result()


def bootstrap(kind: str, lakehouse: str, conf: dict, shared: bool, sid: int) -> str:
    """What a new session's kernel runs first: `lh`, `spark` (and `sc`) on the lakehouse, and the SQL helper."""
    if kind == "python":
        return f"import poldrix as _poldrix_livy\nlh = _poldrix_livy.lakehouse({json.dumps(lakehouse)})\n"
    shared_arg = ", shared=True" if shared else ""
    return (
        "import poldrix as _poldrix_livy, json as _json_livy\n"
        f"lh = _poldrix_livy.lakehouse({json.dumps(lakehouse)})\n"
        f"spark = lh.spark(app_name={json.dumps(f'livy-session-{sid}')}, conf={json.dumps(conf)}{shared_arg})\n"
        "try:\n    sc = spark.sparkContext\nexcept Exception:\n    pass\n"
        "def _poldrix_livy_sql(q, limit=1000):\n"
        "    df = spark.sql(q)\n"
        "    rows = [list(r) for r in df.limit(limit).collect()]\n"
        "    from IPython.display import display\n"
        "    out = {'schema': _json_livy.loads(df.schema.json()), 'data': _json_livy.loads(_json_livy.dumps(rows, default=str))}\n"
        "    display({'application/json': out, 'text/plain': df._show_string(20, 20) if hasattr(df, '_show_string') else str(rows[:20])}, raw=True)\n")


def statement_code(code: str, kind: str) -> str:
    return f"_poldrix_livy_sql({json.dumps(code)})" if kind == "sql" else code


def _session(pid: str, sid: int, user) -> dict:
    rows = db.q("select * from livy_sessions where id=? and project_id=? and deleted=0", sid, pid)
    if not rows or rows[0]["sub"] != user.sub:             # (another person's session: as if it weren't there)
        raise LivyError(404, f"Session {sid} not found.")
    return rows[0]


def _session_out(s: dict) -> dict:
    return {"id": s["id"], "name": s["name"] or None, "appId": s["kernel_id"], "owner": s["username"], "proxyUser": None,
            "state": s["state"], "kind": s["kind"], "lakehouse": s["lakehouse"], "appInfo": {"driverLogUrl": None, "sparkUiUrl": None},
            "log": (json.loads(s["log"] or "[]"))[-20:]}


def _note(sid: int, line: str, state: str | None = None):
    s = db.q("select log from livy_sessions where id=?", sid)
    lines = (json.loads(s[0]["log"] or "[]") if s else []) + [f"{time.strftime('%H:%M:%S')} {line}"]
    if state:
        db.x("update livy_sessions set log=?, state=? where id=?", json.dumps(lines[-200:]), state, sid)
    else:
        db.x("update livy_sessions set log=? where id=?", json.dumps(lines[-200:]), sid)


_tasks: set = set()
_locks: dict[int, asyncio.Lock] = {}


def _spawn(coro):
    t = asyncio.get_running_loop().create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)


async def _start(sid: int, username: str):
    s = db.q("select * from livy_sessions where id=?", sid)[0]
    try:
        _note(sid, "starting your notebook server's kernel", "starting")
        kid = await Kernels.start(username, KINDS[s["kind"]])
        db.x("update livy_sessions set kernel_id=? where id=?", kid, sid)
        _note(sid, f"kernel {kid} started; attaching {s['lakehouse']}" + (" and starting Spark" if s["kind"] != "python" else ""))
        conf, shared = session_conf(s)
        out = await Kernels.execute(username, kid, bootstrap(s["kind"], s["lakehouse"], conf, shared, sid))
        if out["status"] != "ok":
            _note(sid, f"setting up failed: {out['ename']}: {out['evalue'][:500]}", "error")
            await Kernels.shutdown(username, kid)
            return
        if db.q("select deleted from livy_sessions where id=?", sid)[0]["deleted"]:
            await Kernels.shutdown(username, kid)        # (deleted while it started)
            return
        _note(sid, "ready", "idle")
    except LivyError as e:
        _note(sid, e.msg, "error")
    except Exception as e:                               # noqa: BLE001 — told in the session's log
        log.warning("livy session %s: %s", sid, e)
        _note(sid, f"couldn't start: {type(e).__name__}", "error")


@routes("POST", "/sessions")
async def create_session(workspace: str, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=True)
    pid = w["project-id"]
    req = clean_request(await _json(request), batch=False)
    live = db.q(f"select count(*) n from livy_sessions where sub=? and deleted=0 and state in ({','.join('?' * len(LIVE))})", user.sub, *LIVE)[0]["n"]
    if live >= MAX_SESSIONS:
        raise LivyError(429, f"You have {live} sessions running (at most {MAX_SESSIONS}): delete one first.")
    lh = await _lakehouse(user, pid, lakehouse or req["lakehouse"])
    conf = {**req["conf"], **({"_shared": "true"} if req["shared"] else {})}
    sid = db.x("insert into livy_sessions (project_id, sub, username, name, kind, lakehouse, conf, state, log, created_at, last_used) "
               "values (?,?,?,?,?,?,?,?,?,?,?)", pid, user.sub, user.username, req["name"], req["kind"], lh,
               json.dumps(conf), "not_started", "[]", time.time(), time.time())
    audit.record(user.username, user.sub, "api", "Started a Spark session (Livy)", pid, lh, detail={"session": sid, "kind": req["kind"]})
    _spawn(_start(sid, user.username))
    return JSONResponse(_session_out(db.q("select * from livy_sessions where id=?", sid)[0]), status_code=201)


def session_conf(s: dict) -> tuple[dict, bool]:
    """A session's Spark settings and whether it attaches to the shared Spark session."""
    conf = json.loads(s.get("conf") or "{}")
    shared = conf.pop("_shared", "") == "true"
    return conf, shared


@routes("GET", "/sessions")
async def list_sessions(workspace: str, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=False)
    rows = db.q("select * from livy_sessions where project_id=? and sub=? and deleted=0 order by id", w["project-id"], user.sub)
    frm, size = _page(request, len(rows))
    return {"from": frm, "total": len(rows), "sessions": [_session_out(s) for s in rows[frm:frm + size]]}


async def _checked(s: dict, user) -> dict:
    """A session that says idle or busy whose kernel is gone (culled when idle, the server stopped) is dead."""
    if s["state"] in ("idle", "busy") and s["kernel_id"] and not await Kernels.alive(user.username, s["kernel_id"]):
        _note(s["id"], "the kernel is gone (stopped when idle, or the notebook server stopped)", "dead")
        s = db.q("select * from livy_sessions where id=?", s["id"])[0]
    return s


@routes("GET", "/sessions/{session_id}")
async def get_session(workspace: str, session_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=False)
    return _session_out(await _checked(_session(w["project-id"], session_id, user), user))


@routes("GET", "/sessions/{session_id}/state")
async def session_state(workspace: str, session_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=False)
    s = await _checked(_session(w["project-id"], session_id, user), user)
    return {"id": s["id"], "state": s["state"]}


@routes("GET", "/sessions/{session_id}/log")
async def session_log(workspace: str, session_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=False)
    s = _session(w["project-id"], session_id, user)
    return log_page(json.loads(s["log"] or "[]"), request, s["id"])


@routes("DELETE", "/sessions/{session_id}")
async def delete_session(workspace: str, session_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=True)
    s = _session(w["project-id"], session_id, user)
    db.x("update livy_sessions set deleted=1, state='killed' where id=?", s["id"])
    if s["kernel_id"]:
        await Kernels.shutdown(user.username, s["kernel_id"])
    db.x("update livy_statements set state='cancelled', completed=? where session_id=? and state in ('waiting','running')", time.time(), s["id"])
    audit.record(user.username, user.sub, "api", "Stopped a Spark session (Livy)", w["project-id"], s["lakehouse"], detail={"session": s["id"]})
    return {"msg": "deleted"}


def _statement_out(st: dict) -> dict:
    return {"id": st["id"], "code": st["code"], "state": st["state"], "output": json.loads(st["output"]) if st["output"] else None,
            "progress": 1.0 if st["state"] in ("available", "error", "cancelled") else 0.0,
            "started": int((st["started"] or 0) * 1000), "completed": int((st["completed"] or 0) * 1000)}


async def _run_statement(s: dict, n: int, username: str):
    lock = _locks.setdefault(s["id"], asyncio.Lock())
    async with lock:                                     # (Livy: one statement at a time, in order)
        st = db.q("select * from livy_statements where session_id=? and id=?", s["id"], n)[0]
        if st["state"] != "waiting":
            return
        now = time.time()
        db.x("update livy_statements set state='running', started=? where session_id=? and id=?", now, s["id"], n)
        db.x("update livy_sessions set state='busy', last_used=? where id=? and state='idle'", now, s["id"])
        try:
            out = await Kernels.execute(username, s["kernel_id"], statement_code(st["code"], st["kind"] or s["kind"]))
        except LivyError as e:
            out = _error_output(e.msg)
        except Exception as e:                           # noqa: BLE001 — the connection to the kernel dropped
            log.warning("livy statement %s/%s: %s", s["id"], n, e)
            out = _error_output(f"Lost the connection to the kernel ({type(e).__name__}).")
        cur = db.q("select state from livy_statements where session_id=? and id=?", s["id"], n)[0]["state"]
        state = "cancelled" if cur == "cancelling" else "available"      # (Livy: an error is an available output that says so)
        db.x("update livy_statements set state=?, output=?, completed=? where session_id=? and id=?",
             state, json.dumps(out), time.time(), s["id"], n)
        db.x("update livy_sessions set state='idle', last_used=? where id=? and state='busy'", time.time(), s["id"])


@routes("POST", "/sessions/{session_id}/statements")
async def run_statement(workspace: str, session_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=True)
    s = await _checked(_session(w["project-id"], session_id, user), user)
    body = await _json(request)
    code = body.get("code")
    if not isinstance(code, str) or not code.strip():
        raise LivyError(400, "code: the code to run.")
    if len(code) > MAX_CODE:
        raise LivyError(400, f"code: at most {MAX_CODE:,} characters.")
    kind = str(body.get("kind") or s["kind"]).lower()
    if kind not in KINDS:
        raise LivyError(400, "kind: pyspark, python or sql (Scala and R aren't supported).")
    if kind == "sql" and s["kind"] == "python":
        raise LivyError(400, "This is a Python session (no Spark): start a pyspark or sql session for SQL.")
    if s["state"] not in ("idle", "busy", "starting", "not_started"):
        raise LivyError(409, f"Session {s['id']} is {s['state']}: start a new one.")
    n = db.q("select coalesce(max(id), -1) + 1 n from livy_statements where session_id=?", s["id"])[0]["n"]
    db.x("insert into livy_statements (session_id, id, code, kind, state, output, started, completed) values (?,?,?,?,?,?,?,?)",
         s["id"], n, code, kind, "waiting", None, None, None)
    audit.record(user.username, user.sub, "api", "Ran code in a Spark session (Livy)", w["project-id"], s["lakehouse"], detail={"session": s["id"]})
    _spawn(_when_ready(s["id"], n, user.username))
    return JSONResponse(_statement_out(db.q("select * from livy_statements where session_id=? and id=?", s["id"], n)[0]), status_code=201)


async def _when_ready(sid: int, n: int, username: str):
    """A statement sent while the session starts waits for it (Livy queues them)."""
    for _ in range(SERVER_WAIT + 300):
        s = db.q("select * from livy_sessions where id=?", sid)[0]
        if s["state"] in ("idle", "busy"):
            return await _run_statement(s, n, username)
        if s["state"] not in ("not_started", "starting"):
            db.x("update livy_statements set state='error', completed=?, output=? where session_id=? and id=? and state='waiting'",
                 time.time(), json.dumps(_error_output(f"The session is {s['state']}.")), sid, n)
            return
        await asyncio.sleep(1)


@routes("GET", "/sessions/{session_id}/statements")
async def list_statements(workspace: str, session_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=False)
    s = _session(w["project-id"], session_id, user)
    rows = db.q("select * from livy_statements where session_id=? order by id", s["id"])
    return {"total_statements": len(rows), "statements": [_statement_out(r) for r in rows]}


def _statement(sid: int, n: int) -> dict:
    rows = db.q("select * from livy_statements where session_id=? and id=?", sid, n)
    if not rows:
        raise LivyError(404, f"Statement {n} not found.")
    return rows[0]


@routes("GET", "/sessions/{session_id}/statements/{statement_id}")
async def get_statement(workspace: str, session_id: int, statement_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=False)
    s = _session(w["project-id"], session_id, user)
    return _statement_out(_statement(s["id"], statement_id))


@routes("POST", "/sessions/{session_id}/statements/{statement_id}/cancel")
async def cancel_statement(workspace: str, session_id: int, statement_id: int, request: Request, lakehouse: str = ""):
    user, w, _ = await _caller(request, workspace, write=True)
    s = _session(w["project-id"], session_id, user)
    st = _statement(s["id"], statement_id)
    if st["state"] == "waiting":
        db.x("update livy_statements set state='cancelled', completed=? where session_id=? and id=?", time.time(), s["id"], statement_id)
    elif st["state"] == "running":
        db.x("update livy_statements set state='cancelling' where session_id=? and id=?", s["id"], statement_id)
        await Kernels.interrupt(user.username, s["kernel_id"])
    return {"msg": "canceled"}
