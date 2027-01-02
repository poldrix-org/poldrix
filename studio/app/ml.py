"""Data science: MLflow behind Studio (Fabric: ML experiments and ML models).

https://<domain>/mlflow is MLflow's UI and REST API, proxied to the internal tracking server after
Studio signs the caller in: the browser session (UI), or a Keycloak bearer token (MLflow client
in notebooks and pipelines: MLFLOW_TRACKING_TOKEN). The server records the signed-in user.

Tenancy: MLflow runs with workspaces enabled, one MLflow workspace per Studio workspace, named
`ws-<workspace id>`. MLflow scopes experiments, runs, models, prompts, traces and artifacts to the
workspace in the X-MLFLOW-WORKSPACE header (names are unique per workspace). The proxy decides
that header: every scoped request must name a workspace the caller belongs to (viewers: read
calls only), the workspace list only shows the caller's workspaces, and workspace management is
refused. Requests without a workspace never reach MLflow's `default` workspace.
"""
import re
import time

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse, StreamingResponse
from starlette.background import BackgroundTask

from . import config
from .auth import LoginRequired, User, current_user

MLFLOW = "http://mlflow:5000"
router = APIRouter()
_HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers",
        "transfer-encoding", "upgrade", "host", "content-length", "authorization", "cookie",
        "x-mlflow-workspace"}
_client = httpx.AsyncClient(base_url=MLFLOW, timeout=httpx.Timeout(600, connect=10))
WS_RE = re.compile(r"ws-([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})")
# routes MLflow serves without a workspace (UI assets, health, feature detection)
# and UI calls that carry no workspace and no workspace data (telemetry, assistant settings,
# the current-user probe of MLflow's own auth, which isn't enabled)
UNSCOPED = re.compile(r"(|static-files/.*|build/.*|favicon.*|manifest\.json|health|version|"
                      r"(ajax-)?api/3\.0/mlflow/(server-info|ui-telemetry|assistant/(config|providers))|"
                      r"(ajax-)?api/2\.0/mlflow/users/current)")
WORKSPACES = re.compile(r"(ajax-)?api/3\.0/mlflow/workspaces(/(?P<name>[^/]+))?(/.*)?")
# POSTs that only read
READ_POST = re.compile(r".*(search[^/]*|get-latest-versions|presigned-download-url|batchGetInfos|"
                       r"calculate-filter-correlation|traces/metrics)$")


def workspace_name(pid: str) -> str:
    return f"ws-{pid}"


async def _who(request: Request) -> User:
    if request.headers.get("authorization", "").lower().startswith("bearer "):
        from .api import bearer_user
        return await bearer_user(request)
    try:
        return await current_user(request)
    except LoginRequired:
        if "api/" in request.url.path or request.url.path.startswith("/mlflow/graphql"):
            raise HTTPException(401, "sign in, or send a bearer token")
        raise


_access: dict[tuple[str, str], tuple[float, bool, bool]] = {}


async def _can(user: User, pid: str) -> tuple[bool, bool]:
    """(read, write) in a Studio workspace. Granted access is cached for 15 s (the UI fires many
    calls at once), so a removed member keeps it at most that long; refusals aren't cached."""
    key = (user.sub, pid)
    hit = _access.get(key)
    if hit and hit[0] > time.time():
        return hit[1], hit[2]
    from .nbstore import access
    can_read, can_write = await access(user, pid)
    if can_read:
        _access[key] = (time.time() + 15, can_read, can_write)
    if len(_access) > 5000:
        _access.clear()
    return can_read, can_write


_ensured: set[str] = set()


async def ensure_workspace(pid: str, description: str = ""):
    name = workspace_name(pid)
    if name in _ensured:
        return
    r = await _client.post("/mlflow/api/3.0/mlflow/workspaces",
                           json={"name": name, "description": description or name})
    if r.status_code >= 400 and "ALREADY_EXISTS" not in r.text and r.status_code != 409:
        raise HTTPException(502, f"MLflow workspace {name}: {r.text[:200]}")
    _ensured.add(name)


async def _workspaces_reply(user: User, name: str | None):
    from .services import my_workspaces
    mine = [{"name": workspace_name(w["project-id"]), "description": w["project-name"]}
            for w in await my_workspaces(user)]       # (the ones it opens: a role there, not a shared table's reach)
    if name is None:
        return JSONResponse({"workspaces": mine})
    for w in mine:
        if w["name"] == name:
            return JSONResponse({"workspace": w})
    return JSONResponse({"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "no such workspace"},
                        status_code=404)


def _deny(status: int, message: str):
    return JSONResponse({"error_code": "PERMISSION_DENIED", "message": message}, status_code=status)


@router.get("/mlflow")
async def mlflow_root():
    return RedirectResponse("/mlflow/", status_code=307)


@router.api_route("/mlflow/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"])
async def mlflow_proxy(path: str, request: Request):
    user = await _who(request)
    headers = {k: v for k, v in request.headers.items() if k.lower() not in _HOP}
    if m := WORKSPACES.fullmatch(path):
        if request.method == "GET" and not m.group(4):
            return await _workspaces_reply(user, m.group("name"))
        return _deny(403, "Workspaces are managed in Studio.")
    if path.endswith("mlflow/users/current") and UNSCOPED.fullmatch(path):      # nobody by MLflow's own auth: with a name, its pages would offer an account
        return JSONResponse({})
    if not UNSCOPED.fullmatch(path):
        requested = request.headers.get("x-mlflow-workspace", "")
        wm = WS_RE.fullmatch(requested)
        if not wm:
            return _deny(400, "Choose a workspace: send X-MLFLOW-WORKSPACE: ws-<workspace id> "
                              "(poldrix.mlflow(workspace=...) does it; in the MLflow UI, pick one).")
        pid = wm.group(1)
        can_read, can_write = await _can(user, pid)
        if not can_read:
            return _deny(403, "You don't have access to this workspace.")
        reads = request.method == "GET" or (request.method == "POST" and (
            READ_POST.match(path) or (path == "graphql" and b"mutation" not in await request.body())))
        if not reads and not can_write:
            return _deny(403, "Read-only: you're a viewer in this workspace.")
        await ensure_workspace(pid)
        headers["X-MLFLOW-WORKSPACE"] = requested
    if "content-length" in request.headers:      # MLflow (WSGI) needs it: no chunked bodies
        headers["content-length"] = request.headers["content-length"]
    headers["X-Forwarded-User"] = user.username
    body = None
    size = int(request.headers.get("content-length") or 0)
    if request.method in ("POST", "PUT", "PATCH") or size:      # (a DELETE may have a body too: registered-models/delete)
        # API calls: whole body; big artifact uploads: streamed, with their Content-Length
        body = await request.body() if size <= 16 * 1024 * 1024 else request.stream()
    req = _client.build_request(request.method, f"/mlflow/{path}", params=request.query_params,
                                headers=headers, content=body)
    r = await _client.send(req, stream=True)
    out = {k: v for k, v in r.headers.items() if k.lower() not in _HOP}
    return StreamingResponse(r.aiter_raw(), status_code=r.status_code, headers=out,
                             background=BackgroundTask(r.aclose))


# ── server-side calls (Studio pages), always inside one workspace ──
async def _api(pid: str, method, path, **kw):
    await ensure_workspace(pid)
    r = await _client.request(method, f"/mlflow/api/2.0/mlflow/{path}",
                              headers={"X-MLFLOW-WORKSPACE": workspace_name(pid)}, **kw)
    if r.status_code >= 400:
        raise HTTPException(502, f"MLflow: {r.text[:300]}")
    return r.json()


async def experiments(pid: str) -> list[dict]:
    try:
        d = await _api(pid, "POST", "experiments/search", json={"max_results": 500})
    except (httpx.HTTPError, HTTPException):
        return []
    return [e for e in d.get("experiments", []) if e["name"] != "Default"]


async def create_experiment(pid: str, name: str) -> str:
    d = await _api(pid, "POST", "experiments/create", json={"name": name})
    return d["experiment_id"]


async def models(pid: str) -> list[dict]:
    try:
        d = await _api(pid, "GET", "registered-models/search", params={"max_results": 500})
    except (httpx.HTTPError, HTTPException):
        return []
    return d.get("registered_models", [])


FIT = ("test", "val", "holdout", "cv")                      # (measured on data the model didn't learn from: said before one from training)
MAIN = ("roc_auc", "auc", "accuracy", "f1", "precision", "recall", "r2", "mape", "rmse", "mae", "mse", "log_loss", "best_loss", "loss")


def main_metric(metrics: dict[str, float]) -> tuple[str, float] | None:
    """The metric that says most about a model, of the ones its run logged: one of a test before one of the training, then the
    usual ones in the order above, then by name."""
    def rank(k: str):
        n = k.lower()
        words = re.split(r"[^a-z0-9]+", n)
        return ("training" in words or "train" in words, not any(w in words for w in FIT),
                next((i for i, m in enumerate(MAIN) if re.search(rf"(^|[^a-z0-9]){m}($|[^a-z])", n)), len(MAIN)), n)
    names = [k for k in metrics if not k.startswith("system/")]
    return (k := min(names, key=rank), metrics[k]) if names else None


async def versions(pid: str, name: str) -> list[dict]:
    """A model's versions, newest first: {version, at, by, run, run_name, experiment, metric, metrics, aliases}. The run and its metrics
    are None and {} when MLflow has them no more (a deleted run) or the version came without one."""
    quoted = '"' + name + '"' if "'" in name else f"'{name}'"
    found = (await _api(pid, "GET", "model-versions/search", params={"filter": f"name={quoted}", "max_results": 200})).get("model_versions", [])
    alias: dict[str, list[str]] = {}
    for a in (next((m for m in await models(pid) if m["name"] == name), {}).get("aliases") or []):
        alias.setdefault(str(a.get("version")), []).append(a["alias"])
    ids = sorted({v["run_id"] for v in found if re.fullmatch(r"[0-9a-f]{32}", v.get("run_id") or "")})
    runs, exps = {}, [e["experiment_id"] for e in await experiments(pid)] if ids else []
    for i in range(0, len(ids) if exps else 0, 100):                       # (all of them in one question, not one each)
        listed = ", ".join(f"'{r}'" for r in ids[i:i + 100])
        for r in (await _api(pid, "POST", "runs/search", json={"experiment_ids": exps, "max_results": 100, "filter": f"attributes.run_id IN ({listed})"})).get("runs", []):
            runs[r["info"]["run_id"]] = r
    out = []
    for v in sorted(found, key=lambda v: -int(v["version"])):
        r = runs.get(v.get("run_id") or "")
        metrics = {m["key"]: m["value"] for m in (r.get("data") or {}).get("metrics", []) if isinstance(m.get("value"), (int, float))} if r else {}
        out.append({"version": str(v["version"]), "at": int(v.get("creation_timestamp") or 0) / 1000 or None, "aliases": alias.get(str(v["version"]), []),
                    "run": r["info"]["run_id"] if r else None, "run_name": r["info"].get("run_name") or "" if r else "", "experiment": r["info"]["experiment_id"] if r else None,
                    "metric": main_metric(metrics), "metrics": metrics})
    return out


async def delete_experiment(pid: str, experiment_id: str) -> str:
    """An experiment of the workspace, deleted (MLflow keeps it a day: mlflow-gc purges it after that). Its name."""
    from .services import ApiError
    e = next((x for x in await experiments(pid) if x["experiment_id"] == str(experiment_id)), None)
    if e is None:
        raise ApiError("Experiment not found in this workspace.")
    await _api(pid, "POST", "experiments/delete", json={"experiment_id": e["experiment_id"]})
    return e["name"]


async def delete_model(pid: str, name: str) -> str:
    """A registered model of the workspace, with its versions; refused while an endpoint serves it."""
    from . import endpoints
    from .services import ApiError
    if not any(m["name"] == name for m in await models(pid)):
        raise ApiError("Model not found in this workspace.")
    if endpoints.get(pid, name):
        raise ApiError(f"An endpoint serves {name}: turn it off on the model's page first.")
    await _api(pid, "DELETE", "registered-models/delete", json={"name": name})
    return name


ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,63}$")


async def _version(pid: str, name: str, version) -> str:
    from .services import ApiError
    if not any(m["name"] == name for m in await models(pid)):
        raise ApiError("Model not found in this workspace.")
    version = str(version or "").strip()
    if not version.isdigit():
        raise ApiError("A version number, e.g. 2.")
    try:
        await _api(pid, "GET", "model-versions/get", params={"name": name, "version": version})
    except HTTPException:
        raise ApiError(f"{name} has no version {version}.") from None
    return version


async def delete_version(pid: str, name: str, version) -> str:
    """One version of a registered model, deleted (its aliases go with it); refused while an
    endpoint serves that version."""
    from . import endpoints
    from .services import ApiError
    version = await _version(pid, name, version)
    e = endpoints.get(pid, name)
    if e and str(e["version"]) == version:
        raise ApiError(f"The endpoint of {name} serves version {version}: point it at another version or turn it off first.")
    await _api(pid, "DELETE", "model-versions/delete", json={"name": name, "version": version})
    return version


async def set_alias(pid: str, name: str, alias: str, version) -> str:
    """Point an alias (champion, challenger, …) at a version: models:/<name>@<alias> then loads it.
    An alias already on another version moves."""
    from .services import ApiError
    alias = (alias or "").strip()
    if not ALIAS_RE.match(alias) or alias.lower() == "latest" or re.match(r"^[vV]\d+$", alias):
        raise ApiError("An alias of letters, digits, _ and -, e.g. champion (not latest or v1, v2, …).")
    version = await _version(pid, name, version)
    await _api(pid, "POST", "registered-models/alias", json={"name": name, "alias": alias, "version": version})
    return version


async def remove_alias(pid: str, name: str, alias: str) -> None:
    from .services import ApiError
    m = next((m for m in await models(pid) if m["name"] == name), None)
    if m is None:
        raise ApiError("Model not found in this workspace.")
    if not any(a.get("alias") == alias for a in m.get("aliases") or []):
        raise ApiError(f"{name} has no alias {alias!r}.")
    await _api(pid, "DELETE", "registered-models/alias", json={"name": name, "alias": alias})


async def delete_workspace(pid: str) -> list[str]:
    """A deleted workspace takes its experiments and models with it, then the MLflow workspace."""
    gone = []
    for m in await models(pid):
        await _api(pid, "DELETE", "registered-models/delete", json={"name": m["name"]})
        gone.append(f"model {m['name']}")
    for e in await experiments(pid):
        await _api(pid, "POST", "experiments/delete", json={"experiment_id": e["experiment_id"]})
        gone.append(f"experiment {e['name']}")
    kept = await _deleted_experiments(pid)
    _ensured.discard(workspace_name(pid))
    if kept or not await _drop_workspace(pid):
        # MLflow keeps deleted experiments until garbage collection (mlflow-gc, after a day) and refuses until then, with
        # an error in its log: retry_deletions() does it once it's empty
        from . import db
        db.x("insert or ignore into mlflow_pending_delete values (?,?)", pid, time.time())
    return gone


async def _deleted_experiments(pid: str) -> bool:
    """Whether MLflow still keeps experiments deleted here (just now, or by somebody earlier today)."""
    try:
        return bool((await _api(pid, "POST", "experiments/search", json={"max_results": 1, "view_type": "DELETED_ONLY"})).get("experiments"))
    except (httpx.HTTPError, HTTPException):
        return False


async def _drop_workspace(pid: str) -> bool:
    r = await _client.delete(f"/mlflow/api/3.0/mlflow/workspaces/{workspace_name(pid)}")
    return r.status_code < 400 or r.status_code == 404


# mlflow-gc purges deleted experiments once they're a day old (GC_OLDER_THAN 1d, every hour): before that MLflow can only
# refuse to drop the workspace, and logs an error and a 500 each time. So: first try after a day and an hour.
GC_WAIT = 25 * 3600
STUCK = 3 * 86400        # still there after this: something else keeps it (said once a day)


async def retry_due(now: float | None = None) -> list[str]:
    """One pass: drop the MLflow workspaces of deleted Studio workspaces that mlflow-gc has had time to empty."""
    from . import db
    now = now or time.time()
    removed = []
    for row in db.q("select project_id, since from mlflow_pending_delete"):
        pid, age = row["project_id"], now - row["since"]
        if age < GC_WAIT:
            continue
        try:
            ok = await _drop_workspace(pid)
        except httpx.HTTPError:
            continue
        if ok:
            db.x("delete from mlflow_pending_delete where project_id=?", pid)
            print(f"studio: MLflow workspace {workspace_name(pid)} removed", flush=True)
            removed.append(pid)
        elif age > STUCK and int(age // 3600) % 24 == 0:
            print(f"studio: MLflow workspace {workspace_name(pid)} of a deleted workspace still isn't empty after "
                  f"{int(age // 86400)} days (mlflow-gc should have emptied it): look at its experiments and models", flush=True)
    return removed


async def retry_deletions():
    """Hourly: retry_due()."""
    import asyncio
    while True:
        await asyncio.sleep(3600)
        await retry_due()


def ui(fragment: str) -> str:
    return f"https://{config.DOMAIN}/mlflow/#{fragment}"
