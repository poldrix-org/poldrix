"""Real-time endpoints of registered ML models (Fabric: ML model endpoints).

A contributor turns on an endpoint for a model version; anyone in the workspace who may read (viewers and up, not readers)
then gets predictions: Studio's model page, POST /api/v1/models/<workspace>/<model>/predict (a personal access token or a
Keycloak token), and MCP `predict`. Predictions come from the `models` service (images/models/runner.py): no network, a
process and user of its own per loaded model. On demand: the first prediction after a while loads the model (Studio fetches
its files from MLflow into the shared volume, the runner copies them where only that model's user can read them); at most two
are loaded at a time (the one used longest ago makes room), and one unused for 30 minutes is unloaded.
"""
import asyncio
import json
import os
import re
import shutil
import time

from . import db
from .services import ApiError, Forbidden

DIR, SOCK = "/run/poldrix-models", "/run/poldrix-models/runner.sock"
MAX_ROWS, MAX_FILES, MAX_BYTES = 1000, 200, 512 * 2**20
WRITERS = ("admin", "member", "contributor")

SCHEMA = """
create table if not exists model_endpoints (id integer primary key autoincrement, project_id text, model text, version text,
  enabled integer default 1, by text, at real, used real, calls integer default 0, unique (project_id, model));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def of_workspace(pid: str) -> list[dict]:
    return db.q("select * from model_endpoints where project_id=? order by model collate nocase", pid)


def get(pid: str, model: str) -> dict | None:
    r = db.q("select * from model_endpoints where project_id=? and model=?", pid, model)
    return r[0] if r else None


def _key(pid: str, model: str, version: str) -> str:
    return f"{pid}:{model}:{version}"


def _folder(key: str) -> str:
    import hashlib                                    # (a hash too: "a b" and "a_b" are two models)
    return f"{DIR}/models/{re.sub(r'[^A-Za-z0-9_.-]', '_', key)[:80]}-{hashlib.sha256(key.encode()).hexdigest()[:12]}"


async def _ask(req: dict, timeout: float = 150) -> dict:
    """One request to the runner (a line out, a line back)."""
    try:
        r, w = await asyncio.wait_for(asyncio.open_unix_connection(SOCK, limit=64 * 2**20), 5)
    except (OSError, asyncio.TimeoutError):
        raise ApiError("The model service isn't running (models).") from None
    try:
        w.write(json.dumps(req, default=str).encode() + b"\n")
        await w.drain()
        line = await asyncio.wait_for(r.readline(), timeout)
    finally:
        w.close()
    if not line:
        raise ApiError("The model service didn't answer.")
    return json.loads(line)


async def _role(user, pid: str) -> str:
    from . import dataroles
    return await dataroles.role_of(user, pid)


async def enable(user, pid: str, model: str, version: str | int) -> dict:
    """An endpoint for this model version (another version replaces it; it's loaded on first use)."""
    from . import scoring
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up turn on model endpoints.")
    m = await scoring.model(pid, model)
    version = str(version or (m["versions"][0] if m["versions"] else ""))
    if not version.isdigit() or int(version) not in m["versions"]:
        raise ApiError(f"{model} has no version {version}: {', '.join(map(str, m['versions'])) or 'none yet'}.")
    old = get(pid, model)
    if old:
        if old["version"] != version:
            await _unload(_key(pid, model, old["version"]))
        db.x("update model_endpoints set version=?, enabled=1, by=?, at=? where id=?", version, user.username, time.time(), old["id"])
    else:
        db.x("insert into model_endpoints (project_id, model, version, by, at) values (?,?,?,?,?)", pid, model, version, user.username, time.time())
    return get(pid, model)


async def disable(user, pid: str, model: str) -> dict:
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up turn off model endpoints.")
    e = get(pid, model)
    if not e:
        raise ApiError("That model has no endpoint.")
    await _unload(_key(pid, model, e["version"]))
    db.x("delete from model_endpoints where id=?", e["id"])
    return {"model": model, "off": True}


async def _unload(key: str):
    try:
        await _ask({"unload": key}, 30)
    except Exception:                                # noqa: BLE001 — not running: nothing loaded
        pass
    shutil.rmtree(_folder(key), ignore_errors=True)


async def _fetch(pid: str, model: str, version: str, folder: str):
    """The version's files from MLflow into the shared volume (MLflow 3 logged models, or runs:/…)."""
    from . import ml
    await ml.ensure_workspace(pid)
    H = {"X-MLFLOW-WORKSPACE": ml.workspace_name(pid)}
    mv = (await ml._api(pid, "GET", "model-versions/get", params={"name": model, "version": version}))["model_version"]
    src = mv.get("source") or ""
    if src.startswith("models:/"):
        r = await ml._client.get(f"/mlflow/api/2.0/mlflow/logged-models/{src.split('/', 2)[-1]}", headers=H)
        if r.status_code != 200:
            raise ApiError("MLflow doesn't know this model's files.")
        uri = r.json()["model"]["info"]["artifact_uri"]
    elif src.startswith("runs:/"):
        run_id, _, sub = src[6:].partition("/")
        r = await ml._client.get("/mlflow/api/2.0/mlflow/runs/get", params={"run_id": run_id}, headers=H)
        if r.status_code != 200:
            raise ApiError("MLflow doesn't know this model's run.")
        uri = r.json()["run"]["info"]["artifact_uri"].rstrip("/") + "/" + sub
    else:
        uri = src
    if not uri.startswith("mlflow-artifacts:/"):
        raise ApiError("This model's files aren't in the platform's MLflow.")
    import posixpath
    import urllib.parse
    raw = uri.split("mlflow-artifacts:/", 1)[1]
    base = posixpath.normpath(urllib.parse.unquote(raw)).strip("/")
    if any(x in raw for x in ("..", "%", "?", "#", "\\")) or base != raw.strip("/") or not base.startswith(f"workspaces/{ml.workspace_name(pid)}/"):
        raise ApiError("This model's files belong to another workspace (or the path is odd).")
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder, exist_ok=True)
    total, n = 0, 0

    async def walk(rel: str, depth: int = 0):
        nonlocal total, n
        if depth > 8:
            raise ApiError("This model's folders go too deep.")
        r = await ml._client.get("/mlflow/api/2.0/mlflow-artifacts/artifacts", params={"path": f"{base}/{rel}".rstrip("/")}, headers=H)
        for f in r.json().get("files", []):
            p = f"{rel}/{f['path'].rsplit('/', 1)[-1]}".strip("/")
            if ".." in p.split("/"):
                continue
            if f.get("is_dir"):
                n += 1
                await walk(p, depth + 1)
                continue
            n += 1
            if n > MAX_FILES:
                raise ApiError("This model is too big for an endpoint (over 200 files).")
            os.makedirs(os.path.dirname(f"{folder}/{p}"), exist_ok=True)
            async with ml._client.stream("GET", f"/mlflow/api/2.0/mlflow-artifacts/artifacts/{base}/{p}", headers=H) as resp:
                if resp.status_code != 200:
                    raise ApiError(f"MLflow wouldn't give {p}.")
                with open(f"{folder}/{p}", "wb") as out:
                    async for chunk in resp.aiter_bytes():
                        total += len(chunk)                # (what comes, not what was listed)
                        if total > MAX_BYTES:
                            raise ApiError("This model is too big for an endpoint (over 512 MB).")
                        out.write(chunk)
    await walk("")
    if not os.path.exists(f"{folder}/MLmodel"):
        raise ApiError("That isn't an MLflow model (no MLmodel file).")


_loading: dict[str, asyncio.Lock] = {}


async def predict(user, pid: str, model: str, rows) -> dict:
    """Predictions for rows ([{column: value}] or {"columns", "data"}), as someone who may read the workspace."""
    role = await _role(user, pid)
    if role not in (*WRITERS, "viewer"):
        raise Forbidden("Readers don't call model endpoints; viewers and up do.")
    e = get(pid, model)
    if not e or not e["enabled"]:
        raise ApiError(f"{model} has no endpoint: a contributor turns it on on the model's page.")
    if isinstance(rows, dict) and "columns" in rows and "data" in rows:            # (MLflow's dataframe_split)
        if not isinstance(rows["columns"], list) or not isinstance(rows["data"], list) or not all(isinstance(r, list) for r in rows["data"]):
            raise ApiError("dataframe_split: {\"columns\": […], \"data\": [[…], …]}.")
        rows = [dict(zip(rows["columns"], r)) for r in rows["data"]]
    if not isinstance(rows, list) or not rows or not all(isinstance(r, dict) for r in rows):
        raise ApiError("rows: a list of {column: value}, or {\"columns\": […], \"data\": [[…], …]}.")
    if len(rows) > MAX_ROWS:
        raise ApiError(f"At most {MAX_ROWS} rows a call.")
    key = _key(pid, model, e["version"])
    t0 = time.time()
    out = await _ask({"predict": key, "rows": rows})
    loaded_now = False
    if out.get("not_loaded"):
        lock = _loading.setdefault(key, asyncio.Lock())
        async with lock:                              # (one load at a time per model; the others wait for it)
            out = await _ask({"predict": key, "rows": rows})
            if out.get("not_loaded"):
                from . import scoring                     # (the version still there: a model deleted in MLflow, or remade, isn't served stale)
                try:
                    have = (await scoring.model(pid, model))["versions"]
                except ApiError:
                    have = []
                if int(e["version"]) not in have:
                    db.x("delete from model_endpoints where id=?", e["id"])
                    raise ApiError(f"{model} version {e['version']} is gone from MLflow: its endpoint is off now.")
                folder = _folder(key)
                await _fetch(pid, model, e["version"], folder)
                loaded = await _ask({"load": key, "dir": folder}, 180)
                shutil.rmtree(folder, ignore_errors=True)            # (the runner has its own copy now)
                if not loaded.get("loaded"):
                    raise ApiError(loaded.get("error") or "The model didn't load.")
                loaded_now = True
                out = await _ask({"predict": key, "rows": rows})
    if not isinstance(out, dict) or out.get("error") or "predictions" not in out:
        raise ApiError(str(out.get("error") if isinstance(out, dict) else "") or "The model service answered something else.")
    if not get(pid, model):                           # (turned off while it loaded: unloaded again)
        await _unload(key)
    db.x("update model_endpoints set used=?, calls=calls+1 where id=?", time.time(), e["id"])
    return {"model": model, "version": e["version"], "predictions": out.get("predictions"), "ms": int((time.time() - t0) * 1000),
            "loaded_now": loaded_now}


async def status() -> list[str]:
    """What's loaded now (keys)."""
    try:
        return (await _ask({"ping": True}, 10)).get("loaded", [])
    except ApiError:
        return []


async def forget_workspace(pid: str):
    for e in of_workspace(pid):
        await _unload(_key(pid, e["model"], e["version"]))
    db.x("delete from model_endpoints where project_id=?", pid)
