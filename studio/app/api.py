"""Bearer-token API used by JupyterLab's contents manager (images/notebook/poldrix_contents.py).

The caller's Keycloak token is verified here and then used, unchanged, for the
Lakekeeper calls that decide access — so this API grants nothing by itself."""
import json
import time
import re

import jwt
from fastapi import APIRouter, Depends, HTTPException, Request, Response

import hmac

from . import config, db, nbstore, pipelines as pl
from .auth import User, bearer_ended
from . import services as svc
from .services import ApiError, workspaces

router = APIRouter(prefix="/api/v1")
_jwks = jwt.PyJWKClient(f"{config.REALM}/certs", cache_keys=True, lifespan=3600)


def _verify(request: Request) -> tuple[str, dict]:
    auth = request.headers.get("authorization", "")
    if not auth.lower().startswith("bearer "):
        raise HTTPException(401, "bearer token required")
    tok = auth[7:]
    try:
        key = _jwks.get_signing_key_from_jwt(tok).key
        claims = jwt.decode(tok, key, algorithms=["RS256"], issuer=config.ISSUER,
                            options={"verify_aud": False, "require": ["exp", "sub"]})
    except jwt.PyJWTError as e:
        raise HTTPException(401, f"invalid token: {e}")
    # only tokens issued to the apps that call Studio: Studio itself, notebooks (JupyterHub) and
    # pipeline runs (workspace identities) -- not tokens minted for other relying parties
    azp = claims.get("azp", "")
    if azp not in ("studio", "jupyterhub") and not re.fullmatch(r"ws-[0-9a-f-]{36}", azp):
        raise HTTPException(401, "token not issued for Studio")
    # (a person disabled, or a role taken away, since it was issued: Keycloak's sign-out can't call a token back)
    if bearer_ended(claims):
        raise HTTPException(401, "token ended: the account was disabled or signed out everywhere since; sign in again")
    return tok, claims


async def bearer_user(request: Request) -> User:
    from . import audit
    tok, claims = _verify(request)
    user = User(sid="", sub=claims["sub"], username=claims.get("preferred_username", claims["sub"]),
                name=claims.get("name", ""), token=tok)
    audit.seen(user)
    from . import platformalerts
    platformalerts.seen(user)                 # (an admin working only through the API or MCP is one too)
    return user


async def _workspace(user: User, pid: str, write=False):
    can_read, can_write = await nbstore.access(user, pid)
    if not can_read:
        raise HTTPException(404, "workspace not found")
    if write and not can_write:
        raise HTTPException(403, "read-only: you are a viewer in this workspace")
    return can_write


@router.post("/ai/functions")
async def ai_functions(body: dict, user: User = Depends(bearer_user)):
    """AI functions in notebooks (aifunctions.py): one function over a few texts, as the person."""
    from . import aifunctions
    from .services import ApiError
    try:
        return {"results": await aifunctions.run(user, str(body.get("function") or ""), body.get("texts"), body.get("options") or {})}
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.get("/openlineage/key")
async def openlineage_key(user: User = Depends(bearer_user)):
    """The key this person's (or workspace identity's) Spark sessions send lineage with."""
    from . import openlineage
    key, exp = openlineage.key_for(user.username)
    return {"key": key, "expires": exp, "endpoint": "/api/v1/openlineage"}


@router.get("/workspaces")
async def list_workspaces(user: User = Depends(bearer_user)):
    wss = await svc.my_workspaces(user)
    folders = nbstore.folder_names(wss)
    out = []
    for w in wss:
        _, can_write = await nbstore.access(user, w["project-id"])
        out.append({"id": w["project-id"], "name": w["project-name"], "aliases": svc.aliases(w["project-id"]),
                    "folder": folders[w["project-id"]], "writable": can_write})
    return out


@router.get("/lakehouses")
async def list_lakehouses(shared: bool = False, user: User = Depends(bearer_user)):
    """Lakehouses in the workspaces the caller can see, in one call (poldrix.lakehouses(): before
    this it asked Lakekeeper about every workspace in turn, on every Spark session start).
    shared: also the lakehouses of tables other workspaces share with theirs ("shared": [schema.table, …]),
    so Spark can read those tables (the catalog gives out only them, and none with row or column rules)."""
    from . import config as cfg, lakefiles, sharing
    names = {w["project-id"]: w["project-name"] for w in await workspaces(user)}
    out = [{"workspace": names[r["project_id"]], "project_id": r["project_id"], "lakehouse": r["catalog"],
            "warehouse_id": r["warehouse_id"]}
           for r in db.q("select catalog, project_id, warehouse_id from lakehouses order by catalog")
           if r["project_id"] in names]
    if lakefiles.DEFAULT_PROJECT in names:
        out += [{"workspace": names[lakefiles.DEFAULT_PROJECT], "project_id": lakefiles.DEFAULT_PROJECT,
                 "lakehouse": c, "warehouse_id": None} for c in cfg.STATIC_CATALOGS]
    if shared:
        seen, extra = {x["lakehouse"]: x for x in out}, {}     # (a shared table's workspace may be listed already: its grant shows it)
        for p in names:
            for s in sharing.shared_with(p):
                if s["project_id"] == p:
                    continue
                e = seen.get(s["catalog"]) or extra.setdefault(s["catalog"], {"workspace": "", "project_id": s["project_id"], "lakehouse": s["catalog"],
                                                                              "warehouse_id": s["warehouse_id"]})
                e.setdefault("shared", [])
                if (t := f"{s['schema_name']}.{s['table_name']}") not in e["shared"]:
                    e["shared"].append(t)
        out += list(extra.values())
    return out


@router.get("/workspaces/{pid}/variables")
async def workspace_variables(pid: str, user: User = Depends(bearer_user)):
    """The workspace's variable libraries in their active sets (notebookutils.variableLibrary)."""
    from . import variables
    await _workspace(user, pid)
    return variables.resolved(pid)


@router.get("/workspaces/{pid}/functions")
async def workspace_functions(pid: str, user: User = Depends(bearer_user)):
    """The workspace's user data functions (notebookutils.udf)."""
    from . import udf
    await _workspace(user, pid)
    return [{"name": x["name"], "functions": x["functions"]} for x in udf.list_for(pid)]


@router.post("/workspaces/{pid}/functions/{name}/{function}")
async def call_function(pid: str, name: str, function: str, body: dict, user: User = Depends(bearer_user)):
    """A call of a user data function, as the caller: {"result", "log", "ms"} or {"error", …}."""
    from . import audit, udf, writeback
    await _workspace(user, pid)
    try:
        await writeback.not_directly(user, pid, x := udf.find(pid, name), function)
        out = await udf.run(user, pid, x, function, body.get("parameters"), "pipeline" if body.get("via") == "pipeline" else "notebook")
    except ApiError as e:
        raise HTTPException(400, str(e))
    if "error" in out:
        audit.failed(out["error"][:200])
    return out


@router.get("/workspaces/{pid}/files")
async def list_files(pid: str, user: User = Depends(bearer_user)):
    writable = await _workspace(user, pid)
    return {"writable": writable, "files": await nbstore.list_files(pid)}


@router.get("/workspaces/{pid}/files/{name}")
async def get_file(pid: str, name: str, user: User = Depends(bearer_user)):
    await _workspace(user, pid)
    try:
        data, last_modified = await nbstore.read(pid, name)
    except FileNotFoundError:
        raise HTTPException(404, "no such file")
    data = await nbstore.for_reader(user, pid, name, data)
    return Response(data, media_type="application/octet-stream",
                    headers={"X-Last-Modified": last_modified, "ETag": f'"{nbstore.etag(data)}"'})


@router.put("/workspaces/{pid}/files/{name}")
async def put_file(pid: str, name: str, request: Request, user: User = Depends(bearer_user)):
    """Store a file. With If-Match (the ETag of the copy the writer started from) only if nobody
    saved another version since: else 412, and the writer reloads instead of overwriting it."""
    await _workspace(user, pid, write=True)
    try:
        return await nbstore.write(pid, name, request.stream(), by=user.username,       # size: limits.BodyLimit
                                   if_match=request.headers.get("if-match"))
    except nbstore.Conflict:
        raise HTTPException(412, f"Not saved: {name} was changed elsewhere (another tab, Studio or MCP) since "
                                 "you opened it. Copy your changes, reload the notebook, then add them again; "
                                 "Versions has both copies of anything saved.")


@router.delete("/workspaces/{pid}/files/{name}", status_code=204)
async def delete_file(pid: str, name: str, user: User = Depends(bearer_user)):
    await _workspace(user, pid, write=True)
    from . import recycle
    await recycle.file(pid, name, user)


@router.post("/workspaces/{pid}/files/{name}/rename", status_code=204)
async def rename_file(pid: str, name: str, body: dict, user: User = Depends(bearer_user)):
    await _workspace(user, pid, write=True)
    to = body.get("to")
    if not isinstance(to, str) or not to.strip():
        raise HTTPException(400, 'Say the new name: {"to": "<name>"}.')
    try:
        await nbstore.rename(pid, name, to)
    except FileNotFoundError:
        raise HTTPException(404, "no such file")
    except nbstore.NameTaken as e:
        raise HTTPException(409, str(e))
    if to != name:
        from . import items
        await items.file_renamed(pid, name, to)



# ── pipelines ──
@router.get("/lakehouses/{catalog}/files-credentials")
async def files_credentials(catalog: str, write: bool = False, attached: str = "", user: User = Depends(bearer_user)):
    """Short-lived S3 credentials for one lakehouse's Files/ (read; write for contributors).
    `attached`: other lakehouses (comma-separated) a notebook attached: their Files too, read or
    read + write as the person may (ones they can't read are left out)."""
    return await files_credentials_for(user, catalog, write, attached)


async def files_credentials_for(user: User, catalog: str, write: bool = False, attached: str = "") -> dict:
    """(also rest.py: the same for a personal access token, e.g. poldrix creds for rclone on a desktop)"""
    from . import lakefiles
    pid = lakefiles.project_of(catalog)
    if pid is None:
        raise HTTPException(404, "no such lakehouse")
    can_read, can_write = await nbstore.access(user, pid)
    if not can_read or (write and not can_write):
        raise HTTPException(403, "no access to this lakehouse's files" if not can_read else "you may read this lakehouse's files, not change them")
    from . import dataroles, shortcuts
    scope = await dataroles.files_scope(user, pid, catalog)
    if scope is not None and not scope:
        raise HTTPException(403, "readers get Files credentials for the folders their data access roles give, and none give any here")
    extra = []                 # internal Files shortcuts: read access to their sources, if the person has it
    for path, src in shortcuts.read_prefixes(catalog):
        if not dataroles.in_scope(path, scope):
            continue
        spid = lakefiles.project_of(src)
        if spid and (await nbstore.access(user, spid))[0] and await dataroles.files_scope(user, spid, src) is None:
            sc = shortcuts.get(catalog, "files", path)
            prefix = lakefiles.lakehouse_key(spid, src) + "/Files/"
            sub = sc["source"].get("path", "")
            extra.append({"path": path, "prefix": prefix + (sub + "/" if sub else "")})
    also = []
    for other in dict.fromkeys(a.strip() for a in attached.split(",")[:20] if a.strip()):
        opid = lakefiles.project_of(other)
        if other == catalog or opid is None:
            continue
        r, w = await nbstore.access(user, opid)
        if r and await dataroles.files_scope(user, opid, other) is None:      # (a reader there: not attached whole)
            also.append({"lakehouse": other, "prefix": lakefiles.lakehouse_key(opid, other) + "/Files/",
                         "write": bool(w and write)})
    return await lakefiles.files_credentials(pid, catalog, write, user.username or user.sub, extra, also, only=scope)


@router.post("/connections/{pid}/{name}/query")
async def connection_query(pid: str, name: str, body: dict, user: User = Depends(bearer_user)):
    """A workspace connection used from code (poldrix.connection(name).query(...)): the statement runs here with the stored login,
    the password never leaves Studio. Contributors and up; audited."""
    from . import connections as cn
    try:
        return await cn.query(user, pid, name, str(body.get("sql") or ""), body.get("params"), int(body.get("max_rows") or 10_000))
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.post("/connections/{pid}/{name}/request")
async def connection_request(pid: str, name: str, body: dict, user: User = Depends(bearer_user)):
    """A REST API or secret connection used from code (poldrix.connection(name).request(...)): the request goes out from here with
    the stored credentials, only to the connection's own address, and the credentials never come back. body: method, path,
    params, headers, json (any JSON) or data (text) or data_base64, timeout (seconds, up to 300), auth (a secret connection's:
    where its value goes). Contributors and up; audited. The API's answer, whatever its status: {status, reason, headers,
    text or base64}."""
    import base64
    from . import connections as cn
    try:
        data = None
        if body.get("data_base64") is not None:
            try:
                data = base64.b64decode(str(body["data_base64"]), validate=True)
            except ValueError:
                raise ApiError("data_base64: base64 text.") from None
        elif body.get("data") is not None:
            data = str(body["data"]).encode()
        timeout = body.get("timeout")
        return await cn.request(user, pid, name, str(body.get("method") or "GET"), str(body.get("path") or "/"), body.get("params"),
                                body.get("headers"), body["json"] if "json" in body else cn._NO_BODY, data,
                                int(timeout) if isinstance(timeout, (int, float)) else cn.HTTP_SECONDS,
                                str(body["auth"]) if body.get("auth") else None)
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.post("/functions/{pid}/{item}/{function}")
async def call_function_at_address(pid: str, item: str, function: str, body: dict | None = None, user: User = Depends(bearer_user)):
    """A user data function's own address (Fabric: a function's public URL): its arguments as a JSON object, an access token;
    as the caller, who must see the workspace (readers too: what it reads is checked as them)."""
    from . import udf, writeback
    if not (await nbstore.access(user, pid))[0]:
        raise HTTPException(404, "no such workspace")
    try:
        x = udf.find(pid, item)
        await writeback.not_directly(user, pid, x, function)
        out = await udf.run(user, pid, x, function, body if body is not None else {}, "api")
    except ApiError as e:
        raise HTTPException(400, str(e))
    if out.get("error"):
        raise HTTPException(422, out["error"][:2000])
    return out


@router.post("/models/{pid}/{model}/predict")
async def model_predict(pid: str, model: str, body: dict, user: User = Depends(bearer_user)):
    """A model endpoint's predictions (endpoints.py): {"rows": [{column: value}, …]} or MLflow's {"dataframe_split": {"columns",
    "data"}}; viewers and up of the workspace, with a personal access token or a Keycloak token."""
    from . import endpoints
    if not (await nbstore.access(user, pid))[0]:
        raise HTTPException(404, "no such workspace")
    rows = body.get("rows") if isinstance(body, dict) else None
    if rows is None and isinstance(body, dict):
        rows = body.get("dataframe_split") or body.get("dataframe_records") or body.get("inputs")
    try:
        return await endpoints.predict(user, pid, model, rows)
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.post("/lakehouses/{catalog}/quality/run")
async def run_quality(catalog: str, body: dict, user: User = Depends(bearer_user)):
    """A pipeline's Quality checks step (or a script): checks a table, or all with checks."""
    from . import lakefiles, quality
    pid = lakefiles.project_of(catalog)
    if pid is None or not (await nbstore.access(user, pid))[0]:
        raise HTTPException(404, "no such lakehouse")
    if not (await nbstore.access(user, pid))[1]:
        raise HTTPException(403, "viewers can't run checks")
    try:
        target, unmade = str(body.get("target") or ""), ""
        if target and body.get("mode") == "warn":            # (a copy job's new table: its first checks)
            from . import copyjobs
            unmade = await copyjobs.make_checks(user, pid, catalog, target)
        try:
            tables = await quality.run_lakehouse(pid, catalog, target, user, "pipeline", user.username or "")
        except quality.NoChecks as e:
            if body.get("mode") != "warn":
                raise
            # (in warn mode a step with nothing left to check warns and goes on: its tables may have moved to another workspace)
            return {"tables": [], "warning": unmade or f"{e} Nothing was checked."}
        if body.get("mode") == "quarantine" and target and any(not c["ok"] for t in tables for c in t["checks"]):
            q = await quality.quarantine(user, pid, catalog, target)
            if any(q["moved"].values()):
                tables = await quality.run_lakehouse(pid, catalog, target, user, "pipeline", user.username or "")
            return {"tables": tables, "quarantine": q}
        return {"tables": tables}
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.post("/workspaces/{pid}/semantic-models/{mid}/publish")
async def republish_model(pid: str, mid: int, body: dict, user: User = Depends(bearer_user)):
    """A pipeline's Refresh semantic model step (or a script): the model published again, where it was last published (or in
    body's lakehouse and schema): its views follow its definition and the tables' columns, reports get its measures as they are now."""
    from . import semantic
    if not (await nbstore.access(user, pid))[0]:
        raise HTTPException(404, "no such workspace")
    if not (await nbstore.access(user, pid))[1]:
        raise HTTPException(403, "viewers can't publish semantic models")
    try:
        x = semantic.get(pid, mid)
        lh, schema = str(body.get("lakehouse") or x.get("lakehouse") or ""), str(body.get("schema") or x.get("schema_name") or "")
        if not (lh and schema):
            raise ApiError(f"{x['name']} isn't published yet: publish it once, or give a lakehouse and a schema.")
        out = {"model": x["name"], "lakehouse": lh, "schema": schema, **await semantic.publish(user, pid, mid, lh, schema)}
    except ApiError as e:
        raise HTTPException(400, str(e))
    from . import audit
    audit.record(user.username, user.sub, "api", "Published a semantic model", pid, f"{out['model']} in {lh}.{schema}"[:300], True, {"views": len(out["views"])})
    return out


@router.post("/lakehouses/{catalog}/delete")
async def delete_data(catalog: str, body: dict, user: User = Depends(bearer_user)):
    """A pipeline's Delete step (or a script): files, or a table's rows."""
    from . import audit, lakefiles
    pid = lakefiles.project_of(catalog)
    if pid is None or not (await nbstore.access(user, pid))[0]:
        raise HTTPException(404, "no such lakehouse")
    if not (await nbstore.access(user, pid))[1]:
        raise HTTPException(403, "viewers can't delete")
    what, days = str(body.get("what") or ""), str(body.get("days", "0"))         # (an empty one is refused: it isn't "all")
    if not re.fullmatch(r"\d{1,4}", days):
        raise HTTPException(400, "Delete: a number of days (0 to 9999).")
    try:
        n = await lakefiles.delete_step(user, pid, catalog, what, int(days))
    except ApiError as e:
        audit.record(user.username, user.sub, "api", "Deleted data", pid, f"{catalog}: {what}"[:300], False, {"error": str(e)[:200]})
        raise HTTPException(400, str(e))
    audit.record(user.username, user.sub, "api", "Deleted data", pid, f"{catalog}: {what}"[:300], True, {"deleted": n, "days": days})
    return {"deleted": n}


@router.post("/lakehouses/{catalog}/ai-transform")
async def ai_transform(catalog: str, body: dict, user: User = Depends(bearer_user)):
    """A pipeline's AI transform step (aitransform.py): the next new files of a folder through an AI function into a table."""
    from . import aitransform, lakefiles
    pid = lakefiles.project_of(catalog)
    if pid is None or not (await nbstore.access(user, pid))[0]:
        raise HTTPException(404, "no such lakehouse")
    if not (await nbstore.access(user, pid))[1]:
        raise HTTPException(403, "viewers can't write tables")
    try:
        budget = max(1, min(int(body.get("budget") or aitransform.PER_CALL), aitransform.PER_CALL))
        return await aitransform.run(user, pid, catalog, str(body.get("source") or ""), str(body.get("target") or ""),
                                     str(body.get("function") or ""), body.get("options") or {}, budget)
    except (ApiError, ValueError) as e:
        raise HTTPException(400, str(e))


@router.post("/workspaces/{pid}/eventhouse/sql")
async def eventhouse_sql(pid: str, body: dict, user: User = Depends(bearer_user)):
    """A pipeline's Eventhouse step (or a script): one statement."""
    from . import realtime as rt
    write = await _workspace(user, pid)
    if rt.info(pid) is None:
        raise HTTPException(400, "Real-time isn't enabled in this workspace.")
    try:
        from . import dataroles
        await dataroles.no_eventhouse(user, pid)
        cols, rows = await rt.sql(pid, write, str(body.get("sql") or ""), limit=1000)
    except ApiError as e:
        raise HTTPException(400, str(e))
    return Response(json.dumps({"columns": cols, "rows": [list(r) for r in rows]}, default=str), media_type="application/json")


@router.post("/lakehouses/{catalog}/lake-views/sql")
async def lake_view_sql(catalog: str, body: dict, user: User = Depends(bearer_user)):
    """A materialized lake view statement (CREATE / REFRESH / DROP MATERIALIZED LAKE VIEW[S]) from
    a notebook's Spark SQL or a pipeline's SQL step. It runs on Trino as the caller. body.dialect: what the
    statement is written in, "spark" (notebooks, the default) or "trino" (pipeline SQL steps)."""
    from . import lakefiles, lakeviews
    if lakefiles.project_of(catalog) is None:
        raise HTTPException(404, "no such lakehouse")
    sql = str(body.get("sql", ""))
    if not lakeviews.is_statement(sql):
        raise HTTPException(400, "not a materialized lake view statement")
    try:
        cols, rows = await lakeviews.execute(user, sql, catalog, dialect=str(body.get("dialect") or "spark"))
    except ApiError as e:
        raise HTTPException(400, str(e))
    return {"columns": cols, "rows": rows}


@router.get("/connections/{name}")
async def connection_for_run(name: str, request: Request, run_id: str):
    """A connection's credentials, only for a pipeline run (as its workspace identity) that uses
    it, and only for the run process itself: it must present the run's connection key, which user
    code in the run (sandboxed notebooks and scripts) never gets."""
    from . import connections
    _, claims = _verify(request)
    owner = pl.run_owner(run_id)
    if not owner or claims.get("azp") != owner["client_id"]:
        raise HTTPException(403, "only the workspace identity of a running pipeline")
    if not pl.connection_key_ok(run_id, request.headers.get("x-poldrix-connection-key", "")):
        raise HTTPException(403, "only the pipeline run itself (Copy / Mirror steps) may read connections")
    _going(run_id)
    p = pl.get(owner["project_id"], owner["pipeline_id"])
    used = p["steps"] + [s for x in pl.reachable(owner["project_id"], p["steps"]).values() for s in x["steps"]]     # (Run pipeline steps)
    if not connections.steps_use(used, name):
        raise HTTPException(403, "this pipeline doesn't use that connection")
    if connections.sqldb_own(name):                   # (a SQL database's own login: its mirror's steps only, never anybody's SQL)
        others = tuple({s_.get("kind") for s_ in pl.all_steps(used)} - set(connections.SQLDB_STEPS))
        if others and connections.steps_use(used, name, kinds=others):
            raise HTTPException(403, "a SQL database's own connection is only for its Mirror steps: another step of this pipeline names it")
    own = bool(db.q("select 1 from connections where project_id=? and name=?", owner["project_id"], name))
    if not own:                                       # (another workspace's, shared with this one: only Copy and Mirror steps, while it's shared)
        if not connections.shared_owner(owner["project_id"], name):
            raise HTTPException(403, "that connection isn't this workspace's, nor shared with it (any more)")
        if not connections.steps_use(used, name, kinds=connections.SHARED_STEPS):
            raise HTTPException(403, "a shared connection is only for Copy and Mirror steps")
        others = tuple({s_.get("kind") for s_ in pl.all_steps(used)} - set(connections.SHARED_STEPS))
        if others and connections.steps_use(used, name, kinds=others):     # (the secret goes to the whole run: no other step may name it)
            raise HTTPException(403, "a shared connection is only for Copy and Mirror steps: another step of this pipeline names it")
    out = connections.get_usable(owner["project_id"], name, with_secret=True)
    if out.get("kind") in ("postgres", "mysql"):      # (the run connects as Studio does: certificate checked unless saved otherwise)
        out["tls_verify"] = not connections.tls_unverified(out)
    from . import sqldb
    if sqldb.by_connection(owner["project_id"], name):
        out["changes_via"] = "studio"                 # (a SQL database: Studio keeps its slot)
    from . import datagov, sourceguard
    names = await datagov.workspace_names()           # (what its queries say about themselves, and the limits they keep to)
    out["label"] = sourceguard.label(pl.run_people(run_id)[0], f"pipeline:{p.get('name') or owner['pipeline_id']}", names.get(owner["project_id"], owner["project_id"]), run_id[:8])
    out["limits"] = sourceguard.of(out)
    return out


@router.post("/connections/{name}/turn/{op}")
async def connection_turn(name: str, op: str, body: dict, request: Request, run_id: str):
    """A run asks for its turn on a connection with limits (sourceguard.py), keeps it while it reads, and gives it back:
    the same checks as the connection itself. take: {"slot"}, or {"wait": true} when they're all taken, or {"closed": "18:00"}."""
    from . import sourceguard
    if op not in ("take", "keep", "free"):
        raise HTTPException(404, "take, keep or free")
    holder = f"run:{run_id}"
    if op != "take":                                  # (only this run's own: the slot's id is the run process's)
        if not pl.connection_key_ok(run_id, request.headers.get("x-poldrix-connection-key", "")):    # (no token: a long read outlives it)
            raise HTTPException(403, "only the pipeline run itself may")
        if op == "keep":
            return {"kept": sourceguard.keep(str(body.get("slot") or ""), holder)}
        sourceguard.free(str(body.get("slot") or ""), holder)
        return {"freed": True}
    c = await connection_for_run(name, request, run_id)
    limits = c["limits"]
    if until := sourceguard.closed(limits):
        return {"closed": until}
    if not limits.get("at_once"):
        return {"slot": ""}
    slot = sourceguard.take(c["project_id"], c["name"], limits["at_once"], holder)
    return {"slot": slot} if slot else {"wait": True}


@router.post("/connections/{name}/changes/{op}")
async def connection_changes(name: str, op: str, body: dict, request: Request, run_id: str):
    """A SQL database's mirror run asks for its changes (sqldb.changes): the same checks as the connection itself."""
    from . import connections, sqldb
    _, claims = _verify(request)
    owner = pl.run_owner(run_id)
    if not owner or claims.get("azp") != owner["client_id"]:
        raise HTTPException(403, "only the workspace identity of a running pipeline")
    if not pl.connection_key_ok(run_id, request.headers.get("x-poldrix-connection-key", "")):
        raise HTTPException(403, "only the pipeline run itself may")
    _going(run_id)
    p = pl.get(owner["project_id"], owner["pipeline_id"])
    used = p["steps"] + [s for x in pl.reachable(owner["project_id"], p["steps"]).values() for s in x["steps"]]
    if not connections.steps_use(used, name):
        raise HTTPException(403, "this pipeline doesn't use that connection")
    d = sqldb.by_connection(owner["project_id"], name)
    if d is None or op not in ("prepare", "create", "peek", "advance", "waiting"):
        raise HTTPException(404, "not a SQL database's connection")
    mine = {connections.slot_name(owner["project_id"], s) for s in pl.all_steps(used)
            if s.get("kind") == "mirror" and s.get("connection") == name and s.get("mode") in ("cdc", "stream")}
    if str(body.get("slot") or "") not in mine:       # (only the slots of this pipeline's own mirror steps on this connection)
        raise HTTPException(403, "not a slot of this pipeline's mirror")
    try:
        return await sqldb.changes(d, op, body)
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.post("/pipelines/redeem")
async def redeem(body: dict):
    """A run container exchanges its one-time code for a workspace-identity token."""
    try:
        return await pl.redeem(str(body.get("nonce", "")), str(body.get("run_id", "")))
    except ApiError as e:
        raise HTTPException(403, str(e))


@router.put("/pipelines/runs/{run_id}/outputs/{step}", status_code=204)
async def put_output(run_id: str, step: int, name: str, request: Request):
    """An executed notebook of the run, stored with it: by the run process itself while it runs (the identity's token alone,
    which user code in any run of the workspace holds, would let it replace other runs' outputs)."""
    owner = _run_itself(run_id, request)
    await pl.save_output(owner["project_id"], owner["pipeline_id"], run_id, step, name,
                         request.stream())                          # size: limits.BodyLimit


@router.get("/pipelines/runs/{run_id}/environments/{name}/{key}")
async def get_environment_copy(run_id: str, name: str, key: str, request: Request):
    """A named environment as an earlier run installed it (environments.py), for the run process itself."""
    from starlette.background import BackgroundTask
    from starlette.responses import StreamingResponse
    from . import environments
    owner = _run_itself(run_id, request)
    got = await environments.archive(owner["project_id"], name, key)
    if got is None:
        raise HTTPException(404, "not stored")
    chunks, close = got
    return StreamingResponse(chunks, media_type="application/gzip", background=BackgroundTask(close))


@router.put("/pipelines/runs/{run_id}/environments/{name}/{key}", status_code=204)
async def put_environment_copy(run_id: str, name: str, key: str, request: Request):
    from . import environments
    owner = _run_itself(run_id, request)
    await environments.keep_archive(owner["project_id"], name, key, request.stream())       # size: limits.BodyLimit


@router.get("/workspaces/{pid}/run-facts")
async def run_facts(pid: str, notebook: str = "", sha: str = "", ai: str = "", user: User = Depends(bearer_user)):
    """What an MLflow run records about its notebook, Git and the AI functions' model (environments.run_facts)."""
    from . import environments
    await _workspace(user, pid)
    return environments.run_facts(pid, notebook[:200], sha[:64], ai == "1")


LOG_GRACE = 60          # seconds after its end a run's last log lines and Spark advice are still taken (a cancel's last flush)


def _going(run_id: str, grace: float = 0):
    """The run is still going (or ended less than `grace` seconds ago): a run's key doesn't outlive it."""
    from . import runs
    r = runs.get(run_id)
    if r and (r["status"] in runs.ACTIVE or (grace and r["status"] in runs.ENDED and time.time() - (r["ended"] or 0) <= grace)):
        return
    raise HTTPException(403, "the run isn't running")


def _run_itself(run_id: str, request: Request, grace: float = 0) -> dict:
    """The run process of a pipeline run (identity token + connection key, which user code lacks), while it runs."""
    _, claims = _verify(request)
    owner = pl.run_owner(run_id)
    if not owner or claims.get("azp") != owner["client_id"] or \
            not pl.connection_key_ok(run_id, request.headers.get("x-poldrix-connection-key", "")):
        raise HTTPException(403, "only the pipeline run itself")
    _going(run_id, grace)
    return owner


@router.put("/pipelines/runs/{run_id}/record", status_code=204)
async def put_record(run_id: str, body: dict, request: Request):
    """What the run's steps ended as, for a rerun from the failed step."""
    _run_itself(run_id, request)
    pl.save_record(run_id, body)


@router.get("/pipelines/runs/{run_id}/copied")
async def copied(run_id: str, step: str, scope: str, request: Request):
    """What an "only what's new" copy step copied before."""
    return pl.copied(_run_itself(run_id, request)["pipeline_id"], step, scope)


@router.put("/pipelines/runs/{run_id}/copied", status_code=204)
async def put_copied(run_id: str, step: str, scope: str, body: dict, request: Request):
    pl.note_copied(_run_itself(run_id, request)["pipeline_id"], step, scope, body)


@router.post("/pipelines/runs/{run_id}/child")
async def child_pipeline(run_id: str, body: dict, request: Request):
    """A Run pipeline step: the other pipeline's steps, to execute inside this run."""
    import json
    owner = _run_itself(run_id, request)
    rows = db.q("select steps from run_nonces where run_id=?", run_id)       # only what this run's own steps lead to
    try:
        if body.get("dataflow"):                              # a Dataflow step: the dataflow's own pipeline
            df = pl.dataflow_pipeline(owner["project_id"], body["dataflow"])
            return pl.child_for_run(owner["project_id"], json.loads(rows[0]["steps"]), df["pipeline_id"], {})
        return pl.child_for_run(owner["project_id"], json.loads(rows[0]["steps"]), int(body.get("pipeline") or 0), body.get("parameters") or {})
    except (ApiError, ValueError) as e:
        raise HTTPException(400, str(e))


@router.post("/pipelines/runs/{run_id}/start-other")
async def start_other(run_id: str, body: dict, request: Request):
    """A Run pipeline step naming another workspace's pipeline: a run of its own there (pipelinegrants.py), when this run's own
    steps name it and that workspace still lets this one start it. Only the run id comes back."""
    import json
    from . import alerts, pipelinegrants as pg
    owner = _run_itself(run_id, request)
    target = str(body.get("target") or "")
    rows = db.q("select steps from run_nonces where run_id=?", run_id)
    if not pg.parse(target) or not any(s.get("kind") == "pipeline" and s.get("target") == target for s in pl.all_steps(json.loads(rows[0]["steps"]))):
        raise HTTPException(400, "this run has no step that runs that pipeline")
    other, ref = pg.parse(target)
    tags = await alerts._tags(run_id)
    chain = int(tags.get("poldrix/chain") or 0) if str(tags.get("poldrix/chain") or "0").isdigit() else 0
    me = db.q("select name from pipelines where id=?", owner["pipeline_id"])
    params = body.get("parameters") or {}
    if not isinstance(params, dict):
        raise HTTPException(400, "parameters as an object")
    values = {k: "" if v is None else v if isinstance(v, str) else json.dumps(v) for k, v in params.items()}
    try:
        return await pg.start(owner["project_id"], me[0]["name"] if me else "a pipeline", other, ref, values, {"poldrix/after-run": run_id}, chain, from_run=run_id)
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.get("/pipelines/runs/{run_id}/started/{other_run}")
async def started_status(run_id: str, other_run: str, request: Request):
    """How the run a Run pipeline step started in another workspace is doing: its status only."""
    from . import pipelinegrants as pg
    _run_itself(run_id, request)
    try:
        return {"status": await pg.status(run_id, other_run)}
    except ApiError as e:
        raise HTTPException(403, str(e))


@router.post("/pipelines/runs/{run_id}/alert")
async def alert_outcome(run_id: str, body: dict, request: Request):
    """An alert's run checked its condition: does it fire, and what happened (alerts.py)."""
    import json
    from . import alerts
    owner = _run_itself(run_id, request)
    rows = db.q("select steps from run_nonces where run_id=?", run_id)      # the steps Studio launched, not what the run says
    step = next((s for s in json.loads(rows[0]["steps"]) if s["kind"] == "alert" and s["name"] == body.get("step")), None)
    if step is None:
        raise HTTPException(400, "not an alert step of this run")
    return await alerts.outcome(owner["project_id"], owner["pipeline_id"], run_id, step, body)


@router.post("/pipelines/runs/{run_id}/stream", status_code=202)
async def stream_changes(run_id: str, body: dict, request: Request):
    """A mirror step "to an eventstream" (cdc.Stream) sends a database's changes: written to that step's eventstream of the
    run's own workspace (the step as Studio launched it, not as the run says)."""
    import json
    from . import realtime as rt
    owner = _run_itself(run_id, request)
    rows = db.q("select steps from run_nonces where run_id=?", run_id)
    step = next((s for s in json.loads(rows[0]["steps"]) if s["kind"] == "mirror" and s.get("mode") == "stream" and s["name"] == body.get("step")), None)
    if step is None:
        raise HTTPException(400, "not a mirror step to an eventstream of this run")
    info = rt.info(owner["project_id"])
    if info is None:
        raise HTTPException(400, "real-time is off in this workspace")
    events = body.get("events") or []
    if not isinstance(events, list) or len(events) > 20_000:
        raise HTTPException(400, "events: a list of at most 20,000")
    if step["target"] not in {t["short"] for t in await rt.topics(owner["project_id"])}:
        raise HTTPException(400, f"there's no eventstream {step['target']} in the workspace (deleted?): make it again, or point the mirror at another")
    n = await rt.produce_many(owner["project_id"], info["prefix"] + step["target"], [json.dumps(e, default=str) for e in events], key_field="table")
    return {"sent": n}


@router.post("/events", status_code=202)
@router.post("/events/{key}", status_code=202)
async def send_events(request: Request, response: Response, key: str = ""):
    """Events into an eventstream over HTTP, with a key that can only send to it (eventkeys.py). The key in the
    address (/events/<key>) still works, deprecated: every answer to it says so in its headers."""
    from . import eventkeys as ek
    said = dict(ek.DEPRECATED) if key else {}
    response.headers.update(said)
    k = ek.find(ek.key_of(request.headers, key))
    if k is None:
        raise HTTPException(401, "unknown or revoked key", headers={"WWW-Authenticate": "Bearer", **said})
    if key:
        ek.in_address(k)
    body = await request.body()                                              # size: limits.BodyLimit
    try:
        ek.allow(k["id"], len(body))
        return {"accepted": await ek.send(k, ek.parse(body, request.headers.get("content-type", "")))}
    except ek.TooFast as e:
        raise HTTPException(429, str(e), headers={"Retry-After": "1", **said})
    except ApiError as e:
        raise HTTPException(503 if str(e).startswith("not delivered") else 400, str(e), headers=said or None)


@router.get("/pipelines/runs/{run_id}/report")
async def report_for_run(run_id: str, request: Request, to: str = ""):
    """What a report subscription's run opens for one recipient (to; none: the first), and their short-lived token (subs.py)."""
    from . import subs
    owner = _run_itself(run_id, request)
    if not subs.is_sub(pl.get(owner["project_id"], owner["pipeline_id"])):
        raise HTTPException(403, "not a report subscription")
    try:
        return await subs.for_run(owner["pipeline_id"], to)
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.post("/pipelines/runs/{run_id}/report")
async def report_rendered(run_id: str, request: Request, errors: int = 0, to: str = ""):
    from . import subs
    owner = _run_itself(run_id, request)
    try:
        return await subs.deliver(owner["pipeline_id"], run_id, await request.body(), errors, to)
    except ApiError as e:
        raise HTTPException(400, str(e))


@router.post("/pipelines/runs/{run_id}/approvals")
async def ask_approval(run_id: str, body: dict, request: Request):
    """An Approval step asks (approvals.py)."""
    from . import approvals
    owner = _run_itself(run_id, request)
    starter, editor = pl.run_people(run_id)                   # (four eyes: whoever started it doesn't answer)
    try:
        a = await approvals.ask(owner, run_id, body, starter, editor)
    except ApiError as e:
        raise HTTPException(400, str(e))
    link = f"{config.PUBLIC_URL}/w/{owner['project_id']}/pipelines/{owner['pipeline_id']}/runs/{run_id}#approval-{a['id']}"
    return {"id": a["id"], "link": link, "approvers": json.loads(a["approvers"] or "[]"), "deadline": a["deadline"],
            "status": a["status"], "by": a.get("by"), "comment": a.get("comment")}     # (answered already: a run continued after a pause)


def _run_key(run_id: str, request: Request, grace: float | None = 0) -> dict:
    """The run process, by its connection key alone (a run may wait longer than its sign-in lasts), while it runs (grace:
    _going's; None: whatever its status, for its end)."""
    owner = pl.run_owner(run_id)
    if not owner or not pl.connection_key_ok(run_id, request.headers.get("x-poldrix-connection-key", "")):
        raise HTTPException(403, "only the pipeline run itself")
    if grace is not None:
        _going(run_id, grace)
    return owner


@router.get("/pipelines/runs/{run_id}/approvals/{aid}")
async def approval_state(run_id: str, aid: int, request: Request):
    from . import approvals
    _run_key(run_id, request)
    a = approvals.get(aid)
    if not a or a["run_id"] != run_id:
        raise HTTPException(404, "no such approval")
    return {k: a[k] for k in ("status", "by", "comment", "deadline")}


@router.post("/pipelines/runs/{run_id}/approvals/{aid}/pause")
async def approval_pause(run_id: str, aid: int, request: Request):
    """The run had no answer in its first minutes: it ends to free its slot; the answer continues it (approvals.py)."""
    from . import approvals
    _run_key(run_id, request)
    if not approvals.pause(run_id, aid):
        raise HTTPException(409, "not waiting (any more)")
    return {"paused": True}


@router.post("/pipelines/runs/{run_id}/renew")
async def renew_token(run_id: str, request: Request):
    """A long run's new sign-in (the workspace identity's, as at the start), while the run runs."""
    owner = _run_key(run_id, request)
    if (await pl.run_status(run_id)) not in ("STARTING", "STARTED"):
        raise HTTPException(403, "the run isn't running")
    t = await pl.identity_token(owner["project_id"])
    return {"access_token": t["access_token"], "expires_in": t["expires_in"]}


@router.post("/pipelines/runs/{run_id}/log", status_code=204)
async def run_log(run_id: str, body: dict, request: Request):
    """The run's log lines, in batches: {"lines": [{ts, level, message}]} (runs.py keeps them)."""
    from . import runs
    _run_key(run_id, request, LOG_GRACE)
    lines = body.get("lines") if isinstance(body, dict) else None
    if not isinstance(lines, list) or len(lines) > 2000:
        raise HTTPException(400, "lines: a list of at most 2000")
    runs.add_log(run_id, lines)


@router.post("/pipelines/runs/{run_id}/end")
async def run_end(run_id: str, body: dict, request: Request):
    """The run says how it ended: {"status": "SUCCESS" | "FAILURE", "error": "..."} (an Approval step that paused it: FAILURE,
    approvals.py knows it waits). A run being canceled ends as CANCELED whatever it says."""
    from . import runs
    _run_key(run_id, request, None)                           # (ended already: says so below)
    status = str((body or {}).get("status") or "")
    if status not in ("SUCCESS", "FAILURE"):
        raise HTTPException(400, "status: SUCCESS or FAILURE")
    now = runs.status(run_id)
    if now == "CANCELING":
        status = "CANCELED"
    elif now not in ("STARTING", "STARTED"):
        return {"status": now}                                # (ended already: canceled, or the reaper was first)
    await runs.finish(run_id, status, str((body or {}).get("error") or "")[:4000])
    return {"status": status}


@router.get("/pipelines/runs/{run_id}/stream-kafka")
async def stream_kafka(run_id: str, request: Request):
    """A streaming job's run: the Kafka key of the eventstreams it reads (streamjobs.py), for the run process only."""
    from . import streamjobs
    owner = _run_key(run_id, request)
    try:
        return streamjobs.kafka_for_run(run_id, owner["pipeline_id"])
    except ApiError as e:
        raise HTTPException(403, str(e))


@router.post("/pipelines/runs/{run_id}/stream-status")
async def stream_status(run_id: str, body: dict, request: Request):
    """A streaming job's run says how it goes (running since, restarts, the last error, its queries' last batches); the
    answer says whether it should stop."""
    from . import streamjobs
    owner = _run_key(run_id, request)
    return streamjobs.report(run_id, owner["pipeline_id"], body if isinstance(body, dict) else {})


@router.post("/pipelines/runs/{run_id}/spark-advice")
async def spark_advice(run_id: str, body: dict, request: Request):
    """A step's Spark advisor lines (what its Spark work read and wrote, and the advisor's hints): kept with the run."""
    from . import sparkadvice
    owner = _run_key(run_id, request, LOG_GRACE)
    lines = body.get("lines") if isinstance(body, dict) else None
    if not isinstance(lines, list):
        raise HTTPException(400, "lines: a list")
    return {"kept": sparkadvice.save(run_id, owner, str(body.get("step") or ""), lines)}


@router.post("/pipelines/runs/{run_id}/email")
async def send_email(run_id: str, body: dict, request: Request):
    """An Email step: to members of the pipeline's workspace only (mailer.py)."""
    from . import mailer
    owner = _run_itself(run_id, request)
    p = pl.get(owner["project_id"], owner["pipeline_id"])
    link = f"{config.PUBLIC_URL}/w/{owner['project_id']}/pipelines/{p['id']}/runs/{run_id}"
    try:
        return await mailer.send(owner["project_id"], body.get("to"), str(body.get("subject", "")),
                                 f"{str(body.get('body', ''))}\n\n-- \nSent by the pipeline {p['name']}: {link}\n", run_id)
    except ApiError as e:
        raise HTTPException(400, str(e))


def superset_internal(request: Request):
    auth = request.headers.get("authorization", "")
    if not config.SUPERSET_SYNC_SECRET or not hmac.compare_digest(auth, f"Bearer {config.SUPERSET_SYNC_SECRET}"):
        raise HTTPException(401, "not allowed")


async def _hub_only(request: Request):
    """The hub (its shared secret with Studio, STUDIO_HUB_TOKEN), on the Docker network only (Traefik keeps /internal/ out)."""
    auth = request.headers.get("authorization", "")
    if not config.HUB_TOKEN or not hmac.compare_digest(auth, f"Bearer {config.HUB_TOKEN}"):
        raise HTTPException(401, "not allowed")


@router.get("/internal/collab/token", dependencies=[Depends(_hub_only)])
async def internal_collab_token(user: str):
    """A workspace's co-editing server's token (the workspace identity's), asked by the hub for that server (collab.py)."""
    from . import collab
    try:
        return {"access_token": await collab.token_for(user)}
    except ApiError as e:
        raise HTTPException(404, str(e)) from e


@router.get("/internal/embed/sites", dependencies=[Depends(superset_internal)])
async def internal_embed_sites():
    """Superset: the sites that may frame reports (its frame-ancestors follows Studio's list, embed.py)."""
    from . import embed
    return {"sites": embed.sites()}


@router.get("/internal/superset/downloads", dependencies=[Depends(superset_internal)])
async def internal_superset_downloads():
    """Superset: is the platform's downloads switch on (its CSV and Excel menus follow it)."""
    from . import tenant
    return {"on": tenant.on("downloads")}


@router.post("/internal/superset/download-check", dependencies=[Depends(superset_internal)])
async def internal_superset_download_check(body: dict):
    """Superset, before a CSV or Excel export (a chart's data, SQL Lab's results): the platform's downloads switch, then
    the private data policy on what the export reads ({sql, catalog, schema} as Superset will run it; catalog "" for the
    eventhouse, which has no private data scan). {"ok": false, "message"} refuses it; a warning is audited."""
    from . import audit, dlp, lakefiles, tenant
    if not tenant.on("downloads"):
        return {"ok": False, "message": f"{tenant.SWITCHES['downloads'][0]} is turned off on this platform (a platform admin: Configuration > Tenant settings)."}
    sql, catalog, schema = str(body.get("sql") or ""), str(body.get("catalog") or ""), str(body.get("schema") or "")
    sub, unknown = str(body.get("sub") or ""), bool(body.get("unknown")) or not sql
    if catalog.startswith("~"):                            # (the eventhouse: no private data scan there)
        return {"ok": True}
    pid = lakefiles.project_of(catalog) if catalog else None
    try:
        warned = await dlp.check_download_now(pid, sql, catalog, schema or svc.DEFAULT_SCHEMA, unknown=unknown, sub=sub or None)
    except ApiError as e:
        return {"ok": False, "message": str(e)}
    if warned:
        r = db.q("select username from sessions where sub=? and username <> '' order by created_at desc limit 1", sub) if sub else []
        audit.record(r[0]["username"] if r else sub, sub, "superset", "Downloaded unmasked private data", pid=pid,
                     detail={"why": warned[:500], "what": str(body.get("what") or "")[:100]})
    return {"ok": True, "warning": warned}


@router.get("/internal/superset/brand-schemes", dependencies=[Depends(superset_internal)])
async def internal_superset_brand_schemes():
    """Superset: every brand's palette as a categorical colour scheme (brands.py; dashboards of branded workspaces use theirs)."""
    from . import brands
    return {"schemes": [brands.scheme(b) for b in brands.brands()]}


@router.get("/internal/superset/bearer", dependencies=[Depends(superset_internal)])
async def internal_superset_bearer(sub: str, iat: float = 0):
    """Superset, before it signs in a request by a Studio bearer token: whether that token still stands (not ended by a
    disable, a sign-out everywhere or a second-factor reset: auth.end_bearer_tokens)."""
    return {"ok": not bearer_ended({"sub": sub, "iat": iat})}


@router.get("/internal/superset/workspaces", dependencies=[Depends(superset_internal)])
async def internal_superset_workspaces(sub: str):
    """Superset, at a person's sign-in: the workspaces Studio last knew them to belong to
    (null when Studio has no record of them: Superset then keeps what they have)."""
    from . import reports
    return {"workspaces": reports.remembered(sub) or None}
