"""The public REST API (Fabric: REST APIs) and the `poldrix` command line (app/clients/poldrix.py).

Every MCP tool (mcp_server.py) is also a REST endpoint: POST /api/rest/<tool> with the tool's
arguments as a JSON object, answered with the tool's JSON result. The same personal access token
(poldrix_pat_..., Studio > Access tokens; or a Keycloak access token), the same checks (the person's own
access, as in the browser) and the same audit log as MCP. Errors: 400 {"error": "..."}, 401 without a
valid token, 404 for an unknown tool.

  GET  /api/rest/openapi.json              the OpenAPI 3.1 description, made from the tools
  POST /api/rest/<tool>                    call a tool
  GET  /api/rest/files/<lakehouse>/<path>  download a file of the lakehouse's Files/ (streamed)
  PUT  /api/rest/files/<lakehouse>/<path>  upload one (streamed, up to 500 MB)
  GET  /api/rest/files-credentials/<lakehouse>[?write=1]
                                           short-lived S3 credentials for its Files/ (rclone, aws, any S3 tool:
                                           poldrix creds / poldrix desktop)
  GET  /api/cli/poldrix.py                   the command line, one Python file

Studio's page /api lists the endpoints for people (with the token page next to it).
"""
import json
import logging
import time
import urllib.parse
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response, StreamingResponse

from . import audit, config, mcp_server as M, tokens
from .services import ApiError

router = APIRouter()
log = logging.getLogger("studio.rest")
MAX_BODY = 25 * 1024 * 1024                          # a tool's arguments (write_file's base64 included); big files: PUT /files
CLI = Path(__file__).resolve().parent / "clients" / "poldrix.py"
_spec: dict = {"at": 0.0, "v": None}


async def _user(request: Request):
    try:
        return await M._authenticate({k.lower().encode(): v.encode() for k, v in request.headers.items()})
    except tokens.Invalid as e:
        raise HTTPException(401, str(e), headers={"WWW-Authenticate": 'Bearer realm="poldrix", error="invalid_token"'})


_names: dict = {"at": 0.0, "v": set()}


async def tools() -> list:
    return sorted(await M.mcp.list_tools(), key=lambda t: t.name)


async def tool_names() -> set:
    if time.time() - _names["at"] > 300:
        _names.update(at=time.time(), v={t.name for t in await tools()})
    return _names["v"]


def _says(e: Exception) -> str | None:
    """What a failed call may tell its caller: the tool's own words (ToolError, ApiError) or an argument check;
    None for anything else (a bug, an internal address): that's logged, and the caller gets "internal error"."""
    from pydantic import ValidationError
    inner = e.__cause__ or e
    if isinstance(inner, (M.ToolError, ApiError, ValidationError)) or (isinstance(e, M.ToolError) and e.__cause__ is None):
        return str(inner if inner is not e else e).removeprefix("Error executing tool ")
    return None


def _group(name: str) -> str:
    for words, g in ((("workspace", "member", "folder", "item", "recycle", "whoami", "search_catalog"), "Workspaces"),
                     (("lakehouse", "table", "sql", "file", "shortcut", "quality", "lake_view", "maintain", "query_files", "private_data", "score"), "Lakehouses"),
                     (("pipeline", "run", "notebook", "copy_job", "source_tables", "mirror", "connection", "schedule"), "Pipelines and notebooks"),
                     (("event", "kafka", "sample", "realtime", "eventhouse", "sink", "streaming"), "Real-time"),
                     (("semantic",), "Models"),
                     (("report", "chart", "scorecard"), "Reports"),
                     (("governance", "domain", "glossary", "certif", "document_table"), "Governance"),
                     (("agent", "experiment", "ml_", "function", "anomal"), "AI and data science")):
        if any(w in name for w in words):
            return g
    return "More"


async def openapi() -> dict:
    if _spec["v"] and time.time() - _spec["at"] < 300:
        return _spec["v"]
    paths = {}
    for t in await tools():
        ann = t.annotations
        schema = t.input_schema or {"type": "object", "properties": {}}
        paths[f"/api/rest/{t.name}"] = {"post": {
            "operationId": t.name, "summary": (t.description or "").strip().split("\n")[0][:120], "description": t.description or "",
            "tags": [_group(t.name)],
            "x-read-only": bool(ann and ann.read_only_hint), "x-destructive": bool(ann and ann.destructive_hint),
            "requestBody": {"required": bool(schema.get("required")), "content": {"application/json": {"schema": schema}}},
            "responses": {"200": {"description": "The tool's result", "content": {"application/json": {"schema": {"type": "object"}}}},
                          "400": {"$ref": "#/components/responses/Error"}, "401": {"$ref": "#/components/responses/Error"}}}}
    paths["/api/rest/files-credentials/{lakehouse}"] = {"get": {
        "operationId": "files_credentials", "summary": "S3 credentials for a lakehouse's Files/, for six hours (rclone, aws, any S3 tool)",
        "tags": ["Lakehouses"], "parameters": [{"name": "lakehouse", "in": "path", "required": True, "schema": {"type": "string"}},
                                                {"name": "write", "in": "query", "schema": {"type": "boolean"}, "description": "read and write (contributors)"}],
        "responses": {"200": {"description": "endpoint, bucket, prefix, access_key_id, secret_access_key, session_token, expiration"},
                      "403": {"$ref": "#/components/responses/Error"}}}}
    paths["/api/rest/files/{lakehouse}/{path}"] = {
        "parameters": [{"name": "lakehouse", "in": "path", "required": True, "schema": {"type": "string"}},
                       {"name": "path", "in": "path", "required": True, "schema": {"type": "string"}, "description": "relative to Files/"}],
        "get": {"operationId": "download_file", "summary": "Download a file of the lakehouse's Files/", "tags": ["Lakehouses"],
                "responses": {"200": {"description": "The file", "content": {"application/octet-stream": {}}}, "404": {"$ref": "#/components/responses/Error"}}},
        "put": {"operationId": "upload_file", "summary": "Upload a file into the lakehouse's Files/ (up to 500 MB)", "tags": ["Lakehouses"],
                "requestBody": {"required": True, "content": {"application/octet-stream": {}}},
                "responses": {"200": {"description": "Written"}, "400": {"$ref": "#/components/responses/Error"}}}}
    _spec["v"] = {
        "openapi": "3.1.0",
        "info": {"title": "poldrix", "version": "1",
                 "description": "Every tool of poldrix's MCP server, as REST. Send Authorization: Bearer <personal access token> "
                                "(Studio > Access tokens). The calls act as that person, with their access."},
        "servers": [{"url": f"https://{config.DOMAIN}"}],
        "security": [{"bearer": []}],
        "components": {"securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}},
                       "responses": {"Error": {"description": "What went wrong", "content": {"application/json": {
                           "schema": {"type": "object", "properties": {"error": {"type": "string"}}}}}}}},
        "paths": paths}
    _spec["at"] = time.time()
    return _spec["v"]


@router.get("/api/rest/openapi.json")
async def openapi_json():
    return JSONResponse(await openapi())


@router.get("/api/cli/poldrix.py")
async def cli_file():
    return PlainTextResponse(CLI.read_text(), headers={"Content-Disposition": 'attachment; filename="poldrix.py"'})


def _result(r) -> dict:
    if getattr(r, "structured_content", None) is not None:
        out = r.structured_content
        return out.get("result", out) if isinstance(out, dict) and set(out) == {"result"} else out
    text = "".join(getattr(c, "text", "") for c in (r.content or []))
    try:
        return json.loads(text) if text else {}
    except ValueError:
        return {"text": text}


@router.post("/api/rest/{name}")
async def call(name: str, request: Request):
    user = await _user(request)
    if name.startswith("_") or name not in await tool_names():
        return JSONResponse({"error": f"no endpoint {name!r} (`poldrix endpoints <word>` or GET /api/rest/openapi.json lists them)"}, status_code=404)
    if int(request.headers.get("content-length") or 0) > MAX_BODY:
        return JSONResponse({"error": f"the arguments are over {MAX_BODY // 2**20} MB: send big files with PUT /api/rest/files/…"}, status_code=413)
    try:
        raw = b""
        async for chunk in request.stream():
            raw += chunk
            if len(raw) > MAX_BODY:
                return JSONResponse({"error": f"the arguments are over {MAX_BODY // 2**20} MB: send big files with PUT /api/rest/files/…"}, status_code=413)
        args = json.loads(raw) if raw.strip() else {}
    except ValueError:
        return JSONResponse({"error": "the body is a JSON object of the tool's arguments"}, status_code=400)
    if not isinstance(args, dict):
        return JSONResponse({"error": "the body is a JSON object of the tool's arguments"}, status_code=400)
    via = audit.VIA.set("api")
    with M.acting_as(user):
        try:
            r = await M.mcp.call_tool(name, args)
        except Exception as e:                              # noqa: BLE001
            msg = _says(e)
            if msg is None:
                log.exception("REST %s failed", name)
                return JSONResponse({"error": "internal error (it's in Studio's log)"}, status_code=500)
            return JSONResponse({"error": msg.removeprefix(f"{name}: ")[:2000]}, status_code=400)
        finally:
            audit.VIA.reset(via)
    if getattr(r, "is_error", False):
        return JSONResponse({"error": "".join(getattr(c, "text", "") for c in (r.content or []))[:2000]}, status_code=400)
    return JSONResponse(_result(r))


# ── Files, streamed ───────────────────────────────────────────────────────

async def _files(request: Request, lakehouse: str, path: str, write: bool):
    user = await _user(request)
    path = path.removeprefix("Files/").strip("/")
    if not path or ".." in path.split("/"):
        raise HTTPException(400, "a file path under Files/")
    with M.acting_as(user):
        try:
            pid = await M._lh(lakehouse, write=write)
            where = await M._files_at(pid, lakehouse, path, write=write)
        except (M.ToolError, ApiError) as e:
            if write:
                audit.record(user.username, user.sub, "api", "Uploaded a file", "", f"{lakehouse}/Files/{path}", ok=False, detail={"error": str(e)})
            raise HTTPException(404 if "no lakehouse" in str(e) else 400, str(e))
    return user, pid, where


def _disposition(name: str) -> str:
    ascii_ = "".join(c if 32 <= ord(c) < 127 and c not in '"\\;' else "_" for c in name) or "file"
    return f'attachment; filename="{ascii_}"; filename*=UTF-8\'\'{urllib.parse.quote(name)}'


@router.get("/api/rest/files-credentials/{lakehouse}")
async def files_credentials(lakehouse: str, request: Request, write: bool = False):
    """S3 credentials for one lakehouse's Files/, for six hours (the same as a notebook gets): read, or read and write."""
    from .api import files_credentials_for
    user = await _user(request)
    out = await files_credentials_for(user, lakehouse, write)
    from . import lakefiles
    audit.record(user.username, user.sub, "api", "Got credentials for Files", lakefiles.project_of(lakehouse) or "", f"{lakehouse}/Files",
                 detail={"write": "yes" if write else "no"})
    return out


@router.get("/api/rest/files/{lakehouse}/{path:path}")
async def download(lakehouse: str, path: str, request: Request):
    from . import lakefiles
    user, pid, (spid, scat, spath) = await _files(request, lakehouse, path, write=False)
    try:
        size = await lakefiles.size_of(spid, scat, spath)
        chunks, close = await lakefiles.stream(spid, scat, spath)
    except Exception:                                       # noqa: BLE001 — no such file (or a folder)
        raise HTTPException(404, f"no file Files/{path.strip('/')}")
    audit.record(user.username, user.sub, "api", "Downloaded a file", pid, f"{lakehouse}/Files/{path}")

    async def body():
        try:
            async for c in chunks:
                yield c
        finally:
            await close()
    return StreamingResponse(body(), media_type="application/octet-stream",
                             headers={"Content-Disposition": _disposition(Path(path).name), "Content-Length": str(size)})


@router.put("/api/rest/files/{lakehouse}/{path:path}")
async def upload(lakehouse: str, path: str, request: Request):
    from . import lakefiles
    user, pid, _ = await _files(request, lakehouse, path, write=True)
    path = path.removeprefix("Files/").strip("/")
    try:
        await lakefiles.write(pid, lakehouse, path, request.stream())
    except Exception as e:                                  # noqa: BLE001 — too big, the client went away, storage
        msg = str(e) if isinstance(e, ApiError) else "the upload didn't finish"
        audit.record(user.username, user.sub, "api", "Uploaded a file", pid, f"{lakehouse}/Files/{path}", ok=False, detail={"error": msg})
        return JSONResponse({"error": msg}, status_code=400)
    audit.record(user.username, user.sub, "api", "Uploaded a file", pid, f"{lakehouse}/Files/{path}")
    return {"written": f"Files/{path}"}


@router.head("/api/rest/files/{lakehouse}/{path:path}")
async def head(lakehouse: str, path: str, request: Request):
    from . import lakefiles
    _, _, (spid, scat, spath) = await _files(request, lakehouse, path, write=False)
    try:
        n = await lakefiles.size_of(spid, scat, spath)
    except Exception:                                       # noqa: BLE001
        return Response(status_code=404)
    return Response(headers={"Content-Length": str(n)})
