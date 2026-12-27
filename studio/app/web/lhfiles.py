"""A lakehouse's Files and data access roles (dataroles.py)."""
import time
import urllib.parse
from fastapi import APIRouter, Depends, Form, Request, File, UploadFile
from fastapi.responses import HTMLResponse, RedirectResponse, StreamingResponse
from starlette.background import BackgroundTask
from .. import (
    aiconfig, dataroles, jobs, shortcuts, triggers, connections as cn, limits, db, mcp_server, lakefiles, nbstore,
    pipelines as pl, services as svc)
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _part, _workspace, _writer, tpl

router = APIRouter()


async def _files_pane(request, user, pid, catalog, path="", **extra):
    _, can_write = await nbstore.access(user, pid)
    hit = shortcuts.files_shortcut_at(catalog, path) if path else None
    try:
        spid, scat, spath = await shortcuts.resolve(user, pid, catalog, path)
        files = await lakefiles.listing(spid, scat, spath)
        files = shortcuts.decorate(catalog, path, files, listed_from=scat if scat != catalog else None)
        files = dataroles.filter_listing(files, "Files/" + spath, await dataroles.files_scope(user, spid, scat))   # (a reader: their folders; in a shortcut, the source's)
    except ApiError as e:
        files, extra["error"] = [], str(e)
    if extra.get("job"):
        extra["job_elapsed"] = int(time.time() - extra["job"]["started"])
    s3_connections = [c["name"] for c in cn.list_for(pid) if c["kind"] == "s3"]
    readable = {w["project-id"] for w in await svc.workspaces(user)}     # not every lakehouse on the platform
    others = sorted(r["catalog"] for r in db.q("select catalog, project_id from lakehouses")
                    if r["catalog"] != catalog and r["project_id"] in readable)
    return _part(request, "_files.html", pid=pid, catalog=catalog, path=path, files=files,
                 can_write=can_write and hit is None, in_shortcut=hit and hit[0], can_manage=can_write,
                 s3_connections=s3_connections, other_lakehouses=others, ai_model=tpl.env.globals["ai_for"](user, "functions") if can_write else "", **extra)


# ── data access roles (dataroles.py): what a workspace's readers may read in a lakehouse ──
async def _access_pane(request, user, pid, catalog, **extra):
    await _workspace(user, pid)
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    manage = "read_grants" in await svc.allowed(user, pid)
    people = await svc.members(await svc._ops(), pid) if manage else []
    names = {m["id"]: m["name"] for m in people}
    try:
        schemas = await svc.explore(user, catalog)
    except ApiError:
        schemas = []
    from .. import config, tablesecurity
    robots = {f"oidc~{r['sa_user_id']}" for r in db.q("select sa_user_id from identities")} | {f"oidc~{config.OPS_SUB}"}
    reads = [{**m, "writer": m["role"] in tablesecurity.WRITERS,
              "roles": [r["name"] for r in dataroles.of_lakehouse(catalog) if m["id"] in r["members"]]} for m in people if m["id"] not in robots]
    limited = sorted((r["schema_name"], r["table_name"]) for r in tablesecurity.list_for(pid) if r["catalog"] == catalog) if manage else []
    roles = [dataroles.described(r, names) for r in dataroles.of_lakehouse(catalog)]
    return _part(request, "_lh_access.html", pid=pid, catalog=catalog, roles=roles, manage=manage, schemas=schemas,
                 readers=[m for m in people if m["role"] == "reader"], reads=reads, limited=limited,
                 robots=[m for m in people if m["id"] in robots], **extra)


@router.get("/w/{pid}/lh/{catalog}/access", response_class=HTMLResponse)
async def lh_access(request: Request, pid: str, catalog: str, edit: int = 0, user: User = Depends(current_user)):
    return await _access_pane(request, user, pid, catalog, editing=edit)


@router.post("/w/{pid}/lh/{catalog}/access", response_class=HTMLResponse)
async def lh_access_save(request: Request, pid: str, catalog: str, user: User = Depends(current_user)):
    f = await request.form()
    try:
        r = await dataroles.save(user, pid, catalog, str(f.get("name") or ""), f.getlist("tables"),
                                 [x for x in str(f.get("folders") or "").splitlines()], f.getlist("members"), int(f.get("id") or 0))
    except (ApiError, ValueError) as e:
        draft = {"name": f.get("name") or "", "folders": f.get("folders") or "", "tables": f.getlist("tables"), "members": f.getlist("members")}
        return await _access_pane(request, user, pid, catalog, error=str(e), editing=int(f.get("id") or 0) or -1, draft=draft)
    note = f"Saved {r['name']}." + (f" Not there (yet): {', '.join(r['missing'])}; it's granted once it is." if r["missing"] else "")
    return await _access_pane(request, user, pid, catalog, message=note)


@router.post("/w/{pid}/lh/{catalog}/access/delete", response_class=HTMLResponse)
async def lh_access_delete(request: Request, pid: str, catalog: str, role: int = Form(...), user: User = Depends(current_user)):
    try:
        await dataroles.delete(user, pid, catalog, role)
    except ApiError as e:
        return await _access_pane(request, user, pid, catalog, error=str(e))
    return await _access_pane(request, user, pid, catalog, message="Role deleted: its readers no longer read what it gave.")


@router.get("/w/{pid}/lh/{catalog}/files", response_class=HTMLResponse)
async def lh_files(request: Request, pid: str, catalog: str, path: str = "", user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _files_pane(request, user, pid, catalog, path)


@router.post("/w/{pid}/lh/{catalog}/files/upload", response_class=HTMLResponse)
async def lh_upload(request: Request, pid: str, catalog: str, path: str = Form(""),
                    files: list[UploadFile] = File(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    names = []
    for f in files:          # a folder upload names each file by its relative path (folder/sub/x.csv)
        rel = "/".join(p for p in (f.filename or "").replace("\\", "/").split("/") if p)
        try:
            await shortcuts.resolve(user, pid, catalog, f"{path}/{rel}".strip("/"), write=True)
        except ApiError as e:
            return await _files_pane(request, user, pid, catalog, path, error=str(e))
        await lakefiles.write(pid, catalog, f"{path}/{rel}".strip("/"), limits.upload_chunks(f))
        names.append(rel)
    msg = f"Uploaded {', '.join(names)}." if len(names) <= 6 else f"Uploaded {len(names)} files ({', '.join(names[:3])}, …)."
    return await _files_pane(request, user, pid, catalog, path, message=msg)


@router.post("/w/{pid}/lh/{catalog}/files/from-url", response_class=HTMLResponse)
async def lh_from_url(request: Request, pid: str, catalog: str, path: str = Form(""), url: str = Form(...),
                      user: User = Depends(current_user)):
    """Fabric's "Get data" from a link: a public file straight into Files (public addresses only)."""
    await _writer(user, pid)
    if path and shortcuts.files_shortcut_at(catalog, path):
        return await _files_pane(request, user, pid, catalog, path, error="This folder is a shortcut (read-only).")
    try:
        with mcp_server.acting_as(user):
            name = urllib.parse.unquote(urllib.parse.urlparse(url.strip()).path.rsplit("/", 1)[-1]) or "download"
            r = await mcp_server.upload_file_from_url(catalog, url.strip(), f"{path.strip('/')}/{name}".strip("/"), wait_seconds=15)
    except Exception as e:
        return await _files_pane(request, user, pid, catalog, path, error=str(e))
    if r.get("job"):                             # (a long download goes on in the background: its badge follows it)
        return await _files_pane(request, user, pid, catalog, path, job=jobs.get(r["job"]))
    return await _files_pane(request, user, pid, catalog, path, message=f"Saved {r['written']} ({r['size']:,} bytes).")


@router.post("/w/{pid}/lh/{catalog}/files/mkdir", response_class=HTMLResponse)
async def lh_mkdir(request: Request, pid: str, catalog: str, path: str = Form(""), name: str = Form(...),
                   user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        await shortcuts.resolve(user, pid, catalog, f"{path}/{name}".strip("/"), write=True)
        await lakefiles.mkdir(pid, catalog, f"{path}/{name}".strip("/"))
    except ApiError as e:
        return await _files_pane(request, user, pid, catalog, path, error=str(e))
    return await _files_pane(request, user, pid, catalog, path)


@router.post("/w/{pid}/lh/{catalog}/files/delete", response_class=HTMLResponse)
async def lh_delete_file(request: Request, pid: str, catalog: str, path: str = Form(...),
                         parent: str = Form(""), user: User = Depends(current_user)):
    await _writer(user, pid)
    try:
        if shortcuts.get(catalog, "files", path.strip("/")):          # the shortcut, never its source's data
            await shortcuts.remove_files(pid, catalog, path)
            return await _files_pane(request, user, pid, catalog, parent, message=f"Removed the shortcut {path}.")
        await shortcuts.resolve(user, pid, catalog, path, write=True)
        await lakefiles.delete(pid, catalog, path)
    except ApiError as e:
        return await _files_pane(request, user, pid, catalog, parent, error=str(e))
    return await _files_pane(request, user, pid, catalog, parent)


@router.get("/w/{pid}/lh/{catalog}/files/download")
async def lh_download(pid: str, catalog: str, path: str, user: User = Depends(current_user)):
    await _workspace(user, pid)
    chunks, close = await lakefiles.stream(*await shortcuts.resolve(user, pid, catalog, path))
    name = path.rsplit("/", 1)[-1].replace('"', "")
    return StreamingResponse(chunks, media_type="application/octet-stream", background=BackgroundTask(close),
                             headers={"Content-Disposition": f'attachment; filename="{name}"'})


LOAD_INLINE_BYTES = 20 * 1024 * 1024    # smaller loads finish within the request


@router.post("/w/{pid}/lh/{catalog}/files/load", response_class=HTMLResponse)
async def lh_load(request: Request, pid: str, catalog: str, path: str = Form(...), schema: str = Form(...),
                  table: str = Form(...), mode: str = Form("append"), watch: str = Form(""), leading_zeros: str = Form("text"),
                  user: User = Depends(current_user)):
    await _writer(user, pid)
    parent = path.rsplit("/", 1)[0] if "/" in path else ""
    if watch:                                                 # a folder that keeps loading: a pipeline started by new files
        try:
            if mode == "overwrite":
                raise ApiError("Keep loading adds each new file's rows to the table (append), so it can't replace the table.")
            pipeline_id = await _watch_folder(user, pid, catalog, path.strip("/"), schema.strip().lower(), table.strip().lower(), leading_zeros)
        except ApiError as e:
            return await _files_pane(request, user, pid, catalog, parent, error=str(e))
        return HTMLResponse("", headers={"HX-Redirect": f"/w/{pid}/pipelines/{pipeline_id}"})
    try:
        src = await shortcuts.resolve(user, pid, catalog, path)
        size = await lakefiles.size_of(*src)
        if size > LOAD_INLINE_BYTES:                  # minutes of work: a background job with a badge
            async def work():
                n = await lakefiles.load_to_table(user, pid, catalog, path, schema, table, mode, src=src, leading_zeros=leading_zeros)
                return f"Loaded {n:,} rows into {catalog}.{schema}.{table}."
            jid = jobs.start(pid, "load", f"Load {path} → {schema}.{table}",
                             f"/w/{pid}/lh/{catalog}?schema={schema}&table={table}", user.username, work)
            return await _files_pane(request, user, pid, catalog, parent, job=jobs.get(jid))
        n = await lakefiles.load_to_table(user, pid, catalog, path, schema, table, mode, src=src, leading_zeros=leading_zeros)
    except ApiError as e:
        return await _files_pane(request, user, pid, catalog, parent, error=str(e))
    return HTMLResponse("", headers={"HX-Redirect": f"/w/{pid}/lh/{catalog}?schema={schema}&table={table}"
                                                    f"&loaded={n}"})


@router.post("/w/{pid}/lh/{catalog}/files/ai-transform", response_class=HTMLResponse)
async def lh_ai_transform(request: Request, pid: str, catalog: str, path: str = Form(...), function: str = Form(...), what: str = Form(""),
                          column: str = Form(""), schema: str = Form("dbo"), table: str = Form(...), user: User = Depends(current_user)):
    """A folder's files through an AI function into a table, by themselves (aitransform.watch: a pipeline)."""
    from .. import aitransform
    await _writer(user, pid)
    parent = path.rsplit("/", 1)[0] if "/" in path else ""
    try:
        if not aiconfig.allowed(user):
            raise ApiError("AI isn't available to you (a platform admin sets that up in Configuration › AI).")
        if lakefiles.project_of(catalog) != pid:
            raise ApiError("Not a lakehouse of this workspace.")
        pipeline_id = await aitransform.watch(user, pid, catalog, path, f"{schema.strip().lower()}.{table.strip().lower()}", function,
                                              aitransform.form_options(function, what, column))
    except ApiError as e:
        return await _files_pane(request, user, pid, catalog, parent, error=str(e))
    return HTMLResponse("", headers={"HX-Redirect": f"/w/{pid}/pipelines/{pipeline_id}"})


async def _watch_folder(user, pid: str, catalog: str, folder: str, schema: str, table: str, leading_zeros: str = "text") -> int:
    """Files that land in a folder go into a table by themselves: a pipeline with a Copy of only what's new, started by new
    files (Fabric: a shortcut transformation). It runs once now for what's there already."""
    if pl.identity(pid) is None:
        raise ApiError("Loading by itself runs as the workspace identity: turn pipelines on first (Settings).")
    if not folder or ".." in folder.split("/"):
        raise ApiError("Pick a folder.")
    name = f"Load {folder} into {schema}.{table}"
    if pl.same_name(pid, name, None):
        raise ApiError(f"There's a pipeline called {name} already: it loads this folder.")
    wh = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    if wh and await svc._rest(user, "GET", f"/{wh[0]['warehouse_id']}/namespaces/{urllib.parse.quote(schema, safe='')}/tables/{urllib.parse.quote(table, safe='')}"):
        raise ApiError(f"{schema}.{table} exists already: keeping loading starts with every file in the folder, also ones loaded before. Pick a new table.")
    steps = [{"kind": "copy", "name": "load", "lakehouse": catalog, "source_url": f"Files/{folder}/", "target": f"{schema}.{table}", "mode": "append", "watermark": "new",
              **({"leading_zeros": "number"} if leading_zeros == "number" else {})}]
    settings = {"triggers": [{"kind": "file", "lakehouse": catalog, "folder": folder, "pattern": "*", "subfolders": True, "runs": "batch", "quiet": 60}],
                "notify": {"on": "failure", "emails": [e] if (e := str((user.claims or {}).get("email") or "")) else []}}
    try:
        pipeline_id = pl.create(pid, name, steps, "", user, settings)
    except ApiError:
        pipeline_id = pl.create(pid, name, steps, "", user, {**settings, "notify": {}})       # (mail isn't set up)
    await triggers.baseline(pid, pipeline_id)
    try:
        await pl.launch(pl.get(pid, pipeline_id), user, trigger="manual", by=user.username)
    except ApiError as e:                                     # (it's made: its page says so, and Run starts it)
        print(f"studio: first run of {name}: {e}", flush=True)
    return pipeline_id


@router.post("/w/{pid}/lh/{catalog}/files/shortcut", response_class=HTMLResponse)
async def lh_files_shortcut(request: Request, pid: str, catalog: str, path: str = Form(""), name: str = Form(...),
                            target: str = Form("lakehouse"), source_lakehouse: str = Form(""),
                            source_path: str = Form(""), connection: str = Form(""), bucket: str = Form(""),
                            prefix: str = Form(""), user: User = Depends(current_user)):
    """Fabric: New shortcut in Files: a folder that shows another lakehouse's folder or an S3 bucket."""
    await _writer(user, pid)
    at = f"{path}/{name}".strip("/")
    try:
        if target == "s3":
            await shortcuts.create_files_external(user, pid, catalog, at, connection, bucket.strip(), prefix)
        else:
            await shortcuts.create_files_internal(user, pid, catalog, at, source_lakehouse, source_path)
    except ApiError as e:
        return await _files_pane(request, user, pid, catalog, path, error=str(e))
    return await _files_pane(request, user, pid, catalog, path, message=f"Shortcut Files/{at} created.")


@router.post("/w/{pid}/lh/{catalog}/files/shortcut/sync", response_class=HTMLResponse)
async def lh_files_shortcut_sync(request: Request, pid: str, catalog: str, path: str = Form(...),
                                 user: User = Depends(current_user)):
    await _writer(user, pid)
    sc = shortcuts.get(catalog, "files", path.strip("/"))
    if not sc or "connection" not in sc["source"]:
        raise ApiError("That folder isn't a bucket shortcut.")
    try:
        await shortcuts.sync_external(pid, catalog, sc["path"])
    except ApiError as e:
        return await _files_pane(request, user, pid, catalog, path, error=str(e))
    return await _files_pane(request, user, pid, catalog, path, message="Synced with the bucket.")


@router.post("/w/{pid}/shortcuts")
async def new_shortcut(request: Request, pid: str, lakehouse: str = Form(...), schema: str = Form(...), name: str = Form(...),
                       source: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    await svc.create_shortcut(user, lakehouse, schema, name, source)
    _file_new(request, pid, f"shortcut:{lakehouse}:table:{schema}.{name}")
    return RedirectResponse(f"/w/{pid}/lh/{lakehouse}?schema={schema}&table={name}", status_code=303)
