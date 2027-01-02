"""Notebooks (shared per workspace, stored by Studio)."""
import asyncio
import httpx
import json
import re
import time
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import JSONResponse, HTMLResponse, RedirectResponse, StreamingResponse
from html import escape
from urllib.parse import quote
from .. import aiconfig, dataroles, nbcomplete, shortcuts, config, db, lakefiles, nbstore, pipelines as pl, services as svc
from ..auth import User, current_user
from .. import apart, limits
from ..services import ApiError, Forbidden
from .common import _file_new, _workspace, _writer, page, tpl

router = APIRouter()


# ── notebooks (shared per workspace, stored by Studio) ──
@router.post("/w/{pid}/notebooks")
async def new_notebook(request: Request, pid: str, name: str = Form(...), lakehouse: str = Form(...),
                       user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; notebooks are read-only for you.")
    slug = re.sub(r"[^A-Za-z0-9 _.-]+", "-", name.strip()).strip(" .-") or "notebook"
    fname = f"{slug}.ipynb"
    if any(f["name"] == fname for f in await nbstore.list_files(pid)):
        raise ApiError(f"A notebook called {fname!r} already exists in this workspace.")
    nb = svc.notebook_template(lakehouse, ws["project-name"])
    await nbstore.write(pid, fname, json.dumps(nb, indent=1).encode(), by=user.username)
    _file_new(request, pid, f"notebook:{fname}")
    return RedirectResponse(f"/w/{pid}/nb/{fname}", status_code=303)


@router.post("/w/{pid}/coedit")
async def coedit_start(pid: str, nb: str = Form(...), user: User = Depends(current_user)):
    """Co-editing (collab.py): the workspace's shared server started, shared with this person; then the notebook in it."""
    from .. import collab
    await _workspace(user, pid)
    if not any(f["name"] == nb for f in await nbstore.list_files(pid)):
        raise ApiError("Notebook not found.")
    await collab.start(user, pid)
    return RedirectResponse(f"/w/{pid}/coedit?nb={quote(nb)}", status_code=303)


async def _coedit_url(user, pid, nb):
    from .. import collab
    folder = nbstore.folder_names(await svc.workspaces(user)).get(pid, "")
    return collab.lab_url(pid, f"shared/{folder}/{nb}")


@router.get("/w/{pid}/coedit", response_class=HTMLResponse)
async def coedit_page(request: Request, pid: str, nb: str, user: User = Depends(current_user)):
    from .. import collab
    ws = await _workspace(user, pid)
    if (await svc.spawn_status(collab.hub_user(pid)))["ready"]:
        return RedirectResponse(await _coedit_url(user, pid, nb), status_code=303)
    return await page(request, "coedit.html", user, ws=ws, nb=nb)


@router.get("/w/{pid}/coedit/status", response_class=HTMLResponse)
async def coedit_status(pid: str, nb: str, user: User = Depends(current_user)):
    from .. import collab
    await _workspace(user, pid)
    st = await svc.spawn_status(collab.hub_user(pid))
    if st["ready"]:
        return HTMLResponse("", headers={"HX-Redirect": await _coedit_url(user, pid, nb)})
    return HTMLResponse(f'<p class="muted">{escape(st.get("message") or "Starting…")} <small>({int(st.get("progress") or 0)}%)</small></p>')


@router.get("/w/{pid}/nb/{name}", response_class=HTMLResponse)
async def notebook(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    if not any(f["name"] == name for f in await nbstore.list_files(pid)):
        raise ApiError("Notebook not found.")
    folder = nbstore.folder_names(await svc.workspaces(user)).get(pid, "")
    _, can_write = await nbstore.access(user, pid)
    svc.notebook_used(user.username)
    from .. import aiconfig, nbcomments, nbsnippets, wrangler
    lakehouse = await _nb_default_lakehouse(pid, name)
    return await page(request, "notebook.html", user, ws=ws, name=name, can_write=can_write, side_empty=not lakehouse and not nbcomments.marks(pid, name),
                      wrangler_ops={k: {"label": v[0], "fields": v[1]} for k, v in wrangler.OPS.items()},
                      ai_enabled=aiconfig.allowed(user), ai_inline=aiconfig.allowed(user) and nbcomplete.on(user.sub), ai_model=aiconfig.describe(aiconfig.model_for("notebook")),
                      snippets=nbsnippets.for_lakehouse(lakehouse),
                      lab_url=f"{config.NOTEBOOKS_URL}/hub/user-redirect/lab/tree/{quote('shared/' + folder + '/' + name)}",
                      vscode_url=f"{config.NOTEBOOKS_URL}/hub/user-redirect/vscode/?workspace=/home/jovyan/work/.code-server/poldrix.code-workspace")


# ── comments on notebook cells (nbcomments.py) ──
async def _nb_comments_page(request, user, pid: str, name: str, cell: str = "", excerpt: str = "", resolved: bool = False, message: str = "",
                            focus: int = 0):
    from .. import nbcomments
    _, can_write = await nbstore.access(user, pid)
    admin = "read_grants" in await svc.allowed(user, pid)
    return tpl.TemplateResponse(request, "_nb_comments.html", {
        "pid": pid, "name": name, "threads": nbcomments.threads(pid, name, resolved=resolved), "marks": nbcomments.marks(pid, name),
        "cell": cell if nbcomments.CELL_ID.match(cell or "") else "", "excerpt": excerpt[:120], "resolved": resolved, "me": user.sub,
        "can_write": can_write, "admin": admin, "message": message, "focus": focus})


async def _nb_of(user, pid: str, name: str):
    await _workspace(user, pid)
    if not any(f["name"] == name for f in await nbstore.list_files(pid)):
        raise ApiError("Notebook not found.")


@router.get("/w/{pid}/nb/{name}/comments", response_class=HTMLResponse)
async def nb_comments(request: Request, pid: str, name: str, cell: str = "", excerpt: str = "", resolved: int = 0, focus: int = 0,
                      user: User = Depends(current_user)):
    await _nb_of(user, pid, name)
    return await _nb_comments_page(request, user, pid, name, cell, excerpt, bool(resolved), focus=focus)


@router.post("/w/{pid}/nb/{name}/comments", response_class=HTMLResponse)
async def nb_comment_add(request: Request, pid: str, name: str, body: str = Form(""), cell: str = Form(""), excerpt: str = Form(""),
                         reply_to: int = Form(0), resolved: int = Form(0), user: User = Depends(current_user)):
    from .. import nbcomments
    await _nb_of(user, pid, name)
    try:
        c = nbcomments.add(pid, name, user, body, cell, excerpt, reply_to or None)
    except ApiError as e:
        return await _nb_comments_page(request, user, pid, name, cell, excerpt, bool(resolved), message=str(e))
    sent = await nbcomments.notify(pid, name, c, user)
    return await _nb_comments_page(request, user, pid, name, cell, excerpt, bool(resolved),
                                   message=f"Mailed {len(sent)} person(s) you mentioned." if sent else "", focus=c["parent_id"] or c["id"])


@router.post("/w/{pid}/nb/{name}/comments/{cid}/{what}", response_class=HTMLResponse)
async def nb_comment_change(request: Request, pid: str, name: str, cid: int, what: str, body: str = Form(""), cell: str = Form(""),
                            excerpt: str = Form(""), resolved: int = Form(0), user: User = Depends(current_user)):
    from .. import nbcomments
    await _nb_of(user, pid, name)
    msg = ""
    try:
        if nbcomments._get(pid, cid)["notebook"] != name:
            raise ApiError("That comment is on another notebook.")
        if what == "edit":
            nbcomments.edit(pid, cid, user, body)
        elif what == "delete":
            nbcomments.delete(pid, cid, user, "read_grants" in await svc.allowed(user, pid))
        elif what in ("resolve", "reopen"):
            nbcomments.resolve(pid, cid, user, (await nbstore.access(user, pid))[1], what == "resolve")
        else:
            raise ApiError("No such change.")
    except ApiError as e:
        msg = str(e)
    return await _nb_comments_page(request, user, pid, name, cell, excerpt, bool(resolved), message=msg)


@router.post("/w/{pid}/nb/{name}/schedule")
async def schedule_notebook(pid: str, name: str, schedule: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    if pl.identity(pid) is None:
        raise ApiError("Pipelines aren't enabled for this workspace (Settings > Workspace identity).")
    pipeline_id = pl.create(pid, f"{name[:-6]} (scheduled)", [{"kind": "notebook", "notebook": name}],
                            schedule.strip(), user)
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}?scheduled=1", status_code=303)


@router.post("/w/{pid}/nb/{name}/close")
async def notebook_close(pid: str, name: str, user: User = Depends(current_user)):
    """Recent tabs → ×: free the memory this notebook's kernel holds (not while it's running code)."""
    await _workspace(user, pid)
    folder = nbstore.folder_names(await svc.workspaces(user)).get(pid)
    if not folder:
        return JSONResponse({"state": "none"})
    try:
        state = await svc.stop_notebook_kernel(user.username, f"shared/{folder}/{name}")
    except httpx.HTTPError:
        state = "none"
    return JSONResponse({"state": state})


SPAWN_DEADLINE = 180               # seconds before a server start counts as failed


@router.get("/w/{pid}/nb/{name}/frame", response_class=HTMLResponse)
async def notebook_frame(request: Request, pid: str, name: str, t0: float = 0,
                         user: User = Depends(current_user)):
    """The JupyterLab iframe on the workspace copy (shared/<workspace>/<name>) once the person's
    own server is up; until then the start in progress (the hub's own progress, a deadline, Retry)
    with a read-only preview of the notebook."""
    await _workspace(user, pid)
    st = await svc.spawn_status(user.username)
    if not st["ready"]:
        return tpl.TemplateResponse(request, "_starting.html", {
            "pid": pid, "name": name, "t0": t0 or time.time(), "st": st, "elapsed": 0, "first": True})
    folder = nbstore.folder_names(await svc.workspaces(user))[pid]
    # single-document mode: the notebook, not all of JupyterLab (whose file browser reaches every
    # workspace folder); the full JupyterLab is one click away ("Open in JupyterLab")
    # the person's own server URL as the hub gives it (with user subdomains: their own origin, which
    # the shell's postMessage bridge addresses; through the hub host it'd be a redirect away)
    base = st.get("url") or f"/user/{quote(user.username)}/"
    if base.startswith("/"):                          # no user subdomains: the hub's public host
        base = config.NOTEBOOKS_URL.rstrip("/") + base
    src = f"{base.rstrip('/')}/doc/tree/{quote('shared/' + folder + '/' + name)}"
    return HTMLResponse(f'<div id="frame" class="nb-frame"><iframe class="lab" src="{escape(src)}" '
                        f'title="Notebook editor" allow="clipboard-read; clipboard-write"></iframe></div>')


@router.get("/w/{pid}/nb/{name}/frame/status", response_class=HTMLResponse)
async def notebook_frame_status(request: Request, pid: str, name: str, t0: float,
                                user: User = Depends(current_user)):
    """Polled while the server starts: progress, or (ready) a loader that swaps in the notebook,
    or (no start after a while / past the deadline) an error card with Retry."""
    await _workspace(user, pid)
    st = await svc.spawn_status(user.username)
    if st["ready"]:
        return HTMLResponse(f'<div hx-get="/w/{escape(pid)}/nb/{escape(quote(name))}/frame" hx-trigger="load" '
                            'hx-target="#frame" hx-swap="outerHTML"><p class="muted">Server ready, opening the notebook…</p></div>')
    elapsed = max(0, time.time() - t0)
    return tpl.TemplateResponse(request, "_starting.html", {
        "pid": pid, "name": name, "t0": t0, "st": st, "elapsed": int(elapsed), "first": False,
        "failed": elapsed > SPAWN_DEADLINE or (not st["pending"] and elapsed > 25)})


@router.get("/w/{pid}/nb/{name}/preview", response_class=HTMLResponse)
async def notebook_preview(pid: str, name: str, user: User = Depends(current_user)):
    """The saved notebook, rendered read-only (shown while the server starts)."""
    await _workspace(user, pid)
    body = await apart.page(user.sub, "plain", await nbstore.for_reader(user, pid, name, (await nbstore.read(pid, name))[0]))
    return HTMLResponse(body, headers={"Content-Security-Policy": "sandbox; default-src 'none'; "
                                       "style-src 'unsafe-inline'; img-src data:; font-src data:"})


MOST_PARAMETERS = 50_000             # characters of the parameters cell


def notebook_parameters(nb: dict) -> list[dict]:
    """The notebook's parameters (papermill): plain `name = <literal>` lines of the code cell tagged
    "parameters", with their defaults and kind (str, int, float, bool, list, none)."""
    import ast
    for cell in nb.get("cells", []):
        if cell.get("cell_type") != "code" or "parameters" not in ((cell.get("metadata") or {}).get("tags") or []):
            continue
        src = "".join(cell["source"]) if isinstance(cell.get("source"), list) else cell.get("source", "")
        if len(src) > MOST_PARAMETERS:                     # (reading Python takes some 9 µs per character, and everybody waits)
            return []
        try:
            tree = ast.parse(src)
        except (SyntaxError, ValueError, RecursionError, MemoryError):
            return []
        out = []
        for node in tree.body:
            if isinstance(node, (ast.Assign, ast.AnnAssign)):
                target = node.targets[0] if isinstance(node, ast.Assign) and len(node.targets) == 1 else getattr(node, "target", None)
                if not isinstance(target, ast.Name) or node.value is None:
                    continue
                try:
                    v = ast.literal_eval(node.value)
                except (ValueError, TypeError, SyntaxError, RecursionError, MemoryError):
                    continue
                kind = ("bool" if isinstance(v, bool) else "int" if isinstance(v, int) else "float" if isinstance(v, float)
                        else "str" if isinstance(v, str) else "list" if isinstance(v, list) else "none" if v is None else "")
                if kind:
                    out.append({"name": target.id, "value": v, "kind": kind,
                                "text": v if kind == "str" else json.dumps(v)})
        return out
    return []


def _parameter_value(kind: str, text: str):
    """A form field back to the parameter's kind (a JSON literal for lists, numbers, true/false/null)."""
    if kind == "str":
        return text
    try:
        return json.loads(text) if text.strip() else None
    except ValueError:
        raise ApiError(f"{text!r} isn't a valid {kind} (as JSON: 100, 2.5, true, [\"a\", \"b\"], null).")


@router.get("/w/{pid}/nb/{name}/parameters", response_class=HTMLResponse)
async def notebook_parameters_form(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    """Run with parameters: the saved notebook's parameters cell as a form."""
    await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    try:
        params = notebook_parameters(json.loads(limits.light((await nbstore.read(pid, name))[0])))
    except (ApiError, ValueError):
        params = []
    return tpl.TemplateResponse(request, "_nb_params.html", {"pid": pid, "name": name, "params": params,
                                                            "can_write": can_write})


@router.get("/w/{pid}/nb/{name}/parameters.json")
async def notebook_parameters_json(pid: str, name: str, user: User = Depends(current_user)):
    """A notebook's parameters (name, default, kind) for a pipeline's notebook step."""
    await _workspace(user, pid)
    try:
        return notebook_parameters(json.loads(limits.light((await nbstore.read(pid, name))[0])))
    except (ApiError, FileNotFoundError, ValueError):
        return []


@router.post("/w/{pid}/nb/{name}/run")
async def notebook_run(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    """Run as a job: the saved notebook, headless, as the workspace identity (like a schedule); with
    parameters from the form (fields p.<name>, kind k.<name>) for this run only."""
    ws = await _writer(user, pid)
    if not any(f["name"] == name for f in await nbstore.list_files(pid)):
        raise ApiError("Notebook not found.")
    form = await request.form()
    params = {k[2:]: _parameter_value(str(form.get("k." + k[2:], "str")), str(v))
              for k, v in form.items() if k.startswith("p.")}
    p, run_id = await pl.run_notebook_now(user, pid, ws["project-name"], name, params or None)
    return RedirectResponse(f"/w/{pid}/pipelines/{p['id']}/runs/{run_id}", status_code=303)


@router.get("/w/{pid}/nb/{name}/runs", response_class=HTMLResponse)
async def notebook_runs(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    """Recent runs of this notebook (run as a job, schedules, pipelines that run it): a menu fragment."""
    await _workspace(user, pid)
    return tpl.TemplateResponse(request, "_nb_runs.html", {
        "pid": pid, "name": name, "runs": await pl.notebook_runs(pid, name),
        "pipelines": pl.notebook_pipelines(pid, name)})


# ── notebook shell: the lakehouse explorer beside the notebook ──
def _py(s: str) -> str:
    """A Python string literal (for code inserted into a notebook)."""
    return json.dumps(s)


def _table_snippets(lh: str, schema: str, table: str) -> dict:
    full = f"{lh}.{schema}.{table}"
    return {"spark": f"df = spark.read.table({_py(full)})\ndf.limit(100).toPandas()",
            "sql": f"%%sql\nSELECT * FROM {full} LIMIT 100",
            "trino": f"poldrix.lakehouse({_py(lh)}).sql({_py(f'SELECT * FROM {schema}.{table} LIMIT 100')})"}


def _file_snippet(lh: str, path: str, default: bool, attached: bool = True) -> str:
    """Code that reads a Files entry: Spark with Fabric paths ("Files/x" on the default lakehouse,
    "<lakehouse>/Files/x" on one attached to the notebook, which Spark's credentials cover);
    pandas through the lakehouse's own Files credentials otherwise."""
    ext = path.rsplit(".", 1)[-1].lower() if "." in path.rsplit("/", 1)[-1] else ""
    if default or attached:
        rel = _py(f"Files/{path}" if default else f"{lh}/Files/{path}")
        if ext == "csv":
            return f"df = spark.read.option(\"header\", True).option(\"inferSchema\", True).csv({rel})\ndf.limit(100).toPandas()"
        if ext in ("parquet", "json", "orc"):
            return f"df = spark.read.{ext}({rel})\ndf.limit(100).toPandas()"
        if ext in ("txt", "log", "md"):
            return f"df = spark.read.text({rel})\ndf.limit(100).toPandas()"
    reader = {"csv": "read_csv", "parquet": "read_parquet", "json": "read_json", "xlsx": "read_excel"}.get(ext)
    var = "lh" if default else "src"
    head = "" if default else f"src = poldrix.lakehouse({_py(lh)})\n"
    if reader:
        return f"import pandas as pd\n{head}pdf = pd.{reader}({var}.fs.open({var}.file_key({_py(path)})))\npdf.head()"
    return f"{head}with {var}.fs.open({var}.file_key({_py(path)}), \"rb\") as f:\n    data = f.read()\nlen(data)"


async def _nb_lakehouses(user, pid: str) -> list[dict]:
    """Lakehouses a notebook here can use: this workspace's, then others the person can read."""
    readable = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
    rows = db.q("select catalog, project_id from lakehouses order by catalog")
    own = [{"name": r["catalog"], "workspace": readable.get(pid, ""), "here": True} for r in rows if r["project_id"] == pid]
    other = [{"name": r["catalog"], "workspace": readable[r["project_id"]], "here": False}
             for r in rows if r["project_id"] != pid and r["project_id"] in readable]
    return own + other


async def _nb_meta(pid: str, name: str) -> dict:
    try:
        return json.loads(limits.light((await nbstore.read(pid, name))[0])).get("metadata") or {}
    except (ApiError, ValueError):
        return {}


def _meta_default(meta: dict) -> str | None:
    return ((meta.get("poldrix") or {}).get("lakehouse")
            or ((meta.get("dependencies") or {}).get("lakehouse") or {}).get("default_lakehouse_name"))


async def _nb_default_lakehouse(pid: str, name: str) -> str | None:
    return _meta_default(await _nb_meta(pid, name))


def _meta_attached(meta: dict) -> list[str]:
    """The other lakehouses attached to a notebook (+ Add lakehouse): metadata poldrix.lakehouses."""
    return [str(a["name"]) for a in (meta.get("poldrix") or {}).get("lakehouses") or []
            if isinstance(a, dict) and a.get("name")]


@router.get("/w/{pid}/nb/{name}/explorer", response_class=HTMLResponse)
async def notebook_explorer(request: Request, pid: str, name: str, default: str = "", attached: str = "",
                            live: int = 0, user: User = Depends(current_user)):
    """The lakehouse pane: the notebook's lakehouses (the default first, then the ones added), each
    with its tables and Files (loaded when opened); + Add lakehouse offers the others the person
    can read. `live=1`: default and attached come from the editor (unsaved changes), not the
    saved notebook. Clicking an item inserts the code that reads it (the page sends it on)."""
    await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    lhs = await _nb_lakehouses(user, pid)
    by_name = {l["name"]: l for l in lhs}
    if live:
        extra = [a for a in attached.split(",") if a]
    else:
        meta = await _nb_meta(pid, name)
        default, extra = _meta_default(meta) or "", _meta_attached(meta)
    if default not in by_name:
        own = [l["name"] for l in lhs if l["here"]]
        default = own[0] if len(own) == 1 and not default and not extra else ""
    shown = ([by_name[default]] if default else []) + [by_name[a] for a in dict.fromkeys(extra)
                                                       if a in by_name and a != default]
    missing = [a for a in extra if a not in by_name]
    names = {l["name"] for l in shown}
    return tpl.TemplateResponse(request, "_nb_explorer.html", {
        "pid": pid, "name": name, "shown": shown, "default": default, "missing": missing,
        "addable": [l for l in lhs if l["name"] not in names],
        "attached": ",".join(l["name"] for l in shown if l["name"] != default), "can_write": can_write})


@router.get("/w/{pid}/nb/{name}/explorer/tree", response_class=HTMLResponse)
async def notebook_explorer_tree(request: Request, pid: str, name: str, lakehouse: str, default: str = "",
                                 user: User = Depends(current_user)):
    """One attached lakehouse's tables (by schema) and the top of its Files, in the explorer."""
    await _workspace(user, pid)
    tree, error = [], ""
    try:
        tree = await svc.explore(user, lakehouse)
    except ApiError as e:
        error = str(e)
    for s_ in tree:
        for t in s_["tables"]:
            t["code"] = _table_snippets(lakehouse, s_["schema"], t["name"])
    return tpl.TemplateResponse(request, "_nb_explorer_tree.html", {
        "pid": pid, "name": name, "lakehouse": lakehouse, "default": default, "tree": tree, "error": error})


@router.get("/w/{pid}/nb/{name}/explorer/files", response_class=HTMLResponse)
async def notebook_explorer_files(request: Request, pid: str, name: str, lakehouse: str, path: str = "",
                                  default: str = "", user: User = Depends(current_user)):
    """One folder of a lakehouse's Files in the notebook's explorer (folders expand in place)."""
    await _workspace(user, pid)
    lpid = lakefiles.project_of(lakehouse)
    if not lpid:
        raise ApiError("No such lakehouse.")
    await _workspace(user, lpid)                       # its workspace must be one the person can read
    try:
        spid, scat, spath = await shortcuts.resolve(user, lpid, lakehouse, path)
        entries = await lakefiles.listing(spid, scat, spath)
        entries = dataroles.filter_listing(entries, "Files/" + spath, await dataroles.files_scope(user, spid, scat))
    except ApiError as e:
        return HTMLResponse(f'<li class="muted"><small>{escape(str(e))}</small></li>')
    for e in entries:
        e["path"] = f"{path}/{e['name']}".strip("/")
        if not e["dir"]:
            e["code"] = _file_snippet(lakehouse, e["path"], lakehouse == default)
    return tpl.TemplateResponse(request, "_nb_explorer_files.html", {
        "pid": pid, "name": name, "lakehouse": lakehouse, "entries": entries, "default": default})


# ── Data Wrangler (wrangler.py; the kernel side is poldrix_wrangler in the notebook image) ──
@router.post("/w/{pid}/nb/{name}/wrangler/code")
async def notebook_wrangler_code(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    """Steps -> the pandas statements for the sample preview, and the cell for the notebook."""
    from .. import wrangler
    await _workspace(user, pid)
    body = await request.json()
    steps = [s for s in body.get("steps") or [] if isinstance(s, dict)][:100]
    try:
        return {"preview": wrangler.pandas_body(steps), "steps": [wrangler.describe(s) for s in steps],
                "cell": wrangler.code(steps, "spark" if body.get("kind") == "spark" else "pandas", str(body.get("source") or ""))}
    except ApiError as e:
        return JSONResponse({"error": str(e)}, status_code=400)


# ── AI pane (nbai.py) ──
@router.post("/w/{pid}/nb/{name}/ai")
async def notebook_ai(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    """Chat about the open notebook (streamed NDJSON events); the model looks things up as you."""
    from .. import aiconfig, nbai
    await _workspace(user, pid)
    if not aiconfig.allowed(user):
        raise HTTPException(403, "AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    body = await request.json()
    msgs = [m for m in body.get("messages") or [] if isinstance(m, dict)]
    nb = body.get("notebook") if isinstance(body.get("notebook"), dict) else {}
    attached = [str(a) for a in body.get("attached") or [] if isinstance(a, str)][:20]
    return StreamingResponse(nbai.chat(user, msgs, nb, str(body.get("lakehouse") or "") or None, attached),
                             media_type="application/x-ndjson", headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.post("/w/{pid}/nb/{name}/complete")
async def notebook_complete(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    """What comes next at the cursor (nbcomplete.py); for whoever turned it on."""
    await _workspace(user, pid)
    try:
        body = json.loads(await request.body())
        return JSONResponse({"text": await nbcomplete.complete(user, body if isinstance(body, dict) else {})}, headers={"Cache-Control": "no-store"})
    except ValueError:
        raise HTTPException(400, "not JSON") from None
    except ApiError as e:
        raise HTTPException(403, str(e)) from None


@router.post("/account/inline-ai")
async def account_inline_ai(on: str = Form(""), user: User = Depends(current_user)):
    if on and not aiconfig.allowed(user):
        raise HTTPException(403, "AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    nbcomplete.switch(user.sub, bool(on))
    return {"on": nbcomplete.on(user.sub)}


# ── notebook versions (nbversions.py) ──
def _nb_sources(raw: bytes) -> list[str]:
    """A notebook as text lines for a diff: each cell's source under a "# ── cell n (kind)" marker."""
    try:
        nb = json.loads(limits.light(raw))
    except ValueError:
        return raw.decode(errors="replace").splitlines()
    out = []
    for i, c in enumerate(nb.get("cells", []), start=1):
        src = "".join(c["source"]) if isinstance(c.get("source"), list) else c.get("source", "")
        out += [f"# ── cell {i} ({c.get('cell_type', '?')})"] + src.splitlines() + [""]
    return out


@router.get("/w/{pid}/nb/{name}/versions", response_class=HTMLResponse)
async def notebook_versions(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    from .. import nbversions
    await _workspace(user, pid)
    _, can_write = await nbstore.access(user, pid)
    return tpl.TemplateResponse(request, "_nb_versions.html", {
        "pid": pid, "name": name, "versions": nbversions.list_for(pid, name), "can_write": can_write})


@router.get("/w/{pid}/nb/{name}/versions/{vid}", response_class=HTMLResponse)
async def notebook_version_view(pid: str, name: str, vid: int, user: User = Depends(current_user)):
    """An earlier version, rendered read-only (sandboxed like run outputs)."""
    from .. import nbversions
    await _workspace(user, pid)
    body = await apart.page(user.sub, "plain", await nbstore.for_reader(user, pid, name, await nbversions.read(pid, name, vid)))
    return HTMLResponse(body, headers={"Content-Security-Policy": "sandbox; default-src 'none'; "
                                       "style-src 'unsafe-inline'; img-src data:; font-src data:"})


@router.get("/w/{pid}/nb/{name}/versions/{vid}/diff", response_class=HTMLResponse)
async def notebook_version_diff(request: Request, pid: str, name: str, vid: int, user: User = Depends(current_user)):
    """What changed from that version to the saved notebook (cell sources, unified diff)."""
    from .. import linediff, nbversions
    await _workspace(user, pid)
    old = _nb_sources(await nbversions.read(pid, name, vid))
    cur = _nb_sources((await nbstore.read(pid, name))[0])
    try:
        lines = await asyncio.to_thread(linediff.unified, old, cur, "that version", "saved now", 2)
    except linediff.TooLong:
        raise ApiError("Too much changed since that version to compare it line by line: open it to read it.") from None
    return tpl.TemplateResponse(request, "_nb_diff.html", {"lines": lines})


@router.post("/w/{pid}/nb/{name}/versions", response_class=HTMLResponse)
async def notebook_version_save(request: Request, pid: str, name: str, label: str = Form(...),
                                user: User = Depends(current_user)):
    """Save version: names the saved notebook (kept for good, unlike autosaves)."""
    from .. import nbversions
    await _writer(user, pid)
    label = " ".join(label.split())[:100]
    if not label:
        raise ApiError("Give the version a name.")
    await nbversions.record(pid, name, (await nbstore.read(pid, name))[0], user.username, label=label)
    return await notebook_versions(request, pid, name, user)


@router.post("/w/{pid}/nb/{name}/versions/{vid}/restore", response_class=HTMLResponse)
async def notebook_version_restore(request: Request, pid: str, name: str, vid: int, user: User = Depends(current_user)):
    """Restore: the old content becomes a new save (so the restore can be undone the same way);
    the shell then reloads the editor."""
    from .. import nbversions
    await _writer(user, pid)
    data = await nbversions.read(pid, name, vid)
    await nbstore.write(pid, name, data, by=f"{user.username} (restored)")
    resp = await notebook_versions(request, pid, name, user)
    resp.headers["HX-Trigger"] = json.dumps({"nb-restored": {}, "toast": {"text": "Restored. The editor reloads the notebook.", "kind": "ok"}})
    return resp
