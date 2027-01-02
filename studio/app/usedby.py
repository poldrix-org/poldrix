"""What uses a variable library's values, user data functions, an environment or a semantic model: pipelines, notebooks, data agents
and apps, so somebody about to change one sees what behaves differently next.

Pipelines, agents and apps are looked up in the database. Notebooks are read once per saved version: only what they refer to is
kept (in memory), never their text. Names are only given for workspaces the person is in; the rest is a count. A notebook that
builds a name while it runs can't be found this way."""
import asyncio
import json
import logging
import re

from . import db, limits, nbstore, objstore, pipelines as pl
from .services import ApiError

log = logging.getLogger("studio.usedby")
_S = r"""["']([^"'\n]{1,200})["']"""
_AT = r"(?:\s*,\s*(?:workspace\s*=\s*)?" + _S + r")?\s*\)"
_LIB = re.compile(r"(?:\b(\w+)\s*=\s*[\w.]*)?\bgetLibrary\(\s*(?:name\s*=\s*)?" + _S + _AT + r"(?:\.(?:getVariable\(\s*" + _S + r"|(\w+)))?")
_REF = re.compile(r"\$\(/\*\*/([^/\s]+)/([^/)\s]+)\)")
_FN = re.compile(r"\bgetFunctions\(\s*(?:name\s*=\s*)?" + _S + _AT)
_ENV = re.compile(r"\bpoldrix\.environment\(([^)\n]{0,500})\)")
_USE = re.compile(r"(?<![\w.])(\w+)\.(?:getVariable\(\s*[\"'](\w+)[\"']|(?!getVariable\b)(\w+))")
_notebooks: dict[tuple[str, str], tuple[str, dict]] = {}


def refs(code: str) -> dict:
    """What a notebook's code refers to: {"library": {(workspace or "", library, variable or "")}, "function": {(workspace, item)},
    "environment": {(workspace, name or "")}, "views": {schema.view of what it names with a dot}}."""
    libs, bound = set(), {}
    for var, name, ws, called, attr in _LIB.findall(code):
        if (called or attr) and attr != "getVariable":
            libs.add((ws, name, called or attr))
        elif var:
            bound.setdefault(var, set()).add((ws, name))
        else:
            libs.add((ws, name, ""))
    used: dict[str, set] = {}
    for var, a, b in _USE.findall(code) if bound else []:       # (once for all of them: a notebook may have thousands)
        if var in bound:
            used.setdefault(var, set()).add(a or b)
    for var, whose in bound.items():
        got = used.get(var)
        libs |= {(ws, name, v) for ws, name in whose for v in got or {""}}
    libs |= {("", lib, v) for lib, v in _REF.findall(code)}
    envs = set()
    for args in _ENV.findall(code):
        name = re.search(r"\bname\s*=\s*" + _S, args)
        ws = re.search(r"^\s*(?:workspace\s*=\s*)?" + _S, args) or re.search(r"\bworkspace\s*=\s*" + _S, args)
        envs.add((ws[1] if ws else "", name[1] if name else ""))
    return {"library": libs, "function": {(ws, n) for n, ws in _FN.findall(code)}, "environment": envs,
            "views": {f"{a}.{b}".lower() for a, b in re.findall(r"\b(\w+)\"?\.\"?(\w+)\b", code)}}


async def _of_workspace(pid: str) -> dict[str, dict]:
    """{notebook: refs} of a workspace, each read again only after it was saved."""
    files = {f["name"]: f["last_modified"] for f in await nbstore.list_files(pid) if f["name"].endswith(".ipynb")}
    for k in [k for k in _notebooks if k[0] == pid and k[1] not in files]:
        del _notebooks[k]
    gate = asyncio.Semaphore(6)

    async def one(name, at):
        if _notebooks.get((pid, name), ("",))[0] == at:
            return
        async with gate:
            try:
                cells = json.loads(limits.light((await nbstore.read(pid, name))[0])).get("cells") or []
                code = "\n".join("".join(c.get("source") or "") for c in cells if isinstance(c, dict) and c.get("cell_type") == "code")
            except (FileNotFoundError, ValueError, AttributeError, TypeError, ApiError):
                code = ""                                 # (gone meanwhile, or not a notebook)
        _notebooks[(pid, name)] = (at, refs(code))
    await asyncio.gather(*(one(n, at) for n, at in files.items()))
    return {n: _notebooks[(pid, n)][1] for n in files if (pid, n) in _notebooks}


async def _all_notebooks(home: str) -> tuple[dict[str, dict[str, dict]], bool]:
    """({workspace: {notebook: refs}} of every workspace, whether all could be read in time)."""
    from . import recycle
    gone, out, whole = recycle.workspaces(), {}, True
    try:
        pids = {home, *(await asyncio.wait_for(objstore.list_dir(nbstore.ROOT + "/"), 10))[0]} - gone
    except Exception as e:                                # noqa: BLE001 (this workspace's own still show)
        log.info("notebooks of other workspaces: %s", e)
        pids, whole = {home}, False

    async def one(pid):
        nonlocal whole
        try:
            out[pid] = await asyncio.wait_for(_of_workspace(pid), 20)
        except Exception as e:                            # noqa: BLE001
            log.info("notebooks of %s: %s", pid, e)
            whole = False
    for i in range(0, len(todo := sorted(pids, key=lambda p: p != home)), 8):
        await asyncio.gather(*(one(p) for p in todo[i:i + 8]))
    return out, whole


def _pipelines(rows: list[dict], test) -> list[dict]:
    return [{"kind": "pipeline", "name": p["name"], "pid": p["project_id"], "url": f"/w/{p['project_id']}/pipelines/{p['id']}"} for p in rows if test(p)]


async def of(kind: str, pid: str, ref: str, visible: set[str]) -> dict:
    """{"by": {part: {"items": [{kind, name, url}], "hidden": how many elsewhere}}, "whole": False when not every notebook could be read}.
    kind: library (its name; a part per variable, "" when which one isn't clear), function (the item's name), environment ("" for the workspace's own, a
    part per named one), semantic (the model's id)."""
    from . import datagov
    from urllib.parse import quote
    found: dict[str, list[dict]] = {}
    names = await datagov.workspace_names(pid)
    here = {pid, names.get(pid, pid)}
    books, whole = await _all_notebooks(pid)
    rows = pl.list_for(pid)

    def add(part, x):
        if x not in found.setdefault(part, []):
            found[part].append(x)

    def each():
        for home, nbs in books.items():
            for name, r in nbs.items():
                yield home, r, {"kind": "notebook", "name": name.removesuffix(".ipynb"), "pid": home, "url": f"/w/{home}/nb/{quote(name)}"}
    if kind == "library":
        for p in rows:
            for v in set(re.findall(rf"\blibrary\.{re.escape(ref)}\.(\w+)", json.dumps([p["steps"], p.get("settings") or {}]))):
                add(v, _pipelines([p], lambda _: True)[0])
        for home, r, nb in each():
            for ws, lib, v in r["library"]:
                if lib == ref and (ws in here if ws else home == pid):
                    add(v, nb)
    elif kind == "function":
        for x in _pipelines(rows, lambda p: any(s.get("kind") == "function" and str(s.get("target", "")).startswith(ref + ".") for s in pl.all_steps(p["steps"]))):
            add("", x)
        for a in db.q("select distinct a.id, a.name, a.project_id from app_functions f join apps a on a.id=f.app_id join udfs u on u.id=f.udf_id where u.project_id=? and u.name=? order by a.name", pid, ref):
            add("", {"kind": "app", "name": a["name"], "pid": a["project_id"], "url": f"/w/{a['project_id']}/apps/{a['id']}"})
        for home, r, nb in each():
            if any(n == ref and (ws in here if ws else home == pid) for ws, n in r["function"]):
                add("", nb)
    elif kind == "environment":
        mine = books.get(pid, {})
        for p in rows:
            for s in pl.all_steps(p["steps"]):
                if s.get("kind") in ("notebook", "script"):
                    own = {n for ws, n in mine.get(str(s.get("notebook") or "").rsplit("/", 1)[-1], {}).get("environment", ()) if n and (not ws or ws in here)}
                    for part in [s["environment"]] if s.get("environment") else sorted(own) or [""]:
                        add(part, _pipelines([p], lambda _: True)[0])
        for home, r, nb in each():
            for ws, n in r["environment"]:
                if ws in here if ws else home == pid:
                    add(n, nb)
    else:
        m = db.q("select id, project_id, published from semantic_models where id=?", int(ref))[0]
        views = {tuple(str(v).lower().split(".", 1)) for v in json.loads(m["published"] or "[]")}
        for x in _pipelines(rows, lambda p: any(s.get("kind") == "semantic" and str(s.get("target")) == str(m["id"]) for s in pl.all_steps(p["steps"]))):
            add("", x)
        for a in db.q("select id, project_id, name from agents where model_id=? order by name", m["id"]):
            add("", {"kind": "data agent", "name": a["name"], "pid": a["project_id"], "url": f"/w/{a['project_id']}/agents/{a['id']}"})
        short = {v[1] for v in views if len(v) == 2}
        for home, r, nb in each() if short else ():
            if home == m["project_id"] and r["views"] & short:
                add("", nb)
        for a in db.q("select id, project_id, name, code from apps where project_id=? and coalesce(code,'')<>'' order by name", m["project_id"]) if short else []:
            if refs(a["code"])["views"] & short:
                add("", {"kind": "app", "name": a["name"], "pid": a["project_id"], "url": f"/w/{a['project_id']}/apps/{a['id']}"})
    by = {}
    for part, items in found.items():
        seen = [x for x in items if x["pid"] in visible or x["pid"] == pid]
        by[part] = {"items": sorted(seen, key=lambda x: (x["kind"] != "pipeline", x["kind"], x["name"].lower())), "hidden": len(items) - len(seen)}
    return {"by": by, "whole": whole}


def words(u: dict | None) -> str:
    """"Used by 2 pipelines and 1 notebook", "" when nothing does."""
    if not u:
        return ""
    n: dict[str, int] = {}
    for x in u["items"]:
        n[x["kind"]] = n.get(x["kind"], 0) + 1
    parts = [f"{k} {kind}{'s' if k != 1 else ''}" for kind, k in n.items()] + ([f"{u['hidden']} in workspaces you can't open"] if u["hidden"] else [])
    return "Used by " + (parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1])
