"""User data functions (udf.py) and variable libraries (variables.py)."""
from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, HTMLResponse
from .. import audit, variables, nbstore, udf
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _workspace, _writer, page, tpl

router = APIRouter()


# ── user data functions (udf.py) ──
async def _functions_page(request, user, pid, x):
    ws = await _workspace(user, pid)
    can_write = (await nbstore.access(user, pid))[1]
    runs = udf.runs(x["id"], 31) if x else []
    more, runs = len(runs) > 30, runs[:30]                           # (the last 30, newest first)
    from .. import apppackages, shownames
    names = await shownames.of({r["who"] for r in runs}, {})
    return await page(request, "function.html", user, ws=ws, x=x, more_runs=more, failed=[r["at"] for r in runs if not r["ok"]], can_write=can_write, example=udf.EXAMPLE, endpoints=udf.lakehouses(pid),
                      problems=udf.problems(x["source"]) if x else [], packages=[p for p in apppackages.approved("functions") if p["status"] == "ok"],
                      runs=[{**r, "by": names.get(r["who"], r["who"]), "error": r["error"] if can_write or r["sub"] == user.sub else ""} for r in runs])


@router.get("/w/{pid}/functions/new", response_class=HTMLResponse)
async def new_functions(request: Request, pid: str, user: User = Depends(current_user)):
    await _writer(user, pid)
    return await _functions_page(request, user, pid, None)


@router.get("/w/{pid}/functions/{uid}", response_class=HTMLResponse)
async def functions_page(request: Request, pid: str, uid: int, user: User = Depends(current_user)):
    await _workspace(user, pid)
    return await _functions_page(request, user, pid, udf.get(pid, uid))


@router.post("/w/{pid}/functions/check")
async def check_functions(request: Request, pid: str, user: User = Depends(current_user)):
    """The functions of a text (for the page's Run form while editing)."""
    await _workspace(user, pid)
    try:
        source = str((await request.json()).get("source") or "")
        return {"functions": udf.read(source), "problems": udf.problems(source)}
    except ApiError as e:
        return JSONResponse({"error": str(e)}, status_code=400)


@router.post("/w/{pid}/functions")
@router.post("/w/{pid}/functions/{uid}")
async def save_functions(request: Request, pid: str, uid: int = 0, user: User = Depends(current_user)):
    await _writer(user, pid)
    b = await request.json()
    try:
        n = udf.save(pid, uid or None, str(b.get("name") or ""), str(b.get("source") or ""), user)
    except ApiError as e:
        audit.failed(str(e))
        return JSONResponse({"error": str(e)}, status_code=400)
    if not uid:
        _file_new(request, pid, f"function:{n}")
    return {"url": f"/w/{pid}/functions/{n}"}


@router.post("/w/{pid}/functions/{uid}/call")
@router.post("/w/{pid}/functions/{uid}/try")
async def call_functions(request: Request, pid: str, uid: int, user: User = Depends(current_user)):
    """A call from the page, as the person; /try: of the text in the editor, not saved yet (writers)."""
    trying = request.url.path.endswith("/try")
    await (_writer if trying else _workspace)(user, pid)
    b = await request.json()
    try:
        x = udf.get(pid, uid)
        if not trying:
            from .. import writeback
            await writeback.not_directly(user, pid, x, str(b.get("function") or ""))
        return await udf.run(user, pid, x, str(b.get("function") or ""), b.get("parameters"), source=str(b.get("source") or "") if trying else None)
    except ApiError as e:
        audit.failed(str(e))
        return JSONResponse({"error": str(e)}, status_code=400)


# ── what uses a library, functions, an environment or a model (usedby.py) ──
@router.get("/w/{pid}/used-by/{kind}", response_class=HTMLResponse)
async def used_by(request: Request, pid: str, kind: str, ref: str = "", user: User = Depends(current_user)):
    """htmx, on the item's own page: a line per value (library) or named environment, or one for the item."""
    from .. import environments, semantic, usedby
    from .governance import _member_of
    await _workspace(user, pid)
    parts = None
    if kind == "library":
        x = variables.get(pid, int(ref) if ref.isdigit() else 0)
        ref, parts = x["name"], [v["name"] for v in x["variables"]]
    elif kind == "function":
        ref = udf.get(pid, int(ref) if ref.isdigit() else 0)["name"]
    elif kind == "environment":
        ref, parts = "", ["", *(e["name"] for e in await environments.listing(pid))]
    elif kind == "semantic":
        ref = str(semantic.get(pid, int(ref) if ref.isdigit() else 0)["id"])
    else:
        raise ApiError("A library, functions, an environment or a semantic model.")
    u = await usedby.of(kind, pid, ref, await _member_of(user))
    return tpl.TemplateResponse(request, "_used_by.html", {"u": u, "parts": parts, "kind": kind, "words": usedby.words})


# ── variable libraries (variables.py) ──
@router.get("/w/{pid}/libraries/new", response_class=HTMLResponse)
async def new_library(request: Request, pid: str, user: User = Depends(current_user)):
    return await page(request, "library.html", user, ws=await _writer(user, pid), lib=None, can_write=True, types=variables.TYPES)


@router.get("/w/{pid}/libraries/{lid}", response_class=HTMLResponse)
async def library_page(request: Request, pid: str, lid: int, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    return await page(request, "library.html", user, ws=ws, lib=variables.get(pid, lid), can_write=(await nbstore.access(user, pid))[1], types=variables.TYPES)


@router.post("/w/{pid}/libraries")
@router.post("/w/{pid}/libraries/{lid}")
async def save_library(request: Request, pid: str, lid: int = 0, user: User = Depends(current_user)):
    await _writer(user, pid)
    b = await request.json()
    try:
        n = variables.save(pid, lid or None, str(b.get("name") or ""), b.get("definition"), str(b.get("active") or ""), user)
    except ApiError as e:
        audit.failed(str(e))
        return JSONResponse({"error": str(e)}, status_code=400)
    if not lid:
        _file_new(request, pid, f"library:{n}")
    return {"url": f"/w/{pid}/libraries/{n}"}
