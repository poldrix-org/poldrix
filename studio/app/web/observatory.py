"""Status -> Observatory: the platform as an AI perceives it (observatory.py, docs/observatory.md)."""
import asyncio
import contextlib
import json
import logging
import re
import time
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, HTMLResponse, StreamingResponse
from .. import db, observatory, observatory_demo, audit, status as platform_status
from ..auth import User, current_user
from .common import tpl

router = APIRouter()


# ── Status → Observatory: the platform as an AI perceives it (observatory.py, docs/observatory.md) ──
@router.get("/admin/observatory", response_class=HTMLResponse)
async def observatory_page(request: Request, showcase: int = 0, theme: str = "", user: User = Depends(current_user)):
    platform_status.require_admin(user)             # (a view: no step-up, it stays open on a screen)
    tools = await observatory.tool_areas()
    if showcase:                                    # (a screen in front of people: dark, unless its address says &theme=light)
        look = "light" if theme == "light" else "dark"
    else:
        look = (db.q("select theme from prefs where sub=?", user.sub) or [{"theme": ""}])[0]["theme"] or ""
    return tpl.TemplateResponse(request, "observatory.html", {"showcase": bool(showcase), "tools": tools, "me": user.username, "theme": look})


@router.get("/admin/observatory/machine")
async def observatory_machine(user: User = Depends(current_user)):
    """The host's CPU, network and disk over the last 15 minutes (sysmon, as on the Status page); numbers only, no names."""
    platform_status.require_admin(user)
    try:
        host = await platform_status._cached("obs-machine", 4, lambda: platform_status.collector("/v1/host"))
    except platform_status.Unavailable as e:
        return JSONResponse({"error": str(e)}, status_code=503, headers={"Cache-Control": "no-store"})
    return JSONResponse(observatory.machine_view(host), headers={"Cache-Control": "no-store"})


@router.get("/admin/observatory/graph")
async def observatory_graph(showcase: int = 0, ws: str = "", keep: str = "", tests: int = 0, open: str = "", user: User = Depends(current_user)):
    """open: lakehouses (node ids, comma-separated) whose tables the screen shows one by one; the others' are grouped in them."""
    platform_status.require_admin(user)
    kept = tuple(x for x in keep.split(",")[:20] if re.fullmatch(r"[0-9a-f-]{36}", x)) if not showcase else ()
    opened = tuple(x for x in open.split(",")[:20] if re.fullmatch(r"lh:[\w.-]{1,120}", x))
    g = await observatory.graph(ws if re.fullmatch(r"[0-9a-f-]{36}", ws or "") and not showcase else "", kept, bool(tests), opened)
    return JSONResponse(observatory.showcase_graph(g) if showcase else g, headers={"Cache-Control": "no-store"})


@router.get("/admin/observatory/stream")
async def observatory_stream(request: Request, showcase: int = 0, replay: int = 120, user: User = Depends(current_user)):
    """Server-sent events: a replay of the last minutes, then the events as they happen, in batches (5 a second at most),
    the numbers every few seconds, and a heartbeat."""
    platform_status.require_admin(user)
    shown = observatory.showcase_event if showcase else (lambda e: e)

    mode = "show" if showcase else "full"

    async def events():
        q = observatory.subscribe()
        observatory._watchers[mode] += 1
        said = -1
        try:
            past = [shown(e) for e in observatory.recent(max(0, min(replay, 600)), load=True)][-3000:]
            yield f"event: replay\ndata: {json.dumps({'boot': observatory.BOOT, 'v': tpl.env.globals['static_v'], 'events': past}, default=str)}\n\n"
            last_stats = 0.0
            while True:
                if await request.is_disconnected():
                    break
                batch = []
                try:
                    batch.append(await asyncio.wait_for(q.get(), timeout=0.2))
                    while not q.empty() and len(batch) < 500:
                        batch.append(q.get_nowait())
                except asyncio.TimeoutError:
                    pass
                if batch:
                    yield f"event: events\ndata: {json.dumps([shown(e) for e in batch], default=str)}\n\n"
                n = observatory._narration
                if n["seq"] != said and n[mode]:
                    said = n["seq"]
                    yield f"event: narration\ndata: {json.dumps(n[mode])}\n\n"
                if time.time() - last_stats > 3:
                    last_stats = time.time()
                    yield f"event: stats\ndata: {json.dumps({**observatory.stats(60), 'hour': observatory.hour(), 'now': time.time(), 'boot': observatory.BOOT, 'demo': {k: v for k, v in observatory_demo.status().items() if k in ('on', 'next_in', 'busy', 'loop_seen')}})}\n\n"
                await asyncio.sleep(0.2)
        finally:
            observatory.unsubscribe(q)
            observatory._watchers[mode] -= 1
    return StreamingResponse(events(), media_type="text/event-stream", headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


@router.post("/admin/observatory/demo")
async def observatory_demo_switch(request: Request, user: User = Depends(current_user)):
    """Demo mode on or off: a real AI agent at work in a Showcase workspace (observatory_demo.py). Platform admins; no step-up, like the
    Observatory itself (a screen that stays open): it only makes or uses its own Showcase workspace, which any admin may create anyway."""
    platform_status.require_admin(user)
    if not (request.headers.get("content-type") or "").startswith("application/json"):
        raise HTTPException(415, "JSON only")
    try:
        body = await request.json()
    except ValueError:
        body = {}
    try:
        st = await observatory_demo.switch(user, bool((body or {}).get("on")))
    except Exception as e:                                   # noqa: BLE001
        logging.getLogger("studio.observatory").exception("demo switch failed")
        return JSONResponse({"error": str(e)[:300]}, status_code=400)
    audit.record(user.username, user.sub, "studio", "Turned the Observatory's demo on" if st["on"] else "Turned the Observatory's demo off", st.get("workspace") or "", "Showcase")
    return JSONResponse(st)


@router.post("/admin/observatory/ask")
async def observatory_ask(request: Request, user: User = Depends(current_user)):
    """A question about what's happening: the AI model answers from the live picture and read-only MCP tools, as the viewer (NDJSON)."""
    platform_status.require_admin(user)
    if not (request.headers.get("content-type") or "").startswith("application/json"):    # (not a form another site can post)
        raise HTTPException(415, "JSON only")
    try:
        body = await request.json()
    except ValueError:
        body = {}
    if not isinstance(body, dict):
        body = {}
    q, show = str(body.get("q") or ""), bool(body.get("showcase"))

    async def lines():
        try:
            async with contextlib.aclosing(observatory.ask(user, q, show)) as answers:   # (closed, lock released, when the viewer goes)
                async for ev in answers:
                    if await request.is_disconnected():
                        break
                    yield json.dumps(ev) + "\n"
        except Exception:                                    # noqa: BLE001
            logging.getLogger("studio.observatory").exception("question failed")
            yield json.dumps({"t": "error", "v": "The question failed (it's in Studio's log)."}) + "\n"
    return StreamingResponse(lines(), media_type="application/x-ndjson", headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})
