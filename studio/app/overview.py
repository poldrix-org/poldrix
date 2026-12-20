"""What's going on across somebody's workspaces: every alert (on SQL, streams, data quality), and every eventstream."""
import asyncio
import json
import logging
import time

from . import alerts, db, nbstore, pipelines as pl, quality, realtime as rt, streamrules, triggers
from .services import ApiError

log = logging.getLogger("studio.overview")
KINDS = {"alert": "SQL alert", "stream": "Streaming alert", "quality": "Data quality"}
STATES = {"firing": "firing", "watching": "watching", "warning": "warning", "error": "can't watch", "off": "off"}
ORDER = ("firing", "error", "warning", "watching", "off")


async def mine(user) -> list[dict]:
    """The workspaces somebody has access to: [{pid, name, write}]."""
    wss = await nbstore.workspaces(user)
    acc = await asyncio.gather(*(nbstore.access(user, w["project-id"]) for w in wss))
    return [{"pid": w["project-id"], "name": w["project-name"], "write": a[1]} for w, a in zip(wss, acc) if a[0]]


def alerts_of(w: dict) -> list[dict]:
    """A workspace's alerts: {kind, name, url, what, state, on, last, last_text}."""
    pid, out = w["pid"], []
    base = {"pid": pid, "workspace": w["name"], "write": w["write"]}
    for p in pl.list_for(pid):
        if not pl.is_alert(p):
            continue
        s = p["steps"][0]
        ev = alerts.events(p["id"], 1)
        firing = bool(db.q("select 1 from alert_state where pipeline_id=? and firing=1", p["id"]))
        on = bool(p.get("schedule") or (p["settings"].get("schedules")) or (p["settings"].get("triggers")))
        out.append({**base, "kind": "alert", "name": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}", "what": f"on {s.get('lakehouse', '')}: " + " ".join(s.get("sql", "").split())[:120],
                    "state": "firing" if firing else "watching" if on else "off", "on": on, "last": ev[0]["at"] if ev else None, "last_text": f"{ev[0]['count']} row{'' if ev[0]['count'] == 1 else 's'}" if ev else ""})
    for r in streamrules.list_for(pid):
        ev = streamrules.events(r["id"], 1)
        recent = bool(ev) and time.time() - ev[0]["at"] < 3600
        out.append({**base, "kind": "stream", "name": r["name"], "url": f"/w/{pid}/rules/{r['id']}", "what": f"on {r['stream']}: {streamrules.describe(r['definition'])}", "id": r["id"],
                    "state": "off" if not r["enabled"] else "error" if r["error"] else "firing" if recent else "watching", "on": bool(r["enabled"]), "last": ev[0]["at"] if ev else None,
                    "last_text": (f"{ev[0]['key']} {ev[0]['what']}".strip() if ev else "") or r["error"]})
    for t in quality.list_for(pid):
        bad = [c for c in t["checks"] if c["last"] and not c["last"]["ok"]]
        out.append({**base, "kind": "quality", "name": t["name"], "url": f"/w/{pid}/lh/{t['catalog']}?schema={t['schema_name']}&table={t['table_name']}#quality", "what": f"{len(t['checks'])} check{'' if len(t['checks']) == 1 else 's'}",
                    "state": {"failing": "firing", "warning": "warning"}.get(t["state"], "watching" if t["schedule"] else "off"), "on": bool(t["schedule"]),
                    "last": max((c["last"]["at"] for c in bad), default=None), "last_text": "; ".join(f"{c['text']}: {c['last']['text']}" for c in bad)[:200]})
    return out


async def all_alerts(user, ws: str = "", kind: str = "", state: str = "") -> list[dict]:
    out = []
    for w in await mine(user):
        if not ws or w["pid"] == ws:
            out += alerts_of(w)
    out = [a for a in out if (not kind or a["kind"] == kind) and (not state or a["state"] == state)]
    return sorted(out, key=lambda a: (ORDER.index(a["state"]), -(a["last"] or 0), a["name"].lower()))


async def streams(user) -> list[dict]:
    """Every eventstream of somebody's workspaces, with what listens to it (the counts come apart: they ask the broker)."""
    ws = [w for w in await mine(user) if rt.info(w["pid"]) is not None]

    async def one(w):
        try:
            names = await asyncio.wait_for(rt.topics(w["pid"]), 15)
        except Exception as e:                           # noqa: BLE001 — one workspace doesn't hide the others
            log.info("streams of %s: %s", w["pid"], e)
            return []
        rules = {}
        for r in streamrules.list_for(w["pid"]):
            rules.setdefault(r["stream"], []).append(r["name"])
        starts = {}
        for p in pl.list_for(w["pid"]):
            for t in p["settings"].get("triggers") or []:
                if t.get("kind") == "stream":
                    starts.setdefault(t["stream"], []).append(p["name"])
        return [{"pid": w["pid"], "workspace": w["name"], "name": t["short"], "url": f"/w/{w['pid']}/eventstreams/{t['short']}", "partitions": t["partitions"],
                 "alerts": rules.get(t["short"], []), "pipelines": starts.get(t["short"], [])} for t in names]
    return [s for rows in await asyncio.gather(*(one(w) for w in ws)) for s in rows]
