"""What's going on across somebody's workspaces: every alert (on SQL, streams, data quality), and every eventstream."""
import asyncio
import logging
import time

from . import alerts, db, nbstore, pipelines as pl, quality, realtime as rt, streamrules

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


# ── what needs somebody (home) ────────────────────────────────────────────
_needs: dict[str, tuple[float, list]] = {}
_working: dict[str, asyncio.Task] = {}
NEEDS_TTL = 60


def needs_known(user) -> list[dict] | None:
    """What needs this person as counted in the last minute; None: not known (needs() counts it)."""
    at, rows = _needs.get(user.sub, (0.0, []))
    return rows if time.time() - at < NEEDS_TTL else None


async def _count_needs(user) -> list[dict]:
    from . import datagov, monitor, services as svc
    out = []
    firing = await all_alerts(user, state="firing")
    if firing:
        kinds = {k: sum(a["kind"] == k for a in firing) for k in KINDS}
        out.append({"n": len(firing), "what": f"alert{'' if len(firing) == 1 else 's'} firing", "url": "/alerts?state=firing", "level": "bad",
                    "about": "Tables behind or failing their checks" if kinds["quality"] == len(firing) else
                    ", ".join(f"{n} {KINDS[k][0].lower() + KINDS[k][1:] if k != 'alert' else KINDS[k]}" for k, n in kinds.items() if n)})
    wss = {w["project-id"]: w["project-name"] for w in await svc.my_workspaces(user)}
    failed = monitor.filter_runs(user, await monitor.runs(user, wss), "failed", range_="7d")      # (what Monitor shows behind the link)
    if failed:
        where = sorted({r["workspace"] for r in failed}, key=str.lower)
        out.append({"n": len(failed), "what": f"run{'' if len(failed) == 1 else 's'} failed in 7 days", "url": "/monitor?view=runs&status=failed", "level": "bad",
                    "about": f"In {' and '.join(where)}" if len(where) < 3 else f"In {len(where)} workspaces"})
    todo = datagov.todo_count(user)
    if todo:
        out.append({"n": todo, "what": f"table{'' if todo == 1 else 's'} need{'s' if todo == 1 else ''} you", "url": "/governance", "level": "warn", "about": "Your Data Governance to-do"})
    return out


async def needs(user) -> list[dict]:
    """What needs this person: firing alerts, failed runs, their governance to-do ([{n, what, about, url, level}], without
    what there's none of). Alerts look at every workspace, so it's counted at most once a minute per person."""
    if (known := needs_known(user)) is not None:
        return known
    t = _working.get(user.sub)
    if t is None:
        t = _working[user.sub] = asyncio.create_task(_count_needs(user))
        t.add_done_callback(lambda _: _working.pop(user.sub, None))
    rows = await asyncio.shield(t)
    now = time.time()
    for k in [k for k, (at, _) in _needs.items() if now - at > NEEDS_TTL]:
        _needs.pop(k, None)
    _needs[user.sub] = (now, rows)
    return rows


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
