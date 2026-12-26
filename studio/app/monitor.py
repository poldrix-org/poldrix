"""Monitor (Fabric: Monitor hub): runs across a person's workspaces, with filters (status,
workspace, item type, time range, who started it, name), each failure's reason inline, rerun and
cancel; per-pipeline health; upcoming scheduled runs; active sessions (notebook kernels, running
SQL queries) with Stop; and a count of failures since the person last looked (the sidebar badge).

Runs come from three places: pipeline runs (runs.py; scheduled notebooks, mirrors, alerts and lake
view schedules are pipelines too), lake view refreshes people start (SQL, notebooks), and
Studio's background jobs (Load to table, Refresh all). Only the workspaces a person belongs to
(platform admins: all of them); one seen only through a shared table isn't theirs to watch."""
import asyncio
import json
import re
import statistics
import time
from urllib.parse import quote

import httpx

from . import config, db, jobs, nbstore, pipelines as pl, schedules, services as svc
from .auth import User

RANGES = {"24h": ("Last 24 hours", 86400), "7d": ("Last 7 days", 7 * 86400), "30d": ("Last 30 days", 30 * 86400)}
TYPES = {"pipeline": "Pipeline", "notebook": "Scheduled notebook", "mirror": "Mirror", "alert": "Alert",
         "lakeview": "Lake view refresh", "job": "Background job"}
STATUSES = {"failed": "Failed", "running": "Running", "success": "Succeeded", "canceled": "Canceled"}
_RUN_STATUS = {"SUCCESS": "success", "FAILURE": "failed", "CANCELED": "canceled", "CANCELING": "running",
            "QUEUED": "running", "NOT_STARTED": "running", "STARTING": "running", "STARTED": "running",
            "MANAGED": "running"}
WINDOW = RANGES["30d"][1]            # fetched once (health needs it); the list filters within it
_cache: dict[str, tuple[float, list]] = {}
CACHE_TTL = 15

SCHEMA = """
create table if not exists monitor_seen (sub text primary key, seen real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def item_type(p: dict) -> str:
    kinds = [s.get("kind") for s in p.get("steps") or []]
    if pl.is_alert(p):
        return "alert"
    if kinds and all(k == "mirror" for k in kinds):
        return "mirror"
    if kinds == ["notebook"]:
        return "notebook"
    return "pipeline"


async def pipeline_runs(pid: str, since: float, limit=300) -> list[dict]:
    """A workspace's pipeline runs created since, newest first ({runId, status, creationTime, startTime, endTime, tags})."""
    from . import runs as rq
    out = [rq.summary(r) for r in rq.find(workspace_id=pid, since=since, limit=limit)]
    from . import approvals                               # (ended to wait for an answer: waiting, not failed)
    paused = approvals.paused_runs([r["runId"] for r in out if r["status"] == "FAILURE"])
    return [{**r, "status": paused[r["runId"]]} if r["runId"] in paused else r for r in out]


def latest(pids, per: int = 1, pipeline_ids=None) -> dict[int, list[dict]]:
    """Each pipeline's last runs, newest first, in Monitor's words: {pipeline id: [{run_id, status, start, end}]}."""
    from . import approvals, runs as rq
    got = rq.latest(pids, per, pipeline_ids)
    paused = approvals.paused_runs([r["id"] for rs in got.values() for r in rs if r["status"] == "FAILURE"])
    out = {}
    for pipe, rs in got.items():
        out[pipe] = []
        for r in rs:
            raw = paused.get(r["id"], r["status"])
            out[pipe].append({"run_id": r["id"], "status": _RUN_STATUS.get(raw, raw.lower()), "start": r["started"] or r["created"], "end": r["ended"]})
    return out


def recent(wss: dict[str, str], limit: int = 8, per: int = 8) -> list[dict]:
    """What ran lately in these workspaces ({pid: name}), one row for each pipeline, lake view refresh or background job:
    its last run, and up to `per` last results (oldest first)."""
    names = {p["id"]: (p, pid) for pid in wss for p in pl.list_for(pid)}
    out = []
    for i, rs in latest(wss, per).items():
        p, pid = names[i] if i in names else (None, None)
        if p:
            out.append({"kind": "pipeline", "name": p["name"], "pid": pid, "url": f"/w/{pid}/pipelines/{i}/runs/{rs[0]['run_id']}", "results": rs})
    lhs = {r["catalog"]: r["project_id"] for r in db.q("select catalog, project_id from lakehouses") if r["project_id"] in wss}
    once: dict[tuple, dict] = {}
    if lhs:                                                # (started by people; scheduled ones are pipeline runs already)
        for r in db.q(f"select catalog, status, started, finished from lake_view_runs where catalog in ({','.join('?' * len(lhs))}) "
                      "and who not like 'service-account-%' and trigger != 'job' order by id desc limit 100", *lhs):
            pid = lhs[r["catalog"]]
            once.setdefault(("lakeview", pid, r["catalog"]), {"kind": "lakeview", "name": f"Refresh lake views ({r['catalog']})", "pid": pid,
                                                             "url": f"/w/{pid}/lh/{r['catalog']}?pane=lakeviews", "results": []})["results"].append(
                {"status": "success" if r["status"] == "success" else "failed", "start": r["started"], "end": r["finished"]})
    for j in jobs.recent(wss, 100):
        once.setdefault(("job", j["project_id"], j["title"]), {"kind": "job", "name": j["title"], "pid": j["project_id"], "url": j["url"], "results": []})["results"].append(
            {"status": {"running": "running", "success": "success"}.get(j["status"], "failed"), "start": j["started"], "end": j["finished"]})
    out += once.values()
    out.sort(key=lambda r: r["results"][0]["start"] or 0, reverse=True)
    return [{**r, "workspace": wss[r["pid"]], "last": r["results"][0], "results": r["results"][:per][::-1]} for r in out[:limit]]


async def runs(user: User, wss: dict[str, str]) -> list[dict]:
    """Every run of the last 30 days in these workspaces ({pid: name}), newest first."""
    key = user.sub + "|" + ",".join(sorted(wss))
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < CACHE_TTL:
        return hit[1]
    since = time.time() - WINDOW
    pipes = {p["id"]: p for pid in wss for p in pl.list_for(pid)}
    gate = asyncio.Semaphore(8)

    async def of(pid):
        async with gate:
            try:
                return pid, await pipeline_runs(pid, since)
            except Exception:
                return pid, []
    out = []
    for pid, rs in await asyncio.gather(*(of(p) for p in wss)):
        for r in rs:
            tags = r["tags"]
            try:
                pipe_id = int(tags.get("poldrix/pipeline", "0"))
            except ValueError:
                continue
            p = pipes.get(pipe_id)
            out.append({
                "kind": "pipeline", "type": item_type(p) if p else "pipeline",
                "name": p["name"] if p else tags.get("poldrix/pipeline-name", "(deleted pipeline)"),
                "url": f"/w/{pid}/pipelines/{pipe_id}/runs/{r['runId']}" if p else None,
                "pid": pid, "workspace": wss[pid], "status": _RUN_STATUS.get(r["status"], r["status"].lower()),
                "raw_status": r["status"], "start": r["startTime"] or r["creationTime"], "end": r["endTime"],
                "trigger": tags.get("poldrix/trigger") or "", "by": tags.get("poldrix/by") or "",
                "pipeline_id": pipe_id, "exists": p is not None, "run_id": r["runId"], "message": "",
                "schedule": p.get("schedule") if p else ""})
    lhs = {r["catalog"]: r["project_id"] for r in db.q("select catalog, project_id from lakehouses")
           if r["project_id"] in wss}
    if lhs:
        marks = ",".join("?" * len(lhs))
        for r in db.q(f"select * from lake_view_runs where catalog in ({marks}) and started >= ? "
                      f"and who not like 'service-account-%' and trigger != 'job' order by id desc limit 500",
                      *lhs, since):
            pid = lhs[r["catalog"]]
            msg = ""
            if r["status"] != "success":
                try:
                    msg = "; ".join(f"{d.get('name', '')}: {d.get('message', '')}" for d in json.loads(r["detail"] or "[]")
                                    if d.get("status") not in ("success", "skipped") and d.get("message"))[:800]
                except (ValueError, AttributeError):
                    msg = ""
            out.append({"kind": "lakeview", "type": "lakeview", "name": f"Refresh lake views ({r['catalog']})",
                        "url": f"/w/{pid}/lh/{r['catalog']}?pane=lakeviews", "pid": pid, "workspace": wss[pid],
                        "status": "success" if r["status"] == "success" else "failed", "raw_status": r["status"],
                        "start": r["started"], "end": r["finished"], "trigger": r["trigger"], "by": r["who"],
                        "pipeline_id": None, "run_id": None, "message": msg, "explain": f"lakeview/{r['id']}"})
    for j in jobs.recent(wss, 500):
        if (j["started"] or 0) < since:
            continue
        st = {"running": "running", "success": "success"}.get(j["status"], "failed")
        out.append({"kind": "job", "type": "job", "name": j["title"], "url": j["url"], "pid": j["project_id"],
                    "workspace": wss.get(j["project_id"], ""), "status": st, "raw_status": j["status"],
                    "start": j["started"], "end": j["finished"], "trigger": "manual", "by": j["who"],
                    "pipeline_id": None, "run_id": None, "message": j["message"] if st == "failed" else "", "explain": f"job/{j['id']}"})
    out.sort(key=lambda r: r["start"] or 0, reverse=True)
    now = time.time()
    for k in [k for k, (at, _) in _cache.items() if now - at > CACHE_TTL]:
        del _cache[k]                                      # (stale entries go: one per person and set of workspaces)
    _cache[key] = (now, out)
    return out


def forget(user: User):
    for k in [k for k in _cache if k.startswith(user.sub + "|")]:
        _cache.pop(k, None)


def mine(user: User, r: dict) -> bool:
    return bool(r.get("by")) and r["by"] in {user.username, user.sub}


def filter_runs(user: User, rows: list[dict], status="", ws="", type_="", range_="7d", by="", q="") -> list[dict]:
    since = time.time() - RANGES.get(range_, RANGES["7d"])[1]
    q = q.strip().lower()
    wanted = {s for s in (status or "").split(",") if s in STATUSES}       # several at once: "failed,running"
    out = []
    for r in rows:
        if (r["start"] or 0) < since or (wanted and r["status"] not in wanted) or (ws and r["pid"] != ws) \
                or (type_ and r["type"] != type_):
            continue
        if by == "mine" and not mine(user, r):
            continue
        if by == "schedule" and r["trigger"] != "schedule":
            continue
        if q and q not in r["name"].lower() and q not in r["workspace"].lower():
            continue
        out.append(r)
    return out


def health(rows: list[dict], wss: dict[str, str], ws: str = "") -> list[dict]:
    """One row per pipeline: last 10 runs (oldest → newest), success rate, typical duration, last
    failure, schedule and next run."""
    by_pipe: dict[int, list] = {}
    for r in rows:
        if r["kind"] == "pipeline" and r.get("exists"):
            by_pipe.setdefault(r["pipeline_id"], []).append(r)
    out = []
    for pid, name in wss.items():
        if ws and pid != ws:
            continue
        for p in pl.list_for(pid):
            rs = by_pipe.get(p["id"], [])            # newest first
            done = [r for r in rs if r["status"] in ("success", "failed")]
            durs = [r["end"] - r["start"] for r in done if r["status"] == "success" and r["end"] and r["start"]]
            fails = [r for r in rs if r["status"] == "failed"]
            nxt = sorted(t for e in pl.schedules_of(p) for t in schedules.next_of(e, 1))
            out.append({"pid": pid, "workspace": name, "pipeline_id": p["id"], "name": p["name"],
                        "type": item_type(p), "url": f"/w/{pid}/pipelines/{p['id']}",
                        "recent": list(reversed(rs[:10])), "runs": len(rs),
                        "rate": round(100 * sum(r["status"] == "success" for r in done) / len(done)) if done else None,
                        "typical": statistics.median(durs) if durs else None,
                        "last_failure": fails[0] if fails else None,
                        "last": rs[0] if rs else None,
                        "schedule": " · ".join(pl.trigger_lines(p)),
                        "next": nxt[0].timestamp() if nxt else None})
    # the ones needing attention first: failing most recently, then least reliable, then by name
    out.sort(key=lambda h: (h["last"] is None or h["last"]["status"] != "failed",
                            h["rate"] if h["rate"] is not None else 101, h["name"].lower()))
    return out


def upcoming(wss: dict[str, str], ws: str = "", n_each: int = 3, horizon: int = 7 * 86400) -> list[dict]:
    """Scheduled runs in the next week, soonest first (each pipeline's next few)."""
    end = time.time() + horizon
    out = []
    for pid, name in wss.items():
        if ws and pid != ws:
            continue
        for p in pl.list_for(pid):
            times = sorted((t, i) for i, e in enumerate(pl.schedules_of(p)) for t in schedules.next_of(e, n_each))
            for t, i in times[:n_each]:
                if t.timestamp() <= end:
                    out.append({"at": t.timestamp(), "pid": pid, "workspace": name, "pipeline_id": p["id"],
                                "name": p["name"], "type": item_type(p), "url": f"/w/{pid}/pipelines/{p['id']}",
                                "schedule": schedules.describe_entry(pl.schedules_of(p)[i])})
    return sorted(out, key=lambda u: u["at"])


async def run_error(run_id: str) -> list[str]:
    """Why a pipeline run failed: its error lines (the last few)."""
    try:
        ev = await pl.run_events(run_id)
    except Exception:
        return []
    errs = [e["message"] for e in ev if e.get("level") == "ERROR" and e.get("message")
            and not e["message"].startswith(("Execution of step", "Execution of run"))]   # (older runs' engine wrappers)
    seen, out = set(), []
    for m in reversed(errs):
        if m not in seen:
            seen.add(m)
            out.append(m[:800])
        if len(out) == 3:
            break
    return list(reversed(out))


# ── failures since the person last looked (the sidebar badge) ──────────────
_badge: dict[str, tuple[float, int]] = {}
BADGE_TTL = 60


def seen(user: User) -> float:
    rows = db.q("select seen from monitor_seen where sub=?", user.sub)
    return rows[0]["seen"] if rows else time.time() - 86400


def mark_seen(user: User):
    db.x("insert or replace into monitor_seen values (?,?)", user.sub, time.time())
    _badge.pop(user.sub, None)


async def unseen_failures(user: User, wss: dict[str, str]) -> int:
    """Failed runs in these workspaces since the person last opened Monitor (at most a week back); cached a minute."""
    hit = _badge.get(user.sub)
    if hit and time.time() - hit[0] < BADGE_TTL:
        return hit[1]
    since = max(seen(user), time.time() - 7 * 86400)
    n = 0
    try:
        from . import approvals, runs as rq
        got = [r for r in rq.find(statuses=["FAILURE"], ended_since=since, limit=1000) if r["workspace_id"] in wss]
        waiting = approvals.paused_runs([r["id"] for r in got])             # (paused for an answer: not failed)
        n += sum(r["id"] not in waiting for r in got)
    except Exception:
        pass
    lhs = [r["catalog"] for r in db.q("select catalog, project_id from lakehouses") if r["project_id"] in wss]
    if lhs:
        marks = ",".join("?" * len(lhs))
        n += db.q(f"select count(*) n from lake_view_runs where catalog in ({marks}) and status != 'success' "
                  f"and finished >= ? and who not like 'service-account-%' and trigger != 'job'", *lhs, since)[0]["n"]
    if wss:
        marks = ",".join("?" * len(wss))
        n += db.q(f"select count(*) n from jobs where project_id in ({marks}) and status in ('failed', 'interrupted') "
                  f"and finished >= ?", *wss, since)[0]["n"]
    _badge[user.sub] = (time.time(), n)
    return n


# ── active sessions ─────────────────────────────────────────────────────────
def _ts(iso):
    import datetime as dt
    try:
        return dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
    except (AttributeError, ValueError):
        return None


def _abs(base: str) -> str:
    """A person's server URL as the hub gives it: absolute with user subdomains, else a path."""
    return config.HUB_PROXY.rstrip("/") + base if base.startswith("/") else base


async def kernels(user: User, wss_all: list[dict]) -> list[dict]:
    """Running notebook kernels: the person's own; a platform admin's view has everyone's."""
    folders = {v: k for k, v in nbstore.folder_names(wss_all).items()}      # folder -> pid
    names = {w["project-id"]: w["project-name"] for w in wss_all}
    if user.kind == "admin":
        r = await svc.hub("GET", "/users", params={"state": "active"})
        people = [(u["name"], (u.get("servers") or {}).get("", {}).get("url") or u.get("server"))
                  for u in (r.json() if r.status_code == 200 else [])]
    else:
        r = await svc.hub("GET", f"/users/{quote(user.username, safe='')}")
        people = [(user.username, r.json().get("server") if r.status_code == 200 else None)]
    out = []
    async with httpx.AsyncClient(timeout=15) as c:
        for who, base in people:
            if not base:
                continue
            base = _abs(base)
            h = await svc.server_headers(who)
            if not h:
                continue
            try:
                s = await c.get(f"{base}api/sessions", headers=h)
            except httpx.HTTPError:
                continue
            if s.status_code != 200:
                continue
            for sess in s.json():
                k = sess.get("kernel") or {}
                path = sess.get("path") or ""
                parts = path.split("/")
                pid = folders.get(parts[1]) if len(parts) == 3 and parts[0] == "shared" else None
                out.append({"who": who, "id": sess.get("id"), "path": path, "name": parts[-1].removesuffix(".ipynb"),
                            "pid": pid, "workspace": names.get(pid, ""),
                            "url": f"/w/{pid}/nb/{parts[-1]}" if pid else None,
                            "state": k.get("execution_state", "?"), "last_activity": _ts(k.get("last_activity")),
                            "connections": k.get("connections", 0), "mine": who == user.username})
    return out


SESSION_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


async def stop_kernel(user: User, who: str, session_id: str) -> str:
    """Stop one notebook session of a person's server. The id must be one of that server's own
    sessions (a UUID it lists right now): it goes into a URL sent with Studio's hub token, so
    anything else (e.g. "../../hub/api/users/x") could reach the hub's admin API."""
    if who != user.username and user.kind != "admin":
        raise svc.Forbidden("You can only stop your own notebooks.")
    if not SESSION_ID.match(session_id or ""):
        raise svc.ApiError("That isn't a notebook session.")
    r = await svc.hub("GET", f"/users/{quote(who, safe='')}")
    base = (r.json().get("server") if r.status_code == 200 else None) or ""
    if not base:
        return "none"
    base = _abs(base)
    h = await svc.server_headers(who)
    if not h:
        return "none"
    async with httpx.AsyncClient(timeout=20) as c:
        listed = await c.get(f"{base}api/sessions", headers=h)
        if listed.status_code != 200 or not any(x.get("id") == session_id for x in listed.json()):
            return "none"
        d = await c.delete(f"{base}api/sessions/{quote(session_id, safe='')}", headers=h)
    return "stopped" if d.status_code in (200, 204) else "none"


async def queries(user: User) -> list[dict]:
    """The person's queries running in the SQL engine (Trino shows each person only their own)."""
    try:
        cols, rows = await svc.run_sql(user, "SELECT query_id, state, query, created, source FROM system.runtime.queries "
                                             "WHERE state NOT IN ('FINISHED', 'FAILED') ORDER BY created", limit=200)
    except svc.ApiError:
        return []
    out = []
    for qid, state, text, created, source in rows:
        if "system.runtime.queries" in (text or ""):
            continue                                     # this very listing
        out.append({"id": qid, "state": state, "sql": " ".join((text or "").split())[:300],
                    "created": created.timestamp() if hasattr(created, "timestamp") else None, "source": source})
    return out


async def kill_query(user: User, query_id: str):
    """Cancel one of the person's queries (Trino checks it's theirs: it runs with their token)."""
    import re
    if not re.fullmatch(r"\d{8}_\d{6}_\d{5}_[a-z0-9]{5}", query_id):
        raise svc.ApiError("Not a query id.")
    async with httpx.AsyncClient(timeout=15) as c:
        r = await c.delete(f"https://{config.TRINO_HOST}/v1/query/{query_id}",
                           headers={"Authorization": f"Bearer {user.token}"})
    if r.status_code not in (200, 204):
        raise svc.ApiError(f"The SQL engine refused to stop it ({r.status_code}).")
