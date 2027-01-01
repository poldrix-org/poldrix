"""Platform status (platform admins): the whole environment on one page you'd leave open on a
second screen. The host and its containers come from sysmon (images/sysmon), a small read-only
collector that is the only thing here with the Docker socket and the host's /proc: Studio asks it
over an internal network with a shared secret and gets aggregates back, never container
configuration. Who's working and what's running comes from the clients Studio already has, with
the rights it already has: its own sessions table and run queue (runs.py), the hub (Studio's service token), Trino as the admin themselves (system.runtime.queries: everyone's queries only if the
admin is a Trino admin, TRINO_ADMIN_USERS; otherwise their own), Studio's jobs table, RisingWave
as root (realtime.py's existing credentials) and the SeaweedFS master's volume status (Studio is
already on the storage network for its shell).

Read-only in v1. Later admin actions (restart a service, stop a server, prune images) go here as
functions called from POST routes behind web.common._admin (step-up), and through a collector endpoint
that does exactly one thing each, never a general Docker proxy."""
import asyncio
import json
import re
import time

import httpx

from . import config, db, monitor as mon, pipelines as pl, realtime as rt, services as svc
from .auth import User

# (key, label, compose services); the notebook servers, pipeline runs and test sources join their
# group by name / role (group_of)
GROUPS = [
    ("edge", "Edge", ["traefik", "tls-gate", "oauth2-proxy"]),
    ("auth", "Catalog & sign-in", ["keycloak", "lakekeeper", "lakekeeper-migrate", "openfga", "openfga-migrate",
                                   "opa", "opa-policies", "poldrix-db", "poldrix-init"]),
    ("storage", "Storage", ["seaweed-master", "seaweed-volume", "seaweed-filer", "seaweed-s3", "seaweed-backup"]),
    ("query", "Query", ["trino"]),
    ("studio", "Studio", ["studio", "sysmon", "docker-guard"]),
    ("notebooks", "Notebooks", ["jupyterhub", "notebook-image"]),
    ("pipelines", "Pipelines", ["pipelines-image"]),
    ("realtime", "Real-time", ["kafka", "risingwave"]),
    ("governance", "Governance", ["openmetadata-server", "openmetadata-search", "openmetadata-migrate",
                                  "openmetadata-keys", "metadata-sync"]),
    ("ml", "Machine learning", ["mlflow", "mlflow-gc"]),
    ("bi", "Reports (BI)", ["superset"]),
    ("tests", "Test fixtures", []),
    ("other", "Other", []),
]
SERVICE_GROUP = {s: key for key, _, services in GROUPS for s in services}
# run once per deploy and exit 0; "Created" means a deploy didn't get to them (it happened to
# opa-policies before): shown loudly
ONE_SHOT = {"poldrix-init", "lakekeeper-migrate", "openfga-migrate", "openmetadata-migrate", "opa-policies",
            "tls-gate", "notebook-image", "pipelines-image", "openmetadata-keys"}
BAD, WARN, OK, INFO = "bad", "warn", "ok", "info"
SEVERITY = {BAD: 0, WARN: 1, INFO: 2, OK: 3}
DISK_WARN, DISK_BAD, MEM_WARN, CTR_MEM_WARN = 85, 95, 90, 90
STARTUP = 120                   # seconds after the machine's boot in which restarts are only waiting for each other
BACKUP_STALE = 9000             # 2.5 h, as poldrix-backup check for hourly backups (the host reports its own: backup_stale)
ACTIVE_WINDOW = 600             # a session refreshed in the last ~10-15 min (tokens live 5 min)
COLLECTOR_TIMEOUT = 4
# what a container row may lack (stopped: no stats; no container at all: nothing)
ROW_KEYS = ("cpu", "mem", "mem_pct", "mem_limit", "restarts", "startup", "up_since", "started_at", "finished_at", "image",
            "health", "net_rx_bps", "net_tx_bps", "blk_read_bps", "blk_write_bps")
_cache: dict[str, tuple[float, object]] = {}


class Unavailable(Exception):
    pass


def require_admin(user: User):
    """Platform admins only. No step-up (unlike People): this is a read-only page meant to stay open
    on a wall screen, and would otherwise bounce to the 2FA prompt every hour; actions added
    later go through web.common._admin, which asks for it."""
    if user.kind != "admin":
        raise svc.Forbidden("Platform admins only.")


async def collector(path: str, timeout: float | None = None) -> dict:
    """GET one of sysmon's three answers."""
    try:
        async with httpx.AsyncClient(timeout=timeout or COLLECTOR_TIMEOUT) as c:
            r = await c.get(f"{config.SYSMON_URL}{path}", headers={"Authorization": f"Bearer {config.SYSMON_SECRET}"})
    except httpx.HTTPError as e:
        raise Unavailable(f"the collector (sysmon) didn't answer: {type(e).__name__}")
    if r.status_code != 200:
        raise Unavailable(f"the collector (sysmon) answered {r.status_code}")
    return r.json()


async def _cached(key: str, ttl: float, make):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = await make()
    _cache[key] = (time.time(), val)
    return val


# ── containers ──────────────────────────────────────────────────────────────
def nb_user(name: str) -> str:
    """poldrix-nb-<name>: DockerSpawner escapes characters outside [a-z0-9] as -<hex>."""
    return re.sub(r"-([0-9a-f]{2})", lambda m: chr(int(m[1], 16)), name.removeprefix("poldrix-nb-"))


def group_of(c: dict) -> str:
    labels = c.get("labels") or {}
    if c["name"].startswith("poldrix-nb-"):
        return "notebooks"
    role = labels.get("poldrix.role")
    if role == "pipeline-run":
        return "pipelines"
    if role == "test-source":
        return "tests"
    return SERVICE_GROUP.get(labels.get("com.docker.compose.service", ""), "other")


def judge(c: dict) -> tuple[str, str]:
    """(level, what to say) for one container."""
    service = (c.get("labels") or {}).get("com.docker.compose.service", "")
    state, health, code = c.get("state"), c.get("health"), c.get("exit_code")
    if service in ONE_SHOT:
        if state == "exited":
            return (OK, "done") if code == 0 else (BAD, f"failed (exit {code})")
        if state == "created":
            return BAD, "never ran: left in Created by a deploy"
        if state == "running":
            return INFO, "running (one-shot)"
    if state == "created":
        return BAD, "never started: left in Created by a deploy"
    if state == "restarting":
        return BAD, f"restarting ({c.get('restarts', 0)} restarts)"
    if state in ("exited", "dead"):
        if c.get("oom_killed"):
            return BAD, "killed: out of memory"
        if (c.get("labels") or {}).get("poldrix.role") == "pipeline-run" and code == 0:
            return OK, "finished"
        return BAD, f"stopped (exit {code})"
    if state == "paused":
        return WARN, "paused"
    if health == "unhealthy":
        return BAD, f"unhealthy ({c.get('failing_streak') or '?'} failed checks)"
    if health == "starting":
        return WARN, "starting"
    limit = c.get("mem_limit")
    if limit and c.get("mem") and 100 * c["mem"] / limit >= CTR_MEM_WARN:
        return WARN, "memory near its limit"
    if c.get("restarts"):
        return INFO, f"restarted {c['restarts']}×"
    return OK, health or state or "?"


def at_startup(c: dict, booted: float | None) -> bool:
    """Were all its restarts while the machine started? Docker follows depends_on when deploying, not at boot: what needs Keycloak
    tries again until that's there. Up without a break since STARTUP seconds after the boot: they were all before that."""
    up = _iso(c.get("started_at"))
    return bool(booted and up and c.get("state") == "running" and c.get("restarts") and -5 <= up - booted <= STARTUP)


def label(c: dict) -> str:
    labels = c.get("labels") or {}
    if c["name"].startswith("poldrix-nb-"):
        return nb_user(c["name"])
    return labels.get("com.docker.compose.service") or c["name"]


def groups(containers: list[dict], now: float | None = None, booted: float | None = None) -> list[dict]:
    """Containers by group, worst first within each group, with counts and the worst level."""
    now = now or time.time()
    by: dict[str, list] = {}
    for c in containers:
        startup = at_startup(c, booted)
        level, note = judge({**c, "restarts": 0} if startup else c)
        mem_of = c.get("mem_limit")
        by.setdefault(group_of(c), []).append({
            **dict.fromkeys(ROW_KEYS), **c, "level": level, "note": note, "label": label(c), "startup": startup, "up_since": _iso(c.get("started_at")),
            "mem_pct": round(100 * c["mem"] / mem_of, 1) if mem_of and c.get("mem") is not None else None})
    present = {(c.get("labels") or {}).get("com.docker.compose.service") for c in containers}
    out = []
    for key, title, services in GROUPS:
        rows = by.get(key, [])
        for s in services:                       # a service with no container at all
            if s not in present:
                rows.append({**dict.fromkeys(ROW_KEYS), "label": s, "name": "", "level": WARN, "note": "no container",
                             "state": "missing"})
        if not rows:
            continue
        rows.sort(key=lambda r: (SEVERITY[r["level"]], r["label"]))
        out.append({"key": key, "title": title, "rows": rows, "level": rows[0]["level"],
                    "running": sum(r.get("state") == "running" for r in rows), "count": len(rows),
                    "cpu": round(sum(r.get("cpu") or 0 for r in rows), 1), "mem": sum(r.get("mem") or 0 for r in rows)})
    return out


def _iso(s) -> float | None:
    import datetime as dt
    if not s or s.startswith("0001-"):
        return None
    try:
        return dt.datetime.fromisoformat(re.sub(r"(\.\d{6})\d*", r"\1", s).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


# ── host ────────────────────────────────────────────────────────────────────
def host_problems(h: dict, now: float | None = None) -> list[tuple[str, str]]:
    now = now or time.time()
    out = []
    for fs in h.get("fs") or []:
        pct = fs.get("pct") or 0
        if pct >= DISK_WARN:
            out.append((BAD if pct >= DISK_BAD else WARN, f"Disk {', '.join(fs['paths'])} is {pct:.0f}% full"))
    mem = h.get("mem") or {}
    if mem.get("total") and 100 * mem["used"] / mem["total"] >= MEM_WARN:
        out.append((WARN, f"Memory {100 * mem['used'] / mem['total']:.0f}% used"))
    n = (h.get("cpu") or {}).get("n") or 1
    if (h.get("load") or [0])[0] > 2 * n:
        out.append((WARN, f"Load {h['load'][0]:.1f} on {n} cores"))
    b = h.get("backup")
    if b is None:
        out.append((WARN, "No backup recorded (/var/backups/poldrix/last-ok)"))
    elif now - b > (h.get("backup_stale") or BACKUP_STALE):
        out.append((BAD, f"Last backup stored {int((now - b) // 3600)} h ago"))
    return out


def spark(values: list, width: int = 220, height: int = 40, vmax: float | None = None) -> str:
    """SVG polyline points for a sparkline (oldest left); empty with fewer than two values."""
    vals = [v for v in values if v is not None]
    if len(vals) < 2:
        return ""
    top = vmax or max(vals) or 1
    step = width / (len(vals) - 1)
    return " ".join(f"{i * step:.1f},{height - min(v, top) / top * (height - 2) - 1:.1f}" for i, v in enumerate(vals))


RESTORE_TESTED = 90 * 86400     # a restore test older than this, or of a backup older than this, says little about tonight's


def restorable(h: dict | None, now: float | None = None) -> dict:
    """Can this platform be restored? {"level", "word", "why"} and what is known of the last backup, where it's kept, the last
    restore test (scripts/dr_verify_drill.py leaves its result; sysmon reads it) and what would be lost now. "yes" only after a
    restore test that passed, lately, of a backup that wouldn't go with the data's disk. What isn't known says so."""
    now, h = now or time.time(), h or {}
    last, kept, test = h.get("backup"), h.get("backup_kept"), h.get("restore_test")
    out = {"last": last, "kept": kept, "test": test, "known": "backup" in h, "told": "restore_test" in h}
    fresh = bool(test and test["at"] and now - test["at"] < RESTORE_TESTED and (not test["of"] or now - test["of"] < RESTORE_TESTED))
    if not out["known"]:
        answer = (INFO, "not known", "The host's numbers can't be read now.")
    elif last is None:
        answer = (BAD, "no", "There is no backup to restore.")
    elif test and test["status"] == "FAIL":
        answer = (BAD, "no", "The last restore test failed" + (f": {', '.join(test['open'])}." if test["open"] else "."))
    elif kept and kept["disk"] == "same":
        answer = (WARN, "not if the disk dies", "The backup is on the same disk as the data.")
    elif not out["told"] or (test and not test["status"]):
        answer = (INFO, "not known", "The last restore test's result can't be read.")
    elif test is None:
        answer = (WARN, "not tested", "Nobody restored a backup to check it, as far as is recorded.")
    elif not fresh:
        answer = (WARN, "not tested lately", f"The last restore test, or the backup it used, is more than {RESTORE_TESTED // 86400} days old.")
    elif test["status"] == "PARTIAL":
        answer = (WARN, "partly tested", "Not checked in the last restore test" + (f": {', '.join(test['open'])}." if test["open"] else ": part of it."))
    else:
        answer = (OK, "yes", "")
    return {**out, **dict(zip(("level", "word", "why"), answer))}


async def live() -> dict:
    """Host + containers (the 5-second part of the page)."""
    host, ctrs = await asyncio.gather(collector("/v1/host"), collector("/v1/containers"), return_exceptions=True)
    out = {"host": None, "groups": [], "problems": [], "errors": [], "now": time.time()}
    if isinstance(host, Exception):
        out["errors"].append(str(host))
    else:
        out["host"] = host
        out["problems"] += host_problems(host)
    if isinstance(ctrs, Exception):
        out["errors"].append(str(ctrs))
    else:
        out["groups"] = groups(ctrs.get("containers") or [], booted=out["now"] - out["host"]["uptime"] if (out["host"] or {}).get("uptime") else None)
        for g in out["groups"]:
            out["problems"] += [(r["level"], f"{g['title']}: {r['label']} {r['note']}") for r in g["rows"]
                                if r["level"] in (BAD, WARN)]
    from .services import OPA_PUBLISHED                     # (rules saved in Studio that the query engine doesn't have yet)
    if OPA_PUBLISHED["failed_since"]:
        out["problems"].append((BAD, f"Access rules: Studio couldn't write them for the query engine since "
                                     f"{time.strftime('%H:%M', time.localtime(OPA_PUBLISHED['failed_since']))} "
                                     f"({OPA_PUBLISHED['error']}); it keeps trying every minute"))
    out["problems"].sort(key=lambda p: SEVERITY[p[0]])
    out["restore"] = restorable(out["host"], out["now"])
    return out


BAR_TTL, BAR_QUERIES_TTL = 8, 30


async def bar(user: User) -> dict:
    """The status bar along the bottom (platform admins who turned it on): a few numbers from sysmon, whose answers are
    kept 8 s for everybody, so more open pages don't ask more; the SQL engine is asked at most every 30 s."""
    from . import runs as rq
    out = dict(await _cached("bar", BAR_TTL, _bar))
    counts = rq.counts()
    q = await _cached(f"bar-queries:{user.sub}", BAR_QUERIES_TTL, lambda: _try(trino_activity(user), 4))
    return {**out, "running": sum(v for k, v in counts.items() if k != "QUEUED"), "queued": counts["QUEUED"],
            "queries": q.get("running")}


async def _bar() -> dict:
    now_ = await live()
    h, out = now_["host"], {"parts": [], "level": OK, "text": "All services running"}
    services = [(r["level"], f"{r['label']} {r['note']}") for g in now_["groups"] for r in g["rows"]
                if r["level"] in (BAD, WARN) and not (r.get("name") or "").startswith("poldrix-run-")]      # (a run that failed isn't a service that's down)
    if now_["errors"]:
        out |= {"level": WARN, "text": "The services' state isn't known"}
    elif services:
        worst = min((lv for lv, _ in services), key=SEVERITY.get)
        out |= {"level": worst, "text": services[0][1] if len(services) == 1 else f"{len(services)} services need a look"}
    if h:
        mem, cpu = h.get("mem") or {}, (h.get("cpu") or {}).get("pct")
        if cpu is not None:
            out["parts"].append({"text": f"CPU {cpu:.0f}%", "level": OK, "url": "/admin/status"})
        if mem.get("total"):
            pct, g = 100 * mem["used"] / mem["total"], 2 ** 30
            tight = pct >= MEM_WARN
            out["parts"].append({"text": f"Memory {mem['used'] / g:.1f} of {mem['total'] / g:.1f} GB" + (f" ({pct:.0f}%)" if tight else ""),
                                 "level": WARN if tight else OK, "url": "/admin/status"})
        pct = max((f.get("pct") or 0 for f in h.get("fs") or []), default=None)
        if pct is not None:
            out["parts"].append({"text": f"Disk {pct:.0f}%", "level": BAD if pct >= DISK_BAD else WARN if pct >= DISK_WARN else OK, "url": "/admin/capacity"})
    return out


# ── activity (Studio's own clients) ────────────────────────────────────────
def studio_sessions(now: float | None = None) -> dict:
    now = now or time.time()
    active = db.q("select distinct username from sessions where expires_at > ? order by username", now - ACTIVE_WINDOW)
    signed_in = db.q("select count(distinct sub) n from sessions")[0]["n"]
    return {"active": [r["username"] for r in active], "signed_in": signed_in}


async def hub_activity(user: User) -> dict:
    r = await svc.hub("GET", "/users", params={"state": "active"})
    servers = [u["name"] for u in (r.json() if r.status_code == 200 else [])]
    ks = await mon.kernels(user, [])
    return {"servers": sorted(servers), "kernels": len(ks), "busy": sum(k["state"] == "busy" for k in ks)}


async def trino_activity(user: User) -> dict:
    """Queries Trino remembers (running, queued, and recently finished/failed): everyone's if the
    admin is a Trino admin (OPA, TRINO_ADMIN_USERS), else their own."""
    _, rows = await svc.run_sql(user, "SELECT state, count(*) FROM system.runtime.queries GROUP BY state", limit=50)
    by = dict(rows)
    return {"running": max(0, by.get("RUNNING", 0) - 1),          # minus this query
            "queued": by.get("QUEUED", 0), "failed": by.get("FAILED", 0), "finished": by.get("FINISHED", 0)}


def runs_activity(names: dict[str, str], now: float | None = None) -> dict:
    """The run queue (runs.py): running and queued now, and the runs that failed in the last 24 hours."""
    from . import approvals, runs as rq
    now = now or time.time()
    live = rq.counts()
    got = sorted(rq.find(statuses=["FAILURE"], ended_since=now - 86400, limit=50), key=lambda r: r["ended"] or 0, reverse=True)
    waiting = approvals.paused_runs([r["id"] for r in got])          # (paused for an answer: not failed)
    failed = []
    for r in got:
        if r["id"] in waiting:
            continue
        pid, pipeline_id = r["workspace_id"], r["pipeline_id"]
        rows = db.q("select name from pipelines where project_id=? and id=?", pid, pipeline_id) if pid and pipeline_id else []
        name = rows[0]["name"] if rows else r["tags"].get("poldrix/pipeline-name") or ""
        failed.append({"name": name or f"Run {r['id'][:8]}", "workspace": names.get(pid, ""), "pid": pid, "pipeline_id": pipeline_id,
                       "run_id": r["id"], "at": r["ended"], "known": bool(rows), "ws_known": pid in names,
                       "gone": bool(pid) and pid not in names})
    return {"queued": live["QUEUED"], "running": sum(v for k, v in live.items() if k != "QUEUED"), "failed": failed,
            "limits": rq.LIMITS}


_STARTED = re.compile(r"started run ([0-9a-f]{8})$")


def _last_runs(pipeline_ids: list[int]) -> dict[int, dict]:
    """Each pipeline's latest run that ended, however it started, by pipeline id."""
    from . import approvals, runs as rq
    rows = db.q("select r.id, r.pipeline_id, r.status, r.tags, r.created, r.started, r.ended from json_each(?) p join runs r on r.id = "
                f"(select id from runs where pipeline_id = p.value and status in ({','.join('?' * len(rq.ENDED))}) order by created desc limit 1)",
                json.dumps(sorted(set(pipeline_ids))), *rq.ENDED)
    paused = approvals.paused_runs([r["id"] for r in rows if r["status"] == "FAILURE"])          # (waits for an answer: not failed)
    return {r["pipeline_id"]: {"id": r["id"], "status": paused.get(r["id"], r["status"]), "created": r["created"],
                               "at": r["ended"] or r["started"] or r["created"], "trigger": json.loads(r["tags"] or "{}").get("poldrix/trigger", "")}
            for r in rows}


def run_queue(names: dict[str, str], now: float | None = None) -> dict:
    """The admin Runs page: the runs that run or wait, across workspaces, why each waits, how full each limit is, and
    the schedules with their next run and what they last did."""
    from . import launcher, runs as rq, schedules
    now = now or time.time()
    live = rq.find(statuses=["QUEUED", *rq.ACTIVE], limit=1000)
    pipelines = {r["id"]: r["name"] for r in db.q("select id, name from pipelines")}
    why = rq.why_waiting()
    active = [r["tags"] for r in live if r["status"] in rq.ACTIVE]

    def lane(t: dict) -> str:
        kind = "streaming" if "poldrix/streaming" in t else "batch" if "poldrix/batch" in t else ""
        own = next((f"its workspace's {n} at once" for k, n in rq.LANES.items() if k in t), "")
        return ", ".join(x for x in (kind, own) if x)

    rows = [{"id": r["id"], "status": r["status"], "pid": r["workspace_id"], "workspace": names.get(r["workspace_id"], ""),
             "pipeline_id": r["pipeline_id"], "pipeline": pipelines.get(r["pipeline_id"]) or r["tags"].get("poldrix/pipeline-name") or "",
             "known": r["pipeline_id"] in pipelines, "trigger": r["tags"].get("poldrix/trigger", ""), "by": r["tags"].get("poldrix/by", ""),
             "queued": r["created"], "started": r["started"], "lane": lane(r["tags"]), "why": why.get(r["id"], "")}
            for r in sorted(live, key=lambda r: r["created"])]
    limits = [{"name": "All runs", "used": len(active), "limit": rq.LIMITS["runs"], "env": "POLDRIX_RUNS_AT_ONCE"},
              {"name": "Batch runs", "used": sum("poldrix/batch" in t for t in active), "limit": rq.LIMITS["poldrix/batch"], "env": "POLDRIX_BATCH_RUNS"},
              {"name": "Streaming jobs", "used": sum("poldrix/streaming" in t for t in active), "limit": rq.LIMITS["poldrix/streaming"], "env": "POLDRIX_STREAMING_JOBS"}]
    lanes = {}
    for t in active:
        for k, n in rq.LANES.items():
            if k in t:
                lanes.setdefault(t[k], {"pid": t[k], "workspace": names.get(t[k], ""), "used": 0, "limit": n})["used"] += 1
    scheduled = []
    for p in pl.all_specs():
        notes = {json.dumps(x["schedule"], sort_keys=True): x for x in rq.schedule_notes(p["id"])}
        for e in p.get("schedules") or []:
            try:
                nxt = schedules.next_of(e, 1)
            except Exception:                                        # noqa: BLE001 — shown without a next run
                nxt = []
            note = notes.get(rq.schedule_key(e))
            scheduled.append({"pid": p["workspace_id"], "workspace": names.get(p["workspace_id"], ""), "pipeline_id": p["id"],
                              "pipeline": p["name"], "when": schedules.describe_entry({**e, "on": True}), "on": schedules.is_on(e),
                              "next": nxt[0].timestamp() if nxt else None,
                              "note": note["outcome"] if note and note["outcome"] != "due" else "", "noted": note["at"] if note else None})
    last = _last_runs([s["pipeline_id"] for s in scheduled])
    for s in scheduled:
        r = last.get(s["pipeline_id"])
        # a due time that started nothing (skipped, not started) is the news, until a later run ends
        s["last"] = r if r and (not s["note"] or _STARTED.search(s["note"]) or r["created"] >= (s["noted"] or 0)) else None
        s["failed"] = s["last"]["status"] == "FAILURE" if s["last"] else "not started:" in s["note"]
    scheduled.sort(key=lambda x: (not x["on"], not x["failed"], x["next"] is None, x["next"] or 0))
    return {"rows": rows, "limits": limits, "lanes": sorted(lanes.values(), key=lambda x: x["workspace"] or x["pid"]),
            "schedules": scheduled, "paused": rq.PAUSED, "launcher": launcher.describe(), "start_wait": rq.START_WAIT,
            "log_days": rq.LOG_DAYS, "t": now}


def jobs_activity(now: float | None = None) -> dict:
    now = now or time.time()
    running = db.q("select title, kind, who, started from jobs where status='running' order by started")
    failed = db.q("select count(*) n from jobs where status in ('failed', 'interrupted') and finished >= ?", now - 86400)
    return {"running": running, "failed": failed[0]["n"]}


async def _realtime_counts() -> dict:
    """What all eventhouses have (each its own database: one's catalog only knows what is in it); {} when one doesn't answer."""
    few = asyncio.Semaphore(4)

    async def one(tag: str):
        async with few:
            _, rows = await rt._root(f"ws_{tag}", ["SELECT (SELECT count(*) FROM rw_catalog.rw_sources), "
                                                   "(SELECT count(*) FROM rw_catalog.rw_materialized_views), "
                                                   "(SELECT count(*) FROM rw_catalog.rw_sinks)"], fetch_last=True)
        return rows[0]
    try:
        got = await asyncio.wait_for(asyncio.gather(*(one(r["tag"]) for r in db.q("select tag from realtime where tag <> ''"))), 8)
    except (svc.ApiError, asyncio.TimeoutError):
        return {}
    return dict(zip(("sources", "views", "sinks"), (sum(x) for x in zip(*got))))


async def realtime_activity() -> dict:
    enabled = db.q("select count(*) n from realtime")[0]["n"]
    out = {"workspaces": enabled}
    if enabled:
        out |= await _cached("realtime", 60, _realtime_counts)
    return out


async def _try(coro, timeout: float = 10):
    """Each source on its own: one that's down or slow shows as such, the others still show."""
    try:
        return await asyncio.wait_for(coro, timeout)
    except Exception as e:
        return {"error": str(e)[:200] or type(e).__name__}


async def activity(user: User) -> dict:
    async def make():
        try:
            names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(user)}
        except Exception:
            names = {}
        try:                                              # (every live workspace's name, for runs of workspaces the person isn't in)
            from . import datagov
            names = {**await datagov.workspace_names(), **names}
        except Exception:
            pass
        hub, trino, realtime = await asyncio.gather(_try(hub_activity(user)), _try(trino_activity(user)), _try(realtime_activity()))
        try:
            runs = runs_activity(names)
        except Exception as e:                                       # noqa: BLE001 — shown as unavailable, the rest still shows
            runs = {"error": str(e)[:200] or type(e).__name__}
        return {"sessions": studio_sessions(), "hub": hub, "trino": trino, "runs": runs,
                "jobs": jobs_activity(), "realtime": realtime, "t": time.time()}
    return await _cached(f"activity:{user.sub}", 20, make)


# ── storage ─────────────────────────────────────────────────────────────────
def seaweed_usage(status: dict) -> dict:
    """The master's /vol/status: bytes and files per collection (an S3 bucket is a collection)."""
    per: dict[str, dict] = {}

    def walk(node):
        if isinstance(node, dict):
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                if isinstance(v, dict) and "Size" in v and "Id" in v:
                    c = per.setdefault(v.get("Collection") or "(default)", {"size": 0, "files": 0, "deleted": 0, "volumes": 0})
                    c["size"] += v.get("Size") or 0
                    c["files"] += (v.get("FileCount") or 0) - (v.get("DeleteCount") or 0)
                    c["deleted"] += v.get("DeletedByteCount") or 0
                    c["volumes"] += 1
                else:
                    walk(v)
    walk((status.get("Volumes") or {}).get("DataCenters") or status.get("Volumes") or {})
    vols = status.get("Volumes") or {}
    return {"collections": dict(sorted(per.items(), key=lambda kv: -kv[1]["size"])),
            "free_slots": vols.get("Free"), "max_slots": vols.get("Max")}


async def seaweed() -> dict:
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(f"{config.SEAWEED_MASTER_URL}/vol/status")
    r.raise_for_status()
    return seaweed_usage(r.json())


async def storage() -> dict:
    async def make():
        sw, df = await asyncio.gather(_try(seaweed()), _try(collector("/v1/docker-df")))
        return {"seaweed": sw, "bucket": config.S3_BUCKET, "docker": df, "t": time.time()}
    return await _cached("storage", 300, make)


# ── formatting (template filters) ──────────────────────────────────────────
def fmt_bytes(n, rate: bool = False) -> str:
    if n is None:
        return "—"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            s = f"{n:.0f} {unit}" if unit == "B" or n >= 100 else f"{n:.1f} {unit}"
            return s + ("/s" if rate else "")
        n /= 1024
    return ""
