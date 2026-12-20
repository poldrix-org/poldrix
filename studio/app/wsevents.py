"""Workspace events as a stream (Fabric: Fabric workspace item events, job events, OneLake events in the Real-time hub).

A workspace admin switches it on (Settings → Workspace events). Studio then sends what happens in the workspace, as JSON,
to its eventstream `workspace_events`, where streaming alerts, the eventhouse and event triggers can use it like any other:

    {"type": "item" | "job" | "file", "action": "Created a pipeline", "target": "Nightly load", "who": "ann",
     "via": "studio" | "mcp" | "api", "ok": true, "at": "2026-11-26T21:03:44Z", "workspace": "<id>", "detail": {...}}
    {"type": "job", "action": "Run finished", "status": "SUCCESS" | "FAILURE", "pipeline": "...", "pipeline_id": 4,
     "run_id": "...", "trigger": "schedule", "seconds": 81, "url": "...", ...}

What's sent are the changes the audit log records (audit.record: every one, also repeats the log folds together), and every
pipeline run that ends (notify.run_finished: once per run, canceled ones too). Contributors and up can read an eventstream,
so an event carries less than the audit log (workspace admins only): who, what, which item, and a few plain fields, never
e-mail addresses, member ids, commit messages or error texts.
Events wait in a queue and go out every second or so, one batch per workspace, side by side, with a short time limit and a
producer kept per workspace: nothing a person does waits for Kafka. If a workspace's eventstream can't be reached (deleted,
real-time off), its events are dropped and it's left alone for a minute (said once in Studio's log). One Studio process
holds the queue (Studio runs one worker): events still queued when it stops are lost.
"""
import asyncio
import json
import logging
import threading
import time
from datetime import datetime, timezone

from . import db

log = logging.getLogger("studio.wsevents")
TOPIC = "workspace_events"
SCHEMA = """
create table if not exists workspace_events (project_id text primary key, by text, at real);
create table if not exists workspace_events_runs (run_id text primary key, at real);       -- runs whose end was sent (once each)
"""
_queue: dict[str, list[str]] = {}
_lock = threading.Lock()
_on: dict = {"at": 0.0, "v": set()}
_resting: dict[str, float] = {}                  # workspaces whose eventstream failed: until when they're left alone
_producers: dict = {}
MAX_QUEUED = 5000
DETAIL = ("name", "path", "pipeline", "table", "schema", "lakehouse", "kind", "type", "status", "item", "folder", "mode", "role")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def enabled(pid: str) -> bool:
    if time.time() - _on["at"] > 10:
        _on.update(at=time.time(), v={r["project_id"] for r in db.q("select project_id from workspace_events")})
    return pid in _on["v"]


async def switch(user, pid: str, on: bool) -> bool:
    """On: its eventstream is made (real-time must be on in the workspace); off: no more events (the eventstream stays)."""
    from . import realtime as rt, services as svc
    from .services import ApiError
    await svc.require(user, pid, "read_grants", "change what the workspace sends to its eventstreams")
    if on:
        if rt.info(pid) is None:
            raise ApiError("Turn on real-time for this workspace first (New item → Eventstream).")
        if TOPIC not in {t["short"] for t in await rt.topics(pid)}:
            await rt.create_topic(pid, TOPIC)
        db.x("insert or replace into workspace_events values (?,?,?)", pid, user.username, time.time())
    else:
        db.x("delete from workspace_events where project_id=?", pid)
        _close(pid)
    _on["at"] = 0
    return on


def forget_workspace(pid: str):
    db.x("delete from workspace_events where project_id=?", pid)
    _close(pid)
    _on["at"] = 0


JOBS = ("Ran ", "Canceled", "Stopped", "Called", "Tried", "Retried", "Measured")
FILES = ("Uploaded", "Got a file", "Made a folder", "Deleted files", "Downloaded", "Loaded a file", "Moved a file", "Renamed a file")


def _kind(action: str) -> str:
    """item, job (runs and calls), or file (lakehouse Files)."""
    if action.startswith(JOBS):
        return "job"
    if action.startswith(FILES) or (action.startswith("Deleted") and "file" in action.lower()):
        return "file"
    return "item"


def _stamp(at: float | None = None) -> str:
    return datetime.fromtimestamp(at or time.time(), timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def put(pid: str, event: dict):
    """Queue an event of this workspace (if it sends them). Never raises: what people do doesn't depend on it."""
    try:
        if not pid or not enabled(pid):
            return
        line = json.dumps({"workspace": pid, "at": _stamp(), **event}, ensure_ascii=False, default=str)
        with _lock:
            q = _queue.setdefault(pid, [])
            if len(q) < MAX_QUEUED:
                q.append(line)
    except Exception as e:                       # noqa: BLE001
        log.warning("workspace events: %s", e)


def audited(who: str, via: str, action: str, pid: str, target: str, ok: bool, detail: dict):
    """From audit.record: a change in the workspace (only plain fields of its details: see DETAIL)."""
    d = {k: str(v)[:200] for k, v in (detail or {}).items() if k in DETAIL}
    target = target or next((d[k] for k in ("name", "pipeline", "table", "path", "item") if d.get(k)), "")   # (MCP and API calls name it in their arguments)
    put(pid, {"type": _kind(action), "action": action, "target": target, "who": who, "via": via, "ok": ok, "detail": d})


def run_finished(pid: str, pipeline: dict, run_id: str, run: dict, url: str):
    """A run ended (succeeded, failed or was canceled): sent once."""
    if db.q("select 1 from workspace_events_runs where run_id=?", run_id) or not enabled(pid):
        return
    db.x("insert or ignore into workspace_events_runs values (?,?)", run_id, time.time())
    db.x("delete from workspace_events_runs where at < ?", time.time() - 30 * 86400)
    from .runs import seconds
    secs = seconds(run)                                  # (0: canceled before it started)
    put(pid, {"type": "job", "action": "Run finished", "target": pipeline["name"], "via": "pipelines", "status": run.get("status"),
              "ok": run.get("status") == "SUCCESS", "pipeline": pipeline["name"], "pipeline_id": pipeline["id"], "run_id": run_id,
              "trigger": run.get("tags", {}).get("poldrix/trigger"), "who": run.get("tags", {}).get("poldrix/by"), "seconds": secs, "url": url})


def _close(pid: str):
    p = _producers.pop(pid, None)
    if p is not None:
        try:
            p.flush(2)
        except Exception:                        # noqa: BLE001
            pass


def _send(pid: str, topic: str, conf: dict, batch: list[str]) -> int:
    """(in a thread) One workspace's batch, with its own producer, kept between batches."""
    from confluent_kafka import KafkaException, Producer
    p = _producers.get(pid)
    if p is None:
        p = _producers[pid] = Producer({**conf, "message.timeout.ms": 8000})
    errors = []
    for v in batch:
        p.produce(topic, v.encode(), on_delivery=lambda err, msg: errors.append(err) if err else None)
    if p.flush(10) != 0 or errors:
        _close(pid)
        raise KafkaException(errors[0] if errors else "not delivered in time")
    return len(batch)


async def _one(pid: str, batch: list[str]) -> int:
    from . import realtime as rt
    r = rt.info(pid)
    if r is None:
        log.warning("workspace events of %s: %d dropped (real-time is off there)", pid, len(batch))
        _resting[pid] = time.time() + 60
        return 0
    try:
        return await asyncio.wait_for(asyncio.to_thread(_send, pid, r["prefix"] + TOPIC, rt._client_conf(r), batch), 15)
    except Exception as e:                       # noqa: BLE001 — dropped, said once, left alone for a minute
        if _resting.get(pid, 0) < time.time():
            log.warning("workspace events of %s: %d dropped, trying again in a minute (%s)", pid, len(batch), e)
        _resting[pid] = time.time() + 60
        return 0


async def flush() -> int:
    """Every workspace's batch, side by side: one whose eventstream is away doesn't hold up the others."""
    with _lock:
        batches = {pid: q for pid, q in _queue.items() if q}
        for pid in batches:
            _queue[pid] = []
    now = time.time()
    jobs = [_one(pid, b) for pid, b in batches.items() if _resting.get(pid, 0) <= now]
    return sum(await asyncio.gather(*jobs)) if jobs else 0


async def loop():
    init()
    while True:
        await asyncio.sleep(1)
        try:
            await flush()
        except Exception as e:                   # noqa: BLE001
            log.warning("workspace events: %s", e)
