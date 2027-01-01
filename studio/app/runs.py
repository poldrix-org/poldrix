"""Pipeline runs: Studio queues them, starts each in a container of its own, keeps their status and log, and fires
the pipelines' schedules (docs/architecture.md, "Pipelines").

* enqueue: a run is a QUEUED row with its tags (poldrix/workspace, pipeline, trigger, by, batch or streaming, lane-N, …).
* dispatch (every 2 s): the oldest queued runs start first, within the limits (LIMITS, LANES): the platform's runs at
  once, the batch and streaming slots, and a workspace's own limit (wslimits.py: tags poldrix/lane-1 / lane-2, per
  workspace). A run that has to wait doesn't hold up a later one that fits. launcher.py starts its container.
* The run (images/pipelines: python -m poldrix_pipelines.run) redeems its code (pipelines.redeem: STARTING becomes
  STARTED), posts its log lines and then its end (api.py: /pipelines/runs/{id}/log and /end).
* finish: a run's end, once, whatever it is (canceled too): what it waited for is off (approvals), then the workspace's
  events, monitoring, the Observatory, triggers and notifications (notify.run_finished).
* reap (every 15 s): a run whose container is gone, or ended without saying how, or never got going within START_WAIT,
  ends with the container's exit code and last lines; the containers of ended runs are removed.
* tick (every 15 s): each schedule fires once per due time (its time zone, daylight saving time included, within its
  first and last day); a due time missed while Studio was away fires once if it's less than CATCH_UP late, older ones
  are skipped and noted; no new run while one of the pipeline is still queued (coalescing), nor while one is still
  going unless the pipeline allows it (pipelines.OVERLAP: skipped and noted, or waiting its turn). A due time is claimed
  (schedule_ticks.pending) before its run is queued, the run tagged with it (poldrix/occurrence): a Studio that stopped in
  between finds, at its next tick, the run it queued, or queues it then (once, if it's still less than CATCH_UP late).

Statuses are words every reader, page and test already speaks: QUEUED, STARTING, STARTED, SUCCESS, FAILURE, CANCELING,
CANCELED."""
import asyncio
import datetime as dt
import json
import logging
import os
import time
import uuid

from . import db
from .services import ApiError

log = logging.getLogger("studio.runs")

ACTIVE = ("STARTING", "STARTED", "CANCELING")             # hold a slot
ENDED = ("SUCCESS", "FAILURE", "CANCELED")
STATUSES = ("QUEUED", *ACTIVE, *ENDED)


def _env_int(name: str, default: int) -> int:
    try:
        return max(0, int(os.environ.get(name, "") or default))
    except ValueError:
        return default


# How many runs at once: on the platform, and per kind of run (every run is tagged batch or streaming:
# pipelines.launch_spec). 3 batch runs: each may take 3.5 GB (launcher.MEMORY) on a 16 GB host; 1 streaming job
# (streamjobs.py: always on, its Spark driver at most 2 GB).
LIMITS = {"runs": _env_int("POLDRIX_RUNS_AT_ONCE", 4),
          "poldrix/batch": _env_int("POLDRIX_BATCH_RUNS", 3),
          "poldrix/streaming": _env_int("POLDRIX_STREAMING_JOBS", 1)}
# A workspace's own limit (wslimits.py): its runs carry one of these tags, with the workspace's id as the value; the
# limit holds per value.
LANES = {"poldrix/lane-1": 1, "poldrix/lane-2": 2}
# What the batch runs going at once may ask for together (a pipeline may ask more than the default: settings memory_gb).
MEMORY_BUDGET = _env_int("POLDRIX_RUNS_MEMORY_MB", 3 * 3584) * 2**20
# The server's own memory: a batch run also waits until what it's likely to use is free (short_of_memory), TIGHT_WAIT at most
# (a run may be waiting for this one: a pipeline that runs a pipeline).
KEEP_FREE, TIGHT_WAIT = 2**30, 10 * 60
LEARN_FROM = 5                # a pipeline's last runs that say what its next one is likely to use (learned)
PAUSED = os.environ.get("POLDRIX_RUNS_PAUSED", "").lower() in ("1", "true", "yes")   # runs queue, none starts (a restore)
START_WAIT = 300              # seconds a started container has to redeem its run code
STOP_AFTER_END = 60           # an ended run's container still running after this long is stopped
CATCH_UP = 15 * 60            # a schedule's due time missed by less than this still fires (once)
LOG_DAYS = 35                 # run logs are kept this long (like run_nonces)
RUN_DAYS = 400                # ended runs' rows (status, times, tags: Monitor, capacity, a pipeline's runs) this long
MAX_LINES = 50_000            # log lines kept per run (a For each over thousands of items logs a lot)
MAX_LINE = 8000               # characters per line
DISPATCH_EVERY, WATCH_EVERY = 2, 15

SCHEMA = """
create table if not exists runs (
  id text primary key, pipeline_id integer, workspace_id text, status text, tags text,
  created real, started real, ended real, container_id text, exit_code integer, error text,
  nonce text, removed integer default 0, imported integer default 0, cancel_at real);
create index if not exists ix_runs_status on runs(status);
create index if not exists ix_runs_pipeline on runs(pipeline_id, created);
create index if not exists ix_runs_workspace on runs(workspace_id, created);
create index if not exists ix_runs_ended on runs(ended);
create index if not exists ix_runs_live on runs(status) where removed=0;
create table if not exists run_logs (
  run_id text, seq integer, ts real, level text, message text, primary key (run_id, seq));
create index if not exists ix_run_logs_ts on run_logs(ts);
create table if not exists schedule_ticks (
  pipeline_id integer, schedule text, tick real, at real, outcome text, primary key (pipeline_id, schedule));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "cancel_at" not in {r[1] for r in c.execute("pragma table_info(runs)")}:      # (a table from before it)
            c.execute("alter table runs add column cancel_at real")
        if "moved" not in {r[1] for r in c.execute("pragma table_info(runs)")}:          # (what its copies brought in: _keep_moved)
            c.execute("alter table runs add column moved text")
        if "pending" not in {r[1] for r in c.execute("pragma table_info(schedule_ticks)")}:   # (a due time being started: tick)
            c.execute("alter table schedule_ticks add column pending real")


# ── reading ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    try:
        tags = json.loads(r.get("tags") or "{}")
    except ValueError:
        tags = {}
    return {**r, "tags": tags if isinstance(tags, dict) else {}}


def get(run_id: str) -> dict | None:
    rows = db.q("select * from runs where id=?", str(run_id or ""))
    return _row(rows[0]) if rows else None


def status(run_id: str) -> str | None:
    rows = db.q("select status from runs where id=?", str(run_id or ""))
    return rows[0]["status"] if rows else None


def find(workspace_id: str | None = None, pipeline_id: int | None = None, statuses=None, since: float | None = None,
         ended_since: float | None = None, ids=None, limit: int = 300) -> list[dict]:
    """Runs, newest first: of a workspace or pipeline, in these statuses, created since, ended since, or these ids."""
    where, args = [], []
    if workspace_id is not None:
        where.append("workspace_id=?")
        args.append(workspace_id)
    if pipeline_id is not None:
        where.append("pipeline_id=?")
        args.append(int(pipeline_id))
    if statuses:
        where.append(f"status in ({','.join('?' * len(statuses))})")
        args += list(statuses)
    if since is not None:
        where.append("created >= ?")
        args.append(since)
    if ended_since is not None:
        where.append("ended >= ?")
        args.append(ended_since)
    if ids is not None:
        ids = [str(i) for i in ids if i][:1000]
        if not ids:
            return []
        where.append(f"id in ({','.join('?' * len(ids))})")
        args += ids
    sql = "select * from runs" + (" where " + " and ".join(where) if where else "") + " order by created desc limit ?"
    return [_row(r) for r in db.q(sql, *args, int(limit))]


def latest(workspace_ids, per: int = 1, pipeline_ids=None) -> dict[int, list[dict]]:
    """The newest `per` runs of every pipeline of these workspaces, newest first: {pipeline id: runs}. One question for all of
    them (ix_runs_pipeline), however often one of them runs."""
    pids = [p for p in workspace_ids if p]
    if not pids or (pipeline_ids is not None and not pipeline_ids):
        return {}
    only = "" if pipeline_ids is None else f" and p.id in ({','.join('?' * len(pipeline_ids))})"
    out: dict[int, list[dict]] = {}
    for r in db.q(f"select r.* from pipelines p join runs r on r.rowid in (select rowid from runs where pipeline_id=p.id order by created desc limit ?) "
                  f"where p.project_id in ({','.join('?' * len(pids))}) and r.workspace_id=p.project_id{only} order by r.created desc",
                  int(per), *pids, *(int(i) for i in pipeline_ids or [])):
        out.setdefault(r["pipeline_id"], []).append(_row(r))
    return out


def counts() -> dict[str, int]:
    """Runs by status, of those queued or holding a slot."""
    out = {s: 0 for s in ("QUEUED", *ACTIVE)}
    for r in db.q(f"select status, count(*) n from runs where status in ({','.join('?' * len(out))}) group by status", *out):
        out[r["status"]] = r["n"]
    return out


def summary(r: dict) -> dict:
    """A run as its readers take it (the shape they knew before runs were Studio's): runId, status, creationTime,
    startTime, endTime, tags."""
    return {"runId": r["id"], "status": r["status"], "creationTime": r["created"], "startTime": r["started"],
            "endTime": r["ended"], "tags": r["tags"]}


def seconds(run: dict) -> int:
    """How long a run (summary()'s shape) ran: 0 when it never started (canceled while queued) or hasn't ended."""
    start, end = run.get("startTime"), run.get("endTime")
    return max(0, int(end - start)) if start and end else 0


# ── the log ─────────────────────────────────────────────────────────────────────────────────────────────────────────
LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


def add_log(run_id: str, lines: list) -> int:
    """Lines [{ts, level, message}] at the end of a run's log; how many were kept (MAX_LINES per run)."""
    with db.conn() as c:
        return add_log_in(c, run_id, lines)


def add_log_in(c, run_id: str, lines: list) -> int:
    """add_log in a transaction of the caller's."""
    now = time.time()
    last = c.execute("select coalesce(max(seq), 0) from run_logs where run_id=?", (run_id,)).fetchone()[0]
    room = MAX_LINES - last
    rows = []
    for i, ln in enumerate((lines or [])[:max(0, room)], start=1):
        ln = ln if isinstance(ln, dict) else {"message": str(ln)}
        level = str(ln.get("level") or "INFO").upper()
        try:
            ts = float(ln.get("ts") or now)
        except (TypeError, ValueError):
            ts = now
        rows.append((run_id, last + i, min(ts, now + 60), level if level in LEVELS else "INFO", str(ln.get("message") or "")[:MAX_LINE]))
    c.executemany("insert into run_logs values (?,?,?,?,?)", rows)
    if lines and len(lines) > room and room >= 0 and last < MAX_LINES:
        c.execute("insert or ignore into run_logs values (?,?,?,?,?)",
                  (run_id, MAX_LINES + 1, now, "WARNING", f"(the log stops here: {MAX_LINES} lines are kept per run)"))
    return len(rows)


def events(run_id: str, limit: int = 10_000) -> list[dict]:
    """A run's log, oldest first: {message, timestamp, level}."""
    return [{"message": r["message"], "timestamp": r["ts"], "level": r["level"]}
            for r in db.q("select ts, level, message from run_logs where run_id=? order by seq limit ?", run_id, int(limit))]


# ── queue ───────────────────────────────────────────────────────────────────────────────────────────────────────────
def enqueue(pipeline_id: int, workspace_id: str, tags: dict, nonce: str) -> str:
    """A new run, QUEUED; its id."""
    run_id = str(uuid.uuid4())
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, nonce) values (?,?,?,?,?,?,?)",
         run_id, int(pipeline_id), workspace_id, "QUEUED", json.dumps({k: str(v) for k, v in (tags or {}).items()}),
         time.time(), nonce)
    return run_id


def going(pipeline_id: int) -> str:
    """A run of this pipeline that's queued or going, its id ("" when none)."""
    r = db.q(f"select id from runs where pipeline_id=? and status in ('QUEUED',{','.join('?' * len(ACTIVE))}) order by created limit 1",
             int(pipeline_id), *ACTIVE)
    return r[0]["id"] if r else ""


def queued(pipeline_id: int) -> int:
    """How many runs of this pipeline wait in the queue."""
    return db.q("select count(*) n from runs where pipeline_id=? and status='QUEUED'", int(pipeline_id))[0]["n"]


def blocked(tags: dict, active: list[dict], limits: dict | None = None, lanes: dict | None = None) -> str:
    """Why a run with these tags can't start next to the active runs' tags ("" when it can)."""
    limits, lanes = limits or LIMITS, lanes or LANES
    if len(active) >= limits["runs"]:
        return f"the platform runs {limits['runs']} at once"
    for key in ("poldrix/batch", "poldrix/streaming"):
        if key in tags and sum(key in a for a in active) >= limits[key]:
            return f"{limits[key]} {key.split('/')[1]} run{'s' if limits[key] != 1 else ''} at once"
    for key, n in lanes.items():
        if key in tags and sum(a.get(key) == tags[key] for a in active) >= n:
            return f"its workspace runs {n} at once"
    if tags.get("poldrix/one-at-a-time") and any(a.get("poldrix/pipeline") == tags.get("poldrix/pipeline") for a in active):
        return "a run of its pipeline is still going (one at a time: the pipeline's settings)"
    if "poldrix/batch" in tags and MEMORY_BUDGET:                 # (memory: what the batch runs ask for, together; a lone one too)
        if too_big(tags):
            return too_big(tags)
        used = sum(run_memory(a) for a in active if "poldrix/batch" in a)
        if used + run_memory(tags) > MEMORY_BUDGET:
            return f"the runs going use {used / 2**30:.1f} of {MEMORY_BUDGET / 2**30:g} GB for runs; this one asks {run_memory(tags) / 2**30:g} GB"
    return ""


def too_big(tags: dict) -> str:
    """Why a batch run can never start ("" when it can): it asks more memory than all batch runs together may use."""
    if "poldrix/batch" in tags and MEMORY_BUDGET and run_memory(tags) > MEMORY_BUDGET:
        return (f"it asks {run_memory(tags) / 2**30:g} GB, more than the {MEMORY_BUDGET / 2**30:g} GB all runs together may use "
                "(POLDRIX_RUNS_MEMORY_MB): lower the pipeline's memory (its settings)")
    return ""


def run_memory(tags: dict) -> int:
    """The memory a run's container gets (bytes): its pipeline's own (settings memory_gb) or the platform's."""
    from . import launcher
    try:
        mb = int(tags.get("poldrix/memory-mb") or 0)
    except ValueError:
        mb = 0
    return min(mb * 2**20, launcher.MAX_MEMORY) if mb > 0 else launcher.MEMORY


def available() -> int | None:
    """The server's free memory (bytes, the page cache counted as free); None when /proc doesn't say."""
    try:
        with open("/proc/meminfo") as f:
            return next(int(line.split()[1]) * 1024 for line in f if line.startswith("MemAvailable:"))
    except (OSError, StopIteration, ValueError, IndexError):
        return None


def learned(pipeline_id) -> int:
    """The most memory the pipeline's last LEARN_FROM ended runs used (bytes; sparkadvice.py: what their notebooks measured),
    -1 when one of them ran out of memory, 0 when nothing was measured."""
    try:
        last = db.q("select id, exit_code, error from runs where pipeline_id=? and status in ('SUCCESS', 'FAILURE') order by created desc limit ?",
                    int(pipeline_id), LEARN_FROM)
    except (TypeError, ValueError):
        return 0
    if any(r["exit_code"] == 137 or "out of memory" in (r["error"] or "").replace("(not out of memory", "") for r in last):
        return -1
    from . import sparkadvice
    return sparkadvice.peak([r["id"] for r in last])


def likely(tags: dict) -> int:
    """What a batch run is likely to use: all of the memory its pipeline asks for; else what its last runs used (a tenth on
    top), all of it when one ran out, and never less than half of the platform's default (most runs stay well under it)."""
    whole = run_memory(tags)
    if tags.get("poldrix/memory-mb"):
        return whole
    used = learned(tags.get("poldrix/pipeline"))
    return whole if used < 0 else min(whole, max(whole // 2, used * 11 // 10))


def short_of_memory(tags: dict, active: list[dict], free: int | None, used: dict[str, int]) -> str:
    """Why the server hasn't the memory for this run now ("" when it has). `active`: the going runs' tags; (with their
    ids as _run); `used`: what their containers use, by run id: what they're still likely to take isn't free."""
    if free is None or "poldrix/batch" not in tags:
        return ""
    coming = sum(max(0, likely(a) - used.get(a.get("_run", ""), 0)) for a in active if "poldrix/batch" in a)
    if likely(tags) + coming + KEEP_FREE <= free:
        return ""
    return (f"the server has {free / 2**30:.1f} GB of memory free"
            + (f", {coming / 2**30:.1f} of it for the runs going" if coming else "")
            + f"; this one is likely to use {likely(tags) / 2**30:.1f} (it starts within {TIGHT_WAIT // 60} minutes all the same)")


_tight: dict[str, tuple[float, str]] = {}            # runs waiting for memory: since when, why


async def _used(active: list[dict]) -> dict[str, int]:
    """What the going runs' containers use (bytes, by run id), from sysmon; {} when it doesn't answer."""
    if not active:
        return {}
    from . import launcher, status as platform_status
    try:
        got = await asyncio.wait_for(platform_status._cached("runs-memory", 5, lambda: platform_status.collector("/v1/containers")), 5)
    except Exception as e:                                           # noqa: BLE001 — the queue goes on without
        log.info("sysmon didn't say what runs use: %r", e)
        return {}
    mem = {c.get("name"): c.get("mem") or 0 for c in got.get("containers", [])}
    return {a["_run"]: mem.get(launcher.name(a["_run"]), 0) for a in active if a.get("_run")}


def why_waiting() -> dict[str, str]:
    """Each queued run: why it waits (the admin Runs page, the run's own page, get_run)."""
    active = [r["tags"] for r in find(statuses=ACTIVE, limit=1000)]
    out = {}
    for r in reversed(find(statuses=["QUEUED"], limit=1000)):            # (oldest first, as dispatch takes them)
        why = "runs are paused (POLDRIX_RUNS_PAUSED)" if PAUSED else _held() or blocked(r["tags"], active) or _tight.get(r["id"], (0, ""))[1]
        out[r["id"]] = why or "starts in a moment"
        if not why:
            active.append(r["tags"])
    return out


_image = {"task": None, "error": "", "next": 0.0}   # pulling the pipelines image (launcher.pull), outside the loop
_hold = {"until": 0.0, "n": 0}                       # docker-guard didn't answer: no start before `until`


def _held() -> str:
    """Why no run starts right now, though one fits ("" when runs start)."""
    if _image["task"] is not None and not _image["task"].done():
        return "the pipelines image is being pulled"
    if _image["error"]:
        return f"the pipelines image couldn't be pulled ({_image['error'][:200]}); trying again"
    if time.time() < _hold["until"]:
        return "docker-guard didn't answer; trying again in a moment"
    return ""


def _pull_later():
    """Pull the pipelines image in a task of its own (minutes, the first time): the loop goes on reaping and ticking."""
    from . import launcher
    if (_image["task"] is not None and not _image["task"].done()) or time.time() < _image["next"]:
        return

    async def go():
        try:
            await launcher.pull()
            _image["error"] = ""
        except Exception as e:                                       # noqa: BLE001 — tried again in a minute
            _image["error"], _image["next"] = str(e)[:300] or type(e).__name__, time.time() + 60
            log.warning("pulling the pipelines image: %r", e)
    _image["task"] = asyncio.get_running_loop().create_task(go())


def _requeue(run_id: str):
    """A start that didn't happen (docker-guard away, the image missing): the run waits again, first in line."""
    db.x("update runs set status='QUEUED', container_id=null, started=null where id=? and status='STARTING'", run_id)


async def dispatch() -> list[str]:
    """Start the queued runs that fit, oldest first; the ids started. (Only loop() calls it: one at a time.)"""
    if PAUSED or (_image["task"] is not None and not _image["task"].done()) or time.time() < _hold["until"]:
        return []
    from . import launcher
    started = []
    waiting = [_row(r) for r in db.q("select * from runs where status='QUEUED' order by created")]
    if not waiting:
        return []
    active = [{**_row(r)["tags"], "_run": r["id"]} for r in db.q(f"select id, tags from runs where status in ({','.join('?' * len(ACTIVE))})", *ACTIVE)]
    for gone in set(_tight) - {r["id"] for r in waiting}:
        del _tight[gone]
    used = await _used(active)
    free = available()
    for r in waiting:
        if why := too_big(r["tags"]):                            # (it would wait for ever: it fails, saying why)
            add_log(r["id"], [{"level": "ERROR", "message": f"error: the run didn't start: {why}"}])
            await finish(r["id"], "FAILURE", f"The run didn't start: {why}", only_from=("QUEUED",))
            continue
        if blocked(r["tags"], active):
            continue
        if why := short_of_memory(r["tags"], active, free, used):
            since = _tight.setdefault(r["id"], (time.time(), ""))[0]
            if time.time() - since < TIGHT_WAIT:
                _tight[r["id"]] = (since, why)
                continue
            add_log(r["id"], [{"level": "WARNING", "message": f"started after {TIGHT_WAIT // 60} minutes though memory is short: {why.split(' (it starts')[0]}"}])
        _tight.pop(r["id"], None)
        name = launcher.name(r["id"])                            # (known before it exists: reap finds it whatever happens next)
        with db.conn() as c:
            if not c.execute("update runs set status='STARTING', started=null, container_id=? where id=? and status='QUEUED'",
                             (name, r["id"])).rowcount:
                continue                                         # (canceled meanwhile)
            # its code counts from now: a run that waited in the queue longer than the code lasts still redeems it
            c.execute("update run_nonces set created_at=? where nonce=? and used_at is null", (time.time(), r["nonce"] or ""))
        try:
            await launcher.start(r["id"], r["nonce"] or "", run_memory(r["tags"]))
        except launcher.ImageMissing:
            _requeue(r["id"])
            _pull_later()
            break
        except launcher.Refused as e:                            # (the request itself: the run fails, the queue goes on)
            log.warning("run %s refused: %s", r["id"], e)
            add_log(r["id"], [{"level": "ERROR", "message": f"error: the run's container didn't start: {str(e)[:500]}"}])
            await finish(r["id"], "FAILURE", f"The run's container didn't start: {str(e)[:500]}")
            continue
        except Exception as e:                                   # noqa: BLE001 — docker-guard away (a deploy): later
            _requeue(r["id"])
            _hold["n"] += 1
            _hold["until"] = time.time() + min(60, 2 ** _hold["n"])
            log.warning("run %s not started yet: %r", r["id"], e)
            break
        _hold["n"] = 0
        _image["error"] = ""
        db.x("update runs set started=? where id=? and started is null", time.time(), r["id"])   # (START_WAIT counts from here)
        active.append({**r["tags"], "_run": r["id"]})
        started.append(r["id"])
        if status(r["id"]) in ENDED:                             # (canceled while its container started)
            await _quietly(launcher.stop(name))
    return started


def mark_started(run_id: str):
    """The run's own process got going (it redeemed its code)."""
    db.x("update runs set status='STARTED' where id=? and status='STARTING'", run_id)


# ── the end ─────────────────────────────────────────────────────────────────────────────────────────────────────────
_tasks: set = set()


def _later(coro):
    """Work after a run's end that mustn't hold up whoever ended it (webhooks can take seconds)."""
    task = asyncio.get_running_loop().create_task(coro)
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)


def moved(r: dict) -> list[dict]:
    """What a run's copy steps brought in (pipelines.moved), as it was kept when the run ended."""
    try:
        return json.loads(r.get("moved") or "[]")
    except ValueError:
        return []


def _keep_moved(run_id: str):
    """Keep with the run what its copy steps brought in: its log goes sooner than the run (LOG_DAYS, RUN_DAYS)."""
    from . import pipelines as pl
    lines = db.q("select message from run_logs where run_id=? and message like 'step %' and (message like '% rows -> %' or message like '%nothing to update%' "
                 "or message like '%0 new or changed of %') order by seq", run_id)
    if lines and (tables := pl.moved(pl.run_steps(run_id) or [], lines)):
        db.x("update runs set moved=? where id=?", json.dumps(tables), run_id)


async def _after_end(run_id: str):
    from . import notify
    try:
        _keep_moved(run_id)
    except Exception as e:                                           # noqa: BLE001
        log.warning("what run %s copied: %r", run_id, e)
    try:
        from . import writeback
        writeback.run_ended(run_id)                # (an app's write-back it was for: done or failed)
    except Exception as e:                                           # noqa: BLE001
        log.warning("the write-back of run %s: %r", run_id, e)
    try:
        await notify.run_finished(run_id)
    except Exception as e:                                           # noqa: BLE001
        log.warning("after run %s: %r", run_id, e)


async def finish(run_id: str, status_: str, error: str = "", exit_code: int | None = None, only_from=None) -> bool:
    """A run ended (SUCCESS, FAILURE or CANCELED): recorded once, then its hooks. False when it had ended already (or,
    with only_from, wasn't in one of those statuses any more: a cancel came first)."""
    if status_ not in ENDED:
        raise ValueError(f"not an end: {status_}")
    was = tuple(only_from) if only_from else ("QUEUED", *ACTIVE)
    with db.conn() as c:
        changed = c.execute(f"update runs set status=?, ended=?, error=?, exit_code=coalesce(?, exit_code), nonce=null "
                            f"where id=? and status in ({','.join('?' * len(was))})",
                            (status_, time.time(), (error or "")[:4000] or None, exit_code, run_id, *was)).rowcount
    if not changed:
        return False
    from . import approvals
    approvals.run_ended(run_id)                    # (what it still waited for is off, unless it paused to wait)
    _later(_after_end(run_id))
    return True


async def cancel(run_id: str):
    """Stop a run: a queued one never starts, a running one's container is stopped. Ends as CANCELED, once its container
    stopped: one that couldn't be stopped yet (docker-guard away) stays CANCELING, holding its place, until reap sees it
    stopped (or stops it), so nothing that waits for it starts beside it."""
    from . import approvals, launcher
    if approvals.cancel_paused(run_id):            # (ended to wait for an answer: its question is off, nothing goes on)
        return
    r = get(run_id)
    if r is None:
        raise ApiError("There's no such run.")
    if r["status"] in ENDED:
        return
    if r["status"] != "QUEUED":
        db.x("update runs set status='CANCELING', cancel_at=? where id=? and status in ('STARTING', 'STARTED')", time.time(), run_id)
        if r["container_id"]:
            try:
                await launcher.stop(r["container_id"])
            except Exception as e:                                   # noqa: BLE001 — reap stops it later, then it ends
                log.warning("stopping run %s: %r", run_id, e)
                return
    await finish(run_id, "CANCELED")


# ── watching the containers ─────────────────────────────────────────────────────────────────────────────────────────
def _ended_how(info: dict) -> tuple[str, int | None, str]:
    """(status, exit code, why) of a run whose container stopped without the run saying how it ended."""
    st = info.get("State") or {}
    code = st.get("ExitCode")
    if st.get("OOMKilled"):
        return "FAILURE", code, "The run ran out of memory (its container was killed)."
    if code == 0:
        return "SUCCESS", 0, ""
    return "FAILURE", code, f"The run's container stopped (exit code {code}) without saying how the run ended."


async def reap(now: float | None = None) -> list[str]:
    """Runs whose container is gone, stopped without a word, or never got going end; ended runs' containers go; a
    cancel that didn't get through (Studio restarted meanwhile) is finished. The ids of runs ended here."""
    from . import launcher
    now = now or time.time()
    ended = []
    for rid in [x["id"] for x in db.q("select id from runs where removed=0 and status != 'QUEUED'")]:
        r = get(rid)
        if r is None or r["removed"] or r["status"] == "QUEUED":
            continue
        cid = r["container_id"]
        if not cid:                                                  # (canceled while queued; imported from before)
            db.x("update runs set removed=1 where id=?", rid)
            continue
        try:
            info = await launcher.inspect(cid)
        except Exception as e:                                       # noqa: BLE001 — docker-guard away: next time
            log.debug("inspect %s: %r", cid, e)
            continue
        r = get(rid)                                                 # (as it is now: a cancel may have come meanwhile)
        state = ((info or {}).get("State") or {}).get("Status")
        if r["status"] in ENDED:
            await _clear(r, cid, info, state, now)
        elif r["status"] == "CANCELING":
            if await _canceling(r, cid, info, state, now):
                ended.append(rid)
        elif r["status"] == "STARTING" and not r["started"]:         # (Studio stopped while it started the container)
            if info is None:
                _requeue(rid)
            else:
                db.x("update runs set started=? where id=? and started is null", now, rid)
        elif info is None:
            text = "The run's container is gone (removed, or the host restarted)."
            if await _fail(r, text, [], None):
                ended.append(rid)
            db.x("update runs set removed=1 where id=?", rid)
        elif state in ("exited", "dead") or (state == "created" and now - (r["started"] or r["created"]) > START_WAIT):
            how, code, why = _ended_how(info) if state != "created" else ("FAILURE", None, "The run's container never started.")
            if how == "SUCCESS" and r["status"] != "STARTED":
                how, why = "FAILURE", "The run stopped before it got going."
            tail = await _tail(cid)
            if await _fail(r, why, tail, code, how):
                ended.append(rid)
            elif status(rid) == "CANCELING" and await finish(rid, "CANCELED", only_from=("CANCELING",)):
                ended.append(rid)                                    # (a cancel came while it stopped)
            await _quietly(launcher.remove(cid))
            db.x("update runs set removed=1 where id=?", rid)
        elif r["status"] == "STARTING" and now - r["started"] > START_WAIT:
            tail = await _tail(cid)
            await _quietly(launcher.stop(cid))
            if await _fail(r, f"The run didn't get going within {START_WAIT // 60} minutes.", tail, None):
                ended.append(rid)
    return ended


async def _fail(r: dict, why: str, tail: list[str], code, how: str = "FAILURE") -> bool:
    """End a run the reaper found ended (only from the status it had: a cancel that came meanwhile wins)."""
    add_log(r["id"], [{"level": "INFO", "message": f"| {t}"} for t in tail] + ([{"level": "ERROR", "message": f"error: {why}"}] if why else []))
    return await finish(r["id"], how, why + (("\n" + "\n".join(tail[-5:])) if why and tail else ""), code, only_from=(r["status"],))


async def _canceling(r: dict, cid: str, info, state, now: float) -> bool:
    """A run being canceled: CANCELED once its container stopped; stopped again if it still runs a while after."""
    from . import launcher
    if info is not None and state in ("running", "restarting", "paused"):
        if now - (r["cancel_at"] or 0) <= launcher.STOP_WAIT + 30:
            return False                                             # (cancel() is stopping it)
        try:
            await launcher.stop(cid)
        except Exception as e:                                       # noqa: BLE001 — still going: tried again next round
            log.debug("stopping run %s: %r", r["id"], e)
            return False
    return await finish(r["id"], "CANCELED", only_from=("CANCELING",))


async def _clear(r: dict, cid: str, info, state, now: float):
    """An ended run's container: stopped if it still runs a minute after the end, then removed."""
    from . import launcher
    if info is None:
        db.x("update runs set removed=1 where id=?", r["id"])
    elif state in ("running", "restarting", "paused"):
        if now - (r["ended"] or now) > STOP_AFTER_END:
            await _quietly(launcher.stop(cid))
    else:
        await _quietly(launcher.remove(cid))
        db.x("update runs set removed=1 where id=?", r["id"])


async def _quietly(coro):
    try:
        return await coro
    except Exception as e:                                           # noqa: BLE001 — tried again at the next round
        log.debug("run container: %r", e)


async def _tail(cid: str) -> list[str]:
    from . import launcher
    try:
        return await launcher.tail(cid, 20)
    except Exception:                                                # noqa: BLE001
        return []


# ── schedules ───────────────────────────────────────────────────────────────────────────────────────────────────────
def schedule_key(e: dict) -> str:
    """One schedule of a pipeline, as it is now (a changed schedule starts afresh)."""
    return json.dumps({k: e.get(k) or "" for k in ("cron", "tz", "start", "end")}, sort_keys=True)


def due(e: dict, last: float, now: float) -> tuple[dt.datetime | None, dt.datetime | None]:
    """(the due time to fire now, or None; the oldest due time skipped because it's more than CATCH_UP late, or None)
    of a schedule last looked at `last`."""
    first = _times_after(e, last, 3)
    if not first or first[0].timestamp() > now:
        return None, None
    window = max(last, now - CATCH_UP)
    recent = [t for t in _times_after(e, window, 40) if t.timestamp() <= now]
    fire = recent[-1] if recent else None
    skipped = first[0] if first[0].timestamp() < window or (fire is None) else None
    return _on_the_clock(fire), _on_the_clock(skipped)


def _on_the_clock(t: dt.datetime | None) -> dt.datetime | None:
    """The time as the clock showed it then (02:30 in the hour skipped in spring was 03:30)."""
    return dt.datetime.fromtimestamp(t.timestamp(), t.tzinfo) if t else None


def _times_after(e: dict, after: float, n: int) -> list[dt.datetime]:
    """A schedule's next due instants strictly after the instant `after`, in order, each once.

    Daylight saving time: schedules.next_of counts in wall-clock time. When the clocks go forward, a time in the skipped
    hour is due at the same instant an hour later on the clock (02:30 → 03:30), once. When they go back, a time in the
    hour that comes twice is due once, the first time; but a schedule for every hour (hour field *) runs in both."""
    from zoneinfo import ZoneInfo
    from . import schedules
    tz = ZoneInfo(e.get("tz") or schedules.TZ)
    every_hour = str(e.get("cron") or "").split()[1:2] == ["*"]
    # (from an hour earlier on the clock: wall-clock order and the order of instants differ around the change)
    times = schedules.next_of(e, n + 70, after=dt.datetime.fromtimestamp(after - 3600, tz))
    if every_hour:
        times += [t.replace(fold=1) for t in times if t.replace(fold=1).utcoffset() != t.utcoffset()]
    out = {}
    for t in times:
        if t.timestamp() > after:
            out.setdefault(t.timestamp(), t)
    return [out[k] for k in sorted(out)][:n]


def _note(pipeline_id: int, key: str, tick: float, outcome: str, pending: float | None = None):
    """What a schedule last did; `pending`: the due time whose run is being queued right now (cleared once it's settled)."""
    db.x("insert or replace into schedule_ticks (pipeline_id, schedule, tick, at, outcome, pending) values (?,?,?,?,?,?)",
         pipeline_id, key, tick, time.time(), outcome[:500], pending)


def occurrence(pipeline_id: int, key: str, due_at: float) -> str:
    """One due time of one schedule of a pipeline (its runs are tagged with it: poldrix/occurrence)."""
    import hashlib
    return hashlib.sha256(f"{pipeline_id}|{key}|{due_at:.0f}".encode()).hexdigest()[:24]


def _run_of(pipeline_id: int, occ: str) -> str:
    r = db.q("select id from runs where pipeline_id=? and json_extract(tags, '$.\"poldrix/occurrence\"')=? order by created limit 1",
             int(pipeline_id), occ)
    return r[0]["id"] if r else ""


async def _unsettled(pl, p: dict, k: int, e: dict, key: str, rec: dict, now: float) -> str:
    """A due time claimed by a Studio that stopped before it noted how it went: the run it queued, if it got that far;
    else it's queued now, once, if it's still less than CATCH_UP late."""
    from zoneinfo import ZoneInfo
    from . import schedules
    pend = float(rec["pending"])
    at = dt.datetime.fromtimestamp(pend, ZoneInfo(e.get("tz") or schedules.TZ))
    occ = occurrence(p["id"], key, pend)
    if rid := _run_of(p["id"], occ):
        return f"{at:%Y-%m-%d %H:%M}: started run {rid[:8]}"
    if now - pend > CATCH_UP:
        return f"missed the run due {at:%Y-%m-%d %H:%M} (Studio stopped while starting it, more than {CATCH_UP // 60} minutes ago: skipped)"
    return await _fire(pl, p, k, at, occ)


def schedule_notes(pipeline_id: int) -> list[dict]:
    """What the pipeline's schedules last did: [{schedule, at, outcome}]."""
    out = []
    for r in db.q("select * from schedule_ticks where pipeline_id=? order by at desc", pipeline_id):
        try:
            e = json.loads(r["schedule"])
        except ValueError:
            continue
        if r["outcome"]:
            out.append({"schedule": e, "at": r["at"], "outcome": r["outcome"]})
    return out


async def tick(now: float | None = None) -> list[tuple[int, str]]:
    """Fire the schedules that are due; [(pipeline id, what happened)] for those that were."""
    from . import pipelines as pl, schedules
    now = now or time.time()
    have = {(r["pipeline_id"], r["schedule"]): r for r in db.q("select * from schedule_ticks")}
    seen, out = set(), []
    for p in pl.all_specs():
        for k, e in enumerate(p.get("schedules") or []):
            if len(str((e or {}).get("cron") or "").split()) != 5:
                continue
            if not schedules.is_on(e):                               # (switched off: its row goes below, so switched on
                continue                                             #  again it starts from then on, no catching up)
            key = schedule_key(e)
            seen.add((p["id"], key))
            rec = have.get((p["id"], key))
            if rec is None:                                          # (new, or changed: from now on)
                _note(p["id"], key, now, "")
                continue
            if rec.get("pending") is not None:                       # (claimed, never settled: Studio stopped meanwhile)
                note = await _unsettled(pl, p, k, e, key, rec, now)
                _note(p["id"], key, rec["tick"], note)
                rec = {**rec, "pending": None}
                out.append((p["id"], note))
            try:
                fire, skipped = due(e, rec["tick"], now)
            except Exception as ex:                                  # noqa: BLE001 — one bad schedule doesn't stop the others
                log.warning("schedule of pipeline %s: %r", p["id"], ex)
                continue
            if fire is None and skipped is None:
                continue
            note = f"missed the run due {skipped:%Y-%m-%d %H:%M} (more than {CATCH_UP // 60} minutes late: skipped)" if skipped else ""
            # first: a tick fires once, even if what follows fails; the due time stays claimed until its run is queued
            _note(p["id"], key, now, note or "due", fire.timestamp() if fire is not None else None)
            if fire is not None:
                note = (note + "; " if note else "") + await _fire(pl, p, k, fire, occurrence(p["id"], key, fire.timestamp()))
            _note(p["id"], key, now, note)
            out.append((p["id"], note))
    for (pipeline_id, key) in set(have) - seen:                      # (schedules removed or changed)
        db.x("delete from schedule_ticks where pipeline_id=? and schedule=?", pipeline_id, key)
    return out


async def _fire(pl, p: dict, k: int, at: dt.datetime, occ: str = "") -> str:
    when = f"{at:%Y-%m-%d %H:%M}"
    if queued(p["id"]):
        return f"{when}: not started, a run of it was still queued"
    try:
        rid = await pl.launch({"id": p["id"], "project_id": p["workspace_id"], "steps": p["steps"], "name": p["name"],
                               "settings": p["settings"]}, None, trigger="schedule", by="schedule",
                              tags={"poldrix/schedule": str(k + 1), **({"poldrix/occurrence": occ} if occ else {})})
    except ApiError as e:
        return f"{when}: not started: {e}"
    except Exception as e:                                           # noqa: BLE001
        log.warning("schedule of pipeline %s: %r", p["id"], e)
        return f"{when}: not started: {type(e).__name__}"
    return f"{when}: started run {rid[:8]}"


# ── upkeep ──────────────────────────────────────────────────────────────────────────────────────────────────────────
def prune(now: float | None = None):
    """Run logs go after LOG_DAYS; ended runs' rows after RUN_DAYS."""
    now = now or time.time()
    db.x("delete from run_logs where ts < ?", now - LOG_DAYS * 86400)
    db.x(f"delete from runs where ended < ? and removed=1 and status in ({','.join('?' * len(ENDED))})", now - RUN_DAYS * 86400, *ENDED)


async def loop():
    """Dispatch every DISPATCH_EVERY seconds; reap and tick every WATCH_EVERY; prune daily."""
    n, pruned = 0, 0.0
    while True:
        await asyncio.sleep(DISPATCH_EVERY)
        n += 1
        jobs = [("dispatch", dispatch)]
        if n % (WATCH_EVERY // DISPATCH_EVERY) == 0:
            jobs += [("reap", reap), ("schedules", tick)]
        for what, job in jobs:
            try:
                await job()
            except Exception as e:                                   # noqa: BLE001 — the next round tries again
                log.warning("runs %s: %r", what, e)
        if time.time() - pruned > 86400:
            pruned = time.time()
            try:
                prune()
            except Exception as e:                                   # noqa: BLE001
                log.warning("runs prune: %r", e)
