"""Streaming jobs (Fabric: Spark structured streaming in a Spark job definition): a Spark job definition with mode
"streaming", started once and kept running.

Where it runs: as one long pipeline run, like any Spark job definition: the workspace identity, the
sandbox, the workspace's Environment, the run's log, Monitor and the workspace's failure notifications all come with
it. The run queue gives streaming runs a slot of their own (runs.LIMITS: tag poldrix/streaming), so they
don't take the batch runs' three; Studio allows MAX of them at once on the platform.

Two levels of restarts:
- In the run (images/notebook/poldrix_sparkjob.py): the file's queries fail -> a new Spark session after a pause
  (10 s, 20 s, 40 s, … at most 5 min), and the queries resume from their checkpoints in the lakehouse's Files
  (Files/_checkpoints/<job>/<query name>). After `max_failures` failures within `failure_window` minutes the run gives
  up: it fails, and the workspace's usual failure notification goes out (notify.py). Every 45 minutes the session is
  renewed anyway (the catalog's sign-in doesn't last).
- Here (keep_once, every 30 s): a run that ended while the job should run (a crash, a restart of the platform) is
  started again, counting towards the same limit; a run canceled by a person stops the job.

The run tells Studio how the job goes (report: running since, restarts, the last error, each query's last batch and
rows), at least every 30 s; the answer says whether it should stop. Eventstreams it reads come with a Kafka key of its
own (kafkakeys.py: listed in the workspace's keys, revoked when the job is deleted), handed to the run only
(kafka_for_run), never shown.
"""
import asyncio
import json
import logging
import os
import time

from . import crypto, db
from .services import ApiError

log = logging.getLogger("studio.streamjobs")
MAX = int(os.environ.get("POLDRIX_STREAMING_JOBS", "1") or 1)       # at once, on the platform (runs.LIMITS: poldrix/streaming)
EVERY = 30
QUIET = 15 * 60                                                    # no word from a running job for this long: said so
ACTIVE = ("QUEUED", "NOT_STARTED", "STARTING", "STARTED", "CANCELING")
SCHEMA = """
create table if not exists stream_jobs (
  pipeline_id integer primary key, project_id text, wanted integer default 0, state text, run_id text,
  started_at real, by text, run_failures text default '[]', next_at real, restarts integer default 0, run_restarts integer default 0,
  since real, last_error text, error_at real, queries text, beat real, kafka_key text, kafka_user text, kafka_password text,
  kafka_streams text, updated real);
"""
STATES = {"starting": "starting", "running": "running", "restarting": "restarting after a failure", "failed": "gave up",
          "stopped": "stopped", "ended": "ended (its queries all stopped)", "stopping": "stopping"}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _row(pipeline_id: int) -> dict | None:
    r = db.q("select * from stream_jobs where pipeline_id=?", pipeline_id)
    return r[0] if r else None


def _set(pipeline_id: int, **kw):
    kw["updated"] = time.time()
    db.x(f"update stream_jobs set {', '.join(k + '=?' for k in kw)} where pipeline_id=?", *kw.values(), pipeline_id)


def running_elsewhere(pipeline_id: int) -> list[dict]:
    """The other streaming jobs that hold a slot now."""
    return db.q("select pipeline_id, project_id from stream_jobs where wanted=1 and pipeline_id<>?", pipeline_id)


def status(pipeline_id: int, now: float | None = None) -> dict:
    """How a streaming job goes, as Studio and MCP show it."""
    now = now or time.time()
    r = _row(pipeline_id)
    if not r:
        return {"state": "stopped", "words": "not started yet", "running": False}
    try:
        queries = json.loads(r["queries"] or "[]")
    except ValueError:
        queries = []
    out = {"state": r["state"], "words": STATES.get(r["state"], r["state"]), "running": bool(r["wanted"]), "run_id": r["run_id"],
           "started_at": r["started_at"], "running_since": r["since"] if r["state"] == "running" else None, "by": r["by"],
           "restarts": int(r["restarts"] or 0) + int(r["run_restarts"] or 0), "last_error": r["last_error"] or "",
           "last_error_at": r["error_at"], "queries": queries, "last_word": r["beat"],
           "next_try": r["next_at"] if r["state"] == "restarting" and r["next_at"] else None}
    if r["wanted"] and r["state"] == "running" and r["beat"] and now - r["beat"] > QUIET:
        out["warning"] = f"No word from the job for {int((now - r['beat']) // 60)} minutes."
    for q in queries:
        if not q.get("name"):
            out["warning"] = "A query has no name (.queryName(...)): it starts over after a restart instead of resuming."
    return out


# ── start / stop ────────────────────────────────────────────────────────────────
async def start(user, pid: str, p: dict) -> dict:
    from . import pipelines as pl
    cfg = pl.streaming_of(p)
    if cfg is None:
        raise ApiError("Only a Spark job definition in streaming mode can be started and kept running.")
    r = _row(p["id"])
    if r and r["wanted"]:
        return status(p["id"])
    if len(running_elsewhere(p["id"])) >= MAX:
        raise ApiError(f"The platform runs {MAX} streaming job{'s' if MAX != 1 else ''} at once, and that many run now: stop one first "
                       "(Monitor lists them).")
    if pl.identity(pid) is None:
        raise ApiError("Pipelines aren't enabled for this workspace yet (an admin enables them).")
    if not r:
        db.x("insert into stream_jobs (pipeline_id, project_id, state, updated) values (?,?,?,?)", p["id"], pid, "stopped", time.time())
    await _kafka_key(user, pid, p, cfg)
    _set(p["id"], wanted=1, state="starting", by=user.username if user else "", started_at=time.time(), run_failures="[]", restarts=0,
         run_restarts=0, last_error="", error_at=None, queries="[]", beat=None, next_at=None, since=None)
    try:
        run_id = await pl.launch({**p, "project_id": pid}, user, trigger="streaming")
    except ApiError:
        _set(p["id"], wanted=0, state="stopped")
        raise
    _set(p["id"], run_id=run_id)
    return status(p["id"])


async def stop(pid: str, p: dict) -> dict:
    from . import pipelines as pl
    r = _row(p["id"])
    if not r or not r["wanted"]:
        return status(p["id"])
    _set(p["id"], wanted=0, state="stopped", next_at=None)
    if r["run_id"]:
        try:
            if await pl.run_status(r["run_id"]) in ACTIVE:
                await pl.cancel(r["run_id"])
        except ApiError as e:
            log.warning("streaming job %s: run %s not canceled: %s", p["id"], r["run_id"], e)
    return status(p["id"])


def forget(pipeline_id: int):
    """The job was deleted: the keeper stops its run and revokes its key (pipelines.delete can't wait)."""
    db.x("update stream_jobs set wanted=0, state='stopped', project_id='' where pipeline_id=?", pipeline_id)


async def _kafka_key(user, pid: str, p: dict, cfg: dict):
    """A Kafka key of the job's own for the eventstreams it reads (one stream: that stream's; more: the workspace's)."""
    from . import kafkakeys, realtime as rt
    streams = list(cfg.get("eventstreams") or [])
    r = _row(p["id"]) or {}
    want = json.dumps(streams)
    if r.get("kafka_key") and r.get("kafka_streams") == want:
        return
    if r.get("kafka_key"):
        try:
            await kafkakeys.revoke(pid, r["kafka_key"])
        except ApiError:
            pass
        _set(p["id"], kafka_key=None, kafka_user=None, kafka_password=None, kafka_streams=None)
    if not streams:
        return
    info = rt.info(pid)
    if info is None:
        raise ApiError("The job reads eventstreams: turn on real-time in this workspace first.")
    have = {t["short"] for t in await rt.topics(pid)}
    if missing := [s for s in streams if s not in have]:
        raise ApiError(f"There's no eventstream {', '.join(missing)} in this workspace.")
    username, password = await kafkakeys.create(pid, streams[0] if len(streams) == 1 else "", f"Streaming job {p['name']}"[:80], user)
    kid = db.q("select id from kafka_keys where project_id=? and username=?", pid, username)[0]["id"]
    db.x("update kafka_keys set shown=null where id=?", kid)          # (nobody is shown it: only the job's runs get it)
    _set(p["id"], kafka_key=kid, kafka_user=username, kafka_password=crypto.seal(password), kafka_streams=want)


def kafka_for_run(run_id: str, pipeline_id: int) -> dict:
    """What the job's run needs to read its eventstreams (Spark's Kafka source): only for the job's current run."""
    from . import realtime as rt
    r = _row(pipeline_id)
    if not r or r["run_id"] != run_id or not r["wanted"]:
        raise ApiError("not the streaming job's current run")
    if not r["kafka_key"]:
        return {"eventstreams": {}}
    info = rt.info(r["project_id"])
    if info is None:
        raise ApiError("real-time was turned off in this workspace")
    streams = json.loads(r["kafka_streams"] or "[]")
    return {"bootstrap": info["bootstrap"], "username": r["kafka_user"], "password": crypto.unseal(r["kafka_password"]),
            "security_protocol": "SASL_SSL", "sasl_mechanism": "SCRAM-SHA-256", "group_prefix": f"{info['prefix']}sparkjob-{pipeline_id}",
            "eventstreams": {s: info["prefix"] + s for s in streams}}


# ── what the run says ───────────────────────────────────────────────────────────
def _queries(raw) -> list[dict]:
    out = []
    for q in (raw if isinstance(raw, list) else [])[:20]:
        if not isinstance(q, dict):
            continue
        def num(k):
            try:
                return float(q[k]) if q.get(k) is not None else None
            except (TypeError, ValueError):
                return None
        out.append({"name": str(q.get("name") or "")[:100], "batch": num("batch"), "rows": num("rows"),
                    "rows_per_second": num("rows_per_second"), "duration_ms": num("duration_ms"), "at": str(q.get("at") or "")[:40]})
    return out


def report(run_id: str, pipeline_id: int, body: dict, now: float | None = None) -> dict:
    """The run's word on the job (poldrix_sparkjob's status lines, through the run process). Answers whether to stop."""
    now = now or time.time()
    r = _row(pipeline_id)
    if not r or r["run_id"] != run_id:
        return {"stop": True}                                    # (an old run of the job: it has no business running)
    state = str(body.get("state") or "")
    kw = {"beat": now, "queries": json.dumps(_queries(body.get("queries")))}
    if state in ("running", "restarting", "failed", "ended", "stopped"):
        kw["state"] = state if r["wanted"] else "stopped"
    try:
        kw["restarts"] = max(0, min(int(body.get("restarts") or 0), 10**6))
    except (TypeError, ValueError):
        pass
    if state == "running":
        try:
            kw["since"] = float(body.get("since") or now)
        except (TypeError, ValueError):
            kw["since"] = now
    if body.get("error"):
        kw.update(last_error=str(body["error"])[:1000], error_at=now)
    if state in ("failed", "ended"):
        kw["wanted"] = 0
    _set(pipeline_id, **kw)
    return {"stop": not r["wanted"]}


# ── the keeper ──────────────────────────────────────────────────────────────────
def backoff(n: int) -> int:
    """Seconds before the n-th new run after runs that ended badly."""
    return min(30 * 2 ** max(0, n - 1), 600)


async def keep_once(now: float | None = None) -> list[str]:
    """Jobs that should run but whose run ended: started again (or given up on); deleted jobs cleaned up. What it did."""
    from . import kafkakeys, pipelines as pl
    now = now or time.time()
    done = []
    for r in db.q("select * from stream_jobs"):
        p = None
        if r["project_id"]:
            try:
                p = pl.get(r["project_id"], r["pipeline_id"])
            except ApiError:
                p = None
        if p is None or pl.streaming_of(p) is None:              # deleted, or no longer a streaming job
            if r["run_id"]:
                try:
                    if await pl.run_status(r["run_id"]) in ACTIVE:
                        await pl.cancel(r["run_id"])
                except Exception as e:                           # noqa: BLE001 — tried again next time
                    log.warning("streaming job %s: run not canceled: %s", r["pipeline_id"], e)
                    continue
            if r["kafka_key"]:
                try:
                    await kafkakeys.revoke(r["project_id"] or _pid_of_key(r["kafka_key"]), r["kafka_key"])
                except ApiError:
                    pass
            if p is None:
                db.x("delete from stream_jobs where pipeline_id=?", r["pipeline_id"])
            else:
                _set(r["pipeline_id"], wanted=0, state="stopped", run_id=None, kafka_key=None, kafka_user=None, kafka_password=None, kafka_streams=None)
            done.append(f"{r['pipeline_id']}: cleaned up")
            continue
        if not r["wanted"]:
            continue
        if r["state"] == "restarting":
            if (r["next_at"] or 0) <= now:
                try:
                    run_id = await pl.launch(p, None, trigger="streaming", by=r["by"] or "streaming job")
                except ApiError as e:
                    _set(r["pipeline_id"], last_error=f"Couldn't start a new run: {e}"[:1000], error_at=now, next_at=now + 300)
                    continue
                _set(r["pipeline_id"], run_id=run_id, state="starting", next_at=None)
                done.append(f"{r['pipeline_id']}: new run {run_id}")
            continue
        if not r["run_id"]:
            continue
        try:
            st = await pl.run_status(r["run_id"])
        except Exception:                                       # noqa: BLE001 — not known now: next round
            continue
        if st in ACTIVE:
            continue
        done.append(f"{r['pipeline_id']}: {ended(r, p, st, now)}")
    return done


def ended(r: dict, p: dict, status: str, now: float) -> str:
    """The job's run ended while it should run: what happens now (and the row says it)."""
    from . import pipelines as pl
    cfg = pl.streaming_of(p)
    if status == "CANCELED":
        _set(r["pipeline_id"], wanted=0, state="stopped")
        return "its run was canceled: stopped"
    if status == "SUCCESS":
        _set(r["pipeline_id"], wanted=0, state="ended")
        return "its queries all ended"
    if r["state"] == "failed":                                   # (the run gave up itself, and said so)
        _set(r["pipeline_id"], wanted=0)
        return "gave up"
    fails = [t for t in json.loads(r["run_failures"] or "[]") if now - t < cfg["failure_window"] * 60] + [now]
    if len(fails) >= cfg["max_failures"]:
        _set(r["pipeline_id"], wanted=0, state="failed", run_failures=json.dumps(fails), error_at=now,
             last_error=(r["last_error"] or "") or f"Its run ended {len(fails)} times within {cfg['failure_window']} minutes.")
        return "gave up"
    _set(r["pipeline_id"], state="restarting", run_failures=json.dumps(fails), next_at=now + backoff(len(fails)),
         run_restarts=int(r["run_restarts"] or 0) + 1)
    return f"its run ended ({status.lower()}): a new one in {backoff(len(fails))} s"


def _pid_of_key(kid: str) -> str:
    r = db.q("select project_id from kafka_keys where id=?", kid)
    return r[0]["project_id"] if r else ""


async def loop():
    await asyncio.sleep(60)                     # (after a restart: the run queue first)
    while True:
        try:
            for line in await keep_once():
                log.warning("streaming job %s", line)
        except Exception as e:                  # noqa: BLE001 — the next round tries again
            log.warning("streaming jobs: %s", e)
        await asyncio.sleep(EVERY)


def gave_up() -> list[tuple[str, str, str]]:
    """Streaming jobs that gave up, as platform problems (platformalerts.current): one until someone starts or stops it again."""
    out = []
    for r in db.q("select s.pipeline_id, s.project_id, s.last_error, p.name from stream_jobs s join pipelines p on p.id=s.pipeline_id "
                  "where s.state='failed' and s.project_id<>''"):
        why = (r["last_error"] or "").splitlines()[0][:200] if r["last_error"] else "it failed too often"
        out.append((f"stream:{r['pipeline_id']}", "warn", f"Streaming job {r['name']} (workspace {r['project_id']}) gave up: {why}"))
    return out


