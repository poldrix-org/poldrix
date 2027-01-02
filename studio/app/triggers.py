"""What starts a pipeline besides Run now and its schedules (Fabric: event triggers):

* after another pipeline of the workspace succeeds, fails or finishes (every run's end comes here:
  runs.finish → notify.run_finished);
* files arriving in a lakehouse folder: Studio lists the watched folders every 30 s and compares
  them with what it has seen. Files there when the trigger is saved don't count. One run per batch
  (when no file has arrived for a while, with all new files) or one run per file. The run's
  templates get them as trigger_files / trigger_file ("Files/<path>").
* events in an eventstream: Studio looks every 10 s at what came since it last started a run (from the
  moment the trigger is saved). A run starts when no event came for the quiet time, or the oldest has
  waited `wait`, or MAX_EVENTS are there; its templates get them as trigger_events / trigger_event. Events
  aren't lost when a run can't start (tried again), and may come twice if Studio stops in between.

Pipelines can't wait for each other in a circle (refused on save); a chain of runs stops at
MAX_CHAIN in any case.
"""
import asyncio
import fnmatch
import hashlib
import json
import logging
import re
import time

from . import db, lakefiles, objstore
from .services import ApiError

log = logging.getLogger("studio.triggers")
ON = ("success", "failure", "completion")
MAX_CHAIN = 20
MAX_FILES = 1000             # in one batch (a For each takes 1,000)
MAX_EACH = 20                # runs started per look, one run per file
POLL = 30
STREAM_POLL = 10
MAX_EVENTS = 1000
MAX_EVENT_BYTES = 500_000    # of events given to one run
HOLD = 900                   # how long one that seems to start itself waits for something from outside
MAX_SELF = 5                 # batches in a row that only hold what came while the run before was going
RETRY = 300                  # after a run couldn't be started

SCHEMA = """
create table if not exists trigger_fired (run_id text, pipeline_id integer, at real, primary key (run_id, pipeline_id));
create table if not exists file_triggers (pipeline_id integer, key text, at real, primary key (pipeline_id, key));
create table if not exists file_seen (pipeline_id integer, key text, path text, stamp text,
  primary key (pipeline_id, key, path));
create table if not exists stream_triggers (pipeline_id integer, stream text, offsets text, at real, primary key (pipeline_id, stream));
create table if not exists trigger_loops (pipeline_id integer, what text, n integer, held real, primary key (pipeline_id, what));
create table if not exists trigger_errors (pipeline_id integer primary key, message text, at real);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        c.execute("delete from trigger_fired where at < ?", (time.time() - 30 * 86400,))
        if "held" not in {r[1] for r in c.execute("pragma table_info(trigger_loops)")}:
            c.execute("alter table trigger_loops add column held real")


def forget(pipeline_id: int):
    for t in ("file_triggers", "file_seen", "stream_triggers", "trigger_loops", "trigger_errors", "trigger_fired"):
        db.x(f"delete from {t} where pipeline_id=?", pipeline_id)


# ── settings ──────────────────────────────────────────────────────────────
def clean(pid: str, pipeline_id: int | None, raw) -> list[dict]:
    """A pipeline's triggers, checked: [{"kind": "pipeline", "pipeline", "on"} |
    {"kind": "file", "lakehouse", "folder", "pattern", "subfolders", "runs", "quiet"}]."""
    out = []
    for t in raw or []:
        t = t if isinstance(t, dict) else {}
        if t.get("kind") == "pipeline":
            try:
                ref = int(t.get("pipeline") or 0)
            except (TypeError, ValueError):
                ref = 0
            if not db.q("select 1 from pipelines where id=? and project_id=?", ref, pid):
                raise ApiError("Trigger: pick a pipeline of this workspace.")
            on = t.get("on") or "success"
            if on not in ON:
                raise ApiError("Trigger: after a pipeline's success, failure or completion.")
            if ref == pipeline_id:
                raise ApiError("A pipeline can't run after itself.")
            if pipeline_id and _leads_to(pid, pipeline_id, ref):
                raise ApiError("These pipelines would start each other in a circle.")
            c = {"kind": "pipeline", "pipeline": ref, "on": on}
        elif t.get("kind") == "file":
            lh = str(t.get("lakehouse") or "").strip()
            if not lh:
                raise ApiError("Trigger: pick a lakehouse to watch.")
            lakefiles.lakehouse_key(pid, lh)                        # (of this workspace)
            folder = lakefiles._clean(str(t.get("folder") or "").strip().removeprefix("Files/"))
            pattern = str(t.get("pattern") or "*").strip()[:100]
            if "/" in pattern:
                raise ApiError("Trigger: the file name pattern is a name such as *.csv.")
            runs = t.get("runs") or "batch"
            if runs not in ("batch", "each"):
                raise ApiError("Trigger: one run per batch or one run per file.")
            try:
                quiet = int(t.get("quiet") or 60)
            except (TypeError, ValueError):
                raise ApiError("Trigger: the quiet time in seconds.")
            if not 10 <= quiet <= 3600:
                raise ApiError("Trigger: a quiet time of 10 to 3600 seconds.")
            c = {"kind": "file", "lakehouse": lh, "folder": folder, "pattern": pattern,
                 "subfolders": str(t.get("subfolders") or "").lower() in ("1", "true", "yes"), "runs": runs, "quiet": quiet}
        elif t.get("kind") == "stream":
            stream = str(t.get("stream") or "").strip()
            if not re.match(r"^[a-z0-9][a-z0-9._-]{0,100}$", stream):
                raise ApiError("Trigger: pick an eventstream of this workspace.")
            c = {"kind": "stream", "stream": stream}
            for k, lo, hi, d, what in (("quiet", 5, 3600, 30, "a quiet time"), ("wait", 30, 86400, 300, "a longest wait")):
                try:
                    c[k] = int(t.get(k) or d)
                except (TypeError, ValueError):
                    raise ApiError(f"Trigger: {what} in seconds.")
                if not lo <= c[k] <= hi:
                    raise ApiError(f"Trigger: {what} of {lo} to {hi} seconds.")
        else:
            raise ApiError("A trigger is after another pipeline, files arriving, or events in a stream.")
        if c not in out:
            out.append(c)
        if len(out) > 10:
            raise ApiError("At most 10 triggers.")
    return out


def _after(p) -> set[int]:
    s = json.loads(p.get("settings") or "{}")
    return {t["pipeline"] for t in s.get("triggers") or [] if t.get("kind") == "pipeline"}


def _leads_to(pid: str, target: int, start: int) -> bool:
    """Does `start` (through what it runs after) run after `target`?"""
    ups = {p["id"]: _after(p) for p in db.q("select id, settings from pipelines where project_id=?", pid)}
    todo, seen = [start], set()
    while todo:
        x = todo.pop()
        if x == target:
            return True
        if x not in seen:
            seen.add(x)
            todo += ups.get(x, ())
    return False


def describe(t: dict, names: dict[int, str]) -> str:
    if t["kind"] == "pipeline":
        return f"After {names.get(t['pipeline'], 'a deleted pipeline')} " + \
            {"success": "succeeds", "failure": "fails", "completion": "finishes"}[t["on"]]
    if t["kind"] == "stream":
        return f"When events arrive in {t['stream']}"
    where = f"{t['lakehouse']}/Files/{t['folder']}".rstrip("/")
    return f"When {t['pattern'] if t['pattern'] != '*' else 'files'} arrive in {where}" + \
        (" (one run per file)" if t["runs"] == "each" else "")


def error(pipeline_id: int) -> dict | None:
    rows = db.q("select message, at from trigger_errors where pipeline_id=?", pipeline_id)
    return rows[0] if rows else None


def _failed(pipeline_id: int, e: Exception):
    log.warning("trigger of pipeline %s: %s", pipeline_id, e)
    db.x("insert or replace into trigger_errors values (?,?,?)", pipeline_id, str(e)[:500], time.time())


# ── after another pipeline ────────────────────────────────────────────────
async def run_finished(run_id: str, run: dict):
    """A pipeline run ended: start the pipelines that run after it (each once per run)."""
    from . import pipelines as pl
    pid, src = run["tags"].get("poldrix/workspace") or "", int(run["tags"].get("poldrix/pipeline") or 0)
    ended = {"SUCCESS": "success", "FAILURE": "failure"}.get(run["status"])
    if not ended:
        return
    try:
        chain = int(run["tags"].get("poldrix/chain") or 0)
    except ValueError:
        chain = 0
    for p in pl.list_for(pid):
        if not any(t["kind"] == "pipeline" and t["pipeline"] == src and t["on"] in (ended, "completion")
                   for t in p["settings"]["triggers"]):
            continue
        if db.q("select 1 from trigger_fired where run_id=? and pipeline_id=?", run_id, p["id"]):
            continue
        db.x("insert or ignore into trigger_fired values (?,?,?)", run_id, p["id"], time.time())
        try:
            if chain >= MAX_CHAIN:
                raise ApiError(f"stopped after {MAX_CHAIN} pipelines in a row")
            if await _queued(p["id"]):               # (one is queued already: it'll see what this run produced)
                continue
            await pl.launch(p, None, trigger="pipeline", by=run["tags"].get("poldrix/pipeline-name") or "pipeline",
                            tags={"poldrix/chain": str(chain + 1), "poldrix/after-run": run_id})
            db.x("delete from trigger_errors where pipeline_id=?", p["id"])
        except Exception as e:                     # noqa: BLE001 — the others still start
            _failed(p["id"], e)


# ── files arriving ────────────────────────────────────────────────────────
def key(t: dict) -> str:
    """What is watched (changing only runs / quiet keeps what was seen)."""
    return hashlib.sha256(json.dumps([t["lakehouse"], t["folder"], t["pattern"], t["subfolders"]]).encode()).hexdigest()[:16]


def matches(t: dict, rel: str) -> bool:
    """Is a path (relative to the watched folder) one of the trigger's files?"""
    parts = rel.split("/")
    if not rel or any(x.startswith((".", "_")) for x in parts) or (len(parts) > 1 and not t["subfolders"]):
        return False
    return fnmatch.fnmatchcase(parts[-1].lower(), t["pattern"].lower())


async def _files(pid: str, t: dict) -> dict[str, tuple[str, float]]:
    """The trigger's files now: {path under Files/: (stamp, modified)}."""
    prefix = lakefiles._files_key(pid, t["lakehouse"], t["folder"] + "/" if t["folder"] else "")
    out = {}
    for f in await objstore.walk(prefix, deep=t["subfolders"]):
        if matches(t, f["name"]):
            m = f["modified"].timestamp()
            out[f"{t['folder']}/{f['name']}".strip("/")] = (f"{m:.0f}:{f['size']}", m)
    return out


def _mark(pipeline_id: int, k: str, files: dict):
    with db.conn() as c:
        c.executemany("insert or replace into file_seen (pipeline_id, key, path, stamp) values (?,?,?,?)",
                      [(pipeline_id, k, path, stamp) for path, (stamp, _) in files.items()])


async def baseline(pid: str, pipeline_id: int):
    """After a save: new file triggers start from what's in their folder now; removed ones are forgotten."""
    from . import pipelines as pl
    p = pl.get(pid, pipeline_id)
    keys, streams = set(), set()
    for t in p["settings"]["triggers"]:
        if t["kind"] == "stream":
            streams.add(t["stream"])
            await _start_stream(pid, pipeline_id, t["stream"])
    for r in db.q("select stream from stream_triggers where pipeline_id=?", pipeline_id):
        if r["stream"] not in streams:
            db.x("delete from stream_triggers where pipeline_id=? and stream=?", pipeline_id, r["stream"])
    for t in p["settings"]["triggers"]:
        if t["kind"] == "file":
            keys.add(key(t))
            await _ensure(pid, pipeline_id, t)
    for r in db.q("select key from file_triggers where pipeline_id=?", pipeline_id):
        if r["key"] not in keys:
            db.x("delete from file_triggers where pipeline_id=? and key=?", pipeline_id, r["key"])
            db.x("delete from file_seen where pipeline_id=? and key=?", pipeline_id, r["key"])
    db.x("delete from trigger_errors where pipeline_id=?", pipeline_id)
    db.x("delete from trigger_loops where pipeline_id=?", pipeline_id)


def check_writes(pid: str, steps: list[dict], triggers: list[dict]):
    """A pipeline (with the ones it runs) that copies files into a folder it's started by would start itself."""
    from . import pipelines as pl
    for p_steps in (steps, *(p["steps"] for p in pl.reachable(pid, steps).values())):
        for s in pl.all_steps(p_steps):
            to = str(s.get("target") or "")
            if s.get("kind") != "copy" or not to.startswith("Files/"):
                continue
            to = to.removeprefix("Files/").strip("/")
            for t in triggers:
                if t["kind"] == "file" and t["lakehouse"] == s.get("lakehouse") and (
                        to == t["folder"] or (t["subfolders"] and (not t["folder"] or to.startswith(t["folder"] + "/")))):
                    raise ApiError(f"This pipeline copies into Files/{to}, which it watches: it would start itself again and again. "
                                   "Copy into another folder, or watch another one.")


async def _ours(p: dict, what: str, kind: str, times: list[float], now: float) -> str:
    """Does it look as if the pipeline starts itself? Everything that came, MAX_SELF times in a row, did so
    while one of its runs was going: then it waits ("wait"), up to HOLD. What others send keeps coming
    while nothing runs: it goes on (""). When nothing does, the runs wrote it: it stops ("stop")."""
    from . import pipelines as pl
    runs = [r for r in await pl.runs(p["id"], limit=25) if r["trigger"] == kind and r["start"]]
    during = lambda t: any(r["start"] - 2 <= t <= (r["end"] or now) + 2 for r in runs)      # noqa: E731
    row = db.q("select n, held from trigger_loops where pipeline_id=? and what=?", p["id"], what)
    n, held = (row[0]["n"], row[0]["held"]) if row else (0, None)
    if not times or not all(during(t) for t in times):
        db.x("insert or replace into trigger_loops (pipeline_id, what, n, held) values (?,?,0,null)", p["id"], what)
        return ""
    if held is None:
        n += 1
        held = now if n >= MAX_SELF else None
    elif any(r["end"] is None for r in runs):            # (it can only be told while none runs)
        held = now
    db.x("insert or replace into trigger_loops (pipeline_id, what, n, held) values (?,?,?,?)", p["id"], what, n, held)
    return "" if held is None else "stop" if now - held >= HOLD else "wait"


LOOPING = (f"stopped: {MAX_SELF} times in a row, everything that came did so while a run was going, and nothing came since none did: the "
           "pipeline seems to start itself. Let it write somewhere else, then save it to start the trigger again.")


def _hold(what: str):
    if what == "stop":
        raise ApiError(LOOPING)


async def _ensure(pid, pipeline_id, t) -> bool:
    """Was this trigger's folder already being watched? If not, it is from now on."""
    k = key(t)
    if db.q("select 1 from file_triggers where pipeline_id=? and key=?", pipeline_id, k):
        return True
    _mark(pipeline_id, k, await _files(pid, t))
    db.x("insert or ignore into file_triggers values (?,?,?)", pipeline_id, k, time.time())
    return False


async def _look(p: dict, t: dict, now: float):
    from . import pipelines as pl
    pid, k = p["project_id"], key(t)
    if not await _ensure(pid, p["id"], t):
        return
    files = await _files(pid, t)
    seen = {r["path"]: r["stamp"] for r in db.q("select path, stamp from file_seen where pipeline_id=? and key=?", p["id"], k)}
    for gone in set(seen) - set(files):
        db.x("delete from file_seen where pipeline_id=? and key=? and path=?", p["id"], k, gone)
    new = sorted(((path, st, m) for path, (st, m) in files.items() if seen.get(path) != st), key=lambda x: (x[2], x[0]))
    if not new:
        return
    if t["runs"] == "each":
        if what := await _ours(p, k, "file", [m for _, _, m in new], now):
            return _hold(what)
        for path, st, m in new[:MAX_EACH]:
            await pl.launch(p, None, trigger="file", by=f"{t['lakehouse']}/Files/{path}"[:200],
                            extra={"trigger_file": f"Files/{path}", "trigger_files": [f"Files/{path}"]})
            _mark(p["id"], k, {path: (st, m)})
        return
    if now - max(m for _, _, m in new) < t["quiet"]:
        return                                      # still arriving
    if any(r["status"] in ("QUEUED", "NOT_STARTED", "STARTING", "STARTED") and r["trigger"] == "file"
           for r in await pl.runs(p["id"], limit=10)):
        return                                      # the batch before is still running: these wait
    batch = new[:MAX_FILES]
    if what := await _ours(p, k, "file", [m for _, _, m in batch], now):
        return _hold(what)
    await pl.launch(p, None, trigger="file", by=f"{len(batch)} file{'s' if len(batch) != 1 else ''} in {t['lakehouse']}/Files/{t['folder']}"[:200],
                    extra={"trigger_file": f"Files/{batch[0][0]}", "trigger_files": [f"Files/{path}" for path, _, _ in batch]})
    _mark(p["id"], k, {path: (st, m) for path, st, m in batch})


# ── events in a stream ────────────────────────────────────────────────────
async def _start_stream(pid: str, pipeline_id: int, stream: str) -> bool:
    """Was the stream already being followed? If not, it is, from now on."""
    from . import realtime as rt
    if db.q("select 1 from stream_triggers where pipeline_id=? and stream=?", pipeline_id, stream):
        return True
    if stream not in {t["short"] for t in await rt.topics(pid)} if rt.info(pid) else True:
        raise ApiError(f"There's no eventstream called {stream} in this workspace.")
    ends = await rt.read_from(pid, stream, None, 0, 0)
    db.x("insert or ignore into stream_triggers values (?,?,?,?)", pipeline_id, stream, json.dumps(ends[1]), time.time())
    return False


def due(events: list[tuple], now: float, quiet: int, wait: int, full: bool) -> bool:
    """Is it time to start a run with these (value, time) events?"""
    times = [min(at, now) for _, at in events]                    # (a sender's clock may run ahead)
    return bool(events) and (full or now - max(times) >= quiet or now - min(times) >= wait)


async def _look_stream(p: dict, t: dict, now: float):
    from . import pipelines as pl, realtime as rt
    pid = p["project_id"]
    if not await _start_stream(pid, p["id"], t["stream"]):
        return
    if t["stream"] not in {x["short"] for x in await rt.topics(pid)}:
        raise ApiError(f"There's no eventstream called {t['stream']} any more.")
    row = db.q("select offsets from stream_triggers where pipeline_id=? and stream=?", p["id"], t["stream"])[0]
    events, offsets, full = await rt.read_from(pid, t["stream"], json.loads(row["offsets"]), MAX_EVENTS, MAX_EVENT_BYTES)
    if not due(events, now, t["quiet"], t["wait"], full):
        return
    if any(r["status"] in ("QUEUED", "NOT_STARTED", "STARTING", "STARTED") and r["trigger"] == "stream"
           for r in await pl.runs(p["id"], limit=10)):
        return                                      # the batch before is still running: these wait
    if what := await _ours(p, t["stream"], "stream", [min(at, now) for _, at in events], now):
        return _hold(what)
    got = [_event(v) for v, _ in events]
    await pl.launch(p, None, trigger="stream", by=f"{len(got)} event{'s' if len(got) != 1 else ''} in {t['stream']}"[:200],
                    extra={"trigger_event": got[0], "trigger_events": got})
    db.x("update stream_triggers set offsets=?, at=? where pipeline_id=? and stream=?", json.dumps(offsets), time.time(), p["id"], t["stream"])


def _event(text: str):
    try:
        return json.loads(text)
    except ValueError:
        return text


async def look_streams(now: float | None = None):
    """One look at every followed stream."""
    await _look_all("stream", _look_stream, now)


async def look(now: float | None = None):
    """One look at every watched folder."""
    await _look_all("file", _look, now)


async def _look_all(kind: str, one, now: float | None):
    from . import pipelines as pl
    from . import recycle
    now = now or time.time()
    gone = recycle.workspaces()
    for row in db.q("select id, project_id from pipelines where settings like ?", f'%"{kind}"%'):
        if row["project_id"] in gone:
            continue
        try:
            p = pl.get(row["project_id"], row["id"])
        except ApiError:
            continue
        err = error(p["id"])
        if err and now - err["at"] < RETRY:
            continue
        try:
            for t in p["settings"]["triggers"]:
                if t["kind"] == kind:
                    await one(p, t, now)
            if err and any(t["kind"] == kind for t in p["settings"]["triggers"]):
                db.x("delete from trigger_errors where pipeline_id=?", p["id"])
        except Exception as e:                      # noqa: BLE001 — one trigger never stops the others
            _failed(p["id"], e)


async def _queued(pipeline_id: int) -> int:
    from . import pipelines as pl
    try:
        return await pl.queued(pipeline_id)
    except Exception:                            # noqa: BLE001 — can't tell: it starts, as before
        return 0


async def loop():
    n = 0
    while True:
        await asyncio.sleep(STREAM_POLL)
        n += 1
        for what in (look_streams, *((look,) if n % (POLL // STREAM_POLL) == 0 else ())):
            try:
                await what()
            except Exception as e:                  # noqa: BLE001
                log.warning("triggers: %s", e)
