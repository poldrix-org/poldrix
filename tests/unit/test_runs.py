"""Studio's run queue (runs.py): the limits it starts runs within, schedules (time zones, daylight saving time, first and
last days, once per due time, missed ones, coalescing), the end of a run (every hook, once, canceled too), cancel, and
the reaper that ends runs whose container went away."""
import asyncio
import datetime as dt
import json
import time
from zoneinfo import ZoneInfo

import pytest

from app import db, launcher, runs
from app.services import ApiError

AMS = ZoneInfo("Europe/Amsterdam")


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    from app import approvals
    runs.init()
    approvals.init()
    db.x("delete from runs")
    db.x("delete from run_logs")
    db.x("delete from schedule_ticks")
    monkeypatch.setattr(runs, "PAUSED", False)
    monkeypatch.setitem(runs._hold, "until", 0.0)
    monkeypatch.setitem(runs._hold, "n", 0)
    monkeypatch.setitem(runs._image, "task", None)
    monkeypatch.setitem(runs._image, "error", "")
    monkeypatch.setitem(runs._image, "next", 0.0)
    monkeypatch.setattr(runs, "available", lambda: None)              # (not this machine's memory)
    monkeypatch.setattr(runs, "_tight", {})
    yield
    db.x("delete from runs")
    db.x("delete from run_logs")
    db.x("delete from schedule_ticks")


def add(rid, status="QUEUED", created=None, pipeline_id=1, workspace="W", **tags):
    tags = {"poldrix/workspace": workspace, "poldrix/pipeline": str(pipeline_id), **tags}
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, nonce, container_id, started) values (?,?,?,?,?,?,?,?,?)",
         rid, pipeline_id, workspace, status, json.dumps(tags), created or time.time(), f"nonce-{rid}",
         None if status == "QUEUED" else launcher.name(rid), None if status == "QUEUED" else (created or time.time()))
    return rid


def run(coro):
    async def go():
        out = await coro
        while runs._tasks:                                   # (what finish does after the end)
            await asyncio.gather(*list(runs._tasks))
        return out
    return asyncio.run(go())


@pytest.fixture
def started(monkeypatch):
    """launcher.start faked: the runs whose containers were started."""
    out = []

    async def start(run_id, nonce, memory=None):
        out.append((run_id, nonce))
        return launcher.name(run_id)
    monkeypatch.setattr(launcher, "start", start)
    return out


# ── the queue ─────────────────────────────────────────────────────────────────────────────────────────────────────
def test_dispatch_starts_the_oldest_within_the_platforms_limits(started):
    for i in range(6):
        add(f"b{i}", created=100 + i, **{"poldrix/batch": "1"})
    add("s0", created=200, **{"poldrix/streaming": "1"})
    add("s1", created=201, **{"poldrix/streaming": "1"})
    got = run(runs.dispatch())
    assert got == ["b0", "b1", "b2", "s0"]                   # 3 batch + 1 streaming: 4 at once; a waiting run doesn't hold up s0
    assert [n for _, n in started] == ["nonce-b0", "nonce-b1", "nonce-b2", "nonce-s0"]
    assert runs.get("b0")["status"] == "STARTING" and runs.get("b0")["container_id"] == "poldrix-run-b0"
    assert runs.status("b3") == "QUEUED" and run(runs.dispatch()) == []
    why = runs.why_waiting()
    assert why["b3"] == "the platform runs 4 at once" and set(why) == {"b3", "b4", "b5", "s1"}
    run(runs.finish("b0", "SUCCESS"))
    assert run(runs.dispatch()) == ["b3"]                    # (a slot is free: the oldest waiting gets it)


def test_blocked_names_each_limit():
    batch = {"poldrix/batch": "1"}
    assert runs.blocked(batch, [batch] * 3) == "3 batch runs at once"
    assert runs.blocked({"poldrix/streaming": "1"}, [{"poldrix/streaming": "1"}]) == "1 streaming run at once"
    limits = {"runs": 2, "poldrix/batch": 5, "poldrix/streaming": 1}
    assert runs.blocked(batch, [batch, batch], limits) == "the platform runs 2 at once"
    assert runs.blocked(batch, [], limits) == ""


def test_a_workspace_lane_holds_per_workspace(started):
    lane = "poldrix/lane-1"
    add("a1", created=1, workspace="A", **{"poldrix/batch": "1", lane: "A"})
    add("a2", created=2, workspace="A", **{"poldrix/batch": "1", lane: "A"})
    add("b1", created=3, workspace="B", **{"poldrix/batch": "1", lane: "B"})
    assert run(runs.dispatch()) == ["a1", "b1"]
    assert runs.why_waiting()["a2"] == "its workspace runs 1 at once"
    add("c1", created=4, workspace="C", **{"poldrix/batch": "1", "poldrix/lane-2": "C"})
    add("c2", created=5, workspace="C", **{"poldrix/batch": "1", "poldrix/lane-2": "C"})
    run(runs.finish("a1", "SUCCESS"))
    assert run(runs.dispatch()) == ["a2", "c1"]              # (batch slots: 3; c2 waits for one)
    assert runs.why_waiting()["c2"] == "3 batch runs at once"
    run(runs.finish("b1", "FAILURE"))
    assert run(runs.dispatch()) == ["c2"]                    # (lane-2: two of the same workspace at once)
    add("c3", created=6, workspace="C", **{"poldrix/batch": "1", "poldrix/lane-2": "C"})
    run(runs.finish("a2", "SUCCESS"))
    assert run(runs.dispatch()) == [] and runs.why_waiting()["c3"] == "its workspace runs 2 at once"


def test_paused_runs_queue_and_none_starts(started, monkeypatch):
    monkeypatch.setattr(runs, "PAUSED", True)
    add("q1", **{"poldrix/batch": "1"})
    assert run(runs.dispatch()) == [] and started == [] and "paused" in runs.why_waiting()["q1"]


def test_a_container_that_doesnt_start_fails_the_run_and_the_queue_goes_on(monkeypatch):
    async def start(run_id, nonce, memory=None):
        if run_id == "bad":
            raise launcher.Refused("creating the run's container: 400 image not allowed")
        return launcher.name(run_id)
    monkeypatch.setattr(launcher, "start", start)
    ended = []

    async def after(run_id):
        ended.append(run_id)
    monkeypatch.setattr(runs, "_after_end", after)
    add("bad", created=1, **{"poldrix/batch": "1"})
    add("good", created=2, **{"poldrix/batch": "1"})
    assert run(runs.dispatch()) == ["good"]
    bad = runs.get("bad")
    assert bad["status"] == "FAILURE" and "didn't start" in bad["error"] and bad["nonce"] is None and ended == ["bad"]
    assert any("image not allowed" in e["message"] for e in runs.events("bad"))


def test_started_counts_from_the_containers_start_and_the_code_from_the_dispatch(monkeypatch):
    seen = {}

    async def start(run_id, nonce, memory=None):
        r = runs.get(run_id)
        seen["during"] = (r["status"], r["started"])
        return launcher.name(run_id)
    monkeypatch.setattr(launcher, "start", start)
    db.x("insert into run_nonces (nonce, pipeline_id, created_at) values (?,?,?)", "nonce-old", 1, time.time() - 3600)
    add("old", created=time.time() - 3600, **{"poldrix/batch": "1"})
    t0 = time.time()
    assert run(runs.dispatch()) == ["old"]
    assert seen["during"] == ("STARTING", None) and runs.get("old")["started"] >= t0
    assert db.q("select created_at from run_nonces where nonce='nonce-old'")[0]["created_at"] >= t0   # (an hour in the queue)
    db.x("delete from run_nonces where nonce='nonce-old'")


def test_a_missing_image_is_pulled_beside_the_loop_and_the_run_waits(monkeypatch):
    pulls, gate = [], {}

    async def start(run_id, nonce, memory=None):
        if not pulls or not gate["done"]:
            raise launcher.ImageMissing("not on the host")
        return launcher.name(run_id)

    async def pull():
        pulls.append(1)
        await asyncio.sleep(0)
        gate["done"] = True
    monkeypatch.setattr(launcher, "start", start)
    monkeypatch.setattr(launcher, "pull", pull)
    gate["done"] = False
    add("p1", created=1, **{"poldrix/batch": "1"})

    async def go():
        first = await runs.dispatch()
        r = runs.get("p1")
        waiting = runs.why_waiting()["p1"]
        await runs._image["task"]
        return first, r, waiting, await runs.dispatch()
    first, r, waiting, second = asyncio.run(go())
    assert first == [] and r["status"] == "QUEUED" and r["container_id"] is None and waiting == "the pipelines image is being pulled"
    assert second == ["p1"] and pulls == [1]


def test_docker_guard_away_puts_the_run_back_and_waits(monkeypatch):
    calls = []

    async def away(run_id, nonce, memory=None):
        calls.append(run_id)
        raise ConnectionError("docker-guard: connection refused")
    monkeypatch.setattr(launcher, "start", away)
    add("g1", created=1, **{"poldrix/batch": "1"})
    add("g2", created=2, **{"poldrix/batch": "1"})
    assert run(runs.dispatch()) == [] and calls == ["g1"]               # (not g2 too: the guard is away for both)
    assert runs.status("g1") == "QUEUED" and runs.get("g1")["error"] is None
    assert "docker-guard didn't answer" in runs.why_waiting()["g1"]
    assert run(runs.dispatch()) == [] and calls == ["g1"]               # (held a moment)
    runs._hold["until"] = 0.0                                           # (the fixture's monkeypatch puts it back)
    run(runs.dispatch())
    assert calls == ["g1", "g1"] and runs._hold["n"] == 2


def test_enqueue_and_readers():
    rid = runs.enqueue(7, "W", {"poldrix/trigger": "manual", "poldrix/batch": 1}, "n")
    r = runs.get(rid)
    assert r["status"] == "QUEUED" and r["tags"] == {"poldrix/trigger": "manual", "poldrix/batch": "1"} and runs.queued(7) == 1
    s = runs.summary(r)
    assert s["runId"] == rid and s["status"] == "QUEUED" and s["startTime"] is None and s["tags"]["poldrix/trigger"] == "manual"
    assert runs.counts()["QUEUED"] == 1 and [x["id"] for x in runs.find(pipeline_id=7)] == [rid]


def test_the_log_keeps_order_levels_and_a_limit(monkeypatch):
    add("L", "STARTED")
    assert runs.add_log("L", [{"ts": 1.5, "level": "info", "message": "a"}, {"level": "NOISE", "message": "b"}, "c"]) == 3
    ev = runs.events("L")
    assert [(e["message"], e["level"]) for e in ev] == [("a", "INFO"), ("b", "INFO"), ("c", "INFO")] and ev[0]["timestamp"] == 1.5
    monkeypatch.setattr(runs, "MAX_LINES", 5)
    assert runs.add_log("L", [{"message": str(i)} for i in range(10)]) == 2
    assert runs.events("L")[-1]["message"].startswith("(the log stops here")
    assert runs.add_log("L", [{"message": "more"}]) == 0
    db.x("update run_logs set ts=? where run_id='L'", time.time() - (runs.LOG_DAYS + 1) * 86400)
    runs.prune()
    assert runs.events("L") == [] and runs.get("L")                  # (the summary stays)


# ── the end ───────────────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def hooks(monkeypatch):
    """Every hook a run's end reaches, recorded."""
    from app import approvals, monitoring, observatory, triggers, wsevents
    seen = []
    pid = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at) values (?,?,?,?,?,?)",
               "W", "nightly", "[]", None, "me", 1.0)
    monkeypatch.setattr(approvals, "run_ended", lambda rid: seen.append(("approvals", rid)))
    monkeypatch.setattr(wsevents, "run_finished", lambda pid, p, rid, r, url: seen.append(("wsevents", rid, r["status"])))
    monkeypatch.setattr(monitoring, "run_finished", lambda pid, p, rid, r: seen.append(("monitoring", rid)))
    monkeypatch.setattr(observatory, "run_ended", lambda pid, p, rid, status, secs: seen.append(("observatory", rid, status)))

    async def trig(rid, r):
        seen.append(("triggers", rid, r["status"]))
    monkeypatch.setattr(triggers, "run_finished", trig)
    yield seen, pid
    db.x("delete from pipelines where id=?", pid)


def test_every_end_reaches_every_hook_once(hooks):
    seen, pid = hooks
    add("ok", "STARTED", pipeline_id=pid)
    assert run(runs.finish("ok", "SUCCESS")) is True
    assert seen == [("approvals", "ok"), ("wsevents", "ok", "SUCCESS"), ("monitoring", "ok"), ("observatory", "ok", "SUCCESS"),
                    ("triggers", "ok", "SUCCESS")]
    assert run(runs.finish("ok", "FAILURE")) is False and len(seen) == 5     # (once: a second end changes nothing)
    r = runs.get("ok")
    assert r["status"] == "SUCCESS" and r["ended"] and r["nonce"] is None
    with pytest.raises(ValueError):
        run(runs.finish("ok", "STARTED"))


def test_a_canceled_run_reaches_the_events_monitoring_and_observatory(hooks):
    seen, pid = hooks
    add("c", "STARTED", pipeline_id=pid)
    assert run(runs.finish("c", "CANCELED"))
    assert seen == [("approvals", "c"), ("wsevents", "c", "CANCELED"), ("monitoring", "c"), ("observatory", "c", "CANCELED")]


# ── cancel ────────────────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def stops(monkeypatch):
    out = []

    async def stop(ref):
        out.append(ref)
    monkeypatch.setattr(launcher, "stop", stop)
    from app import approvals
    monkeypatch.setattr(approvals, "cancel_paused", lambda rid: rid == "paused")
    monkeypatch.setattr(runs, "_after_end", lambda rid: asyncio.sleep(0))
    return out


def test_cancel_a_queued_run_never_starts_it(stops, started):
    add("q")
    run(runs.cancel("q"))
    assert runs.status("q") == "CANCELED" and stops == []
    assert run(runs.dispatch()) == [] and started == []


def test_cancel_a_running_run_stops_its_container(stops):
    add("r", "STARTED")
    run(runs.cancel("r"))
    assert runs.status("r") == "CANCELED" and stops == ["poldrix-run-r"]
    run(runs.cancel("r"))                                    # (ended: nothing more)
    assert stops == ["poldrix-run-r"]


def test_cancel_a_paused_run_or_an_unknown_one(stops):
    run(runs.cancel("paused"))                               # (approvals takes it: it ended to wait)
    with pytest.raises(ApiError):
        run(runs.cancel("nope"))


def test_a_cancel_that_couldnt_stop_the_container_holds_the_runs_place(monkeypatch, stops):
    """Docker-guard away, the container still runs: the run stays CANCELING (its slot, its pipeline's one
    at a time) until the reaper sees it stopped, or stops it; it ends CANCELED then."""
    async def away(ref):
        raise ConnectionError("docker-guard")
    monkeypatch.setattr(launcher, "stop", away)
    add("r2", "STARTED", **{"poldrix/one-at-a-time": "1", "poldrix/batch": "1"})
    run(runs.cancel("r2"))
    assert runs.status("r2") == "CANCELING"
    nxt = {"poldrix/pipeline": "1", "poldrix/one-at-a-time": "1", "poldrix/batch": "1"}
    assert "one at a time" in runs.blocked(nxt, [runs.get("r2")["tags"]])
    containers = {"poldrix-run-r2": {"State": {"Status": "running"}}}

    async def inspect(ref):
        return containers.get(ref)
    monkeypatch.setattr(launcher, "inspect", inspect)
    later = time.time() + launcher.STOP_WAIT + 60
    assert run(runs.reap(later)) == [] and runs.status("r2") == "CANCELING"       # (still away: not ended)
    stopped = []

    async def stop(ref):
        stopped.append(ref)
        containers[ref] = {"State": {"Status": "exited", "ExitCode": 143}}
    monkeypatch.setattr(launcher, "stop", stop)
    monkeypatch.setattr(launcher, "remove", lambda ref: asyncio.sleep(0))
    assert run(runs.reap(later)) == ["r2"] and runs.status("r2") == "CANCELED" and stopped == ["poldrix-run-r2"]


# ── the reaper ────────────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def docker(monkeypatch):
    """Fake containers: name -> inspect answer; what was stopped and removed."""
    st = {"c": {}, "stopped": [], "removed": [], "tail": ["Traceback (most recent call last):", "MemoryError"]}

    async def inspect(ref):
        return st["c"].get(ref)

    async def stop(ref):
        st["stopped"].append(ref)

    async def remove(ref):
        st["removed"].append(ref)
        st["c"].pop(ref, None)

    async def tail(ref, n=20):
        return st["tail"]
    for k, f in (("inspect", inspect), ("stop", stop), ("remove", remove), ("tail", tail)):
        monkeypatch.setattr(launcher, k, f)
    monkeypatch.setattr(runs, "_after_end", lambda rid: asyncio.sleep(0))
    return st


def state(status, code=0, oom=False):
    return {"State": {"Status": status, "ExitCode": code, "OOMKilled": oom}}


def test_reap_a_gone_container_fails_its_run(docker):
    add("gone", "STARTED")
    assert run(runs.reap()) == ["gone"]
    r = runs.get("gone")
    assert r["status"] == "FAILURE" and "gone" in r["error"] and r["removed"] == 1
    assert run(runs.reap()) == []


def test_reap_a_container_that_died_without_a_word(docker):
    add("died", "STARTED")
    docker["c"]["poldrix-run-died"] = state("exited", 137, oom=True)
    assert run(runs.reap()) == ["died"]
    r = runs.get("died")
    assert r["status"] == "FAILURE" and r["exit_code"] == 137 and "out of memory" in r["error"] and "MemoryError" in r["error"]
    assert [e["message"] for e in runs.events("died")][:2] == ["| Traceback (most recent call last):", "| MemoryError"]
    assert docker["removed"] == ["poldrix-run-died"]


def test_reap_exit_0_succeeds_only_after_the_run_got_going(docker):
    add("fine", "STARTED")
    add("early", "STARTING")
    docker["c"]["poldrix-run-fine"] = state("exited", 0)
    docker["c"]["poldrix-run-early"] = state("exited", 0)
    run(runs.reap())
    assert runs.status("fine") == "SUCCESS" and runs.status("early") == "FAILURE"


def test_reap_a_run_that_never_got_going(docker):
    now = time.time()
    add("slow", "STARTING", created=now - runs.START_WAIT - 5)
    add("young", "STARTING", created=now - 10)
    add("stuck", "STARTING", created=now - runs.START_WAIT - 5)
    docker["c"]["poldrix-run-slow"] = state("running")
    docker["c"]["poldrix-run-young"] = state("running")
    docker["c"]["poldrix-run-stuck"] = state("created")
    assert sorted(run(runs.reap(now))) == ["slow", "stuck"]
    assert "within 5 minutes" in runs.get("slow")["error"] and docker["stopped"] == ["poldrix-run-slow"]
    assert "never started" in runs.get("stuck")["error"] and runs.status("young") == "STARTING"


def test_reap_removes_ended_runs_containers(docker):
    now = time.time()
    add("done", "SUCCESS")
    add("lingers", "FAILURE")
    add("fresh", "CANCELED")
    db.x("update runs set ended=? where id in ('done', 'lingers')", now - runs.STOP_AFTER_END - 5)
    db.x("update runs set ended=? where id='fresh'", now)
    docker["c"]["poldrix-run-done"] = state("exited", 0)
    docker["c"]["poldrix-run-lingers"] = state("running")
    docker["c"]["poldrix-run-fresh"] = state("running")
    assert run(runs.reap(now)) == []
    assert docker["removed"] == ["poldrix-run-done"] and docker["stopped"] == ["poldrix-run-lingers"]
    assert runs.get("done")["removed"] == 1 and runs.get("lingers")["removed"] == 0


def test_reap_finishes_a_cancel_as_canceled_not_failed(docker):
    now = time.time()
    add("c-exited", "CANCELING")
    add("c-stuck", "CANCELING")
    add("c-busy", "CANCELING")
    db.x("update runs set cancel_at=? where id in ('c-exited', 'c-busy')", now - 5)
    db.x("update runs set cancel_at=? where id='c-stuck'", now - launcher.STOP_WAIT - 60)    # (Studio restarted mid-cancel)
    docker["c"]["poldrix-run-c-exited"] = state("exited", 143)
    docker["c"]["poldrix-run-c-stuck"] = state("running")
    docker["c"]["poldrix-run-c-busy"] = state("running")
    assert sorted(run(runs.reap(now))) == ["c-exited", "c-stuck"]
    assert runs.status("c-exited") == runs.status("c-stuck") == "CANCELED" and runs.status("c-busy") == "CANCELING"
    assert docker["stopped"] == ["poldrix-run-c-stuck"]


def test_a_cancel_during_the_reapers_look_wins(monkeypatch, docker):
    add("race", "STARTED")
    docker["c"]["poldrix-run-race"] = state("exited", 143)

    async def inspect(ref):                                  # (cancel() comes in while the reaper asks docker-guard)
        db.x("update runs set status='CANCELING', cancel_at=? where id='race'", time.time())
        return docker["c"].get(ref)
    monkeypatch.setattr(launcher, "inspect", inspect)
    run(runs.reap())
    assert runs.status("race") == "CANCELED" and runs.get("race")["error"] is None


def test_a_run_studio_was_starting_when_it_stopped(docker):
    add("s-none", "STARTING")
    add("s-made", "STARTING")
    db.x("update runs set started=null where id in ('s-none', 's-made')")
    docker["c"]["poldrix-run-s-made"] = state("running")
    assert run(runs.reap()) == []
    assert runs.status("s-none") == "QUEUED" and runs.get("s-none")["container_id"] is None     # (never made: again)
    assert runs.status("s-made") == "STARTING" and runs.get("s-made")["started"]               # (START_WAIT from now)


def test_old_ended_runs_go(docker):
    now = time.time()
    add("ancient", "SUCCESS")
    add("recent", "SUCCESS")
    db.x("update runs set ended=?, removed=1 where id='ancient'", now - (runs.RUN_DAYS + 1) * 86400)
    db.x("update runs set ended=?, removed=1 where id='recent'", now - 86400)
    runs.prune(now)
    assert runs.get("ancient") is None and runs.get("recent")


def test_a_run_that_never_started_lasted_no_time():
    assert runs.seconds({"startTime": None, "endTime": 1.8e9}) == 0 and runs.seconds({"startTime": 100.0, "endTime": 160.5}) == 60
    assert runs.seconds({"startTime": 100.0, "endTime": None}) == 0


def test_run_codes_of_runs_still_running_stay(monkeypatch):
    from app import pipelines as pl
    old = time.time() - 40 * 86400
    for n, rid in (("n-live", "live"), ("n-done", "done"), ("n-queued", None)):
        db.x("insert into run_nonces (nonce, pipeline_id, created_at, run_id) values (?,?,?,?)", n, 1, old, rid)
    add("live", "STARTED")
    add("done", "SUCCESS")
    add("queued-run")
    db.x("update runs set nonce='n-queued' where id='queued-run'")
    pl.prune()
    left = {r["nonce"] for r in db.q("select nonce from run_nonces where nonce like 'n-%'")}
    assert left == {"n-live", "n-queued"}
    db.x("delete from run_nonces where nonce like 'n-%'")


def test_reap_leaves_runs_alone_when_docker_guard_is_away(monkeypatch, docker):
    async def away(ref):
        raise ConnectionError("docker-guard")
    monkeypatch.setattr(launcher, "inspect", away)
    add("r", "STARTED")
    assert run(runs.reap()) == [] and runs.status("r") == "STARTED"


def test_a_lone_run_over_the_memory_budget_doesnt_start(started, monkeypatch):
    """A run asking more than all batch runs together may use never fits, alone or next to another: it fails at once,
    saying why, and the others go on."""
    monkeypatch.setattr(runs, "MEMORY_BUDGET", 6 * 2**30)
    add("big", created=100, **{"poldrix/batch": "1", "poldrix/memory-mb": "7168"})
    add("small", created=101, **{"poldrix/batch": "1"})
    assert "more than the 6 GB all runs together may use" in runs.blocked(runs.get("big")["tags"], [])
    assert run(runs.dispatch()) == ["small"] and [n for _, n in started] == ["nonce-small"]
    assert runs.status("big") == "FAILURE" and "7 GB, more than the 6 GB" in runs.get("big")["error"]


def test_a_pipeline_may_not_ask_more_memory_than_the_budget(monkeypatch):
    from app import pipelines as pl
    monkeypatch.setattr(runs, "MEMORY_BUDGET", 6 * 2**30)
    assert pl.settings_clean({"memory_gb": 6})["memory_gb"] == 6
    with pytest.raises(ApiError, match="1 to 6 GB"):
        pl.settings_clean({"memory_gb": 7})


# ── schedules ─────────────────────────────────────────────────────────────────────────────────────────────────────
def at(*a, tz=AMS, fold=0) -> float:
    return dt.datetime(*a, tzinfo=tz, fold=fold).timestamp()


@pytest.fixture
def sched(monkeypatch):
    """One scheduled pipeline (its schedules in st["schedules"]); the runs its schedules launched."""
    from app import pipelines as pl
    st = {"schedules": [{"cron": "0 6 * * *"}], "launched": [], "queue": False}
    monkeypatch.setattr(pl, "all_specs", lambda: [{"id": 5, "workspace_id": "W", "name": "mirror", "steps": [], "settings": {},
                                                   "schedules": st["schedules"]}])

    async def launch(p, user, trigger="manual", by="", tags=None, **kw):
        assert user is None and trigger == by == "schedule" and p["project_id"] == "W"
        rid = f"run-{len(st['launched'])}-0000"
        st["launched"].append(tags["poldrix/schedule"])
        if st["queue"]:
            add(rid, pipeline_id=5)
        return rid
    monkeypatch.setattr(pl, "launch", launch)
    return st


def ticks(*times):
    return [run(runs.tick(t)) for t in times]


def test_a_schedule_fires_once_per_due_time(sched):
    out = ticks(at(2026, 6, 1, 5, 50), at(2026, 6, 1, 6, 0, 10), at(2026, 6, 1, 6, 0, 25), at(2026, 6, 1, 12),
                at(2026, 6, 2, 6, 0, 5))
    assert sched["launched"] == ["1", "1"]
    assert out[0] == [] and out[1] == [(5, "2026-06-01 06:00: started run run-0-00")] and out[2] == out[3] == []


def test_a_new_schedule_starts_from_now(sched):
    ticks(at(2026, 6, 1, 6, 30))                             # (first seen after 06:00: not fired for today)
    assert sched["launched"] == []
    ticks(at(2026, 6, 1, 7))
    assert sched["launched"] == []


def test_a_missed_due_time_fires_once_if_less_than_15_minutes_late(sched):
    ticks(at(2026, 6, 1, 5, 50), at(2026, 6, 1, 6, 10))
    assert sched["launched"] == ["1"]
    ticks(at(2026, 6, 2, 5, 50), at(2026, 6, 2, 6, 20))      # (Studio away from 05:50 to 06:20)
    assert sched["launched"] == ["1"]
    assert runs.schedule_notes(5)[0]["outcome"] == "missed the run due 2026-06-02 06:00 (more than 15 minutes late: skipped)"


def test_many_missed_due_times_fire_once(sched):
    sched["schedules"] = [{"cron": "*/5 * * * *"}]
    out = ticks(at(2026, 6, 1, 5, 0), at(2026, 6, 1, 6, 1))      # (an hour away: 12 due times)
    assert sched["launched"] == ["1"]
    assert out[1][0][1].startswith("missed the run due 2026-06-01 05:05") and "06:00: started" in out[1][0][1]
    ticks(at(2026, 6, 1, 6, 2), at(2026, 6, 1, 6, 5, 3))
    assert sched["launched"] == ["1", "1"]


def test_first_and_last_day(sched):
    sched["schedules"] = [{"cron": "0 6 * * *", "start": "2026-06-03", "end": "2026-06-04"}]
    ticks(*(at(2026, 6, d, h, m) for d in range(1, 7) for h, m in ((5, 55), (6, 1))))
    assert sched["launched"] == ["1", "1"]                   # (the 3rd and the 4th)


def test_several_schedules_and_a_changed_one(sched):
    sched["schedules"] = [{"cron": "0 6 * * *"}, {"cron": "30 6 * * *"}]
    ticks(at(2026, 6, 1, 5), at(2026, 6, 1, 6, 0, 5), at(2026, 6, 1, 6, 30, 5))
    assert sched["launched"] == ["1", "2"]
    sched["schedules"] = [{"cron": "0 6 * * *"}, {"cron": "45 6 * * *"}]     # (changed: from now on)
    ticks(at(2026, 6, 1, 6, 40), at(2026, 6, 1, 6, 45, 5))
    assert sched["launched"] == ["1", "2", "2"]
    assert len(db.q("select * from schedule_ticks where pipeline_id=5")) == 2       # (the old one's record went)


def test_a_schedule_in_its_own_time_zone(sched):
    sched["schedules"] = [{"cron": "0 9 * * *", "tz": "America/New_York"}]
    ny = ZoneInfo("America/New_York")
    ticks(at(2026, 1, 15, 8, 50, tz=ny), at(2026, 1, 15, 13, 59, tz=dt.timezone.utc))
    assert sched["launched"] == []
    out = ticks(at(2026, 1, 15, 14, 0, 10, tz=dt.timezone.utc))      # 09:00 EST
    assert sched["launched"] == ["1"] and "2026-01-15 09:00" in out[0][0][1]


def test_daylight_saving_time_starts(sched):
    """2026-03-29 in Amsterdam: 02:00 becomes 03:00. A run due at 02:30 runs once, at 03:30 (the same instant 02:30 would
    have been); one due every 15 minutes runs every 15 minutes, never twice for one instant."""
    sched["schedules"] = [{"cron": "30 2 * * *"}]
    out = ticks(at(2026, 3, 29, 1, 0), at(2026, 3, 29, 3, 29), at(2026, 3, 29, 3, 30, 5), at(2026, 3, 29, 3, 45), at(2026, 3, 29, 12))
    assert sched["launched"] == ["1"] and out[2] == [(5, "2026-03-29 03:30: started run run-0-00")]
    _every_15_minutes(sched, at(2026, 3, 29, 1, 0), at(2026, 3, 29, 4, 0))


def test_daylight_saving_time_ends(sched):
    """2026-10-25 in Amsterdam: 03:00 becomes 02:00 again. A run due at 02:30 runs once, not again an hour later; one due
    every 15 minutes runs in both 02:00 hours."""
    sched["schedules"] = [{"cron": "30 2 * * *"}]
    ticks(at(2026, 10, 25, 1, 0), at(2026, 10, 25, 2, 30, 5), at(2026, 10, 25, 2, 31, fold=1), at(2026, 10, 25, 2, 30, 5, fold=1),
          at(2026, 10, 25, 4, 0))
    assert sched["launched"] == ["1"]
    db.x("delete from schedule_ticks")
    sched["launched"].clear()
    ticks(at(2026, 10, 25, 2, 20, fold=1), at(2026, 10, 25, 2, 40, fold=1))    # (first seen in the hour that comes twice)
    assert sched["launched"] == []
    _every_15_minutes(sched, at(2026, 10, 25, 1, 0), at(2026, 10, 25, 4, 0))


def _every_15_minutes(sched, start, end):
    """Ticks every 15 seconds from start to end: a run per due instant, each once, in order."""
    sched["schedules"] = [{"cron": "*/15 * * * *"}]
    db.x("delete from schedule_ticks")
    fired = []
    t = start
    while t <= end:
        for _, note in run(runs.tick(t)):
            fired.append(t)
        t += 15
    gaps = [b - a for a, b in zip(fired, fired[1:])]
    assert len(fired) == (end - start) // 900 and all(g == 900 for g in gaps), gaps


def test_no_new_run_while_one_is_queued(sched):
    sched["schedules"], sched["queue"] = [{"cron": "*/5 * * * *"}], True
    ticks(at(2026, 6, 1, 5, 58), at(2026, 6, 1, 6, 0, 5))
    assert sched["launched"] == ["1"] and runs.queued(5) == 1
    out = ticks(at(2026, 6, 1, 6, 5, 5))
    assert sched["launched"] == ["1"] and out[0] == [(5, "2026-06-01 06:05: not started, a run of it was still queued")]
    db.x("update runs set status='STARTED' where pipeline_id=5")
    ticks(at(2026, 6, 1, 6, 10, 5))
    assert sched["launched"] == ["1", "1"]


def test_a_launch_that_fails_is_noted_and_doesnt_fire_again(sched, monkeypatch):
    from app import pipelines as pl

    async def refuse(p, user, **kw):
        raise ApiError("The workspace identity is off.")
    monkeypatch.setattr(pl, "launch", refuse)
    out = ticks(at(2026, 6, 1, 5, 50), at(2026, 6, 1, 6, 0, 5), at(2026, 6, 1, 6, 0, 20))
    assert out[1] == [(5, "2026-06-01 06:00: not started: The workspace identity is off.")] and out[2] == []
    assert runs.schedule_notes(5)[0]["outcome"].endswith("identity is off.")


def test_a_due_time_claimed_by_a_studio_that_stopped_still_gets_one_run(sched, monkeypatch):
    """Studio stops between claiming a due time and queuing its run: the next tick queues it, once."""
    from app import pipelines as pl
    real = pl.launch

    async def stopped(p, user, **kw):
        raise asyncio.CancelledError()                            # (the process goes away mid-way)
    monkeypatch.setattr(pl, "launch", stopped)
    ticks(at(2026, 6, 1, 5, 50))
    with pytest.raises(asyncio.CancelledError):
        run(runs.tick(at(2026, 6, 1, 6, 0, 5)))
    monkeypatch.setattr(pl, "launch", real)
    out = ticks(at(2026, 6, 1, 6, 1), at(2026, 6, 1, 6, 2), at(2026, 6, 1, 7))
    assert sched["launched"] == ["1"] and out[0] == [(5, "2026-06-01 06:00: started run run-0-00")] and out[1] == out[2] == []


def test_a_due_time_whose_run_was_queued_before_studio_stopped_isnt_queued_again(sched, monkeypatch):
    from app import pipelines as pl
    real = pl.launch

    async def queued_then_stopped(p, user, tags=None, **kw):
        add("run-q-0000", pipeline_id=5, **tags)
        raise asyncio.CancelledError()
    monkeypatch.setattr(pl, "launch", queued_then_stopped)
    ticks(at(2026, 6, 1, 5, 50))
    with pytest.raises(asyncio.CancelledError):
        run(runs.tick(at(2026, 6, 1, 6, 0, 5)))
    monkeypatch.setattr(pl, "launch", real)
    out = ticks(at(2026, 6, 1, 6, 1))
    assert sched["launched"] == [] and out[0] == [(5, "2026-06-01 06:00: started run run-q-00")]
    assert runs.schedule_notes(5)[0]["outcome"] == "2026-06-01 06:00: started run run-q-00"


def test_a_due_time_claimed_long_ago_is_noted_as_missed(sched, monkeypatch):
    from app import pipelines as pl
    real = pl.launch

    async def stopped(p, user, **kw):
        raise asyncio.CancelledError()
    monkeypatch.setattr(pl, "launch", stopped)
    ticks(at(2026, 6, 1, 5, 50))
    with pytest.raises(asyncio.CancelledError):
        run(runs.tick(at(2026, 6, 1, 6, 0, 5)))
    monkeypatch.setattr(pl, "launch", real)
    out = ticks(at(2026, 6, 1, 9))                                 # (back three hours later)
    assert sched["launched"] == [] and "missed the run due 2026-06-01 06:00 (Studio stopped while starting it" in out[0][0][1]


# ── the run's own calls: redeem, renew, log, end ──────────────────────────────────────────────────────────────────
class _Token:
    def __init__(self, *a, **k): pass
    async def __aenter__(self): return self
    async def __aexit__(self, *a): pass

    async def post(self, url, data=None, **kw):
        class R:
            def raise_for_status(self): pass
            def json(self): return {"access_token": "AT", "expires_in": 7200}
        return R()


@pytest.fixture
def redeemed(monkeypatch):
    """A run Studio started (STARTING, with its code) that redeemed it: (run id, connection key, pipeline id)."""
    from app import crypto, pipelines as pl, recycle, variables
    from app.auth import User
    variables.init()
    recycle.init()
    monkeypatch.setattr(pl.httpx, "AsyncClient", _Token)
    monkeypatch.setattr(runs, "_after_end", lambda rid: asyncio.sleep(0))
    db.x("insert or replace into identities values (?,?,?,?,?,?)", "rq", "ws-rq", "uuid", crypto.seal("secret"), "sa", crypto.seal("rat"))
    pid = pl.create("rq", "nightly", [{"kind": "sql", "lakehouse": "x", "sql": "select 1"}], "", User(sid="", sub="s", username="alice", name="", token=""))
    p = pl.get("rq", pid)
    spec = pl.launch_spec(p, "manual", "alice")
    rid = runs.enqueue(pid, "rq", spec["tags"], spec["nonce"])
    with pytest.raises(ApiError):                                     # (queued: not started by Studio yet)
        run(pl.redeem(spec["nonce"], rid))
    db.x("update runs set status='STARTING', container_id=? where id=?", launcher.name(rid), rid)
    cred = run(pl.redeem(spec["nonce"], rid))
    assert runs.status(rid) == "STARTED" and cred["tags"]["poldrix/trigger"] == "manual"
    yield rid, cred["connection_key"], pid
    db.x("delete from pipelines where id=?", pid)


def test_only_the_run_itself_writes_its_log_and_end(redeemed):
    from fastapi.testclient import TestClient
    from app.main import app
    rid, key, _ = redeemed
    c = TestClient(app)
    url = f"/api/v1/pipelines/runs/{rid}"
    lines = {"lines": [{"ts": time.time(), "level": "INFO", "message": "step 1/1 (sql) started"}]}
    for headers in ({}, {"x-poldrix-connection-key": "guess"}):
        assert c.post(f"{url}/log", json=lines, headers=headers).status_code == 403
        assert c.post(f"{url}/end", json={"status": "SUCCESS"}, headers=headers).status_code == 403
        assert c.post(f"{url}/renew", headers=headers).status_code == 403
    ok = {"x-poldrix-connection-key": key}
    assert c.post(f"{url}/log", json=lines, headers=ok).status_code == 204
    assert c.post(f"{url}/log", json={"lines": "x"}, headers=ok).status_code == 400
    assert [e["message"] for e in runs.events(rid)] == ["step 1/1 (sql) started"]
    assert c.post(f"{url}/renew", headers=ok).json()["access_token"] == "AT"
    assert c.post(f"{url}/end", json={"status": "CANCELED"}, headers=ok).status_code == 400
    assert c.post(f"{url}/end", json={"status": "FAILURE", "error": "step 1: boom"}, headers=ok).json() == {"status": "FAILURE"}
    r = runs.get(rid)
    assert r["status"] == "FAILURE" and r["error"] == "step 1: boom"
    assert c.post(f"{url}/end", json={"status": "SUCCESS"}, headers=ok).json() == {"status": "FAILURE"}   # (once)
    assert c.post(f"{url}/renew", headers=ok).status_code == 403                                          # (not running)


def test_a_runs_key_doesnt_outlive_it_and_outputs_need_it(redeemed, monkeypatch):
    """Storing an executed notebook takes the run process itself (the identity's token alone is what user code
    in any run of the workspace holds), and a run's key works while it runs: its log and Spark advice a minute after its
    end at most, its connections, outputs and other calls not at all."""
    from fastapi.testclient import TestClient
    from app import api, pipelines as pl
    from app.main import app
    rid, key, _ = redeemed
    monkeypatch.setattr(api, "_verify", lambda request: ("", {"azp": "ws-rq"}))
    saved = []

    async def save_output(pid, pipeline_id, run_id, step, name, data):
        saved.append((run_id, name))
    monkeypatch.setattr(pl, "save_output", save_output)
    c = TestClient(app)
    url = f"/api/v1/pipelines/runs/{rid}"
    ok = {"authorization": "Bearer t", "x-poldrix-connection-key": key}
    assert c.put(f"{url}/outputs/1?name=nb.ipynb", content=b"{}", headers={"authorization": "Bearer t"}).status_code == 403
    assert c.put(f"{url}/outputs/1?name=nb.ipynb", content=b"{}", headers=ok).status_code == 204 and saved == [(rid, "nb.ipynb")]
    lines = {"lines": [{"level": "INFO", "message": "x"}]}
    run(runs.finish(rid, "SUCCESS"))
    assert c.put(f"{url}/outputs/1?name=nb.ipynb", content=b"{}", headers=ok).status_code == 403 and len(saved) == 1
    assert c.get(f"/api/v1/connections/erp?run_id={rid}", headers=ok).status_code == 403
    assert c.get(f"{url}/copied?step=s&scope=x", headers=ok).status_code == 403
    assert c.post(f"{url}/log", json=lines, headers=ok).status_code == 204                # (its last lines, just after the end)
    db.x("update runs set ended=? where id=?", time.time() - 120, rid)
    assert c.post(f"{url}/log", json=lines, headers=ok).status_code == 403
    assert c.post(f"{url}/spark-advice", json={"lines": []}, headers=ok).status_code == 403
    assert c.post(f"{url}/end", json={"status": "SUCCESS"}, headers=ok).json() == {"status": "SUCCESS"}   # (its end: as before)


def test_a_run_being_canceled_ends_canceled(redeemed):
    from fastapi.testclient import TestClient
    from app.main import app
    rid, key, _ = redeemed
    db.x("update runs set status='CANCELING' where id=?", rid)
    r = TestClient(app).post(f"/api/v1/pipelines/runs/{rid}/end", json={"status": "SUCCESS"}, headers={"x-poldrix-connection-key": key})
    assert r.json() == {"status": "CANCELED"} and runs.status(rid) == "CANCELED"


# ── the server's memory ─────────────────────────────────────────────────────────────────────────────────────────────
G = 2**30


def test_a_run_waits_until_the_server_has_its_memory(started, monkeypatch):
    free = {"n": 6 * G}
    monkeypatch.setattr(runs, "MEMORY_BUDGET", 64 * G)
    monkeypatch.setattr(runs, "available", lambda: free["n"])
    using = {}

    async def used(active):
        return {a["_run"]: using.get(a["_run"], 0) for a in active}
    monkeypatch.setattr(runs, "_used", used)
    add("m1", created=1, **{"poldrix/batch": "1"})
    add("m2", created=2, **{"poldrix/batch": "1", "poldrix/memory-mb": "6144"})      # (asks for 6 GB: counted in full)
    add("m3", created=3, **{"poldrix/batch": "1"})
    assert run(runs.dispatch()) == ["m1", "m3"]                                      # (m2 doesn't hold up m3)
    assert "GB of memory free" in runs.why_waiting()["m2"]
    using.update(m1=3 * G, m3=3 * G)                                                 # (more than expected: nothing more to come)
    for r in ("m1", "m3"):
        db.x("update runs set status='SUCCESS' where id=?", r)
    free["n"] = 8 * G
    assert run(runs.dispatch()) == ["m2"] and runs._tight == {}


def test_a_run_short_of_memory_starts_after_a_while_all_the_same(started, monkeypatch):
    monkeypatch.setattr(runs, "available", lambda: G)
    add("w1", **{"poldrix/batch": "1"})
    add("s1", **{"poldrix/streaming": "1"})
    assert run(runs.dispatch()) == ["s1"]                                            # (streaming jobs have their own limit)
    since, why = runs._tight["w1"]
    runs._tight["w1"] = (since - runs.TIGHT_WAIT - 1, why)                           # (a pipeline may be waiting for it)
    assert run(runs.dispatch()) == ["w1"]
    assert "memory is short" in runs.events("w1")[0]["message"]


def test_what_the_going_runs_are_likely_to_take_is_not_free():
    a = {"poldrix/batch": "1", "_run": "x"}
    half = launcher.MEMORY // 2
    free = 2 * half + runs.KEEP_FREE
    assert runs.short_of_memory(a, [], free, {}) == "" == runs.short_of_memory(a, [a], free, {})
    assert runs.short_of_memory(a, [a, {**a, "_run": "y"}], free, {}) != ""
    assert runs.short_of_memory(a, [a, {**a, "_run": "y"}], free, {"x": half}) == ""   # (x has it already)
    assert runs.short_of_memory(a, [], None, {}) == ""                               # (unknown: as before)


def test_a_pipeline_that_used_much_memory_before_is_counted_for_it():
    from app import sparkadvice
    sparkadvice.init()
    db.x("delete from spark_advice")
    tags, whole = {"poldrix/batch": "1", "poldrix/pipeline": "71"}, launcher.MEMORY

    def ended(rid, created, peak, **more):
        add(rid, "SUCCESS", created=created, pipeline_id=71)
        db.x("insert into spark_advice (run_id, step, label, pipeline_id, at, measure, hints) values (?,?,?,?,?,?,?)",
             rid, "s", "c", 71, created, json.dumps({"memory_peak_bytes": peak}), "[]")
        for k, v in more.items():
            db.x(f"update runs set {k}=? where id=?", v, rid)
    assert runs.likely(tags) == whole // 2                                           # (nothing known: half, as before)
    ended("k1", 1, int(whole * .2))
    assert runs.likely(tags) == whole // 2                                           # (a light one isn't counted for less)
    ended("k2", 2, int(whole * .8))
    assert whole * .87 < runs.likely(tags) < whole * .89
    ended("k3", 3, int(whole * .99))
    assert runs.likely(tags) == whole                                                # (never more than its container gets)
    for i in range(5):
        ended(f"l{i}", 10 + i, int(whole * .3))
    assert runs.likely(tags) == whole // 2                                           # (only the last runs count)
    ended("oom", 20, 0, status="FAILURE", error="x failed: out of memory in cell 3")
    assert runs.likely(tags) == whole
    db.x("update runs set error=? where id='oom'", "the notebook's kernel died (not out of memory: a crash in a library?)")
    assert runs.likely(tags) == whole // 2
    assert runs.likely({"poldrix/batch": "1"}) == whole // 2                         # (no pipeline)


def test_a_heavy_job_waits_and_its_page_says_why(started, monkeypatch):
    from app import sparkadvice
    sparkadvice.init()
    db.x("delete from spark_advice")
    add("before", "SUCCESS", created=1, pipeline_id=72)
    db.x("insert into spark_advice (run_id, step, label, pipeline_id, at, measure, hints) values ('before','s','c',72,1,?,'[]')",
         json.dumps({"memory_peak_bytes": int(launcher.MEMORY * .9)}))
    monkeypatch.setattr(runs, "available", lambda: launcher.MEMORY // 2 + runs.KEEP_FREE + 2**20)     # (room for a light run)
    add("heavy", created=2, pipeline_id=72, **{"poldrix/batch": "1"})
    assert run(runs.dispatch()) == []
    assert "GB of memory free" in runs.why_waiting()["heavy"]
    add("light", created=3, pipeline_id=73, **{"poldrix/batch": "1"})
    assert run(runs.dispatch()) == ["light"]                                         # (and doesn't hold up a light one)
