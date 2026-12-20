"""Pipelines started by events in a stream."""
import asyncio
import json

import pytest

from app import db, pipelines as pl, realtime as rt, recycle, triggers as tr
from app.services import ApiError

run = asyncio.run


def test_settings():
    assert tr.clean("w", None, [{"kind": "stream", "stream": "orders"}]) == [{"kind": "stream", "stream": "orders", "quiet": 30, "wait": 300}]
    for bad in ({"stream": ""}, {"stream": "../x"}, {"stream": "o", "quiet": 1}, {"stream": "o", "wait": "x"}):
        with pytest.raises(ApiError):
            tr.clean("w", None, [{"kind": "stream", **bad}])
    assert tr.describe({"kind": "stream", "stream": "orders"}, {}) == "When events arrive in orders"


def test_when_it_is_time():
    ev = [("a", 100.0), ("b", 130.0)]
    assert not tr.due([], 1000, 5, 30, False) and not tr.due(ev, 140, 30, 300, False)
    assert tr.due(ev, 161, 30, 300, False) and tr.due(ev, 131, 30, 31, False) and tr.due(ev, 131, 30, 300, True)


def test_a_run_gets_the_events_once(monkeypatch):
    db.init(); pl.init(); tr.init(); recycle.init()
    db.x("delete from pipelines"); db.x("delete from stream_triggers"); db.x("delete from trigger_errors")
    log, started, busy, broken = [("1", 0)], [], [], []

    async def topics(pid):
        return [{"short": "orders"}]

    async def read_from(pid, short, offsets, limit, size):
        if offsets is None:
            return [], {"0": len(log)}, False
        return [(v, t) for v, t in log[offsets["0"]:]], {"0": len(log)}, False

    async def launch(p, user, trigger="", by="", extra=None, **k):
        if broken:
            raise ApiError("no")
        started.append((trigger, by, extra))

    async def runs(i, limit=10):
        return [{"start": None, "end": None, **r} for r in busy]
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "x."})
    for k, f in (("topics", topics), ("read_from", read_from)):
        monkeypatch.setattr(rt, k, f)
    monkeypatch.setattr(pl, "launch", launch)
    monkeypatch.setattr(pl, "runs", runs)
    s = {"triggers": tr.clean("w", None, [{"kind": "stream", "stream": "orders"}])}
    i = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at,settings) values (?,?,?,?,?,?,?)", "w", "n", "[]", None, "a", 1.0, json.dumps(s))
    run(tr.baseline("w", i))
    run(tr.look_streams(1000))
    assert started == []                                  # what was there before doesn't count
    log += [('{"id": 2}', 1000), ("text", 1001)]
    run(tr.look_streams(1010))
    assert started == []                                  # still arriving
    busy.append({"status": "STARTED", "trigger": "stream"})
    run(tr.look_streams(1040))
    assert started == []
    busy.clear(); broken.append(1)
    run(tr.look_streams(1040))
    assert tr.error(i)["message"] == "no"
    db.x("delete from trigger_errors"); broken.clear()
    run(tr.look_streams(1050))
    run(tr.look_streams(1060))
    assert started == [("stream", "2 events in orders", {"trigger_event": {"id": 2}, "trigger_events": [{"id": 2}, "text"]})]
    tr.forget(i)
    assert db.q("select * from stream_triggers") == []
    db.x("delete from pipelines")


def test_a_pipeline_may_not_copy_into_what_it_watches():
    db.init(); pl.init()
    db.x("delete from pipelines")
    cp = lambda to, lh="lh": [{"kind": "copy", "lakehouse": lh, "source_url": "https://x/a.csv", "target": to}]
    t = [{"kind": "file", "lakehouse": "lh", "folder": "in", "pattern": "*", "subfolders": False}]
    for ok in (cp("Files/out"), cp("Files/in", "other"), cp("Files/in/deep"), cp("dbo.t")):
        tr.check_writes("w", ok, t)
    for bad, trig in ((cp("Files/in/"), t), (cp("Files/in/deep"), [{**t[0], "subfolders": True}]), (cp("Files/x"), [{**t[0], "folder": "", "subfolders": True}]),
                      ([{"kind": "foreach", "items": "[1]", "inner": json.dumps(cp("Files/in"))}], t)):
        with pytest.raises(ApiError, match="start itself"):
            tr.check_writes("w", bad, trig)


def test_a_trigger_that_feeds_itself_stops(monkeypatch):
    db.init(); tr.init()
    db.x("delete from trigger_loops")
    last = [{"trigger": "stream", "start": 100.0, "end": 160.0}]

    async def runs(i, limit=10):
        return last
    monkeypatch.setattr(pl, "runs", runs)
    ours = lambda times, now=200.0: run(tr._ours({"id": 77}, "s", "stream", times, now))
    assert [ours([110, 150]) for _ in range(4)] == [""] * 4
    assert ours([110, 300]) == ""                                # something from outside: counted anew
    assert [ours([110, 161]) for _ in range(5)] == [""] * 4 + ["wait"]
    assert ours([110, 161], 200 + 600) == "wait" and ours([110, 161, 700], 200 + 620) == ""            # others do send: it goes on
    assert [ours([110]) for _ in range(5)][-1] == "wait" and ours([110], 200 + tr.HOLD) == "stop"
    tr.forget(77)
    last[0]["end"] = None                                        # one run per file, still going: what came since it started
    assert [ours([110, 190]) for _ in range(5)][-1] == "wait" and ours([110, 190], 5000) == "wait"


def test_frequent_events_and_long_runs_go_on(monkeypatch):
    """An event every two minutes, runs of five: healthy, however long it goes on."""
    db.init(); tr.init()
    db.x("delete from trigger_loops")
    runs_, seen, started, now = [], 0.0, 0, 0.0

    async def runs(i, limit=10):
        return list(reversed(runs_))
    monkeypatch.setattr(pl, "runs", runs)
    for step in range(6 * 360):                                  # twelve hours, a look every 20 s
        now = step * 20.0
        new = [t * 120.0 for t in range(1, int(now // 120) + 1) if t * 120.0 > seen]
        if not new or now - max(new) < 5 and now - min(new) < 300 or any(r["end"] is None or r["end"] > now for r in runs_):
            continue
        what = run(tr._ours({"id": 78}, "s", "stream", new, now))
        assert what != "stop", (step, started)
        if not what:
            runs_.append({"trigger": "stream", "start": now + 1, "end": now + 301})
            seen, started = max(new), started + 1
    assert started > 60
    tr.forget(78)
