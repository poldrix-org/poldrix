import asyncio
import datetime as dt
import functools
import json
import time
from zoneinfo import ZoneInfo

import pytest

from app import db, mailer, pipelines as pl, schedules, triggers
from app.services import ApiError


def sync(fn):
    @functools.wraps(fn)
    def run(*a, **k):
        return asyncio.run(fn(*a, **k))
    return run


@pytest.fixture
def ws(monkeypatch):
    pl.init(); triggers.init(); mailer.init()
    db.x("delete from pipelines")
    for t in ("trigger_fired", "file_triggers", "file_seen", "trigger_errors", "mail_sent"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(triggers.lakefiles, "lakehouse_key", lambda pid, c: f"ws/{pid}/{c}")
    from app.auth import User
    user = User(sid="", sub="u", username="u", name="", token="")
    return lambda name, settings=None, schedule="", steps=None: pl.create(
        "w", name, steps or [{"kind": "wait", "value": "1"}], schedule, user, settings)


def test_schedules_several_with_zone_and_window(ws):
    e = schedules.entry({"cron": " 0 6 * * 1-5 ", "tz": "America/New_York", "start": "2026-12-01", "end": "2026-12-02"})
    assert e["cron"] == "0 6 * * 1-5" and schedules.describe_entry(e).startswith("Weekdays at 06:00 America/New_York, from 2026-12-01")
    at = dt.datetime(2026, 11, 1, tzinfo=ZoneInfo("UTC"))
    assert [t.isoformat() for t in schedules.next_of(e, 5, at)] == ["2026-12-01T06:00:00-05:00", "2026-12-02T06:00:00-05:00"]
    assert not schedules.active(e, at) and schedules.active(e, dt.datetime(2026, 12, 2, 12, tzinfo=ZoneInfo("UTC")))
    for bad in ({"cron": ""}, {"cron": "0 6 * * *", "tz": "Mars/Base"}, {"cron": "0 6 * * *", "start": "x"},
                {"cron": "0 6 * * *", "start": "2026-02-02", "end": "2026-01-01"}):
        with pytest.raises(ApiError):
            schedules.entry(bad)
    i = ws("a", {"schedules": [{"cron": "0 6 * * *"}, {"cron": "0 18 * * *", "tz": "Asia/Tokyo"}]}, "0 6 * * *")
    p = pl.get("w", i)
    assert p["schedule"] == "0 6 * * *" and len(pl.schedules_of(p)) == 2
    pl.update("w", i, "a", p["steps"], "0 7 * * *")                     # a page that knows one schedule: the first
    assert [e["cron"] for e in pl.schedules_of(pl.get("w", i))] == ["0 7 * * *", "0 18 * * *"]
    pl.update("w", i, "a", p["steps"], "")
    assert pl.schedules_of(pl.get("w", i)) == [] and not pl.get("w", i)["schedule"]
    j = ws("b", None, "5 5 * * *")
    assert pl.schedules_of(pl.get("w", j))[0]["cron"] == "5 5 * * *"


def test_triggers_checked_and_no_circles(ws):
    a, b = ws("a"), ws("b")
    c = ws("c", {"triggers": [{"kind": "pipeline", "pipeline": b, "on": "failure"}]})
    steps = pl.get("w", a)["steps"]
    pl.update("w", b, "b", steps, "", {"triggers": [{"kind": "pipeline", "pipeline": a}]})
    with pytest.raises(ApiError, match="circle"):
        pl.update("w", a, "a", steps, "", {"triggers": [{"kind": "pipeline", "pipeline": c}]})
    with pytest.raises(ApiError, match="itself"):
        pl.update("w", a, "a", steps, "", {"triggers": [{"kind": "pipeline", "pipeline": a}]})
    for bad in ({"kind": "x"}, {"kind": "pipeline", "pipeline": 999}, {"kind": "pipeline", "pipeline": a, "on": "maybe"},
                {"kind": "file"}, {"kind": "file", "lakehouse": "lh", "folder": "../x"}, {"kind": "file", "lakehouse": "lh", "pattern": "a/b"},
                {"kind": "file", "lakehouse": "lh", "quiet": 1}, {"kind": "file", "lakehouse": "lh", "runs": "x"}):
        with pytest.raises(ApiError):
            triggers.clean("w", b, [bad])
    assert pl.trigger_lines(pl.get("w", c)) == ["After b fails"]
    pl.update("w", c, "c2", steps, "")                                  # keeps its triggers
    assert pl.get("w", c)["settings"]["triggers"]


@sync
async def test_after_pipeline_once_per_run(ws, monkeypatch):
    a = ws("a")
    ok = ws("ok", {"triggers": [{"kind": "pipeline", "pipeline": a}]})
    bad = ws("bad", {"triggers": [{"kind": "pipeline", "pipeline": a, "on": "failure"}]})
    done = ws("done", {"triggers": [{"kind": "pipeline", "pipeline": a, "on": "completion"}]})
    got = []

    async def launch(p, user, values=None, **kw):
        got.append((p["id"], kw["tags"]["poldrix/chain"]))
    monkeypatch.setattr(pl, "launch", launch)
    run = lambda st, chain="0": {"status": st, "tags": {"poldrix/workspace": "w", "poldrix/pipeline": str(a), "poldrix/chain": chain}}
    await triggers.run_finished("r1", run("SUCCESS"))
    await triggers.run_finished("r1", run("SUCCESS"))
    assert sorted(got) == sorted([(ok, "1"), (done, "1")])
    got.clear()
    await triggers.run_finished("r2", run("FAILURE", "3"))
    assert sorted(got) == sorted([(bad, "4"), (done, "4")])
    got.clear()
    await triggers.run_finished("r3", run("CANCELED"))
    await triggers.run_finished("r4", run("SUCCESS", "20"))
    assert got == [] and "in a row" in triggers.error(ok)["message"]


@sync
async def test_files_batch_and_each(ws, monkeypatch):
    files, started, running = {}, [], []

    async def walk(prefix, deep=False, **kw):
        assert prefix == "ws/w/lh/Files/in/"
        return [{"name": n, "size": 1, "modified": dt.datetime.fromtimestamp(m, dt.timezone.utc)} for n, m in files.items()]

    async def launch(p, user, values=None, extra=None, **kw):
        started.append((p["id"], extra["trigger_files"], kw["trigger"]))

    async def runs(i, limit=10):
        return list(running)
    monkeypatch.setattr(triggers.objstore, "walk", walk)
    monkeypatch.setattr(pl, "launch", launch)
    monkeypatch.setattr(pl, "runs", runs)
    T = 1_800_000_000
    files["old.csv"] = T
    i = ws("f", {"triggers": [{"kind": "file", "lakehouse": "lh", "folder": "Files/in", "pattern": "*.CSV", "quiet": 60}]})
    await triggers.baseline("w", i)
    await triggers.look(T + 500)
    assert started == []                                   # there before
    files.update({"a.csv": T + 600, "b.csv": T + 630, "c.txt": T + 600, "_tmp.csv": T + 600, "sub/d.csv": T + 600})
    await triggers.look(T + 650)
    assert started == []                                   # still arriving
    running.append({"status": "STARTED", "trigger": "file"})
    await triggers.look(T + 700)
    assert started == []                                   # the batch before still runs
    running.clear()
    await triggers.look(T + 700)
    await triggers.look(T + 800)
    assert started == [(i, ["Files/in/a.csv", "Files/in/b.csv"], "file")]
    started.clear()
    files["a.csv"] = T + 900                               # written again
    await triggers.look(T + 1000)
    assert started == [(i, ["Files/in/a.csv"], "file")]
    started.clear()
    p = pl.get("w", i)                                     # one run per file: what was seen stays seen
    pl.update("w", i, "f", p["steps"], "", {"triggers": [{**p["settings"]["triggers"][0], "runs": "each"}]})
    await triggers.baseline("w", i)
    files.update({"x.csv": T + 1100, "y.csv": T + 1101})
    await triggers.look(T + 1102)
    assert [f for _, f, _ in started] == [["Files/in/x.csv"], ["Files/in/y.csv"]]

    async def broken(*a, **k):
        raise ApiError("no")
    monkeypatch.setattr(pl, "launch", broken)
    files["z.csv"] = T + 1200
    await triggers.look(T + 1300)
    assert triggers.error(i)["message"] == "no"            # shown, and tried again later
    pl.delete("w", i)
    assert not db.q("select 1 from file_seen where pipeline_id=?", i)


@sync
async def test_mail_members_only_and_limits(ws, monkeypatch):
    async def members(pid):
        return {"a@real.example.org", "b@real.example.org", "t@x.test"}
    sent = []

    async def deliver(h, to, subject, text):
        sent.append(to)
    monkeypatch.setattr(mailer, "member_emails", members)
    monkeypatch.setattr(mailer, "_deliver", deliver)
    monkeypatch.setattr(mailer.config, "SMTP_HOST", "smtp.example.com")
    monkeypatch.setattr(mailer.config, "MAIL_ENABLED", True)
    out = await mailer.send("w", "A@real.example.org; b@real.example.org, t@x.test", "Hi\r\nBcc: x@y.z", "text", "r")
    assert out == {"sent": 2, "skipped": 1} and sent == ["a@real.example.org", "b@real.example.org"]
    with pytest.raises(ApiError, match="Only members"):
        await mailer.send("w", ["evil@else.example.org"], "s", "t", "r")
    with pytest.raises(ApiError, match="Not an email"):
        mailer.addresses("a@b.c\r\n<x>")
    monkeypatch.setattr(mailer, "PER_RUN", 3)
    with pytest.raises(ApiError, match="A run can send"):
        await mailer.send("w", ["a@real.example.org", "b@real.example.org"], "s", "t", "r")
    monkeypatch.setattr(mailer, "PER_DAY", 2)
    with pytest.raises(ApiError, match="a day"):
        await mailer.send("w", ["a@real.example.org"], "s", "t", "r2")
    with pytest.raises(ApiError, match="Only members"):
        await mailer.check_pipeline("w", [{"kind": "email", "to": "evil@else.example.org"}], {})
    with pytest.raises(ApiError, match="Only members"):
        await mailer.check_pipeline("w", [], {"notify": {"emails": ["evil@else.example.org"]}})
    for s, msg in (({"to": ""}, "at least one"), ({"to": "a@b.c"}, "subject")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [{"kind": "email", **s}], "", {})


def test_rerun_keeps_finished_steps(ws):
    A, B, C = ({"kind": "set", "name": "a", "variable": "v", "value": "1"}, {"kind": "fail", "name": "b", "value": "x"},
               {"kind": "set", "name": "h", "variable": "w", "value": "2", "after": json.dumps([{"step": "b", "on": "failure"}])})
    i = ws("r", steps=[dict(A), dict(B), dict(C)])
    launched = lambda p: [{**pl._launch_step(s, pl.step_name(s, k)), "after": json.dumps(pl.deps(s, k, p["steps"]))}
                          for k, s in enumerate(p["steps"], start=1)]
    old = [{k: v for k, v in s.items() if k != "subject"} for s in launched(pl.get("w", i))]      # (a field added since)
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, steps, params, run_id) values ('n', ?, 0, ?, '{}', 'run1')", i, json.dumps(old))
    with pytest.raises(ApiError, match="can't be continued"):
        pl.resume_of(pl.get("w", i), "run1")
    rec = {"a": {"state": "success", "out": {"value": "1"}, "vars": {"v": "1"}}, "b": {"state": "failed"}, "h": {"state": "success", "out": {}, "vars": {}}}
    pl.save_record("run1", rec)
    pl.update("w", i, "r", [dict(A), {**B, "value": "fixed"}, dict(C)], "")            # the failed step may change
    r = pl.resume_of(pl.get("w", i), "run1")
    assert pl.resumable(["run1", None, "other"]) == {"run1"}
    assert r["kept"] == {"a": {"out": {"value": "1"}, "vars": {"v": "1"}}}             # (a handler of the failure runs again)
    pl.update("w", i, "r", [{**A, "value": "9"}, dict(B), dict(C)], "")
    with pytest.raises(ApiError, match=r"changed since \(a\)"):
        pl.resume_of(pl.get("w", i), "run1")
    pl.update("w", i, "r", [dict(B)], "")
    with pytest.raises(ApiError, match="changed since"):
        pl.resume_of(pl.get("w", i), "run1")
    pl.save_record("run1", {**rec, "a": {"state": "success", "partial": True}})
    assert pl.resumable(["run1"]) == set()
    with pytest.raises(ApiError, match="No finished step"):
        pl.resume_of(pl.get("w", i), "run1")


def test_copy_from_files_and_whole_url_templates():
    base = {"kind": "copy", "lakehouse": "lh", "target": "dbo.t", "mode": "append"}
    pl.validate("w", [{**base, "source_url": "Files/in/a.csv"}], "", {})
    pl.validate("w", [{"kind": "foreach", "items": "trigger_files", "inner": json.dumps([{**base, "source_url": "{{ item }}"}])}], "", {})
    for bad in ({"source_url": "Files/../x"}, {"source_url": "Files/in/"}, {"source_url": "Files/a.csv", "target": "Files/b"},
                {"source_url": "ftp://x/y"}):
        with pytest.raises(ApiError):
            pl.validate("w", [{**base, **bad}], "", {})
    pl.validate("w", [{"kind": "refresh", "lakehouse": "lh"}, {"kind": "refresh", "lakehouse": "lh", "target": "gold.v"}], "", {})
    with pytest.raises(ApiError):
        pl.validate("w", [{"kind": "refresh", "lakehouse": "lh", "target": "x; drop"}], "", {})


@sync
async def test_after_pipeline_not_again_while_one_is_queued(ws, monkeypatch):
    a = ws("a")
    ok = ws("ok", {"triggers": [{"kind": "pipeline", "pipeline": a}]})
    got, queued = [], {"n": 1}

    async def launch(p, user, values=None, **kw):
        got.append(p["id"])

    async def q(pid):
        return queued["n"]
    monkeypatch.setattr(pl, "launch", launch)
    monkeypatch.setattr(pl, "queued", q)
    run = {"status": "SUCCESS", "tags": {"poldrix/workspace": "w", "poldrix/pipeline": str(a), "poldrix/chain": "0"}}
    await triggers.run_finished("q1", run)
    assert got == []                                   # (the queued one will see what this run produced)
    queued["n"] = 0
    await triggers.run_finished("q2", run)
    assert got == [ok]
