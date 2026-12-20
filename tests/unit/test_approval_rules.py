"""Approval steps separate duties: whoever started a run never approves it (for a schedule or trigger, the pipeline's last
editor counts as the starter), a step may not name only the pipeline's last editor, a paused run goes on with the steps it
was launched with, and it goes on once, however many answer paths race."""
import asyncio
import json
import time

import pytest

from app import approvals as ap, db, mailer, pipelines as pl, runs, services as svc
from app.auth import User
from app.services import ApiError


REAL_GET = pl.get


def person(name):
    return User(sid="s", sub=name, username=name, name=name.title(), token="t")


@pytest.fixture
def env(monkeypatch):
    runs.init()
    ap.init()
    db.x("delete from approvals")
    monkeypatch.setattr(pl, "get", lambda pid, i: {"id": i, "name": "Publish sales", "project_id": pid, "steps": [], "settings": {"parameters": []}})
    monkeypatch.setattr(mailer, "enabled", lambda: False)

    async def check(pid, to):
        return None
    monkeypatch.setattr(mailer, "check", check)

    async def ops():
        return None

    async def roles(user, pid):
        return {"oidc~ann": "admin", "oidc~bob": "member", "oidc~cat": "contributor"}
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "roles", roles)
    monkeypatch.setattr(User, "claims", property(lambda self: {"email": f"{self.username}@x.example.org"}))
    return {"project_id": "P", "pipeline_id": 7}


def go(c):
    return asyncio.run(c)


def test_the_starter_never_approves(env):
    a = go(ap.ask(env, "s1", {"step": "approve"}, "ann", "cat"))
    assert "you started this run" in go(ap.may_answer(person("ann"), a))
    with pytest.raises(ApiError, match="you started"):
        go(ap.answer(person("ann"), "P", a["id"], True))
    assert go(ap.may_answer(person("bob"), a)) == ""
    # named, the starter among them: still not them
    b = go(ap.ask(env, "s2", {"step": "approve", "to": "ann@x.example.org, bob@x.example.org"}, "ann", "cat"))
    assert go(ap.may_answer(person("ann"), b)) and go(ap.may_answer(person("bob"), b)) == ""


def test_a_scheduled_run_counts_as_its_last_editors(env):
    db.x("delete from pipelines where id=990")
    db.x("insert into pipelines (id, project_id, name, steps, created_by, created_at, settings, updated_by) values (990,'P','x','[]','zed',0,'{}','ann')")
    db.x("delete from runs where id in ('sch', 'old')")
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created) values ('sch', 990, 'P', 'STARTED', ?, 0)",
         json.dumps({"poldrix/pipeline": "990", "poldrix/trigger": "schedule", "poldrix/by": "schedule"}))
    assert pl.run_people("sch") == ("ann", "ann")                     # (launched before the tags: the last editor)
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created) values ('old', 990, 'P', 'STARTED', ?, 0)",
         json.dumps({"poldrix/pipeline": "990", "poldrix/trigger": "manual", "poldrix/by": "bob"}))
    assert pl.run_people("old") == ("bob", "ann")
    starter, editor = pl.run_people("sch")
    a = go(ap.ask(env, "sch", {"step": "approve"}, starter, editor))
    assert "set this pipeline up last" in go(ap.may_answer(person("ann"), a))
    assert go(ap.may_answer(person("bob"), a)) == ""
    db.x("delete from runs where id in ('sch', 'old')")
    db.x("delete from pipelines where id=990")


def test_launch_notes_who_started_it(monkeypatch):
    db.x("delete from pipelines where id=991")
    db.x("insert into pipelines (id, project_id, name, steps, created_by, created_at, settings, updated_by) values (991,'P','x','[]','zed',0,'{}',null)")
    seen = []

    def spec(pipeline, trigger, by, values=None, **kw):
        seen.append(kw["tags"])
        return {"tags": kw["tags"], "nonce": "n"}
    monkeypatch.setattr(pl, "launch_spec", spec)
    monkeypatch.setattr(runs, "enqueue", lambda *a: "rid")
    from app import observatory
    monkeypatch.setattr(observatory, "run_started", lambda *a, **k: None)
    p = {"id": 991, "project_id": "P", "name": "x", "steps": [], "settings": {"parameters": []}}
    go(pl.launch(p, None, trigger="schedule", by="schedule"))
    go(pl.launch(p, person("bob")))
    go(pl.launch(p, None, trigger="app", by="Cat in Sales app", tags={"poldrix/app-viewer": "cat"}))
    go(pl.launch(p, person("dan"), tags={"poldrix/started-by": "bob"}))          # (a continued run keeps its first run's)
    assert [t["poldrix/started-by"] for t in seen] == ["zed", "bob", "cat", "bob"] and all(t["poldrix/editor"] == "zed" for t in seen)
    db.x("delete from pipelines where id=991")


def test_approvers_may_not_be_only_the_last_editor(env):
    cat = person("cat")
    steps = [{"kind": "approval", "name": "ok", "to": "Cat@x.example.org"}]
    with pytest.raises(ApiError, match="may not name only you"):
        pl.check_approvers(steps, cat)
    pl.check_approvers([{"kind": "approval", "to": "cat@x.example.org, ann@x.example.org"}], cat)          # (somebody else too)
    pl.check_approvers([{"kind": "approval", "to": ""}], cat)                               # (nobody: admins and members)
    pl.check_approvers(steps, person("ann"))                                                # (somebody else saves it)
    # filled in by a template (or saved some other way): refused when they answer
    a = go(ap.ask(env, "e1", {"step": "approve", "to": "cat@x.example.org"}, "bob", "cat"))
    assert "only you, the pipeline's last editor" in go(ap.may_answer(cat, a))
    b = go(ap.ask(env, "e2", {"step": "approve", "to": "cat@x.example.org"}, "bob", "ann"))
    assert go(ap.may_answer(cat, b)) == ""                                                   # (named by someone else)


def test_saving_records_the_last_editor(env, monkeypatch):
    monkeypatch.setattr(pl, "get", REAL_GET)
    for f in ("validate", "check_calls", "_keep_job", "_no_schedule_if_streaming"):
        monkeypatch.setattr(pl, f, lambda *a, **k: None)
    from app import landingrules, triggers
    monkeypatch.setattr(triggers, "clean", lambda *a: [])
    monkeypatch.setattr(triggers, "check_writes", lambda *a: None)
    monkeypatch.setattr(landingrules, "carry", lambda *a, **k: None)
    new = pl.create("P", "pl_x", [{"kind": "sql", "sql": "select 1"}], "", person("ann"))
    assert pl.last_editor(new) == "ann"
    pl.update("P", new, "pl_x", [{"kind": "sql", "sql": "select 2"}], "", user=person("bob"))
    assert pl.last_editor(new) == "bob"
    pl.update("P", new, "pl_y", [{"kind": "sql", "sql": "select 2"}], "")          # (Studio's own save: as it was)
    assert pl.last_editor(new) == "bob"
    with pytest.raises(ApiError, match="may not name only you"):
        pl.update("P", new, "pl_y", [{"kind": "approval", "to": "cat@x.example.org"}], "", user=person("cat"))
    db.x("delete from pipelines where id=?", new)


def test_a_continued_run_keeps_the_steps_it_was_launched_with(monkeypatch):
    db.x("delete from run_nonces where run_id='fz'")
    launched = [{"kind": "sql", "name": "load", "sql": "insert 1", "after": "[]"},
                {"kind": "approval", "name": "ok", "after": json.dumps([{"step": "load"}])},
                {"kind": "sql", "name": "publish", "sql": "publish v1", "after": json.dumps([{"step": "ok"}])}]
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, run_id, steps, params) values ('n-fz', 992, ?, 'fz', ?, ?)",
         time.time(), json.dumps(launched), json.dumps({"day": "monday", "trigger_files": []}))
    db.x("insert or replace into run_records values ('fz', ?, ?)", json.dumps({"load": {"state": "success", "out": {"n": 1}}}), time.time())
    now = {"id": 992, "project_id": "P", "name": "x", "settings": {"parameters": [{"name": "day", "default": ""}]},
           "steps": [{"kind": "sql", "name": "load", "sql": "insert 1"}, {"kind": "approval", "name": "ok"},
                     {"kind": "sql", "name": "publish", "sql": "drop table everything"}]}       # (edited while it waited)
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "c"})
    from app import landingrules, recycle
    monkeypatch.setattr(recycle, "workspaces", lambda: set())
    monkeypatch.setattr(landingrules, "carry", lambda *a, **k: None)
    monkeypatch.setattr(pl, "check_templates", lambda *a, **k: pytest.fail("the frozen steps were checked when first launched"))
    got = []

    async def launch(p, user, values, trigger="manual", by="", **kw):
        got.append(pl.launch_spec(p, trigger, by, values, **kw))
        return "fz-next"
    monkeypatch.setattr(pl, "launch", launch)
    assert go(pl.continue_paused(now, "fz", None, {"poldrix/approval": "5"})) == "fz-next"
    spec = got[0]
    assert [s["sql"] for s in spec["steps"] if s["kind"] == "sql"] == ["insert 1", "publish v1"]
    row = db.q("select steps, params, resume from run_nonces where nonce=?", spec["nonce"])[0]
    assert "drop table" not in row["steps"] and json.loads(row["params"]) == {"day": "monday", "trigger_files": []}
    assert json.loads(row["resume"]) == {"run": "fz", "kept": {"load": {"out": {"n": 1}, "vars": {}}}}
    assert spec["tags"]["poldrix/continues"] == "fz" and json.loads(spec["tags"]["poldrix/params"]) == {"day": "monday"}


def test_answer_and_tick_racing_continue_once(env, monkeypatch):
    a = go(ap.ask(env, "d1", {"step": "approve", "hours": 1}, "bob", "cat"))
    assert ap.pause("d1", a["id"])
    went = []

    async def continue_paused(p, run_id, user, tags=None):
        await asyncio.sleep(0.05)                                   # (queuing takes a moment: the other path comes meanwhile)
        went.append(tags["poldrix/approval"])
        return f"{run_id}-next-{len(went)}"
    monkeypatch.setattr(pl, "continue_paused", continue_paused)

    async def both():
        async def answer():
            return await ap.answer(person("ann"), "P", a["id"], True)

        async def tick():
            await asyncio.sleep(0.01)
            await ap.tick()
        return await asyncio.gather(answer(), tick())
    go(both())
    assert went == [str(a["id"])] and ap.continued_run(a["id"]) == "d1-next-1"
    go(ap.tick())
    assert len(went) == 1


def test_a_claim_left_behind_is_settled(env, monkeypatch):
    a = go(ap.ask(env, "c1", {"step": "approve", "hours": 1}, "bob", "cat"))
    ap.pause("c1", a["id"])
    db.x("update approvals set status='approved', decided_at=? where id=?", time.time(), a["id"])
    went = []

    async def continue_paused(p, run_id, user, tags=None):
        went.append(run_id)
        return "c1-new"
    monkeypatch.setattr(pl, "continue_paused", continue_paused)
    # a Studio that stopped after queuing the run, before noting it: the run it queued is the continuation
    db.x("delete from runs where id='c1-queued'")
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created) values ('c1-queued', 7, 'P', 'QUEUED', ?, ?)",
         json.dumps({"poldrix/approval": str(a["id"])}), time.time())
    db.x("update approvals set continued=? where id=?", f"{ap.CLAIM}gone:{time.time():.3f}", a["id"])
    go(ap.tick())
    assert went == [] and ap.continued_run(a["id"]) == "c1-queued"
    # one that stopped before queuing it: freed, and continued once
    b = go(ap.ask(env, "c2", {"step": "approve", "hours": 1}, "bob", "cat"))
    ap.pause("c2", b["id"])
    db.x("update approvals set status='approved', decided_at=?, continued=? where id=?", time.time(), f"{ap.CLAIM}gone:1", b["id"])
    assert ap.paused_runs(["c2"]) == {"c2": "CONTINUED"} and ap.went_on("c2") is None
    go(ap.tick())
    go(ap.tick())
    assert went == ["c2"] and ap.continued_run(b["id"]) == "c1-new"
    # a claim of this very Studio, a moment old: being queued right now, left alone
    c = go(ap.ask(env, "c3", {"step": "approve", "hours": 1}, "bob", "cat"))
    ap.pause("c3", c["id"])
    db.x("update approvals set status='approved', decided_at=?, continued=? where id=?", time.time(), f"{ap.CLAIM}{ap.BOOT}:{time.time():.3f}", c["id"])
    go(ap.tick())
    assert went == ["c2"]
    db.x("delete from runs where id='c1-queued'")
