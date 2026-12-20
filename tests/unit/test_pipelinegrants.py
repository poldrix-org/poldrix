"""Cross-workspace triggers (pipelinegrants.py): a workspace lets another start one pipeline; checked on save and at every start."""
import asyncio
import json
import time
from types import SimpleNamespace

import pytest

from app import alerts, audit, datagov, db, mailer, pipelinegrants as pg, pipelines as pl, recycle, services as svc, tenant, triggers, variables
from app.auth import User
from app.services import ApiError
from support import repo_path

run = asyncio.run
U = User(sid="", sub="u", username="ann", name="", token="")


@pytest.fixture
def two(monkeypatch):
    """Logistics (w2) has a pipeline "quarantine" with a parameter lot; Data & IT (w1) wants to start it."""
    pl.init(); triggers.init(); alerts.init(); mailer.init(); recycle.init(); audit.init(); tenant.init(); variables.init()
    from app import subs
    subs.init()
    for t in ("pipelines", "pipeline_grants", "pipeline_grant_runs", "tenant_settings"):
        db.x(f"delete from {t}")
    monkeypatch.setitem(datagov._ws_names, "v", {"w1": "Data & IT", "w2": "Logistics", "w3": "Sales"})
    monkeypatch.setitem(datagov._ws_names, "at", time.time() + 10_000)

    async def wss(user):
        return [{"project-id": "w1", "project-name": "Data & IT"}, {"project-id": "w2", "project-name": "Logistics"}]

    async def require(user, pid, what, doing):
        if pid != "w2":
            raise ApiError(f"Only workspace admins can {doing}.")
    monkeypatch.setattr(svc, "workspaces", wss)
    monkeypatch.setattr(svc, "require", require)
    launched = []

    async def launch(pipeline, user, values=None, trigger="manual", by="", **kw):
        launched.append({"pipeline": pipeline, "user": user, "values": values, "trigger": trigger, "by": by, **kw})
        return f"run{len(launched)}"
    monkeypatch.setattr(pl, "launch", launch)
    t = pl.create("w2", "quarantine", [{"kind": "set", "variable": "x", "value": "{{ lot }}"}], "", U, {"parameters": [{"name": "lot", "default": ""}]})
    return SimpleNamespace(t=t, ref=f"w2/{t}", launched=launched)


def step(ref, **p):
    return {"kind": "pipeline", "target": ref, **({"parameters": json.dumps(p)} if p else {})}


def test_grant_list_and_revoke(two):
    with pytest.raises(ApiError, match="Only workspace admins"):
        run(pg.grant(U, "w1", two.t, "w2"))                                   # (not an admin of the pipeline's workspace)
    for bad, says in (("w2", "Its own workspace"), ("w3", "you're in")):
        with pytest.raises(ApiError, match=says):
            run(pg.grant(U, "w2", two.t, bad))
    with pytest.raises(ApiError, match="Pick a pipeline of this workspace"):
        run(pg.grant(U, "w2", 99999, "w1"))
    g = run(pg.grant(U, "w2", two.t, "w1"))
    assert g["with"] == "Data & IT" and g["pipeline"] == "quarantine"
    run(pg.grant(U, "w2", two.t, "w1"))                                       # (twice is once)
    assert len(pg.of_pipeline(two.t)) == 1 and [x["from_pid"] for x in pg.given("w2")] == ["w1"]
    got = pg.granted_to("w1")
    assert [(x["ref"], x["workspace"], x["pipeline"], x["parameters"]) for x in got] == [(two.ref, "Logistics", "quarantine", ["lot"])]
    assert pg.granted_to("w2") == [] and pg.granted_to("w3") == []
    assert pg.resolve("w1", "Logistics/quarantine") == two.ref and pg.resolve("w1", f"w2/{two.t}") == two.ref
    assert pg.resolve("w3", "Logistics/quarantine") == "Logistics/quarantine"       # (not theirs to name: stays, and fails its check)
    with pytest.raises(ApiError, match="any more"):
        run(pg.revoke(U, "w1", g["id"]))                                      # (not that workspace's grant)
    run(pg.revoke(U, "w2", g["id"]))
    assert pg.granted_to("w1") == []
    with pytest.raises(ApiError, match="any more"):
        run(pg.revoke(U, "w2", g["id"]))


def test_alerts_and_report_subscriptions_cant_be_granted(two):
    al = pl.create("w2", "an alert", [{"kind": "alert", "lakehouse": "l", "sql": "SELECT 1", "source_url": "https://x/"}], "", U)
    with pytest.raises(ApiError, match="not an alert"):
        run(pg.grant(U, "w2", al, "w1"))


def test_saving_a_step_needs_the_grant(two):
    with pytest.raises(ApiError, match="doesn't let this workspace start"):
        pl.create("w1", "src", [step(two.ref, lot="{{ run_date }}")], "", U)
    run(pg.grant(U, "w2", two.t, "w1"))
    src = pl.create("w1", "src", [step(two.ref, lot="{{ run_date }}")], "", U)
    pl.update("w1", src, "src", [{**step(two.ref), "mode": "wait"}], "")
    for bad, says in (([step(two.ref, nope="1")], "Unknown parameter"), ([{**step(two.ref), "mode": "later"}], "wait until it ends"),
                      ([step("w2/99999")], "doesn't let this workspace start"), ([step(f"w1/{src}")], "in this workspace")):
        with pytest.raises(ApiError, match=says):
            pl.update("w1", src, "src", bad, "")
    with pytest.raises(ApiError, match="doesn't let"):                         # (another workspace: no grant of its own)
        pl.create("w3", "src", [step(two.ref)], "", U)
    assert pl.step_summary(step(two.ref)) == ("Run quarantine in Logistics", "a run of its own there")
    db.x("delete from pipeline_grants")
    with pytest.raises(ApiError, match="doesn't let"):
        pl.update("w1", src, "src", [step(two.ref)], "")


def test_same_workspace_steps_are_unchanged(two):
    a = pl.create("w1", "a", [{"kind": "set", "variable": "x", "value": "1"}], "", U, {"parameters": [{"name": "region", "default": ""}]})
    b = pl.create("w1", "b", [step(str(a), region="EU")], "", U)
    assert pg.parse(str(a)) is None and pl.calls(pl.get("w1", b)["steps"]) == {a}
    assert pl.step_summary(step(str(a)))[1] == "inside this run"
    got = pl.child_for_run("w1", pl.launch_steps(pl.get("w1", b)["steps"]), a, {"region": "EU"})
    assert got["name"] == "a" and got["params"] == {"region": "EU"}
    with pytest.raises(ApiError, match="pick a pipeline"):
        pl.create("w1", "bad", [step(str(two.t))], "", U)                     # (an id alone: this workspace's only)


def test_a_start_runs_there_as_that_workspace_and_stops_once_revoked(two, monkeypatch):
    with pytest.raises(ApiError, match="doesn't let"):
        run(pg.start("w1", "src", "w2", two.t, {"lot": "A1"}, {}, 0, from_run="r0"))
    g = run(pg.grant(U, "w2", two.t, "w1"))
    got = run(pg.start("w1", "src", "w2", two.t, {"lot": "A1"}, {"poldrix/after-run": "r0", "poldrix/workspace": "w1"}, 3, from_run="r0"))
    assert got == {"run_id": "run1", "pipeline": "quarantine", "workspace": "Logistics"}
    x = two.launched[0]
    assert x["pipeline"]["project_id"] == "w2" and x["user"] is None and x["values"] == {"lot": "A1"}    # (no person: the identity of w2)
    assert x["trigger"] == "workspace" and x["by"] == "Data & IT: src"
    assert x["tags"] == {"poldrix/after-run": "r0", "poldrix/chain": "4", "poldrix/from-workspace": "w1", "poldrix/from-run": "r0"}
    assert pg.started_by("run1")["from_pid"] == "w1"
    with pytest.raises(ApiError, match="Unknown parameter"):
        run(pg.start("w1", "src", "w2", two.t, {"secret": "1"}, {}, 0))
    with pytest.raises(ApiError, match="runs in a row"):
        run(pg.start("w1", "src", "w2", two.t, {}, {}, 20))

    async def status(rid):
        return "SUCCESS"
    monkeypatch.setattr(pl, "run_status", status)
    assert run(pg.status("r0", "run1")) == "SUCCESS"
    with pytest.raises(ApiError, match="didn't start"):
        run(pg.status("r9", "run1"))                                            # (only the run that started it)
    run(pg.revoke(U, "w2", g["id"]))
    with pytest.raises(ApiError, match="doesn't let this workspace start that pipeline"):
        run(pg.start("w1", "src", "w2", two.t, {"lot": "A1"}, {}, 0, from_run="r0"))
    assert len(two.launched) == 1


def test_inside_errors_stay_inside(two, monkeypatch):
    run(pg.grant(U, "w2", two.t, "w1"))

    async def refuse(*a, **k):
        raise ApiError("Step 3: Copy target lh.secret_schema.salaries isn't there")
    monkeypatch.setattr(pl, "launch", refuse)
    with pytest.raises(ApiError) as e:
        run(pg.start("w1", "src", "w2", two.t, {}, {}, 0))
    assert "salaries" not in str(e.value) and "admins can see why" in str(e.value)


def test_alert_actions(two):
    a = alerts.clean([{"kind": "pipeline", "pipeline": two.ref, "parameters": {"lot": "{{ row.lot }}"}}])[0]
    assert a["workspace"] == "w2" and a["pipeline"] == two.t
    assert alerts.clean([{"kind": "pipeline", "workspace": "w2", "pipeline": two.t}])[0]["workspace"] == "w2"
    assert "workspace" not in alerts.clean([{"kind": "pipeline", "pipeline": 5}])[0]
    steps = [{"kind": "alert", "lakehouse": "l", "sql": "SELECT 1", "actions": json.dumps([a])}]
    with pytest.raises(ApiError, match="doesn't let"):
        run(alerts.check("w1", steps))
    g = run(pg.grant(U, "w2", two.t, "w1"))
    run(alerts.check("w1", steps))
    with pytest.raises(ApiError, match="Unknown parameter"):
        run(alerts.check("w1", [{"kind": "alert", "actions": json.dumps([{**a, "parameters": {"x": "1"}}])}]))
    assert alerts.describe(a) == "starts the pipeline quarantine in Logistics"
    out = run(alerts.act("w1", "cold chain", [a], [{"lot": "L7"}], 1, "breach", "https://x", "rule-4", {"poldrix/after-rule": "4"}, 0))
    assert out == [{"action": "pipeline", "ok": True, "text": "quarantine in Logistics: run run1"}]
    assert two.launched[0]["values"] == {"lot": "L7"} and two.launched[0]["by"] == "Data & IT: cold chain"
    run(pg.revoke(U, "w2", g["id"]))
    out = run(alerts.act("w1", "cold chain", [a], [{"lot": "L7"}], 1, "breach", "https://x", "rule-4", {}, 0))
    assert not out[0]["ok"] and "doesn't let" in out[0]["text"] and len(two.launched) == 1


def test_the_runs_endpoint(two, monkeypatch):
    from app import api
    run(pg.grant(U, "w2", two.t, "w1"))
    src = pl.create("w1", "src", [step(two.ref, lot="x")], "", U)
    db.x("delete from run_nonces where run_id='rs'")
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, steps, run_id) values (?,?,?,?,?)", "n-rs", src, time.time(),
         json.dumps(pl.launch_steps(pl.get("w1", src)["steps"])), "rs")
    monkeypatch.setattr(api, "_run_itself", lambda rid, req: {"project_id": "w1", "pipeline_id": src})

    async def tags(rid):
        return {"poldrix/chain": "2"}
    monkeypatch.setattr(alerts, "_tags", tags)
    got = run(api.start_other("rs", {"target": two.ref, "parameters": {"lot": "B2"}}, None))
    assert got["run_id"] == "run1" and set(got) == {"run_id", "pipeline", "workspace"}
    assert two.launched[0]["by"] == "Data & IT: src" and two.launched[0]["tags"]["poldrix/chain"] == "3"
    other = pl.create("w2", "other", [{"kind": "set", "variable": "x", "value": "1"}], "", U)
    run(pg.grant(U, "w2", other, "w1"))
    from fastapi import HTTPException
    with pytest.raises(HTTPException, match="no step that runs"):
        run(api.start_other("rs", {"target": f"w2/{other}"}, None))           # (granted, but not what this run's steps name)


def test_forgotten_with_the_pipeline_or_workspace(two):
    run(pg.grant(U, "w2", two.t, "w1"))
    pl.delete("w2", two.t)
    assert pg.of_pipeline(two.t) == []
    t2 = pl.create("w2", "q2", [{"kind": "set", "variable": "x", "value": "1"}], "", U)
    run(pg.grant(U, "w2", t2, "w1"))
    pg.forget_workspace("w1")
    assert pg.given("w2") == []


def test_the_run_step_starts_and_waits(monkeypatch):
    """The pipeline image's side (poldrix_pipelines._run_other): it asks Studio to start, then only for the status."""
    import ast
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()

    class Failure(Exception):
        pass
    calls = []
    states = iter(["STARTED", "FAILURE"])

    class R:
        def __init__(self, body, code=200):
            self.body, self.status_code, self.text = body, code, json.dumps(body)

        def json(self):
            return self.body

    class Requests:
        def post(self, url, **kw):
            calls.append(("post", url, kw["json"]))
            return R({"run_id": "abcdef1234", "pipeline": "quarantine", "workspace": "Logistics"})

        def get(self, url, **kw):
            calls.append(("get", url))
            return R({"status": next(states)})
    ns = {"json": json, "requests": Requests(), "Failure": Failure, "time": SimpleNamespace(sleep=lambda s: None),
          "_time_limit": SimpleNamespace(check=lambda: None), "STUDIO": "http://studio", "_bearer": lambda t: {}, "_CONNECTION_KEY": "k"}
    ns["_to_studio"] = lambda method, url, **kw: getattr(ns["requests"], method.lower())(url, **kw)
    exec(compile(ast.Module(body=[n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name in ("_run_other", "_studio_answer")],
                            type_ignores=[]), "m", "exec"), ns)
    log = SimpleNamespace(info=lambda m: None)
    ctx = SimpleNamespace(run_id="r0", log=log)
    st = SimpleNamespace(target="w2/5", parameters='{"lot": "A1"}', mode="")
    assert ns["_run_other"](ctx, "t", st, "step1") == {"run_id": "abcdef1234", "status": "started"}
    assert calls == [("post", "http://studio/pipelines/runs/r0/start-other", {"target": "w2/5", "parameters": {"lot": "A1"}})]
    with pytest.raises(Failure, match="quarantine in Logistics failed"):
        ns["_run_other"](ctx, "t", SimpleNamespace(**{**vars(st), "mode": "wait"}), "step1")
    assert [c[1] for c in calls if c[0] == "get"] == ["http://studio/pipelines/runs/r0/started/abcdef1234"] * 2


def test_mcp_tools(two):
    from app import mcp_server as m

    def call(fn, *a, **k):
        with m.acting_as(U):
            return run(fn(*a, **k))
    g = call(m.grant_pipeline_trigger, "Logistics", "quarantine", "Data & IT")
    assert g["ref"] == two.ref and g["may_start_it"] == "Data & IT"
    assert call(m.list_pipeline_triggers, "Data & IT")["this_workspace_may_start"] == [
        {"ref": two.ref, "workspace": "Logistics", "pipeline": "quarantine", "parameters": ["lot"]}]
    assert call(m.list_pipeline_triggers, "Logistics")["others_may_start"][0]["may_be_started_by"] == "Data & IT"
    steps = call(m._other_refs, "w1", [{"kind": "pipeline", "target": "logistics/Quarantine"},
                                       {"kind": "alert", "actions": json.dumps([{"kind": "pipeline", "pipeline": "Logistics/quarantine"}])}])
    assert steps[0]["target"] == two.ref and json.loads(steps[1]["actions"])[0]["pipeline"] == two.ref
    assert call(m.revoke_pipeline_trigger, "Logistics", "quarantine", "Data & IT")["stopped"] == "Data & IT"
    assert pg.granted_to("w1") == []


def test_a_grant_is_for_the_pipeline_as_it_was(two, monkeypatch):
    """A grant doesn't cover later edits. Changed steps or parameters stop the other workspace starting it until
    an admin grants it again (their own save does too); an edit somebody else saves leaves it waiting."""
    run(pg.grant(U, "w2", two.t, "w1"))
    assert run(pg.start("w1", "src", "w2", two.t, {"lot": "A1"}, {}, 0))["run_id"] == "run1"
    pl.update("w2", two.t, "quarantine", [{"kind": "sql", "lakehouse": "l", "sql": "delete from l.dbo.stock"}], "",
              {"parameters": [{"name": "lot", "default": ""}]})
    g = pg.of_pipeline(two.t)[0]
    assert pg.changed(g)
    with pytest.raises(ApiError, match="was changed since its admins let this workspace start it"):
        run(pg.start("w1", "src", "w2", two.t, {"lot": "A1"}, {}, 0))
    with pytest.raises(ApiError, match="was changed since"):
        pl.create("w1", "src", [step(two.ref, lot="1")], "", U)              # (nor saved as a step)
    run(pg.grant(U, "w2", two.t, "w1"))                                     # (an admin looked at it again)
    assert not pg.changed(pg.of_pipeline(two.t)[0]) and len(pg.of_pipeline(two.t)) == 1
    assert run(pg.start("w1", "src", "w2", two.t, {"lot": "A1"}, {}, 0))["run_id"] == "run2"
    # a new parameter is a change too; a contributor's save leaves the grant waiting, an admin's renews it
    pl.update("w2", two.t, "quarantine", [{"kind": "sql", "lakehouse": "l", "sql": "delete from l.dbo.stock"}], "",
              {"parameters": [{"name": "lot", "default": ""}, {"name": "where_clause", "default": "1=1"}]})
    assert run(pg.renew(User(sid="", sub="c", username="cat", name="", token=""), "w1", two.t)) == 0 and pg.changed(pg.of_pipeline(two.t)[0])

    async def only_ann(user, pid, what, doing):
        if user.username != "ann" or pid != "w2":
            raise ApiError(f"Only workspace admins can {doing}.")
    monkeypatch.setattr(svc, "require", only_ann)
    assert run(pg.renew(User(sid="", sub="c", username="cat", name="", token=""), "w2", two.t)) == 0 and pg.changed(pg.of_pipeline(two.t)[0])
    assert run(pg.renew(U, "w2", two.t)) == 1 and not pg.changed(pg.of_pipeline(two.t)[0])
    # renaming it isn't a change of what it does
    pl.update("w2", two.t, "quarantine lots", pl.get("w2", two.t)["steps"], "", pl.get("w2", two.t)["settings"])
    assert not pg.changed(pg.of_pipeline(two.t)[0])


def test_a_waiting_run_in_the_other_workspace_isnt_a_failure(two, monkeypatch):
    """A "wait" step on another workspace's pipeline that pauses at an Approval step: the run ended (FAILURE) only
    to free its place; the step sees WAITING, then the run it went on as once answered."""
    from app import approvals
    approvals.init()
    db.x("delete from approvals where paused_run in ('t1', 't1-next')")
    db.x("insert or replace into pipeline_grant_runs values ('t1', 'w2', ?, 'w1', 'r0', 'src', ?)", two.t, time.time())
    states = {"t1": "FAILURE", "t1-next": "STARTED"}

    async def status(rid):
        return states.get(rid)
    monkeypatch.setattr(pl, "run_status", status)
    aid = db.x("insert into approvals (run_id, project_id, pipeline_id, step, approvers, status, asked_at, deadline, paused, paused_run) "
               "values ('t1', 'w2', ?, 'ok', '[]', 'waiting', ?, ?, 1, 't1')", two.t, time.time(), time.time() + 3600)
    assert run(pg.status("r0", "t1")) == "WAITING"
    db.x("update approvals set status='approved', continued=? where id=?", approvals.CLAIM + "x:1", aid)
    assert run(pg.status("r0", "t1")) == "WAITING"                         # (answered: its continuation being queued)
    db.x("update approvals set continued='t1-next' where id=?", aid)
    assert run(pg.status("r0", "t1")) == "STARTED"
    states["t1-next"] = "SUCCESS"
    assert run(pg.status("r0", "t1")) == "SUCCESS"
    db.x("update approvals set continued='canceled' where id=?", aid)
    assert run(pg.status("r0", "t1")) == "CANCELED"
    db.x("delete from approvals where id=?", aid)
    assert run(pg.status("r0", "t1")) == "FAILURE"                          # (a plain failure stays one)


def test_a_grant_from_before_is_for_the_pipeline_as_it_is_now(two):
    db.x("insert into pipeline_grants (project_id, pipeline_id, from_pid, by, at) values ('w2', ?, 'w1', 'ann', ?)", two.t, time.time())
    assert run(pg.start("w1", "src", "w2", two.t, {"lot": "A1"}, {}, 0))["run_id"] == "run1"
    assert pg.of_pipeline(two.t)[0]["fingerprint"] == pg.fingerprint(pl.get("w2", two.t))
