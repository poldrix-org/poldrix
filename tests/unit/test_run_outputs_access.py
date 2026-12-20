"""What a run produced (its log, executed notebooks, step outputs) is for the workspace's contributors, members and admins:
the run read as the workspace identity, which row and column rules don't limit. Viewers and readers see a run's status,
its times and an error summary, on every path (MCP / REST, the run page, Monitor, the Livy API)."""
import asyncio
import json
import time

import pytest

from app import db, mcp_server as m, nbstore, pipelines as pl, runs
from app.auth import User

RID = "r" * 36
VIEWER = User(sid="s", sub="vic", username="vic", name="Vic", token="t")
WRITER = User(sid="s", sub="cat", username="cat", name="Cat", token="t")
SECRET_ROW = "| 4111-1111-1111-1111  Jane Doe  salary 98000"


@pytest.fixture
def run(monkeypatch):
    runs.init()
    from app import approvals, sparkadvice
    approvals.init()
    sparkadvice.init()
    db.x("delete from runs where id=?", RID)
    db.x("delete from run_logs where run_id=?", RID)
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended, error) values (?,?,?,?,?,?,?,?,?)",
         RID, 7, "P", "FAILURE", json.dumps({"poldrix/workspace": "P", "poldrix/pipeline": "7", "poldrix/by": "cat",
                                             "poldrix/trigger": "manual", "poldrix/params": json.dumps({"region": "north"})}),
         time.time() - 60, time.time() - 50, time.time() - 5,
         "load_customers: notebook failed: ValueError: bad value 4111-1111-1111-1111\nTraceback: more lines here")
    runs.add_log(RID, [{"level": "INFO", "message": "step 1/1 (notebook): load_customers"},
                       {"level": "INFO", "message": SECRET_ROW},
                       {"level": "ERROR", "message": "error: load_customers: notebook failed"}])

    async def access(user, pid):
        return True, user.username == "cat"
    monkeypatch.setattr(nbstore, "access", access)

    async def outputs(pid, pipeline_id, run_id):
        return ["01-load.ipynb"]
    monkeypatch.setattr(pl, "outputs", outputs)

    async def read_output(pid, pipeline_id, run_id, name):
        return json.dumps({"cells": [{"cell_type": "code", "source": "df.show()", "outputs": [
            {"output_type": "stream", "text": SECRET_ROW}]}]}).encode()
    monkeypatch.setattr(pl, "read_output", read_output)

    async def ws(ref):
        return {"project-id": "P", "project-name": "Sales"}
    monkeypatch.setattr(m, "_ws", ws)
    monkeypatch.setattr(m, "_pipeline_by", lambda pid, x: {"id": 7, "name": "Load", "steps": [{"kind": "notebook", "notebook": "load.ipynb"}]})

    async def belongs(run_id, pid, pipeline_id):
        return run_id == RID
    monkeypatch.setattr(pl, "run_belongs", belongs)
    yield
    db.x("delete from runs where id=?", RID)
    db.x("delete from run_logs where run_id=?", RID)


def as_(user, coro):
    tok = m._user.set(user)
    try:
        return asyncio.run(coro)
    finally:
        m._user.reset(tok)


def _call(tool, *a, **k):
    fn = getattr(tool, "__wrapped__", None) or getattr(tool, "fn", None) or tool
    return fn(*a, **k)


def test_sees_outputs_is_the_writers(run):
    assert asyncio.run(pl.sees_outputs(WRITER, "P")) is True
    assert asyncio.run(pl.sees_outputs(VIEWER, "P")) is False


def test_get_run_viewer_gets_status_times_and_a_summary(run):
    out = as_(VIEWER, _call(m.get_run, "Sales", "Load", RID))
    text = json.dumps(out)
    assert out["status"] == "FAILURE" and out["done"] and out["started"] and out["ended"]
    assert "salary" not in text and "Jane" not in text and "log" not in out and "notebook_outputs" not in out
    assert out["error"] == "load_customers: notebook failed: ValueError: bad value 4111-1111-1111-1111"   # (the first line only)
    assert "contributors" in out["log_and_outputs"]
    full = as_(WRITER, _call(m.get_run, "Sales", "Load", RID))
    assert any("salary" in ln for ln in full["log"]) and full["notebook_outputs"] == ["01-load.ipynb"]


def test_get_run_notebook_refused_to_a_viewer(run):
    with pytest.raises(Exception, match="contributors, members and admins"):
        as_(VIEWER, _call(m.get_run_notebook, "Sales", "Load", RID, "load"))
    got = as_(WRITER, _call(m.get_run_notebook, "Sales", "Load", RID, "load"))
    assert "salary" in got["cells"][0]["output"]


def test_run_page_state_without_log_for_a_viewer(run, monkeypatch):
    from app.web import pipelines as wp
    monkeypatch.setattr(pl, "get", lambda pid, i: {"id": 7, "name": "Load", "steps": [{"kind": "notebook", "notebook": "load.ipynb"}]})
    hidden = asyncio.run(wp._run_state("P", 7, RID, full=False))
    assert hidden["events"] == [] and hidden["outputs"] == [] and hidden["setup"] == [] and hidden["info"]["params"] == {}
    assert hidden["states"] == [{"state": "failed", "lines": [], "error": None, "outputs": []}] and hidden["advice"] is None
    assert "salary" not in json.dumps(hidden, default=str) and hidden["summary"].startswith("load_customers: notebook failed")
    shown = asyncio.run(wp._run_state("P", 7, RID))
    assert any(SECRET_ROW in e["message"] for e in shown["events"]) and shown["info"]["params"] == {"region": "north"}


def test_run_output_page_refused_to_a_viewer(run, monkeypatch):
    from app.web import pipelines as wp

    async def workspace(user, pid):
        return {"project-id": "P", "project-name": "Sales"}
    monkeypatch.setattr(wp, "_workspace", workspace)
    monkeypatch.setattr(pl, "get", lambda pid, i: {"id": 7, "name": "Load", "steps": []})
    r = asyncio.run(wp.run_output("P", 7, RID, "01-load.ipynb", user=VIEWER))
    assert r.status_code == 403 and b"salary" not in r.body


def test_explain_refused_to_a_viewer(run, monkeypatch):
    from app import aiconfig
    from app.web import pipelines as wp

    async def workspace(user, pid):
        return {"project-id": "P", "project-name": "Sales"}
    monkeypatch.setattr(wp, "_workspace", workspace)
    monkeypatch.setattr(aiconfig, "allowed", lambda user: True)
    monkeypatch.setattr(pl, "get", lambda pid, i: {"id": 7, "name": "Load", "steps": []})
    assert asyncio.run(wp.explain_run("P", 7, RID, user=VIEWER)).status_code == 403


def test_monitor_error_summary_for_a_viewer(run, monkeypatch):
    from app.web import monitor as wm

    async def workspace(user, pid):
        return {"project-id": "P", "project-name": "Sales"}
    monkeypatch.setattr(wm, "_workspace", workspace)
    r = asyncio.run(wm.monitor_error("P", 7, RID, user=VIEWER))
    assert b"bad value" in r.body and b"salary" not in r.body and b"Traceback" not in r.body


def test_run_state_template_hides_the_full_log():
    from app.web.common import tpl
    src = tpl.env.loader.get_source(tpl.env, "_run_state.html")[0]
    tpl.env.get_template("_run_state.html")                                   # (compiles)
    assert "{% if not hidden %}<details class=\"pl-full-log\">" in src and "{{ summary }}" in src
