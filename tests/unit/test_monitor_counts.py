"""Monitor counts every run of the chosen period in the database and shows it a page at a time (a pipeline that runs every five
minutes doesn't push the others, or its own older failures, out of the numbers)."""
import json
import time

import pytest

from app import approvals, db, jobs, lakeviews, monitor as mon, pipelines as pl, runs as rq
from app.auth import User

ME = User(sid="", sub="u-me", username="me", name="Me", token="")
WSS = {"mc-a": "Sales", "mc-b": "Ops"}
DAY = 86400


def add(rid, pid, pipe, status, ago, took=10, trigger="schedule", by="", name=""):
    at = time.time() - ago
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended) values (?,?,?,?,?,?,?,?)", rid, pipe, pid, status,
         json.dumps({"poldrix/trigger": trigger, "poldrix/by": by, "poldrix/pipeline-name": name}), at, at, None if status == "STARTED" else at + took)


@pytest.fixture
def pipes():
    db.init()
    for m in (pl, rq, approvals, jobs, lakeviews, mon):
        m.init()

    def clean():
        db.x("delete from runs")
        db.x("delete from approvals where run_id like 'mc-%'")
        db.x("delete from lake_view_runs where catalog='mc_lh'")
        db.x("delete from lakehouses where catalog='mc_lh'")
        for t in ("pipelines", "jobs"):
            db.x(f"delete from {t} where project_id like 'mc-%'")
    clean()
    ids = {}
    for key, pid, name, steps in (("busy", "mc-a", "Every five minutes", [{"kind": "sql"}, {"kind": "sql"}]), ("night", "mc-a", "Nightly", [{"kind": "notebook"}]),
                                  ("other", "mc-b", "Ops load", [{"kind": "mirror"}])):
        ids[key] = db.x("insert into pipelines (project_id, name, steps, created_by, created_at) values (?,?,?,?,?)", pid, name, json.dumps(steps), "x", 1.0)
    yield ids
    clean()


def test_the_counts_cover_the_whole_period_and_the_list_is_paged(pipes):
    for i in range(420):                                    # (more than any page: the failure is the oldest)
        add(f"b{i}", "mc-a", pipes["busy"], "FAILURE" if i == 419 else "SUCCESS", 60 + i * 300)
    add("n1", "mc-a", pipes["night"], "FAILURE", 5 * DAY)
    add("old", "mc-a", pipes["night"], "FAILURE", 8 * DAY)
    got = mon.runs(ME, WSS)
    assert got["all"] == got["total"] == 421 and got["counts"] == {"failed": 2, "running": 0, "success": 419, "canceled": 0}
    assert len(got["rows"]) == mon.PAGE and got["rows"][0]["run_id"] == "b0"
    last = mon.runs(ME, WSS, page=4)
    assert [r["run_id"] for r in last["rows"]][-1] == "n1" and len(last["rows"]) == 21
    assert mon.runs(ME, WSS, page=99)["page"] == 4 and mon.runs(ME, WSS, page=-3)["page"] == 0
    failed = mon.runs(ME, WSS, status="failed")
    assert [r["run_id"] for r in failed["rows"]] == ["b419", "n1"] and failed["total"] == 2 and failed["all"] == 421
    assert mon.runs(ME, WSS, range_="30d")["counts"]["failed"] == 3 and mon.runs(ME, WSS, range_="24h")["all"] == 288


def test_filters(pipes):
    add("a", "mc-a", pipes["night"], "SUCCESS", 100, by="me", trigger="manual")
    add("b", "mc-b", pipes["other"], "STARTED", 200)
    add("c", "mc-a", 987654, "CANCELED", 300, name="Gone one")
    add("theirs", "mc-z", pipes["other"], "FAILURE", 10)
    f = lambda **kw: [r["run_id"] for r in mon.runs(ME, WSS, **kw)["rows"]]      # noqa: E731
    assert f() == ["a", "b", "c"]                            # (a workspace that isn't theirs: not there)
    assert f(ws="mc-b") == ["b"] and f(ws="mc-z") == []
    assert f(type_="notebook") == ["a"] and f(type_="mirror") == ["b"] and f(type_="pipeline") == ["c"]      # (a deleted pipeline reads as one)
    assert f(by="mine") == ["a"] and f(by="schedule") == ["b", "c"]
    assert f(q="night") == ["a"] and f(q="OPS") == ["b"] and f(q="gone") == ["c"]
    assert f(status="success,running") == ["a", "b"] and f(status="nonsense") == ["a", "b", "c"]
    gone = mon.runs(ME, WSS, q="gone")["rows"][0]
    assert gone["name"] == "Gone one" and gone["url"] is None and gone["exists"] is False


def test_refreshes_jobs_and_runs_that_wait(pipes):
    db.x("insert into lakehouses (catalog, warehouse_id, project_id, warehouse_name) values ('mc_lh', 'w', 'mc-a', 'mc_lh')")
    now = time.time()
    for who, trigger in (("ann", "manual"), ("service-account-x", "schedule"), ("ann", "job")):
        db.x("insert into lake_view_runs (catalog, started, finished, status, who, trigger, detail) values ('mc_lh', ?, ?, 'failed', ?, ?, ?)", now - 50, now - 40, who, trigger,
             json.dumps([{"name": "v1", "status": "failed", "message": "no such column"}]))
    db.x("insert into jobs (project_id, kind, title, url, status, message, who, started, finished) values ('mc-b', 'load', 'Load x', '/x', 'interrupted', 'stopped', 'me', ?, ?)", now - 20, now - 10)
    add("mc-wait", "mc-a", pipes["night"], "FAILURE", 30)
    db.x("insert into approvals (run_id, paused_run, status) values ('mc-wait', 'mc-wait', 'open')")
    got = mon.runs(ME, WSS)
    assert [(r["kind"], r["status"]) for r in got["rows"]] == [("job", "failed"), ("pipeline", "waiting"), ("lakeview", "failed")]
    assert got["counts"]["failed"] == 2 and got["all"] == 3
    assert got["rows"][0]["message"] == "stopped" and got["rows"][2]["message"] == "v1: no such column" and got["rows"][2]["explain"].startswith("lakeview/")
    per = mon.per_workspace(WSS)
    assert per["mc-a"]["failed"] == 1 and per["mc-b"]["failed"] == 1 and per["mc-a"]["last"]["status"] == "waiting"


def test_health_is_over_all_runs_of_the_month(pipes):
    for i in range(400):
        add(f"b{i}", "mc-a", pipes["busy"], "SUCCESS" if i else "FAILURE", 60 + i * 300, took=100 if i % 2 else 200)
    add("n1", "mc-a", pipes["night"], "FAILURE", 20 * DAY)      # (long before the busy one's last few hundred)
    add("n2", "mc-a", pipes["night"], "SUCCESS", 19 * DAY, took=60)
    h = {x["name"]: x for x in mon.health(WSS)}
    busy, night = h["Every five minutes"], h["Nightly"]
    assert busy["runs"] == 400 and busy["rate"] == 100 and busy["typical"] == 100 and len(busy["recent"]) == 10 and busy["last"]["status"] == "failed"
    assert busy["recent"][-1]["run_id"] == "b0" and busy["last_failure"]["run_id"] == "b0"
    assert night["rate"] == 50 and night["typical"] == 60 and [r["status"] for r in night["recent"]] == ["failed", "success"]
    assert h["Ops load"]["rate"] is None and h["Ops load"]["last"] is None
    assert mon.health(WSS)[0]["name"] == "Every five minutes" and [x["name"] for x in mon.health(WSS, "mc-b")] == ["Ops load"]


def test_what_recovered_is_told_also_where_nothing_fails_any_more(pipes):
    """still_failing reads the runs once: the failures a success followed come through with, and without, a pipeline that still fails."""
    now = time.time()
    pid = "ws-recovered"
    for i, (status, ago) in enumerate((("failed", 3000), ("failed", 2000), ("success", 1000))):
        db.x("insert into jobs(id, project_id, title, who, status, started, finished) values(?,?,?,?,?,?,?)",
             990001 + i, pid, "Copy it", "ann", status, now - ago, now - ago + 5)
    try:
        assert mon.still_failing({pid: "W"}) == {"failing": [], "recovered": {pid: 2}}
        db.x("insert into jobs(id, project_id, title, who, status, started, finished) values(?,?,?,?,?,?,?)",
             990009, pid, "Copy it", "ann", "failed", now - 100, now - 90)
        got = mon.still_failing({pid: "W"})
        assert [r["id"] for r in got["failing"]] == [990009] and got["failing"][0]["times"] == 1 and got["recovered"] == {pid: 2}
        assert mon.still_failing({"ws-none": "N"}) == {"failing": [], "recovered": {}}
    finally:
        db.x("delete from jobs where project_id=?", pid)
