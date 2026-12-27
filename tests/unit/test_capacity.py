"""Capacity."""
import time

import pytest

from app import approvals, capacity as cap, db, insights, jobs, maintenance, monitor, pipelines as pl, runs


@pytest.fixture
def c():
    db.init(); pl.init(); insights.init(); maintenance.init(); runs.init(); approvals.init(); jobs.init(); cap.init()
    for t in ("cap_samples", "cap_storage", "cap_runs", "trino_queries", "runs", "jobs"):
        db.x(f"delete from {t}")
    yield cap
    for t in ("cap_samples", "cap_storage", "cap_runs", "trino_queries", "runs", "jobs"):
        db.x(f"delete from {t}")


def test_readings_become_averages(c):
    ctr = lambda name, cpu, mem, **l: {"name": name, "state": "running", "cpu": cpu, "mem": mem, "labels": l}
    r = c.readings({"cpu": {"pct": 12}, "mem": {"used": 5}, "fs": [{"used": 9}]}, [
        ctr("x-trino-1", 50, 100, **{"com.docker.compose.service": "trino"}), ctr("poldrix-nb-ann", 1, 2), ctr("r1", 3, 4, **{"poldrix.role": "pipeline-run"}),
        ctr("r2", 3, 4, **{"poldrix.role": "pipeline-run"}), ctr("t", 9, 9, **{"poldrix.role": "test-source"}), {**ctr("poldrix-nb-bob", 1, 1), "state": "exited"}])
    assert r == {"host": (12, 5), "disk": (None, 9), "service:trino": (50, 100), "notebook:ann": (1, 2), "runs": (6, 8)}
    t = 1_000_000 * 300.0
    for cpu, mem in ((10, 100), (20, 300)):
        c.note("service:trino", cpu, mem, t)
    s, = c.series("service:trino", 1, t + 60)
    assert (s["cpu"], s["cpu_max"], s["mem"], s["mem_max"]) == (15, 20, 200, 300)
    assert c.services(1, t + 60)[0]["name"] == "trino"
    c.prune(t + 9 * 86400)
    assert c.series("service:trino", 1, t + 60) == [] and c.services(1, t + 60)


def test_a_chart_breaks_where_readings_are_missing(c):
    rows = [{"at": i * 300, "cpu": 10.0 + i} for i in range(5)] + [{"at": 100 * 300, "cpu": 50.0}]
    ch = c.chart(rows, "cpu", 100)
    assert ch["path"].count("M") == 2 and ch["max"] == 50 and ch["now"] == 50 and len(ch["points"]) == 6
    assert c.chart(rows[:1], "cpu") == {} and c.chart([], "cpu") == {}


def test_workspaces_add_up(c):
    now = time.time()
    import datetime as dt
    day = lambda n: dt.date.fromtimestamp(now - n * 86400).isoformat()
    for d, b in ((2, 100), (0, 250)):
        db.x("insert into cap_storage values (?,?,?,?,1)", day(d), "lh", "p1", b)
    db.x("insert into cap_runs values ('r', 'p1', 7, 'nightly', ?, 60, 0)", now - 100)
    ran = lambda rid, pid, status, secs: db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended) values (?,7,?,?,'{}',?,?,?)",   # noqa: E731
                                              rid, pid, status, now - 200, now - 190, now - 190 + secs)
    ran("r", "p1", "FAILURE", 60); ran("s", "p1", "CANCELED", 5); ran("t", "p2", "FAILURE", 9)
    db.x("insert into trino_queries (query_id, at, projects, cpu, bytes, sql, shape) values ('q', ?, ',p1,p2,', 2.5, 10, 's', 'h')", now - 50)
    w = {x["pid"]: x for x in c.workspaces(7, {"p1": "One"}, now)}
    assert (w["p1"]["name"], w["p1"]["bytes"], w["p1"]["before"], w["p1"]["sql"], w["p1"]["secs"], w["p1"]["failed"]) == ("One", 250, 100, 2.5, 65, 1)       # (a canceled run isn't a failed one)
    assert w["p1"]["failed"] == monitor.counted(["p1"], now - 7 * 86400)["p1"]["failed"] and w[""]["failed"] == 1
    assert w[""]["sql"] == 2.5 and w[""]["name"] == "1 deleted workspace" and c.items(7, {}, now)["pipelines"][0]["name"] == "nightly"


def test_when_the_disk_is_full_at_this_pace(c):
    day, g = 86400, 1 << 30
    full = lambda days, grew, free: c.growth([{"at": 0, "mem": 100 * g}, {"at": days * day, "mem": (100 + grew) * g}], 500 * g, free * g)["full"]     # noqa: E731
    assert full(7, 7, 10) == "10 days" and full(7, 7, 35) == "5 weeks" and full(7, 7, 120) == "4 months" and full(7, 70, 1) == "1 day"
    assert full(7, 7, 400) is None and full(7, -3, 10) is None and full(2, 7, 10) is None         # (over a year, shrinking, too few days)


def test_the_time_is_remembered_per_person():
    from app import capacity as c, db as d
    d.init()
    c.init()
    d.x("delete from cap_range")
    assert c.chosen("a") == "7d"
    first = next(iter(c.RANGES))
    assert c.chosen("a", first) == first and c.chosen("a") == first and c.chosen("b") == "7d"
    assert c.chosen("a", "nonsense") == first and c.chosen("a", "30d") == "30d" and c.chosen("a") == "30d"
    d.x("update cap_range set value='gone'")
    assert c.chosen("a") == "7d"
