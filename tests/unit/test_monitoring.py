"""Workspace monitoring (monitoring.py): what goes into the tables, from when, and what's left out."""
import asyncio
import time
from types import SimpleNamespace

import pytest

from app import audit, db, insights, lakefiles, monitoring as mon, pipelines as pl, services as svc
from app.services import ApiError

run = asyncio.run
ANN = SimpleNamespace(sub="a", username="ann")


@pytest.fixture
def ws(monkeypatch):
    db.init(); audit.init(); insights.init(); mon.init()
    for t in ("workspace_monitoring", "monitoring_runs"):
        db.x(f"delete from {t}")
    db.x("delete from audit where project_id='w1'"); db.x("delete from trino_queries where projects like '%,w1,%'")

    async def require(user, pid, what, doing):
        if pid != "w1":
            raise ApiError("admins only")
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w1" if c == "lh" else "w2")
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"})

    async def token(pid):
        return {"access_token": "t"}
    monkeypatch.setattr(pl, "identity_token", token)
    written = []
    monkeypatch.setattr(mon, "_write", lambda token, lh, table, recs: written.append((lh, table, [{k: v for k, v in r.items() if not k.startswith("_")} for r in recs])))
    monkeypatch.setattr(mon, "_prune", lambda token, lh: written.append((lh, "pruned", [])))
    return written


def test_switched_on_into_a_lakehouse_of_its_own(ws):
    db.x("insert into audit (at, sub, who, via, action, project_id, target, ok, detail) values (?, 'a', 'ann', 'studio', 'Created a pipeline', 'w1', 'Old', 1, '{}')", time.time() - 99)
    with pytest.raises(ApiError, match="this workspace's lakehouses"):
        run(mon.switch(ANN, "w1", "other"))
    with pytest.raises(ApiError, match="admins"):
        run(mon.switch(ANN, "w2", "lh"))
    m = run(mon.switch(ANN, "w1", "lh"))
    assert m["lakehouse"] == "lh" and m["audit_id"] > 0                         # (from now on: nothing from before)
    assert run(mon.export("w1")) == {"activity": 0, "queries": 0, "runs": 0}


def test_what_goes_in_and_what_stays_out(ws):
    run(mon.switch(ANN, "w1", "lh"))
    now = time.time() + 1
    db.x("insert into audit (at, sub, who, via, action, project_id, target, ok, detail) values (?, 'a', 'ann', 'studio', 'Created a pipeline', 'w1', 'Nightly', 1, ?)",
         now, '{"email": "x@y.z"}')
    db.x("insert into trino_queries (query_id, at, sub, source, type, state, catalog, projects, tables, sql, wall, cpu, bytes, rows, error) "
         "values ('q1', ?, 'a', 'studio', 'SELECT', 'FINISHED', 'lh', ',w1,', 'lh.dbo.orders', 'SELECT secret FROM x', 1.5, 0.5, 1000, 10, 'boom: password=x')", now)
    mon.run_finished("w1", {"name": "Nightly", "id": 4}, "r1", {"status": "SUCCESS", "startTime": 10, "endTime": 70, "tags": {"poldrix/trigger": "schedule"}})
    out = run(mon.export("w1"))
    assert out == {"activity": 1, "queries": 1, "runs": 1}
    got = {t: r for _, t, r in ws if t != "pruned"}
    a, q, r = got["activity"][0], got["queries"][0], got["runs"][0]
    assert (a["action"], a["item_type"], a["target"], a["who"]) == ("Created a pipeline", "pipeline", "Nightly", "ann") and "detail" not in a
    assert q["tables"] == "lh.dbo.orders" and q["failed"] is True and q["seconds"] == 1.5 and "sql" not in q and "error" not in q
    assert (r["pipeline"], r["status"], r["seconds"], r["trigger"]) == ("Nightly", "SUCCESS", 60, "schedule")
    ws.clear()
    assert run(mon.export("w1")) == {"activity": 0, "queries": 0, "runs": 0}          # (each row once)


def test_off_and_failures(ws, monkeypatch):
    run(mon.switch(ANN, "w1", "lh"))

    async def broken(pid):
        raise ApiError("no identity")
    monkeypatch.setattr(pl, "identity_token", broken)
    assert "no identity" in run(mon.export("w1"))["error"] and mon.get("w1")["error"]
    assert run(mon.switch(ANN, "w1", None)) is None and mon.get("w1") is None
    mon.run_finished("w1", {"name": "x", "id": 1}, "r9", {"status": "SUCCESS"})
    assert not db.q("select 1 from monitoring_runs where run_id='r9'")                  # (not monitored: not kept)


def test_late_queries_foreign_tables_and_half_failures(ws, monkeypatch):
    run(mon.switch(ANN, "w1", "lh"))
    long_ago = time.time() - 3600                                   # a query that ran an hour: it arrives now, dated when it started
    db.x("insert into trino_queries (query_id, at, sub, source, type, state, catalog, projects, tables, sql, wall, cpu, bytes, rows, error) "
         "values ('q-late', ?, 'a', 'studio', 'SELECT', 'FINISHED', 'lh', ',w1,w2,', 'lh.dbo.orders, theirs.dbo.secret', 'x', 3600, 1, 1, 1, '')", long_ago)
    db.x("insert into audit (at, sub, who, via, action, project_id, target, ok, detail) values (?, 'a', 'ann', 'studio', 'Created a pipeline', 'w1', 'P', 1, '{}')", time.time())
    calls = []

    def write(token, lh, table, recs):
        if table == "queries" and not calls:
            calls.append(1)
            raise RuntimeError("catalog away")
        ws.append((lh, table, recs))
    monkeypatch.setattr(mon, "_write", write)
    out = run(mon.export("w1"))
    assert out["activity"] == 1 and "catalog away" in out["error"]
    ws.clear()
    out = run(mon.export("w1"))                                      # next time: queries now, activity not again
    assert out == {"activity": 0, "queries": 1, "runs": 0}
    q = [r for _, t, recs in ws if t == "queries" for r in recs][0]
    assert q["query_id"] == "q-late" and q["tables"] == "lh.dbo.orders"     # (another workspace's table isn't named here)
