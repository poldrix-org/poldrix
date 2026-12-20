"""The live tests' traces stay out of the platform-wide pages."""
import time

from app import audit, capacity, db, insights, pipelines as pl, testtraces as tt


def test_left_out_platform_wide_only():
    db.init()
    for m in (pl, audit, insights, capacity, tt):
        m.init()
    for t in ("audit", "trino_queries", "cap_runs", "cap_storage", "test_people", "test_workspaces", "workspace_owners", "sessions"):
        db.x(f"delete from {t}")
    tt.person("s-test", "poldrix-tester")
    tt.person("s-ann", "ann")
    tt.workspace("pt", "s-test")
    tt.workspace("pa", "s-ann")
    assert tt.workspaces() == {"pt"}
    audit.record("poldrix-tester", "s-test", "studio", "Created a query", "pt")
    audit.record("ann", "s-ann", "studio", "Created a query", "pa")
    assert [e["who"] for e in audit.entries(tests=False)] == ["ann"] and len(audit.entries()) == 2 and len(audit.entries("pt")) == 1
    now = time.time()
    for i, (sub, p) in enumerate((("s-test", "pa"), ("identity-of-pt", "pt"), ("s-ann", "pa"))):
        db.x("insert into trino_queries (query_id, at, sub, projects, sql, shape, wall, cpu, bytes, error) values (?,?,?,?,?,?,1,1,1,'')", str(i), now, sub, f",{p},", "s", str(i))
    assert insights.totals(None, 7, tests=False)["n"] == 1 and insights.totals(None, 7)["n"] == 3 and insights.totals("pt", 7)["n"] == 1
    for pid in ("pt", "pa"):
        db.x("insert into cap_runs values (?,?,1,'p',?,5,1)", pid, pid, now)
    names = {"pa": "A", "pt": "T"}
    assert [w["pid"] for w in capacity.workspaces(7, names, tests=False)] == ["pa"] and len(capacity.workspaces(7, names)) == 2
    assert [p["project_id"] for p in capacity.items(7, names, tests=False)["pipelines"]] == ["pa"]
    db.x("delete from test_people"); db.x("delete from test_workspaces")
    tt.learn()                                                    # from the audit log
    assert tt.workspaces() == {"pt"}
    for t in ("audit", "trino_queries", "cap_runs", "test_people", "test_workspaces"):
        db.x(f"delete from {t}")
