"""Alerts and streams across workspaces, storage per item, a mirror's tables."""
import asyncio
import datetime as dt
import json
import time
from zoneinfo import ZoneInfo

import pytest

from app import alerts, db, lakefiles, maintenance, nbstore, objstore, overview as ov, pipelines as pl, quality, realtime as rt, schedules, storageuse as su, streamrules as sr
from app.auth import User

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run
T = ("pipelines", "alert_state", "alert_events", "stream_rules", "stream_rule_events", "quality_tables", "quality_checks", "quality_results", "storage_days", "storage_folders", "storage_tables", "copy_seen", "table_maintenance")


@pytest.fixture
def w(monkeypatch):
    db.init()
    for m in (pl, alerts, sr, quality, su, maintenance, rt):
        m.init()
    for t in T:
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='ov'")

    async def workspaces(user):
        return [{"project-id": "p", "project-name": "Sales"}, {"project-id": "q", "project-name": "Other"}]

    async def access(user, pid):
        return pid == "p", True
    monkeypatch.setattr(nbstore, "workspaces", workspaces)
    monkeypatch.setattr(nbstore, "access", access)
    yield
    for t in T:
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='ov'")


def test_alerts_of_the_workspaces_one_has_access_to(w):
    step = lambda: json.dumps([{"kind": "alert", "name": "a", "lakehouse": "lh", "sql": "select 1", "source_url": "https://x"}])      # noqa: E731
    a = db.x("insert into pipelines (project_id, name, steps, schedule) values ('p', 'Low stock', ?, '0 6 * * *')", step())
    db.x("insert into pipelines (project_id, name, steps, schedule) values ('p', 'By hand', ?, null)", step())
    db.x("insert into pipelines (project_id, name, steps, schedule) values ('q', 'Not mine', ?, null)", step())
    db.x("insert into pipelines (project_id, name, steps, schedule) values ('p', 'No alert', ?, null)", json.dumps([{"kind": "sql", "name": "s"}]))
    db.x("insert into alert_state values (?, 'a', 1, 'r')", a)
    db.x("insert into alert_events (pipeline_id, run_id, at, count, results) values (?, 'r', 100, 3, '[]')", a)
    d = sr.clean({"kind": "change", "conditions": [{"field": "t", "op": ">", "value": 1}], "webhook": "https://x.example"})
    db.x("insert into stream_rules (project_id, name, stream, definition, enabled, error) values ('p', 'Hot', 's', ?, 1, 'gone')", json.dumps(d))
    db.x("insert into stream_rules (project_id, name, stream, definition, enabled) values ('p', 'Off', 's', ?, 0)", json.dumps(d))
    t = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule) values ('p','lh','s','t','0 6 * * *')")
    c = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?, 'not_null', '[\"id\"]', '{}', 'fail')", t)
    db.x("insert into quality_results (table_id, check_id, at, ok, text) values (?, ?, 50, 0, '1 of 2 rows')", t, c)
    got = {a["name"]: a for a in run(ov.all_alerts(U))}
    assert set(got) == {"Low stock", "By hand", "Hot", "Off", "lh.s.t"}
    assert [got[n]["state"] for n in ("Low stock", "By hand", "Hot", "Off", "lh.s.t")] == ["firing", "off", "error", "off", "firing"]
    assert [a["name"] for a in run(ov.all_alerts(U))][:2] == ["Low stock", "lh.s.t"] and got["lh.s.t"]["last_text"].startswith("id has no empty") and got["Low stock"]["last"] == 100
    assert [a["name"] for a in run(ov.all_alerts(U, kind="stream", state="off"))] == ["Off"] and run(ov.all_alerts(U, ws="q")) == []


def test_streams(w, monkeypatch):
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "x"} if pid == "p" else None)

    async def topics(pid):
        return [{"short": "bikes", "partitions": 1}]
    monkeypatch.setattr(rt, "topics", topics)
    s = run(ov.streams(U))
    assert [(x["name"], x["workspace"], x["alerts"]) for x in s] == [("bikes", "Sales", [])]

    async def down(pid):
        raise OSError("no broker")
    monkeypatch.setattr(rt, "topics", down)
    assert run(ov.streams(U)) == []


def test_storage(w, monkeypatch):
    db.x("insert into lakehouses (catalog, warehouse_id, project_id, warehouse_name) values ('ov', 'w', 'p', 'ov')")
    monkeypatch.setattr(lakefiles, "lakehouse_key", lambda pid, c: f"ws/{pid}/{c}")
    pages = [{"Contents": [{"Key": "ws/p/ov/Files/a/x.csv", "Size": 100}, {"Key": "ws/p/ov/Files/top.csv", "Size": 5}, {"Key": "ws/p/ov/Files/dir/", "Size": 0}], "IsTruncated": True, "NextContinuationToken": "n"},
             {"Contents": [{"Key": "ws/p/ov/uuid/data/1.parquet", "Size": 1000}], "IsTruncated": False}]

    async def call(name, **kw):
        assert kw["Prefix"] == "ws/p/ov/"
        return pages[1] if kw.get("ContinuationToken") else pages[0]
    monkeypatch.setattr(objstore, "_call", call)
    db.x("insert into table_maintenance (catalog, schema_name, table_name, bytes, rows, at) values ('ov','s','t',600,10,1)")
    run(su.measure("p", "ov"))
    r = su.report("p")
    lh = r["lakehouses"][0]
    assert (lh["total"], lh["current"], lh["kept"], lh["now"]["files"], lh["now"]["files_n"]) == (1105, 600, 400, 105, 2) and lh["grew"] is None
    assert r["tables"][0]["bytes"] == 600 and [f["folder"] for f in r["folders"]] == ["a/", "(directly in Files)"]
    day = (dt.date.today() - dt.timedelta(days=10)).isoformat()
    db.x("insert into storage_days values ('p','ov',?,5,1,100,1,1)", day)
    db.x("insert into storage_tables values ('ov','s','t',?,100,1)", day)
    r = su.report("p")
    assert r["lakehouses"][0]["grew"] == 1000 and r["grown"][0]["grew"] == 500
    seen = []

    async def measure(pid, cat):
        seen.append(cat)
    monkeypatch.setattr(su, "measure", measure)
    run(su.daily(dt.datetime(2026, 1, 1, 4, 0, tzinfo=ZoneInfo(schedules.TZ))))
    assert seen == []
    run(su.daily(dt.datetime(2026, 1, 1, 6, 0, tzinfo=ZoneInfo(schedules.TZ))))
    assert "ov" in seen
    su.forget_lakehouse("ov")
    assert su.report("p")["lakehouses"][0]["total"] is None


def test_a_mirrors_tables(w):
    p = {"id": 7, "steps": [{"kind": "mirror", "mode": "cdc", "lakehouse": "lh", "target": "m"}]}
    pl.note_copied(7, "step_1", "cdc/lh.m", {"t:orders": json.dumps({"rows": 5, "cdc": True, "pk": ["id"], "at": 3}), "t:gone": "", "waiting": "2048", "synced": "9", "pos": "x"})
    m = pl.mirror_status(p)
    assert m["waiting"] == 2048 and m["synced"] == 9 and [t["name"] for t in m["tables"]] == ["orders"]
    assert pl.mirror_status({"id": 7, "steps": [{"kind": "sql"}]}) is None and pl.mirror_status({"id": 8, "steps": p["steps"]})["tables"] == []


def test_report_usage():
    import datetime as dt
    from app import reportusage as ru
    t = dt.date(2026, 3, 1)
    d = lambda n: (t - dt.timedelta(days=n)).isoformat()                    # noqa: E731
    row = lambda dash, sub, n, k: {"dash": dash, "sub": sub, "name": sub.title(), "day": d(n), "n": k, "last": d(n) + "T10:00:00"}   # noqa: E731
    reps = [{"dashboard_id": 1, "title": "B"}, {"dashboard_id": 2, "title": "A"}, {"dashboard_id": 3, "title": "Unused"}]
    rows = [row(1, "ann", 0, 2), row(1, "bob", 29, 1), row(1, "ann", 30, 4), row(1, "ann", 60, 9), row(2, "ann", 1, 5), row(99, "eve", 0, 7)]
    out = ru.shape(rows, reps, True, t)
    assert [r["title"] for r in out] == ["A", "B", "Unused"]
    b = out[1]
    assert b["d30"] == 3 and b["before"] == 4 and b["opens"] == 16 and b["people30"] == 2 and b["days"][0] == 1 and b["days"][-1] == 2 and len(b["days"]) == 30
    assert b["who"][0] == {"name": "Ann", "n": 15, "last": d(0) + "T10:00:00"} and out[2]["last"] == "" and out[2]["opens"] == 0
    assert all(r["who"] is None for r in ru.shape(rows, reps, False, t)) and "Ann" not in str(ru.shape(rows, reps, False, t))


def test_events_per_slot():
    ends = {0: (10, 100), 1: (0, 50)}
    # offsets at three moments: before anything kept, in the middle, after the last in partition 1
    assert rt.slots([{0: 10, 1: 0}, {0: 60, 1: 20}, {0: 90, 1: -1}], ends) == [70, 60, 10]
    assert rt.slots([{0: -1, 1: -1}], ends) == [0] and rt.slots([{}, {0: 5, 1: 0}], ends) == [0, 140]


def test_what_needs_a_person_is_counted_at_most_once_a_minute(w, monkeypatch):
    from app import datagov, monitor, services as svc
    asked = []

    async def alerts_of(user, state=""):
        asked.append(state)
        return [{"kind": "quality"}, {"kind": "quality"}]

    async def mine(user):
        return [{"project-id": "p", "project-name": "Sales"}]

    def runs_of(wss, *a, **k):
        assert wss == {"p": "Sales"}                             # (only workspaces they're in)
        return {"failing": [{"kind": "pipeline", "name": "pl_x", "pid": "p", "pipeline_id": 3, "times": 1, "since": time.time() - 7200}], "recovered": {"p": 1}}
    monkeypatch.setattr(ov, "all_alerts", alerts_of)
    monkeypatch.setattr(svc, "my_workspaces", mine)
    monkeypatch.setattr(monitor, "still_failing", runs_of)
    monkeypatch.setattr(datagov, "todo_count", lambda user: 0)
    monkeypatch.setattr(ov, "_needs", {})
    assert ov.needs_known(U) is None
    got = run(ov.needs(U))
    assert [(x["n"], x["what"], x["about"]) for x in got] == [(2, "alerts firing", "Tables behind or failing their checks"), (1, "pipeline still failing", "1 other failure in 7 days, fine since")]
    assert run(ov.needs(U)) == got == ov.needs_known(U) and asked == ["firing"]


def test_the_newest_runs_of_each_pipeline(w):
    from app import monitor, runs
    runs.init()
    db.x("delete from runs")
    for i, pid in ((71, "p"), (72, "q")):
        db.x("insert into pipelines (id, project_id, name, steps, schedule) values (?,?,?,'[]','')", i, pid, f"pl{i}")
    for k, (pipe, st) in enumerate([(71, "SUCCESS"), (71, "FAILURE"), (71, "FAILURE"), (72, "SUCCESS")]):
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started) values (?,?,?,?,'{}',?,?)", f"r{k}", pipe, "p" if pipe == 71 else "q", st, k, k)
    got = monitor.latest(["p"], per=2)
    assert list(got) == [71] and [r["run_id"] for r in got[71]] == ["r2", "r1"] and got[71][0]["status"] == "failed"
    rows = monitor.recent({"p": "Sales"})
    assert [(r["name"], len(r["results"])) for r in rows if r["kind"] == "pipeline"] == [("pl71", 3)]


def test_the_platforms_card_has_the_lines_of_the_status_page(monkeypatch):
    from app import needs, status
    from types import SimpleNamespace as N

    async def live():
        return {}

    async def box(user, live):
        return {"shown": [needs.item("a", "warn", "Disk nearly full"), needs.item("b", "bad", "Maintenance of sales failed last night"), needs.item("c", "warn", "1 run failed"), needs.item("d", "warn", "More")]}
    monkeypatch.setattr(status, "live", live)
    monkeypatch.setattr(needs, "box", box)
    got = run(ov._platform(N(kind="admin", sub="a")))
    assert (got["n"], got["level"]) == (4, "bad") and [x["text"] for x in got["lines"]] == ["Disk nearly full", "Maintenance of sales failed last night", "1 run failed", "and 1 more"]
    assert run(ov._platform(N(kind="creator", sub="b"))) is None


def test_a_card_says_what_an_app_is_for(w, monkeypatch):
    from app import apps, dataroles
    apps.init()

    async def role_of(user, pid):
        return "viewer"
    monkeypatch.setattr(dataroles, "role_of", role_of)
    db.x("insert into apps (project_id, name, code, description) values ('p', 'Sales Performance', 'x', 'For the sales director')")
    db.x("insert into reports values ('p', 77, 'Sales Performance', 'u', 1)")
    try:
        got = {x["type"]: x["about"] for x in run(ov.to_open(U, {"p": "Sales"}))}
        assert got == {"app": "For the sales director", "report": ""}
    finally:
        db.x("delete from apps where project_id='p'")
        db.x("delete from reports where dashboard_id=77")
