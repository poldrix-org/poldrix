"""A check that can't run (its schema was renamed) says nothing of the data: a state of its own, why in words, left out of the
"checks pass" count, and repaired in place; and the alerts page's plain lines, who is on it and since when."""
import json
import time

import pytest

from app import alerts, db, overview as ov, qualityincidents as qi, qualityrules as qr, quality as q, realtime as rt, streamrules as sr
from app.services import ApiError, Forbidden

from test_quality import w, U, save, run  # noqa: F401

GONE = "line 1:15: Schema 'raw' does not exist"


def result(t, c, ok, text="x", at=None, **k):
    k = {"broken": 0, **k}
    db.x(f"insert into quality_results (table_id, check_id, run, at, ok, text, {', '.join(k)}) values (?,?,'r',?,?,?,{','.join('?' * len(k))})", t, c, at or time.time(), ok, text, *k.values())


def table(pid="p", name="orders", schedule="", checked=None):
    return db.x("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule, checked) values (?,'lh','s',?,?,?)", pid, name, schedule, checked)


def add(t, kind="not_null", columns=("id",), params=None, severity="fail", name=None):
    return db.x("insert into quality_checks (table_id, kind, columns, params, severity, name) values (?,?,?,?,?,?)", t, kind, json.dumps(list(columns)), json.dumps(params or {}), severity, name)


def test_a_check_that_cannot_run_is_left_out_of_the_count(w):
    t = table()
    ok, bad = add(t), add(t, "sql", (), {"sql": "SELECT * FROM lh.raw.orders WHERE qty < 0"})
    result(t, ok, 1, pct=100.0)
    result(t, bad, 0, GONE, broken=1)
    got = q.list_for("p")[0]
    assert got["state"] == "broken" and (got["score"]["passing"], got["score"]["checks"], got["score"]["broken"]) == (1, 2, 1)
    c = got["checks"][1]
    assert c["title"] == "a query on raw.orders finds no rows" and "SELECT" in c["text"]
    assert c["broken"] == "the schema raw doesn't exist any more"
    result(t, ok, 0, pct=50.0)
    assert q.list_for("p")[0]["state"] == "failing"                       # (data that breaks a serious check comes first)


def test_why_in_words():
    assert qr.why_broken("line 1:8: Column 'qty' cannot be resolved") == "the column qty doesn't exist any more"
    assert qr.why_broken("line 1:15: Table 'lh.s.gone' does not exist") == "the table lh.s.gone doesn't exist any more"
    assert qr.why_broken("") == "it gave no reason"


def test_findings_are_plain_sentences():
    at = 1_000_000.0
    fresh = {"kind": "fresh", "columns": ["day"], "params": {"hours": 72}}
    assert qr.finding(fresh, {"at": at, "value": at - 11.1 * 86400, "text": ""}) == "Newest day is 11.1 days old; at most 3 days"
    assert qr.finding({**fresh, "columns": []}, {"at": at, "value": at - 5 * 86400, "text": ""}) == "Nothing new for 5.0 days; it should change every 3 days"
    rng = {"kind": "range", "columns": ["margin"], "params": {"min": "0", "max": "1"}}
    assert qr.finding(rng, {"at": at, "in_scope": 1000, "passed": 990, "text": ""}) == "margin is out of range on 10 of 1,000 rows"


def test_repair_changes_only_what_the_check_reads_and_keeps_its_history(w, monkeypatch):
    seen = []

    async def checked(user, pid, sql):
        seen.append(sql)
    monkeypatch.setattr(q, "_checked", checked)
    t = save([{"kind": "sql", "sql": "SELECT * FROM lh.raw.orders WHERE amount < 0"}, {"kind": "not_null", "columns": ["id"]}])
    cid = t["checks"][0]["id"]
    result(t["id"], cid, 0, GONE, broken=1)
    with pytest.raises(ApiError, match="Nothing changed"):
        run(q.repair(U, "p", cid, {"sql": "SELECT * FROM lh.raw.orders WHERE amount < 0"}))
    with pytest.raises(ApiError, match="isn't there"):
        run(q.repair(U, "another", cid, {"sql": "SELECT 1"}))
    run(q.repair(U, "p", cid, {"sql": "SELECT * FROM lh.bronze.orders WHERE amount < 0", "severity": "warn"}))
    assert "lh.bronze.orders" in seen[-1]                                  # (run before it's saved)
    c = q.with_results(t["id"])[0]
    assert "lh.bronze.orders" in c["params"]["sql"] and c["severity"] == "fail" and len(c["history"]) == 1
    db.x("update quality_checks set template_id=4 where id=?", cid)
    with pytest.raises(ApiError, match="template"):
        run(q.repair(U, "p", cid, {"sql": "SELECT 1"}))
    w["write"] = False
    with pytest.raises(Forbidden):
        run(q.repair(U, "p", cid, {"sql": "SELECT 1"}))


def test_older_results_that_could_not_run_are_recognised_once(w):
    t = table()
    a, b = add(t), add(t, columns=("name",))
    with db.conn() as c:
        c.execute("alter table quality_results drop column broken")
        c.execute("insert into quality_results (table_id, check_id, at, ok, text) values (?,?,?,0,?)", (t, a, time.time(), GONE))
        c.execute("insert into quality_results (table_id, check_id, at, ok, text, pct, in_scope) values (?,?,?,0,'3 rows',90,30)", (t, b, time.time()))
    q.init()
    assert [bool(x["broken"]) for x in db.q("select broken from quality_results order by id")] == [True, False]


@pytest.fixture
def al(w):
    for m in (alerts, sr, qi, rt):
        m.init()
    for t in ("pipelines", "alert_state", "alert_events", "stream_rules", "quality_incidents", "quality_incident_checks"):
        db.x(f"delete from {t}")


WS = {"pid": "p", "name": "Sales", "write": True}


def _alert(name, settings, firing=1):
    p = db.x("insert into pipelines (project_id, name, steps, schedule, settings) values ('p',?,?,?,?)", name,
             json.dumps([{"kind": "alert", "name": "a", "lakehouse": "lh", "sql": "select secret_col from s.t"}]), "0 6 * * *", json.dumps(settings))
    db.x("insert into alert_state values (?,'a',?,'r')", p, firing)
    db.x("insert into alert_events (pipeline_id, run_id, at, count, results) values (?,'r',100,1,'[]')", p)


def test_an_alert_whose_schedule_is_off_does_not_fire(al):
    _alert("On", {})
    _alert("Switched off", {"schedules": [{"cron": "0 6 * * *", "on": False}]})
    got = {a["name"]: a for a in ov.alerts_of(WS)}
    assert (got["On"]["state"], got["On"]["lines"], got["On"]["since"], got["On"]["with"]) == ("firing", ["1 row found"], 100, "nobody yet")
    off = got["Switched off"]
    assert (off["state"], off["off"], off["found"], off["lines"], off["with"]) == ("off", "schedule off", "1 row found", [], None)
    assert "secret_col" not in off["under"] + "".join(off["lines"])


def test_a_tables_alert_says_what_is_wrong_since_when_and_who_is_on_it(al):
    now = time.time()
    t = table(checked=now)
    gone = [add(t, "sql", (), {"sql": f"SELECT * FROM lh.raw.x WHERE a < {i}"}) for i in range(2)]
    for c in gone:
        result(t, c, 0, GONE, broken=1)
    a = ov.alerts_of(WS)[0]
    assert a["state"] == "error" and a["lines"] == ["2 checks can't run: the schema raw doesn't exist any more"] and a["with"] == "nobody yet"
    r = add(t, "range", ("amount",), {"min": "0"})
    result(t, r, 1, at=now - 300, pct=100.0)
    result(t, r, 0, at=now - 200, pct=99.0, in_scope=100, passed=99)
    result(t, r, 0, at=now - 100, pct=99.0, in_scope=100, passed=99)
    i = db.x("insert into quality_incidents (project_id, table_id, catalog, schema_name, table_name, state, opened_at, updated_at, owner_name) values ('p',?,'lh','s','orders','open',?,?,'Kim')", t, now - 200, now)
    a = ov.alerts_of(WS)[0]
    assert a["state"] == "firing" and a["lines"][0] == "amount is out of range on 1 of 100 rows"
    assert (a["with"], a["incident"]["id"], a["since"]) == ("Kim", i, now - 200)


def test_an_incident_of_a_workspace_one_is_not_in_is_not_named(al):
    now = time.time()
    t, up = table(checked=now), table("elsewhere", "source", checked=now)
    c = add(t)
    result(t, c, 0, pct=1.0)
    i = db.x("insert into quality_incidents (project_id, table_id, catalog, schema_name, table_name, state, opened_at, updated_at, owner_name) values ('elsewhere',?,'lh','s','source','open',?,?,'Kim')", up, now, now)
    db.x("insert into quality_incident_checks (incident_id, check_id, table_id, role, failing) values (?,?,?,'affected',1)", i, c, t)
    a = ov.alerts_of(WS)[0]
    assert a["incident"] is None and "Kim" not in a["with"]
    assert ov.alerts_of(WS, {"p", "elsewhere"})[0]["incident"]["id"] == i


def test_checks_nobody_ran_lately_do_not_count_as_firing(al):
    t = table(checked=time.time() - 30 * 86400)
    result(t, add(t), 0, pct=1.0, at=time.time() - 30 * 86400)
    a = ov.alerts_of(WS)[0]
    assert (a["state"], a["off"], a["found"], a["lines"]) == ("off", "not checked lately", "1 check failed", [])
