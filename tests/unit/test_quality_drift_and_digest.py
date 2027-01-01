"""CORE-04 unit tests: Categorical/Picklist Drift Monitors, Persona-Routed Incidents,
Pre-Meeting Freshness/Reconciliation Confidence Badge, and Morning Confidence Digest."""
import asyncio
import datetime as dt
import json

import pytest

from app import datagov, db, mailer, marks, people, quality, qualityincidents as qi, qualityrules as qr, qualityscores as qs, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="s1", sub="u-de", username="de", name="Data Eng", token="")
run = asyncio.run


@pytest.fixture
def qenv(monkeypatch):
    db.init()
    marks.init()
    quality.init()
    for tbl in ("quality_results", "quality_incident_checks", "quality_incidents", "quality_incident_digest", "quality_checks", "quality_tables"):
        db.x(f"delete from {tbl}")
    monkeypatch.setattr(quality.lakefiles, "project_of", lambda c: "w" if c == "lh" else "other")
    async def _acc(user, pid):
        return True, True
    monkeypatch.setattr(quality.nbstore, "access", _acc)
    monkeypatch.setattr(quality, "_reader", lambda pid, user: asyncio.sleep(0, result=U))
    return "w"


def test_drift_rule_clean_describe_sql_and_validation():
    c_learned = qr.clean({"kind": "drift", "column": "stage"})
    assert c_learned["kind"] == "drift" and c_learned["dimension"] == "consistency"
    assert c_learned["params"] == {"max_drop_pct": 50.0, "max_values": 200}
    assert "learned baseline" in qr.describe(c_learned)
    assert "GROUP BY 1 ORDER BY 2 DESC LIMIT 201" in qr.measure(c_learned, '"lh"."gold"."deals"')
    assert qr.failures(c_learned, '"lh"."gold"."deals"', {"stage": "varchar"}) == ""

    c_exp = qr.clean({
        "kind": "drift", "column": "stage",
        "expected": ["Prospect", "Negotiation", "Closed Won", "Closed Lost"],
        "max_drop_pct": 40, "max_values": 50, "where": "is_active = true",
    })
    assert "baseline: Prospect, Negotiation, Closed Won, Closed Lost" in qr.describe(c_exp)
    fail_sql = qr.failures(c_exp, '"lh"."gold"."deals"', {"stage": "varchar"}, limit=25)
    assert "NOT IN ('Prospect', 'Negotiation', 'Closed Won', 'Closed Lost')" in fail_sql and "LIMIT 25" in fail_sql
    assert "can't be compared" in qr.problem(c_exp, {"stage": "array(varchar)"})
    assert qr.problem(c_exp, {"stage": "varchar"}) == ""

    with pytest.raises(ApiError):
        qr.clean({"kind": "drift", "columns": ["a", "b"]})
    with pytest.raises(ApiError):
        qr.clean({"kind": "drift", "column": "stage", "expected": [f"v{i}" for i in range(501)]})


def test_evaluate_drift_baseline_unseen_segment_drop_and_cardinality():
    c = qr.clean({"kind": "drift", "column": "stage", "max_drop_pct": 50, "max_values": 5})
    with pytest.raises(ApiError, match="more than 5 distinct values"):
        quality.evaluate_drift(c, [(f"id-{i}", 1) for i in range(6)], None)

    base = quality.evaluate_drift(c, [("Closed Won", 40), ("Negotiation", 35), ("Lost", 25)], None)
    assert base["ok"] is True and "3 distinct values recorded as baseline" in base["text"]

    drifted = quality.evaluate_drift(c, [("Closed Won (Upsell)", 30), ("Closed Won", 10), ("Negotiation", 35), ("Lost", 25)], base["extra"])
    assert drifted["ok"] is False and drifted["pct"] == 70.0
    assert drifted["text"] == "1 unseen value in 30 rows; 1 value with a much smaller share than before"
    # which ones: only in the sample, for the workspace's writers
    assert drifted["sample"]["rows"] == [["Closed Won (Upsell)", "not seen before", "30", "", "30"], ["Closed Won", "dropped", "10", "40", "10"]]

    steady = quality.evaluate_drift(c, [("Closed Won", 38), ("Negotiation", 37), ("Lost", 25)], base["extra"])
    assert steady["ok"] is True and "no drift" in steady["text"]


def test_what_a_picklist_check_knows_survives_empty_failing_and_partial_runs():
    c = qr.clean({"kind": "drift", "column": "stage", "max_drop_pct": 100})
    first = quality.evaluate_drift(c, [], None)
    assert first["ok"] is True and first["text"] == "no non-null values"
    base = quality.evaluate_drift(c, [("a", 90), ("b", 9), ("rare", 1)], first["extra"])      # (an empty first run isn't a baseline)
    assert base["ok"] is True and "recorded as baseline" in base["text"]
    empty = quality.evaluate_drift(c, [], base["extra"])
    assert quality.evaluate_drift(c, [("a", 90), ("b", 10)], empty["extra"])["ok"] is True
    partial = quality.evaluate_drift(c, [("a", 90), ("b", 10)], base["extra"])
    assert quality.evaluate_drift(c, [("a", 90), ("b", 9), ("rare", 1)], partial["extra"])["ok"] is True      # (seen before)
    bad = quality.evaluate_drift(c, [("a", 90), ("new", 10)], base["extra"])
    assert bad["ok"] is False and quality.evaluate_drift(c, [("a", 90), ("new", 10)], bad["extra"])["ok"] is False


def test_drift_run_persona_routing_confidence_badge_and_morning_digest(qenv, monkeypatch):
    pid = qenv
    # Configure table metadata with DISTINCT Steward (Nadia) and Owner (Sam)
    monkeypatch.setattr(datagov, "info", lambda p, ref: {
        "owner_sub": "sub-owner", "owner_name": "Sam (Owner)",
        "steward_sub": "sub-steward", "steward_name": "Nadia (Steward)",
    })
    monkeypatch.setattr(qi, "_mail_soon", lambda ev, iid: None)

    async def fake_describe(user, cat, sch, tbl):
        return [{"name": "stage", "type": "varchar"}, {"name": "updated_at", "type": "timestamp"}]
    monkeypatch.setattr(svc, "describe", fake_describe)

    # 1. Save a drift check on lh.gold.deals and a fresh check on lh.gold.events
    run(quality.save(U, pid, "lh", "gold", "deals", [{"kind": "drift", "column": "stage", "severity": "fail"}]))
    run(quality.save(U, pid, "lh", "gold", "events", [{"kind": "fresh", "column": "updated_at", "hours": 2, "severity": "fail"}]))

    deals_t = quality.find(pid, "lh", "gold", "deals")
    events_t = quality.find(pid, "lh", "gold", "events")

    # Run 1 on deals: healthy baseline; Run 1 on events: fresh (30 min old)
    stage_rows = [[("Closed Won", 50), ("Negotiation", 50)]]
    fresh_ts = [1e12]

    import time
    fresh_ts[0] = time.time() - 1800

    async def fake_sql(user, sql, catalog=None, limit=None, **kw):
        if "GROUP BY 1" in sql:
            return ["stage", "n"], stage_rows[0]
        if "max(" in sql.lower() or "to_unixtime" in sql.lower():
            return ["ts"], [(fresh_ts[0],)]
        return ["x"], [(1,)]

    monkeypatch.setattr(svc, "run_sql", fake_sql)
    run(quality.run(pid, deals_t["id"], U))
    run(quality.run(pid, events_t["id"], U))

    # Pre-meeting confidence badge: READY!
    conf_ok = qs.confidence_summary(pid, ["lh.gold.deals", "lh.gold.events"])
    assert conf_ok["status"] == "ready" and conf_ok["label"] == "Ready for meeting"
    assert conf_ok["freshness_ok"] is True and conf_ok["drift_alerts"] == [] and conf_ok["open_incidents"] == 0
    assert qs.confidence_summary(pid, ["lh.gold.untracked"])["status"] == "unmonitored"

    # Run 2: CRM picklist drifts on deals (business failure -> Steward!) AND events goes stale (infra failure -> Owner!)
    stage_rows[0] = [("Closed Won (Upsell)", 40), ("Closed Won", 10), ("Negotiation", 50)]
    fresh_ts[0] = time.time() - 10 * 3600
    run(quality.run(pid, deals_t["id"], U))
    run(quality.run(pid, events_t["id"], U))

    incs = qi.for_workspace(pid)
    by_table = {i["table_name"]: i for i in incs}
    # Business-meaning drift routed directly to Steward (Nadia)
    assert by_table["deals"]["owner_sub"] == "sub-steward"
    # Infra freshness breach routed directly to Owner (Sam)
    assert by_table["events"]["owner_sub"] == "sub-owner"

    # No value of the column in what every member reads
    shown = json.dumps([incs, qs.confidence_summary(pid), quality.find(pid, "lh", "gold", "deals")])
    assert "Upsell" not in shown and "1 unseen value in 40 rows" in shown

    # Pre-meeting confidence badge flips to BROKEN with drift alert + freshness_ok=False
    conf_bad = qs.confidence_summary(pid, ["lh.gold.deals", "lh.gold.events"])
    assert conf_bad["status"] == "broken" and conf_bad["freshness_ok"] is False
    assert len(conf_bad["drift_alerts"]) == 1 and conf_bad["drift_alerts"][0]["table"] == "lh.gold.deals"
    assert conf_bad["open_incidents"] == 2

    # Morning Confidence Digest partitions business_drift vs infra_health
    dig = qi.morning_digest([pid])
    assert dig["overall_status"] == "broken" and dig["open_count"] == 2
    assert len(dig["business_drift"]) == 1 and dig["business_drift"][0]["table"] == "lh.gold.deals"
    assert len(dig["infra_health"]) == 1 and dig["infra_health"][0]["table"] == "lh.gold.events"

    # Only the workspaces asked for: none of this one's in another's
    other = qi.morning_digest(["another-workspace"])
    assert other["open_count"] == 0 and other["business_drift"] == [] and other["overall_status"] == "unmonitored"
    assert qi.morning_digest(["another-workspace", pid])["open_count"] == 2

    # Morning email digest formats persona-grouped sections cleanly
    sent = []
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    async def fake_send(p, to, subj, body):
        sent.append((to, subj, body))
    monkeypatch.setattr(mailer, "send", fake_send)
    async def fake_people():
        return [
            {"sub": "sub-steward", "email": "nadia@corp.test"},
            {"sub": "sub-owner", "email": "sam@corp.test"},
        ]
    monkeypatch.setattr(people, "people", fake_people)
    run(qi.digest(dt.datetime(2026, 12, 26, 8, 30)))
    assert len(sent) == 2
    by_email = {to[0]: body for to, _, body in sent}
    assert "Business-meaning & picklist drift" in by_email["nadia@corp.test"]
    assert "Freshness & pipeline health" in by_email["sam@corp.test"]

    # MCP morning_confidence_digest tool returns the workspace digest
    from app import mcp_server as ms
    async def fake_ws(name):
        return {"project-id": pid, "project-name": name}
    monkeypatch.setattr(ms, "_ws", fake_ws)
    mcp_res = run(ms.morning_confidence_digest("Sales"))
    assert mcp_res["overall_status"] == "broken" and len(mcp_res["business_drift"]) == 1

    # with no workspace named: the person's own only, not every one they can reach
    mine = [[]]
    async def fake_mine(user):
        return [{"project-id": x} for x in mine[0]]
    monkeypatch.setattr(ms, "me", lambda: U)
    monkeypatch.setattr(svc, "my_workspaces", fake_mine)
    assert run(ms.morning_confidence_digest())["open_count"] == 0
    mine[0] = [pid]
    assert run(ms.morning_confidence_digest())["open_count"] == 2


def test_the_badge_says_ready_only_when_every_table_was_checked(qenv):
    pid = qenv
    def table(p, name, ok):
        tid = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values (?,?,?,?)", p, "lh", "gold", name)
        cid = db.x("insert into quality_checks (table_id, kind, columns, params, severity, dimension, weight) values (?,?,?,?,?,?,?)", tid, "not_null", '["id"]', "{}", "fail", "completeness", 2)
        if ok is not None:
            db.x("insert into quality_results (table_id, check_id, run, at, ok, text, pct) values (?,?,?,?,?,?,?)", tid, cid, "r", 1.0, ok, "", 100.0 if ok else 50.0)
    table(pid, "a", 1)
    table("their-workspace", "b", 1)                       # (a report shared from elsewhere reads that workspace's tables)
    table(pid, "new", None)
    names = lambda *n: [f"lh.gold.{x}" for x in n]         # noqa: E731
    assert qs.confidence_summary(pid, names("a", "b"))["status"] == "ready"
    one = qs.confidence_summary(pid, names("a", *(f"x{i}" for i in range(9))))
    assert one["status"] == "caution" and one["label"] == "1 of 10 tables checked"
    assert qs.confidence_summary(pid, names("a", "new"))["label"] == "1 of 2 tables checked"
    assert qs.confidence_summary(pid, names("x"))["status"] == "unmonitored"


@pytest.mark.parametrize("expected", [None, ["Won", "Lost"]])
def test_accepting_values_makes_them_expected(qenv, monkeypatch, expected):
    pid, rows = qenv, [[("Won", 50), ("Lost", 50)]]
    async def describe(user, *names):
        return [{"name": "stage", "type": "varchar"}]
    async def sql(user, q, catalog=None, limit=None, **kw):
        return (["stage", "n"], rows[0]) if "GROUP BY 1" in q else (["x"], [])
    monkeypatch.setattr(svc, "describe", describe)
    monkeypatch.setattr(svc, "run_sql", sql)
    run(quality.save(U, pid, "lh", "gold", "deals", [{"kind": "drift", "column": "stage", **({"expected": expected} if expected else {})}]))
    t = quality.find(pid, "lh", "gold", "deals")
    cid = t["checks"][0]["id"]
    assert run(quality.run(pid, t["id"], U))["state"] == "ok"
    rows[0] = [("Won", 50), ("Lost", 40), ("Paused", 10)]
    assert run(quality.run(pid, t["id"], U))["state"] == "failing"
    seen = run(quality.failing_rows(U, pid, cid))
    assert seen["rows"][0][0] == "Paused" and seen["as_of"] == "run"
    async def viewer(user, p):
        return True, False
    with monkeypatch.context() as m:
        m.setattr(quality.nbstore, "access", viewer)
        with pytest.raises(Exception, match="viewer"):
            run(quality.accept_values(U, pid, cid))
        assert "Paused" not in json.dumps(run(quality.failing_rows(U, pid, cid)))
    assert run(quality.accept_values(U, pid, cid))["state"] == "ok"
    now = quality.find(pid, "lh", "gold", "deals")["checks"]
    assert "Paused" not in json.dumps([quality.portable(c) for c in now]) and "Paused" not in quality.describe(now[0])     # (what everyone reads)
    assert run(quality.run(pid, t["id"], U))["state"] == "ok"
