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

    # Empty table
    empty = quality.evaluate_drift(c, [], None)
    assert empty["ok"] is True and empty["pct"] is None

    # High-cardinality protection
    with pytest.raises(ApiError, match="more than 5 distinct values"):
        quality.evaluate_drift(c, [(f"id-{i}", 1) for i in range(6)], None)

    # First run: records baseline
    base = quality.evaluate_drift(c, [("Closed Won", 40), ("Negotiation", 35), ("Lost", 25)], None)
    assert base["ok"] is True and base["pct"] == 100.0 and "3 distinct values recorded as baseline" in base["text"]
    assert base["extra"]["shares"] == {"Closed Won": 40.0, "Negotiation": 35.0, "Lost": 25.0}

    # Second run: CRM silently renamed 'Closed Won' -> 'Closed Won (Upsell)' (drops Closed Won from 40% -> 10%!)
    drifted = quality.evaluate_drift(
        c,
        [("Closed Won (Upsell)", 30), ("Negotiation", 35), ("Lost", 25), ("Closed Won", 10)],
        base["extra"],
    )
    assert drifted["ok"] is False
    assert drifted["extra"]["unseen"] == ["Closed Won (Upsell)"]
    assert drifted["extra"]["dropped"][0]["value"] == "Closed Won"
    assert drifted["pct"] == 70.0
    assert "1 unseen value ('Closed Won (Upsell)') in 30 rows" in drifted["text"]
    assert "segment dropped: 'Closed Won' (40% → 10%)" in drifted["text"]

    # Clean run with no drift
    steady = quality.evaluate_drift(c, [("Closed Won", 38), ("Negotiation", 37), ("Lost", 25)], base["extra"])
    assert steady["ok"] is True and "no drift" in steady["text"]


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

    # Pre-meeting confidence badge flips to BROKEN with drift alert + freshness_ok=False
    conf_bad = qs.confidence_summary(pid, ["lh.gold.deals", "lh.gold.events"])
    assert conf_bad["status"] == "broken" and conf_bad["freshness_ok"] is False
    assert len(conf_bad["drift_alerts"]) == 1 and conf_bad["drift_alerts"][0]["table"] == "lh.gold.deals"
    assert conf_bad["open_incidents"] == 2

    # Morning Confidence Digest partitions business_drift vs infra_health
    dig = qi.morning_digest(pid)
    assert dig["overall_status"] == "broken" and dig["open_count"] == 2
    assert len(dig["business_drift"]) == 1 and dig["business_drift"][0]["table"] == "lh.gold.deals"
    assert len(dig["infra_health"]) == 1 and dig["infra_health"][0]["table"] == "lh.gold.events"

    # Platform-wide morning digest works too
    dig_all = qi.morning_digest(None)
    assert dig_all["overall_status"] == "broken" and dig_all["open_count"] == 2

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
