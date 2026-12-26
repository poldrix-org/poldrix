"""CORE-09 unit tests: Automated PII Discovery on Newly Landed Columns & Semi-Structured JSON Payloads."""
import asyncio
import json

import pytest

from app import audit, db, privatedata as pd, services as svc, tablesecurity
from app.auth import User

U = User(sid="s1", sub="u-stew", username="nadia", name="Nadia (Steward)", token="")
run = asyncio.run


@pytest.fixture
def pii_env():
    db.init()
    audit.init()
    pd.init()
    for t in ("private_scans", "private_columns", "private_schema_seen", "audit"):
        db.x(f"delete from {t}")
    return "w-hr"


def test_ssn_validator_and_json_payload_pii_scanner():
    assert pd.ssn("123-45-6789") is True
    for bad in ("000-45-6789", "666-45-6789", "900-45-6789", "123-00-6789", "123-45-0000", "123456789"):
        assert pd.ssn(bad) is False

    payloads = [
        json.dumps({"event": "signup", "customer": {"email": "alice@corp.test", "ssn": "123-45-6789"}, "tags": ["vip"]}),
        json.dumps({"event": "signup", "customer": {"email": "bob@corp.test", "ssn": "234-56-7890"}, "tags": ["std"]}),
        json.dumps({"event": "signup", "customer": {"email": "carol@corp.test", "ssn": "345-67-8901"}, "tags": ["vip"]}),
    ]
    kind, share, hits = pd.looks_like_json(payloads)
    assert kind == "ssn" and share == 1.0
    assert {h["path"] for h in hits} == {"customer.ssn", "customer.email"}

    # Non-JSON strings return empty
    assert pd.looks_like_json(["plain text", "123", "{bad-json"]) == ("", 0.0, [])


def test_scan_new_columns_detects_drifted_json_pii_and_auto_masks(pii_env, monkeypatch):
    pid = pii_env
    # Initial table: id + amount (no PII)
    cols_state = [[{"name": "id", "type": "bigint"}, {"name": "amount", "type": "bigint"}]]
    rows_state = [[(1, 10), (2, 20), (3, 30)]]

    async def fake_describe(user, c, s, t):
        return cols_state[0]

    async def fake_sql(user, sql, catalog=None, limit=None, **kw):
        return [c["name"] for c in cols_state[0]], rows_state[0]

    monkeypatch.setattr(svc, "describe", fake_describe)
    monkeypatch.setattr(svc, "run_sql", fake_sql)

    r1 = run(pd.scan_new_columns(U, pid, "hr", "bronze", "events"))
    assert r1["findings"] == [] and r1["masked"] == []

    # Next ingestion lands two NEW columns: raw_payload (JSON containing SSN + email) and tax_ssn (direct SSN)!
    cols_state[0] = [
        {"name": "id", "type": "bigint"},
        {"name": "amount", "type": "bigint"},
        {"name": "raw_payload", "type": "varchar"},
        {"name": "tax_ssn", "type": "varchar"},
    ]
    rows_state[0] = [
        (1, 10, json.dumps({"user": {"email": "a@x.test", "ssn": "123-45-6789"}}), "123-45-6789"),
        (2, 20, json.dumps({"user": {"email": "b@x.test", "ssn": "234-56-7890"}}), "234-56-7890"),
        (3, 30, json.dumps({"user": {"email": "c@x.test", "ssn": "345-67-8901"}}), "345-67-8901"),
    ]

    saved_masks = []
    monkeypatch.setattr(tablesecurity, "get", lambda p, c, s, t: {"rows": [], "columns": []})
    async def fake_save(user, p, c, s, t, rows, cols):
        saved_masks.extend(cols)
    monkeypatch.setattr(tablesecurity, "save", fake_save)

    r2 = run(pd.scan_new_columns(U, pid, "hr", "bronze", "events", auto_mask=True))
    assert r2["new_columns"] == ["raw_payload", "tax_ssn"]
    assert {f["column"] for f in r2["new_findings"]} == {"raw_payload", "tax_ssn"}
    assert set(r2["masked"]) == {"raw_payload", "tax_ssn"}
    assert all(m["mask"] == "last4" for m in saved_masks)

    stored = pd.columns_of("hr", "bronze", "events")
    raw_entry = next(x for x in stored if x["column_name"] == "raw_payload")
    assert raw_entry["kind"] == "ssn" and any(p["path"] == "user.ssn" for p in raw_entry["json_paths"])
    assert len(db.q("select * from audit where action='Auto-masked newly discovered PII columns'")) == 1

    # MCP tool scan_new_pii delegates cleanly
    from app import mcp_server as ms
    monkeypatch.setattr(ms, "me", lambda: U)
    async def _lh(name, write=False):
        return pid
    monkeypatch.setattr(ms, "_lh", _lh)
    mres = run(ms.scan_new_pii("hr", "bronze", "events", auto_mask=False))
    assert mres["new_columns"] == [] and len(mres["findings"]) == 2
