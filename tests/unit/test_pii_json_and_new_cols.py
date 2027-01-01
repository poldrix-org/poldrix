"""CORE-09 unit tests: Automated PII Discovery on Newly Landed Columns & Semi-Structured JSON Payloads."""
import asyncio
import json

import pytest

from app import audit, config, db, lakefiles, privatedata as pd, services as svc, tablesecurity
from app.services import ApiError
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


COLS = [{"name": "id", "type": "bigint"}, {"name": "email", "type": "varchar"}, {"name": "region", "type": "varchar"}]
MORE = [{"name": "raw_payload", "type": "varchar"}, {"name": "tax_ssn", "type": "varchar"}, {"name": "doc", "type": "json"}]


def _row(i):
    p = json.dumps({"user": {"email": f"p{i}@x.test", "ssn": f"12{i}-45-6789"}})
    return (i, f"p{i}@x.test", "EMEA", p, f"12{i}-45-6789", p)


@pytest.fixture
def table(pii_env, monkeypatch, tmp_path):
    """hr.bronze.events, with the real row and column security behind it (only the engines and Keycloak are faked)."""
    state = {"cols": COLS, "admin": True}

    async def describe(user, c, s, t):
        return state["cols"]

    async def sql(user, q, catalog=None, limit=None, **kw):
        return [], [] if q.startswith("EXPLAIN") else [_row(i)[:len(state["cols"])] for i in (1, 2, 3)]

    async def roles(token, pid):
        return {"oidc~v1": "viewer"}

    async def ops():
        return U

    async def require(user, pid, act, what):
        if not state["admin"]:
            raise ApiError("only this workspace's admins " + what)

    async def nothing(*a, **k):
        return []
    for n, f in (("describe", describe), ("run_sql", sql), ("roles", roles), ("_ops", ops), ("require", require), ("known_users", nothing), ("workspaces", nothing)):
        monkeypatch.setattr(svc, n, f)
    monkeypatch.setattr(tablesecurity, "_wait_opa", nothing)
    from app import pipelines, quality
    state["identity"] = {"client_id": "ws"}
    monkeypatch.setattr(pipelines, "identity", lambda pid: state["identity"])

    async def reader(pid, user):
        return user
    monkeypatch.setattr(quality, "_reader", reader)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w-hr" if c == "hr" else None)
    monkeypatch.setattr(config, "OPA_DATA_FILE", str(tmp_path / "poldrix" / "data.json"))
    db.x("delete from table_security")
    yield state
    db.x("delete from table_security")


def _rules():
    d = (tablesecurity.get("w-hr", "hr", "bronze", "events") or {}).get("definition") or {}
    return d.get("rows") or [], {c["column"]: (c["mask"], c["except"]) for c in d.get("columns") or []}


def test_auto_mask_adds_to_the_rules_a_table_has(table):
    scan = lambda **kw: run(pd.scan_new_columns(U, "w-hr", "hr", "Bronze", "Events", **kw))       # noqa: E731
    first = scan()
    assert [f["column"] for f in first["findings"]] == ["email"] and first["unmasked"] == ["email"] and first["masked"] == []
    run(tablesecurity.save(U, "w-hr", "hr", "bronze", "events", {
        "rows": [{"people": ["oidc~v1"], "filter": "region = 'EMEA'"}], "columns": [{"column": "region", "mask": "null", "except": ["oidc~v1"]}]}))
    rows = _rules()[0]

    table["cols"] = COLS + MORE
    got = scan(auto_mask=True)
    assert got["new_columns"] == ["doc", "raw_payload", "tax_ssn"] and {f["column"] for f in got["new_findings"]} == {"doc", "raw_payload", "tax_ssn"}
    assert got["unmasked"] == []
    now, cols = _rules()
    assert now == rows and rows[0]["filter"] == "region = 'EMEA'"
    # e-mail: not new, but not masked either; what's inside JSON is hidden whole
    assert cols == {"region": ("null", ["oidc~v1"]), "email": ("email", []), "raw_payload": ("redact", []), "doc": ("null", []), "tax_ssn": ("redact", [])}
    assert len(db.q("select * from audit where action='Auto-masked newly discovered PII columns'")) == 1
    assert scan(auto_mask=True)["masked"] == [] and _rules()[1] == cols                            # (nothing left to do)


def test_only_an_admin_auto_masks_and_nothing_is_scanned_before(table):
    table["admin"] = False
    with pytest.raises(ApiError, match="only this workspace's admins"):
        run(pd.scan_new_columns(U, "w-hr", "hr", "bronze", "events", auto_mask=True))
    assert not db.q("select 1 from private_scans") and _rules() == ([], {})


def test_without_an_identity_a_table_with_masks_isnt_scanned_and_nothing_is_forgotten(table, monkeypatch):
    run(pd.scan_new_columns(U, "w-hr", "hr", "bronze", "events", auto_mask=True))
    known = db.q("select column_name from private_columns")
    table["identity"] = None
    with pytest.raises(ApiError, match="workspace identity"):
        run(pd.scan_new_columns(U, "w-hr", "hr", "bronze", "events"))
    assert known and db.q("select column_name from private_columns") == known
    monkeypatch.setattr(tablesecurity, "get", lambda *a: {"definition": {"rows": [{"filter": "false"}], "columns": []}})
    with pytest.raises(ApiError, match="workspace identity"):
        run(pd.scan_new_columns(U, "w-hr", "hr", "bronze", "events"))


def test_a_column_somebody_said_isnt_private_stays_unmasked(table):
    run(pd.scan_new_columns(U, "w-hr", "hr", "bronze", "events"))
    db.x("update private_columns set dismissed_by='nadia' where column_name='email'")
    assert run(pd.scan_new_columns(U, "w-hr", "hr", "bronze", "events", auto_mask=True))["masked"] == []


def test_json_in_a_column_named_like_private_data_counts_as_json(table):
    table["cols"] = [{"name": "email", "type": "varchar"}]
    async def sql(user, q, catalog=None, limit=None, **kw):
        return [], [(_row(i)[3],) for i in (1, 2, 3)]
    svc.run_sql, was = sql, svc.run_sql
    try:
        assert run(pd.scan(U, "hr", "bronze", "events"))[0]["json_paths"]
    finally:
        svc.run_sql = was


def test_the_mcp_tool_scans(table, monkeypatch):
    from app import mcp_server as ms
    monkeypatch.setattr(ms, "me", lambda: U)
    async def _lh(name, write=False):
        return "w-hr"
    monkeypatch.setattr(ms, "_lh", _lh)
    assert run(ms.scan_new_pii("hr", "bronze", "events"))["unmasked"] == ["email"]
