"""What data agents and the app builder read goes to the AI model (and an agent's answer over MCP leaves the
platform), so the private data policy holds there as for any other result leaving: a data agent's query that reads unmasked
private columns is refused under "block" (warned and audited under "warn"); the app builder's sample rows never carry a
private column."""
import asyncio

import pytest

from app import agents, appai, audit, datagov, db, dlp, privatedata, services as svc
from app.auth import User

U = User(sid="", sub="u", username="u", name="", token="")


@pytest.fixture
def setup(monkeypatch):
    db.init(); dlp.init(); privatedata.init(); datagov.init(); audit.init()
    from app import shortcuts, tablesecurity
    tablesecurity.init(); shortcuts.init()
    for t in ("dlp_policy", "private_columns", "table_security"):
        db.x(f"delete from {t}")
    db.x("insert into private_columns values (?,?,?,?,?,?,?,?)", "lh", "crm", "people", "email", "email", 0.9, "", 0)
    monkeypatch.setattr(datagov, "table_domain", lambda pid, ref: None)

    async def learn(sql, catalog, schema="dbo"):
        return True                                    # (no views here: the catalog has nothing to add)
    monkeypatch.setattr(dlp, "learn", learn)
    ran = []

    async def run_sql(user, sql, catalog=None, schema=None, limit=None):
        ran.append(sql)
        if sql.startswith("SELECT * FROM"):
            return ["id", "name", "email"], [[1, "Ann", "ann@x.example.org"], [2, "Bo", "bo@x.example.org"]]
        return ["n"], [[2]]
    monkeypatch.setattr(svc, "run_sql", run_sql)

    async def reads(user, sql, lh):
        return {"lh.crm.people"}
    monkeypatch.setattr(agents, "reads", reads)
    yield ran
    db.x("delete from dlp_policy"); db.x("delete from private_columns")


AGENT = {"project_id": "p", "name": "Customer Helper", "tables": ["lh.crm.people"]}


def test_a_data_agent_follows_the_private_data_policy(setup):
    ran = setup
    q = lambda sql: asyncio.run(agents.query(U, AGENT, sql, {"lh.crm.people"}))      # noqa: E731
    assert q("SELECT email FROM lh.crm.people")["rows"] == [[2]]                       # (no policy: as before)
    dlp.set_level("platform", "block", "x")
    ran.clear()
    r = q("SELECT name, email FROM lh.crm.people")
    assert "rows" not in r and "private data policy" in r["error"] and "email" in r["error"] and ran == []
    assert q("SELECT count(*) AS n FROM lh.crm.people")["rows"] == [[2]]               # (no private column read: answered)
    dlp.set_level("platform", "warn", "x")
    r = q("SELECT email FROM lh.crm.people")
    assert r["rows"] == [[2]] and "aren't masked" in r["warning"]
    assert db.q("select 1 from audit where via='agent' and action='Read unmasked private data' and target='Customer Helper' and project_id='p'")


def test_the_app_builders_samples_leave_private_columns_out(setup):
    text = asyncio.run(appai.samples(U, ["lh.crm.people"]))
    assert "Ann" in text and "ann@x.example.org" not in text and "email" not in text
    dlp.set_level("platform", "block", "x")
    text = asyncio.run(appai.samples(U, ["lh.crm.people"]))
    assert "Ann" in text and "ann@x.example.org" not in text
