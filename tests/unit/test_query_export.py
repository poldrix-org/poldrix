"""Queries: exported as a file over MCP (downloads switch, private data policy, audit) and copied with their context."""
import asyncio
import base64

import pytest

from app import audit, datagov, db, dlp, items as itm, lakefiles, mcp_server as m, nbstore, privatedata, results, services as svc, tenant
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run


@pytest.fixture
def setup(monkeypatch):
    db.init(); dlp.init(); privatedata.init(); datagov.init(); tenant.init(); itm.init()
    from app import tablesecurity
    tablesecurity.init()
    for t in ("dlp_policy", "private_columns", "table_security", "tenant_settings", "queries"):
        db.x(f"delete from {t}")
    db.x("insert into private_columns values (?,?,?,?,?,?,?,?)", "lh", "crm", "people", "email", "email", 0.9, "", 0)
    monkeypatch.setattr(datagov, "table_domain", lambda pid, ref: None)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh": "p", "lh2": "q"}.get(c))
    monkeypatch.setattr(m, "me", lambda: U)

    async def access(user, pid):
        return True, True

    async def workspaces(user):
        return [{"project-id": "p", "project-name": "Sales"}, {"project-id": "q", "project-name": "Other"}]

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        return ["name", "email"], [("Ann", "=1+1"), ("Bo", None)]
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    seen = []
    monkeypatch.setattr(audit, "record", lambda *a, **k: seen.append((a[3], k)))
    yield seen
    db.x("delete from tenant_settings"); db.x("delete from queries"); db.x("delete from dlp_policy")


def test_export(setup):
    r = run(m.export_query_result(sql="SELECT name FROM crm.people", lakehouse="lh"))
    data = base64.b64decode(r["base64"]).decode("utf-8-sig")
    assert r["rows"] == 2 and data.splitlines() == ["name,email", "Ann,'=1+1", "Bo,"]       # (no formulas)
    assert setup[-1][0] == "Downloaded a query result"
    assert run(m.export_query_result(sql="SELECT 1", lakehouse="lh", format="xlsx"))["filename"].endswith(".xlsx")
    for bad in ({"sql": "DELETE FROM crm.people", "lakehouse": "lh"}, {"sql": "SELECT 1"}, {"sql": "SELECT 1", "lakehouse": "lh", "format": "pdf"}):
        with pytest.raises(m.ToolError):
            run(m.export_query_result(**bad))


def test_export_follows_the_switch_and_the_policy(setup):
    dlp.set_level("platform", "warn", "x")
    r = run(m.export_query_result(sql="SELECT email FROM crm.people", lakehouse="lh"))
    assert "warning" in r and setup[-1][0] == "Downloaded unmasked private data"
    dlp.set_level("platform", "block", "x")
    with pytest.raises(m.ToolError, match="private data policy"):
        run(m.export_query_result(sql="SELECT email FROM crm.people", lakehouse="lh"))
    assert run(m.export_query_result(sql="SELECT name FROM crm.people", lakehouse="lh"))["rows"] == 2
    tenant.set_("downloads", False, "x")
    with pytest.raises(m.ToolError, match="turned off"):
        run(m.export_query_result(sql="SELECT name FROM crm.people", lakehouse="lh"))


def test_a_saved_query_exported_and_copied(setup):
    qid = itm.save_query("p", None, "People", "lakehouse:lh", "SELECT name FROM crm.people WHERE name = {{ who }}", U, [{"name": "who", "type": "text", "default": "Ann"}])
    assert run(m.export_query_result(workspace="Sales", query="people"))["rows"] == 2
    c = run(m.copy_query("Sales", qid))
    q = itm.get_query("p", c["query_id"])
    assert (q["name"], q["target"], q["sql"]) == ("People (copy)", "lakehouse:lh", itm.get_query("p", qid)["sql"]) and "who" in q["params"]
    with pytest.raises(m.ToolError, match="isn't a lakehouse of that workspace"):
        run(m.copy_query("Sales", qid, to_workspace="Other"))
    c = run(m.copy_query("Sales", qid, name="Theirs", to_workspace="Other", lakehouse="lh2"))
    assert itm.get_query("q", c["query_id"])["target"] == "lakehouse:lh2" and c["url"].endswith(f"/w/q/queries/{c['query_id']}")
    with pytest.raises(ApiError):
        itm.copy_query(itm.get_query("p", qid), "p", "", "lh2", U)
