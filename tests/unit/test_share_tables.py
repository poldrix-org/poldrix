"""share_tables / share_table(shortcut_into=…): share tables with a workspace and make the shortcuts there in one call."""
import asyncio

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from app import audit, db, lakefiles, mcp_server as m, nbstore, services as svc, sharing, shortcuts
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="ann", name="", token="t")


@pytest.fixture
def two(monkeypatch):
    db.init(); audit.init()  # noqa: E702

    async def workspaces(user):
        return [{"project-id": "core", "project-name": "Core"}, {"project-id": "sales", "project-name": "Sales"}]

    async def allowed(user, pid):
        return {"create_warehouse", "read_grants"}
    for mod in (svc, nbstore):
        monkeypatch.setattr(mod, "workspaces", workspaces)
    monkeypatch.setattr(svc, "allowed", allowed)
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: {"gold": "core", "sales_lh": "sales"}.get(lh))
    seen = {"shared": [], "shortcuts": [], "have": {}}

    async def share(user, pid, catalog, schema, table, to_pid, **kw):
        if table == "secret":
            raise ApiError("The private data policy blocks sharing it.")
        seen["shared"].append((catalog, schema, table, to_pid))
        return {"id": len(seen["shared"]), "with": "Sales"}

    async def create_shortcut(user, catalog, schema, name, source):
        seen["shortcuts"].append((catalog, schema, name, source))

    async def explore(user, catalog):
        return [{"schema": "dbo", "tables": [{"name": "fact_sale", "kind": "table"}, {"name": "v_sale", "kind": "view"},
                                             {"name": "dim_city", "kind": "table"}]}]
    monkeypatch.setattr(sharing, "share", share)
    monkeypatch.setattr(svc, "create_shortcut", create_shortcut)
    monkeypatch.setattr(svc, "explore", explore)
    monkeypatch.setattr(shortcuts, "get", lambda cat, kind, path: seen["have"].get((cat, path)))
    return seen


def call(fn, *a, **k):
    with m.acting_as(U):
        return asyncio.run(fn(*a, **k))


def test_a_schema_with_shortcuts(two):
    two["have"][("sales_lh", "dbo.dim_city")] = {"source": {"table": "gold.dbo.dim_city"}}
    out = call(m.share_tables, "Core", "gold", "Sales", schema="dbo", shortcut_into="sales_lh")
    assert out["shared"] == ["dbo.fact_sale", "dbo.dim_city"] and out["failed"] == []          # tables only, not views
    assert out["shortcuts"] == [{"shortcut": "sales_lh.dbo.fact_sale", "is": "made"}, {"shortcut": "sales_lh.dbo.dim_city", "is": "kept"}]
    assert two["shortcuts"] == [("sales_lh", "dbo", "fact_sale", "gold.dbo.fact_sale")]


def test_a_list_goes_on_past_failures(two):
    two["have"][("sales_lh", "dbo.dim_city")] = {"source": {"table": "other.dbo.dim_city"}}
    out = call(m.share_tables, "Core", "gold", "Sales", tables=["dbo.secret", "DBO.dim_city", "dbo.fact_sale"], shortcut_into="sales_lh")
    assert out["shared"] == ["dbo.dim_city", "dbo.fact_sale"]
    assert [f["table"] for f in out["failed"]] == ["dbo.secret", "dbo.dim_city"] and "shared, but no shortcut" in out["failed"][1]["error"]
    out = call(m.share_tables, "Core", "gold", "Sales", tables=["dbo.fact_sale"])
    assert "shortcuts" not in out and out["shared"] == ["dbo.fact_sale"]


def test_what_is_refused(two):
    with pytest.raises(ToolError, match="no lakehouse 'gold' in Sales"):
        call(m.share_tables, "Core", "gold", "Sales", tables=["dbo.x"], shortcut_into="gold")    # not theirs
    with pytest.raises(ToolError, match="tables or a schema"):
        call(m.share_tables, "Core", "gold", "Sales")
    with pytest.raises(ToolError, match="<schema>.<table>"):
        call(m.share_tables, "Core", "gold", "Sales", tables=["fact_sale"])
    out = call(m.share_table, "Core", "gold", "dbo", "fact_sale", "Sales", shortcut_into="sales_lh")
    assert out["shortcut"] == "sales_lh.dbo.fact_sale"
