"""Data agents and semantic models name a table another workspace shares with theirs directly (no shortcut)."""
import asyncio

import pytest

from app import agents as ag, db, folders, lakefiles, marks, modeling, recycle, semantic as sm, services as svc, sharing
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="")
run = asyncio.run


@pytest.fixture
def shared(monkeypatch):
    db.init(); folders.init(); marks.init(); ag.init(); recycle.init(); sharing.init(); sm.init()
    db.x("delete from agents"); db.x("delete from table_shares"); db.x("delete from semantic_models")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh": "w", "gold": "g"}.get(c, "other"))
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id) values "
         "('g', 'gold', 'sales', 'orders', 'w', 'x', 0, 'wh', 't1'), ('g', 'gold', 'sales', 'gone', 'w', 'x', 0, 'wh', null)")
    yield
    db.x("delete from table_shares"); db.x("delete from agents"); db.x("delete from semantic_models")


def test_usable(shared):
    assert sharing.usable("w", "lh.dbo.t") and sharing.usable("w", "gold.sales.orders") and sharing.usable("w", "GOLD.Sales.Orders")
    assert not sharing.usable("w", "gold.sales.secret")          # not shared
    assert not sharing.usable("w", "gold.sales.gone")            # a suspended share
    assert not sharing.usable("x", "gold.sales.orders")          # shared with another workspace
    assert not sharing.usable("w", "gold.orders")


def test_an_agent_names_a_shared_table(shared):
    i = ag.save("w", None, "Sales", ["lh.dbo.t", "gold.sales.orders"], "", "", U)
    assert ag.get("w", i)["tables"] == ["lh.dbo.t", "gold.sales.orders"]
    for bad in ("gold.sales.secret", "gold.sales.gone"):
        with pytest.raises(ApiError, match="shared with it"):
            ag.save("w", None, "x", [bad], "", "", U)
    assert modeling.mine("w", ["gold.sales.orders"]) == ["gold.sales.orders"]
    with pytest.raises(ApiError):
        modeling.mine("w", ["gold.sales.secret"])


def test_a_shared_table_not_listed_is_described(shared, monkeypatch):
    ran = []

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        ran.append((sql, catalog))
        if "information_schema" in sql:
            return [], [("dbo", "t", "id", "bigint")] if catalog == "lh" else []
        if sql.startswith("SHOW COLUMNS"):
            return ["Column", "Type", "Extra", "Comment"], [("order_id", "bigint", "", ""), ("amount", "decimal(18,2)", "", "")]
        return [], []
    monkeypatch.setattr(svc, "run_sql", run_sql)
    a = {"tables": ["lh.dbo.t", "gold.sales.orders"]}
    out = run(ag.described(U, a))
    assert out == {"lh.dbo.t": ["id bigint"], "gold.sales.orders": ["order_id bigint", "amount decimal(18,2)"]}
    assert ('SHOW COLUMNS FROM "gold"."sales"."orders"', "gold") in ran
    cols = run(sm.columns(U, {"tables": [{"name": "o", "table": "gold.sales.orders"}, {"name": "t", "table": "lh.dbo.t"}]}))
    assert cols == {"o": {"order_id": "bigint", "amount": "decimal(18,2)"}, "t": {"id": "bigint"}}


def test_a_model_on_a_shared_table(shared, monkeypatch):
    async def run_sql(user, sql, catalog=None, limit=None, **k):
        if "information_schema" in sql:
            return [], [("sales", "orders", "amount", "decimal(18,2)")] if catalog == "gold" else []
        return [], [("x",)]
    monkeypatch.setattr(svc, "run_sql", run_sql)
    d = {"tables": [{"name": "orders", "table": "gold.sales.orders"}], "measures": [{"name": "revenue", "table": "orders", "expression": "sum(amount)"}]}
    i = run(sm.save(U, "w", None, "sales", d))
    assert sm.get("w", i)["definition"]["tables"][0]["table"] == "gold.sales.orders"
    with pytest.raises(ApiError, match="nor shared"):
        run(sm.save(U, "w", None, "other", {**d, "tables": [{"name": "orders", "table": "gold.sales.secret"}]}))
