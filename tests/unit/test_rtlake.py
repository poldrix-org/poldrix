"""Lakehouse tables in the eventhouse: which sources are lakehouse tables, and table security keeps them apart."""
import asyncio

import pytest

from app import rtlake, realtime as rt, tablesecurity
from app.services import ApiError

DEF = ("CREATE SOURCE lake_orders WITH (connector = 'iceberg', warehouse.path = 'p1/sales', database.name = 'dbo', "
       "table.name = 'orders', catalog.credential = secret workspace_identity)")


def test_lists_only_lakehouse_sources(monkeypatch):
    monkeypatch.setattr(rt, "info", lambda pid: {"rw_user": "u", "rw_password": "p", "database": "d"})

    async def rw(*a, **k):
        return (["name", "definition"], [("lake_orders", DEF), ("clicks", "CREATE SOURCE clicks WITH (connector = 'kafka', topic = 't')")])
    monkeypatch.setattr(rt, "rw", rw)
    got = asyncio.run(rtlake.list_for("p1"))
    assert got == [{"name": "lake_orders", "lakehouse": "sales", "schema": "dbo", "table": "orders"}]
    assert asyncio.run(rtlake.reads("p1", "sales", "DBO", "Orders")) == ["lake_orders"]


def test_secured_tables_are_refused(monkeypatch):
    monkeypatch.setattr(rt, "info", lambda pid: {"rw_user": "u", "rw_password": "p", "database": "d"})
    monkeypatch.setattr(rtlake.lakefiles, "project_of", lambda c: "p1")

    async def describe(*a):
        return [{"name": "id", "type": "integer"}]
    monkeypatch.setattr(rtlake.svc, "describe", describe)
    monkeypatch.setattr(tablesecurity, "get", lambda *a: {"rows": [{"people": ["*"], "filter": "1=1"}]})
    with pytest.raises(ApiError, match="row or column security"):
        asyncio.run(rtlake.create(None, "p1", "sales", "dbo.orders"))
    with pytest.raises(ApiError, match="schema>.<table"):
        asyncio.run(rtlake.create(None, "p1", "sales", "orders; drop"))
