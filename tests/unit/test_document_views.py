"""document_table on a view, and on a column added after Studio last looked."""
import asyncio

import pytest

pytest.importorskip("mcp")
from app import datagov, mcp_server as m  # noqa: E402


def test_columns_are_read_from_the_sql_endpoint(monkeypatch):
    datagov.init()
    seen = {}

    async def fake_run_sql(user, query, catalog=None, schema=None, limit=500):
        seen["q"] = query
        return ["column_name", "data_type"], [["stock_item_id", "integer"], ["forecast_signal", "varchar"]]
    monkeypatch.setattr(m.svc, "run_sql", fake_run_sql)
    monkeypatch.setattr(m, "me", lambda: object())
    assert asyncio.run(m._columns_now(["planlh", "planning", "reorder_forecast"]))
    assert "information_schema" in seen["q"] and "reorder_forecast" in seen["q"]
    assert [c[0] for c in datagov.known_columns("planlh", "planning", "reorder_forecast")] == ["stock_item_id", "forecast_signal"]


def test_nothing_readable_means_no_table(monkeypatch):
    async def none(*a, **k):
        return ["column_name", "data_type"], []
    monkeypatch.setattr(m.svc, "run_sql", none)
    monkeypatch.setattr(m, "me", lambda: object())
    assert not asyncio.run(m._columns_now(["planlh", "planning", "nothing"]))
