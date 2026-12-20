"""A chart that can't run isn't saved: add_chart refuses a subquery in custom SQL before making anything, and a chart
whose query fails goes again, with Superset's or Trino's error and what to do instead. A raw table's query is the one
Superset's own table chart sends (no metrics, no groupby), so sorting it by another column runs."""
import asyncio

import pytest

from app import reports as rpt
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="ann", name="", token="t")
M = {"expressionType": "SIMPLE", "column": {"column_name": "n"}, "aggregate": "SUM", "label": "N"}


def test_a_raw_table_asks_for_rows_not_groups():
    q = rpt.query_context(7, "table", {"query_mode": "raw", "all_columns": ["size_band", "n"], "groupby": ["size_band"],
                                       "metrics": [M], "order_by_cols": ['["size_band_order", true]']})["queries"][0]
    assert "metrics" not in q                     # (metrics: [] would make Superset GROUP BY every column)
    assert q["columns"] == ["size_band", "n"] and q["orderby"] == [["size_band_order", True]]
    agg = rpt.query_context(7, "table", {"query_mode": "aggregate", "groupby": ["size_band"], "metrics": [M], "order_desc": True})["queries"][0]
    assert agg["metrics"] == [M] and agg["columns"] == ["size_band"] and agg["orderby"] == [[M, False]]


def test_subqueries_in_custom_sql_are_found():
    latest = {"expressionType": "SQL", "sqlExpression": "day = (SELECT max(day) FROM gold.daily_stock)", "clause": "WHERE"}
    assert rpt.subquery_in({"adhoc_filters": [latest]}) == latest["sqlExpression"]
    sqlm = {"expressionType": "SQL", "sqlExpression": "SUM(x) / (select count(*) from t)", "label": "share"}
    assert rpt.subquery_in({"metrics": [M, sqlm]}) == sqlm["sqlExpression"]
    assert rpt.subquery_in({"x_axis": {"sqlExpression": "EXISTS (SELECT 1 FROM t)"}})
    plain = [{"expressionType": "SQL", "sqlExpression": "status = 'select' AND \"select\" > 0 -- select later", "clause": "WHERE"},
             {"expressionType": "SIMPLE", "subject": "region", "operator": "==", "comparator": "selected"}]
    assert rpt.subquery_in({"adhoc_filters": plain, "metrics": [M], "groupby": ["selection"]}) is None


def test_known_failures_say_what_to_do():
    sub = "Superset GET /api/v1/chart/3/data/: 403 Custom SQL fields cannot contain sub-queries."
    got = rpt.chart_error(sub)
    assert got.startswith("Custom SQL fields cannot contain sub-queries.") and "_latest view" in got
    agg = ('Superset GET /api/v1/chart/32/data/: 400 TrinoUserError(type=USER_ERROR, name=EXPRESSION_NOT_AGGREGATE, '
           'message="line 23:3: \'size_band_order\' must be an aggregate expression or appear in GROUP BY clause", query_id=1)')
    got = rpt.chart_error(agg)
    assert got.startswith("line 23:3: 'size_band_order' must be") and 'query_mode "raw"' in got and "order_by_cols" in got
    col = 'TrinoUserError(type=USER_ERROR, name=COLUMN_NOT_FOUND, message="line 1:8: Column \'nope\' cannot be resolved", query_id=2)'
    assert rpt.chart_error(col) == "line 1:8: Column 'nope' cannot be resolved"


class FakeSuperset:
    """Superset as add_chart meets it: makes chart 41; its query answers `answer` (a dict, or an exception)."""
    answer: object = {"rows": 0, "sample": [], "error": None}

    def __init__(self, user):
        self.deleted, self.placed, self.made = [], [], []

    async def __aenter__(self):
        FakeSuperset.last = self
        return self

    async def __aexit__(self, *exc):
        pass

    async def ensure_dataset(self, *a, **kw):
        return 5

    async def create_chart(self, name, viz_type, ds, dash, params):
        self.made.append(params)
        return 41

    async def chart_data(self, chart_id):
        if isinstance(self.answer, BaseException):
            raise self.answer
        return dict(self.answer)

    async def delete(self, kind, obj_id):
        self.deleted.append((kind, obj_id))

    async def place_charts(self, dash):
        self.placed.append(dash)


@pytest.fixture
def mcp(monkeypatch):
    from app import mcp_server as m, semantic

    async def writer(workspace):
        return {"project-id": "w"}

    async def report(pid, r):
        return {"dashboard_id": 9, "title": "R"}

    async def lh(name):
        return {}
    monkeypatch.setattr(m, "_writer", writer)
    monkeypatch.setattr(m, "_report", report)
    monkeypatch.setattr(m, "_lh", lh)
    monkeypatch.setattr(rpt, "Superset", FakeSuperset)
    monkeypatch.setattr(rpt, "remember_dataset", lambda *a: None)
    monkeypatch.setattr(semantic, "measures_of", lambda *a: [])
    return m


def _add(m, params, viz="table"):
    with m.acting_as(U):
        return asyncio.run(m.add_chart("ws", "R", "lh", "gold", "daily_stock", "Chart", viz, params))


def test_a_failing_chart_is_not_kept(mcp, monkeypatch):
    monkeypatch.setattr(FakeSuperset, "answer", ApiError(
        'Superset GET /api/v1/chart/41/data/: 400 TrinoUserError(type=USER_ERROR, name=EXPRESSION_NOT_AGGREGATE, '
        'message="line 23:3: \'x\' must be an aggregate expression or appear in GROUP BY clause", query_id=1)'))
    with pytest.raises(Exception, match="not added: the chart's query failed: line 23:3.*query_mode"):
        _add(mcp, {"query_mode": "aggregate", "groupby": ["a"], "metrics": [M]})
    assert FakeSuperset.last.deleted == [("chart", 41)] and FakeSuperset.last.placed == []
    monkeypatch.setattr(FakeSuperset, "answer", {"rows": None, "sample": [], "error": "Column 'nope' cannot be resolved"})
    with pytest.raises(Exception, match="nope"):                 # (an error in a 200 answer, too)
        _add(mcp, {"query_mode": "raw", "all_columns": ["nope"]})
    assert FakeSuperset.last.deleted == [("chart", 41)]


def test_a_subquery_is_refused_before_anything_is_made(mcp):
    FakeSuperset.last = None
    f = {"expressionType": "SQL", "sqlExpression": "day = (SELECT max(day) FROM gold.daily_stock)", "clause": "WHERE"}
    with pytest.raises(Exception, match="has a subquery.*_latest"):
        _add(mcp, {"query_mode": "raw", "all_columns": ["a"], "adhoc_filters": [f]})
    assert FakeSuperset.last is None


def test_an_empty_chart_is_kept(mcp, monkeypatch):
    monkeypatch.setattr(FakeSuperset, "answer", {"rows": 0, "sample": [], "error": None})
    got = _add(mcp, {"metric": M}, "big_number_total")
    assert got["chart_id"] == 41 and got["check"]["rows"] == 0 and FakeSuperset.last.deleted == [] and FakeSuperset.last.placed == [9]


def test_a_slow_check_keeps_the_chart_and_authorizing_leaves_nothing(mcp, monkeypatch):
    import httpx
    monkeypatch.setattr(FakeSuperset, "answer", httpx.ReadTimeout("slow"))
    got = _add(mcp, {"metric": M}, "big_number_total")
    assert "over a minute" in got["check"]["note"] and FakeSuperset.last.deleted == []
    monkeypatch.setattr(FakeSuperset, "answer", rpt.OAuth2Needed("https://reports/authorize"))
    with pytest.raises(Exception, match="authorize"):
        _add(mcp, {"metric": M}, "big_number_total")
    assert FakeSuperset.last.deleted == [("chart", 41)]
