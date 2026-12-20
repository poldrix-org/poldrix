"""A chart over time keeps every period: a small row_limit would keep only the busiest ones (Superset orders by the
metric before the limit), so a monthly chart lost whole quiet years."""
from app.mcp_server import TIME_LIMIT, _whole_time_axis

M = [{"expressionType": "SIMPLE", "column": {"column_name": "volume"}, "aggregate": "SUM", "label": "Volume"}]


def test_a_time_axis_with_a_small_limit_shows_every_period():
    p, note = _whole_time_axis("echarts_timeseries_bar", {"x_axis": "ts", "time_grain_sqla": "P1M", "metrics": M, "row_limit": 100})
    assert p["row_limit"] == TIME_LIMIT and "100" in note and "filter on time" in note


def test_other_charts_keep_their_limit():
    top = {"x_axis": "region", "metrics": M, "row_limit": 15, "order_desc": True}           # (top 15 categories)
    assert _whole_time_axis("echarts_timeseries_bar", top) == (top, "")
    pie = {"groupby": ["region"], "metric": M[0], "row_limit": 10}
    assert _whole_time_axis("pie", pie) == (pie, "")
    big = {"x_axis": "ts", "time_grain_sqla": "PT1H", "metrics": M, "row_limit": 20000}
    assert _whole_time_axis("echarts_timeseries_line", big) == (big, "")
    none = {"x_axis": "ts", "time_grain_sqla": "P1D", "metrics": M}
    assert _whole_time_axis("echarts_timeseries_line", none) == (none, "")
