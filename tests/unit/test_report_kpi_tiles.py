"""Big numbers are placed as short tiles in a row at the top of a report; no report's big numbers scroll (branded or not)."""
from app import brands, reports as rpt


def _rows(pos):
    return [[(pos[c]["meta"]["chartId"], pos[c]["meta"]["height"]) for c in pos[r]["children"]] for r in pos["GRID_ID"]["children"]]


def test_kpis_go_to_a_top_row_as_short_tiles():
    pos = rpt.layout_with({}, {1: "line", 2: "table"}, "T")
    pos = rpt.layout_with(pos, {1: "line", 2: "table", 3: "kpi a", 4: "kpi b"}, "T", {3, 4})
    assert _rows(pos) == [[(3, rpt.KPI_HEIGHT), (4, rpt.KPI_HEIGHT)], [(1, 50), (2, 50)]]
    pos = rpt.layout_with(pos, {1: "l", 2: "t", 3: "a", 4: "b", 5: "c", 6: "d"}, "T", {3, 4, 5, 6})
    assert _rows(pos)[0] == [(3, 25), (4, 25), (5, 25)] and _rows(pos)[1] == [(6, 25)]   # (a full KPI row: another above it)


def test_a_first_row_of_other_charts_isnt_filled_with_kpis():
    pos = rpt.layout_with({}, {1: "line"}, "T")
    pos = rpt.layout_with(pos, {1: "line", 2: "kpi"}, "T", {2})
    assert _rows(pos) == [[(2, 25)], [(1, 50)]]


def test_is_kpi():
    assert rpt.is_kpi("big_number_total") and rpt.is_kpi("big_number") and not rpt.is_kpi("table") and not rpt.is_kpi(None)


def test_brand_css_keeps_big_numbers_from_scrolling():
    b = {"primary": "#14325C", "font": "sans serif", "text": "", "logo": "", "icon": ""}
    css = brands.dashboard_css("", b)
    assert ".superset-legacy-chart-big-number .metric-name { display: none; }" in css
    assert ".superset-legacy-chart-big-number .text-container { overflow-y: hidden !important; }" in css


def test_new_big_numbers_hide_the_metric_name(monkeypatch):
    import asyncio
    import json
    sent = {}

    async def call(self, method, path, **kw):
        sent.update(kw["json"])
        return {"id": 1}
    monkeypatch.setattr(rpt.Superset, "call", call)
    sc = rpt.Superset.__new__(rpt.Superset)
    asyncio.run(sc.create_chart("KPI", "big_number_total", 5, 9, {"metric": "x"}))
    assert json.loads(sent["params"])["show_metric_name"] is False
    asyncio.run(sc.create_chart("KPI", "big_number_total", 5, 9, {"metric": "x", "show_metric_name": True}))
    assert json.loads(sent["params"])["show_metric_name"] is True              # (said so: kept)
    asyncio.run(sc.create_chart("Line", "echarts_timeseries_line", 5, 9, {"metrics": []}))
    assert "show_metric_name" not in json.loads(sent["params"])


def test_every_report_gets_the_big_number_css_once():
    plain = brands.dashboard_css("", None)
    assert ".metric-name { display: none; }" in plain and brands.KPI_START in plain
    own = ".x { color: red; }"
    css = brands.dashboard_css(own, None)
    assert css.startswith(own) and css.count(brands.KPI_START) == 1
    assert brands.dashboard_css(css, None) == css                                   # (again: unchanged, nothing to send)
    b = {"primary": "#14325C", "font": "sans serif", "text": "", "logo": "", "icon": ""}
    branded = brands.dashboard_css(css, b)
    assert branded.count(brands.KPI_START) == 1 and branded.startswith(own) and brands.CSS_START in branded
    assert brands.dashboard_css(branded, None) == css                               # (the brand off: its part goes, the KPI part stays)


def test_the_report_title_is_never_cut_by_a_rounded_width():
    """Superset rounds the title box's width down: "Customer book" came out "Customer bo…". Every report, branded or not,
    sizes the title box to its text; a report with the earlier block (big numbers only) gets the new one in its place."""
    rule = ".dashboard-header-container .dynamic-title-input { field-sizing: content;"
    b = {"primary": "#14325C", "font": "sans serif", "text": "", "logo": "", "icon": ""}
    assert rule in brands.dashboard_css("", None) and rule in brands.dashboard_css("", b)
    old = "\n".join([brands.KPI_START, ".dashboard .superset-legacy-chart-big-number .metric-name { display: none; }", brands.KPI_END]) + "\n"
    own = ".x { color: red; }"
    css = brands.dashboard_css(own + "\n\n" + old, None)
    assert css.startswith(own) and css.count(brands.KPI_START) == 1 and rule in css
