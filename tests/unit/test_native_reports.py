"""Unit tests for Native Poldrix Reports: storage, layout, SQL compilation across all 8 chart types,
semantic measures, RisingWave live views, slicers/cross-filters, governance bridges, reportdefs round-trip,
chart alerts, usage tracking, and DLP-gated CSV export."""
import asyncio
import datetime as dt
import decimal
from types import SimpleNamespace

import pytest

from app import chartalerts, config, db, nativereports as nr, reportdefs, reportnumbers, reports as rpt, reportusage, semantic
from app.services import ApiError


@pytest.fixture()
def fresh_db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", str(tmp_path / "studio.db"))
    monkeypatch.setattr(config, "REPORTS_ENGINE", "native")
    db.init()
    return tmp_path


def _user(sub="u-1", username="alice", name="Alice"):
    return SimpleNamespace(sub=sub, username=username, name=name, token="tok", claims={"email": "alice@example.com"})


def test_create_report_and_non_colliding_ids(fresh_db):
    u = _user()
    # Legacy Superset report at id=42
    db.x("insert into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
         "ws-1", 42, "Legacy Report", "alice", 1.0)
    did = nr.create_report("ws-1", "Monday Revenue Review", u)
    assert did >= nr.NATIVE_ID_START
    assert nr.is_native(did) is True
    assert nr.is_native(42) is False
    assert any(r["dashboard_id"] == did and r["title"] == "Monday Revenue Review" for r in rpt.linked("ws-1"))

    nr.rename_report(did, "Tuesday Revenue Review")
    assert nr.get_report(did)["title"] == "Tuesday Revenue Review"


def test_chart_crud_layout_move_resize_duplicate_delete(fresh_db):
    u = _user()
    did = nr.create_report("ws-1", "Exec", u)
    kpi = nr.create_chart(did, "Total profit", "big_number_total", "lh.dbo.sales",
                          {"metric": {"expressionType": "SIMPLE", "column": {"column_name": "profit"}, "aggregate": "SUM", "label": "Total profit"}})
    bar = nr.create_chart(did, "Profit by state", "echarts_timeseries_bar", "lh.dbo.sales",
                          {"x_axis": "state", "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "profit"}, "aggregate": "SUM", "label": "Profit"}], "row_limit": 15})
    rows = nr.layout_rows(did)
    # KPI row on top, bar chart in row below
    assert rows[0][0]["chart_id"] == kpi
    assert rows[1][0]["chart_id"] == bar

    # Update in place (fixes Rail film05 pain point!)
    upd = nr.update_chart(did, bar, name="Profit by province", params={"x_axis": "province", "metrics": ["count"], "orientation": "horizontal"}, width=8, height=60)
    assert upd["name"] == "Profit by province"
    assert upd["params"]["orientation"] == "horizontal"
    rows2 = nr.layout_rows(did)
    bar_slot = [s for row in rows2 for s in row if s["chart_id"] == bar][0]
    assert bar_slot["width"] == 8 and bar_slot["height"] == 60

    # Duplicate
    dup = nr.duplicate_chart(did, bar)
    assert dup["id"] != bar and dup["name"] == "Profit by province (copy)"
    assert len(nr.list_charts(did)) == 3

    # Delete
    assert nr.delete_chart(did, dup["id"]) is True
    assert len(nr.list_charts(did)) == 2


def test_compile_all_eight_chart_types_and_grains(fresh_db, monkeypatch):
    # 1. KPI with SQL CASE metric (Fraud / Realtime tour)
    c1 = nr.compile_chart_sql("lh.dbo.fraud", "big_number_total",
                              {"metric": {"expressionType": "SQL", "sqlExpression": "SUM(CASE WHEN pred = 1 THEN 1 ELSE 0 END)", "label": "Flagged"}})
    assert c1["catalog"] == "lh" and not c1["live"]
    assert 'SUM(CASE WHEN pred = 1 THEN 1 ELSE 0 END) AS "Flagged"' in c1["sql"]
    assert 'FROM "lh"."dbo"."fraud"' in c1["sql"]

    # 2. Monthly Line over time (Lakehouse tour)
    c2 = nr.compile_chart_sql("lh.dbo.sales", "echarts_timeseries_line",
                              {"x_axis": "order_date", "time_grain_sqla": "P1M",
                               "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "profit"}, "aggregate": "SUM", "label": "Profit"}]})
    assert "date_trunc('month', \"order_date\")" in c2["sql"]
    assert "ORDER BY 1 ASC" in c2["sql"]

    # 3. Stacked Bar with groupby + adhoc SQL filter (Release 2027.01 Monday Revenue Review)
    c3 = nr.compile_chart_sql("lh.dbo.deals", "echarts_timeseries_bar",
                              {"x_axis": "close_date", "time_grain_sqla": "P1M", "groupby": ["region"], "stack": "Stack",
                               "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Net revenue"}],
                               "adhoc_filters": [{"expressionType": "SQL", "sqlExpression": "stage = 'Won'", "clause": "WHERE"}]})
    assert 'WHERE (stage = \'Won\')' in c3["sql"]
    assert 'GROUP BY 1, 2' in c3["sql"]

    # 4. Pie chart
    c4 = nr.compile_chart_sql("lh.dbo.sales", "pie",
                              {"groupby": ["territory"], "metric": "count", "row_limit": 10})
    assert 'GROUP BY 1 ORDER BY 2 DESC LIMIT 10' in c4["sql"]

    # 5. Raw table with order_by_cols (Realtime London bikes tour)
    c5 = nr.compile_chart_sql("lh.rt.bikes", "table",
                              {"query_mode": "raw", "all_columns": ["station", "no_bikes"],
                               "order_by_cols": ['["no_bikes", false]'], "row_limit": 50})
    assert 'SELECT "station", "no_bikes" FROM "lh"."rt"."bikes" ORDER BY "no_bikes" DESC LIMIT 50' == c5["sql"]

    # 6. Aggregate table with 2-level groupby (Warehouse Top cities)
    c6 = nr.compile_chart_sql("lh.dbo.agg", "table",
                              {"query_mode": "aggregate", "groupby": ["city", "state"],
                               "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "profit"}, "aggregate": "SUM", "label": "Profit"}],
                               "order_desc": True, "row_limit": 15})
    assert 'GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 15' in c6["sql"]

    # 7. Heatmap (Rail Train Punctuality weekday x hour)
    c7 = nr.compile_chart_sql("rail.dbo.trains", "heatmap_v2",
                              {"all_columns_x": "hour", "all_columns_y": "weekday",
                               "metric": {"expressionType": "SIMPLE", "column": {"column_name": "delay_min"}, "aggregate": "AVG", "label": "Avg delay"}})
    assert 'SELECT "hour" AS "hour", "weekday" AS "weekday", AVG("delay_min") AS "Avg delay"' in c7["sql"]

    # 8. RisingWave live eventhouse view
    c8 = nr.compile_chart_sql("~eventhouse.public.sensor_latest", "echarts_timeseries_bar",
                              {"x_axis": "sensor_id", "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "temp_c"}, "aggregate": "AVG", "label": "Temp"}]})
    assert c8["live"] is True and c8["catalog"] == "~eventhouse"
    assert 'FROM "public"."sensor_latest"' in c8["sql"]

    # 9. Markdown note tile (no SQL)
    c9 = nr.compile_chart_sql("", "markdown", {"markdown": "## Notes"})
    assert c9["sql"] is None

    # 10. Semantic model saved measure resolution
    monkeypatch.setattr(semantic, "measures_of", lambda lh, sc, tb: [
        {"name": "profit_margin", "expression": "SUM(profit) / NULLIF(SUM(sales), 0)", "format": ".1%", "description": "Gross margin"}
    ])
    c10 = nr.compile_chart_sql("lh.model.sales_model_fact", "echarts_timeseries_bar",
                               {"x_axis": "region", "metrics": ["profit_margin"]})
    assert 'SUM(profit) / NULLIF(SUM(sales), 0) AS "profit_margin"' in c10["sql"]
    assert c10["measure_formats"]["profit_margin"] == ".1%"


def test_subquery_rejected_and_cross_filters_applied(fresh_db):
    with pytest.raises(ApiError, match="subquery"):
        nr.compile_chart_sql("lh.dbo.t", "big_number_total",
                             {"metric": "count", "adhoc_filters": [{"expressionType": "SQL", "sqlExpression": "day = (SELECT max(day) FROM t)", "clause": "WHERE"}]})

    # Slicers & cross-filters safely escape quotes and skip non-matching tables/columns
    c = nr.compile_chart_sql(
        "lh.dbo.sales", "echarts_timeseries_bar",
        {"x_axis": "category", "metrics": ["count"]},
        extra_filters=[
            {"table": "lh.dbo.sales", "column": "region", "op": "=", "value": "O'Reilly"},
            {"table": "lh.dbo.other", "column": "nonexistent", "op": "=", "value": "x"},
        ],
        known_cols={"category", "region"},
    )
    assert '"region" = \'O\'\'Reilly\'' in c["sql"]
    assert "nonexistent" not in c["sql"]


def test_reportdefs_roundtrip_and_usage_and_alerts(fresh_db, monkeypatch):
    u = _user()
    did = nr.create_report("ws-1", "Ops", u)
    cid = nr.create_chart(did, "Orders by state", "echarts_timeseries_bar", "lh.dbo.orders",
                          {"x_axis": "state", "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "total"}, "aggregate": "SUM", "label": "Total"}], "row_limit": 10})
    nr.set_refresh(did, 10)

    # Export via reportdefs.export() (zero Superset call!)
    exported, notes = asyncio.run(reportdefs.export("ws-1"))
    assert "Ops" in exported and not notes
    assert exported["Ops"]["settings"]["refresh_frequency"] == 10
    assert "Orders by state" in exported["Ops"]["charts"]

    # Apply to a second workspace (Deployment Pipelines / Git Sync)
    status = asyncio.run(reportdefs.apply(u, "ws-2", "Ops", exported["Ops"]))
    assert status == "added"
    ws2_reports = rpt.linked("ws-2")
    assert len(ws2_reports) == 1
    did2 = ws2_reports[0]["dashboard_id"]
    assert nr.is_native(did2) and len(nr.list_charts(did2)) == 1

    # Update in-place preserves dashboard_id & chart_id
    orig_cid2 = nr.list_charts(did2)[0]["id"]
    status2 = asyncio.run(reportdefs.apply(u, "ws-2", "Ops", exported["Ops"]))
    assert status2 == "updated"
    assert nr.list_charts(did2)[0]["id"] == orig_cid2

    # Governance forms_and_tables bridge
    forms, tbls = nr.forms_and_tables(did)
    assert len(forms) == 1 and tbls[1] == "lh.dbo.orders"
    assert "state" in reportnumbers.columns(forms[0]["form"])

    # Chart Alerts bridge (zero Superset call!)
    from app import lakefiles
    monkeypatch.setattr(lakefiles, "project_of", lambda cat: "ws-1" if cat == "lh" else None)
    q = asyncio.run(chartalerts.query(u, "ws-1", did, cid))
    assert q["lakehouse"] == "lh" and 'FROM "lh"."dbo"."orders"' in q["sql"]

    # Usage tracking (zero Superset call!)
    reportusage.record_open(did, u)
    reportusage.record_open(did, u)
    usage = asyncio.run(reportusage.report("ws-1", names=True))
    assert usage[0]["dash"] == did and usage[0]["opens"] == 2 and usage[0]["who"][0]["name"] == "Alice"


def test_native_report_templates_compile():
    from app.web.common import tpl
    for name in ("report_native.html", "report_native_embed.html", "_report_native_body.html"):
        tpl.env.get_template(name)


def test_temporal_helper_and_ilike_filter_compilation():
    from app.web.report_page import _temporal
    assert _temporal("date") is True
    assert _temporal("timestamp(3) with time zone") is True
    assert _temporal("timestamptz") is True
    assert _temporal("varchar") is False
    assert _temporal("decimal(13,2)") is False

    c = nr.compile_chart_sql(
        "lh.dbo.deals", "echarts_timeseries_bar",
        {
            "x_axis": "region",
            "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Sum amount"}],
            "adhoc_filters": [
                {"expressionType": "SIMPLE", "subject": "customer", "operator": "ILIKE", "comparator": "%acme%", "clause": "WHERE"},
                {"expressionType": "SIMPLE", "subject": "amount", "operator": ">", "comparator": 1000, "clause": "WHERE"},
            ],
        },
    )
    assert 'LOWER(CAST("customer" AS VARCHAR)) LIKE LOWER(\'%acme%\')' in c["sql"]
    assert '"amount" > 1000' in c["sql"]

    # x_axis_sort_asc without explicit x_axis_sort sorts X ascending (e.g. cost-basis buckets)
    c_hist = nr.compile_chart_sql(
        "chain.gold.utxo", "echarts_timeseries_bar",
        {"x_axis": "cost_from_usd", "metrics": ["count"], "x_axis_sort_asc": True},
    )
    assert "ORDER BY 1 ASC" in c_hist["sql"]


def test_pro_bi_features_quarter_combo_daterange_in_csv_pages(fresh_db, monkeypatch):
    # 1. Quarter (P3M) grain + Combo multi-metric + IN comma-separated + Date-range slicer
    c = nr.compile_chart_sql(
        "lh.dbo.deals", "combo",
        {
            "x_axis": "close_date",
            "time_grain_sqla": "P3M",
            "metrics": [
                {"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Revenue"},
                {"expressionType": "SQL", "sqlExpression": "SUM(profit) / NULLIF(SUM(amount), 0)", "label": "Margin"},
            ],
            "adhoc_filters": [
                {"expressionType": "SIMPLE", "subject": "region", "operator": "IN", "comparator": "EMEA, APAC", "clause": "WHERE"},
            ],
        },
        extra_filters=[
            {"table": "lh.dbo.deals", "column": "close_date", "op": ">=", "value": "2026-01-01", "value_type": "date"},
            {"table": "lh.dbo.deals", "column": "close_date", "op": "<=", "value": "2026-12-31", "value_type": "date"},
        ],
    )
    assert "date_trunc('quarter', \"close_date\")" in c["sql"]
    assert '"region" IN (\'EMEA\', \'APAC\')' in c["sql"]
    assert "CAST(\"close_date\" AS DATE) >= DATE '2026-01-01'" in c["sql"]
    assert "CAST(\"close_date\" AS DATE) <= DATE '2026-12-31'" in c["sql"]
    assert c["metrics"] == ["Revenue", "Margin"]

    # 2. Pie other_bucket lifts SQL row limit so tail can fold into "Other"
    cp = nr.compile_chart_sql("lh.dbo.deals", "pie", {"groupby": ["account"], "metric": "count", "row_limit": 5, "other_bucket": True})
    assert cp["limit"] >= 500

    # 3. CSV export honors column_config label overrides and hidden columns
    u = _user()
    did = nr.create_report("ws-1", "Pro Exec", u)
    cid = nr.create_chart(did, "Deals", "table", "lh.dbo.deals", {
        "query_mode": "raw",
        "all_columns": ["internal_id", "account", "amount"],
        "column_config": {
            "internal_id": {"visible": False},
            "account": {"label": "Customer Name"},
            "amount": {"label": "Deal Value (USD)"},
        },
    })
    from app import dlp, services as svc, tenant
    monkeypatch.setattr(tenant, "on", lambda k: True)
    async def _no_dlp(*_a, **_kw):
        return None
    monkeypatch.setattr(dlp, "check_download_now", _no_dlp)
    async def _fake_sql(user, sql, catalog="", limit=1000):
        return ["internal_id", "account", "amount"], [[1, "Acme", 50000]]
    monkeypatch.setattr(svc, "run_sql", _fake_sql)
    fname, raw_csv = asyncio.run(nr.chart_csv(u, "ws-1", did, cid))
    text = raw_csv.decode("utf-8").splitlines()
    assert text[0] == "Customer Name,Deal Value (USD)"
    assert text[1] == "Acme,50000"

    # 4. Multi-page settings & label_colors round-trip through export_definition
    nr.set_settings(did, {
        "pages": [{"id": "p1", "title": "Overview", "chart_ids": [cid]}, {"id": "p2", "title": "Detail", "chart_ids": []}],
        "label_colors": {"Won": "#059669"},
    })
    exp = nr.export_definition(did)
    assert len(exp["settings"]["pages"]) == 2
    assert exp["settings"]["label_colors"]["Won"] == "#059669"


def test_wave4_visuals_funnel_gauge_treemap_bubble_pivot(fresh_db):
    # 1. Funnel (stage conversion)
    cf = nr.compile_chart_sql("lh.dbo.deals", "funnel", {
        "groupby": ["stage"],
        "metric": {"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Pipeline"},
        "row_limit": 10,
    })
    assert 'SELECT "stage" AS "stage", SUM("amount") AS "Pipeline"' in cf["sql"]
    assert "ORDER BY 2 DESC LIMIT 10" in cf["sql"]

    # 2. Gauge (scalar target meter)
    cg = nr.compile_chart_sql("lh.dbo.sla", "gauge", {
        "metric": {"expressionType": "SIMPLE", "column": {"column_name": "on_time_pct"}, "aggregate": "AVG", "label": "On-time %"},
        "gauge_min": 0, "gauge_max": 1, "gauge_target": 0.9,
    })
    assert 'SELECT AVG("on_time_pct") AS "On-time %"' in cg["sql"]
    assert cg["limit"] == 1 and cg["dimensions"] == []

    # 3. 2-level hierarchical Treemap
    ct = nr.compile_chart_sql("lh.dbo.deals", "treemap", {
        "groupby": ["region", "product"],
        "metric": {"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Revenue"},
        "row_limit": 50,
    })
    assert 'SELECT "region" AS "region", "product" AS "product", SUM("amount") AS "Revenue"' in ct["sql"]
    assert "GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 50" in ct["sql"]
    assert ct["dimensions"] == ["region", "product"]

    # 4. True Numeric X-vs-Y Bubble Scatter
    cs = nr.compile_chart_sql("lh.dbo.deals", "echarts_timeseries_scatter", {
        "scatter_mode": "xy",
        "entity": "account",
        "groupby": ["region"],
        "x_metric": {"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Revenue"},
        "y_metric": {"expressionType": "SIMPLE", "column": {"column_name": "profit"}, "aggregate": "SUM", "label": "Profit"},
        "size_metric": {"expressionType": "SIMPLE", "column": {"column_name": "seats"}, "aggregate": "SUM", "label": "Seats"},
        "row_limit": 100,
    })
    assert 'SELECT "account" AS "account", "region" AS "region", SUM("amount") AS "Revenue", SUM("profit") AS "Profit", SUM("seats") AS "Seats"' in cs["sql"]
    assert "GROUP BY 1, 2 ORDER BY 4 DESC LIMIT 100" in cs["sql"]
    assert cs["dimensions"] == ["account", "region"]
    assert cs["metrics"] == ["Revenue", "Profit", "Seats"]

    # 5. Pivot Table with x_axis fallback (smooth visual switching)
    cpv = nr.compile_chart_sql("lh.dbo.deals", "pivot_table_v2", {
        "x_axis": "region",
        "groupby": ["quarter"],
        "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Amount"}],
    })
    assert 'SELECT "region" AS "region", "quarter" AS "quarter", SUM("amount") AS "Amount"' in cpv["sql"]
    assert "GROUP BY 1, 2 ORDER BY 1 ASC, 2 ASC" in cpv["sql"]
