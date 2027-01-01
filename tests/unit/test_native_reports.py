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

    # 2. Monthly Line over time (Lakehouse tour) — H9 orders DESC to keep newest rows then reverses in Python
    c2 = nr.compile_chart_sql("lh.dbo.sales", "echarts_timeseries_line",
                              {"x_axis": "order_date", "time_grain_sqla": "P1M",
                               "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "profit"}, "aggregate": "SUM", "label": "Profit"}]})
    assert "date_trunc('month', \"order_date\")" in c2["sql"]
    assert "ORDER BY 1 DESC" in c2["sql"] and c2["reverse_rows"] is True

    # 3. Stacked Bar with groupby + adhoc SQL filter (Release 2027.01 Monday Revenue Review)
    c3 = nr.compile_chart_sql("lh.dbo.deals", "echarts_timeseries_bar",
                              {"x_axis": "close_date", "time_grain_sqla": "P1M", "groupby": ["region"], "stack": "Stack",
                               "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Net revenue"}],
                               "adhoc_filters": [{"expressionType": "SQL", "sqlExpression": "stage = 'Won'", "clause": "WHERE"}]})
    assert 'WHERE (stage = \'Won\')' in c3["sql"]
    assert 'GROUP BY 1, 2' in c3["sql"]

    # 4. Pie chart (H9: fetches limit+1 to detect truncation)
    c4 = nr.compile_chart_sql("lh.dbo.sales", "pie",
                              {"groupby": ["territory"], "metric": "count", "row_limit": 10})
    assert 'GROUP BY 1 ORDER BY 2 DESC LIMIT 11' in c4["sql"] and c4["limit"] == 10

    # 5. Raw table with order_by_cols (Realtime London bikes tour)
    c5 = nr.compile_chart_sql("lh.rt.bikes", "table",
                              {"query_mode": "raw", "all_columns": ["station", "no_bikes"],
                               "order_by_cols": ['["no_bikes", false]'], "row_limit": 50})
    assert 'SELECT "station", "no_bikes" FROM "lh"."rt"."bikes" ORDER BY "no_bikes" DESC LIMIT 51' == c5["sql"]

    # 6. Aggregate table with 2-level groupby (Warehouse Top cities)
    c6 = nr.compile_chart_sql("lh.dbo.agg", "table",
                              {"query_mode": "aggregate", "groupby": ["city", "state"],
                               "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "profit"}, "aggregate": "SUM", "label": "Profit"}],
                               "order_desc": True, "row_limit": 15})
    assert 'GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 16' in c6["sql"]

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
    text = raw_csv.decode("utf-8-sig").splitlines()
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
    assert "ORDER BY 2 DESC LIMIT 11" in cf["sql"]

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
    assert "GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 51" in ct["sql"]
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
    assert "GROUP BY 1, 2 ORDER BY 4 DESC LIMIT 101" in cs["sql"]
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


def test_peer_review_security_types_sqlglot_and_accuracy(fresh_db, monkeypatch):
    """Regression suite covering Claude's peer-review findings: B1, B2, B3, H2, H3, H4, H5, H7, H9, M1, M2, M3, M5, M10."""
    import json as _json
    import math
    u = _user()

    # B3: Typed SQL filters for timestamp period range, DATE, and integer columns
    c_b3 = nr.compile_chart_sql(
        "lh.dbo.orders", "echarts_timeseries_bar",
        {"x_axis": "region", "metrics": ["count"]},
        extra_filters=[
            {"table": "lh.dbo.orders", "column": "ts", "op": "=", "value": "2026-01-01T00:00:00", "grain": "P1M"},
            {"table": "lh.dbo.orders", "column": "order_date", "op": "=", "value": "2026-01-15"},
            {"table": "lh.dbo.orders", "column": "yr", "op": "=", "value": "2026"},
            {"table": "lh.dbo.orders", "column": "missing_col", "op": "=", "value": "foo"},
        ],
        known_cols={"region": "varchar", "ts": "timestamp(3)", "order_date": "date", "yr": "integer"},
    )
    assert "TIMESTAMP '2026-01-01 00:00:00'" in c_b3["sql"]
    assert "TIMESTAMP '2026-02-01 00:00:00'" in c_b3["sql"]
    assert "LIKE '2026-01-01T" not in c_b3["sql"]
    assert '"order_date" = DATE \'2026-01-15\'' in c_b3["sql"]
    assert '"yr" = 2026' in c_b3["sql"]
    assert c_b3["skipped_filters"] == ["missing_col"]  # M5

    # M1: sqlglot AST blocks (TABLE other) and comment-injected FROM bypasses
    with pytest.raises(ApiError, match="subquery|Invalid"):
        nr.compile_chart_sql("lh.dbo.t", "big_number_total", {
            "metric": {"expressionType": "SQL", "sqlExpression": "max(salary) FROM hr.pay.staff --", "label": "Leak"}
        })
    with pytest.raises(ApiError, match="(?i)subquer|invalid"):
        nr.compile_chart_sql("lh.dbo.t", "big_number_total", {
            "metric": "count",
            "adhoc_filters": [{"expressionType": "SQL", "sqlExpression": "id IN (TABLE other_tbl)", "clause": "WHERE"}],
        })

    # Unknown viz_type & invalid row_limit rejected cleanly
    with pytest.raises(ApiError, match="Unsupported chart type"):
        nr.compile_chart_sql("lh.dbo.t", "word_cloud", {})
    with pytest.raises(ApiError, match="row_limit"):
        nr.compile_chart_sql("lh.dbo.t", "table", {"row_limit": "not-a-number"})

    # H7: NaN / Infinity converted safely to None -> valid JSON
    assert nr._json_val(float("nan")) is None
    assert nr._json_val(float("inf")) is None
    assert nr._json_val(decimal.Decimal("NaN")) is None
    assert _json.dumps([nr._json_val(float("nan")), nr._json_val(decimal.Decimal("12.34"))], allow_nan=False) == "[null, 12.34]"

    # M2 + M3: CSV export neutralizes Excel formulas, adds UTF-8 BOM, and preserves 18-digit Decimal precision
    did = nr.create_report("ws-1", "Finance", u)
    cid = nr.create_chart(did, "Ledger", "table", "lh.dbo.ledger", {"query_mode": "raw", "all_columns": ["note", "amt"]})
    from app import dlp, services as svc, tenant
    monkeypatch.setattr(tenant, "on", lambda k: True)
    async def _no_dlp(*_a, **_kw):
        return None
    monkeypatch.setattr(dlp, "check_download_now", _no_dlp)
    async def _fake_sql(user, sql, catalog="", limit=1000):
        return ["note", "amt"], [["=CMD|' /C calc'!A0", decimal.Decimal("12345678901234567.89")]]
    monkeypatch.setattr(svc, "run_sql", _fake_sql)
    _, raw_bytes = asyncio.run(nr.chart_csv(u, "ws-1", did, cid))
    assert raw_bytes.startswith(b"\xef\xbb\xbf")
    lines = raw_bytes.decode("utf-8-sig").splitlines()
    assert lines[1].startswith("'=CMD")
    assert "12345678901234567.89" in lines[1]

    # H3 + H4: Multi-page report WITH a markdown tile exports by chart name and remaps IDs cleanly on apply
    note_id = nr.create_chart(did, "Exec Note", "markdown", "", {"markdown": "## Summary"})
    nr.set_settings(did, {
        "pages": [
            {"id": "p1", "title": "Overview", "chart_ids": [cid]},
            {"id": "p2", "title": "Notes", "chart_ids": [note_id]},
        ]
    })
    exported, notes = asyncio.run(reportdefs.export("ws-1"))
    assert "Finance" in exported and not notes
    assert exported["Finance"]["settings"]["pages"][0]["chart_names"] == ["Ledger"]
    assert exported["Finance"]["settings"]["pages"][1]["chart_names"] == ["Exec Note"]
    reportdefs.check(exported["Finance"])  # H4: markdown tile with table="" passes check!
    st = asyncio.run(reportdefs.apply(u, "ws-2", "Finance", exported["Finance"]))
    assert st == "added"
    ws2_did = rpt.linked("ws-2")[0]["dashboard_id"]
    ws2_rpt = nr.get_report(ws2_did)
    ws2_by_name = {c["name"]: c["id"] for c in ws2_rpt["charts"]}
    assert ws2_rpt["settings"]["pages"][0]["chart_ids"] == [ws2_by_name["Ledger"]]
    assert ws2_rpt["settings"]["pages"][1]["chart_ids"] == [ws2_by_name["Exec Note"]]

    # H2: Server-side drill-down works for viewers (both temporal & 2-level category)
    drill_chart = {
        "id": 1, "name": "Rev", "viz_type": "echarts_timeseries_bar", "table_ref": "lh.dbo.deals",
        "params": {"x_axis": "region", "groupby": ["account"], "drill_down": True, "metrics": ["count"]},
    }
    drilled, d_extra = nr.apply_drill(drill_chart, [{"col": "region", "val": "EMEA"}])
    assert drilled["params"]["x_axis"] == "account"
    assert d_extra == [{"table": "lh.dbo.deals", "column": "region", "op": "=", "value": "EMEA"}]

    # B1: configured_filter_pairs & allowed_filter_columns scope shared reports strictly
    nr.set_settings(did, {"filters": [{"table": "~eventhouse.public.metrics", "column": "region", "label": "Region"}]})
    assert ("~eventhouse.public.metrics", "region") in nr.configured_filter_pairs(did)
    assert ("~eventhouse.public.secret", "email") not in nr.configured_filter_pairs(did)
    assert "region" in nr.allowed_filter_columns(did)
    assert "email" not in nr.allowed_filter_columns(did)

    # B2: Subscriber one-time ticket mint -> redeem -> report-scoped cookie -> single-use enforced
    from app import subs
    monkeypatch.setattr(subs, "granted", lambda sub: sub == "sub-alice")
    async def _fake_tok(sub):
        import base64
        p = base64.urlsafe_b64encode(_json.dumps({"sub": sub, "preferred_username": "alice", "name": "Alice"}).encode()).decode().rstrip("=")
        return f"hdr.{p}.sig"
    monkeypatch.setattr(subs, "token_of", _fake_tok)
    t_url = asyncio.run(nr.subscriber_ticket("sub-alice", "ws-1", did))
    assert f"/embed/w/ws-1/report/{did}?t=" in t_url and "all_pages=1" in t_url
    tok_val = t_url.split("?t=")[1].split("&")[0]
    redeemed_u, sub_sid = asyncio.run(nr.redeem_subscriber_ticket(tok_val, "ws-1", did))
    assert redeemed_u.sub == "sub-alice"
    # Second redemption fails (one-time)
    with pytest.raises(ApiError, match="expired"):
        asyncio.run(nr.redeem_subscriber_ticket(tok_val, "ws-1", did))
    # Cookie works ONLY for (ws-1, did), NEVER for another report!
    assert asyncio.run(nr.subscriber_user_from_cookie(sub_sid, "ws-1", did)).sub == "sub-alice"
    assert asyncio.run(nr.subscriber_user_from_cookie(sub_sid, "ws-1", did + 1)) is None
    assert asyncio.run(nr.subscriber_user_from_cookie(sub_sid, "ws-2", did)) is None

    # H5: Converter explicitly refuses unsupported Superset constructs instead of silently losing them
    with pytest.raises(ApiError, match="HAVING"):
        nr._validate_convertible({"charts": {"C": {"type": "table", "table": "lh.s.t", "params": {
            "adhoc_filters": [{"clause": "HAVING", "expressionType": "SQL", "sqlExpression": "count(*) > 5"}]
        }}}, "settings": {}})
    with pytest.raises(ApiError, match="time range"):
        nr._validate_convertible({"charts": {"C": {"type": "table", "table": "lh.s.t", "params": {"time_range": "Last week"}}}, "settings": {}})
    with pytest.raises(ApiError, match="unsupported visual type"):
        nr._validate_convertible({"charts": {"C": {"type": "word_cloud", "table": "lh.s.t", "params": {}}}, "settings": {}})

    # M10: Deleting the newest report NEVER reuses its dashboard_id
    d_new = nr.create_report("ws-1", "Temp Report", u)
    nr.delete_reports([d_new])
    db.x("delete from reports where dashboard_id=?", d_new)
    d_after = nr.create_report("ws-1", "Next Report", u)
    assert d_after > d_new

    # H9: Time chart truncation keeps NEWEST rows in chronological order
    async def _many_dates(user, sql, catalog="", limit=1000):
        # Simulate ORDER BY 1 DESC LIMIT 4 returning newest 4 months (2026-12 down to 2026-09)
        return ["m", "v"], [["2026-12-01", 40], ["2026-11-01", 30], ["2026-10-01", 20], ["2026-09-01", 10]]
    monkeypatch.setattr(svc, "run_sql", _many_dates)
    res_t = asyncio.run(nr.run_chart_query(u, "ws-1", {
        "viz_type": "echarts_timeseries_line", "table_ref": "lh.dbo.s",
        "params": {"x_axis": "m", "time_grain_sqla": "P1M", "metrics": ["count"], "row_limit": 3},
    }))
    assert res_t["truncated"] is True
    assert [r[0] for r in res_t["rows"]] == ["2026-10-01", "2026-11-01", "2026-12-01"]


def test_compiled_sql_executes_accurately_on_real_sql_engine(fresh_db):
    """Execute compiled SQL (typed timestamp period range, DATE, INTEGER, multi-metric, newest-row ordering)
    directly on DuckDB and compare exact numbers against known ground truth (B3, H9)."""
    import duckdb
    con = duckdb.connect(":memory:")
    con.execute("CREATE SCHEMA dbo")
    con.execute("CREATE TABLE dbo.orders (ts TIMESTAMP, order_date DATE, yr INTEGER, region VARCHAR, amount DOUBLE)")
    con.execute("""
        INSERT INTO dbo.orders VALUES
        (TIMESTAMP '2026-01-10 09:30:00', DATE '2026-01-10', 2026, 'EMEA', 100.0),
        (TIMESTAMP '2026-01-22 14:15:00', DATE '2026-01-22', 2026, 'APAC', 250.0),
        (TIMESTAMP '2026-02-05 11:00:00', DATE '2026-02-05', 2026, 'EMEA', 400.0),
        (TIMESTAMP '2025-01-15 08:00:00', DATE '2025-01-15', 2025, 'EMEA', 999.0)
    """)

    # 1. Clicking Jan 2026 period on TIMESTAMP column matches ONLY the 2 Jan 2026 rows (350.0 total!)
    c1 = nr.compile_chart_sql(
        "memory.dbo.orders", "echarts_timeseries_bar",
        {"x_axis": "region", "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Total"}]},
        extra_filters=[{"table": "memory.dbo.orders", "column": "ts", "op": "=", "value": "2026-01-01T00:00:00", "grain": "P1M"}],
        known_cols={"ts": "timestamp(3)", "order_date": "date", "yr": "integer", "region": "varchar", "amount": "double"},
    )
    rows1 = con.execute(c1["sql"]).fetchall()
    assert dict(rows1) == {"APAC": 250.0, "EMEA": 100.0}

    # 2. Filtering on INTEGER yr='2026' (string from UI) + DATE order_date='2026-02-05' executes with zero type error!
    c2 = nr.compile_chart_sql(
        "memory.dbo.orders", "big_number_total",
        {"metric": {"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Total"}},
        extra_filters=[
            {"table": "memory.dbo.orders", "column": "yr", "op": "=", "value": "2026"},
            {"table": "memory.dbo.orders", "column": "order_date", "op": "=", "value": "2026-02-05"},
        ],
        known_cols={"ts": "timestamp(3)", "order_date": "date", "yr": "integer", "region": "varchar", "amount": "double"},
    )
    assert con.execute(c2["sql"]).fetchall() == [(400.0,)]

    # 3. Time-series query with row_limit=2 keeps the 2 NEWEST months (Jan 2026 & Feb 2026, NOT 2025!)
    c3 = nr.compile_chart_sql(
        "memory.dbo.orders", "echarts_timeseries_line",
        {"x_axis": "ts", "time_grain_sqla": "P1M", "row_limit": 2,
         "metrics": [{"expressionType": "SIMPLE", "column": {"column_name": "amount"}, "aggregate": "SUM", "label": "Total"}]},
    )
    raw3 = con.execute(c3["sql"]).fetchall()
    assert len(raw3) == 3  # limit+1 detected truncation!
    kept3 = list(reversed(raw3[:c3["limit"]]))
    assert [(r[0].strftime("%Y-%m"), r[1]) for r in kept3] == [("2026-01", 350.0), ("2026-02", 400.0)]

    # 4. Fix 4 (B3): Fractional seconds & timezone offsets preserved and match exact timestamp rows
    con.execute("CREATE TABLE dbo.events (ts TIMESTAMP, label VARCHAR)")
    con.execute("INSERT INTO dbo.events VALUES (TIMESTAMP '2026-01-01 10:00:00.123456', 'hit'), (TIMESTAMP '2026-01-01 10:00:00', 'miss')")
    c4 = nr.compile_chart_sql(
        "memory.dbo.events", "table",
        {"query_mode": "raw", "all_columns": ["label"]},
        extra_filters=[{"table": "memory.dbo.events", "column": "ts", "op": "=", "value": "2026-01-01T10:00:00.123456"}],
        known_cols={"ts": "timestamp(6)", "label": "varchar"},
    )
    assert "TIMESTAMP '2026-01-01 10:00:00.123456'" in c4["sql"]
    assert con.execute(c4["sql"]).fetchall() == [("hit",)]
    assert nr._typed_lit("2026-01-01T10:00:00.500+02:00", "timestamp(3) with time zone") == "TIMESTAMP '2026-01-01 10:00:00.500+02:00'"
    assert nr._typed_lit("2026-01-01T10:00:00.25Z", "timestamp with time zone") == "TIMESTAMP '2026-01-01 10:00:00.25+00:00'"


def test_peer_review_round2_fixes(fresh_db, monkeypatch):
    """Regression suite for all 4 required fixes + smaller items from reporting-peer-review2.md."""
    import importlib.util
    from pathlib import Path

    # Fix 1 (B1): Temporal drill-down ignores arbitrary `col` from request and uses chart's own time axis
    time_chart = {
        "id": 7, "name": "Orders", "viz_type": "echarts_timeseries_line", "table_ref": "~eventhouse.public.t",
        "params": {"x_axis": "order_date", "time_grain_sqla": "P1M", "drill_down": True, "metrics": ["count"]},
    }
    drilled, d_extra = nr.apply_drill(time_chart, [{"col": "birth_date", "val": "1980-05-01", "nextGrain": "P1D"}])
    assert d_extra == [{"table": "~eventhouse.public.t", "column": "order_date", "op": "=", "value": "1980-05-01", "grain": "P1M"}]
    compiled = nr.compile_chart_sql(
        drilled["table_ref"], drilled["viz_type"], drilled["params"],
        extra_filters=d_extra, known_cols={"order_date": "date", "birth_date": "date"},
    )
    assert "birth_date" not in compiled["sql"]
    assert '"order_date" >= DATE \'1980-05-01\'' in compiled["sql"]

    # Fix 2 (H8): OpenMetadata sync raises on Studio outage (never returns []) & uses https://<domain> (not studio.<domain>)
    monkeypatch.setenv("POLDRIX_DOMAIN", "example.poldrix.org")
    monkeypatch.setenv("OPENMETADATA_SYNC_SECRET", "sync-secret")
    sync_path = Path(__file__).resolve().parents[2] / "images" / "metadata" / "sync.py"
    spec = importlib.util.spec_from_file_location("poldrix_om_sync_test", sync_path)
    om_sync = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(om_sync)

    class _FailResp:
        ok = False
        status_code = 503
        text = "starting up"
    monkeypatch.setattr(om_sync.requests, "get", lambda *a, **k: _FailResp())
    with pytest.raises(RuntimeError, match="503"):
        om_sync._native_reports()

    captured_puts = []
    class _OkResp:
        ok = True
        status_code = 200
    monkeypatch.setattr(om_sync.requests, "put", lambda url, **k: (captured_puts.append((url, k.get("json"))), _OkResp())[1])
    om_sync.sync_native_reports("tok", [{"id": 100001, "project_id": "ws-1", "title": "Exec", "charts": [{"id": 5, "name": "KPI"}]}])
    assert len(captured_puts) == 2
    assert captured_puts[0][1]["sourceUrl"] == "https://example.poldrix.org/w/ws-1/report/100001"
    assert captured_puts[1][1]["sourceUrl"] == "https://example.poldrix.org/w/ws-1/report/100001"

    # Fix 3 (H5): Strict allowlist refuses unsupported transforms, unsupported grains, and MARKDOWN/TABS layout blocks
    base_chart = {"type": "echarts_timeseries_line", "table": "lh.s.t", "params": {"x_axis": "d", "metrics": ["count"]}}
    for bad_key, bad_val in (
        ("time_compare", ["1 year ago"]),
        ("rolling_type", "mean"),
        ("contributionMode", "row"),
        ("percent_metrics", ["count"]),
        ("resample_rule", "1D"),
        ("timeseries_limit_metric", "count"),
        ("time_grain_sqla", "PT5M"),
    ):
        with pytest.raises(ApiError, match="unsupported"):
            nr._validate_convertible({
                "charts": {"C": {**base_chart, "params": {**base_chart["params"], bad_key: bad_val}}},
                "layout": {}, "settings": {},
            })
    for bad_layout in ("MARKDOWN", "TABS"):
        with pytest.raises(ApiError, match=bad_layout):
            nr._validate_convertible({
                "charts": {"C": base_chart},
                "layout": {"NODE-1": {"type": bad_layout, "id": "NODE-1"}},
                "settings": {},
            })
    # Clean chart with supported params passes!
    assert nr._validate_convertible({
        "charts": {"C": {**base_chart, "params": {**base_chart["params"], "time_grain_sqla": "P1M", "show_values": True}}},
        "layout": {"ROOT_ID": {"type": "ROOT"}, "ROW-1": {"type": "ROW"}, "CHART-1": {"type": "CHART"}},
        "settings": {},
    }) == []

    # Cross-table same column name with non-temporal type skips temporal filter cleanly instead of erroring
    c_skip = nr.compile_chart_sql(
        "lh.dbo.other", "big_number_total", {"metric": "count"},
        extra_filters=[{"table": "lh.dbo.orders", "column": "period", "op": "=", "value": "2026-01-01T00:00:00", "grain": "P1M"}],
        known_cols={"period": "varchar"},
    )
    assert "WHERE" not in c_skip["sql"]
    assert c_skip["skipped_filters"] == ["period"]

    # Drilled CSV exports drilled query
    u = _user()
    did = nr.create_report("ws-1", "DrillTest", u)
    cid = nr.create_chart(did, "Rev", "echarts_timeseries_bar", "lh.dbo.deals", {
        "x_axis": "region", "groupby": ["account"], "drill_down": True, "metrics": ["count"],
    })
    from app import dlp, services as svc, tenant
    monkeypatch.setattr(tenant, "on", lambda k: True)
    async def _no_dlp(*_a, **_kw): return None
    monkeypatch.setattr(dlp, "check_download_now", _no_dlp)
    seen_sql = []
    async def _cap_sql(user, sql, catalog="", limit=1000):
        seen_sql.append(sql)
        return ["account", "count"], [["Acme", 3]]
    monkeypatch.setattr(svc, "run_sql", _cap_sql)
    async def _desc(user, *parts):
        return [{"name": "region", "type": "varchar"}, {"name": "account", "type": "varchar"}]
    monkeypatch.setattr(svc, "describe", _desc)
    _, raw_csv = asyncio.run(nr.chart_csv(u, "ws-1", did, cid, drill=[{"col": "region", "val": "EMEA"}]))
    assert '"region" = \'EMEA\'' in seen_sql[0]
    assert "Acme,3" in raw_csv.decode("utf-8-sig")


def test_peer_review_round3_fixes(tmp_path, monkeypatch):
    """Covers peer review round 3 fixes:
    1) M6 optimistic concurrency on BOTH layout and chart saves (rename-then-move, two quick moves,
       two editors racing on same chart, and 409 returning fresh spec for clean UI reload)
    2) Converter accepts harmless Superset editor defaults while refusing stack=Expand/Stream and extra HEADER blocks
    3) Date filter on a text column of its own table still works; only cross-table non-temporal filters are skipped.
    """
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app import auth, reports as rpt
    from app.web import report_page

    u = _user()
    did = nr.create_report("ws-1", "M6 Test Report", u)
    c1 = nr.create_chart(did, "Chart One", "markdown", "", {"markdown": "hello"})
    c2 = nr.create_chart(did, "Chart Two", "markdown", "", {"markdown": "world"})

    async def _allow_writer(*_a, **_kw): return True
    monkeypatch.setattr(report_page, "_writer", _allow_writer)
    monkeypatch.setattr(rpt, "linked", lambda pid: [{"dashboard_id": did, "title": "M6 Test Report"}] if pid == "ws-1" else [])

    app = FastAPI()
    app.include_router(report_page.router)
    app.dependency_overrides[auth.current_user] = lambda: u
    client = TestClient(app)

    spec0 = nr.report_spec_for_ui(did, "ws-1")
    t0 = spec0["updated_at"]
    assert t0 is not None

    # 1a. Rename a chart on its card, then move a card (one person -> 200 then 200!)
    r_ren = client.put(
        f"/w/ws-1/report/{did}/charts/{c1}",
        json={"name": "Chart One Renamed", "expected_updated_at": t0},
    )
    assert r_ren.status_code == 200, r_ren.text
    d_ren = r_ren.json()
    t1 = d_ren["spec"]["updated_at"]
    assert t1 > t0
    assert d_ren["chart"]["name"] == "Chart One Renamed"

    r_move1 = client.put(
        f"/w/ws-1/report/{did}/layout",
        json={
            "rows": [[{"chart_id": c2, "width": 6, "height": 50}, {"chart_id": c1, "width": 6, "height": 50}]],
            "expected_updated_at": t1,
        },
    )
    assert r_move1.status_code == 200, r_move1.text
    t2 = r_move1.json()["spec"]["updated_at"]
    assert t2 > t1

    # 1b. Second quick move chained with fresh t2 -> 200; stale t1 -> 409 with latest spec!
    r_move2 = client.put(
        f"/w/ws-1/report/{did}/layout",
        json={
            "rows": [[{"chart_id": c1, "width": 12, "height": 50}], [{"chart_id": c2, "width": 12, "height": 50}]],
            "expected_updated_at": t2,
        },
    )
    assert r_move2.status_code == 200, r_move2.text
    t3 = r_move2.json()["spec"]["updated_at"]
    assert t3 > t2

    r_stale_move = client.put(
        f"/w/ws-1/report/{did}/layout",
        json={
            "rows": [[{"chart_id": c2, "width": 12, "height": 50}]],
            "expected_updated_at": t1,
        },
    )
    assert r_stale_move.status_code == 409
    assert r_stale_move.json()["spec"]["updated_at"] == pytest.approx(t3)

    # 1c. Two people editing the same chart -> second save with stale timestamp gets 409 + fresh spec, no overwrite!
    r_ed_a = client.put(
        f"/w/ws-1/report/{did}/charts/{c1}",
        json={"name": "Editor A Title", "expected_updated_at": t3},
    )
    assert r_ed_a.status_code == 200
    t4 = r_ed_a.json()["spec"]["updated_at"]

    r_ed_b = client.put(
        f"/w/ws-1/report/{did}/charts/{c1}",
        json={"name": "Editor B Overwrite", "expected_updated_at": t3},
    )
    assert r_ed_b.status_code == 409
    assert r_ed_b.json()["spec"]["updated_at"] == pytest.approx(t4)
    assert nr.get_chart(did, c1)["name"] == "Editor A Title"

    # 1d. Add chart with stale timestamp -> 409
    r_add_stale = client.post(
        f"/w/ws-1/report/{did}/charts",
        json={"name": "Late Note", "viz_type": "markdown", "params": {"markdown": "x"}, "expected_updated_at": t3},
    )
    assert r_add_stale.status_code == 409

    # 2. Converter: harmless Superset defaults accepted; Expand/Stream stack & extra HEADER refused
    base_chart = {"type": "echarts_timeseries_line", "table": "lh.s.t", "params": {"x_axis": "d", "metrics": ["count"]}}
    assert nr._validate_convertible({
        "charts": {"C": {
            **base_chart,
            "params": {
                **base_chart["params"],
                "rolling_type": "None",
                "comparison_type": "values",
                "forecastEnabled": False,
                "forecastPeriods": 10,
                "forecastInterval": 0.8,
                "opacity": 0.2,
                "time_compare": [],
                "stack": "Stack",
            },
        }},
        "layout": {"ROOT_ID": {"type": "ROOT"}, "HEADER_ID": {"type": "HEADER"}, "ROW-1": {"type": "ROW"}},
        "settings": {},
    }) == []

    for bad_stack in ("Expand", "Stream"):
        with pytest.raises(ApiError, match="stack mode"):
            nr._validate_convertible({
                "charts": {"C": {**base_chart, "params": {**base_chart["params"], "stack": bad_stack}}},
                "layout": {}, "settings": {},
            })

    with pytest.raises(ApiError, match="extra HEADER"):
        nr._validate_convertible({
            "charts": {"C": base_chart},
            "layout": {"HEADER_ID": {"type": "HEADER"}, "HEADER-section": {"type": "HEADER"}},
            "settings": {},
        })

    # 3. Date filter on a text column of its OWN table works; cross-table text column is skipped
    same_tbl = nr.compile_chart_sql(
        "lh.dbo.events", "big_number_total", {"metric": "count"},
        extra_filters=[{"table": "lh.dbo.events", "column": "event_day", "op": ">=", "value": "2026-01-01", "value_type": "date"}],
        known_cols={"event_day": "varchar"},
    )
    assert "CAST(\"event_day\" AS DATE) >= DATE '2026-01-01'" in same_tbl["sql"]
    assert same_tbl["skipped_filters"] == []

    cross_tbl = nr.compile_chart_sql(
        "lh.dbo.other", "big_number_total", {"metric": "count"},
        extra_filters=[{"table": "lh.dbo.events", "column": "event_day", "op": ">=", "value": "2026-01-01", "value_type": "date"}],
        known_cols={"event_day": "varchar"},
    )
    assert "WHERE" not in cross_tbl["sql"]
    assert cross_tbl["skipped_filters"] == ["event_day"]

    # 4. OpenMetadata sync: Superset workflow disables markDeletedDashboards & markDeletedCharts,
    #    and failed PUT in sync_native_reports raises so sync_round skips reconcile()
    import importlib.util
    from pathlib import Path
    monkeypatch.setenv("POLDRIX_DOMAIN", "example.poldrix.org")
    monkeypatch.setenv("OPENMETADATA_SYNC_SECRET", "sync-secret")
    monkeypatch.setenv("OPS_CLIENT_SECRET", "ops-secret")
    monkeypatch.setenv("SUPERSET_DB_PASSWORD", "ss-pass")
    monkeypatch.setenv("KAFKA_ADMIN_PASSWORD", "kf-pass")
    sync_path = Path(__file__).resolve().parents[2] / "images" / "metadata" / "sync.py"
    spec_mod = importlib.util.spec_from_file_location("poldrix_om_sync_r3", sync_path)
    om_sync = importlib.util.module_from_spec(spec_mod)
    spec_mod.loader.exec_module(om_sync)

    class _BadPut:
        ok = False
        status_code = 500
        text = "om error"
    monkeypatch.setattr(om_sync.requests, "put", lambda *a, **k: _BadPut())
    with pytest.raises(RuntimeError, match="500"):
        om_sync.sync_native_reports("tok", [{"id": 100001, "project_id": "ws-1", "title": "Exec", "charts": []}])

    seen_wf = {}
    reconcile_called = []
    monkeypatch.setattr(om_sync, "token", lambda *a, **k: "tok")
    monkeypatch.setattr(om_sync, "sub_of", lambda *a, **k: "scanner")
    monkeypatch.setattr(om_sync, "name_in_lakekeeper", lambda *a, **k: None)
    monkeypatch.setattr(om_sync, "grant_describe", lambda *a, **k: None)
    monkeypatch.setattr(om_sync, "_retype", lambda *a, **k: None)
    monkeypatch.setattr(om_sync, "workflow", lambda kind, name, cfg, tok, flt=None: (seen_wf.setdefault(name, flt), "SUCCESS")[1])
    monkeypatch.setattr(om_sync, "_native_reports", lambda: [{"id": 100001, "project_id": "ws-1", "title": "Exec", "charts": []}])
    monkeypatch.setattr(om_sync, "reconcile", lambda *a, **k: reconcile_called.append(True))
    monkeypatch.setattr(om_sync, "search_cleanup", lambda *a, **k: None)
    om_sync.sync_round()
    assert seen_wf["reports"] == {"markDeletedDashboards": False, "markDeletedCharts": False}
    assert reconcile_called == []  # failed PUT skipped reconcile!


def test_raw_table_adhoc_sql_column():
    """Migrated Superset raw tables may contain SQL dict expressions in all_columns."""
    compiled = nr.compile_chart_sql(
        "wwi.gold.customer_360",
        "table",
        {
            "query_mode": "raw",
            "all_columns": [
                "customer_name",
                {
                    "expressionType": "SQL",
                    "label": "delivery_address",
                    "sqlExpression": "concat_ws(', ', address_line_1, city)",
                },
            ],
            "row_limit": 25,
        },
    )
    assert '"customer_name", concat_ws(\', \', address_line_1, city) AS "delivery_address"' in compiled["sql"]
    assert compiled["dimensions"] == ["customer_name", "delivery_address"]


def test_scatter_raw_high_density_and_publication_params():
    """High-density raw scatter plots support up to MAX_SCATTER_ROWS (50k) without GROUP BY
    and preserve publication craft params (canvas_theme, annotations, source_note, bounds)."""
    params = {
        "scatter_mode": "xy",
        "scatter_raw": True,
        "entity": "name",
        "groupby": ["category"],
        "x_metric": "event_year",
        "y_metric": "mean_alt_km",
        "row_limit": 50000,
        "log_axis": True,
        "x_min": 1956,
        "x_max": 2028,
        "y_min": 150,
        "y_max": 50000,
        "y_axis_suffix": " km",
        "point_size": 2.8,
        "point_opacity": 0.56,
        "canvas_theme": "obsidian",
        "source_note": "Source: GCAT",
        "annotations": [{"x": 1958.21, "y": 2234.5, "label": "Vanguard I"}],
    }
    compiled = nr.compile_chart_sql("showcase.orbital.objects", "scatter", params)
    assert "GROUP BY" not in compiled["sql"]
    assert 'ORDER BY 3 ASC LIMIT 50001' in compiled["sql"]
    assert compiled["limit"] == 50000
    assert compiled["dimensions"] == ["name", "category"]
    assert compiled["metrics"] == ["event_year", "mean_alt_km"]

    # Non-scatter charts remain capped at MAX_ROWS (10,000)
    bar = nr.compile_chart_sql("showcase.orbital.objects", "bar", {
        "x_axis": "category", "metrics": ["count"], "row_limit": 50000,
    })
    assert bar["limit"] == nr.MAX_ROWS

    # Converter allowlist preserves all publication scatter params
    assert nr._validate_convertible({
        "charts": {"S": {"type": "scatter", "table": "showcase.orbital.objects", "params": params}},
        "layout": {},
        "settings": {},
    }) == []


def _superset_def(params, **chart):
    return {"charts": {"Orders": {"type": "table", "table": "lh.dbo.orders", "params": {"groupby": ["region"], "metrics": ["count"], **params}, "query": [{}], **chart}},
            "layout": {}, "settings": {}, "columns": {"lh.dbo.orders": {"region": "varchar"}}}


def test_a_superset_report_never_loses_a_filter_on_its_way_in(fresh_db, monkeypatch):
    """Deployed, restored or copied to where it isn't yet: native when that shows the same, else a Superset report as before"""
    u, went = _user(), []

    class S:
        def __init__(self, user):
            went.append("superset")
            raise ApiError("stop here")
    monkeypatch.setattr(rpt, "Superset", S)
    monkeypatch.setattr(reportdefs.lakefiles, "project_of", lambda c: "ws-1")
    last30 = {"adhoc_filters": [{"expressionType": "SIMPLE", "subject": "day", "operator": "TEMPORAL_RANGE", "comparator": "Last 30 days", "clause": "WHERE"}]}
    having = {"adhoc_filters": [{"expressionType": "SQL", "sqlExpression": "sum(x) > 100", "clause": "HAVING"}]}
    for p in (last30, having, {"time_range": "Last week"}):
        with pytest.raises(ApiError, match="stop here"):
            asyncio.run(reportdefs.apply(u, "ws-1", "Orders", _superset_def(p)))
        assert went.pop() == "superset" and not rpt.linked("ws-1")
    plain = _superset_def({"adhoc_filters": [{**last30["adhoc_filters"][0], "comparator": "No filter"}]})
    plain["settings"] = {"filters": [{"filterType": "filter_select", "name": "Region", "targets": [{"table": "lh.dbo.orders", "column": {"name": "region"}}]}]}
    assert asyncio.run(reportdefs.apply(u, "ws-1", "Orders", plain)) == "added" and not went
    did = rpt.linked("ws-1")[0]["dashboard_id"]
    assert nr.is_native(did) and nr.get_report(did)["settings"]["filters"][0]["column"] == "region"          # (and its dashboard filter works)
    with pytest.raises(ApiError, match="Cannot convert"):                                                     # (over a native one: refused, not half of it)
        asyncio.run(reportdefs.apply(u, "ws-1", "Orders", _superset_def(having)))
    back = nr.export_definition(did)
    assert not reportdefs.from_superset(back) and asyncio.run(reportdefs.apply(u, "ws-1", "Orders", back)) == "updated"


def test_a_filter_the_engine_cant_apply_is_an_error():
    for f, msg in (({"clause": "HAVING", "expressionType": "SQL", "sqlExpression": "sum(x) > 1"}, "HAVING"),
                   ({"expressionType": "SIMPLE", "subject": "d", "operator": "TEMPORAL_RANGE", "comparator": "Last week"}, "time range")):
        with pytest.raises(ApiError, match=msg):
            nr.compile_chart_sql("lh.dbo.t", "table", {"groupby": ["a"], "adhoc_filters": [f]})
    assert "WHERE" not in nr.compile_chart_sql("lh.dbo.t", "table", {"groupby": ["a"], "adhoc_filters": [
        {"expressionType": "SIMPLE", "subject": "d", "operator": "TEMPORAL_RANGE", "comparator": "No filter"}]})["sql"]


def test_heatmaps_and_pivots_by_month():
    types = {"order_date": "date", "region": "varchar"}
    heat = {"x_axis": "order_date", "groupby": ["region"], "metric": "count", "time_grain_sqla": "P1M"}
    for known in (types, None):
        got = nr.compile_chart_sql("lh.dbo.t", "heatmap_v2", heat, known_cols=known)
        assert "date_trunc('month', \"order_date\")" in got["sql"] and "date_trunc('month', \"region\")" not in got["sql"] and got["grained"] == ["order_date"]
    assert "date_trunc" not in nr.compile_chart_sql("lh.dbo.t", "heatmap_v2", {**heat, "x_axis": "region", "groupby": ["kind"]}, known_cols=types)["sql"]
    got = nr.compile_chart_sql("lh.dbo.t", "pivot_table_v2", {"groupbyRows": ["region"], "groupbyColumns": ["order_date"], "metrics": ["count"], "time_grain_sqla": "P1Y"}, known_cols=types)
    assert "date_trunc('year', \"order_date\")" in got["sql"] and got["grained"] == ["order_date"]


def test_rows_laid_out_by_hand_stay(fresh_db):
    u = _user()
    did = nr.create_report("ws-1", "Mixed", u)
    m = {"metric": "count"}
    ids = {n: nr.create_chart(did, n, "big_number_total" if n.startswith("KPI") else "table", "lh.dbo.t", m) for n in ("KPI A", "bar A", "KPI B", "bar B", "other")}
    pos = nr.get_report(did)["layout"]
    key = {(n.get("meta") or {}).get("chartId"): k for k, n in pos.items() if isinstance(n, dict) and n.get("type") == "CHART"}
    for k in [k for k in pos["GRID_ID"]["children"]]:
        del pos[k]
    pos["GRID_ID"]["children"] = []
    for i, names in enumerate((("KPI A", "bar A"), ("KPI B", "bar B"), ("other",))):
        pos[f"ROW-{i}"] = {"type": "ROW", "id": f"ROW-{i}", "children": [key[ids[n]] for n in names], "parents": ["ROOT_ID", "GRID_ID"], "meta": {}}
        pos["GRID_ID"]["children"].append(f"ROW-{i}")
    nr.set_layout(did, pos)
    rows = lambda: [[c["chart_id"] for c in r] for r in nr.layout_rows(did)]      # noqa: E731
    by_hand = [[ids["KPI A"], ids["bar A"]], [ids["KPI B"], ids["bar B"]]]
    assert rows() == [*by_hand, [ids["other"]]]
    nr.delete_chart(did, ids["other"])
    assert rows() == by_hand
    new = nr.create_chart(did, "new", "table", "lh.dbo.t", m)
    assert rows()[:2] == by_hand and [new] in rows()                                # (the new one beside no tiles)


def test_two_charts_of_one_name_restored_in_place(fresh_db):
    u = _user()
    did = nr.create_report("ws-1", "Twice", u)
    a = nr.create_chart(did, "Sales", "table", "lh.dbo.t", {"groupby": ["a"]})
    b = nr.create_chart(did, "Sales", "table", "lh.dbo.t", {"groupby": ["b"]})
    d = nr.export_definition(did)
    for _ in range(2):
        nr.apply_definition(u, "ws-1", "Twice", d)
        assert {c["id"]: c["params"]["groupby"] for c in nr.list_charts(did)} == {a: ["a"], b: ["b"]}
    del d["charts"]["Sales (2)"]
    nr.apply_definition(u, "ws-1", "Twice", d)
    assert [c["id"] for c in nr.list_charts(did)] == [a]


def test_an_alert_on_a_chart_with_a_date_filter(fresh_db, monkeypatch):
    did = nr.create_report("ws-1", "Dated", _user())
    cid = nr.create_chart(did, "Orders", "table", "lh.dbo.t", {"groupby": ["region"], "metrics": ["count"], "adhoc_filters": [
        {"expressionType": "SIMPLE", "subject": "order_date", "operator": ">=", "comparator": "2026-01-01", "clause": "WHERE"}]})

    async def cols(user, pid, ref):
        return {"order_date": "date", "region": "varchar"}
    monkeypatch.setattr(nr, "_table_columns", cols)
    monkeypatch.setattr(chartalerts.lakefiles, "project_of", lambda c: "ws-1")
    sql = asyncio.run(chartalerts._query(_user(), "ws-1", did, cid))["sql"]
    assert "DATE '2026-01-01'" in sql


def test_a_native_definition_never_goes_through_superset(fresh_db, monkeypatch):
    from app import recycle
    recycle.init()
    u, went = _user(), []

    class S:
        def __init__(self, user):
            went.append("superset")
            raise ApiError("stop here")
    monkeypatch.setattr(rpt, "Superset", S)
    did = nr.create_report("ws-a", "Orders", u)
    db.x("insert into native_charts (dashboard_id, name, viz_type, table_ref, params_json, created_at, updated_at) values (?,?,?,?,?,1,1)",
         did, "Rows", "table", "lh.dbo.orders", '{"groupby": ["region"]}')
    d = nr.export_definition(did)
    monkeypatch.setattr(config, "REPORTS_ENGINE", "superset")
    assert asyncio.run(reportdefs.apply(u, "ws-b", "Orders", d)) == "added" and not went          # (native there too)
    assert nr.is_native(rpt.linked("ws-b")[0]["dashboard_id"])
    rpt.link("ws-c", 7, "Orders", u)                                                                # (a Superset report)
    with pytest.raises(ApiError, match="Convert the one here first"):
        asyncio.run(reportdefs.apply(u, "ws-c", "Orders", d))
    assert not went
    with pytest.raises(ApiError, match="Convert the one here first"):                                # (also without charts yet)
        asyncio.run(reportdefs.apply(u, "ws-c", "Orders", nr.export_definition(nr.create_report("ws-a", "Empty", u))))
    plain = reportdefs.text_of({"css": "", "position": "{}", "metadata": "{}", "datasets": [
        {"id": 3, "name": "lh.dbo.orders", "sql": 'SELECT * FROM "lh"."dbo"."orders"', "database": "Lakehouses", "columns": {"region": "varchar"}}],
        "charts": [{"id": 1, "name": "All", "type": "big_number_total", "dataset": 3, "params": '{"metric": "count"}', "query_context": None}]})
    assert plain["columns"] == {} and reportdefs.from_superset(plain) and not reportdefs.from_native(plain)
    old = {"charts": {}, "layout": {"M": {"type": "MARKDOWN"}}, "settings": {}, "columns": {}}        # (a text from before this was said)
    assert not reportdefs.from_native(old)
    by_hand = {"charts": {"Rows": {"type": "table", "table": "lh.dbo.orders", "params": {"groupby": ["region"]}}}}
    assert not reportdefs.from_native(by_hand)


def test_readers_get_no_report_definitions_from_the_tools(fresh_db, monkeypatch):
    from app import appguides, dataroles, mcp_server as m
    appguides.init()
    u = _user()
    did = nr.create_report("ws-r", "Orders", u)
    role = ["reader"]

    async def ws(ref):
        return {"project-id": "ws-r"}

    async def role_of(user, pid):
        return role[0]
    monkeypatch.setattr(m, "_ws", ws)
    monkeypatch.setattr(m, "me", lambda: u)
    monkeypatch.setattr(dataroles, "role_of", role_of)
    for call in (lambda: m.list_reports("w"), lambda: m.get_report("w", did), lambda: m.report_embed_code("w", did)):
        with pytest.raises(m.ToolError, match="viewer role"):
            asyncio.run(call())
    async def access(user, pid):
        return True, False

    async def read(*a, **k):
        return b"{}"

    async def diff(*a, **k):
        return []
    monkeypatch.setattr(m.nbstore, "access", access)
    monkeypatch.setattr(m.localgit, "read", read)
    monkeypatch.setattr(m.localgit, "diff", diff)
    with pytest.raises(m.ToolError, match="viewer role"):                                            # (nor as it was)
        asyncio.run(m.history_commit("w", "abc", "reports/Orders.json"))
    assert asyncio.run(m.history_commit("w", "abc", "queries/q.sql"))["text"] == "{}"
    role[0] = "viewer"
    assert asyncio.run(m.list_reports("w"))["reports"] and asyncio.run(m.get_report("w", did))


def test_an_expression_the_eventhouse_reads_otherwise_is_refused():
    from app import nativereports as nr
    for bad in ("/* /* */ 1 -- */ (SELECT max(x) FROM t)\n + 0", r"E'a\'' || (SELECT 1) || '", "$$ ' $$ || (SELECT 1) || $$ ' $$", "1 -- \r + (SELECT 1)"):
        with pytest.raises(nr.ApiError):
            nr._assert_safe_expr(bad, "metric")
    for good in ("sum(x) /* net */", "sum(case when a = '/* /* $$ -- ' then 1 end)", 'max("E")', "count(*) -- rows\n + 0"):
        nr._assert_safe_expr(good, "metric")


def test_a_rules_color_is_a_color():
    from app import nativereports as nr
    look = lambda c: nr.look_problem({"conditional_formatting": [{"column": "a", "colorScheme": c}]})                # noqa: E731
    assert not any(look(c) for c in ("#dc2626", "red", "rgb(1, 2, 3)", "hsl(10deg 50% 50% / 0.5)", "var(--danger)"))
    assert "is a color" in look("red;position:fixed;background:url(https://x/)") and "is a color" in look("url(https://x/)")
