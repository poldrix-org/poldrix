# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "httpx", "mcp==2.3.0", "confluent-kafka>=2.6"]
# ///
"""The four Fabric tutorial replays again, but through the MCP server only (tools/call), the way an
agent would build them. Same notebook code as tests/tutorial_*.py, separate workspaces and
lakehouses ("MCP ..." / "*_mcp"), so the browser-driven replays stay untouched.

    uv run tests/mcp_tutorials.py                  # wwi rti ds dw, in order (dw's cross-database query reads wwi)
    uv run tests/mcp_tutorials.py rti ds           # some of them
    uv run tests/mcp_tutorials.py --skip-pipeline  # reuse loaded data (no copy/notebook runs)
    MCP_TRACE=1 ...                                # print every tool call
"""
import json
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import tutorial_ds as ds  # noqa: E402
import tutorial_dw as dw  # noqa: E402
import tutorial_rti as rti  # noqa: E402
import tutorial_wwi as wwi  # noqa: E402
from mcp_client import Client, ToolFailed, dev_token  # noqa: E402
from studio_e2e import check  # noqa: E402

SKIP_PIPELINE = "--skip-pipeline" in sys.argv
T0 = time.time()


def say(msg):
    print(f"   [{int(time.time() - T0)}s] {msg}", flush=True)


def metric(col, label, agg="SUM"):
    return {"expressionType": "SIMPLE", "column": {"column_name": col}, "aggregate": agg, "label": label}


def cells(pairs, renames):
    out = []
    for kind, src in pairs:
        for a, b in renames.items():
            src = src.replace(a, b)
        out.append({"type": "markdown" if kind == "md" else "code", "source": src})
    return out


def workspace(m: Client, name: str, lakehouses: list[str]) -> dict:
    have = {w["name"]: w for w in m("list_workspaces")["workspaces"]}
    if name not in have:
        r = m("create_workspace", name=name)
        check(f"create_workspace {name!r}", r["pipelines_enabled"] is True, str(r))
    w = m("get_workspace", workspace=name)
    names = {i["name"] for i in w["items"] if i["type"] == "lakehouse"}
    for lh in lakehouses:
        if lh not in names:
            m("create_lakehouse", workspace=name, name=lh)
    w = m("get_workspace", workspace=name)
    check(f"workspace {name!r} with lakehouse(s) {', '.join(lakehouses)}",
          set(lakehouses) <= {i["name"] for i in w["items"] if i["type"] == "lakehouse"})
    return w


def pipeline(m: Client, ws: str, name: str, steps: list[dict]) -> int:
    existing = {p["name"]: p for p in m("list_pipelines", workspace=ws)["pipelines"]}
    if name in existing:
        p = m("update_pipeline", workspace=ws, pipeline=existing[name]["id"], steps=steps)
    else:
        p = m("create_pipeline", workspace=ws, name=name, steps=steps)
    check(f"pipeline {name!r}: {len(p['steps'])} steps", len(p["steps"]) == len(steps), str(p)[:300])
    return p["id"]


def run_and_wait(m: Client, ws: str, pipeline_id: int, minutes=40) -> dict:
    r = m("run_pipeline", workspace=ws, pipeline=pipeline_id, wait_seconds=0)
    say(f"run {r['run_id'][:8]} {r['status']}")
    last = ""
    deadline = time.time() + minutes * 60
    while not r["done"] and time.time() < deadline:
        r = m("get_run", workspace=ws, pipeline=pipeline_id, run_id=r["run_id"], wait_seconds=45, log_lines=3)
        if r["log"] and r["log"][-1] != last:
            last = r["log"][-1]
            say(f"{r['status']}: {last[:150]}")
    check(f"pipeline run {r['status']}", r["status"] == "SUCCESS", json.dumps(r.get("errors") or r["log"], indent=1)[:3000])
    return r


def notebook_run(m: Client, ws: str, notebook: str) -> dict:
    r = m("run_notebook", workspace=ws, notebook=notebook, wait_seconds=45)
    while not r["done"]:
        r = m("get_run", workspace=ws, pipeline=r["pipeline_id"], run_id=r["run_id"], wait_seconds=45)
    return r


def count(m: Client, table: str, lh: str) -> int:
    return m("run_sql", sql=f"SELECT count(*) FROM {table}", lakehouse=lh)["rows"][0][0]


def report(m: Client, ws: str, title: str, lh: str, charts: list[tuple]):
    reps = {r["title"]: r for r in m("list_reports", workspace=ws)["reports"]}
    if title in reps:
        m("delete_report", workspace=ws, report=reps[title]["report_id"])
    rid = m("create_report", workspace=ws, title=title)["report_id"]
    for name, schema, table, viz, params in charts:
        r = m("add_chart", workspace=ws, report=rid, lakehouse=lh, schema=schema, table=table, name=name,
              viz_type=viz, params=params)
        ok = not r["check"].get("error") and (r["check"].get("rows") or 0) > 0
        check(f"chart {name!r} ({viz}): {r['check'].get('rows')} rows", ok, str(r["check"])[:400])
    return rid


# ── 1. Lakehouse end-to-end (Wide World Importers) ──────────────────────
WWI_WS, WWI_LH = "MCP Fabric tutorial", "wwilakehouse_mcp"


def tutorial_wwi(m: Client):
    print("\n== Lakehouse end-to-end (WWI) via MCP")
    workspace(m, WWI_WS, [WWI_LH])
    r = m("upload_file_from_url", lakehouse=WWI_LH, url=wwi.CUSTOMER_CSV, path="dimension_customer.csv")
    check(f"upload_file_from_url -> {r['written']} ({r['size']} bytes)", r["size"] > 1000)
    r = m("load_file_to_table", lakehouse=WWI_LH, path="Files/dimension_customer.csv", schema="dbo",
          table="dimension_customer", mode="overwrite")
    check(f"load_file_to_table -> {r['table']} ({r['rows_loaded']} rows)", r["rows_loaded"] > 0)
    ren = {wwi.LH: WWI_LH, wwi.WS: WWI_WS}
    for name, src in (("01 - Create Delta Tables", wwi.NB1),
                      ("02 - Data Transformation - Business Aggregates", wwi.NB2)):
        r = m("write_notebook", workspace=WWI_WS, notebook=name, cells=cells(src, ren), lakehouse=WWI_LH)
        check(f"write_notebook {r['notebook']!r} ({r['cells']} cells)", r["cells"] == len(src))
    pid = pipeline(m, WWI_WS, "WWI end-to-end", [
        {"kind": "copy", "lakehouse": WWI_LH, "source_url": f"{wwi.BLOB}/WideWorldImportersDW/parquet/full/",
         "target": "Files/wwi-raw-data/full", "mode": "overwrite"},
        {"kind": "notebook", "notebook": "01 - Create Delta Tables.ipynb"},
        {"kind": "notebook", "notebook": "02 - Data Transformation - Business Aggregates.ipynb"}])
    if not SKIP_PIPELINE:
        run_and_wait(m, WWI_WS, pid)
    files = m("list_files", lakehouse=WWI_LH, path="Files/wwi-raw-data/full")["entries"]
    check(f"list_files Files/wwi-raw-data/full: {len(files)} folders", len(files) >= 5)
    tables = {t["name"] for s in m("list_tables", lakehouse=WWI_LH)["schemas"] for t in s["tables"]}
    for t in ("fact_sale", "dimension_city", "dimension_date", "dimension_employee", "dimension_stock_item",
              "dimension_customer", "aggregate_sale_by_date_city", "aggregate_sale_by_date_employee"):
        check(f"table dbo.{t}", t in tables)
    n = count(m, "dbo.fact_sale", WWI_LH)
    check(f"dbo.fact_sale: {n} rows", n > 1_000_000)
    d = m("describe_table", lakehouse=WWI_LH, schema="dbo", table="aggregate_sale_by_date_city", preview_rows=3)
    check("describe_table aggregate_sale_by_date_city", any(c["name"] == "sumofprofit" for c in d["columns"]))
    q = ("SELECT stateprovince, round(sum(sumofprofit)) AS profit FROM dbo.aggregate_sale_by_date_city "
         "GROUP BY 1 ORDER BY 2 DESC LIMIT 5")
    top = m("run_sql", sql=q, lakehouse=WWI_LH)["rows"]
    say(f"top states by profit: {top[:3]}")
    check("run_sql returns numbers", isinstance(top[0][1], (int, float)))
    existing = [i for i in m("get_workspace", workspace=WWI_WS)["items"] if i["type"] == "query" and i["name"] == "Profit by state"]
    r = m("save_query", workspace=WWI_WS, name="Profit by state", sql=q, lakehouse=WWI_LH,
          query_id=existing[0]["query_id"] if existing else 0)
    check("save_query + run_saved_query",
          m("run_saved_query", workspace=WWI_WS, query="Profit by state")["rows"][0][0] == top[0][0])
    report(m, WWI_WS, "WWI sales", WWI_LH, [
        ("Profit by month", "dbo", "aggregate_sale_by_date_city", "echarts_timeseries_line",
         {"x_axis": "date", "time_grain_sqla": "P1M", "metrics": [metric("sumofprofit", "Profit")]}),
        ("Profit by state", "dbo", "aggregate_sale_by_date_city", "echarts_timeseries_bar",
         {"x_axis": "stateprovince", "metrics": [metric("sumofprofit", "Profit")], "orientation": "horizontal",
          "row_limit": 15, "x_axis_sort": "Profit", "x_axis_sort_asc": False, "order_desc": True}),
        ("Sales by territory", "dbo", "aggregate_sale_by_date_city", "pie",
         {"groupby": ["salesterritory"], "metric": metric("sumoftotalincludingtax", "Sales")}),
        ("Sales by employee", "dbo", "aggregate_sale_by_date_employee", "table",
         {"query_mode": "aggregate", "groupby": ["employee"],
          "metrics": [metric("sumoftotalincludingtax", "Sales"), metric("sumofprofit", "Profit")],
          "order_desc": True, "row_limit": 20}),
        ("Total profit", "dbo", "aggregate_sale_by_date_city", "big_number_total", {"metric": metric("sumofprofit", "Profit")}),
    ])
    types = {i["type"] for i in m("get_workspace", workspace=WWI_WS)["items"]}
    check(f"workspace items: {sorted(types)}", {"lakehouse", "notebook", "pipeline", "query", "report"} <= types)


# ── 2. Real-Time Intelligence (London bicycles) ─────────────────────────
RTI_WS, RTI_LH = "MCP Fabric RTI tutorial", "bikes_mcp"
SAMPLE_MINUTES = 30


def tutorial_rti(m: Client):
    print("\n== Real-Time Intelligence via MCP")
    workspace(m, RTI_WS, [RTI_LH])
    m("enable_realtime", workspace=RTI_WS)
    es = m("list_eventstreams", workspace=RTI_WS)
    if not any(t["short"] == "bicycles" for t in es["eventstreams"]):
        m("create_eventstream", workspace=RTI_WS, name="bicycles")
    es = m("list_eventstreams", workspace=RTI_WS)
    bic = next(t for t in es["eventstreams"] if t["short"] == "bicycles")
    if not bic["sample"]:
        m("start_sample", workspace=RTI_WS, eventstream="bicycles", kind="bicycles", minutes=SAMPLE_MINUTES)
    # an event of our own, too (Fabric: custom endpoint source)
    m("send_events", workspace=RTI_WS, eventstream="bicycles", key_field="bikepointid", events=[{
        "bikepointid": "BikePoints_999", "street": "MCP Street, Bloomsbury", "neighbourhood": "Bloomsbury",
        "latitude": 51.52, "longitude": -0.12, "no_bikes": 3, "no_empty_docks": 9,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}])
    time.sleep(3)
    peek = m("peek_events", workspace=RTI_WS, eventstream="bicycles", count=5)["events"]
    check(f"peek_events: {len(peek)} events", peek and "BikePoints_" in peek[-1])
    objs = m("list_eventstreams", workspace=RTI_WS)["eventhouse_objects"]
    if "tutorialtable" not in objs["tables"]:
        m("ingest_eventstream", workspace=RTI_WS, eventstream="bicycles", table="tutorialtable", columns=rti.COLS)
    time.sleep(8)
    r = m("eventhouse_sql", workspace=RTI_WS, sql="SELECT * FROM tutorialtable LIMIT 10")
    check(f"eventhouse_sql take 10: {r['row_count']} rows", r["row_count"] > 0)
    r = m("eventhouse_sql", workspace=RTI_WS,
          sql="SELECT neighbourhood, count(*) AS n FROM tutorialtable GROUP BY 1 ORDER BY 2 DESC")
    check("summarize count() by neighbourhood", any(row[0] == "Bloomsbury" for row in r["rows"]), str(r)[:300])
    if "bikes_latest" not in objs["materialized views"]:
        m("eventhouse_sql", workspace=RTI_WS, sql="""CREATE MATERIALIZED VIEW bikes_latest AS
SELECT bikepointid, street, neighbourhood, latitude, longitude, no_bikes, no_empty_docks, timestamp,
       no_empty_docks - no_bikes AS bikes_to_be_filled,
       CASE WHEN no_empty_docks - no_bikes > 0 THEN 'Bikes to be filled' ELSE 'Remove some bikes' END AS action
FROM (SELECT *, row_number() OVER (PARTITION BY bikepointid ORDER BY timestamp DESC) AS rn FROM tutorialtable) t
WHERE rn = 1""")
    time.sleep(3)
    n = m("eventhouse_sql", workspace=RTI_WS, sql="SELECT count(*) FROM bikes_latest")["rows"][0][0]
    check(f"materialized view bikes_latest: {n} bike points", 15 <= n <= 25)
    if "bikes_latest_to_rt_bikes" not in m("list_eventstreams", workspace=RTI_WS)["eventhouse_objects"]["sinks"]:
        m("sink_to_lakehouse", workspace=RTI_WS, source="bikes_latest", lakehouse=RTI_LH, target="rt.bikes",
          mode="upsert", primary_key="bikepointid")
    n = 0
    for _ in range(24):
        try:
            n = count(m, "rt.bikes", RTI_LH)
        except ToolFailed:
            n = 0
        if n:
            break
        time.sleep(5)
    check(f"lakehouse table rt.bikes is fed ({n} bike points)", n > 0)
    rid = report(m, RTI_WS, "London bikes (real-time)", RTI_LH, [
        ("Bikes by neighbourhood", "rt", "bikes", "echarts_timeseries_bar",
         {"x_axis": "neighbourhood", "metrics": [metric("no_bikes", "Bikes")], "row_limit": 20}),
        ("Bike points", "rt", "bikes", "table",
         {"query_mode": "raw", "all_columns": ["street", "neighbourhood", "no_bikes", "no_empty_docks", "action",
                                               "timestamp"], "row_limit": 50}),
        ("Bikes to be filled", "rt", "bikes", "big_number_total",
         {"metric": {"expressionType": "SQL", "label": "Bikes to bring",
                     "sqlExpression": "SUM(CASE WHEN bikes_to_be_filled > 0 THEN bikes_to_be_filled ELSE 0 END)"},
          "subheader": "across bike points with more empty docks than bikes"}),
        ("Bike points needing bikes", "rt", "bikes", "big_number_total",
         {"metric": {"expressionType": "SQL", "label": "Bike points",
                     "sqlExpression": "COUNT(CASE WHEN bikes_to_be_filled > 0 THEN 1 END)"},
          "subheader": "with more empty docks than bikes"}),
    ])
    m("set_report_refresh", workspace=RTI_WS, report=rid, seconds=10)
    pls = {p["name"]: p for p in m("list_pipelines", workspace=RTI_WS)["pipelines"]}
    if "Empty bike point" in pls:
        m("delete_pipeline", workspace=RTI_WS, pipeline=pls["Empty bike point"]["id"])
    a = m("create_alert", workspace=RTI_WS, name="Empty bike point", lakehouse=RTI_LH, schedule="",
          sql="SELECT street, neighbourhood, no_bikes FROM rt.bikes WHERE no_bikes = 0",
          webhook="http://poldrix-test-hook:8080/bikes")
    run_and_wait(m, RTI_WS, a["id"], minutes=5)
    types = {i["type"] for i in m("get_workspace", workspace=RTI_WS)["items"]}
    check(f"workspace items: {sorted(types)}", {"eventstream", "eventhouse", "alert", "report", "lakehouse"} <= types)


# ── 3. Data Science (bank churn) ────────────────────────────────────────
DS_WS, DS_LH, DS_MODEL = "MCP Fabric DS tutorial", "churnlakehouse_mcp", "churn-model-mcp"


def tutorial_ds(m: Client):
    print("\n== Data Science via MCP")
    workspace(m, DS_WS, [DS_LH])
    m("set_environment", workspace=DS_WS, requirements="lightgbm>=4.5\nimbalanced-learn>=0.13")
    check("environment", "lightgbm" in m("get_environment", workspace=DS_WS)["requirements"])
    if not any(e["name"] == ds.EXP for e in m("list_experiments", workspace=DS_WS)["experiments"]):
        m("create_experiment", workspace=DS_WS, name=ds.EXP)
    ren = {ds.LH: DS_LH, f"'{ds.MODEL}'": f"'{DS_MODEL}'", f"models:/{ds.MODEL}/": f"models:/{DS_MODEL}/",
           f'workspace="{ds.WS}"': f'workspace="{DS_WS}"'}
    names = []
    for name, src in ds.NOTEBOOKS.items():
        m("write_notebook", workspace=DS_WS, notebook=name, cells=cells(src, ren), lakehouse=DS_LH)
        names.append(name)
    nb = m("read_notebook", workspace=DS_WS, notebook=names[2])
    check("read_notebook: train notebook uses the MCP model name", any(DS_MODEL in c["source"] for c in nb["cells"]))
    # notebook-by-notebook first (an agent's edit-run loop), then the whole pipeline
    if not SKIP_PIPELINE:
        r = notebook_run(m, DS_WS, names[0])
        check(f"run_notebook {names[0]!r}: {r['status']}", r["status"] == "SUCCESS", str(r.get("errors"))[:1500])
        out = m("get_run_notebook", workspace=DS_WS, pipeline=r["pipeline_id"], run_id=r["run_id"], notebook=names[0])
        check("get_run_notebook shows the cell output", any("bytes" in c["output"] for c in out["cells"]), str(out)[:500])
        f = m("list_files", lakehouse=DS_LH, path="churn/raw")["entries"]
        check("Files/churn/raw/churn.csv", any(e["name"] == "churn.csv" for e in f))
        # a deliberate error: run_notebook must hand back the failing cell
        m("write_notebook", workspace=DS_WS, notebook="scratch", lakehouse=DS_LH,
          cells=[{"type": "code", "source": "print('hello')"}, {"type": "code", "source": "1 / 0"}])
        r = notebook_run(m, DS_WS, "scratch")
        errs = r.get("errors") or []
        check("a failing notebook reports its cell + error", r["status"] == "FAILURE" and errs
              and "ZeroDivisionError" in json.dumps(errs), json.dumps(r)[:800])
        m("delete_workspace_file", workspace=DS_WS, name="scratch.ipynb")
        m("delete_pipeline", workspace=DS_WS, pipeline=r["pipeline_id"])
        pid = pipeline(m, DS_WS, "Churn model", [{"kind": "notebook", "notebook": n} for n in names])
        run_and_wait(m, DS_WS, pid, minutes=20)
    for t in ("df_clean", "df_test", "df_pred_results"):
        n = count(m, f"dbo.{t}", DS_LH)
        check(f"dbo.{t}: {n} rows", n > 0)
    acc = m("run_sql", lakehouse=DS_LH, sql="SELECT round(avg(CASE WHEN exited = predictions THEN 1.0 ELSE 0 END), 3) "
                                            "FROM dbo.df_pred_results")["rows"][0][0]
    say(f"scoring accuracy {acc}")
    check("predictions look like a model's (accuracy > 0.7)", acc > 0.7)
    exps = m("list_experiments", workspace=DS_WS)
    check("registered model listed", any(x["name"] == DS_MODEL for x in exps["models"]), str(exps)[:400])
    runs = m("list_ml_runs", workspace=DS_WS, experiment=ds.EXP)["runs"]
    best = max((r["metrics"].get("test_f1", 0) for r in runs), default=0)
    check(f"list_ml_runs: {len(runs)} runs, best test_f1 {best:.3f}", len(runs) >= 2 and best > 0.5)
    report(m, DS_WS, "Bank churn predictions", DS_LH, [
        ("Predicted churners", "dbo", "df_pred_results", "big_number_total", {"metric": metric("predictions", "Predicted churn")}),
        ("Churn by age", "dbo", "df_pred_results", "echarts_timeseries_bar",
         {"x_axis": "age", "metrics": [metric("exited", "Actual"), metric("predictions", "Predicted")], "row_limit": 100}),
        ("Products vs churn", "dbo", "df_pred_results", "echarts_timeseries_bar",
         {"x_axis": "numofproducts", "metrics": [metric("exited", "Actual"), metric("predictions", "Predicted")]}),
    ])
    types = {i["type"] for i in m("get_workspace", workspace=DS_WS)["items"]}
    check(f"workspace items: {sorted(types)}", {"experiment", "model", "environment", "notebook", "report"} <= types)


# ── 4. Data Warehouse ───────────────────────────────────────────────────
DW_WS, DW_LH = "MCP Fabric DW tutorial", "wideworldimporters_mcp"


def tutorial_dw(m: Client):
    print("\n== Data Warehouse via MCP")
    workspace(m, DW_WS, [DW_LH])
    pid = pipeline(m, DW_WS, "Load Wide World Importers", [
        {"kind": "copy", "lakehouse": DW_LH, "source_url": f"{dw.SRC}/dimension_city.parquet",
         "target": "dbo.dimension_city", "mode": "overwrite"},
        {"kind": "copy", "lakehouse": DW_LH, "source_url": f"{dw.SRC}/fact_sale.parquet",
         "target": "dbo.fact_sale", "mode": "overwrite"},
        {"kind": "sql", "lakehouse": DW_LH, "sql": dw.AGG}])
    if not SKIP_PIPELINE:
        run_and_wait(m, DW_WS, pid, minutes=30)
    for t in ("dimension_city", "fact_sale", "aggregate_sale_by_city"):
        n = count(m, f"dbo.{t}", DW_LH)
        check(f"dbo.{t}: {n} rows", n > 0)
    sql = lambda q: m("run_sql", sql=q, lakehouse=DW_LH)  # noqa: E731
    sql("UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore'")
    time.sleep(2)
    ts = sql("SELECT CAST(current_timestamp AS varchar)")["rows"][0][0]
    time.sleep(2)
    sql("UPDATE dbo.dimension_city SET salesterritory = 'Tutorial' WHERE city = 'Bazemore'")
    now = sql("SELECT DISTINCT salesterritory FROM dbo.dimension_city WHERE city = 'Bazemore'")["rows"]
    then = sql(f"SELECT DISTINCT salesterritory FROM dbo.dimension_city FOR TIMESTAMP AS OF TIMESTAMP '{ts}' "
               "WHERE city = 'Bazemore'")["rows"]
    check(f"time travel: now {now}, as of {ts[:19]} {then}", now == [["Tutorial"]] and then == [["Southeast"]])
    sql("UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore'")
    sql("CREATE OR REPLACE TABLE dbo.dimension_city_clone AS SELECT * FROM dbo.dimension_city")
    check("table copy (clone)", count(m, "dbo.dimension_city_clone", DW_LH) == count(m, "dbo.dimension_city", DW_LH))
    r = sql("SELECT w.salesterritory, round(w.profit) AS warehouse_profit, round(l.profit) AS lakehouse_profit "
            "FROM (SELECT salesterritory, sum(sumofprofit) profit FROM dbo.aggregate_sale_by_city GROUP BY 1) w "
            f"JOIN (SELECT salesterritory, sum(sumofprofit) profit FROM {WWI_LH}.dbo.aggregate_sale_by_date_city "
            "GROUP BY 1) l ON w.salesterritory = l.salesterritory ORDER BY 2 DESC LIMIT 3")
    say(f"cross-database: {r['rows']}")
    check("cross-database query with the MCP tutorial lakehouse", r["row_count"] == 3)
    q = ("SELECT salesterritory, round(sum(sumofprofit)) AS profit FROM dbo.aggregate_sale_by_city "
         "GROUP BY 1 ORDER BY 2 DESC")
    if not any(i["type"] == "query" for i in m("get_workspace", workspace=DW_WS)["items"]):
        m("save_query", workspace=DW_WS, name="Profit by territory", sql=q, lakehouse=DW_LH)
    report(m, DW_WS, "Wide World Importers sales", DW_LH, [
        ("Profit by territory", "dbo", "aggregate_sale_by_city", "pie",
         {"groupby": ["salesterritory"], "metric": metric("sumofprofit", "Profit")}),
        ("Top cities", "dbo", "aggregate_sale_by_city", "table",
         {"query_mode": "aggregate", "groupby": ["city", "stateprovince"], "metrics": [metric("sumofprofit", "Profit")],
          "order_desc": True, "row_limit": 15}),
    ])


ALL = {"wwi": tutorial_wwi, "rti": tutorial_rti, "ds": tutorial_ds, "dw": tutorial_dw}


def main():
    names = [a for a in sys.argv[1:] if not a.startswith("--")] or list(ALL)
    m = Client(dev_token())
    check(f"MCP session as {m('whoami')['username']}, {len(m.tools())} tools", True)
    for n in names:
        t = time.time()
        ALL[n](m)
        print(f"   {n}: done in {int(time.time() - t)}s")
    print(f"\nAll done in {int(time.time() - T0)}s, {m.calls} tool calls.")


if __name__ == "__main__":
    main()
