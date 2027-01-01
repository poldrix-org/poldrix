# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "confluent-kafka>=2.6"]
# ///
"""Microsoft Fabric's "Lakehouse end-to-end scenario" tutorial, replayed on Poldrix.

https://learn.microsoft.com/fabric/data-engineering/tutorial-lakehouse-introduction
(Wide World Importers): the same steps, the same public sample data, the tutorial's notebook
code nearly verbatim (only the first cell, which attaches the default lakehouse, is ours).

  1. workspace + lakehouse "wwilakehouse"
  2. upload dimension_customer.csv to Files, "Load to table"
  3. a pipeline: Copy data (Azure Blob folder -> Files/wwi-raw-data/full), then the two notebooks
       01 - Create Delta Tables, 02 - Data Transformation - Business Aggregates
  4. query the SQL endpoint; a saved SQL query
  5. a report (Superset dashboard) on the aggregate tables

Runs as the dev fixture user (poldrix-dev). Idempotent: re-running reuses what exists.

    uv run tests/tutorial_wwi.py [--share-with "<display name>"] [--skip-pipeline]
"""
import argparse
import html
import json
import re
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent))
from studio_e2e import STUDIO, Ctx, check  # noqa: E402

WS, LH = "Fabric tutorial", "wwilakehouse"
BLOB = "https://fabrictutorialdata.blob.core.windows.net/sampledata"
CUSTOMER_CSV = f"{BLOB}/WideWorldImportersDW/tables/dimension_customer.csv"

ATTACH = f'import poldrix\nspark = poldrix.lakehouse("{LH}").spark()   # Fabric: the attached default lakehouse'

NB1 = [
    ("md", "# 01 - Create Delta Tables\nFrom the Fabric lakehouse tutorial: load the raw parquet "
           "files from `Files/wwi-raw-data` into lakehouse tables."),
    ("code", ATTACH),
    ("code", 'spark.conf.set("spark.sql.parquet.vorder.enabled", "true")\n'
             'spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")\n'
             'spark.conf.set("spark.microsoft.delta.optimizeWrite.binSize", "1073741824")'),
    ("code", "from pyspark.sql.functions import col, year, month, quarter\n\n"
             "table_name = 'fact_sale'\n\n"
             "df = spark.read.format(\"parquet\").load('Files/wwi-raw-data/full/fact_sale_1y_full')\n"
             "df = df.withColumn('Year', year(col(\"InvoiceDateKey\")))\n"
             "df = df.withColumn('Quarter', quarter(col(\"InvoiceDateKey\")))\n"
             "df = df.withColumn('Month', month(col(\"InvoiceDateKey\")))\n\n"
             "df.write.mode(\"overwrite\").format(\"delta\").partitionBy(\"Year\",\"Quarter\")"
             ".save(\"Tables/\" + table_name)"),
    ("code", "from pyspark.sql.types import *\n\n"
             "def loadFullDataFromSource(table_name):\n"
             "    df = spark.read.format(\"parquet\").load('Files/wwi-raw-data/full/' + table_name)\n"
             "    df.write.mode(\"overwrite\").format(\"delta\").save(\"Tables/\" + table_name)\n\n"
             "full_tables = [\n    'dimension_city',\n    'dimension_date',\n    'dimension_employee',\n"
             "    'dimension_stock_item'\n]\n\n"
             "for table in full_tables:\n    loadFullDataFromSource(table)"),
]

NB2 = [
    ("md", "# 02 - Data Transformation - Business Aggregates\nFrom the Fabric lakehouse tutorial."),
    ("code", ATTACH),
    ("code", f'df_fact_sale = spark.read.table("{LH}.fact_sale")\n'
             f'df_dimension_date = spark.read.table("{LH}.dimension_date")\n'
             f'df_dimension_city = spark.read.table("{LH}.dimension_city")'),
    ("code", 'sale_by_date_city = df_fact_sale.alias("sale") \\\n'
             '.join(df_dimension_date.alias("date"), df_fact_sale.InvoiceDateKey == df_dimension_date.Date, "inner") \\\n'
             '.join(df_dimension_city.alias("city"), df_fact_sale.CityKey == df_dimension_city.CityKey, "inner") \\\n'
             '.select("date.Date", "date.CalendarMonthLabel", "date.Day", "date.ShortMonth", "date.CalendarYear", '
             '"city.City", "city.StateProvince", "city.SalesTerritory", "sale.TotalExcludingTax", "sale.TaxAmount", '
             '"sale.TotalIncludingTax", "sale.Profit")\\\n'
             '.groupBy("date.Date", "date.CalendarMonthLabel", "date.Day", "date.ShortMonth", "date.CalendarYear", '
             '"city.City", "city.StateProvince", "city.SalesTerritory")\\\n'
             '.sum("sale.TotalExcludingTax", "sale.TaxAmount", "sale.TotalIncludingTax", "sale.Profit")\\\n'
             '.withColumnRenamed("sum(TotalExcludingTax)", "SumOfTotalExcludingTax")\\\n'
             '.withColumnRenamed("sum(TaxAmount)", "SumOfTaxAmount")\\\n'
             '.withColumnRenamed("sum(TotalIncludingTax)", "sumoftotalincludingtax")\\\n'
             '.withColumnRenamed("sum(Profit)", "sumofprofit")\\\n'
             '.orderBy("date.Date", "city.StateProvince", "city.City")\n\n'
             'sale_by_date_city.write.mode("overwrite").format("delta").option("overwriteSchema", "true")'
             '.save("Tables/aggregate_sale_by_date_city")'),
    ("code", "%%sql\nCREATE OR REPLACE TEMPORARY VIEW sale_by_date_employee\nAS\nSELECT\n"
             "       DD.Date, DD.CalendarMonthLabel\n , DD.Day, DD.ShortMonth Month, CalendarYear Year\n"
             "      ,DE.PreferredName, DE.Employee\n      ,SUM(FS.TotalExcludingTax) SumOfTotalExcludingTax\n"
             "      ,SUM(FS.TaxAmount) SumOfTaxAmount\n      ,SUM(FS.TotalIncludingTax) SumOfTotalIncludingTax\n"
             "      ,SUM(Profit) SumOfProfit \n"
             f"FROM {LH}.fact_sale FS\nINNER JOIN {LH}.dimension_date DD ON FS.InvoiceDateKey = DD.Date\n"
             f"INNER JOIN {LH}.dimension_Employee DE ON FS.SalespersonKey = DE.EmployeeKey\n"
             "GROUP BY DD.Date, DD.CalendarMonthLabel, DD.Day, DD.ShortMonth, DD.CalendarYear, "
             "DE.PreferredName, DE.Employee\nORDER BY DD.Date ASC, DE.PreferredName ASC, DE.Employee ASC"),
    ("code", 'sale_by_date_employee = spark.sql("SELECT * FROM sale_by_date_employee")\n'
             'sale_by_date_employee.write.mode("overwrite").format("delta").option("overwriteSchema", "true")'
             '.save("Tables/aggregate_sale_by_date_employee")'),
]


def notebook(cells):
    def cell(kind, src):
        if kind == "md":
            return {"cell_type": "markdown", "metadata": {}, "source": src}
        return {"cell_type": "code", "metadata": {}, "source": src, "outputs": [], "execution_count": None}
    return {"nbformat": 4, "nbformat_minor": 5,
            "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"},
                         "poldrix": {"workspace": WS, "lakehouse": LH}},
            "cells": [cell(k, s) for k, s in cells]}


def plain(h):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--share-with", help="add this person (display name) as workspace admin")
    ap.add_argument("--skip-pipeline", action="store_true")
    ap.add_argument("--rebuild-report", action="store_true", help="delete and recreate the dashboard")
    a = ap.parse_args()
    t0 = time.time()
    c = Ctx(dev=True)
    c.lh = LH
    c.login(c.s, f"{STUDIO}/login", c.user)

    # 1. workspace + lakehouse
    def find_ws():
        m = re.search(r'href="/w/([0-9a-f-]{36})"[^>]*>(?:(?!</a>).)*?' + re.escape(WS) + "<",
                      c.s.get(f"{STUDIO}/workspaces").text, re.S)
        return m.group(1) if m else None
    c.pid = find_ws()
    if not c.pid:
        c.s.post(f"{STUDIO}/workspaces", data={"name": WS})
        c.pid = find_ws()
    check(f"workspace {WS!r}", bool(c.pid))
    W = f"{STUDIO}/w/{c.pid}"
    if f"/lh/{LH}" not in c.s.get(W).text:
        r = c.s.post(f"{W}/lakehouses", data={"name": LH})
        check("create lakehouse", r.ok, plain(r.text)[:300])
    check(f"lakehouse {LH} listed", f"/lh/{LH}" in c.s.get(W).text)
    if a.share_with:
        c.s.post(f"{W}/members", data={"email": a.share_with, "role": "admin"})     # their email
        check(f"shared with {a.share_with}", a.share_with in c.s.get(f"{W}/settings").text)
    c.s.post(f"{W}/pipelines/enable")

    # 2. Files upload + Load to table (tutorial-build-lakehouse)
    hx = {"HX-Request": "true"}
    csv = requests.get(CUSTOMER_CSV, timeout=120).content
    r = c.s.post(f"{W}/lh/{LH}/files/upload", data={"path": ""}, headers=hx,
                 files={"files": ("dimension_customer.csv", csv)})
    check("upload dimension_customer.csv to Files", "Uploaded" in r.text, plain(r.text)[:300])
    r = c.s.post(f"{W}/lh/{LH}/files/load", headers=hx, data={
        "path": "dimension_customer.csv", "schema": "dbo", "table": "dimension_customer", "mode": "overwrite"})
    check("Load to table -> dbo.dimension_customer", "HX-Redirect" in r.headers, plain(r.text)[:400])
    n = c.count("dbo.dimension_customer")
    check(f"dimension_customer has rows ({n})", bool(n))

    # notebooks in the workspace (shared with every member)
    tok = c.studio_token(c.user)
    for name, cells in (("01 - Create Delta Tables.ipynb", NB1),
                        ("02 - Data Transformation - Business Aggregates.ipynb", NB2)):
        r = requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(name)}",
                         headers=tok, data=json.dumps(notebook(cells), indent=1))
        check(f"notebook {name!r} saved", r.status_code in (200, 201, 204), r.text[:200])

    # 3. pipeline: Copy data + the two notebooks (tutorial-lakehouse-data-ingestion / -preparation)
    page = c.s.get(W).text
    m = re.search(r'href="(/w/[^"]+/pipelines/(\d+))">(?:(?!</a>).)*?WWI end-to-end<', page, re.S)
    if m:
        pl_id = int(m.group(2))
    else:
        r = c.s.post(f"{W}/pipelines", data=[
            ("name", "WWI end-to-end"),
            ("kind", "copy"), ("notebook", ""), ("script", ""), ("lakehouse", LH),
            ("source_url", f"{BLOB}/WideWorldImportersDW/parquet/full/"), ("target", "Files/wwi-raw-data/full"),
            ("mode", "overwrite"), ("sql", ""),
            ("kind", "notebook"), ("notebook", "01 - Create Delta Tables.ipynb"), ("script", ""),
            ("lakehouse", LH), ("source_url", ""), ("target", ""), ("mode", "overwrite"), ("sql", ""),
            ("kind", "notebook"), ("notebook", "02 - Data Transformation - Business Aggregates.ipynb"),
            ("script", ""), ("lakehouse", LH), ("source_url", ""), ("target", ""), ("mode", "overwrite"),
            ("sql", ""),
            ("schedule", "")])
        m = re.search(r"/pipelines/(\d+)$", r.url)
        check("pipeline created (copy + 2 notebooks)", bool(m), plain(r.text)[:400])
        pl_id = int(m.group(1))
    if not a.skip_pipeline:
        r = c.s.post(f"{W}/pipelines/{pl_id}/run")
        run = re.search(r"/runs/([0-9a-f-]{36})", r.url)
        check("pipeline run started", bool(run), r.url)
        status, last = "", ""
        for _ in range(240):                     # up to 40 min
            txt = c.s.get(f"{W}/pipelines/{pl_id}/runs/{run.group(1)}").text
            status = (re.search(r'class="status (\w+)"', txt) or [None, ""])[1]
            log = re.findall(r"(?m)^(?:info|error|warning|debug)\s+(.+)$", html.unescape(txt))
            if log and log[-1] != last:
                last = log[-1]
                print(f"   [{int(time.time() - t0)}s] {status}: {last[:160]}", flush=True)
            if status in ("success", "failure", "canceled"):
                break
            time.sleep(10)
        check(f"pipeline run {run.group(1)[:8]} succeeded", status == "success",
              "\n".join(log[-25:]) if status != "success" else "")

    # 4. SQL endpoint (tutorial-lakehouse-build-report starts here)
    for t in ("fact_sale", "dimension_city", "dimension_date", "dimension_employee", "dimension_stock_item",
              "aggregate_sale_by_date_city", "aggregate_sale_by_date_employee"):
        n = c.count(f"dbo.{t}")
        check(f"table dbo.{t}: {n} rows", bool(n))
    q = ("SELECT StateProvince, round(sum(SumOfProfit)) AS profit FROM dbo.aggregate_sale_by_date_city "
         "GROUP BY 1 ORDER BY 2 DESC LIMIT 5")
    print("   top states by profit:", plain(c.sql(q))[:300])
    if "Profit by state" not in c.s.get(W).text:
        c.s.post(f"{W}/queries", data={"name": "Profit by state", "target": f"lakehouse:{LH}", "sql": q})
    check("saved SQL query listed", "Profit by state" in c.s.get(W).text)

    # 5. report: Superset dashboard on the aggregates
    title = "WWI sales"
    # (Trino lowercases identifiers: Fabric's SumOfProfit is sumofprofit on the SQL endpoint)
    old = re.search(r'href="/w/[^"]+/report/(\d+)">(?:(?!</a>).)*?' + title + "<", c.s.get(W).text, re.S)
    rows, err = c.superset_query(c.s, c.user, "SELECT 1 AS ok")     # sign in + authorize Superset once
    check("Superset authorized for the dev user", rows is not None, str(err))
    if old and a.rebuild_report:
        d = int(old.group(1))
        for ch in c.superset_api("GET", f"/api/v1/dashboard/{d}/charts").json().get("result", []):
            c.superset_api("DELETE", f"/api/v1/chart/{ch['id']}")
        c.s.post(f"{W}/reports/{d}/unlink")
        c.superset_api("DELETE", f"/api/v1/dashboard/{d}")
        print("   removed the old report", flush=True)
    if title not in c.s.get(W).text:
        ds = {}
        for t in ("aggregate_sale_by_date_city", "aggregate_sale_by_date_employee"):
            r = c.s.post(f"{W}/lh/{LH}/visualize", params={"schema": "dbo", "table": t}, headers={"Origin": STUDIO})
            m = re.search(r"datasource_id(?:=|%3D)(\d+)", r.text)
            check(f"dataset for {t}", bool(m), plain(r.text)[:300])
            ds[t] = int(m.group(1))
        r = c.s.post(f"{W}/reports", data={"title": title})
        dash = re.search(r"/report/(\d+)", r.url)
        check("dashboard created", bool(dash), r.url)
        dash_id = int(dash.group(1))
        city, emp = ds["aggregate_sale_by_date_city"], ds["aggregate_sale_by_date_employee"]

        def metric(col, label):
            return {"expressionType": "SIMPLE", "column": {"column_name": col}, "aggregate": "SUM",
                    "label": label}
        charts = [
            ("Profit by month", city, "echarts_timeseries_line",
             {"x_axis": "date", "time_grain_sqla": "P1M", "metrics": [metric("sumofprofit", "Profit")]}),
            ("Profit by state", city, "echarts_timeseries_bar",
             {"x_axis": "stateprovince", "metrics": [metric("sumofprofit", "Profit")],
              "orientation": "horizontal", "row_limit": 15,
              "x_axis_sort": "Profit", "x_axis_sort_asc": False}),
            ("Sales by territory", city, "pie",
             {"groupby": ["salesterritory"], "metric": metric("sumoftotalincludingtax", "Sales")}),
            ("Sales by employee", emp, "table",
             {"query_mode": "aggregate", "groupby": ["employee"],
              "metrics": [metric("sumoftotalincludingtax", "Sales"), metric("sumofprofit", "Profit")],
              "order_desc": True, "row_limit": 20}),
            ("Total profit", city, "big_number_total", {"metric": metric("sumofprofit", "Profit")}),
        ]
        for name, dsid, viz, params in charts:
            r = c.superset_api("POST", "/api/v1/chart/", json={
                "slice_name": name, "viz_type": viz, "datasource_id": dsid, "datasource_type": "table",
                "dashboards": [dash_id], "params": json.dumps({"viz_type": viz, **params})})
            check(f"chart {name!r}", r.status_code == 201, r.text[:300])
    check("report listed in the workspace", title in c.s.get(W).text)
    print(f"\nDone in {int(time.time() - t0)}s: {W}")


if __name__ == "__main__":
    main()
