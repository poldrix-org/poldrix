"""Tour: Fabric's "Lakehouse end-to-end" tutorial (Wide World Importers).

https://learn.microsoft.com/fabric/data-engineering/tutorial-lakehouse-introduction
Upload a CSV and load it to a table, copy the raw parquet folder from Azure Blob with a pipeline,
build tables with two Spark notebooks (Fabric's code), then SQL and a report on the aggregates.
"""
from . import (LH_SQL_SAVE, Ctx, Step, Tour, add_charts, call, chart_calls, files_in, has_item, in_order, items, last_run_ok, metric,
               nb_cells, notebook_exists, notebook_has, pipeline_by_name, report_has_charts, run_calls, table_rows, workspace_calls,
               write_notebook)

BLOB = "https://fabrictutorialdata.blob.core.windows.net/sampledata"
CUSTOMER_CSV = f"{BLOB}/WideWorldImportersDW/tables/dimension_customer.csv"
RAW = f"{BLOB}/WideWorldImportersDW/parquet/full/"
NB1, NB2 = "01 - Create Delta Tables.ipynb", "02 - Data Transformation - Business Aggregates.ipynb"
PIPELINE, REPORT, QUERY = "WWI end-to-end", "WWI sales", "Profit by state"
TABLES = ["fact_sale", "dimension_city", "dimension_date", "dimension_employee", "dimension_stock_item"]


def attach(lh):
    return f'import poldrix\nspark = poldrix.lakehouse("{lh}").spark()   # Fabric: the attached default lakehouse'


def nb1(lh):
    return [
        ("md", "# 01 - Create Delta Tables\nFrom the Fabric lakehouse tutorial: load the raw parquet files from "
               "`Files/wwi-raw-data` into lakehouse tables."),
        ("code", attach(lh)),
        ("code", 'spark.conf.set("spark.sql.parquet.vorder.enabled", "true")\n'
                 'spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")\n'
                 'spark.conf.set("spark.microsoft.delta.optimizeWrite.binSize", "1073741824")'),
        ("code", "from pyspark.sql.functions import col, year, month, quarter\n\ntable_name = 'fact_sale'\n\n"
                 "df = spark.read.format(\"parquet\").load('Files/wwi-raw-data/full/fact_sale_1y_full')\n"
                 "df = df.withColumn('Year', year(col(\"InvoiceDateKey\")))\n"
                 "df = df.withColumn('Quarter', quarter(col(\"InvoiceDateKey\")))\n"
                 "df = df.withColumn('Month', month(col(\"InvoiceDateKey\")))\n\n"
                 "df.write.mode(\"overwrite\").format(\"delta\").partitionBy(\"Year\",\"Quarter\").save(\"Tables/\" + table_name)"),
        ("code", "from pyspark.sql.types import *\n\ndef loadFullDataFromSource(table_name):\n"
                 "    df = spark.read.format(\"parquet\").load('Files/wwi-raw-data/full/' + table_name)\n"
                 "    df.write.mode(\"overwrite\").format(\"delta\").save(\"Tables/\" + table_name)\n\n"
                 "full_tables = [\n    'dimension_city',\n    'dimension_date',\n    'dimension_employee',\n"
                 "    'dimension_stock_item'\n]\n\nfor table in full_tables:\n    loadFullDataFromSource(table)"),
    ]


def nb2(lh):
    return [
        ("md", "# 02 - Data Transformation - Business Aggregates\nFrom the Fabric lakehouse tutorial."),
        ("code", attach(lh)),
        ("code", f'df_fact_sale = spark.read.table("{lh}.fact_sale")\n'
                 f'df_dimension_date = spark.read.table("{lh}.dimension_date")\n'
                 f'df_dimension_city = spark.read.table("{lh}.dimension_city")'),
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
                 f"FROM {lh}.fact_sale FS\nINNER JOIN {lh}.dimension_date DD ON FS.InvoiceDateKey = DD.Date\n"
                 f"INNER JOIN {lh}.dimension_Employee DE ON FS.SalespersonKey = DE.EmployeeKey\n"
                 "GROUP BY DD.Date, DD.CalendarMonthLabel, DD.Day, DD.ShortMonth, DD.CalendarYear, "
                 "DE.PreferredName, DE.Employee\nORDER BY DD.Date ASC, DE.PreferredName ASC, DE.Employee ASC"),
        ("code", 'sale_by_date_employee = spark.sql("SELECT * FROM sale_by_date_employee")\n'
                 'sale_by_date_employee.write.mode("overwrite").format("delta").option("overwriteSchema", "true")'
                 '.save("Tables/aggregate_sale_by_date_employee")'),
    ]


def code_of(pairs):
    """A notebook's code as one block to paste, that also runs as one cell: a %%sql cell becomes spark.sql()."""
    return "\n\n# ── next part (a cell of its own, if you like) ──\n".join(
        f'spark.sql("""{s.removeprefix("%%sql").strip()}""")' if s.startswith("%%sql") else s for k, s in pairs[1:] if k == "code")


async def lakehouse_check(ctx: Ctx):
    ok = await has_item(ctx, "lakehouse", ctx.vars["lh"])
    return ok, f"lakehouse {ctx.vars['lh']} {'exists' if ok else 'not created yet'}"


async def lakehouse_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_lakehouse(ctx.pid, ctx.vars["lh"])
    return f"Created lakehouse {ctx.vars['lh']}."


async def upload_check(ctx: Ctx):
    have = {e["name"] for e in await files_in(ctx.vars["lh"], "")}
    ok = "dimension_customer.csv" in have
    return ok, "Files/dimension_customer.csv is there" if ok else "dimension_customer.csv isn't in Files yet"


async def upload_do(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.upload_file_from_url(ctx.vars["lh"], CUSTOMER_CSV, "dimension_customer.csv")
    if r.get("job"):                          # (a slow source: it goes on in the background)
        return "Still downloading in the background (Monitor shows it): check again in a minute."
    return f"Saved {r['written']} ({r['size']:,} bytes)."


async def load_check(ctx: Ctx):
    n = await table_rows(ctx.vars["lh"], "dbo.dimension_customer")
    return bool(n), f"dbo.dimension_customer: {n:,} rows" if n else "no table dbo.dimension_customer yet"


async def load_do(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.load_file_to_table(ctx.vars["lh"], "Files/dimension_customer.csv", "dbo", "dimension_customer", "overwrite")
    return f"Loaded {r['rows_loaded']:,} rows into dbo.dimension_customer."


async def notebooks_check(ctx: Ctx):
    have = [n for n in (NB1, NB2) if await notebook_exists(ctx, n)]
    if len(have) < 2:
        return False, f"{len(have)} of 2 notebooks in the workspace (missing {', '.join(n[:-6] for n in (NB1, NB2) if n not in have)})"
    empty = [n[:-6] for n, code in ((NB1, "fact_sale_1y_full"), (NB2, "aggregate_sale_by_date_city")) if not await notebook_has(ctx, n, code)]
    return not empty, f"paste the code into {' and '.join(empty)}, and save" if empty else "both notebooks have their code"


async def notebooks_do(ctx: Ctx):
    lh = ctx.vars["lh"]
    await write_notebook(ctx, NB1, nb1(lh), lh)
    await write_notebook(ctx, NB2, nb2(lh), lh)
    return "Wrote both notebooks with Fabric's code."


def steps_of(ctx):
    lh = ctx.vars["lh"]
    return [{"kind": "copy", "lakehouse": lh, "source_url": RAW, "target": "Files/wwi-raw-data/full", "mode": "overwrite"},
            {"kind": "notebook", "notebook": NB1}, {"kind": "notebook", "notebook": NB2}]


def pipeline_wrong(steps: list[dict]) -> str:
    """What keeps these steps from working ("" when they're right): the copy, its folder, then notebook 01 and 02."""
    copies = [s for s in steps if s.get("kind") == "copy"]
    if not copies or [s.get("kind") for s in steps].count("notebook") < 2:
        return "it needs a Copy step and the two notebooks"
    want = "Files/wwi-raw-data/full"
    if not any((s.get("target") or "").strip("/") == want for s in copies):
        return f"the copy goes to {copies[0].get('target') or 'nowhere yet'}, but the notebooks read {want}"
    if not in_order(steps, [lambda s: s.get("kind") == "copy"] + [lambda s, n=n: s.get("notebook") == n for n in (NB1, NB2)]):
        return "the steps should run in this order: the copy, notebook 01, notebook 02"
    return ""


async def pipeline_check(ctx: Ctx):
    from .. import pipelines as pl
    wrong = ""
    for p in pl.list_for(ctx.pid):
        why = pipeline_wrong(p["steps"])
        if not why:
            ctx.state["pipeline"] = p["id"]
            ctx.save()
            return True, f"pipeline “{p['name']}”: {len(p['steps'])} steps"
        if any(s.get("kind") == "copy" for s in p["steps"]):
            wrong = f"pipeline “{p['name']}”: {why}"
    return False, wrong or "no pipeline with a Copy step and the two notebooks yet"


async def pipeline_do(ctx: Ctx):
    from .. import mcp_server as m
    p = await pipeline_by_name(ctx, PIPELINE)
    if p:
        await m.update_pipeline(ctx.pid, p["id"], steps=steps_of(ctx))
    else:
        p = await m.create_pipeline(ctx.pid, PIPELINE, steps_of(ctx))
    ctx.state["pipeline"] = p["id"]
    ctx.save()
    return f"Pipeline “{PIPELINE}”: Copy → notebook 01 → notebook 02."


async def run_check(ctx: Ctx):
    if not ctx.state.get("pipeline") and not (await pipeline_check(ctx))[0]:
        return False, "build the pipeline first"
    ok, txt = await last_run_ok(ctx.state["pipeline"], ctx)
    if ok:
        n = await table_rows(ctx.vars["lh"], "dbo.aggregate_sale_by_date_city")
        return bool(n), f"{txt}; dbo.aggregate_sale_by_date_city has {n or 0:,} rows"
    return False, txt + " (the copy takes ~5 minutes, the notebooks ~3)"


async def run_do(ctx: Ctx):
    from .. import mcp_server as m
    if not ctx.state.get("pipeline"):
        await pipeline_do(ctx)
    r = await m.run_pipeline(ctx.pid, ctx.state["pipeline"], wait_seconds=0)
    return f'Started: <a href="/w/{ctx.pid}/pipelines/{r["pipeline_id"]}/runs/{r["run_id"]}">follow the run</a>.'


QUERY_SQL = ("SELECT stateprovince, round(sum(sumofprofit)) AS profit\nFROM dbo.aggregate_sale_by_date_city\n"
             "GROUP BY 1 ORDER BY 2 DESC LIMIT 10")


async def query_check(ctx: Ctx):
    qs = await items(ctx, "query")
    return bool(qs), (f"saved query “{qs[0]['name']}”" if qs else "no saved query yet")


async def query_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.save_query(ctx.pid, QUERY, QUERY_SQL, lakehouse=ctx.vars["lh"])
    return f"Saved query “{QUERY}”."


async def report_check(ctx: Ctx):
    return await report_has_charts(ctx, REPORT, 2)


async def report_do(ctx: Ctx):
    return await add_charts(ctx, REPORT, ctx.vars["lh"], charts())


def charts():
    return [
        ("Profit by month", "dbo", "aggregate_sale_by_date_city", "echarts_timeseries_line",
         {"x_axis": "date", "time_grain_sqla": "P1M", "metrics": [metric("sumofprofit", "Profit")]}),
        ("Profit by state", "dbo", "aggregate_sale_by_date_city", "echarts_timeseries_bar",
         {"x_axis": "stateprovince", "metrics": [metric("sumofprofit", "Profit")], "orientation": "horizontal",
          "row_limit": 15, "x_axis_sort": "Profit", "x_axis_sort_asc": False, "order_desc": True}),
        ("Sales by territory", "dbo", "aggregate_sale_by_date_city", "pie",
         {"groupby": ["salesterritory"], "metric": metric("sumoftotalincludingtax", "Sales")}),
        ("Total profit", "dbo", "aggregate_sale_by_date_city", "big_number_total", {"metric": metric("sumofprofit", "Profit")}),
    ]


# ── each step over MCP ──────────────────────────────────────────────────
MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "upload": lambda ctx: [call("upload_file_from_url", lakehouse=ctx.vars["lh"], url=CUSTOMER_CSV, path="dimension_customer.csv")],
    "load": lambda ctx: [call("load_file_to_table", lakehouse=ctx.vars["lh"], path="Files/dimension_customer.csv",
                              schema="dbo", table="dimension_customer", mode="overwrite")],
    "notebooks": lambda ctx: [call("write_notebook", workspace=ctx.ws, notebook=NB1, cells=nb_cells(nb1(ctx.vars["lh"])), lakehouse=ctx.vars["lh"]),
                              call("write_notebook", workspace=ctx.ws, notebook=NB2, cells=nb_cells(nb2(ctx.vars["lh"])), lakehouse=ctx.vars["lh"])],
    "pipeline": lambda ctx: [call("create_pipeline", workspace=ctx.ws, name=PIPELINE, steps=steps_of(ctx))],
    "run": lambda ctx: run_calls(ctx, PIPELINE),
    "sql": lambda ctx: [call("run_sql", sql=QUERY_SQL, lakehouse=ctx.vars["lh"]),
                        call("save_query", workspace=ctx.ws, name=QUERY, sql=QUERY_SQL, lakehouse=ctx.vars["lh"])],
    "report": lambda ctx: chart_calls(ctx, REPORT, ctx.vars["lh"], charts()),
}


TOUR = Tour(
    slug="lakehouse", order=1, level="Core", minutes=25,
    title="Lakehouse end-to-end",
    summary="Wide World Importers: upload a CSV and load it to a table, copy a folder of raw parquet from Azure "
            "with a pipeline, turn it into tables with Spark notebooks, then query the aggregates and build a report.",
    fabric_url="https://learn.microsoft.com/fabric/data-engineering/tutorial-lakehouse-introduction",
    tools=["Lakehouse", "Files", "Load to table", "Pipeline (Copy)", "Notebooks (PySpark)", "SQL", "Report"],
    lakehouses={"lh": "wwilakehouse"}, mcp=MCP,
    intro="The classic Fabric starter: a retailer's sales data goes from raw files to a dashboard. You'll use the "
          "lakehouse's <b>Files</b>, a <b>pipeline</b> to bring data in, <b>notebooks</b> to shape it, the "
          "<b>SQL endpoint</b> to ask questions and a <b>report</b> to show the answers.",
    outro="One lakehouse, every tool on it: <b>Files</b> (raw) → <b>Load to table</b> and a <b>pipeline Copy</b> "
          "(ingest) → <b>Spark notebooks</b> (Fabric's code, unchanged after the first cell) writing tables → the "
          "<b>SQL endpoint</b> and a <b>saved query</b> → a <b>report</b>. The pipeline is the piece you'd schedule.",
    steps=[
        Step("workspace", "Your tour workspace",
             "We made the workspace <b>{ws}</b> for this tour. Everything you create lands here; delete it from "
             "Settings when you're done.", where="/w/{pid}", fabric="Create a workspace"),
        Step("lakehouse", "Create the lakehouse",
             "Create a lakehouse named <code>{lh}</code>: tables + Files + a SQL endpoint of the same name "
             "(names are unique on the platform, hence the suffix).",
             where="/w/{pid}/new/lakehouse", highlight='form[action$="/lakehouses"]', snippet="{lh}", snippet_label="Name",
             check=lakehouse_check, do=lakehouse_do, fabric="New item → Lakehouse (wwilakehouse)"),
        Step("upload", "Upload a file",
             "Fabric starts small: one CSV, uploaded into <b>Files</b>. Download it from the link below and "
             "<b>Upload</b> it, or open <b>Upload</b> and paste the link under <b>From a link</b>.",
             where="/w/{pid}/lh/{lh}?pane=files", highlight="#files-upload > summary", snippet=CUSTOMER_CSV, snippet_label="dimension_customer.csv",
             check=upload_check, do=upload_do, fabric="Files → Upload → dimension_customer.csv"),
        Step("load", "Load it to a table",
             "On the file, open <b>Load to table</b>: schema <code>dbo</code> (Fabric's default), table "
             "<code>dimension_customer</code>, and if the table exists: <b>overwrite</b> (so that doing this step again "
             "replaces the rows instead of adding them a second time). The rows become an Iceberg table you can query.",
             where="/w/{pid}/lh/{lh}?pane=files", highlight="#pane .load-to-table summary",
             check=load_check, do=load_do, fabric="… → Load to Tables → New table"),
        Step("notebooks", "Two notebooks",
             "Fabric's tutorial imports two notebooks: one turns the raw parquet into tables, one builds the "
             "aggregates. Create both (+ New item → Notebook, on <code>{lh}</code>) using the exact names below, "
             "and paste each one's code into one cell, then save (or let the tour write both for you). The only change from Fabric "
             "is the first cell, which attaches the lakehouse. They can't run yet: the raw data comes next.",
             where="/w/{pid}/new/notebook", highlight='form[action$="/notebooks"]',
             snippet=lambda ctx: [
                 ("Notebook 01: Name", NB1[:-6]),
                 ("Notebook 01: Code (PySpark)", code_of(nb1(ctx.vars["lh"]))),
                 ("Notebook 02: Name", NB2[:-6]),
                 ("Notebook 02: Code (PySpark and SQL)", code_of(nb2(ctx.vars["lh"]))),
             ],
             check=notebooks_check, do=notebooks_do, fabric="Import notebook ×2"),
        Step("pipeline", "A pipeline: copy, then the notebooks",
             "A <b>pipeline</b> chains the work. Name it <code>WWI end-to-end</code>, then click <b>+ Add step</b> "
             "to add three steps in order: <b>Copy data</b> (from the Azure Blob URL below; as destination choose <b>Files</b>, folder "
             "<code>wwi-raw-data/full</code>, on <code>{lh}</code>), then <b>Notebook</b> 01, then <b>Notebook</b> 02, and press <b>Create pipeline</b>. "
             "It runs as the workspace's own identity, so it can be scheduled.",
             where="/w/{pid}/pipelines/new", highlight=".pl-add, #pe-name",
             snippet=[("Pipeline name", PIPELINE), ("Copy source URL", RAW), ("Copy target folder, under Files", "wwi-raw-data/full")],
             check=pipeline_check, do=pipeline_do, fabric="Data pipeline: Copy data (Azure Blob) + Notebook activities"),
        Step("run", "Run the pipeline",
             "Open the pipeline and <b>Run now</b>. Each step's state shows live in the list of steps; click one for its "
             "log. The copy brings ~50 million sales rows (about 5 minutes), then the notebooks build the tables.",
             where=lambda ctx: f"/w/{{pid}}/pipelines/{ctx.state['pipeline']}" if ctx.state.get("pipeline") else "/w/{pid}",
             highlight='form[action$="/run"] button', check=run_check, do=run_do, fabric="Run, Monitor"),
        Step("sql", "Ask with SQL",
             "Open the lakehouse's <b>SQL</b> pane, run the query below (profit per state), and click <b>Save as query…</b> "
             "(e.g. <code>Profit by state</code>).",
             where="/w/{pid}/lh/{lh}?pane=sql&lens=sql", highlight=LH_SQL_SAVE,
             snippet=[("Query name", QUERY), ("SQL", QUERY_SQL)],
             check=query_check, do=query_do, fabric="SQL analytics endpoint → New SQL query"),
        Step("report", "Build the report",
             "Create a report called <code>WWI sales</code>, then press <b>+ Add chart</b> (top bar) to add at least <b>2 charts</b> "
             "on <code>dbo.aggregate_sale_by_date_city</code> (e.g. line chart of <code>sumofprofit</code> by <code>date</code>, "
             "bar chart by <code>stateprovince</code>, or pie by <code>salesterritory</code>).",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#nr-open-add, #nr-empty-add, #add-chart > summary, form[action$="/reports"]', snippet=REPORT, snippet_label="Report title",
             check=report_check, do=report_do, fabric="Power BI report (semantic model → report)"),
    ],
)
