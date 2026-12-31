"""Tour: Fabric's "Implement medallion architecture with materialized lake views".

https://learn.microsoft.com/fabric/data-engineering/materialized-lake-views/tutorial
Bronze = the sample CSVs in Files, loaded as tables; silver and gold = materialized lake views
created by Fabric's own notebook (Spark SQL, unchanged apart from the lakehouse name), refreshed
in lineage order by a scheduled pipeline, queried with SQL and shown in a report.
"""
from urllib.parse import quote

from . import (LH_SQL_SAVE, Ctx, Step, Tour, add_charts, call, chart_calls, files_in, last_run_ok, metric, nb_cells, notebook_exists,
               notebook_has, pipeline_by_name, report_has_charts, run_calls, run_notebook_bg, run_state, table_rows, workspace_calls,
               write_notebook)

SRC = "https://raw.githubusercontent.com/microsoft/fabric-samples/main/docs-samples/data-engineering/MaterializedLakeViews/tutorial"
FOLDERS = {"agent": ["20250417-123827710030-agent.csv", "20250417-124215773256-agent.csv"],
           "agent_commissions": ["20250417-123849910247-agent-commission.csv", "20250417-124244054039-agent-commission.csv"],
           "location": ["20250417-123813932543-location.csv", "20250417-124131175874-location.csv"],
           "orders": ["20250417-123724345959-orders.csv", "20250417-124108734540-orders.csv"],
           "sales": ["20250417-123744555918-sales.csv", "20250417-124118559367-sales.csv"]}
NUMBERS = {"sales": ["quantity", "sales", "profit"]}      # written zero-padded in the sample (01, 00518873, 0221); silver compares quantity with 0
NOTEBOOK = "Medallion - silver and gold.ipynb"
REFRESH = "Refresh lake views"
REPORT = "Sales (gold)"
QUERY = "Orders by priority"
SILVER = ["sales_consolidated", "sales_data_cleaned"]
GOLD = ["orderpriority", "sales_shipmode", "sales_products", "customer_data", "sales_dates", "total_commissions",
        "fact_sales"]

# Fabric's notebook (docs-samples/data-engineering/MaterializedLakeViews/tutorial/Notebook), verbatim
CELLS = [
    "CREATE SCHEMA IF NOT EXISTS SalesLakehouse.silver",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS SalesLakehouse.silver.sales_consolidated
(
CONSTRAINT sales_quantity_chk CHECK (Quantity!=0) ON MISMATCH DROP
)
AS SELECT
SV.Agent_ID,
OV.Order_ID,
OV.Aging,
OV.Ship_Mode,
OV.Product_Category,
OV.Product,
SV.Sales,
SV.Quantity,
SV.Discount,
SV.Profit,
SV.Shipping_Cost,
SV.Order_Priority,
SV.Customer_ID,
LV.Customer_Name,
LV.Segment,
LV.City,
LV.State,
LV.Country,
LV.Region
FROM SalesLakehouse.bronze.`orders` OV
LEFT JOIN SalesLakehouse.bronze.`sales` SV on OV.ORDER_ID = SV.ORDER_ID
LEFT JOIN SalesLakehouse.bronze.`location` LV on OV.ORDER_ID = LV.ORDER_ID""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS SalesLakehouse.silver.sales_data_cleaned
(
CONSTRAINT customer_id_chk CHECK (Customer_ID is not null) ON MISMATCH FAIL
)
AS SELECT
    Agent_ID,
    Order_ID,
    Aging,
    Ship_Mode,
    Product_Category,
    Product,
    Sales,
    Quantity,
    Discount,
    Profit,
    Shipping_Cost,
    Order_Priority,
    Customer_ID,
    Customer_Name,
    Segment,
    City,
    State,
    Country,
    Region
FROM SalesLakehouse.silver.sales_consolidated""",
    "CREATE SCHEMA IF NOT EXISTS gold",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.OrderPriority
AS SELECT
   distinct(Order_Priority) AS Order_Priority,
   Order_ID
FROM silver.sales_data_cleaned
GROUP BY Order_Priority, Order_ID""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.sales_shipmode
AS SELECT
  Ship_Mode
FROM silver.sales_data_cleaned
GROUP BY Ship_Mode""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.sales_products
AS SELECT
    Product_Category,
    Product
FROM silver.sales_data_cleaned
GROUP BY Product_Category, Product""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.customer_data
AS SELECT
    Customer_ID,
    Order_ID,
    Customer_Name,
    Segment,
    City,
    State,
    Country,
    Region,
    Ship_Mode
FROM silver.sales_data_cleaned""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.sales_dates
AS SELECT
  Order_ID,
  Agent_ID
FROM silver.sales_data_cleaned""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.total_commissions
AS
SELECT
  Agent_Name,
  Agent_ID,
  Product_Category,
  SUM(Sales) AS Total_Sales,
  SUM(Commission) AS Total_Commission
FROM (
  SELECT
    s.Order_ID,
    s.Product_Category,
    s.Sales,
    a.Agent_ID,
    a.Agent_Name,
    a.City,
    a.State,
    a.Country,
    ac.Commission_Percentage,
    (s.Sales * ac.Commission_Percentage / 100) AS Commission
  FROM silver.sales_data_cleaned s
  JOIN bronze.agent a
    ON s.Agent_ID = a.Agent_ID
  JOIN bronze.agent_commissions ac
    ON s.Agent_ID = ac.Agent_ID
) AS AgentCommissions
GROUP BY
Agent_ID, Agent_Name, Product_Category""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.fact_sales
AS
SELECT
    d.Order_ID,
    t.Total_Sales AS Price,
    p.Product,
    o.Order_Priority,
    m.Ship_Mode,
    s.Customer_ID
FROM gold.sales_dates d
INNER JOIN gold.customer_data s ON s.Order_ID = d.Order_ID
INNER JOIN gold.total_commissions t ON t.Agent_ID = d.Agent_ID
INNER JOIN gold.sales_products p ON p.Product_Category=t.Product_Category
INNER JOIN gold.sales_shipmode m ON m.Ship_Mode= s.Ship_Mode
INNER JOIN gold.OrderPriority o ON o.Order_ID=d.Order_ID""",
]


def notebook_cells(lh: str) -> list[tuple[str, str]]:
    out = [("md", "# Silver and gold layers\nFabric's tutorial notebook: Spark SQL that declares the silver and gold "
                  "layers as **materialized lake views** with data quality constraints. Run all cells, then open the "
                  "lakehouse's *Lake views* pane for the lineage and the data quality report.")]
    out += [("code", "%%sql\n" + c.replace("SalesLakehouse", lh)) for c in CELLS]
    return out


def links(ctx: Ctx) -> list[tuple[str, str]]:
    """Two of the ten files, each a link of its own (a field for one link takes one link)."""
    return [(f"A file for tutorial/{folder}", f"{SRC}/{folder}/{FOLDERS[folder][0]}") for folder in ("agent", "orders")]


# ── checks and actions ──────────────────────────────────────────────────
async def lakehouse_check(ctx: Ctx):
    from . import has_item
    ok = await has_item(ctx, "lakehouse", ctx.vars["lh"])
    return ok, f"lakehouse {ctx.vars['lh']} {'exists' if ok else 'not created yet'}"


async def lakehouse_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_lakehouse(ctx.pid, ctx.vars["lh"])
    return f"Created lakehouse {ctx.vars['lh']}."


async def files_check(ctx: Ctx):
    missing = []
    for folder, fs in FOLDERS.items():
        have = {e["name"] for e in await files_in(ctx.vars["lh"], f"tutorial/{folder}")}
        missing += [f"{folder}/{f}" for f in fs if f not in have]
    n = sum(len(v) for v in FOLDERS.values())
    return not missing, f"{n - len(missing)} of {n} files in Files/tutorial" + (f" (missing e.g. {missing[0]})" if missing else "")


async def files_do(ctx: Ctx):
    from .. import mcp_server as m
    n, later = 0, 0
    for folder, fs in FOLDERS.items():
        have = {e["name"] for e in await files_in(ctx.vars["lh"], f"tutorial/{folder}")}
        for f in fs:
            if f not in have:
                r = await m.upload_file_from_url(ctx.vars["lh"], f"{SRC}/{folder}/{f}", f"tutorial/{folder}/{f}")
                n, later = (n, later + 1) if r.get("job") else (n + 1, later)
    return f"Fetched {n} file(s) into Files/tutorial." + (f" {later} still downloading in the background (Monitor shows them)." if later else "")


async def _as_text(ctx: Ctx) -> list[str]:
    """Bronze tables loaded with zero-padded numbers kept as text (the silver rules compare them with numbers)."""
    from .. import mcp_server as m
    out = []
    for t, cols in NUMBERS.items():
        try:
            have = {c["name"]: c["type"] for c in (await m.describe_table(ctx.vars["lh"], "bronze", t, preview_rows=0))["columns"]}
        except Exception:
            continue
        out += [f"{t}.{c}" for c in cols if have.get(c, "").startswith("varchar")]
    return out


async def bronze_check(ctx: Ctx):
    counts = {f: await table_rows(ctx.vars["lh"], f"bronze.{f}") for f in FOLDERS}
    have = [f"{k} ({v:,})" for k, v in counts.items() if v]
    if len(have) == len(FOLDERS) and (text := await _as_text(ctx)):
        return False, (f"{', '.join(text)} came in as text: delete those tables and load them again with leading zeros "
                       "<b>read as numbers</b>")
    return len(have) == len(FOLDERS), (f"bronze tables: {', '.join(have)}" if have else "no bronze tables yet") + \
        ("" if len(have) == len(FOLDERS) else f" — still to load: {', '.join(k for k, v in counts.items() if not v)}")


async def bronze_do(ctx: Ctx):
    from .. import mcp_server as m
    for t in {x.split(".")[0] for x in await _as_text(ctx)}:   # (loaded by hand with zeros kept: this tour's own table, made again)
        await m.drop_table(ctx.vars["lh"], "bronze", t)
    out = []
    for folder in FOLDERS:
        r = await m.load_file_to_table(ctx.vars["lh"], f"Files/tutorial/{folder}", "bronze", folder, "overwrite", leading_zeros="number")
        out.append(f"{folder} ({r['rows_loaded']:,})")
    return "Loaded bronze." + ", ".join(out)


async def notebook_check(ctx: Ctx):
    ok = await notebook_exists(ctx, NOTEBOOK)
    if not ok:
        from .. import nbstore
        others = [f["name"] for f in await nbstore.list_files(ctx.pid) if f["name"].endswith(".ipynb")]
        for name in others:        # made by hand under another name: fine if it has the views
            raw = (await nbstore.read(ctx.pid, name))[0].decode(errors="replace")
            if "MATERIALIZED LAKE VIEW" in raw.upper():
                ctx.state["notebook"] = name
                ctx.save()
                return True, f"notebook {name} declares lake views"
        return False, "no notebook with the lake views yet"
    ctx.state["notebook"] = NOTEBOOK
    ctx.save()
    if not await notebook_has(ctx, NOTEBOOK, "materialized lake view"):
        return False, f"notebook {NOTEBOOK[:-6]} is there, without the lake views yet: paste the cell and save (Ctrl+S)"
    return True, f"notebook {NOTEBOOK[:-6]} has the lake views"


async def notebook_do(ctx: Ctx):
    name = await write_notebook(ctx, NOTEBOOK, notebook_cells(ctx.vars["lh"]), ctx.vars["lh"])
    ctx.state["notebook"] = name
    ctx.save()
    return f"Wrote notebook {name[:-6]} (Fabric's cells, with your lakehouse's name)."


async def views_check(ctx: Ctx):
    from .. import lakeviews
    views = {(v["schema"], v["name"]): v for v in lakeviews.list_for(ctx.vars["lh"])}
    want = [("silver", n) for n in SILVER] + [("gold", n) for n in GOLD]
    ok = [k for k in want if k in views and views[k]["status"] == "success"]
    st, txt = await run_state(ctx, "nbrun")
    if len(ok) == len(want):
        return True, f"all {len(want)} lake views created and refreshed"
    failed = [f"{k[0]}.{k[1]}: {views[k]['message']}" for k in want if k in views and views[k]["status"] == "failed"]
    if failed:
        return False, "failed: " + "; ".join(failed[:2])
    return False, f"{len(ok)} of {len(want)} lake views so far" + (f"; {txt}" if txt else "")


async def views_do(ctx: Ctx):
    nb = ctx.state.get("notebook") or NOTEBOOK
    return await run_notebook_bg(ctx, "nbrun", nb)


async def lineage_check(ctx: Ctx):
    from .. import lakeviews
    v = lakeviews.get(ctx.vars["lh"], "silver", "sales_consolidated")
    if not v:
        return False, "no lake views yet"
    n = (v["dropped"].get("sales_quantity_chk") or {}).get("mismatches")
    return True, f"sales_quantity_chk dropped {n:,} rows on the last refresh" if n is not None else "refreshed"


async def schedule_check(ctx: Ctx):
    from .. import lakeviews, pipelines as pl
    for p in pl.list_for(ctx.pid):
        if any(s.get("kind") == "sql" and lakeviews.is_statement(s.get("sql", "")) and s.get("lakehouse") == ctx.vars["lh"]
               for s in p["steps"]):
            ctx.state["refresh_pipeline"] = p["id"]
            ctx.save()
            return True, f"pipeline “{p['name']}” refreshes the views" + (f" ({p['schedule']})" if p.get("schedule") else "")
    return False, "no pipeline refreshes the lake views yet"


async def schedule_do(ctx: Ctx):
    from .. import mcp_server as m
    p = await pipeline_by_name(ctx, REFRESH)
    if not p:
        p = await m.create_pipeline(ctx.pid, REFRESH, REFRESH_STEPS(ctx.vars["lh"]), "0 6 * * *")
    ctx.state["refresh_pipeline"] = p["id"]
    ctx.save()
    return f"Pipeline “{REFRESH}” refreshes every view daily at 06:00."


async def refresh_check(ctx: Ctx):
    pid = ctx.state.get("refresh_pipeline")
    if not pid:
        ok, _ = await schedule_check(ctx)
        pid = ctx.state.get("refresh_pipeline")
        if not ok:
            return False, "schedule the refresh first"
    return await last_run_ok(pid, ctx)


async def refresh_do(ctx: Ctx):
    from .. import mcp_server as m
    if not ctx.state.get("refresh_pipeline"):
        await schedule_do(ctx)
    r = await m.run_pipeline(ctx.pid, ctx.state["refresh_pipeline"], wait_seconds=0)
    return f'Started the refresh: <a href="/w/{ctx.pid}/pipelines/{r["pipeline_id"]}/runs/{r["run_id"]}">follow the run</a>.'


QUERY_SQL = ("SELECT order_priority, count(*) AS orders\nFROM gold.orderpriority\nGROUP BY order_priority\n"
             "ORDER BY orders DESC")


async def query_check(ctx: Ctx):
    from . import items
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
        ("Orders by priority", "gold", "orderpriority", "pie",
         {"groupby": ["order_priority"], "metric": {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "Orders"}}),
        ("Sales by product category", "silver", "sales_data_cleaned", "echarts_timeseries_bar",
         {"x_axis": "product_category", "metrics": [metric("sales", "Sales")], "row_limit": 20}),
        ("Products per category", "gold", "sales_products", "echarts_timeseries_bar",
         {"x_axis": "product_category", "metrics": [{"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "Products"}]}),
        ("Clean sales rows", "silver", "sales_data_cleaned", "big_number_total",
         {"metric": {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "Rows"},
          "subheader": "orders that passed the silver constraints"}),
    ]


# ── each step over MCP ──────────────────────────────────────────────────
REFRESH_STEPS = lambda lh: [{"kind": "sql", "lakehouse": lh, "sql": "REFRESH MATERIALIZED LAKE VIEWS"}]
NB_RUN = "Run: " + NOTEBOOK[:-6]                 # the pipeline run_notebook makes for it

MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "files": lambda ctx: [call("upload_file_from_url", lakehouse=ctx.vars["lh"], url=f"{SRC}/{folder}/{f}",
                               path=f"tutorial/{folder}/{f}") for folder, fs in FOLDERS.items() for f in fs],
    "bronze": lambda ctx: [call("load_file_to_table", lakehouse=ctx.vars["lh"], path=f"Files/tutorial/{folder}",
                                schema="bronze", table=folder, mode="overwrite", leading_zeros="number") for folder in FOLDERS],
    "notebook": lambda ctx: [call("write_notebook", workspace=ctx.ws, notebook=NOTEBOOK,
                                  cells=nb_cells(notebook_cells(ctx.vars["lh"])), lakehouse=ctx.vars["lh"])],
    "run": lambda ctx: [call("run_notebook", workspace=ctx.ws, notebook=NOTEBOOK, wait_seconds=45),
                        call("get_run", workspace=ctx.ws, pipeline=NB_RUN, run_id="<run_id from run_notebook>", wait_seconds=50),
                        call("list_lake_views", lakehouse=ctx.vars["lh"])],
    "lineage": lambda ctx: [call("list_lake_views", lakehouse=ctx.vars["lh"])],
    "schedule": lambda ctx: [call("create_pipeline", workspace=ctx.ws, name=REFRESH, steps=REFRESH_STEPS(ctx.vars["lh"]),
                                  schedule="0 6 * * *")],
    "refresh": lambda ctx: run_calls(ctx, REFRESH),
    "query": lambda ctx: [call("run_sql", sql=QUERY_SQL, lakehouse=ctx.vars["lh"]),
                          call("save_query", workspace=ctx.ws, name=QUERY, sql=QUERY_SQL, lakehouse=ctx.vars["lh"])],
    "report": lambda ctx: chart_calls(ctx, REPORT, ctx.vars["lh"], charts()),
}


TOUR = Tour(
    slug="medallion", order=2, level="Advanced", minutes=20,
    title="Medallion lakehouse",
    summary="Bronze, silver and gold layers in one lakehouse: raw CSVs become tables, Spark SQL declares the "
            "cleaned and business layers as materialized lake views with data quality rules, a pipeline refreshes "
            "them in lineage order, and a report reads gold.",
    fabric_url="https://learn.microsoft.com/fabric/data-engineering/materialized-lake-views/tutorial",
    tools=["Lakehouse", "Files", "Notebook", "Materialized lake views", "Pipeline", "SQL", "Report"],
    lakehouses={"lh": "saleslakehouse"}, mcp=MCP,
    intro="Fabric's <b>medallion architecture</b> tutorial: data flows through three layers. "
          "<b>Bronze</b> keeps the raw files as they came; <b>silver</b> joins and cleans them, with rules that drop "
          "or reject bad rows; <b>gold</b> shapes the result for reporting. Each layer is built from the one before, "
          "so the platform can refresh them in order and show the lineage.",
    outro="That's the medallion pattern end to end: <b>Files</b> (bronze, raw) → <b>tables</b> → "
          "<b>materialized lake views</b> (silver and gold, declared in SQL, with constraints) → "
          "<b>lineage + data quality report</b> → a <b>pipeline</b> that refreshes everything in order → "
          "the <b>SQL endpoint</b> and a <b>report</b> on gold. Note how most orders were dropped in silver: in this "
          "synthetic sample few orders have a matching sales row, which is exactly what the data quality report is for.",
    steps=[
        Step("workspace", "Your tour workspace",
             "We made the workspace <b>{ws}</b> for this tour: everything you build lands here, and you can delete it "
             "when you're done (Settings). In Fabric this is the workspace you create first; its members and roles "
             "decide who sees what, here as there.",
             where="/w/{pid}", fabric="Create a Fabric workspace"),
        Step("lakehouse", "Create the lakehouse",
             "A <b>lakehouse</b> holds tables (Iceberg, open format) and a <b>Files</b> area for raw files; it also gets "
             "a SQL endpoint of the same name. Create one called <code>{lh}</code> (lakehouse names are unique across "
             "the platform, hence the suffix). Fabric's tutorial names it SalesLakehouse with schemas enabled; here "
             "every lakehouse has schemas, so bronze, silver and gold can live side by side.",
             where="/w/{pid}/new/lakehouse", highlight='form[action$="/lakehouses"]', snippet="{lh}",
             snippet_label="Name", check=lakehouse_check, do=lakehouse_do, tools=("Lakehouse",),
             fabric="New item → Lakehouse (schemas enabled)"),
        Step("files", "Bronze: land the raw files",
             "Bronze starts as files, untouched. The sample is ten CSVs in five folders (agent, agent_commissions, "
             "location, orders, sales). Put them under <code>Files/tutorial/<folder>/</code>: in the lakehouse's "
             "<b>Files</b>, open <b>Upload</b>: a folder (after downloading "
             "<a href=\"https://github.com/microsoft/fabric-samples/tree/main/docs-samples/data-engineering/MaterializedLakeViews/tutorial\" target=\"_blank\" rel=\"noopener\">the sample folder from GitHub</a>), "
             "or a link under <b>From a link</b>, inside the right folder (make the folders with <b>New folder</b>). "
             "Try it with the two links below if you like; <b>Do this step for me</b> fetches whichever of the ten are missing.",
             where="/w/{pid}/lh/{lh}?pane=files", highlight="#files-upload > summary",
             snippet=links, check=files_check, do=files_do,
             tools=("Lakehouse Files",), fabric="Lakehouse → Files → Upload folder"),
        Step("bronze", "Bronze: files become tables",
             "Fabric points a <b>schema shortcut</b> named <code>bronze</code> at <code>Files/tutorial</code>, so each "
             "folder reads as a table. Here you load each folder into a table in schema <code>bronze</code>: in "
             "<code>Files/tutorial</code>, on each of the five folders, use <b>Load to table (all files)</b> with schema "
             "<code>bronze</code>. The table's name is filled in from the folder's. Both CSVs of a folder end up in one table. "
             "If the table exists: <b>overwrite</b>, so that loading again doesn't double the rows. The sample writes some numbers "
             "with leading zeros (a quantity of <code>01</code>): set values with leading zeros to <b>read as numbers</b>, as Fabric reads them.",
             where="/w/{pid}/lh/{lh}?pane=files&path=tutorial", highlight="#pane .load-to-table > summary",
             snippet="bronze", snippet_label="Schema",
             check=bronze_check, do=bronze_do, tools=("Lakehouse Files", "Load to table"),
             fabric="Tables → New schema shortcut → OneLake → Files/tutorial, renamed bronze"),
        Step("notebook", "Silver and gold: the notebook",
             "Silver and gold are <b>materialized lake views</b>: a SELECT over the layer below, kept as a table, with "
             "<code>CONSTRAINT … CHECK (…) ON MISMATCH DROP</code> (leave bad rows out) or <code>FAIL</code> (stop "
             "the refresh). Create a notebook on <code>{lh}</code> (+ New item → Notebook) with the name below. "
             "A code cell whose first line is <code>%%sql</code> is a Spark SQL cell: click the last cell, press <b>+</b> in the "
             "toolbar (or <kbd>B</kbd>) for a new one, paste the whole snippet, <code>%%sql</code> line included, and save "
             "(<kbd>Ctrl</kbd>+<kbd>S</kbd>) before you press <b>Check</b>. Running it comes next. Its first view joins orders, sales and location and drops rows "
             "without a quantity; the second refuses rows without a customer; the gold views reshape silver.",
             where="/w/{pid}/new/notebook", highlight='form[action$="/notebooks"]',
             snippet=lambda ctx: [("Notebook name", NOTEBOOK[:-6]),
                                  ("Notebook cell (Spark SQL)", "%%sql\n" + ";\n\n".join(c.replace("SalesLakehouse", ctx.vars["lh"]) for c in CELLS))],
             check=notebook_check, do=notebook_do,
             tools=("Notebook", "Spark SQL"), fabric="Upload the tutorial's Notebook, attach SalesLakehouse"),
        Step("run", "Run the notebook",
             "Open the notebook and press <b>▶ Run all</b> above it, or <b>Run as a job</b> to run it on the platform without "
             "waiting for JupyterLab. All the views take about a minute. Each "
             "<code>CREATE MATERIALIZED LAKE VIEW</code> runs the query on the SQL endpoint as you, applies the "
             "constraints and saves the result.",
             where=lambda ctx: f"/w/{{pid}}/nb/{quote(ctx.state.get('notebook') or NOTEBOOK)}",
             highlight='[data-nb="run-all"], #nb-run-now button',
             check=views_check, do=views_do, tools=("Notebook", "Materialized lake views"),
             fabric="Run all; refresh the lakehouse: views under silver and gold"),
        Step("lineage", "Lineage and the data quality report",
             "Open the lakehouse's <b>Lake views</b> pane (<b>▾</b> beside SQL → Lake views). <b>Lineage</b> draws what each view reads: bronze tables on "
             "the left, then silver, then gold. That order is how a refresh runs. The <b>Checks</b> tab shows "
             "each constraint and how many rows it caught on the last refresh: <code>sales_quantity_chk</code> drops "
             "most orders, because in this synthetic sample few orders have a sales row: their quantity is empty (<code>NULL</code>), "
             "and <code>NULL != 0</code> isn't true, so the row doesn't pass.",
             where="/w/{pid}/lh/{lh}?pane=lakeviews", highlight="[data-part=\"lv-quality\"]",
             check=lineage_check, tools=("Materialized lake views",),
             fabric="Materialized lake views → Manage (lineage), Data quality report"),
        Step("schedule", "Schedule the refresh",
             "New raw files should flow up through silver and gold without anyone re-running the notebook. In "
             "<b>Lake views</b>, open <b>Schedule refresh…</b> under the title, pick a time (it suggests every day at 06:00) and save it: that creates a <b>pipeline</b> with "
             "one SQL step, <code>REFRESH MATERIALIZED LAKE VIEWS</code>, run as the workspace identity (not as you), "
             "which refreshes every view in lineage order. (The checkbox above it, <b>Refresh when what they read changes</b>, needs no schedule; "
             "this step is about the schedule.)",
             where="/w/{pid}/lh/{lh}?pane=lakeviews", highlight="#lv-schedule-new > summary",
             check=schedule_check, do=schedule_do, tools=("Pipeline", "Workspace identity"),
             fabric="Manage schedules → New schedule"),
        Step("refresh", "Run it and watch",
             "Open the pipeline and click <b>Run now</b>. The run page shows the step's log live; <b>Monitor</b> "
             "(left) lists runs across workspaces, and the Lake views pane's <b>Recent runs</b> records this refresh "
             "with its per-view results.",
             where=lambda ctx: f"/w/{{pid}}/pipelines/{ctx.state['refresh_pipeline']}" if ctx.state.get("refresh_pipeline") else "/w/{pid}",
             highlight='form[action$="/run"] button', check=refresh_check, do=refresh_do,
             tools=("Pipeline", "Monitor"), fabric="Run the schedule; Recent run(s), Monitor hub"),
        Step("query", "Query gold with SQL",
             "Every lakehouse is also a <b>SQL endpoint</b>. In the lakehouse's <b>SQL</b> pane, run the query below "
             "(order priorities in gold), then <b>Save as query…</b> so others in the workspace can rerun it.",
             where="/w/{pid}/lh/{lh}?pane=sql&lens=sql", highlight=LH_SQL_SAVE, snippet=[("Query name", QUERY), ("SQL", QUERY_SQL)],
             check=query_check, do=query_do, tools=("SQL endpoint", "SQL query"),
             fabric="SQL analytics endpoint, saved query"),
        Step("report", "Report on gold",
             "Last, a <b>report</b> (querying Trino directly as whoever looks at it). Create a report called "
             "<code>Sales (gold)</code> (+ New item → Report), then press <b>+ Add chart</b> (top bar) for at least <b>2 charts</b>: a <b>pie</b> on "
             "<code>gold.orderpriority</code> grouped by <code>order_priority</code>, and a <b>bar</b> on <code>gold.sales_products</code> by "
             "<code>product_category</code>. Set <b>Aggregate</b> to <b>COUNT</b> for both: they count rows, there's no number to add up. (The sample's location rows match "
             "no order, so region and segment come out empty: another thing the data quality pass tells you.)",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#add-chart > summary, #nr-open-add, #nr-empty-add, form[action$="/reports"]', snippet=REPORT, snippet_label="Report title", check=report_check, do=report_do,
             tools=("Report",), fabric="Power BI report on the gold layer"),
    ],
)
