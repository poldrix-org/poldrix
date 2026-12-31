"""Tour: Fabric's "Data Warehouse" tutorial (Wide World Importers).

https://learn.microsoft.com/fabric/data-warehouse/tutorial-introduction
COPY INTO becomes pipeline Copy steps, the stored procedure a SQL step; then time travel, a table
clone, a saved query and a report — all on the lakehouse's SQL endpoint (Trino on Iceberg).
"""
from . import (LH_SQL, LH_SQL_SAVE, Ctx, Step, Tour, add_charts, call, chart_calls, has_item, in_order, items, last_run_ok, metric, pipeline_by_name,
               report_has_charts, run_calls, table_rows, workspace_calls)

SRC = "https://fabrictutorialdata.blob.core.windows.net/sampledata/WideWorldImportersDW/tables"
PIPELINE, REPORT, QUERY = "Load Wide World Importers", "Wide World Importers sales", "Profit by territory"
AGG = """CREATE OR REPLACE TABLE dbo.aggregate_sale_by_city AS
SELECT FS.invoicedatekey AS date, DC.city, DC.stateprovince, DC.salesterritory,
       SUM(FS.totalexcludingtax) AS sumoftotalexcludingtax, SUM(FS.taxamount) AS sumoftaxamount,
       SUM(FS.totalincludingtax) AS sumoftotalincludingtax, SUM(FS.profit) AS sumofprofit
FROM dbo.fact_sale FS JOIN dbo.dimension_city DC ON FS.citykey = DC.citykey
GROUP BY FS.invoicedatekey, DC.city, DC.stateprovince, DC.salesterritory"""


def steps_of(lh):
    return [{"kind": "copy", "lakehouse": lh, "source_url": f"{SRC}/dimension_city.parquet",
             "target": "dbo.dimension_city", "mode": "overwrite"},
            {"kind": "copy", "lakehouse": lh, "source_url": f"{SRC}/fact_sale.parquet",
             "target": "dbo.fact_sale", "mode": "overwrite"},
            {"kind": "sql", "lakehouse": lh, "sql": AGG}]


async def lakehouse_check(ctx: Ctx):
    ok = await has_item(ctx, "lakehouse", ctx.vars["lh"])
    return ok, f"lakehouse {ctx.vars['lh']} {'exists' if ok else 'not created yet'}"


async def lakehouse_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_lakehouse(ctx.pid, ctx.vars["lh"])
    return f"Created {ctx.vars['lh']}."


async def pipeline_check(ctx: Ctx):
    from .. import pipelines as pl
    for p in pl.list_for(ctx.pid):
        kinds = [s.get("kind") for s in p["steps"]]
        to = lambda t: lambda s: s.get("kind") == "copy" and s.get("target") == t
        sql = lambda s: s.get("kind") == "sql" and "aggregate_sale_by_city" in (s.get("sql") or "")
        if all(in_order(p["steps"], [to(t), sql]) for t in ("dbo.dimension_city", "dbo.fact_sale")):
            ctx.state["pipeline"] = p["id"]
            ctx.save()
            return True, f"pipeline “{p['name']}”: {' → '.join(kinds)}"
    return False, "no pipeline yet that copies to dbo.dimension_city and dbo.fact_sale and then runs the SQL step"


async def pipeline_do(ctx: Ctx):
    from .. import mcp_server as m
    p = await pipeline_by_name(ctx, PIPELINE)
    p = await (m.update_pipeline(ctx.pid, p["id"], steps=steps_of(ctx.vars["lh"])) if p else
               m.create_pipeline(ctx.pid, PIPELINE, steps_of(ctx.vars["lh"])))
    ctx.state["pipeline"] = p["id"]
    ctx.save()
    return f"Pipeline “{PIPELINE}”: copy dimension_city, copy fact_sale, then the aggregate."


async def run_check(ctx: Ctx):
    if not ctx.state.get("pipeline") and not (await pipeline_check(ctx))[0]:
        return False, "build the pipeline first"
    ok, txt = await last_run_ok(ctx.state["pipeline"], ctx)
    if not ok:
        return False, txt + " (fact_sale is 50 million rows: ~6 minutes)"
    rows = {t: await table_rows(ctx.vars["lh"], f"dbo.{t}") for t in ("dimension_city", "fact_sale", "aggregate_sale_by_city")}
    empty = [f"dbo.{t}" for t, n in rows.items() if not n]
    return not empty, txt + (f"; nothing in {', '.join(empty)} yet" if empty else f"; dbo.fact_sale has {rows['fact_sale']:,} rows")


async def run_do(ctx: Ctx):
    from .. import mcp_server as m
    if not ctx.state.get("pipeline"):
        await pipeline_do(ctx)
    r = await m.run_pipeline(ctx.pid, ctx.state["pipeline"], wait_seconds=0)
    return f'Started: <a href="/w/{ctx.pid}/pipelines/{r["pipeline_id"]}/runs/{r["run_id"]}">follow the run</a>.'


TT = """-- 1. change a row
UPDATE dbo.dimension_city SET salesterritory = 'Tour' WHERE city = 'Bazemore';
-- 2. the table as it was 10 seconds ago, before that change (Iceberg keeps every version)
SELECT city, salesterritory FROM dbo.dimension_city
  FOR TIMESTAMP AS OF current_timestamp - INTERVAL '10' SECOND
WHERE city = 'Bazemore';
-- 3. put it back
UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore';"""


# the version that's current now: an agent makes one call at a time, so "10 seconds ago" could be after its own change
VERSIONS = 'SELECT snapshot_id FROM dbo."dimension_city$snapshots" ORDER BY committed_at DESC LIMIT 1'


async def timetravel_check_qualified(ctx: Ctx):
    """Two new versions of dbo.dimension_city since the step was first shown (the two UPDATEs), and the row as it was."""
    from .. import mcp_server as m
    try:
        n = (await m.run_sql('SELECT count(*) FROM dbo."dimension_city$snapshots"', lakehouse=ctx.vars["lh"]))["rows"][0][0]
    except Exception:
        return False, "no dbo.dimension_city yet: run the load first"
    base = ctx.state.setdefault("tt_base", n)
    ctx.save()
    now = {r[0] for r in (await m.run_sql("SELECT DISTINCT salesterritory FROM dbo.dimension_city WHERE city = 'Bazemore'",
                                          lakehouse=ctx.vars["lh"]))["rows"]}
    if "Tour" in now:
        return False, "Bazemore still says “Tour”: run the last UPDATE, which puts it back"
    return n >= base + 2, f"dbo.dimension_city has {n} versions (snapshots)" + ("" if n >= base + 2 else ": run both UPDATEs")


async def timetravel_do(ctx: Ctx):
    from .. import mcp_server as m
    lh = ctx.vars["lh"]
    ctx.state.setdefault("tt_base", (await m.run_sql('SELECT count(*) FROM dbo."dimension_city$snapshots"', lakehouse=lh))["rows"][0][0])
    ctx.save()
    version = int((await m.run_sql(VERSIONS, lakehouse=lh))["rows"][0][0])
    await m.run_sql("UPDATE dbo.dimension_city SET salesterritory = 'Tour' WHERE city = 'Bazemore'", lakehouse=lh)
    then = (await m.run_sql(f"SELECT salesterritory FROM dbo.dimension_city FOR VERSION AS OF {version} "
                            "WHERE city = 'Bazemore'", lakehouse=lh))["rows"]
    await m.run_sql("UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore'", lakehouse=lh)
    return f"Changed Bazemore, read the previous version ({then[0][0] if then else '?'}), changed it back."


CLONE = "CREATE OR REPLACE TABLE dbo.dimension_city_clone AS SELECT * FROM dbo.dimension_city"


async def clone_check(ctx: Ctx):
    n = await table_rows(ctx.vars["lh"], "dbo.dimension_city_clone")
    return bool(n), f"dbo.dimension_city_clone: {n:,} rows" if n else "no dbo.dimension_city_clone yet"


async def clone_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.run_sql(CLONE, lakehouse=ctx.vars["lh"])
    return "Copied dbo.dimension_city to dbo.dimension_city_clone."


QUERY_SQL = ("SELECT salesterritory, round(sum(sumofprofit)) AS profit\nFROM dbo.aggregate_sale_by_city\n"
             "GROUP BY 1 ORDER BY 2 DESC")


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
        ("Profit by territory", "dbo", "aggregate_sale_by_city", "pie",
         {"groupby": ["salesterritory"], "metric": metric("sumofprofit", "Profit")}),
        ("Top cities", "dbo", "aggregate_sale_by_city", "table",
         {"query_mode": "aggregate", "groupby": ["city", "stateprovince"], "metrics": [metric("sumofprofit", "Profit")],
          "order_desc": True, "row_limit": 15}),
    ]


# ── each step over MCP ──────────────────────────────────────────────────
def _sql(ctx, *statements):
    return [call("run_sql", sql=q, lakehouse=ctx.vars["lh"]) for q in statements]


MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "pipeline": lambda ctx: [call("create_pipeline", workspace=ctx.ws, name=PIPELINE, steps=steps_of(ctx.vars["lh"]))],
    "run": lambda ctx: run_calls(ctx, PIPELINE),
    "timetravel": lambda ctx: _sql(ctx, VERSIONS, "UPDATE dbo.dimension_city SET salesterritory = 'Tour' WHERE city = 'Bazemore'",
                                   "SELECT city, salesterritory FROM dbo.dimension_city FOR VERSION AS OF "
                                   "<snapshot_id from the first call> WHERE city = 'Bazemore'",
                                   "UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore'"),
    "clone": lambda ctx: _sql(ctx, CLONE),
    "query": lambda ctx: _sql(ctx, QUERY_SQL) + [call("save_query", workspace=ctx.ws, name=QUERY, sql=QUERY_SQL,
                                                       lakehouse=ctx.vars["lh"])],
    "report": lambda ctx: chart_calls(ctx, REPORT, ctx.vars["lh"], charts()),
}


TOUR = Tour(
    slug="warehouse", order=3, level="Core", minutes=20,
    title="Data warehouse",
    summary="Wide World Importers as a warehouse: COPY INTO with pipeline Copy steps (50 million rows), a "
            "'stored procedure' as a SQL step, time travel, a table clone, a saved query and a report.",
    fabric_url="https://learn.microsoft.com/fabric/data-warehouse/tutorial-introduction",
    tools=["Lakehouse SQL endpoint", "Pipeline (Copy + SQL)", "Time travel", "SQL query", "Report"],
    lakehouses={"lh": "wideworldimporters"}, mcp=MCP,
    intro="Fabric's warehouse tutorial, on Poldrix's SQL endpoint: every lakehouse is read/write SQL "
          "(UPDATE, DELETE, MERGE, CREATE TABLE AS) on Iceberg, so the warehouse is a lakehouse you drive with SQL.",
    outro="Warehouse work as SQL on Iceberg: a <b>pipeline</b> loads (Copy ≈ COPY INTO) and transforms "
          "(SQL step ≈ stored procedure), <b>time travel</b> reads earlier versions, a <b>clone</b> is a CREATE TABLE AS, "
          "and the <b>SQL endpoint</b> feeds a <b>saved query</b> and a <b>report</b>.",
    steps=[
        Step("workspace", "Your tour workspace", "We made the workspace <b>{ws}</b> for this tour.", where="/w/{pid}",
             fabric="Create a workspace"),
        Step("lakehouse", "Create the warehouse (a lakehouse)",
             "Create a lakehouse named <code>{lh}</code>. Its SQL endpoint is the warehouse: Trino SQL, read and write.",
             where="/w/{pid}/new/lakehouse", highlight='form[action$="/lakehouses"]', snippet="{lh}", snippet_label="Name",
             check=lakehouse_check, do=lakehouse_do, fabric="New item → Warehouse"),
        Step("pipeline", "Load with a pipeline (COPY INTO)",
             "Fabric loads the tables with <code>COPY INTO</code> and builds an aggregate with a stored procedure. "
             "Here that's one <b>pipeline</b>. Give it the name below, then click <b>+ Add step</b> three times: two "
             "<b>Copy data</b> steps from the links below, into the tables <code>dbo</code> . <code>dimension_city</code> and "
             "<code>dbo</code> . <code>fact_sale</code> (<b>Replace it</b> is already chosen), then a <b>SQL</b> step with "
             "the aggregate. Press <b>Create pipeline</b>.",
             where="/w/{pid}/pipelines/new", highlight=".pl-add, #pe-name",
             snippet=[("Pipeline name", PIPELINE),
                      ("Copy step 1: source URL (target dbo.dimension_city)", f"{SRC}/dimension_city.parquet"),
                      ("Copy step 2: source URL (target dbo.fact_sale)", f"{SRC}/fact_sale.parquet"),
                      ("SQL step: the statement", AGG)],
             check=pipeline_check, do=pipeline_do,
             fabric="COPY INTO; CREATE PROCEDURE populate_aggregate_sale_by_city"),
        Step("run", "Run the load",
             "<b>Run now</b> and watch the steps. fact_sale is one 399 MB file with 50 million rows: it streams into "
             "the table in about six minutes.",
             where=lambda ctx: f"/w/{{pid}}/pipelines/{ctx.state['pipeline']}" if ctx.state.get("pipeline") else "/w/{pid}",
             highlight='form[action$="/run"] button', check=run_check, do=run_do, fabric="Run COPY INTO / EXEC the procedure"),
        Step("timetravel", "Time travel",
             "Iceberg keeps every version of a table. In the <b>SQL</b> pane, run the three statements "
             "below together (paste them all, then press <b>Run</b>, which runs them all; each has its own result): change a row, read the "
             "table as it was 10 seconds ago, change it back. Run one by one, 10 seconds may already be after your change. For an exact version, "
             "take its id from <code>dbo.\"dimension_city$snapshots\"</code> and use <code>FOR VERSION AS OF</code>.",
             where="/w/{pid}/lh/{lh}?pane=sql&lens=sql", highlight=LH_SQL, snippet=TT, snippet_label="SQL (a script of three statements)",
             check=timetravel_check_qualified, do=timetravel_do, fabric="SELECT … OPTION (FOR TIMESTAMP AS OF …)"),
        Step("clone", "Clone a table",
             "Make a copy to experiment on. <code>CREATE TABLE AS</code> copies the rows, which is quick for a table this size; "
             "Fabric's clone copies only the metadata.", where="/w/{pid}/lh/{lh}?pane=sql&lens=sql", highlight=LH_SQL,
             snippet=CLONE, snippet_label="SQL", check=clone_check, do=clone_do, fabric="CREATE TABLE … AS CLONE OF"),
        Step("query", "Save a query",
             "Run the profit-per-territory query and <b>Save as query…</b>", where="/w/{pid}/lh/{lh}?pane=sql&lens=sql",
             highlight=LH_SQL_SAVE, snippet=[("Query name", QUERY), ("SQL", QUERY_SQL)], check=query_check, do=query_do,
             fabric="Visual query / SQL query, saved"),
        Step("report", "Report",
             "Create a report called <code>Wide World Importers sales</code>, then press <b>+ Add chart</b> (top bar) twice, both on "
             "<code>dbo.aggregate_sale_by_city</code>: a <b>pie</b> grouped by <code>salesterritory</code>, and a <b>table</b> grouped by "
             "<code>city</code>, then by <code>stateprovince</code>. Both show <b>SUM</b> of <code>sumofprofit</code>.",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#nr-open-add, #nr-empty-add, #add-chart > summary, form[action$="/reports"]', snippet=REPORT, snippet_label="Report title", check=report_check, do=report_do, fabric="Power BI report"),
    ],
)
