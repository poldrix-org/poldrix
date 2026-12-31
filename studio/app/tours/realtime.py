"""Tour: Fabric's "Real-Time Intelligence" tutorial (London bicycles).

https://learn.microsoft.com/fabric/real-time-intelligence/tutorial-introduction
Eventstream with the Bicycles sample → eventhouse table → streaming SQL and a materialized view →
streamed into the lakehouse → auto-refreshing dashboard → an alert.
"""
from . import Ctx, Step, Tour, add_charts, call, chart_calls, has_item, items, metric, report_has_charts, table_rows, workspace_calls

COLS = ("bikepointid varchar, street varchar, neighbourhood varchar, latitude double, longitude double, "
        "no_bikes int, no_empty_docks int, timestamp timestamptz")
REPORT = "London bikes (real-time)"
MV = """CREATE MATERIALIZED VIEW bikes_latest AS
SELECT bikepointid, street, neighbourhood, latitude, longitude, no_bikes, no_empty_docks, timestamp,
       no_empty_docks - no_bikes AS bikes_to_be_filled,
       CASE WHEN no_empty_docks - no_bikes > 0 THEN 'Bikes to be filled' ELSE 'Remove some bikes' END AS action
FROM (SELECT *, row_number() OVER (PARTITION BY bikepointid ORDER BY timestamp DESC) AS rn
      FROM tutorialtable) t
WHERE rn = 1"""
COUNT = "SELECT neighbourhood, count(*) AS n FROM tutorialtable GROUP BY 1 ORDER BY 2 DESC"
ALERT = "Empty bike point"
ALERT_SQL = "SELECT street, neighbourhood, no_bikes FROM rt.bikes WHERE no_bikes = 0"


async def _es(ctx):
    from .. import mcp_server as m
    return await m.list_eventstreams(ctx.pid)


async def lakehouse_check(ctx: Ctx):
    ok = await has_item(ctx, "lakehouse", ctx.vars["lh"])
    return ok, f"lakehouse {ctx.vars['lh']} {'exists' if ok else 'not created yet'}"


async def lakehouse_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_lakehouse(ctx.pid, ctx.vars["lh"])
    return f"Created {ctx.vars['lh']}."


async def eventstream_check(ctx: Ctx):
    es = await _es(ctx)
    b = next((t for t in es["eventstreams"] if t["short"] == "bicycles"), None)
    if not b:
        if ctx.state.get("es"):
            ctx.state.pop("es", None)
            ctx.save()
        return False, "no eventstream “bicycles” yet"
    if ctx.state.get("es") != "bicycles":
        ctx.state["es"] = "bicycles"
        ctx.save()
    return bool(b["sample"]), "eventstream bicycles, sample " + ("running" if b["sample"] else "not started")


async def eventstream_do(ctx: Ctx):
    from .. import mcp_server as m
    es = await _es(ctx)
    if not any(t["short"] == "bicycles" for t in es["eventstreams"]):
        await m.create_eventstream(ctx.pid, "bicycles")
    if ctx.state.get("es") != "bicycles":
        ctx.state["es"] = "bicycles"
        ctx.save()
    b = next(t for t in (await _es(ctx))["eventstreams"] if t["short"] == "bicycles")
    if not b["sample"]:
        await m.start_sample(ctx.pid, "bicycles", "bicycles", 120)
    return "Eventstream bicycles with the Bicycles sample (2 hours of events)."


async def table_check(ctx: Ctx):
    from .. import mcp_server as m
    if "tutorialtable" not in (await _es(ctx))["eventhouse_objects"]["tables"]:
        return False, "no eventhouse table tutorialtable yet"
    n = (await m.eventhouse_sql(ctx.pid, "SELECT count(*) FROM tutorialtable"))["rows"][0][0]
    return n > 0, f"tutorialtable has {n:,} events" if n else "tutorialtable is empty so far: is the sample running?"


async def table_do(ctx: Ctx):
    from .. import mcp_server as m
    if "tutorialtable" not in (await _es(ctx))["eventhouse_objects"]["tables"]:
        await m.ingest_eventstream(ctx.pid, "bicycles", "tutorialtable", COLS)
    return "Streaming table tutorialtable reads the eventstream."


async def query_check(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.eventhouse_sql(ctx.pid, COUNT)
    return r["row_count"] > 0, f"{r['row_count']} neighbourhoods so far"


async def query_do(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.eventhouse_sql(ctx.pid, COUNT)
    top = ", ".join(f"{a} {b}" for a, b in r["rows"][:3])
    return f"Ran it: {top}…"


async def mv_check(ctx: Ctx):
    from .. import mcp_server as m
    if "bikes_latest" not in (await _es(ctx))["eventhouse_objects"]["materialized views"]:
        return False, "no materialized view bikes_latest yet"
    n = (await m.eventhouse_sql(ctx.pid, "SELECT count(*) FROM bikes_latest"))["rows"][0][0]
    return n > 0, f"bikes_latest: {n} bike points, always the latest reading"


async def mv_do(ctx: Ctx):
    from .. import mcp_server as m
    if "bikes_latest" not in (await _es(ctx))["eventhouse_objects"]["materialized views"]:
        await m.eventhouse_sql(ctx.pid, MV)
    return "Created bikes_latest."


async def sink_check(ctx: Ctx):
    n = await table_rows(ctx.vars["lh"], "rt.bikes")
    return bool(n), f"{ctx.vars['lh']}.rt.bikes: {n} rows" if n else "rt.bikes isn't fed yet (the sink commits about once a minute)"


async def sink_do(ctx: Ctx):
    from .. import mcp_server as m
    if "bikes_latest_to_rt_bikes" not in (await _es(ctx))["eventhouse_objects"]["sinks"]:
        await m.sink_to_lakehouse(ctx.pid, "bikes_latest", ctx.vars["lh"], "rt.bikes", mode="upsert", primary_key="bikepointid")
    return "bikes_latest now streams into rt.bikes (upsert on bikepointid); first commit within a minute."


async def report_check(ctx: Ctx):
    return await report_has_charts(ctx, REPORT, 2)


async def report_do(ctx: Ctx):
    from .. import mcp_server as m
    msg = await add_charts(ctx, REPORT, ctx.vars["lh"], charts())
    await m.set_report_refresh(ctx.pid, ctx.state["report_id"], 10)
    return msg + " It refreshes every 10 seconds."


def charts():
    return [
        ("Bikes by neighbourhood", "rt", "bikes", "echarts_timeseries_bar",
         {"x_axis": "neighbourhood", "metrics": [metric("no_bikes", "Bikes")], "row_limit": 20}),
        ("Bike points", "rt", "bikes", "table",
         {"query_mode": "raw", "all_columns": ["street", "neighbourhood", "no_bikes", "no_empty_docks", "action", "timestamp"],
          "row_limit": 50}),
        ("Bikes to be filled", "rt", "bikes", "big_number_total",
         {"metric": {"expressionType": "SQL", "label": "Bikes to bring",
                     "sqlExpression": "SUM(CASE WHEN bikes_to_be_filled > 0 THEN bikes_to_be_filled ELSE 0 END)"}}),
    ]


# ── each step over MCP ──────────────────────────────────────────────────
MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "eventstream": lambda ctx: [call("create_eventstream", workspace=ctx.ws, name="bicycles"),
                                call("start_sample", workspace=ctx.ws, eventstream="bicycles", kind="bicycles", minutes=120),
                                call("peek_events", workspace=ctx.ws, eventstream="bicycles", count=5)],
    "table": lambda ctx: [call("ingest_eventstream", workspace=ctx.ws, eventstream="bicycles", table="tutorialtable", columns=COLS),
                          call("eventhouse_sql", workspace=ctx.ws, sql="SELECT count(*) FROM tutorialtable")],
    "query": lambda ctx: [call("eventhouse_sql", workspace=ctx.ws, sql=COUNT)],
    "mv": lambda ctx: [call("eventhouse_sql", workspace=ctx.ws, sql=MV)],
    "sink": lambda ctx: [call("sink_to_lakehouse", workspace=ctx.ws, source="bikes_latest", lakehouse=ctx.vars["lh"],
                              target="rt.bikes", mode="upsert", primary_key="bikepointid")],
    "report": lambda ctx: chart_calls(ctx, REPORT, ctx.vars["lh"], charts())
                          + [call("set_report_refresh", workspace=ctx.ws, report=REPORT, seconds=10)],
    "alert": lambda ctx: [call("create_alert", workspace=ctx.ws, name=ALERT, lakehouse=ctx.vars["lh"], sql=ALERT_SQL,
                               webhook=f"https://ntfy.sh/{ctx.vars['topic']}", schedule=""),
                          call("run_pipeline", workspace=ctx.ws, pipeline=ALERT)],
}


async def alert_check(ctx: Ctx):
    al = await items(ctx, "alert")
    return bool(al), f"alert “{al[0]['name']}”" if al else "no alert yet"


async def alert_do(ctx: Ctx):
    from .. import mcp_server as m
    if not await has_item(ctx, "alert"):
        await m.create_alert(ctx.pid, ALERT, ctx.vars["lh"], ALERT_SQL, f"https://ntfy.sh/{ctx.vars['topic']}", schedule="")
    return f"Alert “{ALERT}” (runs when you run it; give it a schedule on its page)."


TOUR = Tour(
    slug="realtime", order=4, level="Core", minutes=15, realtime=True,
    title="Real-time intelligence",
    summary="London bicycles, live: an eventstream with a sample source, an eventhouse table, streaming SQL and a "
            "materialized view, streamed into the lakehouse, an auto-refreshing dashboard and an alert.",
    fabric_url="https://learn.microsoft.com/fabric/real-time-intelligence/tutorial-introduction",
    tools=["Eventstream", "Eventhouse", "Streaming SQL", "Lakehouse", "Report (auto-refresh)", "Alert"],
    lakehouses={"lh": "bikes"}, mcp=MCP, extra_vars=lambda s: {"topic": f"poldrix-tour-bikes-{s}"},
    intro="Events instead of files: bike docks across London report how many bikes they hold. You'll catch the "
          "stream, query it while it flows, keep the latest state per dock, land it in the lakehouse and watch a "
          "dashboard update itself.",
    outro="The real-time path: <b>eventstream</b> (Kafka topic) → <b>eventhouse</b> table (RisingWave, streaming "
          "SQL in place of KQL) → a <b>materialized view</b> that's always current → a <b>sink</b> into a "
          "<b>lakehouse</b> table → a <b>report</b> refreshing every 10 s → an <b>alert</b> on that table.",
    steps=[
        Step("workspace", "Your tour workspace",
             "We made the workspace <b>{ws}</b>, with real-time switched on: it has its own eventhouse and its own "
             "Kafka user.", where="/w/{pid}", fabric="Create a workspace; New item → Eventhouse"),
        Step("lakehouse", "A lakehouse for the results",
             "Create a lakehouse named <code>{lh}</code>: the live data will land in it for the dashboard.",
             where="/w/{pid}/new/lakehouse", highlight='form[action$="/lakehouses"]', snippet="{lh}", snippet_label="Name",
             check=lakehouse_check, do=lakehouse_do, fabric="(OneLake availability of the eventhouse)"),
        Step("eventstream", "An eventstream with sample data",
             "Create an eventstream called <code>bicycles</code> (+ New item → Eventstream), then open <b>Send events to it → Sample data</b> "
             "and start the <b>Bicycles</b> sample: events start flowing, and the stream's page shows the latest ones.",
             where=lambda ctx: "/w/{pid}/eventstreams/bicycles" if ctx.state.get("es") else "/w/{pid}/new/eventstream",
             highlight='form[action$="/realtime/topics"], form[action$="/sample"]',
             snippet="bicycles", snippet_label="Name", check=eventstream_check, do=eventstream_do,
             fabric="Eventstream → Use sample data → Bicycles"),
        Step("table", "Catch it in the eventhouse",
             "On the eventstream page, <b>Create streaming table</b> <code>tutorialtable</code> (replacing the prefilled <code>bicycles</code>) with these columns. "
             "From then on every event lands in the eventhouse as it arrives.",
             where="/w/{pid}/eventstreams/bicycles", highlight='form[action$="/realtime/ingest"]',
             snippet=[("Table (replace bicycles)", "tutorialtable"), ("Columns", COLS)], check=table_check, do=table_do,
             fabric="Eventstream destination: Eventhouse table"),
        Step("query", "Query the stream",
             "Open the <b>eventhouse</b> and run SQL over the live table: how many readings per neighbourhood "
             "(Fabric uses KQL: <code>summarize count() by Neighbourhood</code>). Run it twice: the counts grow.",
             where="/w/{pid}/eventhouse", highlight="form.editor", snippet=COUNT, snippet_label="Streaming SQL",
             check=query_check, do=query_do, fabric="KQL queryset"),
        Step("mv", "Always the latest: a materialized view",
             "A <b>materialized view</b> in the eventhouse is maintained continuously. This one keeps the newest "
             "reading per bike point plus two computed columns (Fabric: <code>arg_max</code> + an update policy).",
             where="/w/{pid}/eventhouse", highlight="form.editor", snippet=MV, snippet_label="Streaming SQL",
             check=mv_check, do=mv_do, fabric="Materialized view arg_max(Timestamp, *) by BikepointID"),
        Step("sink", "Stream it into the lakehouse",
             "In the eventhouse, choose <b>+ New → Stream into a table</b> and <b>Create sink</b>: source <code>bikes_latest</code> → lakehouse <code>{lh}</code>, "
             "table <code>rt.bikes</code>, mode <b>upsert</b> on <code>bikepointid</code>. Now the lakehouse holds the "
             "current state of every dock, readable by reports and SQL.",
             where="/w/{pid}/eventhouse", highlight='.lh-menu > summary, a[data-dialog="new-sink"], form[action$="/realtime/sink"]',
             check=sink_check, do=sink_do, fabric="Eventhouse OneLake availability"),
        Step("report", "A live dashboard",
             "Create a report called <code>London bikes (real-time)</code>, press <b>+ Add chart</b> (top bar) to add at least <b>2 charts</b> "
             "on <code>rt.bikes</code> (e.g. a bar chart of <code>no_bikes</code> by <code>neighbourhood</code> and a table of bike points), "
             "then open <b>⋯ → Auto-refresh → 10 s</b>.",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#nr-open-add, #nr-empty-add, #add-chart > summary, .bar-buttons details.item-menu > summary, form[action$="/reports"]',
             snippet=REPORT, snippet_label="Report title", check=report_check, do=report_do,
             fabric="Real-Time Dashboard"),
        Step("alert", "An alert",
             "Create an <b>Alert</b> (+ New item → Alert) on <code>{lh}</code> with the condition below: it fires when "
             "a dock is empty. <b>Test condition</b> shows whether it would fire now.<br>An alert needs something to do: open "
             "<b>+ Call a webhook</b> and paste the address below, a page of your own on "
             "<a href=\"https://ntfy.sh/{topic}\" target=\"_blank\" rel=\"noopener\">ntfy.sh</a> where you see the "
             "notifications arrive (that sends the rows to ntfy.sh, a public service). An email or a pipeline works too.",
             where="/w/{pid}/new/alert", highlight='form[action$="/alerts"]',
             snippet=lambda ctx: [("Name", ALERT), ("Condition (SQL)", ALERT_SQL), ("Webhook address", f"https://ntfy.sh/{ctx.vars['topic']}")], check=alert_check, do=alert_do,
             fabric="Activator: alert when no_bikes = 0"),
    ],
)
