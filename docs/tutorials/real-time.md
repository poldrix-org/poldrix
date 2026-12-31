# Real-Time Intelligence (London bicycles)

Fabric tutorial: <https://learn.microsoft.com/fabric/real-time-intelligence/tutorial-introduction>
Guided tour: **Tours → Real-time intelligence** (a workspace of your own, lakehouse `bikes_<suffix>`).

> Adapted from Microsoft's tutorial <https://learn.microsoft.com/fabric/real-time-intelligence/tutorial-introduction>: Microsoft Learn text © Microsoft, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); code from it and from [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples) © Microsoft Corporation, MIT License. Changed for Poldrix.

**You build:** an eventstream fed by the Bicycles sample (London bike points, docks and bikes), an
eventhouse table that ingests it continuously, the tutorial's queries, a materialized view with the
latest state per bike point plus the tutorial's "bikes to be filled" transformation, a continuous
upsert of that view into a lakehouse table, a dashboard refreshing every 10 seconds, and an alert.

**Agent prompt:**

> Replicate Microsoft Fabric's Real-Time Intelligence tutorial (London bicycles) on Poldrix in a new
> workspace "Real-Time Intelligence tutorial" with lakehouse "bikes": eventstream with the bicycles
> sample, eventhouse table, the tutorial's KQL queries as streaming SQL, the materialized view,
> a real-time dashboard and an alert when a bike point is empty. Verify each step.

## Steps

| # | Fabric | In Studio |
|---|---|---|
| 1 | Workspace + eventhouse | **Workspaces → New workspace**. Every workspace has its own eventhouse: there is nothing to create. Open it with **+ New item → Eventhouse**. |
| 2 | (OneLake availability needs a lakehouse) | **+ New item → Lakehouse** `bikes`: the live data lands in it for the dashboard |
| 3 | Eventstream with the **Bicycles** sample source | **+ New item → Eventstream** `bicycles`; on its page, under **Sample data**, pick Bicycles → **Start sample** |
| 4 | Eventhouse destination table `TutorialTable` | Eventstream page, card **Destination: eventhouse table**: table `tutorialtable`, the columns below → **Create streaming table** |
| 5 | KQL: `take 10`, `summarize count() by Neighbourhood` | Eventhouse → SQL: `SELECT * FROM tutorialtable LIMIT 10`, `… GROUP BY neighbourhood` |
| 6 | Materialized view `arg_max(Timestamp, *) by BikepointID` + transformation | Eventhouse SQL: `CREATE MATERIALIZED VIEW …` (below) |
| 7 | OneLake availability | Eventhouse → **+ New → Stream into a table**: `bikes_latest` → lakehouse `bikes`, table `rt.bikes`, upsert on `bikepointid` → **Create sink** |
| 8 | Real-time dashboard | **+ New item → Report**, **+ Add chart** ×3 on `bikes.rt.bikes` (bar, table, big number); **⋯ › Auto-refresh 10 s** on the report |
| 9 | Activator: alert when bikes run out | **+ New item → Alert**: condition `SELECT … FROM rt.bikes WHERE no_bikes = 0`, a webhook, a schedule; **Test condition** |

## Notes

Table columns (JSON field names, lowercase):
`bikepointid varchar, street varchar, neighbourhood varchar, latitude double, longitude double, no_bikes int, no_empty_docks int, timestamp timestamptz`

The materialized view (KQL's `arg_max` is a window function here; RisingWave keeps it current):

```sql
CREATE MATERIALIZED VIEW bikes_latest AS
SELECT bikepointid, street, neighbourhood, latitude, longitude, no_bikes, no_empty_docks, timestamp,
       no_empty_docks - no_bikes AS bikes_to_be_filled,
       CASE WHEN no_empty_docks - no_bikes > 0 THEN 'Bikes to be filled' ELSE 'Remove some bikes' END AS action
FROM (SELECT *, row_number() OVER (PARTITION BY bikepointid ORDER BY timestamp DESC) AS rn FROM tutorialtable) t
WHERE rn = 1
```

Dashboard charts: bikes by neighbourhood (bar), bike points (table with the action) and **bikes to
bring** = `SUM(CASE WHEN bikes_to_be_filled > 0 THEN bikes_to_be_filled ELSE 0 END)` (big number).
Summing `bikes_to_be_filled` itself is misleading: overfull stations are negative and cancel the
ones that need bikes.

## Check it

- `SELECT count(*) FROM bikes_latest` (eventhouse) → 20–21 bike points (the sample's 20 plus any you sent).
- `SELECT count(*) FROM rt.bikes` (lakehouse `bikes`) → the same, refreshed about once a minute (the eventhouse view is live).
- Run the alert's pipeline: its log says whether it fired and what the webhook answered.

## Differences from Fabric

- KQL → streaming SQL (RisingWave, PostgreSQL dialect). `take` → `LIMIT`, `summarize` → `GROUP BY`,
  `arg_max` → `row_number()` in a materialized view, `bin()` → `TUMBLE()`.
- The sample source runs inside Studio for up to a day (it resumes after a Studio restart).
  Real sources send to the eventstream's Kafka topic (Studio shows the bootstrap server and
  credentials) or through `send_events`.
- The dashboard is a native Studio report on the lakehouse table the eventhouse streams into, with auto-refresh.
- The alert is polled on a schedule (cron), not evaluated per event.

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/real-time.md](mcp/real-time.md).
