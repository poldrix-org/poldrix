# Medallion lakehouse (materialized lake views)

Fabric tutorial: <https://learn.microsoft.com/fabric/data-engineering/materialized-lake-views/tutorial>
Sample: <https://github.com/microsoft/fabric-samples/tree/main/docs-samples/data-engineering/MaterializedLakeViews/tutorial>
Guided tour: **Tours → Medallion lakehouse** (a workspace of your own, lakehouse `saleslakehouse_<suffix>`).

> Adapted from Microsoft's tutorial <https://learn.microsoft.com/fabric/data-engineering/materialized-lake-views/tutorial>: Microsoft Learn text © Microsoft, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); code from it and from [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples) © Microsoft Corporation, MIT License. Changed for Poldrix.

**You build:** one lakehouse with three layers. **Bronze**: ten CSVs in `Files/tutorial/<folder>`,
loaded into tables `bronze.agent`, `bronze.agent_commissions`, `bronze.location`, `bronze.orders`,
`bronze.sales`. **Silver** and **gold**: Fabric's own notebook (Spark SQL) declares nine
*materialized lake views* with data quality constraints. Then the lineage and the data quality
report, a pipeline that refreshes every view in lineage order on a schedule, a saved query and a
report on gold.

**Agent prompt:**

> Replicate Microsoft Fabric's "Implement medallion architecture with materialized lake views"
> tutorial on Poldrix in a new workspace "Medallion tutorial" with lakehouse "saleslakehouse": fetch
> the ten CSVs of docs-samples/data-engineering/MaterializedLakeViews/tutorial from
> microsoft/fabric-samples into Files/tutorial/<folder>/, load each folder into a table in schema
> bronze, write Fabric's notebook (its Spark SQL, unchanged) as a notebook and run it, check the
> lake views and their data quality report, schedule a daily refresh, and build a report on gold.

## Steps

| # | Fabric | In Studio |
|---|---|---|
| 1 | Workspace, lakehouse SalesLakehouse with schemas | **+ New item → Lakehouse** `saleslakehouse` (every lakehouse has schemas) |
| 2 | Files → Upload folder `tutorial` | Lakehouse → **Files** → **Upload**: a folder (keeps the subfolders), or a link per file |
| 3 | Tables → New schema shortcut → Files/tutorial, rename to `bronze` | Files → `tutorial` → on each folder **Load to table (all files)**, schema `bronze`, table = folder name, values with leading zeros **read as numbers** |
| 4 | Upload the tutorial's Notebook, attach the lakehouse | **+ New item → Notebook**, paste the cells (each a `%%sql` cell) |
| 5 | Run all | the notebook page's **Run all** |
| 6 | Materialized lake views → Manage: lineage; Data quality report | Lakehouse → **Lake views**: Lineage, Checks (the data quality report), Recent runs |
| 7 | Manage schedules → New schedule | Lake views → **Schedule refresh…**: Repeat (minutes, hourly, daily, weekly with days, monthly, or custom cron) and a time, e.g. daily at 07:15; **Change** edits it later. It is a pipeline with one SQL step, `REFRESH MATERIALIZED LAKE VIEWS`. |
| 8 | Run the schedule, Monitor hub | Pipeline → **Run now**; Monitor; Lake views → Recent runs |
| 9 | (SQL analytics endpoint) | Lakehouse → **SQL**, Save as query… |
| 10 | (Power BI on gold) | **+ New item → Report**, **+ Add chart** ×4 |

## Notes

The notebook is Fabric's, cell for cell; only the lakehouse name changes (`SalesLakehouse` →
yours; a name that differs only in letter case works as is):

```sql
%%sql
CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS saleslakehouse.silver.sales_consolidated
(
CONSTRAINT sales_quantity_chk CHECK (Quantity!=0) ON MISMATCH DROP
)
AS SELECT SV.Agent_ID, OV.Order_ID, … FROM saleslakehouse.bronze.`orders` OV
LEFT JOIN saleslakehouse.bronze.`sales` SV on OV.ORDER_ID = SV.ORDER_ID
LEFT JOIN saleslakehouse.bronze.`location` LV on OV.ORDER_ID = LV.ORDER_ID
```

How lake views behave here:

- The `CREATE MATERIALIZED LAKE VIEW` statement works in the SQL pane, saved queries, notebooks
  (`%%sql`, `spark.sql`), pipeline SQL steps and MCP `run_sql`; Spark SQL syntax is fine.
- A view is stored as an ordinary table, written as whoever runs the statement or the refresh.
- A row passes a constraint only when its condition is true (NULL fails). `DROP` leaves the row out;
  `FAIL` (the default) stops that view's refresh and keeps its previous contents.
- `REFRESH MATERIALIZED LAKE VIEWS` (Poldrix's addition) refreshes all of a lakehouse's views, inputs
  first; a view whose sources haven't changed is skipped, and new rows alone are added where possible.
- Every refresh is recorded with counts per constraint: that is the data quality report.

## Check it

- Bronze: `agent` 37,252 rows · `agent_commissions` 60,991 · `location` 25,504 · `orders` 27,133 · `sales` 31,115.
- Lake views: 2 in silver (`sales_consolidated`, `sales_data_cleaned`), 7 in gold, all `success`.
- Data quality report: `sales_quantity_chk` (DROP) catches 27,091 rows; `customer_id_chk` (FAIL) 0.
- `silver.sales_consolidated` 42 rows; `gold.total_commissions` and `gold.fact_sales` are empty.

The last two lines are the sample data, not the platform: the CSVs are synthetic and their keys
barely overlap (42 of 27,133 orders have a sales row; no agent in the sales rows appears in the
agent files). The left joins leave `Quantity` NULL for the other orders, the constraint drops
them, and the gold joins on agents find nothing. The tutorial itself shows no counts.

## Differences from Fabric

- Lake views are Iceberg tables refreshed by Studio, not Delta tables refreshed by Spark.
- Bronze tables are loaded from the files (Load to table), not a schema shortcut to `Files/tutorial`.
- The sample writes some numbers zero-padded (`sales.csv`: a quantity of `01`). Load to table keeps such columns as text unless
  you choose **read as numbers**, and the silver rule `CHECK (Quantity != 0)` needs a number: Trino doesn't compare text with
  numbers the way Spark does.
- The schedule is a pipeline, so it shows up in Monitor like any other run.

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/medallion.md](mcp/medallion.md).
