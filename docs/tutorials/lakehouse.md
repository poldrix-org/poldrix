# Lakehouse end-to-end (Wide World Importers)

Fabric tutorial: <https://learn.microsoft.com/fabric/data-engineering/tutorial-lakehouse-introduction>
Guided tour: **Tours → Lakehouse end-to-end** (a workspace of your own, lakehouse `wwilakehouse_<suffix>`).

> Adapted from Microsoft's tutorial <https://learn.microsoft.com/fabric/data-engineering/tutorial-lakehouse-introduction>: Microsoft Learn text © Microsoft, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); code from it and from [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples) © Microsoft Corporation, MIT License. Changed for Poldrix.

**You build:** raw WWI files copied from Microsoft's Azure Blob storage into the lakehouse's Files,
two Spark notebooks that turn them into tables (a 50,150,843-row `fact_sale` partitioned by year and
quarter, five dimensions) and two business aggregates, a pipeline that runs it all, SQL queries and
a four-chart sales report.

**Agent prompt** (any agent with the MCP server and the `poldrix` skill):

> Replicate Microsoft Fabric's Lakehouse end-to-end tutorial (Wide World Importers) on Poldrix in a new
> workspace "Lakehouse tutorial" with lakehouse "wwilakehouse": upload and load dimension_customer,
> copy the WWI parquet files into Files, write and run the tutorial's two notebooks, query the
> aggregates on the SQL endpoint and build a sales report. Verify each step.

## Steps

| # | Fabric | In Studio |
|---|---|---|
| 1 | Create a workspace and a lakehouse `wwilakehouse` | **Workspaces → New workspace**; in it **+ New item → Lakehouse** |
| 2 | Upload `dimension_customer.csv` to Files, **Load to table** | Lakehouse → **Files** tab → Upload; the file's **⋯ → Load to table** (`dbo.dimension_customer`, 403 rows) |
| 3 | Notebook *01 - Create Delta Tables* | **+ New item → Notebook** (default lakehouse `wwilakehouse`), paste the cells |
| 4 | Notebook *02 - Data Transformation - Business Aggregates* | same |
| 5 | Pipeline: **Copy data** (Azure Blob `WideWorldImportersDW/parquet/full/` → `Files/wwi-raw-data/full`) then the two notebooks | **+ New item → Pipeline** (canvas editor): **+ Add step → Copy data** (source URL ending in `/` = a folder; target `Files/wwi-raw-data/full`), **+ Add step → Notebook** ×2, name it on the Trigger box → **Create pipeline** → **Run now**; the run page shows each step's state and log (about 7 minutes) |
| 6 | SQL analytics endpoint: query the aggregates | Lakehouse → **SQL** pane; or **+ New item → SQL query** and save it |
| 7 | Power BI report on the aggregates | **+ New item → Report**, then **+ Add chart** on the report (table, chart type, group-by column, aggregate) ×4; **Edit** to format axes, colors, slicers, and multi-page layout |

## Notes

The notebook code is Fabric's, with two changes. The first cell attaches the default lakehouse:

```python
import poldrix
spark = poldrix.lakehouse("wwilakehouse").spark()
```

```python
from pyspark.sql.functions import col, year, month, quarter
df = spark.read.format("parquet").load('Files/wwi-raw-data/full/fact_sale_1y_full')
df = df.withColumn('Year', year(col("InvoiceDateKey"))).withColumn('Quarter', quarter(col("InvoiceDateKey"))) \
       .withColumn('Month', month(col("InvoiceDateKey")))
df.write.mode("overwrite").format("delta").partitionBy("Year", "Quarter").save("Tables/fact_sale")
```

And in notebook 2, two of the renamed columns of `aggregate_sale_by_date_city` are lower case:
`sumoftotalincludingtax` and `sumofprofit` (Fabric: `SumOfTotalIncludingTax`, `SumOfProfit`), the
names the SQL endpoint and the report use.

Notebook 2 joins with `spark.read.table("wwilakehouse.fact_sale")`, writes
`Tables/aggregate_sale_by_date_city`, and uses a `%%sql` cell for the employee aggregate, all as in
Fabric. Spark SQL forms like ``delta.`Tables/dbo/fact_sale` `` work as well.

## Check it

```sql
SELECT count(*) FROM dbo.fact_sale;                                   -- 50150843
SELECT stateprovince, round(sum(sumofprofit)) AS profit
FROM dbo.aggregate_sale_by_date_city GROUP BY 1 ORDER BY 2 DESC LIMIT 3;
-- New York 1482546964 · Pennsylvania 1112083758 · Florida 936685914
```

Report "WWI sales": profit by month (line), top 15 states by profit (horizontal bar, sorted),
sales by territory (pie), total profit (big number).

## Differences from Fabric

- Tables are Iceberg, not Delta (Fabric's Delta/V-Order settings in the notebook are harmless no-ops).
- The SQL endpoint is Trino: column names come back lowercase (`sumofprofit`, not `SumOfProfit`).
- No semantic model / DAX / Direct Lake: the report is built natively into Studio and its charts query
  the lakehouse live over Trino, as the viewer.
- Copy data takes the Azure Blob folder URL directly; there's no connection object for public blobs.

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/lakehouse.md](mcp/lakehouse.md).
