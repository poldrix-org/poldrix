# Data Warehouse (Wide World Importers)

Fabric tutorial: <https://learn.microsoft.com/fabric/data-warehouse/tutorial-introduction>
Guided tour: **Tours → Data warehouse** (a workspace of your own, lakehouse (the "warehouse") `wideworldimporters_<suffix>`).

> Adapted from Microsoft's tutorial <https://learn.microsoft.com/fabric/data-warehouse/tutorial-introduction>: Microsoft Learn text © Microsoft, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); code from it and from [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples) © Microsoft Corporation, MIT License. Changed for Poldrix.

**You build:** `dimension_city` and the 50,150,843-row `fact_sale` loaded from Azure Blob parquet
files, the tutorial's aggregate table built by a SQL step, time travel, a table copy (clone), a
saved query and a report. If you did the [Lakehouse tutorial](lakehouse.md) first, also a query
across two "databases": this warehouse and that lakehouse.

**Agent prompt:**

> Replicate Microsoft Fabric's Data Warehouse tutorial on Poldrix in a new workspace "Data Warehouse
> tutorial" with lakehouse "wideworldimporters": load dimension_city and fact_sale from the
> tutorial's Azure Blob parquet files, build aggregate_sale_by_city the way the tutorial's stored
> procedure does, try time travel and a clone, save a query and make a report. Translate T-SQL to
> Trino SQL. If the lakehouse wwilakehouse exists, also query across it and this warehouse.

## Steps

| # | Fabric | In Studio |
|---|---|---|
| 1 | Workspace + warehouse | New workspace · **+ New item → Lakehouse** `wideworldimporters` |
| 2 | `COPY INTO dimension_city / fact_sale` from Azure Blob | **+ New item → Pipeline**: **+ Add step → Copy data** ×2 (source = the `.parquet` URL, target `dbo.dimension_city` / `dbo.fact_sale`) |
| 3 | Stored procedure `populate_aggregate_sale_by_city` | **+ Add step → SQL** in the same pipeline: `CREATE OR REPLACE TABLE dbo.aggregate_sale_by_city AS SELECT …` (below); **Run now** (about 7 minutes, mostly the 399 MB fact file) |
| 4 | Time travel | Lakehouse SQL pane: `UPDATE …`, then `… FOR TIMESTAMP AS OF …` (below) |
| 5 | Zero-copy clone | `CREATE OR REPLACE TABLE dbo.dimension_city_clone AS SELECT * FROM dbo.dimension_city` |
| 6 | Saved query + Power BI report | **+ New item → SQL query**; **+ New item → Report** → **+ Add chart** ×2 |
| 7 | Cross-database query (needs the Lakehouse tutorial first; the tour skips it) | SQL pane: join `dbo.aggregate_sale_by_city` with `wwilakehouse.dbo.aggregate_sale_by_date_city` (below) |

## Notes

The "stored procedure" as one Trino statement:

```sql
CREATE OR REPLACE TABLE dbo.aggregate_sale_by_city AS
SELECT FS.invoicedatekey AS date, DC.city, DC.stateprovince, DC.salesterritory,
       SUM(FS.totalexcludingtax) AS sumoftotalexcludingtax, SUM(FS.taxamount) AS sumoftaxamount,
       SUM(FS.totalincludingtax) AS sumoftotalincludingtax, SUM(FS.profit) AS sumofprofit
FROM dbo.fact_sale FS JOIN dbo.dimension_city DC ON FS.citykey = DC.citykey
GROUP BY FS.invoicedatekey, DC.city, DC.stateprovince, DC.salesterritory
```

Time travel (run the three statements together with **Run**, so that 10 seconds ago is before the change):

```sql
UPDATE dbo.dimension_city SET salesterritory = 'Tutorial' WHERE city = 'Bazemore';
SELECT city, salesterritory FROM dbo.dimension_city
  FOR TIMESTAMP AS OF current_timestamp - INTERVAL '10' SECOND WHERE city = 'Bazemore';   -- the old value
UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore';
```

One at a time (as an agent does), read the version instead: take the newest `snapshot_id` from
`dbo."dimension_city$snapshots"` before the first `UPDATE`, then `… FOR VERSION AS OF <snapshot_id>`.

The cross-database query. A lakehouse is its own catalog, so a three-part name reaches another one
you can read (from the tour, the Lakehouse tutorial's lakehouse is `wwilakehouse_<suffix>`):

```sql
SELECT w.salesterritory, round(w.profit) AS warehouse_profit, round(l.profit) AS lakehouse_profit
FROM (SELECT salesterritory, sum(sumofprofit) profit FROM dbo.aggregate_sale_by_city GROUP BY 1) w
JOIN (SELECT salesterritory, sum(sumofprofit) profit FROM wwilakehouse.dbo.aggregate_sale_by_date_city GROUP BY 1) l
  ON w.salesterritory = l.salesterritory
ORDER BY 2 DESC LIMIT 3
```

## Check it

- `dbo.dimension_city` 116,295 rows · `dbo.fact_sale` 50,150,843 · `dbo.aggregate_sale_by_city` 152,291.
- Time travel: the `SELECT` shows `Southeast`, the value before the `UPDATE`.
- Cross-database: profit per sales territory is the same in both (Southeast ≈ 4,252,708,637).

## Differences from Fabric

- T-SQL → Trino SQL: no stored procedures (a pipeline SQL step instead), `CREATE TABLE AS` instead of
  `SELECT INTO`, `LIMIT` instead of `TOP`.
- `CLONE` is a full copy, not zero-copy.

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/data-warehouse.md](mcp/data-warehouse.md).
