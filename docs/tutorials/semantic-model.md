# Semantic model (sales star schema)

Fabric tutorial: <https://microsoftlearning.github.io/mslearn-fabric/Instructions/Labs/15-design-semantic-model-scale.html>
(Microsoft's training lab "Design a semantic model for scale"; its repository is MIT-licensed).
Guided tour: **Tours → Semantic model** (a workspace of your own, lakehouse `salesmodel_<suffix>`).

> Adapted from Microsoft's training lab <https://microsoftlearning.github.io/mslearn-fabric/Instructions/Labs/15-design-semantic-model-scale.html> ([MicrosoftLearning/mslearn-fabric](https://github.com/MicrosoftLearning/mslearn-fabric), Copyright (c) 2023 Microsoft, MIT License), changed for Poldrix.

**You build:** a star schema made by a notebook (5,000 sales, 1,096 days, 10 products, 8 customers), a semantic model on it with four
relationships (one inactive), four measures and a fifth by ship date, time calculations for all of them, the model as views, and a report.

**Agent prompt:**

> Replicate Microsoft's lab "Design a semantic model for scale" on Poldrix in a new workspace "Semantic model tutorial" with lakehouse
> "salesmodel": make DimDate, DimProduct, DimCustomer and FactSales with a notebook, then a semantic model with the lab's relationships
> (ship date inactive), measures, time calculations and Sales by Ship Date. Ask it for total sales and growth per year, publish it as
> views and make a report.

## Steps

| # | Fabric | In Studio |
|---|---|---|
| 1 | Workspace + lakehouse | New workspace · **+ New item → Lakehouse** `salesmodel` |
| 2 | Import and run the notebook | **+ New item → Notebook**, the three cells, **Run all** |
| 3 | New semantic model, Manage relationships | **+ New item → Semantic model** `sales_model`: tick four tables, **Make a draft**, **Accept all**, **Save** |
| 4 | Measures (DAX) | **+ New** beside Measures: `[total_sales] - [total_cost]`, … with the value as you type, or described in words |
| 5 | Calculation group *Time Calculations* | on **Diagram**, click `dimdate`: which times to offer; **Field: its month** on `fulldate` |
| 6 | `USERELATIONSHIP` measure | on **Diagram**, click the dashed line, **New measure that uses it** |
| 7 | Validate | **Ask the model** tab |
| 8 | (reports connect to the model) | **Keep as a view** twice, **Save and publish** |
| 9 | Report | **+ New item → Report** → **+ Add chart** ×4 |

## Notes

Steps 3 to 8 happen on the semantic model's page; over MCP each change is a `save_semantic_model`
call with the whole model. In the model, time calculations are switched on with
`"time": {"date": "dimdate.fulldate", "offer": […]}` and the ship-date measure uses the inactive
relationship with `"use": ["factsales.shipdatekey"]`. Ask the model for `total_sales@yoy` to
check the time calculations (`query_semantic_model`).

## Check it

```sql
SELECT count(*) FROM dbo.factsales;                                  -- 5000
SELECT * FROM model.sales_over_time ORDER BY fulldate_month LIMIT 5;    -- total_sales, _ytd, _py, _yoy
SELECT * FROM model.sales_by_order_and_ship_year;                    -- by ship date some sales fall in 2025: no date, so year is empty
```

## Differences from Fabric

| Fabric | Poldrix |
|---|---|
| DAX | Trino SQL expressions; a measure made of others names them in `[brackets]` |
| Calculation group, six items | Built in once the model has a date: `measure@ytd`, `@qtd`, `@mtd`, `@py`, `@year_before`, `@yoy` |
| *Previous Year* (`PREVIOUSYEAR`) | `@year_before`: the whole year before. `@py` is the same period a year earlier (`SAMEPERIODLASTYEAR`), by the day: the 29th of February counts with the 28th |
| Direct Lake, query scale-out | Queries run on the lakehouse's tables, as the person who asks |
| Dynamic format string | A measure has one format; growth is a fraction (0.1 = 10%) |
| Measures in the report | Those by an inactive relationship or over time come from the model's own views |

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/semantic-model.md](mcp/semantic-model.md).
