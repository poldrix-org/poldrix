# Microsoft Fabric tutorials on Poldrix

Eight tutorials, done on Poldrix: Microsoft's four core Fabric tutorials, two advanced ones
(medallion layers with materialized lake views, fraud detection), a semantic model built after a
Microsoft training lab, and data apps, which is Poldrix's own. Each guide maps every Fabric step to
what you do in **Studio** (the web UI), with the checks that prove it worked and the places where
Poldrix differs. Each guide links to a page with **every step over MCP**: the exact tool calls and
arguments an agent makes, the same ones the tour's **Show the MCP calls** shows.

All eight are also **guided tours** in Studio (left menu → **Tours**): the tour makes a workspace of
your own and a panel walks you through the real pages step by step, checks each step, and can do a
step for you. See [tours.md](../tours.md).

| Tutorial | What it shows | Time | Guide |
|---|---|---|---|
| Lakehouse end-to-end (Wide World Importers) | Files upload + load to table, Copy data from Azure Blob, Spark notebooks writing Delta-style tables, SQL endpoint, report | ~8 min | [lakehouse.md](lakehouse.md) |
| Real-Time Intelligence (London bicycles) | Eventstream with a sample source, eventhouse table, streaming SQL (KQL's role), materialized view, streaming into the lakehouse, auto-refreshing dashboard, alert | ~1 min, then live | [real-time.md](real-time.md) |
| Data Science (bank customer churn) | Environment, ML experiment, SMOTE + RandomForest/LightGBM tracked in MLflow, model registry, batch scoring in Spark, report | ~3 min | [data-science.md](data-science.md) |
| Data Warehouse | COPY INTO (Copy steps), "stored procedure" (SQL step), time travel, clone, cross-database query, report | ~10 min | [data-warehouse.md](data-warehouse.md) |
| **Medallion lakehouse** (advanced) | Bronze files → tables, silver and gold as materialized lake views with data quality constraints (Fabric's notebook, unchanged), lineage, data quality report, scheduled refresh in lineage order, report on gold | ~2 min | [medallion.md](medallion.md) |
| **Fraud detection** (advanced) | 284,807 card transactions, LightGBM on raw vs SMOTE data in MLflow, registry, PREDICT batch scoring (Fabric's notebook almost unchanged), schedule, alert, report | ~6 min | [fraud-detection.md](fraud-detection.md) |
| Semantic model | Star schema, relationships (one inactive), measures made of measures, time calculations, views, report | ~25 min | [semantic-model.md](semantic-model.md) |
| Data apps | A Streamlit app on a lakehouse table: a chart, filters and numbers; opened by the whole workspace, each person seeing their own data | ~15 min | [data-apps.md](data-apps.md) |

## Three ways to run them

1. **A guided tour**: Studio → **Tours**, the same steps with a panel that points at what to click.
2. **Studio, by hand**: each guide's "In Studio" column. Sign in at your Studio address
   (`https://<domain>`).
3. **An agent over MCP**: set up the MCP server once ([docs/mcp.md](../mcp.md)), then give
   your agent the prompt at the top of each guide. The `poldrix` agent skill knows the recipes.

## Names in the guides

The guides use plain names: lakehouse `wwilakehouse`, workspace "Lakehouse tutorial". Lakehouse
names are global, so a tour adds a suffix: `wwilakehouse_<suffix>`, where `<suffix>` is six
characters of your tour workspace's id. Use your own names when you work by hand or with an agent.

## Names to know

| Fabric | Poldrix |
|---|---|
| Lakehouse / Warehouse | **Lakehouse**: an Iceberg warehouse + a Trino catalog of the same name + a Files area. Names are global and lowercase. |
| Delta tables, schema `dbo` | Iceberg tables `<lakehouse>.<schema>.<table>`; `dbo` is the default schema. Notebook code that writes `format("delta")` to `Tables/x` writes Iceberg `dbo.x`. |
| SQL analytics endpoint (T-SQL) | Trino SQL. Unquoted names are lowercased: `SumOfProfit` is `sumofprofit`. |
| KQL database / eventhouse | RisingWave (PostgreSQL-dialect streaming SQL) |
| Power BI report / real-time dashboard | Report (built natively into Studio, querying Trino directly as the viewer) |
| Activator | Alert (SQL condition → webhook) |
| ML experiment / model | MLflow, behind Studio's sign-in |

## Access

A workspace someone else made is readable only to people with a role in it. A workspace admin adds
people under **Settings → Members** (platform admins can add themselves to any workspace they see).
Viewer reads, contributor changes, member also adds people, admin also manages the workspace.

## For contributors: replaying the tutorials

The tutorials are also scripts, used as regression tests: over MCP, through Studio's pages, and
every tour end to end. [docs/development.md](../development.md) says how to run them.
`scripts/tour_mcp_docs.py` writes the **every step over MCP** pages in [mcp/](mcp/) from the tours
(`--check` tells whether they are current).

## Credits

Seven of the eight tutorials follow Microsoft's own: the Microsoft Fabric tutorials on Microsoft Learn and one
Microsoft training lab, each named and linked at the top of its guide. Data apps is Poldrix's own.

- **Text and steps** follow the Microsoft Learn tutorials, © Microsoft, licensed under
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The guides are rewritten for Poldrix: each step says
  what you do here instead, and where Poldrix differs.
- **Notebook code and SQL** come from those tutorials, from
  [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples) (Copyright (c) Microsoft Corporation, MIT
  License) and from the [MicrosoftLearning/mslearn-fabric](https://github.com/MicrosoftLearning/mslearn-fabric) labs
  (Copyright (c) 2023 Microsoft, MIT License), changed where Poldrix needs it (the first cell attaches the lakehouse,
  libraries come from the workspace's environment). The MIT notice is in [THIRD-PARTY.md](../../THIRD-PARTY.md).
- **Sample data** (Wide World Importers, the bank churn and credit card datasets) is downloaded from its owners'
  addresses when a tour runs; Poldrix doesn't ship it. The real-time tutorial's 20 London bike points are built in
  (Transport for London open data; see [THIRD-PARTY.md](../../THIRD-PARTY.md)).

Microsoft, Microsoft Fabric, Power BI, OneLake, Microsoft Purview, Microsoft Entra ID, Excel, Azure and other
Microsoft product names are trademarks of the Microsoft group of companies. Poldrix uses them only to say which
Microsoft feature a Poldrix feature corresponds to. Poldrix is an independent project: it is not affiliated with,
sponsored or endorsed by Microsoft.
