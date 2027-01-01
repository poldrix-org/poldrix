---
name: poldrix
description: Build and operate data workloads on Poldrix, a self-hosted data platform running on the organisation's own server (its features map to Microsoft Fabric's), through its MCP server (tools named mcp__poldrix__*). Use when asked to create or change workspaces, lakehouses, tables, Files, notebooks, pipelines, dataflows, SQL queries, reports/dashboards, Streamlit data apps, semantic models, data agents, user data functions, SQL databases, eventstreams, the eventhouse, alerts, connections (databases, REST APIs, SFTP), mirrored databases, data products, governance (descriptions, glossary, certification, row rules), environments or ML experiments/models on Poldrix ("poldrix", "the platform"); to load data, query lakehouses, run or debug notebooks and pipelines; or to replicate a Microsoft Fabric tutorial, notebook or workflow there. Also for how to lay out, share and govern data on Poldrix the way it's meant to be used (its best practices).
---

# Poldrix via MCP

Poldrix is a self-hosted data platform: SeaweedFS + Iceberg (Lakekeeper) storage, Trino as the SQL endpoint,
Spark notebooks (JupyterHub), pipelines (Studio runs each in its own container), Kafka + RisingWave for real-time, native reports (Apache ECharts directly on Trino),
MLflow; governance is kept in Studio. Each organisation runs its own server: `<domain>` below is its
address (the one in the MCP server's address below). Studio (`https://<domain>`) is the web UI; the MCP
server at `https://<domain>/mcp` exposes the same operations as tools. **Every tool runs as the person
whose token is configured**, with their workspace roles: nothing is bypassed.

Further files of this skill:
- [reference.md](reference.md): every tool in one line each, notebook helpers, pipeline steps, loading
  data, deployments and Git, semantic models, apps step by step, Livy.
- [tutorials.md](tutorials.md): the generated copy of the Fabric tutorials' MCP steps (Studio's guided
  tours) — every step as the exact tool calls with their JSON arguments.

## Setup (once)

If no `mcp__poldrix__*` tools are available:

1. The person opens Studio → **Access tokens · MCP** (left nav, `/tokens`) → *Create token*. Tokens are
   personal and dropped after 30 days unused. Don't ask them to paste it in chat; they can run the command.
2. They add `https://<domain>/mcp` to their MCP client as a streamable HTTP server with the header
   `Authorization: Bearer poldrix_pat_...`. For Claude Code (the token page shows it with the token filled in):
   ```
   claude mcp add --transport http --scope user poldrix https://<domain>/mcp \
     --header "Authorization: Bearer poldrix_pat_..."
   ```
3. They restart the client; `whoami` should answer with their username.

401 = token missing, revoked, expired or unused for 30 days → make a new one.

Without MCP: every tool is also `POST https://<domain>/api/rest/<tool>` with the same token and the
arguments as a JSON object (`/api/rest/openapi.json`), and the `poldrix` command line
(`/api/cli/poldrix.py`: `poldrix login`, `sql`, `cp`, `run … --wait`, `call <tool> name=value`;
`poldrix desktop <lakehouse>` sets up rclone and `aws` for Files). Spark over REST: Livy (reference.md).

## How we build here (best practices)

The platform's best practices follow its architecture decisions; `best_practices()` lists the sections and
`best_practices("sharing")` returns one (the same text as `docs/best-practices.md`). Read the section before laying out
a workspace, sharing data, or building on another team's data. **When a request goes against a practice**, name it and
its why and offer the better way; if the person still wants theirs and the platform allows it, do it and record the
reason where there's a field for one (a share's `reason`, `dismiss_copy_flag`'s reason). Tool answers carry
`best_practice` warnings when a call goes against a practice: tell the person and offer the better way.
`best_practice_score(workspace | domain)` scores a workspace or domain, with findings to fix.

- **Ownership and layout.** The team that creates data owns it. One workspace per team per stage (*Sales [dev]*,
  *Sales [test]*, *Sales*), each with one lakehouse named after the team (`sales_dev`, `sales_test`, `sales`: lakehouse
  names are global and permanent). Layers are schemas with a prefix: `bronze_<source>` (`bronze_erp`, one per source
  system), `silver_<entity area>` (`silver_sales`), `gold_<subject>` (`gold_core` for conformed facts and dimensions,
  `gold_marts`); `product_<slug>` schemas are subscribed products. Dev and test read other teams' data from their
  production products; only the team's own data is staged. Test holds a production copy with production's rules.
- **Landing.** Source connections belong to the platform team and are shared (`list_connections`,
  `share_connection`); never put a password in code. Each team lands only its own data into `bronze_<source>`, and every
  landing pipeline ends with a `quality` step in warn mode. Real-time: the team whose system sends the events owns the
  eventstream and sinks it into its `bronze_<source>`.
- **Building.** Silver and gold as materialized lake views first (`run_sql`); notebooks only for what SQL can't do (ML,
  Python libraries, parsing); dataflows or Query Studio for people who don't code; pipelines orchestrate (land, refresh,
  check). Within the team's lakehouse, bronze → silver → gold copies are the normal flow.
- **Another team's data.** `search_products` first; subscribe (`subscribe_product`, the person accepts the terms) and
  read the views `get_product` names. Within one domain a share plus `create_shortcut` is fine; across domains
  `share_table` needs `reason` and `until`. **Reference, don't copy**: no `CREATE TABLE AS`, copy step or notebook
  write from another team's data unless the person gives a reason (an aggregate above every rule's grain, a
  point-in-time snapshot, a measured performance need). Combine teams' data as a view over their products.
- **Before sharing outside the team or publishing a product:** table and column descriptions, an owner and a data
  steward (`document_table`), private data handled (`private_data`, `mark_private_column`), and a contract on each
  product table (`save_table_contract`). A product doesn't go public uncertified. Versions: removing or renaming a column
  or table, or changing a type or a meaning, is a new major version; fixes and added columns are not.
- **Rules.** Written once, on the table (`save_table_security`) or the product's model (`save_product_rules`), naming
  groups, not people. A table built from masked columns keeps the mask (builders see full data; their tables mustn't
  leak it). Never work around a refusal by another path, a copy or an older layer: `explain_access` names the owner.
- **Using data.** Reports, data agents and apps read a semantic model where one exists (a product's model for another
  team's data). Writing back to a source system goes only through the owning team's functions or pipelines.
- **Item names:** engineering items `<type>_<layer>_<subject>`: `pl_bronze_erp_sales` (pipeline), `nb_silver_orders`
  (notebook), `df_` (dataflow), `q_` (query), `sm_` (semantic model), `fn_` (functions), `es_` (eventstream). What people
  open is named for people, in Title Case words without a prefix: reports ("Customer Health"), apps ("Call List"), data
  agents ("Sales Assistant").
- **Changing things.** Plan, show, then do: `plan_handover`, `plan_schema_move`, `plan_switch_to_product`, `plan_product_move`,
  `plan_retire_forwarding` first, then pass their `plan_id`. Verify with evidence: counts or figures before and after,
  and that the items reading the data still resolve. Prefer what can be undone (forwarding names, versions, the recycle
  bin). People decisions stay with people: roles, domain owners and stewards, group members, accepting product terms,
  making data public or private.

## Fabric → Poldrix

Microsoft Fabric's feature names, mapped to Poldrix's (Microsoft Fabric, Power BI, OneLake and Microsoft Purview are
trademarks of the Microsoft group of companies, named here only to find the matching feature; Poldrix is not
affiliated with Microsoft).

| Fabric | here | tools |
|---|---|---|
| Workspace (admin/member/contributor/viewer) | same | `list_workspaces`, `get_workspace`, `create_workspace`, `add_member`, `copy_workspace` |
| Lakehouse / Warehouse | Iceberg warehouse + Trino catalog of the same name + Files. **Names are global**, lowercase | `create_lakehouse`, `list_tables`, `describe_table` |
| Tables (Delta), schema `dbo` | Iceberg `<lakehouse>.<schema>.<table>` | `run_sql`, `create_table`, `load_file_to_table` |
| Files | same | `list_files`, `upload_file_from_url`, `write_file`, `read_file`, `query_files` |
| SQL endpoint / T-SQL | Trino SQL | `run_sql`, `save_query` |
| Visual query editor | Query Studio: a query as steps (blocks), SQL or asked for; profiles, plans, Promote | `build_query`, `save_query(steps=…)`, `sql_to_steps`, `profile_query`, `explain_query`, `promote_query` |
| Stored procedure | saved query with `{{ name }}` parameters; `EXEC name(…)` | `save_query(parameters=…)`, `run_saved_query` |
| Shortcut | table: Iceberg view; Files: another lakehouse's folder or S3 | `create_shortcut`, `create_files_shortcut`, `list_shortcuts` |
| Materialized lake view | same statement, run on Trino; lineage + quality report | `run_sql`, `list_lake_views` |
| Notebook, Environment | Jupyter notebook, Fabric paths work; workspace `requirements.txt` | `write_notebook`, `run_notebook`, `set_environment` |
| Data pipeline | steps copy / notebook / sql / script / web / lookup / if / foreach / approval / … | `create_pipeline`, `run_pipeline`, `get_run` |
| Dataflow Gen2 | steps without code, previewed | `save_dataflow`, `preview_dataflow`, `run_dataflow`, `list_dataflows` |
| Mirrored database, open mirroring | a schema on a schedule, whole or CDC (Postgres, MySQL/MariaDB, SQL Server); change files in a landing zone | `create_connection`, `create_mirror`, `create_open_mirror` |
| Copy job | chosen tables, whole / new rows / new and changed | `list_source_tables`, `save_copy_job` |
| Spark job definition, streaming | a workspace .py run with Spark; `mode="streaming"` always on | `save_spark_job`, `start_streaming_job` |
| Eventstream | Kafka topic; HTTP with a send-only key | `create_eventstream`, `send_events`, `start_sample`, `add_stream_source` |
| Eventhouse / KQL | RisingWave streaming SQL (PostgreSQL), materialized views | `ingest_eventstream`, `eventhouse_sql`, `sink_to_lakehouse` |
| Power BI report / RT dashboard | Native Studio report | `create_report`, `add_chart`, `set_report_refresh` |
| Activator | alert: SQL condition → webhook, email, pipeline, notebook; streaming alerts on events | `create_alert`, `save_streaming_alert` |
| Semantic model | measures in Trino SQL; Apache Ossie YAML in/out (DAX translated) | `suggest_semantic_model`, `save_semantic_model`, `query_semantic_model` |
| Data agent, user data functions | same (`fabric.functions` in Python) | `save_data_agent`, `ask_data_agent`, `save_functions`, `run_function` |
| SQL database | a workspace Postgres, mirrored into a lakehouse | `create_sql_database`, `query_sql_database` |
| ML experiment / model, AutoML | MLflow (`poldrix.mlflow()`), FLAML | `create_experiment`, `list_ml_runs`, `score_table`, `create_automl` |
| Apps | Streamlit `app.py`, data read as the viewer | `app_guidelines`, `test_app`, `save_app` |
| Purview, OneLake catalog | Studio governance: domains, descriptions, glossary, certification, data products | `get_table_governance`, `document_table`, `search_catalog`, `search_products` |
| OneLake security | row filters, column masks (for people or groups), data access roles | `save_table_security`, `save_data_role`, `list_groups` / `create_group` / `add_group_member`; with a directory (SCIM) `bring_in_group`, `set_group_role`, `set_domain_group` |
| Data quality | checks with a % correct and target, scores, templates, incidents; pipeline step `quality` (quarantine) | `suggest_quality_checks`, `preview_quality_check`, `save_quality_checks`, `run_quality_checks`, `quality_scores` |
| Deployment pipelines, Git | stages; any git server | `save_deployment`, `deploy_items`, `link_git`, `git_commit` |
| Monitor hub | same | `monitor_runs`, `run_series`, `get_job` (background jobs) |

Platform-admin tools (gateway, tenant settings, admin APIs, AI evals, run limits): see reference.md.

## How to work

- **Don't know where the data is?** Ask in words: `search_catalog("how much do we sell per region")` or `find(...)`.
  Hits marked `by_meaning` are leads: check their columns before building on them.
- **Orient first**: `get_workspace` lists every item (with ids) and whether pipelines and real-time are on.
  Workspaces are addressed by name or id; lakehouses by name only.
- **Names**: lakehouses, eventstreams, eventhouse tables, schemas: lowercase letters, digits, `_`.
- **Naming people**: tools take an e-mail address; when the person gives a name, find the address with `list_people(search=…)`
  (ask when several match).
- **Writes need contributor or above.** Viewer errors say so; don't retry, tell the person.
- **Deleting tools** (`delete_*`, `drop_table`, `purge_product`, `remove_member`, `revoke_invitation`; also a DROP or DELETE
  in `run_sql`): confirm with the person first. (MCP's `destructiveHint` is wider: it marks every tool that could replace or
  delete something.) `delete_workspace` / `delete_lakehouse` also demand `confirm_name`. Deleted things wait 7 days
  (`list_recycle_bin`, `restore_from_recycle_bin`, `restore_dropped_table`).
- **Long work returns a run id.** `run_pipeline` / `run_notebook` take `wait_seconds` (≤ 50: MCP clients time out
  after ~60 s); while `done` is false, call `get_run(wait_seconds=45)` again. Big copies take minutes.
- **Failures come back structured**: `errors` has the failing cell (source + traceback) or the step's error.
  Fix with `edit_notebook_cell` / `write_notebook` and rerun; `get_run_notebook` shows every cell's output;
  `rerun_failed_run` continues a pipeline from the failed step.
- **Verify** what you built: `run_sql` counts, `list_tables`, `add_chart`'s `check`. Give the person the
  Studio `url`s the tools return.
- **Schedules** are 5-field cron in the platform's time zone (`PIPELINES_TIMEZONE`; UTC unless the installation sets another);
  `""` = on demand. To pause one without losing it, set `"on": false` on its entry in `settings.schedules`
  (`update_pipeline`); `"on": true` (or leaving it out) runs it again, from then on.
- **Views run as their reader.** `run_sql` makes views `SECURITY INVOKER`; don't add `SECURITY DEFINER` (such a
  view over a shortcut works only for its maker). In notebooks and pipeline SQL steps write `SECURITY INVOKER` yourself.
  The one exception is Studio's own: a data product's version views run as the producing workspace (subscribers get
  the views, never the tables; the tables' rules are restated on them per reader).
- **Servers on the LAN** (a database, a NAS's S3, a git server, a webhook) are refused until a platform admin
  adds host and port under **Configuration › Gateway** (`save_gateway_entry`). Say so instead of retrying.
- **A feature turned off** ("… is turned off on this platform"): say so; don't look for a way around it.
- **Governance**: read a table's description and glossary terms (`get_table_governance`) before writing about
  what it means; document with `document_table` (or `draft_table_docs` for the owner to decide; don't accept
  drafts on the owner's behalf).
- **Data products**: when someone needs another team's data, `search_products` first (see *How we build here*). Query a product through
  the views `get_product` names, never its tables; check its `warranty_status`. Spark can't read those views: in a
  notebook use the Python kernel's `%%sql` or `poldrix.lakehouse(lh).sql(...)`. `subscribe_product` needs
  `accept_terms`: show the person the terms and let them decide. To move a subscriber to a new version, `plan_product_move` first and
  show what it does to their items; then `move_product_subscription` with its `plan_id`.
- **Data quality**: every check is a % correct (passed of in scope; NULLs out of scope) against a target %, with a
  dimension and a weight; a table's score is its checks' %, weighted. Draft with `suggest_quality_checks` or try one with
  `preview_quality_check`, show the person the % and failing rows, then `save_quality_checks` (it replaces the table's
  checks: send all of them). When one fails: `explain_quality_failure`, `quality_failing_rows`, `list_quality_incidents`.
  Every kind with a JSON example, templates, learned targets, quarantine, ODCS: reference.md › Data quality.
- **Contracts**: before changing a table's columns, check `get_table_contract`. Don't add `-- break contract`
  unless the person, knowing what breaks, asks; prefer adding columns or a new table.
- **Loading data**: pick the smallest tool that fits — `upload_file_from_url` → `load_file_to_table` for one
  file (a slow or big download comes back as a `job`: `get_job(job, wait_seconds=50)` until `success`, then load), a pipeline copy step for big files, folders, databases, REST and SFTP (reference.md › Loading data).

## SQL dialects

- **Lakehouse (`run_sql`) = Trino.** Unquoted identifiers are lowercased: Fabric's `SumOfProfit` is
  `sumofprofit`. `LIMIT n` not `TOP n`; `CAST(x AS varchar)`; `date_trunc('month', d)`;
  `CREATE OR REPLACE TABLE x AS SELECT` instead of `SELECT INTO`; `UPDATE` / `DELETE` / `MERGE` work;
  time travel `FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:00 UTC'` or `FOR VERSION AS OF <id>`;
  snapshots in `"t$snapshots"`; cross-lakehouse joins with three-part names. One statement per call. No
  zero-copy clone: `CREATE TABLE … AS SELECT`. Stored procedures: a saved query or a pipeline sql step.
- **Eventhouse (`eventhouse_sql`) = RisingWave (PostgreSQL).** KQL `T | take 10` → `SELECT * FROM t LIMIT 10`;
  `summarize count() by x` → `GROUP BY`; `arg_max(ts, *) by k` → `row_number() OVER (PARTITION BY k ORDER BY ts DESC) = 1`
  in a `CREATE MATERIALIZED VIEW` (kept current incrementally); `bin(ts, 5m)` → `TUMBLE(t, ts, INTERVAL '5 minutes')`.
  `to_char` ignores quoted literals and time zone patterns: build ISO text as
  `to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD') || 'T' || to_char(ts AT TIME ZONE 'UTC', 'HH24:MI:SS') || 'Z'`.
- No T-SQL, KQL or DAX anywhere; semantic-model measures are Trino SQL expressions.

## Notebooks

`write_notebook(workspace, notebook, cells=[{"type": "markdown"|"code"|"sql", "source": "..."}], lakehouse="lh")`.
`lakehouse` is the notebook's **default lakehouse**: every kernel (interactive, `run_notebook`, pipelines) starts
with `spark` and `lh` ready for it and `%%sql` working, so Fabric code runs unchanged: `spark.read.parquet("Files/raw/x")`,
`df.write.format("delta").save("Tables/sales")` (→ Iceberg `lh.dbo.sales`), `spark.read.table("lh.sales")`.
`other_lakehouses=["lh2"]` attaches more; `kernel="python"` (no Spark) or `kernel="sql"`. Iterate with
`run_notebook(notebook=…, wait_seconds=45)`, read the error, fix, rerun. Headless runs run as the **workspace
identity** with the workspace environment installed; a notebook's lakehouses must be its workspace's (or granted).
Helpers (`poldrix.lakehouse(lh).sql(q)`, `poldrix.mlflow(...)`, `notebookutils`, …) and the full path mapping are in
reference.md. Pandas-heavy notebooks need a pipeline run (`run_notebook`, 3.5 GB) rather than an interactive server (2 GB).

## Excel

Poldrix data in Excel (or Power BI Desktop) that refreshes: `excel_feed` gives the OData feed's address (a schema's tables,
a model's views, or a model's question: `measures` by `by`). The person connects with Data › Get Data › From OData Feed, Basic,
any user name and a personal access token as the password; or hands them its `workbook` link (an .xlsx with the queries in it,
filled when it opens in Excel for Windows), or the Poldrix add-in for Excel (Studio page /excel-addin: a panel to find and
insert tables and models, and =POLDRIX.MEASURE("<workspace>/<model>", "<measure>", "field=value")). Prefer a model's question to raw rows for measures, and a gold
schema to bronze. A one-off file instead: `export_query_result`.

## Reports

`create_report` → `add_chart(workspace, report, lakehouse, schema, table, name, viz_type, params)` per chart.
Column names lowercase. Metric:
`{"expressionType": "SIMPLE", "column": {"column_name": "sumofprofit"}, "aggregate": "SUM", "label": "Profit"}`.
Common: `big_number_total {"metric": M}`, `pie {"groupby": [c], "metric": M}`,
`echarts_timeseries_bar|line {"x_axis": c, "metrics": [M], "time_grain_sqla": "P1M"}`,
`table {"query_mode": "aggregate", "groupby": [...], "metrics": [M]}` or `{"query_mode": "raw", "all_columns": [...]}`.
Top-N bars need `"row_limit": N, "order_desc": true, "x_axis_sort": "<metric label>", "x_axis_sort_asc": false`.
Summing a signed per-row value (docks − bikes) cancels out: use a SQL metric like `SUM(CASE WHEN x > 0 THEN x ELSE 0 END)`.
Choose by the question (best practices › reports): change over time = a line per measure, parts of a whole = stacked
bars, a few groups = a dot plot on one scale, exact figures = a plain table below the charts. Tables get
`"show_cell_bars": false`: cell bars scale each column on its own and mislead.
A chart whose query fails isn't added: the error says why (usually a column name; a subquery in a filter or metric:
chart a view instead, e.g. a `*_latest` view); fix the params and add it again. Real-time:
`set_report_refresh(seconds=10)` on a table fed by `sink_to_lakehouse`, or `lakehouse="eventhouse:live"`.
Charts run as the person with the token you use: no authorization in a browser first. If a tool still says Superset
needs authorization (an older reports service), the person opens the given URL once in a browser.

## Apps

A workspace app is one Streamlit file, `app.py`, reading data **as the person viewing it** with
`poldrix_app.sql(...)`. Always: `app_guidelines(workspace)` first (the company's safety rules win over any
request; follow its look and brand) → look at the data → `test_app(workspace, code=…)` until `ok` →
`save_app(workspace, name, code)` → give the `url`. No network, no `eval`/`exec`, no `os.environ`, only the approved
packages (`app_packages`). The step-by-step build, brand helpers and subscriptions: reference.md › Apps.

## Tutorials

To replicate a Fabric tutorial (lakehouse end-to-end, medallion, data warehouse, real-time intelligence,
customer churn, fraud detection, semantic model) or the Data apps tour, follow [tutorials.md](tutorials.md)
with the person's own names. The tutorials keep Microsoft's own layout (a lakehouse per layer, `dbo`); for the
organisation's own work, follow *How we build here* instead. People can take the same tutorials as guided tours in Studio (**Tours**).
A finished example to look at or start from: `list_showcases`, `import_showcase` (public data, in a new workspace; relay its warning first).
