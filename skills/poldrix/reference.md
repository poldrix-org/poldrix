# Poldrix reference

The details behind [SKILL.md](SKILL.md). Contents:
[Notebook helpers](#the-poldrix-helper-notebooks-pipeline-notebooks-and-scripts) ·
[Fabric paths](#fabric-paths-in-notebooks) ·
[Loading data](#loading-data) ·
[Pipelines](#pipelines) ·
[Deployments and Git](#deployments-and-git) ·
[Semantic models](#semantic-models) ·
[Apps step by step](#apps-step-by-step) ·
[Tutorial notes](#tutorial-notes) ·
[Livy](#livy-api-spark-batches-and-sessions-rest) ·
[Tool catalog](#tool-catalog)

## The `poldrix` helper (notebooks, pipeline notebooks and scripts)

```python
# predefined in every kernel: `lh` and `spark` for the notebook's default lakehouse (attached on
# first use), `%%sql` cells; poldrix.default_lakehouse() -> (name, workspace) or None.
# Also Fabric's `notebookutils` (= `mssparkutils`): fs.ls/cp/mv/rm/mkdirs/head/put/append/exists on
# Files/… (default lakehouse), <lakehouse>/Files/…, abfss://…/<lh>.Lakehouse/Files/…, file:/…;
# notebook.run("Other", timeout, {"param": v}) -> its exit value (same session), notebook.exit(v)
# (a pipeline run then succeeds and logs v), runMultiple([...]); credentials.getToken(); lakehouse.list/get;
# runtime.context; variableLibrary; udf.getFunctions("<item>").<function>(…).
# `%run Other notebook {"param": v}` runs another workspace notebook's cells here.
# Not available: fs.mount, Key Vault (getSecret), creating lakehouses from code.
import poldrix
lh = poldrix.lakehouse("sales")              # attach by lakehouse name (optionally workspace="...")
spark = lh.spark()                           # SparkSession; catalog "sales"; Fabric paths on (fabric_paths=True)
spark = lh.spark(new=True)                   # fresh session (e.g. after a very long job: token renewal)
spark = lh.spark(shared=True)                # the Spark session your notebooks share (Spark Connect; same temp views); restart=True starts it over
spark = poldrix.spark(shared=True)           # the same, on the notebook's default lakehouse
poldrix.shared_spark_status()                # {"running", "lakehouse", "heap", "rss", "kernels", ...}; poldrix.stop_shared_spark() stops it
lh.sql("SELECT ...")                         # Trino (the SQL endpoint) -> pandas DataFrame
lh.table("dbo.orders")                       # PyIceberg table (scan, append, overwrite from pyarrow)
lh.write_table("bronze_web.visits", df)      # no Spark: makes the schema and table, replaces all rows; mode="append" adds rows
                                             # (pandas, polars, pyarrow, a DuckDB query read in batches, a list of dicts) -> rows written
lh.tables()                                  # ["dbo.orders", ...]
with lh.batch("orders", ["bronze_erp.orders", "bronze_erp.order_lines"]) as b:   # rows of several tables read whole or not at all:
    b.tag(df).writeTo("lh.bronze_erp.orders").append()   # b.id in batch_id (Spark, pandas, polars, pyarrow); logged in
                                             # dbo.batch_log at the end (not on error); a failed batch's rows go at the next start
done = lh.last_complete_batch("orders")      # readers: take it ONCE, then WHERE batch_id <= done in every table of that read
                                             # (0: none yet); one writer per name at a time, appends only, a table in one name
lh.files("raw/x.parquet")                    # s3a:// URL under Files/ for Spark
lh.files_root                                # "<bucket>/<...>/files/" prefix for fsspec paths
lh.fs                                        # s3fs filesystem on Files/ (pandas: lh.fs.open(lh.files_root + "a.csv"))
poldrix.lakehouses()                         # lakehouses you can see
poldrix.attached_lakehouses()                # the notebook's lakehouses, default first: [(lakehouse, workspace)]
poldrix.current_workspace()                  # {"id", "name"} of the notebook's workspace
poldrix.current_notebook()                   # this notebook's file name
poldrix.workspace_file("job.py")             # a file of the workspace (bytes); workspace="..." for another
poldrix.notebook_cells("Other")              # another notebook's cells: [{"type", "tags", "source"}]
poldrix.connection("crm").query(sql, params) # a workspace database connection -> DataFrame; .execute(...) -> rows changed
poldrix.connection("api").get("/v1/x", params={...})   # a REST API / secret connection, through Studio with its credentials
                                             # (.post(path, json=...), .request(method, path, data=, headers=); secret ones: auth="header:X-Api-Key")
                                             # -> .status_code, .json(), .text, .raise_for_status(); the key never reaches the notebook
poldrix.read_eventstream(spark, "<eventstream>", starting="latest")  # streaming DataFrame (Spark job definitions)
poldrix.token()                              # current access token (auto-renewed)
poldrix.whoami()                             # who the catalog thinks you are
mlflow = poldrix.mlflow("exp", workspace="WS")   # MLflow module, experiment "exp" in WS's MLflow workspace
mlflow = poldrix.mlflow(workspace="WS")      # tracking only (e.g. models:/<name>/latest)
mlflow = poldrix.mlflow("exp")               # the notebook's own workspace: leave workspace out in notebooks that move between stages
poldrix.environment("WS")                    # pip-install the workspace requirements.txt (interactive kernels)
poldrix.environment(name="churn-lgbm")       # a named environment, exactly its locked versions (first cell; also what its pipeline runs use)
```

In notebooks also: `display(df)` (pandas, Spark or polars; Table, Summary and Chart of the first 1,000 rows;
`summary=True` opens on the summary); AI functions on columns, `pdf["text"].ai.classify("a", "b")` (pandas, Spark);
SynapseML stand-ins (`ComputeModelStatistics`, `MLFlowTransformer`: `from synapse.ml... import ...` works).

`write_notebook(..., lakehouse="lh")` stores the default lakehouse in the notebook's metadata (as Fabric does) and
prepends `import poldrix; spark = poldrix.lakehouse("lh").spark()` (`attach_lakehouse=False` leaves it out).
`other_lakehouses=["lh2"]`: their tables are `lh2.schema.table`, their Files `"lh2/Files/x.csv"` (or
`abfss://…/lh2.Lakehouse/Files/x.csv`). `kernel="python"`: no Spark (fast start; pandas/polars/duckdb, `%%sql` on the
SQL endpoint); `kernel="sql"`: every cell Spark SQL (`%%pyspark` for Python). Pipeline runs use the notebook's
kernel and lakehouses.

High concurrency: notebook metadata `"poldrix": {"shared_session": true}` (Studio's kernel menu: *Shared with your
other notebooks*), or `poldrix.spark(shared=True)`, uses one Spark session shared with the person's other notebooks on
the same default lakehouse: ready in seconds, same temp views. A kernel can't have both (restart to switch). Headless
runs always get their own session.

Headless runs (pipelines, `run_notebook`) execute with papermill as the workspace identity; the workspace environment
(requirements.txt) is installed first. Script steps (`.py`) get the same environment and `import poldrix` works.
Interactive notebook servers are the person's own (JupyterLab in Studio, VS Code in the browser); MCP runs notebooks
headless only. Interactive servers have 2 GB, pipeline runs 3.5 GB unless the pipeline asks for more (`settings.memory_gb`,
up to the platform's limit). The Spark driver counts in that memory: for a result that fits in pandas, write it with PyIceberg
(`lh.write_table("schema.t", data)`) instead of starting Spark, and work through big tables in slices. A run that
runs out says so: "out of memory in code cell N (limit, peak)". The run page and get_run show the run's (its container's)
memory peak and the cell that reached it; a cell is noted when the peak so far grew by 64 MB or more in it.

## Fabric paths in notebooks

On by default in `lh.spark()` and the predefined `spark`:

| Fabric | becomes |
|---|---|
| `spark.read.*("Files/x")`, `df.write.save("Files/x")` | `s3a://.../files/x` of the attached lakehouse |
| `df.write.format("delta").save("Tables/t")` | `writeTo("<lh>.dbo.t")` (Iceberg; `partitionBy` kept, overwrite → createOrReplace) |
| `df.write.format("delta").saveAsTable("t")`, `("dbo.t")`, `("<lh>.t")` | the Iceberg table `<lh>.dbo.t` (`replaceWhere` and dynamic partition overwrite stop with an error: use `df.writeTo(…).overwrite(cond)` / `.overwritePartitions()`) |
| `"Tables/s/t"` | `<lh>.s.t` |
| `spark.read.format("delta").load("Tables/t")` | `spark.table("<lh>.dbo.t")` |
| `spark.read.table("<lh>.t")`, SQL `FROM <lh>.t` | `<lh>.dbo.t` |
| `CREATE SCHEMA IF NOT EXISTS <lh>.s` (or `NAMESPACE`, `DATABASE`; `DROP`, `USE`, `SHOW TABLES IN` too) | the schema `s` of the lakehouse, as Trino's `CREATE SCHEMA` (a schema inside a schema, `<lh>.dbo.s`, is refused: Trino and `<lh>.s.t` names don't see those) |
| `%%sql` cell | `spark.sql(cell)`, result displayed |
| Spark SQL ``delta.`Tables/t` `` / ``parquet.`Files/x` `` | `<lh>.dbo.t` / the Files URL (prefer `lh.t`) |
| `spark.conf.set("spark.microsoft...")`, V-Order settings | harmless no-ops |

## Loading data

Pick the smallest tool that fits.

| Source | Use |
|---|---|
| Look into files, or reshape them while loading | `query_files` (SQL over Files; `save_table` writes the result) |
| Classify / summarize / extract from files as they land | `ai_transform_files(lakehouse, folder, table, function, options)` |
| One public file ≤ 300 MB | `upload_file_from_url` → `load_file_to_table` (CSV/Parquet/JSON/Excel, ≤ ~100 MB to load; a whole `Files/<folder>` into one table) |
| Big file, folder of files (URL ending `/`, Azure Blob listing), or scheduled | pipeline **copy** step: `target` `"schema.table"` (streams, any size) or `"Files/<folder>"`; `mode` overwrite, append or upsert (with `keys`) |
| Small inline data | `write_file` (text/base64, ~20 MB) or `run_sql` `INSERT ... VALUES` / `CREATE TABLE AS` |
| Postgres / MySQL / SQL Server | `create_connection` (tested, encrypted) → copy step with `connection` + `sql`, or `create_mirror`; chosen tables: `save_copy_job` |
| A REST API (paged JSON) | `create_connection(kind="rest")` → copy step with `source_url` (path) and `parameters.records` / `paging` |
| An SFTP server | `create_connection(kind="sftp")` → copy step with `source_url` (a path or `*.csv`); only new or changed files each run |
| Shaping without code | dataflow: `save_dataflow`, `preview_dataflow`, `run_dataflow` |
| Transformations | notebook (PySpark) or a pipeline **sql** step (`CREATE OR REPLACE TABLE ... AS SELECT`) |
| Events | `send_events` / `start_sample` → `infer_event_schema` → `ingest_eventstream` |
| Earlier state of a table | `table_history`, then `restore_table` (or `copy_to`), or `SELECT … FOR VERSION AS OF <id>` |
| Table maintenance | every night, for every lakehouse (3 days of history, 1-30); `maintain_tables`, `lakehouse_maintenance` |

Copying big files takes minutes: a 400 MB / 50 M-row parquet file ≈ 7 min.

## Pipelines

`create_pipeline(workspace, name, steps=[...], schedule)`; its description lists every step kind with its fields.
Steps (JSON objects):
```json
{"kind": "copy", "lakehouse": "lh", "source_url": "https://.../file.parquet", "target": "dbo.sales", "mode": "overwrite"}
{"kind": "copy", "lakehouse": "lh", "source_url": "https://acct.blob.core.windows.net/c/folder/", "target": "Files/raw", "mode": "overwrite"}
{"kind": "copy", "connection": "crm", "lakehouse": "lh", "sql": "select * from orders", "target": "bronze.orders", "mode": "overwrite"}
{"kind": "notebook", "notebook": "01 - Load.ipynb", "parameters": {"run_date": "2026-11-23"}}
{"kind": "sql", "lakehouse": "lh", "sql": "CREATE OR REPLACE TABLE dbo.agg AS SELECT ..."}
{"kind": "sql", "connection": "erp", "sql": "UPDATE Sales.Customers SET IsOnCreditHold = 1 WHERE CustomerID = {{ item.customerid | int }}", "target": "dbo.Recalc", "parameters": {"Day": "{{ run_date }}"}}
{"kind": "script", "script": "job.py"}
{"kind": "copy", "connection": "shop_api", "lakehouse": "lh", "source_url": "/orders?status=open", "target": "bronze.orders", "mode": "upsert", "keys": "id", "parameters": {"records": "data.items", "paging": "cursor", "cursor_param": "after", "cursor_from": "meta.next"}}
{"kind": "copy", "connection": "partner_sftp", "lakehouse": "lh", "source_url": "/outgoing/*.csv", "target": "Files/partner", "mode": "append"}
{"kind": "mirror", "connection": "crm", "source_url": "public", "lakehouse": "lh", "target": "crm"}
{"kind": "mirror", "connection": "erp", "source_url": "Purchasing", "tables": "Suppliers,PurchaseOrders", "lakehouse": "lh", "target": "erp"}
{"kind": "alert", "lakehouse": "lh", "sql": "SELECT ... WHERE bad", "source_url": "https://ntfy.sh/topic"}
{"kind": "function", "target": "<item>.<function>", "parameters": {"x": 1}}
{"kind": "dataflow", "target": "<dataflow name>"}
```
- A `sql` step with `connection` (Postgres, MySQL/MariaDB, SQL Server) writes to that outside database (Fabric's Script /
  Stored procedure activity; one transaction; outputs like a Lookup plus `changed`): use it for write-back instead of a
  notebook, with `{{ x | sql }}` (a quoted literal) or `{{ x | int }}` for values in statements: `{{ x }}` alone pastes the
  text in as SQL. Always for what comes from outside the workspace (`trigger_event`, file names, values another
  workspace, an app or an alert passes as parameters, `item` of a Lookup over such data).
- More kinds: `web` (HTTP), `lookup` (a query's result), `set` (a variable), `if`, `foreach` (inner steps per item;
  `at_once` 2-4), `until`, `switch`, `pipeline` (another pipeline's steps, or `"target": "<workspace>/<pipeline>"` across
  workspaces), `wait`, `fail`, `approval` (`answer_approval`), `quality`, `refresh` (lake views), `semantic` (publish a
  semantic model again), `ai`, `delete`, `eventhouse`, `email` (workspace members only).
- Every step takes `name`, `after` (conditions on earlier steps), `retries`, `retry_wait`, `timeout`. Steps that don't run
  after one another (`"after": []` starts with the run) run at the same time, up to `settings.parallel`.
- Templates `{{ … }}`: the pipeline's parameters (`settings.parameters`, set per run with `run_pipeline(parameters=…)`),
  `run_date` and other built-ins, `steps.<name>.<output>`, `vars.<name>`, `item` / `index` in a For each,
  `secret('<connection>')` in Web steps (then the run log shows only the address and the status, not the answer), `{{ library.<library>.<name> }}` (values per stage: `save_variable_library`;
  notebooks: `notebookutils.variableLibrary`).
- Starting: `schedule` / `settings.schedules` (several, with time zone, first/last day and `"on": false` to switch
  one off; it keeps its settings, and switched on it runs from then on, no catching up) are 5-field cron in the
  platform's time zone (`PIPELINES_TIMEZONE`; UTC unless the installation sets another), `""` = on demand; `settings.triggers`: after
  another pipeline, files arriving (steps get `trigger_files`; Copy reads `Files/…`), events in an eventstream
  (`trigger_events`).
- Incremental copies: a Copy from a connection with `"watermark": "updated_at"` (mode append or upsert) copies only what's
  new; with upsert, `"deleted": "delete"|"mark"` follows rows deleted at the source (the query must return all current
  rows). `"watermark": "new"` on a Copy from files or a URL skips what was copied before (also a `Files/<folder>/`).
- Leading zeros: a Copy of CSV into a table (URL, Files or SFTP) keeps columns whose values are written with leading zeros
  (01234) as text; `"leading_zeros": "number"` reads them as numbers (zero-padded numbers, as Fabric does). Same choice
  as load_file_to_table's `leading_zeros`.
- Messy files: a Copy unpacks `.gz` and `.zip` by itself; `"file_options"` says how a CSV is written (`delimiter`, `quote`,
  `comment`, `skip_rows`, `null`, `all_text`, `header`, `encoding`, and `file` to pick from a `.zip`), `"headers"` sends
  request headers with a URL (a `User-Agent`; credentials go in a REST connection). Try these before a notebook.
- Retries: transient eventhouse/Trino errors are retried by the run for reads and deletes; mark an INSERT/UPDATE/MERGE step
  `"idempotent": true` when running it twice is harmless, so it's retried too.
- Changing one step of a long pipeline: `update_pipeline(step_ops=[{"op": "move", "step": "x", "before": "y"}])` (also
  `replace` / `update` / `insert` / `delete`). `rerun_failed_run` continues a failed run (a failed For each: only its
  failed items).

## Deployments and Git

Dev to prod: `save_deployment` (2 to 5 workspaces as stages), `compare_stages`, `map_stage_lakehouses`, `deploy_items`.
Git: a workspace admin links the repository (`link_git`, or in Studio), then `git_status`, `git_commit`, `git_update`.
Every change is also kept in the workspace's own history (`workspace_history`, `restore_from_history`, `save_version`).
A lakehouse travels as `tables/<lakehouse>.<schema>.<name>.sql` (DDL, no data) and `lakehouses/<lakehouse>.json`
(schemas, table and Files shortcuts, quality checks, descriptions, which tables have row and column security);
semantic models as `semantic_models/<name>.ossie.yaml`. Applying makes what's missing and never changes data: a table
whose columns differ comes back `ok: false` saying how (change it yourself with ALTER TABLE). Security rules aren't in
Git (`deploy_items` copies them when you're an admin of both stages).

## Semantic models

Start with `suggest_semantic_model` (relationships proved on the data, a date table, measures), then
`save_semantic_model` (JSON or YAML; its description has the format), `query_semantic_model` (its answer has `formats`: each measure column's d3 format; a measure's `format` is `,.2f`, `,.0f`, `.1%`, `$,.2f` or `$,.0f` for dollars), `publish_semantic_model`
(as views). Measures are Trino SQL expressions, asked over time as `measure@ytd`, `@qtd`, `@mtd`, `@py`, `@year_before`,
`@yoy` once the model has a `time` date; `query_semantic_model`'s `having` keeps the rows whose measures qualify
(`{"measure": "units", "op": "<", "value": "units@py"}`: what sold less than a year earlier); an `inactive` relationship
counts only for measures that `use` it. A Power BI / Fabric model converted to Apache Ossie (Microsoft's converter)
comes in with `import_semantic_model` (`preview=true` first; DAX translated by rules or the AI, each measure run once;
uncertain ones are drafts until `confirm_semantic_measure`); `export_semantic_model` gives Ossie YAML with ai_context
from descriptions and glossary terms: good context for another agent. A data agent can take a `model`.

## Data quality

A check is a population and a test, so every check has a **% correct = passed of in scope**, compared with its
`target` (% that must pass, default 100). NULLs are out of scope (only `not_null` counts them); no rows in scope is
"no data", not 0 or 100%. Each check also has a `severity` (`fail`: alerts, opens an incident, fails a pipeline's quality
step; `warn`: shown only), a `dimension` (completeness, validity, uniqueness, consistency, accuracy, timeliness; a default
per kind) and a `weight` (1 low, 2 medium, 3 high). A table shows "n of m checks pass" and a **quality score** (its checks'
%, weighted); never pool rows of different checks. Every kind takes `where` (a filter), `slice` (a column: the % per value),
`target`, `severity`, `dimension`, `weight`, `name`.

```json
{"kind": "not_null", "columns": ["id"]}                      (or "expression": "lower(trim(name))")
{"kind": "unique", "columns": ["id", "day"]}
{"kind": "range", "columns": ["amount"], "min": 0, "max": 1000}                    (also dates)
{"kind": "pattern", "columns": ["vat"], "pattern": "^[A-Z]{2}[0-9]{8,12}$"}
{"kind": "in_list", "columns": ["status"], "values": ["open", "paid"]}
{"kind": "rule", "condition": "ship_date >= order_date"}      (rows where it's NULL aren't counted)
{"kind": "group_rule", "columns": ["order_id"], "condition": "sum(line_total) = max(order_total)"}
{"kind": "reference", "columns": ["customer_id"], "table": "lh.dbo.customers", "ref_columns": ["id"]}
{"kind": "reconcile", "columns": ["order_id"], "compare": ["amount", "status"], "other": {"table": "lh.bronze.orders"}, "tolerance": 0.01}
{"kind": "reconcile", "columns": ["order_id"], "other": {"connection": "erp", "sql": "SELECT OrderID AS order_id FROM Sales.Orders"}}
{"kind": "aggregate", "columns": ["day"], "measures": ["sum(amount)", "count(*)"], "other": {...}, "tolerance_pct": 0.1}
{"kind": "query_rule", "sql": "SELECT o.total, sum(l.amount) AS lines FROM ... GROUP BY ...", "condition": "total = lines"}
{"kind": "fresh", "columns": ["loaded_at"], "hours": 24}      (no column: the table's last change; % = runs on time, 30 days)
{"kind": "volume", "what": "rows" | "added", "min": 1000, "max": 50000}   (no min/max: learns what's usual)
{"kind": "sql", "sql": "SELECT ... (rows that fail)", "population": "SELECT ... (what's counted)"}   (no population: a count, no %)
{"kind": "ratio", "sql": "SELECT count(*) AS total, count_if(ok) AS passed FROM ..."}
```

- A connection's rows in `reconcile` are named as this table's columns, up to 100,000 a side; bigger: `aggregate`.
  SQL reads this workspace's lakehouses only, read-only, checked when saved and before each run.
- **Work loop**: `suggest_quality_checks(lakehouse, "schema.table", ask="every invoice has a customer")` (AI drafts, each
  measured on the data; nothing saved) or `preview_quality_check` (one check now: %, slices, up to 20 failing rows) →
  show the person → `save_quality_checks` (replaces all of the table's own checks; template checks stay; `schedule`,
  `emails`, `webhook`) → `run_quality_checks` → `list_quality` (check ids, %, target, trend).
- **Failing rows**: `quality_failing_rows(lakehouse, check_id, run_id)`: the table as it was at that run (Iceberg time
  travel), read as you under your row and column rules; checks over other datasets keep a sample of up to 100 rows
  with the run (writers see it).
- **Learned targets**: `"target": "learned"`: the lower edge of what's usual for the check (median of its last 30 runs
  less 4 robust deviations, at least 0.5 points); it passes while learning (5 runs). The workspace's Data quality page
  lists checks below their usual even when they meet their target.
- **Scores**: `quality_scores(workspace= | domain= | product=)`: the tables' scores averaged (each table once), tables
  clean, checks passing, per dimension, the lowest tables, a 30-day trend. A data product's warranty can promise a
  minimum score (`min_score`).
- **Templates**: `save_quality_template(name, check)` with `{column}` where the column goes (`"condition": "{column} >= 0"`;
  kinds not_null, range, pattern, in_list, unique, rule, fresh, volume) → `apply_quality_template(template, to="term" |
  "domain" | "columns", ...)`; new columns and tables get them within ten minutes. `list_quality_templates`,
  `remove_quality_template` (all, or one place with `use_id`). Platform admins; a domain's owners and stewards for theirs.
- **Incidents**: a failing `fail` check opens one, at most one per table (its other failing checks join; a table written
  from one with an open incident joins that one as affected); a failure within 7 days reopens it; it closes after two
  passing runs. `list_quality_incidents(workspace)`, `act_on_quality_incident(workspace, incident, "accept" | "reopen" |
  "take", until="YYYY-MM-DD", note)`. Accept only when the person says so.
- **Why it fails**: `explain_quality_failure(lakehouse, check_id)`: since which run, where the failures concentrate, what
  writes the table and how its sources' checks do, what's downstream.
- **Pipelines**: `{"kind": "quality", "lakehouse": "lh", "target": "schema.table", "mode": ""}`; `target` empty = every table
  with checks. `mode` `""`: a failing `fail` check fails the step; `"warn"`: never fails it; `"quarantine"` (needs
  `target`): the rows failing row checks (not_null, range, pattern, in_list, rule) move to `<table>_quarantine` (with the
  check and when), then the checks run again; other kinds still fail the step.
- **ODCS**: `export_quality_contract(lakehouse, "schema.table")` gives Open Data Contract Standard v3 YAML (a round trip
  loses nothing); `import_quality_contract(lakehouse, "schema.table", yaml_text)` adds nullValues, duplicateValues,
  invalidValues, rowCount and SQL counts; the rest comes back in `skipped`.

## Apps step by step

A workspace app is one Streamlit file, `app.py`; everyone with a role in the workspace opens it (viewers too, not
readers), and it reads data **as the person viewing it**.

1. `app_guidelines(workspace)` first: the company's **app safety** rules (they win over any request: if one conflicts,
   build the closest app that follows them and say what was left out) and **app guidelines** (look and feel). Follow
   both. With a `brand` (the workspace's domain's), its theme is applied for you; `b = poldrix_app.brand()` gives
   `{"name", "primary", "palette", "logo", "icon", "rules"}` (None without a brand): `st.logo(b["logo"],
   icon_image=b["icon"])` when `b["logo"]`, `alt.Scale(range=b["palette"])` for several series, the `rules` for
   numbers and reports. Maps: no tiles (no network); `poldrix_app.geo("us-states")` / `("world-countries")` gives
   GeoJSON outlines for an Altair `mark_geoshape` layer.
2. Look at the data: `list_tables`, `describe_table`, `run_sql`.
3. Write `app.py`:
   ```python
   import streamlit as st, poldrix_app
   @st.cache_data(ttl=300)
   def load(viewer: str):                    # (cache per viewer: people see different rows)
       return poldrix_app.sql("SELECT region, sum(amount) AS sales FROM lh.sales.orders GROUP BY 1")
   df = load(poldrix_app.viewer()["username"])
   ```
   `poldrix_app.sql` runs one SELECT/WITH/VALUES on this workspace's lakehouses (full names), at most 50,000 rows,
   typed; `poldrix_app.viewer()` → `{"username", "name"}`. Apps have Streamlit 1.56, pandas, numpy, Altair, Plotly
   and pyarrow, plus what `app_packages` lists as approved (a platform admin approves more: `approve_app_package`).
   A button may start a pipeline the admin allowed (`allow_app_pipeline`): `poldrix_app.start_pipeline(...)`.
4. `test_app(workspace, code=…)`: runs it once headless, as you: `ok`, what it showed and what failed (with app.py's
   line), and any safety problems. Fix until `ok`.
5. `save_app(workspace, name, code)` publishes it (refused if it breaks the safety checks); give the person the `url`.
   In Studio, builders change apps in the builder (⋯ > Edit).
6. `describe_app(workspace, name, description)`: a sentence on what it's for (the gallery: `app_gallery`).
7. A snapshot by email on a schedule: `save_app_subscription(workspace, app, to, schedule, format)`.

Checked on every try-out and publish: no imports of network, process or database modules, no `eval`/`exec`, no
`os.environ`, no Streamlit components, no `unsafe_allow_html` with data, no addresses outside the platform.

## Tutorial notes

What to expect when following [tutorials.md](tutorials.md):
- Lakehouse end-to-end: the pipeline (copy + two notebooks) takes ≈ 5 min; `fact_sale` ≈ 50 M rows.
- Data warehouse: the `fact_sale.parquet` copy (399 MB / 50 M rows) takes ≈ 7 min.
- Real-time: `sink_to_lakehouse` fills the lakehouse table within ~10-20 s.
- Customer churn: the tutorial's blob is no longer public; the same 10,000-row file is
  `https://huggingface.co/joyjitroy/Bank_Churn_Prediction/resolve/main/Churn.csv`. Cast features to float64 before
  SMOTE; MLflow 3 needs an explicit `mlflow.sklearn.log_model(model, name="model", input_example=...,
  serialization_format="cloudpickle")`; `list_ml_runs` then shows test_f1 ≈ 0.6.
- Medallion: `load_file_to_table(path="Files/<folder>")` loads a whole folder into one table; lake views with
  `CONSTRAINT c CHECK (…) ON MISMATCH DROP`; `list_lake_views` shows lineage and rows dropped per constraint.
- Fraud detection: holds a few hundred thousand rows in pandas, so run it with `run_notebook` (3.5 GB), not interactively.

## Livy API (Spark batches and sessions, REST)

Base `https://<domain>/api/livy/w/<workspace>` (or `…/w/<workspace>/lakehouses/<lakehouse>`), header
`Authorization: Bearer <token>`, Apache Livy's JSON. Viewers read batches; contributors submit, cancel and use sessions.

| Call | What |
|---|---|
| `POST /batches` `{"file", "lakehouse", "args", "conf", "driverMemory", "name"}` | run a workspace .py file with Spark (as the Spark job definition "Livy: <file>", the workspace identity; in Monitor) |
| `GET /batches`, `/batches/<id>`, `/batches/<id>/state`, `/batches/<id>/log?from=&size=` | list (`from`, `total`, `sessions`), one, state (starting, running, success, dead, killed), its output |
| `DELETE /batches/<id>` | cancel it |
| `POST /sessions` `{"kind": "pyspark" \| "python" \| "sql", "lakehouse", "conf"}` | a kernel in your own notebook server, as you; idle when `spark` / `lh` are up |
| `POST /sessions/<id>/statements` `{"code", "kind"}`, `GET …/statements[/<n>]`, `POST …/statements/<n>/cancel` | run code in order; output `{"status", "data": {"text/plain", "application/json" (sql)}}` or `ename` / `evalue` / `traceback` |
| `GET /sessions[/<id>[/state\|/log]]`, `DELETE /sessions/<id>` | your sessions; stop one |

Python only (no Scala/R, no jars); 2 sessions a person; an idle session ends with its kernel (30 minutes).

## Tool catalog

Every tool below is also `POST /api/rest/<tool>` (same token, the arguments as a JSON object). Each tool's full
description is in the MCP server's tool list (and `/api/rest/openapi.json`).

- `whoami` — The signed-in person, the Studio URL and the item types a workspace can hold.
- `list_people(search="")` — the platform's people (name, e-mail address; `invited` for who hasn't signed in yet): look someone up by name, then pass the address to tools that name a person (owner, steward, `add_member`, `set_domain_person`, recipients). Everybody signed in may see them (one company's platform); service, test, disabled and deleted accounts (and addresses at `.invalid`, `.test`, `.example`, `.localhost`) are left out.
- `list_workspaces` — Workspaces you can see, with your access (writable = admin/member/contributor).
- `get_workspace` — Everything in a workspace: lakehouses, notebooks, pipelines (with ids; copy jobs and Spark job definitions are pipelines too), queries, reports, semantic models, eventstreams, eventhouse, alerts, connections, mirrors, environment, ML experiments/models; plus whether the workspace identity (pipelines) and real-time are enabled.
- `find` — Anything you can open, like Studio's Find (Ctrl+K): workspaces, every kind of item, tables, pages; by name, and a question also brings what's close in meaning (`by_meaning`). With its Studio link.
- `search_catalog` — Tables and views across every lakehouse you can see (Fabric OneLake catalog); optional filter: every word must be in its workspace, lakehouse, schema.table, description or owner; a question also brings the tables closest in meaning (by names, columns, descriptions), marked `by_meaning` with their similarity. Each with its description, owner, steward, rows, bytes and last change.
- `monitor_runs` — Recent pipeline runs across your workspaces (Fabric Monitor hub).
- `create_workspace` — Create a workspace (you become its admin); enables its pipelines identity and real-time.
- `rename_workspace` — Rename a workspace (admins); the old name stays an alias in tools and notebook code.
- `rename_item` — Rename a notebook, query, pipeline, alert, mirror, report or connection; pipelines that use it follow.
- `create_folder` / `rename_folder` / `delete_folder` / `move_item` — workspace folders ("Sales / Raw"): only organize items, no permissions; deleting one moves its items up a level.
- `mark_item` — endorse (promoted, certified) and tag an item or a table (`table:<lakehouse>.<schema>.<table>`).
- `list_recycle_bin` / `restore_from_recycle_bin` / `restore_dropped_table` — what was deleted in the last 7 days, put back (dropped tables with their data and history).
- `list_deleted_workspaces` / `restore_workspace` — deleted workspaces you were an admin of (7 days), put back with everything in them.
- `audit_log` — who did what in Studio, its API and MCP (90 days); workspace admins their workspace, platform admins everything.
- `query_insights` — SQL queries on the lakehouses (90 days): heaviest, frequent, slow, failed, recent, people.
- `enable_workspace_identity` — Enable pipelines (the workspace identity that runs them) and real-time for an older workspace.
- `delete_workspace` — Delete a workspace with everything in it: it waits in the recycle bin for 7 days (its admins: list_deleted_workspaces, restore_workspace). confirm_name must equal the workspace name.
- `copy_workspace` — Export a workspace and import it into another (created if `target` doesn't exist): lakehouses (empty), notebooks and files, pipelines, queries, eventstreams, connection definitions (passwords are not copied). Lakehouse names are global, so give a suffix (e.g. "_test") or renames "old=new, old2=new2". Data is not copied: rerun the pipelines.
- `list_members` — Members of a workspace (name, email, role); for those who manage its people, also the open invitations.
- `add_member` — Give a person a role in a workspace. member: their id (oidc~...), name or email. Roles: admin, member, contributor, viewer.
- `set_member_role` — Change a member's role (replaces their other role grants).
- `remove_member` — Remove a person from a workspace.
- `revoke_invitation` — Take back an unused invitation into a workspace (a mistyped address): the invitation and its never-set-up account go.
- `create_lakehouse` — Create a lakehouse (Iceberg warehouse + SQL endpoint + Files area). Names are global and lowercase (letters, digits, _); tables are then <name>.<schema>.<table>.
- `delete_lakehouse` — Delete a lakehouse with all its tables. confirm_name must equal the lakehouse name.
- `list_tables` — Schemas of a lakehouse with their tables and views.
- `describe_table` — Columns (name, type) of a table or view, and its first rows.
- `run_sql` — Run Trino SQL on the lakehouses (SQL endpoint), as you. `lakehouse` sets the default catalog (then schema.table works; otherwise use lakehouse.schema.table). Iceberg supports SELECT, CREATE TABLE [AS], INSERT, UPDATE, DELETE, MERGE, CREATE [OR REPLACE] VIEW, time travel (FOR TIMESTAMP AS OF / FOR VERSION AS OF) and cross-lakehouse joins. Trino lowercases unquoted identifiers. One statement per call. User SQL functions are inline, per query: `WITH FUNCTION net(p double) RETURNS double RETURN p * 0.79 SELECT net(price) FROM …` (not in views or lake views; reuse them through a saved query).
- `create_table` — Create an empty Iceberg table. columns: "id bigint, name varchar, price decimal(10,2), created timestamp(6)". (CREATE TABLE ... AS SELECT via run_sql works too.)
- `drop_table` — Drop a table (and its data) or a view/shortcut.
- `best_practice_score(workspace="", domain="")` — 0-100 per workspace (or each of a domain's), with each check's findings (readiness, copies, certification, forwarding, landing quality, contracts, lakehouse/schema/item names). Answers of making/sharing tools carry `best_practice` warnings: relay them.
- `best_practices(section="")` — the platform's best practices per component (docs/best-practices.md): no section = the list of sections; a section by part of its heading ("sharing", "lakehouses").
- `create_shortcut` — Shortcut (no copy) to a table in another lakehouse: source "<lakehouse>.<schema>.<table>". Readers still need access to the source.
- `share_table` / `unshare_table` / `list_shared_tables` — share a table read-only with another workspace (admin); there, `create_shortcut` to it, or `shortcut_into="<a lakehouse there>"` makes it at once. Its row/column rules hold.
- `share_tables(workspace, lakehouse, with_workspace, tables=["<schema>.<table>", …] or schema="<schema>", shortcut_into="<lakehouse there>")` — many tables in one call, each with its shortcut (same schema and name); failures are listed, the rest goes on.
- Share policy: sharing with a workspace in **another domain** (the table's own domain, else its workspace's) needs `reason="why they need it"` and ends after `until="YYYY-MM-DD"` (default 90 days, at most a year) — on `share_table` and `share_tables`; without a reason it's refused. Same domain, or both workspaces without a domain: optional. `renew_share(workspace, lakehouse, schema, table, with_workspace, until=…, reason=…)` (sharing workspace's admins; audited). `list_shared_tables` shows `policy` (across / within / before = from before the policy / exempt = subscription or hand-over), `reason`, `until`, `ending_soon`, `make_a_product` (shared with 3+ workspaces or across domains: better a data product, `save_product_draft`) and `ended` (last 30 days). Ended shares lose access the day after `until`. For lasting cross-domain use, prefer a data product + `subscribe_product`.
- `grant_pipeline_trigger` / `revoke_pipeline_trigger` / `list_pipeline_triggers` — cross-workspace triggers: an admin of the pipeline's workspace lets another workspace start it. There, a Run pipeline step `{"kind": "pipeline", "target": "<workspace>/<pipeline>", "mode": "" | "wait"}`, an alert's or streaming alert's action `{"kind": "pipeline", "pipeline": "<workspace>/<pipeline>"}` (names or ids) start it: a run of its own in its workspace, as that workspace's identity, with the parameters given (names it has); only run_id and status come back. Checked on save and at every start: a revoked grant fails the step or action.
- `enable_model_endpoint` / `disable_model_endpoint` / `list_model_endpoints` / `predict_with_model` — a registered model's real-time endpoint (contributors turn it on; viewers and up predict; loaded on demand, unloaded after 30 min); also `POST /api/v1/models/<workspace id>/<model>/predict`.
- `add_stream_source` / `list_stream_sources` — an outside stream into an eventstream: a connection of kind kafka, mqtt, amqp (RabbitMQ), kinesis or pubsub (create_connection; http=true for plain, no TLS) and the topic / MQTT topic filter / queue / stream / subscription; a pipeline every minute, at least once.
- `query_connection` — one statement on a workspace database connection with its stored login (the password stays in Studio); notebooks: `poldrix.connection("crm")`. Contributors; audited.
- `call_connection_api(workspace, connection, method, path, params, json_body, headers, auth)` — one HTTP request to a REST API or secret connection with its stored credentials (Studio adds them, sends only to the connection's own address and base path, follows no redirect, masks them in the answer): status, headers, text. E.g. a JSON-RPC service saved as REST with Basic sign-in: `method="POST", path="/", json_body={"jsonrpc": "2.0", "id": 1, "method": "status", "params": []}`. Notebooks: `poldrix.connection(name).get/post/request`. Contributors; audited.
- `create_sql_database` / `list_sql_databases` / `query_sql_database` / `sql_database_login` / `mirror_sql_database` / `delete_sql_database` — a workspace's Postgres databases (Fabric SQL database): Postgres SQL as you; your own login (`postgresql://…@sqldb:5432/…`) works from notebooks (`psycopg`) and pipelines; mirror one into a lakehouse (CDC every 5 minutes).
- `list_data_roles` / `save_data_role` / `delete_data_role` — data access roles (Fabric OneLake security): a workspace's *readers* (role "reader": items, no data) read only the schemas, tables and Files folders a lakehouse's roles give them (admin).
- `list_files` — A folder in the lakehouse's Files area (path relative to Files/).
- `read_file` — Read a file from Files/ (text, or base64 for binary), up to max_bytes.
- `write_file` — Write a file into Files/ (text, or base64 for binary; up to ~20 MB through MCP; use upload_file_from_url or a pipeline Copy step for big files).
- `upload_file_from_url` — Download a public URL into Files/ (Fabric: upload). path: target file path under Files/ (default: the URL's file name at the root). Up to 300 MB; for whole folders of files or scheduled loads use a pipeline Copy step. A download not done within `wait_seconds` (default 30, max 50) goes on in the background: the answer has `job` instead of `written`/`size`; `get_job(job, wait_seconds=50)` until `success` (the file appears only when complete). A broken-off download is tried again from where it stopped (HTTP Range).
- `get_job(job, wait_seconds=0)` — a Studio background job (a download, `maintain_tables`, Load to table, a lake view refresh; `monitor_runs` lists them as kind `job`): running / success / failed / interrupted (Studio restarted: start it again) and its message (progress while running).
- `make_folder` — Create a folder in Files/.
- `delete_file` — Delete a file or folder (recursively) in Files/.
- `query_files` — SQL (DuckDB) over the files in Files/, no table needed: `FROM 'Files/x/*.csv'`, `read_csv('Files/…', delim=';')`, `read_parquet`, `read_json`, `read_xlsx`, `OPENROWSET(BULK 'Files/…', FORMAT='CSV')`; `save_schema` + `save_table` write the result to a table. Files of one lakehouse; tables aren't part of it.
- `save_quality_checks` / `preview_quality_check` / `run_quality_checks` / `list_quality` / `quality_failing_rows` — a table's data quality checks, each with a % correct against a target; every kind with an example: Data quality above. `suggest_quality_checks` (AI drafts, measured, not saved), `explain_quality_failure`, `quality_scores` (workspace, domain, product), `list_quality_templates` / `save_quality_template` / `apply_quality_template` / `remove_quality_template`, `list_quality_incidents` / `act_on_quality_incident`, `export_quality_contract` / `import_quality_contract` (ODCS v3). Pipeline step `{"kind": "quality", "lakehouse", "target", "mode": "" | "warn" | "quarantine"}`.
- `chart_alert_sql` — an alert's condition from a report's chart (then `create_alert`).
- `save_scorecard` / `get_scorecard` / `scorecard_check_in` / `delete_scorecard` — goals with target, owner and due date on a semantic model's measures (or filled in by hand), measured daily as the workspace; viewers get their own values, measured as them (their row and column rules apply; `measured_as` says which). `get_scorecard` also says since which day a value is the same (`changed`, `stands_still`) and whether data came in after the goals were measured (`newer_data`).
- `save_streaming_alert` / `get_streaming_alerts` / `delete_streaming_alert` — rules on an eventstream's events, per key, within seconds (change, event, stays, window, absent); webhook, email, pipeline, notebook. `try_only` runs it on the last 1,000 events.
- `save_table_security` / `get_table_security` — row filters and column masks for a workspace's viewers (SQL, reports, models, agents, apps; Spark doesn't give them the table); workspace admins. A filter can name the viewer: `sales_rep = {{ username }}`, `owner_email = {{ email }}`. Masks: `null`, `redact` (`***`), `last4` (phones, cards), `email` (`k***@domain.com`), `ipnet` (`10.1.2.x`), `year` (dates); pick the one that fits the data, e.g. `email` for addresses so the company's domain stays visible. Who a rule is for, and `except` of a mask, take member ids or groups, `"group:Sales managers"` (by name or id); prefer groups to people one by one, since a group follows when people join or leave it. `get_table_security` lists the viewers and the groups (with their people, and which of them view this workspace); a group only picks among the workspace's viewers, it gives nobody access.
- `list_groups` / `create_group(name, domain="")` / `set_group_domain(group, domain)` / `rename_group(group, new_name)` / `delete_group(group)` / `add_group_member(group, person, note="")` / `remove_group_member(group, person, note="")` / `answer_group_request(request, approve, reason="")` — groups of people by what they do (Sales managers, Finance) for row rules and masks, audited. A group belongs to a domain (its owners make it; members change by proposal: anyone in the domain's workspaces proposes, an owner or steward, never the proposer, approves) or is platform-wide (platform admins). Group membership is a person's decision: propose only what you were asked to; never answer a request on your own initiative. Kept in Keycloak (under `/poldrix-groups`); `person` is a guest's or creator's email. A change of members holds from the next query in every table whose rules name the group; `list_groups` says where each is used, and a group a rule names can't be deleted.
- `directory_status` / `search_directory_groups(name)` / `bring_in_group(dir_group, name="", domain="")` / `set_group_role(workspace, group, role="")` / `set_domain_group(domain, group, role="steward", on=True)` — where people and groups come from (`source`: builtin = Poldrix's own accounts and invitations; scim = the company's directory pushing by SCIM; sim = the test directory, test sites only). With a directory, people join, leave and change roles there, never in Poldrix: accounts come from it (within a minute of the push), leavers are disabled (nothing they own is deleted; a hand-over to-do), creators and platform admins follow its roles (`Poldrix.Creator`, `Poldrix.Admin`). A group brought in follows a directory group's members (change them in the directory, never with add_group_member); `set_group_role` gives everybody in a group a workspace role ("" takes it away), and `set_domain_group` makes a group's people a domain's owners (platform admins decide) or stewards, as people join and leave. There are no invitations: add_member takes people who have an account; for people who haven't, give one of their groups a role. Who gets a role is a person's decision: do it when asked.
- `scim_token(retire=0)` / `done_directory_todo(key)` / `link_directory_accounts(apply=False, check="")` — platform admins. `scim_token` makes the bearer token for a directory that pushes (shown once; the previous one stays valid while the directory switches over); `retire` stops one now. `done_directory_todo` marks a to-do of `directory_status` done (a leaver's things handed over, a domain with an owner again). `link_directory_accounts` links a running platform's accounts to its newly connected directory by username, never by e-mail: first without `apply` (the plan, with what the directory would then change and a `check` value), show it to the person, and apply only when they say so, with that `check`. Each row has the account's and the directory's username and address (`email_differs` flags a different one: point those out); `conflict` lists ids another account has and lookalike usernames, never linked. Platform admins and local accounts always stay local here (they're linked on the server, `./poldrix link-directory`).
- `get_table_governance` / `document_table` / `certify_table` — a table's governance information, kept in Studio (Governance page; a table's About tab, its columns on the Columns tab): description, contact, owner, steward, column descriptions, glossary terms and formats (`document_table(formats={"total_open": "$,.0f", "share": ".1%"})`: how a number column is shown in Excel; "$,.0f", "$,.2f", ",.0f", ",.2f", ".1%", ".0%" of a fraction, "" as it is) and display names (`display_names={"total_open": "Total open"}`: Excel's headers where people choose friendly names; each its own, never another column's name; the column's own name stays for SQL) (a column links a term of its table's domain, a shared one, or another domain's approved term: `document_table(terms={col: "<domain>/<term>"})` when several domains have the name), endorsement with certification's reason and end date. Descriptions are also written into the table (COMMENT ON). Domain owners and stewards use them for their domain's tables without being members (never the data). Read a table's description and terms before writing about what it means.
- `draft_table_docs(table)` — the AI model drafts what's not described (description, columns' descriptions and glossary terms; from names, types, a few sample values read as you, never private columns). The drafts wait, marked AI. `list_table_doc_drafts(table | workspace)` lists them (`you_decide`); `decide_table_docs(table, accept=[ids], reject=[ids], edits={id: text}, terms={id: term})` is the owner's or steward's decision; accepted drafts become the documentation and the table's comments.
- `search_products(query, domain, include_drafts=False)` / `get_product(product)` — data products (Data Products): named sets of tables of one lakehouse that a domain publishes with a warranty (freshness, quality checks, support, response; measured every 10 minutes, see `measure_product`) and acceptable-use terms with tags (internal, no-export, no-external-ai, no-resharing; recorded, not enforced). Each version (major.minor.patch) is a set of views `<lakehouse>.product_<slug>.<table>__v<major>_<minor>` with exactly its columns, running as the producing workspace (SECURITY DEFINER, owned by its identity: subscribers are granted the views only, never the tables underneath; the tables' rules are restated on the views and hold per reader, the product's own rules too, the stricter wins; `access_problems` lists views that couldn't be switched or were closed, with what to change); patches change no view. Publishing is refused when a rule underneath can't be restated (a masked column used in an expression/WHERE/JOIN/GROUP BY/DISTINCT, a row rule on a column the view doesn't show as it is, or on rows it aggregates, windows, limits, unions or reads in a sub-query): say what the refusal says to change (a pipeline-built table, or the rule), and that it needs the workspace identity. An upstream product's rule written through its model's relationships can't be restated either (the refusal names it). The private data policy judges a subscription by the private columns the view shows unmasked (block refuses, warn audits), not the tables underneath.
- `save_product_draft(product | workspace+lakehouse+name, description, tables=["schema.table"], columns={"schema.table": [...]}, fresh_mode, fresh_at, weekdays, fresh_hours, checks, support, response, model, terms, tags, changes)` / `submit_product(product)` / `review_product(product, publish, reason)` / `delete_product_draft(product)` — anyone who may write in the workspace drafts (its tables, table shortcuts and views: a SECURITY INVOKER view of the lakehouse may read the views of products the workspace subscribes to, which makes those its upstream, `get_product`'s `built_on`, e.g. Customer 360 over Sales and Finance; never its own product's views, nor a view with rules of its own: put them on its tables); the domain's owners and stewards publish or send back (not whoever sent it); a domain owner may publish their own draft at once (marked "published without review"). Publishing works out the version: something gone or retyped is a major, something added a minor, otherwise a patch. A major must say what became of each gone table and column (`changes`: `{"columns": {"customers": {"phone": {"to": "phone_number"}, "delivery_address": {"expr": "concat_ws(', ', address_line_1, city)"}, "fax": {"gone": "use email"}}}, "tables": {old: {"to": new}}}`; `get_product`'s `draft.what_changed` lists what's missing with likely names): subscribers' items are repointed from it.
- `subscribe_product(product, workspace, lakehouse, accept_terms, version="", note="")` / `list_product_subscriptions(product="", workspace="")` / `answer_product_request(product, workspace, approve, reason)` / `end_product_subscription(product, workspace, reason="")` / `accept_product_terms(product, workspace)` / `set_product_public(product, public)` — the subscriber is a workspace (one where you may write): accepting the terms (show the person what they say first; never accept on their behalf without asking) asks the owner, or subscribes at once when the product is public. Active: the workspace is granted the version's views (they run as the producing workspace; nothing underneath is shared) and its lakehouse gets `product_<slug>.<table>__v<major>_<minor>` views reading them. A product holding a table shortcut can't be subscribed to yet. A product built on others (`built_on`): accepting its terms accepts theirs too (show them: `get_product` on each); approving it asks for the workspace's subscriptions to the upstream products (or reuses those it has; their owners approve) and it stays "waiting" until they're active; ending an upstream one warns that the downstream one's views stop working. Left-out columns are locked (only the views are granted; the tables' masks and row rules hold per reader through them). Owners and the domain's owners answer requests and can end subscriptions (with a reason, mailed). When a product's terms change (`terms_changed` in `list_product_subscriptions`), someone who may write in the subscribing workspace accepts the new ones with `accept_product_terms` (show them first).
- `measure_product(product)` / `watch_product(product, workspace, on=True)` / `set_product_owner(product, person)` — the warranty measured (every 10 minutes anyway): freshness by `fresh_mode` "deadline" (`fresh_at`, `weekdays`) or "age" (`fresh_hours`), the quality checks it promises (ids from `get_product`'s `checks_available`), and every version's columns; `get_product`'s `warranty_status` says kept or degraded and why. Watching mails you when it breaks and recovers; its owner (the domain's owners when the owner left the workspace) gets those mails anyway. Before relying on a product's data, look at its `warranty_status`.
- `deprecate_product_version(product, version, retire_on, notice, ends_product=False)` / `extend_product_version(product, version, retire_on, reason)` / `product_scorecard(product="", domain="")` — a version's life: deprecated (no new subscribers; its subscribers mailed at once, two weeks and two days before), retired on its date (subscriptions move to the newest of the same major, with their queries, notebooks, pipelines and agents repointed; or end), moved by hand any time.
- `certify_product(product, state="certified", reason, until)` — the domain's owners and stewards certify a product (a year by default; its owner may only "promoted"); uncertified products and relied-on tables show an Uncertified badge; only a certified product can be made public (`set_product_public`). Certifying is a person's decision.
- Subscriptions follow their major: a new minor (only additions) moves them by itself within 10 minutes (items repointed, admins mailed); moving to a new major is the workspace's step. `plan_product_move(product, workspace, version)` / `move_product_subscription(product, workspace, version, repoint=True, plan_id="", leave_broken=False)` / `undo_product_move(product, workspace, migration=0)` — moving a subscriber: the plan lists every item in the workspace naming the old views (saved queries, notebooks, pipelines, lake views, semantic models, agents, apps, reports, table shortcuts, the lakehouse's own views) with its diff and state (moves / needs you / check); the move makes the new views, rewrites the items (renamed columns keep their old output names, `SELECT *` through a subquery; formatting kept), then drops the old views; any failure puts everything back. Show the person the plan (and the "needs you" items) before moving; pass its `plan_id`. Undo while the old version isn't retired.
- `purge_product(product, reason, confirm_name)` — platform admins only: remove a product altogether (subscriptions end with a mail, views and records go, the name is free). Only when the person asks for it (a demo reset, a mistake); otherwise deprecate its versions. A product may offer a semantic model (`save_product_draft` `model`): each version keeps a copy over its views, subscribers get it read-only as `<product>_v<major>_<minor>`. The scorecard: warranty kept, subscribers per version, queries, what's built on it, unused, and a domain's coverage.
- `get_table_contract(table)` / `save_table_contract(table, columns=None, note)` / `remove_table_contract(table)` — a data contract: the columns and types the owner promises (a snapshot of the chosen columns); kept or broken (how), `read_by` (tables built from it, lineage) and the schema history (added, removed, retyped). Breaking statements are refused by `run_sql` and the SQL editor unless they contain the line `-- break contract`; changes made anyway are mailed to the owner and the readers' owners.
- `private_data_policy(domain='')` / `set_private_data_policy(level, domain='')` — off, warn or block: what may happen with private columns that aren't masked when data leaves a workspace (sharing a table with another workspace; a result that names them or selects * leaving the platform: downloaded, exported from Superset, or returned by `run_sql` / `run_saved_query`, which then refuse or add a `warning`). The platform's (platform admins) or a domain's (its owners); a table follows the stricter. Blocked? Mask the column (`save_table_security`) or leave it out of the query.
- `request_certification` / `answer_certification_request` — ask for a table to be certified (its owner or steward, or a contributor); workspace admins and the domain's owners and stewards certify or decline with a reason.
- `set_table_domain` — put one table in another domain than its workspace's ("" = back to the workspace's); workspace admins.
- `save_domain` / `delete_domain` / `set_domain_person` / `set_workspace_domain` — make or change a domain (platform admins), name its owners (platform admins) and stewards (its owners), put a workspace in one.
- `list_brands` / `save_brand` / `delete_brand` / `set_domain_brand` / `apply_brand` — brands: one look (colours, font, chart palette, SVG logo and icon, rules for reports and numbers) for a company's apps and reports. Platform admins make them, a domain's owners give their domain one; a workspace carries its domain's. `apply_brand(workspace)` brings its existing reports in line now.
- `delete_glossary_term` — delete a term (columns lose the link). `save_glossary_term(new_name=…)` renames one.
- `mark_private_column` — say a column flagged as private data isn't (or is after all).
- `list_domains` / `governance_todo` — domains (groups of workspaces with owners and stewards) and how documented their tables are; what needs you (no description or owner, owner left, certification running out, unmasked private data, failing checks, tables copied from another domain's data with their `copied_from` sources, and `broken_subscriptions`: product subscriptions whose views fail because the workspace no longer subscribes to a product they're built on).
- `demand_map(lakehouse='', workspace='', domain='')` — what other workspaces need from a lakehouse's tables (one of the three: a workspace = its lakehouses, a domain = its workspaces'): per table its consumers (workspaces; people, queries and runs in 90 days of query history; their items by kind), the columns each uses and `columns_unused`, the joins they make (keys, which workspaces), measures rebuilt in two or more workspaces, and `candidates`: tables the same consumers join together, with relationships, repeated measures and consumers, to draft as a product (`save_product_draft` in the tables' workspace). Workspace admins, the domain's owners and stewards, platform admins; names and counts only. Read `limits`: SQL built at run time and Spark reading files aren't parsed.
- `dismiss_copy_flag(table, source, reason)` — a table written (pipeline, notebook, dataflow, copy, SQL) from another domain's data (a shared table, a shortcut to one, a product's views) is flagged: that data's rules and freshness don't follow a copy. Prefer a view (a table shortcut, or the product's views) over a copy across domains; dismiss only with the person's reason (e.g. an aggregate above every rule's grain). The table's workspace admins, owner or steward, or domain people.
- `search_glossary` / `save_glossary_term` — the business's terms (definition, synonyms, a domain's or shared) and the columns that hold them.
- `list_alerts`, `list_all_eventstreams`, `storage_report` — overviews across workspaces (alerts of every kind; the real-time hub) and of a workspace's storage.
- `private_data` — columns that look like private data (look at one table now, or what was found in a lakehouse).
- `score_table` — a notebook that scores a table with a registered model. `derive_eventstream` — an eventhouse view as a new eventstream. `set_eventhouse_retention` — how long an eventhouse table keeps rows.
- `branch_out` (a new workspace from a commit of another one's history), `find_anomalies` (moments of a table far from normal, with the SQL for a query or an alert), `report_usage` (how often reports are opened). Pipeline steps `delete` and `eventhouse`: see create_pipeline.
- `workspace_history`, `history_commit`, `restore_from_history`, `save_version` — every change to a workspace's items is kept by itself (git): look back, restore, name a version. `git_status` / `git_commit` / `git_update` — an external repository on any git server.
- `load_file_to_table` — Fabric "Load to table": a CSV / Parquet / JSON / Excel (.xlsx, first sheet, first row = column names; a column of mixed kinds becomes text) file in Files/ into an Iceberg table (created if needed; mode overwrite or append). CSV columns with leading zeros (01234) stay text (`leading_zeros` "text", the default: codes); "number" reads zero-padded numbers as numbers, as Fabric does (a table that exists keeps its types: one loaded as text has to be dropped first). A folder that keeps loading (Studio: Load to table → Keep loading; or a pipeline Copy step from `Files/<folder>/` with watermark "new" and a file trigger) takes new .xlsx files too. For files over ~100 MB use a pipeline Copy step.
- `ai_transform_files(lakehouse, folder, table, function, options, keep_going=True)` — Fabric AI shortcut transformations: an AI function (summarize, classify with `labels`, sentiment, extract with `fields`, translate with `to`, fix_grammar, generate with `prompt`) on the files of a Files folder (also a shortcut's) into `<schema>.<table>` (file, row, the answer column(s), ai_error, processed_at). Each whole .txt/.md/.eml/.log/.html/.xml/.json file is one text, or with `"column"` every row of CSV/JSON lines/Parquet/Excel (`"keep"`: columns carried along as src_<name>). keep_going: a pipeline (step `{"kind": "ai", …}`) as the workspace identity, started by new files, each file once (a changed one replaces its rows), ≤ 1,000 texts a run; false: ~100 texts now, as you. Caps: 8,000 characters a text, 300 rows / 5 MB a file, 5,000 texts a day a person. A blocking private data policy replaces e-mail addresses, phone numbers, IBANs, cards and IPs before a text goes to the model (names in running text aren't recognised).
- `list_lake_views` — a lakehouse's materialized lake views: definition, constraints, lineage, last refresh and rows dropped per constraint. Refreshes are optimal: "unchanged" (sources didn't change: nothing done), "incremental" (a projection/filter of one table that only had appends: just the new rows), else "full" with the reason in the view's message; `REFRESH MATERIALIZED LAKE VIEW x FULL` forces full. Keep views that should refresh cheaply as plain filters of one table; aggregate in a view on top.
- `set_lake_view_refresh` — refresh a lakehouse's materialized lake views when what they read changes (checked every 2 minutes, downstream views too, as the workspace identity), or stop that; schedules stay.
- `set_workspace_monitoring` — Fabric workspace monitoring: the workspace's activity, queries and runs appended every 15 minutes as `<lakehouse>.monitoring.activity` / `.queries` / `.runs` (30 days; names, no SQL text or e-mails); workspace admins.
- `create_files_shortcut` — a Files folder that shows another lakehouse's folder (each reader's own access) or an S3 bucket through an S3 connection; private addresses need a gateway entry.
- `list_shortcuts` / `remove_shortcut` — a lakehouse's table and Files shortcuts (`check=True`: whether each still works for you: ok, stale, unshared, unreadable, gone, missing); removing one never touches the source. Studio shows a workspace's shortcuts as one **Shortcuts** item (its page groups them by source, with status, Heal and Remove); `get_workspace` lists that one item, not each shortcut.
- `maintain_tables` / `lakehouse_maintenance` — maintain tables now (compact, expire snapshots, clean, analyze), in the background; a lakehouse's retention (1-30 days) and last results.
- `table_history` / `restore_table` — a table's earlier states; put one back for everyone (refused if someone wrote since), or `copy_to` a new table.
- `list_workspace_files` — Notebooks (.ipynb), scripts (.py), requirements.txt and other files stored in the workspace (shared by every member; JupyterLab shows them under shared/<workspace>/).
- `read_notebook` — A notebook's cells (index, type, source, and saved outputs/errors if any).
- `list_notebook_comments(workspace, notebook, resolved=False)` / `comment_on_notebook(workspace, notebook, text, cell=<index>, reply_to=0)` / `resolve_notebook_comment(workspace, notebook, comment, reopen=False)` — Fabric notebook comments: threads on a cell (index as read_notebook gives it), replies, resolve; `@username` mails that member. Members and viewers comment.
- `coedit_notebook(workspace, notebook)` — Fabric co-authoring: starts the workspace's shared notebook server and returns the notebook's address there (give it to the person; "ready": false on a cold start: open it a minute later). Members see each other's edits, cursors and outputs live; contributors edit and run as the workspace identity, viewers watch; readers can't. People's own notebooks stay in their own servers.
- Query Studio (Fabric's SQL editor + visual query editor; docs/query-studio.md): `build_query(workspace, steps, upto=-1)` checks a query made of steps `{"source": {"kind": "table", "lakehouse", "table": "schema.table"} | {"kind": "sql", "lakehouse", "sql"}, "steps": [...]}` (the dataflow step kinds, plus `{"op": "sql", "sql": "SELECT … FROM input …"}`, filter conditions `{"expression": …}`, group measures `{"fn": "expression", "expression": "sum(a)/count(*)", "as"}` or `{"fn": "measure", "model", "measure", "as"}` from a semantic model, joins with `"dedupe": true`, `"off": true` on any step) and returns each step in words, the columns after each, the first failing step, the SQL, the rows after step `upto`, and `counts` (rows after each step; per join `unmatched` and `doubled`: a key repeated in the other table doubles rows: set `"dedupe": true`). Check `counts.joins` before trusting a total. `save_query(steps=…)` keeps it as a visual query (opens as blocks; its SQL is made from the steps). `sql_to_steps` turns a SELECT into steps (the rest stays SQL). `profile_query(lakehouse, sql)`: per column empty/distinct/min/max/most frequent/histogram (a sample past 1M rows). `explain_query(lakehouse, sql)`: the plan and what it reads (filters pushed to each table, files, bytes). `promote_query(kind=view|mlv|table|dataflow|pipeline|notebook, sql|steps|query, name, table, …)`. `schedule_query(workspace, query, schedule="0 6 * * *", mode="run"|"table", table, write="overwrite"|"append")`: the pipeline "Query: <name>" runs it as the workspace identity ("" removes it).
- Dataflows (Fabric Dataflow Gen2): `list_dataflows(workspace)`; `save_dataflow(workspace, name, spec, schedule)` shapes data without code from a lakehouse table, a file in Files or a database/REST connection into a table. Steps: filter, select/remove/rename columns, type, add (an expression), fill, replace, sort, top, distinct, group, pivot (`column`, `values`, `fn`, `value`), unpivot (`columns`, or `keep` for "all the others"), split (`column`, `delimiter`, `into` columns with `n` / rows), join/append (a lakehouse table, or `{"source": "file", "path"}` / `{"source": "connection", "connection", "sql"}`: staged by each run, previewed after the first). Each step is checked against the columns it gets; `preview_dataflow(spec, upto)` shows the rows after any step before saving; `run_dataflow` runs it (its pipeline: schedules, Monitor; a pipeline runs it with a Dataflow step {"kind": "dataflow", "target": "<dataflow name>"}); `suggest_dataflow_steps(spec, ask)` turns a sentence into checked steps to show the person. Prefer a dataflow over SQL when the person wants to see and change the shaping step by step.
- `write_notebook` — Create or replace a workspace notebook. cells: [{"type": "code"|"markdown"|"sql", "source": "..."}] ("sql" = a %%sql Spark SQL cell). `lakehouse` = the default lakehouse; `other_lakehouses`, `kernel`, `attach_lakehouse`: see the helper section above.
- `edit_notebook_cell` — Change one cell: replace cell `index`'s source (and optionally type), insert a new cell at `index` (insert=true), or delete it (delete=true).
- `read_workspace_file` — A text file stored in the workspace (scripts, requirements.txt, SQL).
- `write_workspace_file` — Create or replace a workspace file, e.g. a Python script for a pipeline script step (runs as the workspace identity with POLDRIX_* env and the Poldrix helper importable).
- `delete_workspace_file` — Delete a notebook or other workspace file.
- `list_notebook_versions` / `restore_notebook_version` — a notebook's earlier saves (newest 50 and named ones); restoring is a new save.
- `get_environment` — The workspace's Python environments: requirements.txt, and the named ones with their locked versions.
- `set_environment(workspace, requirements, name, newer_versions)` — Replace requirements.txt, or make / change a named environment: its first use locks exact versions, which stay until the requirements change (`newer_versions=true` resolves again). Pick it with `poldrix.environment(name="…")` in a notebook's first cell or `"environment"` on a notebook / script step.
- `delete_environment(workspace, name)` — Refused while a pipeline step uses it.
- `list_pipelines` — Pipelines of a workspace (including alerts and mirrors, which are one-step pipelines).
- `get_pipeline` — A pipeline (by id or name) with its steps and recent runs.
- `create_pipeline` — Create a pipeline. schedule: optional 5-field cron in the platform's time zone (`PIPELINES_TIMEZONE`; UTC unless the installation sets another), e.g. "0 6 * * *". Its description lists every step kind with its fields (copy from a URL, a database, a REST API or SFTP; notebook, sql, script, function, mirror, alert, web, lookup, if, foreach, until, switch, approval, quality, refresh (lake views), sql on a database connection (statements and a stored procedure with parameters, written there in one transaction), dataflow, semantic (publish a semantic model again where it was published), …).
- `update_pipeline` — Change a pipeline's steps, name and/or schedule ("" = on demand only). Run history is kept. `step_ops` changes some steps by name and leaves the rest: `[{"op": "replace"|"update"|"insert"|"move"|"delete", "step": "<name>", "with"/"fields": {...}, "before"/"after": "<name>"}]`, checked like a full save.
- `delete_pipeline` — Delete a pipeline (or alert / mirror) and its stored run outputs.
- `rerun_failed_run` — continue a failed or canceled run from where it broke, with the pipeline as it is now. When the failed step is a For each, only its failed items run again, with the values they had (`get_run` lists them as `failed_items`; the error names them too).
- Transient engine errors (RisingWave "table reader closed", "(temporary)", connection reset/closed, under recovery; Trino "Communications link", QUERY_QUEUE_FULL, worker unreachable; 502/503) are retried by the run itself, twice (3 s, 10 s), in eventhouse / sql / lookup / refresh steps — reads, FLUSH/REFRESH and DELETE always, INSERT/UPDATE/MERGE only with `"idempotent": true` on the step (make the statement safe to repeat first, e.g. `INSERT … WHERE NOT EXISTS`, or DELETE the slice first in the same step).
- `answer_approval` — answer a run's Approval step (`get_run` lists them): approve and the run goes on, or it stops there. Never by whoever started the run (for a scheduled or triggered run: the pipeline's last editor); a step may not name only the pipeline's last editor. A run unanswered for two minutes shows WAITING (paused: it holds no place in the queue); the answer continues it as a new run (`continued_run`), with the steps it was launched with (edits made while it waited don't apply to it).
- `run_pipeline` — Start a pipeline run now (as the workspace identity). Optionally wait up to wait_seconds (max 50) for it to finish; returns status, the log tail and, on failure, the failing cells.
- `get_run` — Status of a pipeline run: log tail, executed-notebook outputs, failing cells. wait_seconds (max 50) blocks until it finishes or the time is up.
- `get_run_notebook` — The executed copy of a notebook from a run: every cell with its outputs (text) and errors.
- `cancel_run` — Cancel a running pipeline run.
- `run_notebook` — Run a workspace notebook now, headless, as the workspace identity (via a pipeline named "Run: <notebook>", created on first use). Waits up to wait_seconds (max 50); on failure returns the failing cell and traceback. Poll get_run with the returned ids if not done.
- `schedule_notebook` — Run a notebook on a cron schedule (5 fields, in the platform's time zone: `PIPELINES_TIMEZONE`; UTC unless the installation sets another), e.g. "0 6 * * *".
- `save_query` — Save a SQL query as a workspace item (on a lakehouse's SQL endpoint, or the eventhouse). query_id updates an existing one.
- Procedures with control flow (lakehouse queries): `DECLARE @n = (SELECT count(*) FROM s.t);`, `IF @n = 0 THEN … ELSE … END IF;`, `WHILE @i < 10 DO … SET @i = @i + 1; END WHILE;` (or T-SQL `BEGIN … END`), `BREAK`, `CONTINUE`, `RETURN`. Studio runs them statement by statement as you; `@vars` become literal values. Not inside a pipeline's SQL step (refused): call such a procedure from the SQL editor, `run_saved_query`, or a notebook.
- `run_saved_query` — Run a saved query (by id or name).
- `copy_query(workspace, query, name='', to_workspace='', lakehouse='')` — a saved query copied with its SQL, parameters and lakehouse (into another workspace: name its lakehouse); the url is the link to share.
- `export_query_result(sql, lakehouse)` or `(workspace, query, values)` — a result as a CSV or Excel file (`format`), base64, up to 100,000 rows / 20 MB. It's a download: refused with downloads off or when the private data policy blocks, audited. Only when someone wants the file; to read rows, use `run_sql`.
- `excel_feed(lakehouse, schema)` or `(workspace, model[, measures, by])`: the address of an OData feed for Excel (Data › Get Data › From OData Feed) and Power BI Desktop, refreshed as the person who signs in (Basic: any user name, a personal access token as the password). One feed = one schema's tables, a model's views, or one question of a model (measures by fields, worked out by Poldrix; filter in Excel only on fields it's grouped by). Same rules as a download; audited. Its `workbook` is the address of an .xlsx with those tables as Power Query queries, filled when it opens (Excel for Windows; no rows in the file). Give it when someone wants Poldrix data in Excel to refresh, rather than a file.
- KQL queryset (several named eventhouse queries in one item): `save_query(workspace, name, eventhouse=True, tabs=[{"name": "Errors per minute", "sql": "SELECT …"}, …])` (1 to 20; kept as `-- tab: <name>` lines in its SQL); `run_saved_query(query, tab="Errors per minute" | 2)` runs one, without `tab` all (`tabs`: a result or an error each). In Studio each tab is edited and run on its own, Run all, results charted.
- `delete_query` — Delete a saved query.
- `list_reports` — Reports (native Studio reports and any legacy Superset dashboards) of a workspace, with their charts.
- `create_report` — Create a report in the workspace (native by default; Superset when `REPORTS_ENGINE=superset`); add charts with `add_chart`.
- `add_chart` — Add a chart on a lakehouse table/view to a report. Its query runs once first: a chart that can't run isn't added, and the error says why and what to change (a wrong column; a subquery in a filter or metric: chart a view such as `<table>_latest`; sorting a raw table: `query_mode` "raw" with `order_by_cols`); one that runs returns `check` (rows, sample; 0 rows is fine).
- `delete_chart` — Delete a chart from a report.
- `resize_chart` — A chart's width (columns of 12; charts start at 4) and height on a report; charts that no longer fit move to a row below.
- `move_chart(workspace, report, chart_id, row, position=0)` — a chart into another row (1 = the top row of charts; one more than there are: a new row at the bottom), before the chart at `position` (0 = at the end); what no longer fits moves to a row just below, empty rows go. With `resize_chart`: any layout.
- `set_report_refresh` — Auto-refresh a report every N seconds (0 = off), for real-time dashboards.
- `delete_report` — Delete a report with its charts.
- `report_embed_code(workspace, report)` — the iframe that shows a report in a page of a site the platform admins allow (`embed_sites`; admins: `set_embed_sites`). Viewers sign in with their own account (a pop-up when they aren't) and see what they may see; nothing is public. Works where the browser sends the platform's cookie into the frame: a site on the same domain, or one that allows third-party cookies; Chrome also asks before a public site frames a platform on a local network.
- `list_report_subscriptions` / `save_report_subscription` — email a report as a picture or PDF on a schedule to workspace members, opened as each recipient (what they may see, not what you see; each allows it once at `allow_at`, else gets nothing: the answer's `not_sent_to` says who). Viewers may subscribe themselves only (`to` = their own address), at most hourly (a cron at one minute of the hour), 5 per workspace; contributors subscribe anyone in it. "Superset needs your permission once…": the person opens that URL in a browser (one time), then save again.
- `share_item` / `unshare_item` — share a semantic model or a report read-only with another workspace you're in (workspace admins); its tables are read as each person there, so share them too (`share_table`).
- `list_semantic_models` / `suggest_semantic_model` / `save_semantic_model` / `query_semantic_model` / `publish_semantic_model` / `delete_semantic_model` — measures and relationships defined once: a checked start from the data, save (JSON or YAML), ask by fields with time calculations, publish as views, delete (recycle bin). Also `hierarchies` (drill paths of 2–6 levels, e.g. year → quarter → month; Ask drills down and up them) and display `folder`s for measures and fields; `save_semantic_model`'s description has the format.
- `export_semantic_model` / `import_semantic_model` / `confirm_semantic_measure` — a semantic model as Apache Ossie YAML (0.1.1 out; 0.1.x, 0.2.0.dev0, 0.3.0.dev0 in): export as you, with ai_context for agents (descriptions, certification, glossary terms as synonyms) and poldrix's own parts under custom_extensions (lossless); import maps datasets to tables (`lakehouse`, `sources`), rewrites SQL metrics, translates DAX by rules (SUM…DISTINCTCOUNT, SUMX, DIVIDE, CALCULATE with column filters, measure references, TOTALYTD / SAMEPERIODLASTYEAR / DATEADD a year → `@ytd` / `@py`) or the AI, runs each once; AI-made or failing ones are draft measures, unused until confirmed. Git and deployments keep models as `semantic_models/<name>.ossie.yaml`.
- `list_data_agents` / `save_data_agent` / `ask_data_agent` / `delete_data_agent` — data agents on chosen tables or a semantic model, with instructions and examples; answers run their queries as you. Agents and semantic models may name a table another workspace shares with theirs directly (`<its lakehouse>.<schema>.<table>`, see `list_shared_tables`): no shortcut needed.
- `list_functions` / `save_functions` / `run_function` / `delete_functions` — user data functions (Python with `fabric.functions`), called as you; `save_functions` returns `problems` when the code imports something not installed for functions. An app's button calls one with `poldrix_app.call_function("<item>", "<function>", {args})` once a workspace admin ran `allow_app_function(workspace, app, item, function, who)`. Write-back to a database: a workspace admin runs `let_functions_use_connection(workspace, connection)`; then `@udf.connection(argName="db", alias="<connection>")` gives the function `db.sql("INSERT … VALUES (?, ?)", [a, b])` / `db.execute(…)`, run with the connection's login for whoever calls (an app's button too).
- `function_packages` — what functions may import: the functions image's packages (pandas, numpy, python-dateutil, pydantic) and the ones approved for functions (a list apart from `app_packages`). `approve_function_package(name, version)` / `remove_function_package(name)` (platform admins): installed with pip (wheels only), tried in the functions sandbox, then importable. Functions still have no network.
- `app_guidelines` / `list_apps` / `test_app` / `save_app` / `delete_app` — Streamlit apps (Fabric Apps / Rayfin): read `app_guidelines(workspace)` first (the company's safety rules and look and feel, and the workspace's brand if it has one), write `app.py` with `poldrix_app.sql(...)`, try it with `test_app` (runs it headless as you: what it showed, what failed, with app.py's line), then `save_app` publishes it (a builder's unpublished draft in Studio is kept). See Apps step by step above.
- `allow_app_pipeline(workspace, app, pipeline, who="contributor"|"viewer")` / `disallow_app_pipeline` — workspace admins let an app start one pipeline of its workspace: in the app, `poldrix_app.start_pipeline("<pipeline>", {"<parameter>": "<value>"})` on a button → `{"started", "run_id", "url"}`. The run is the workspace's (its identity) with the viewer's name on it; values may only be the pipeline's parameters; at most 10 starts per viewer in 10 minutes; `test_app` starts nothing. Put any writing and an Approval step in the pipeline. `list_apps` shows `may_start`.
- `define_app_writeback(workspace, app, name, kind, target, who, approval, approvers, max_rows, fields)` / `remove_app_writeback` — workspace admins give an app a write-back: up to 1,000 rows at once through a function or pipeline that has a parameter `rows` (never a table directly), with approval by people or groups they name. In the app: `poldrix_app.writeback("<name>", rows, "<key>")` → `{"status": "waiting" | "done" | "failed", "url", …}`; the same key and rows never write twice. `submit_app_writeback` asks for one yourself: it always waits for a person in Studio (give them the `url`), there's no tool to approve. `list_app_writeback_requests` shows how they went.
- `app_packages` — what apps may import: the image's packages and the approved ones (ready, installing, failed). `approve_app_package(name, version)` / `remove_app_package(name)` (platform admins): installed with pip (wheels only), tried in the sandbox, then importable. `app_gallery(query)` — every app you may open across workspaces, most used first, with what it's for; `describe_app(workspace, name, description)` sets that sentence; `list_apps` gives each app's openings in 30 days.
- `list_app_subscriptions(workspace, app)` / `save_app_subscription(workspace, app, to, schedule, format, note, id)` — a picture or PDF of a published app as each recipient sees it, by email to workspace members on a schedule (5-field cron). Each recipient (the subscriber too) allows Studio to open it as them once in a browser (`allow_at`); `not_sent_to` names who gets nothing as things are. A pipeline underneath: `run_pipeline` sends now, `delete_pipeline` removes it.
- `enable_realtime` — Enable eventstreams (Kafka topics) and the eventhouse (RisingWave database) for a workspace.
- `list_eventstreams` — Eventstreams (topics) with running sample sources, and eventhouse objects.
- `create_eventstream` — Create an eventstream (Kafka topic <prefix><name>).
- `delete_eventstream` — delete an eventstream (recycle bin, 7 days); refused while eventhouse tables read from it.
- `create_event_key` / `revoke_event_key` — a send-only key for one eventstream over HTTP (`POST /api/v1/events` with `Authorization: Bearer <key>`, or `https://key:<key>@<host>/api/v1/events` for a webhook without headers; never the key at the end of the address, which is deprecated), returned once; revoke, or list the keys.
- `eventstream_stats` — events kept, in the last minute / hour / day, the newest, and how far behind its Kafka readers are.
- `set_workspace_events` — send the workspace's changes, files and run ends (who, what, which item; no e-mail addresses or error texts) to its eventstream `workspace_events`, or stop (workspace admins; real-time on).
- `create_kafka_key` / `revoke_kafka_key` — a named Kafka login (SCRAM over SASL_SSL) for one app: reads and writes one eventstream (or all of the workspace's); password returned once.
- `send_events` — Send events (JSON objects, or strings) to an eventstream; optional key_field for the Kafka key.
- `peek_events` — The latest events on an eventstream (contributors and up).
- `start_sample` — Start a sample source on an eventstream (Fabric sample data): "bicycles" (London bike points, the RTI tutorial's sample) or "stocks". Runs for `minutes` (max 1440, a day).
- `stop_sample` — Stop the sample source on an eventstream.
- `infer_event_schema(workspace, eventstream, events=200, discriminator='', save=True)` — an eventstream's event schema(s) from its latest JSON events: fields with RisingWave types, required or how often, examples; several shapes told apart by a discriminator field (found by itself, e.g. `type`) or by their field sets; `columns` for ingest_eventstream and `suggest` (that call, plus a materialized view per shape). Kept as a version when it changed (`event_schema_versions`: what changed).
- `ingest_eventstream` — Eventstream -> eventhouse table, continuously (JSON events). columns: "id int, name varchar, ts timestamptz, price double" (RisingWave types; names = JSON fields, lowercase). `columns` left out: the kept event schema's, or inferred from the latest events now.
- `eventhouse_sql` — Streaming SQL on the workspace eventhouse (RisingWave, PostgreSQL dialect; Fabric KQL's counterpart): SELECT, CREATE MATERIALIZED VIEW (kept up to date incrementally), windows (TUMBLE/HOP), DROP. Contributors can write; viewers read. `to_char` ignores quoted literals (`"T"`) and time zone patterns (`TZH`, which can panic): join pieces with `|| 'T' ||` on `ts AT TIME ZONE 'UTC'`.
- `transform_events(workspace, name, source, filters, fields, aggregate, preview_only, union, expand, join)` — a materialized view of the eventhouse made from choices, up to date as events arrive. First, optionally: union `["other_table", …]` (the fields they all have, same types), expand `{column, as, fields: [{key, as, type}]}` (a JSON array or array field: a row per element, keys of each as typed fields), join `{with, kind: inner|left, on: [{left, right}], columns, within: "5 minutes", time, other_time}` (without `within`: a lookup table or view, kept up to date; with it: another stream's events that close in time). Then filters `[{column, op, value}]` (=, !=, >, >=, <, <=, contains, starts with, is empty, is not empty), fields `[{column, as}]`, aggregate `{time, window: "1 minute"…, group_by, measures: [{fn, column, as}]}` on the combined fields. Preview first (`preview_only: true`) to see its SQL and rows; anything beyond this is `eventhouse_sql`.
- `read_lakehouse_table_in_eventhouse(workspace, lakehouse, table="<schema>.<table>", name="lake_<table>")` — Fabric eventhouse shortcut: the lakehouse table becomes a source in the workspace's eventhouse, read as the workspace identity when a query runs, so `eventhouse_sql` can join live events with history (`SELECT … FROM orders o JOIN lake_daily h ON h.item = o.item`). Use it in queries and plain views, not materialized views (they don't see the rows it already had). Refused for tables with row/column security, and such security is refused while the eventhouse reads a table. `list_eventhouse_lakehouse_tables`, `remove_eventhouse_lakehouse_table(workspace, name)`.
- `sink_to_lakehouse` — Stream an eventhouse table / materialized view into a lakehouse Iceberg table, continuously (Fabric: OneLake availability). target "<schema>.<table>"; mode "append-only" or "upsert" (with primary_key "col" or "a,b"). Commits about once a minute (Studio compacts the table every 30 min; the eventhouse itself is live). Don't change the target table's columns (ALTER TABLE): the sink then stops committing until it's made again (column descriptions are kept in Studio for such tables).
- `create_alert` — Alert (Fabric Activator): every `schedule` (cron in the platform's time zone: `PIPELINES_TIMEZONE`; UTC unless the installation sets another; "" = on demand) run `sql` on the lakehouse; when it returns rows, POST them to `webhook` (ntfy.sh topics, Slack/Discord webhooks get a formatted message; anything else JSON). Test it with run_pipeline.
- `list_connections` — External connections of a workspace (passwords are never returned): its own, each with `used_by` (the workspaces it's shared with), and `shared_with_this_workspace` (other workspaces' connections it may use, with `shared_by`).
- `set_connection_limits(workspace, connection, at_once, seconds, rows, closed_from, closed_to, closed_days)` — workspace admins: how much is asked of a database, over everyone together; replaces all of them (0 or "" = no limit), so read `limits` in `list_connections` first. New connections start with 4 at once, 900 s, 10 million rows; a copy past a limit fails. Raise a limit only when the person asks: it protects the system behind it.
- `share_connection(workspace, connection, with_workspace)` / `unshare_connection(...)` — workspace admins let another workspace (one they're in) use a database, REST, SFTP or S3 connection in its Copy steps, copy jobs and mirrors, by name, as if it were its own (its own of the same name wins); its runs get the secret, it never sees or changes it, nor shares it further, nor uses it from notebooks, functions, SQL steps or `query_connection`. Stopping refuses its next runs. One landing connection to a source system, each team landing its own slice. Audited.
- `create_connection` — Save credentials, tested and encrypted: a Postgres ("postgres"), MySQL/MariaDB ("mysql") or SQL Server ("mssql") database; a REST API ("rest": host, base path in `database`, auth in `username`: none, bearer, basic:<user>, header:<Name> or query:<param>, the secret in `password`) or an SFTP server ("sftp": password or private key, optional pinned host key) for Copy steps; an S3 bucket ("s3", for Files shortcuts); an API key for Web steps ("secret": sent only over HTTPS to its host and `port`, default 443; `http` true only for an API on your own network without TLS, port default 80); stream sources ("kafka", "mqtt", "amqp", "kinesis", "pubsub") for `add_stream_source`. A server on your own network needs a gateway entry. Only released to this workspace's pipeline runs.
- `delete_connection` — Delete a connection (refused while a pipeline or mirror uses it, or while it's shared with other workspaces).
- `list_source_tables` — The tables of a database connection with columns, primary keys and a suggested copy-job mode per table.
- `save_copy_job` — Copy job: chosen tables of one database into `<lakehouse>.<schema>`, each overwrite / append (by a growing column) / upsert (on keys, optionally from a changed-at column; rows gone deleted or marked), side by side, on a schedule; creates or replaces by name. Per table optionally `columns` (only these, including the watermark and keys), `where` (a filter) or `sql` (one SELECT of its own, no WITH). SQL Server geography/geometry points arrive as `<col>_latitude`/`<col>_longitude` (`_x`/`_y`); other shapes are left out (use `sql` with `.STAsText()`). `checks=True`: each table is checked after its copy, as warnings (rows arrive as usual, keys filled and unique; only for tables that weren't there before). Run with `run_pipeline`.
- `save_spark_job` — Spark job definition: a workspace .py file run with Spark on a lakehouse (`spark`, `lh`, `sys.argv` = args; conf: Spark settings), on a schedule or on demand (`run_pipeline`); creates or replaces by name. `mode="streaming"` (with `eventstreams`, `max_failures`, `failure_window_minutes`): a streaming job, always on once started, no schedule. The file starts structured streaming queries and ends; `poldrix.read_eventstream(spark, "<eventstream>", starting="latest")` gives key, value (text), eventstream, partition, offset, timestamp; write with `.queryName("x").toTable("bronze.t")` (the name keeps its checkpoint in `Files/_checkpoints/job-<id>/x`, so a restart resumes). At most `spark.driver.memory` 2g and `spark.master` local[2]; one streaming job on the platform at once.
- `run_series(workspace, pipeline='' | notebook='', limit=30)` — a pipeline's (or every pipeline running a notebook's) runs, oldest first: seconds, rows and bytes read and written by its Spark work (notebook cells, Spark job definitions; other steps aren't measured), the Spark advisor's hint count, and `outliers` (twice the median time or reading, under half the usual rows written; once 3 runs succeeded). `get_run` adds `spark`: totals, `hints` (`rule`: skew, spill, small_files, collect, partitions, broadcast; `where`: step · cell) and per-step numbers.
- `start_streaming_job(workspace, job)` / `stop_streaming_job(workspace, job)` / `get_streaming_job(workspace, job)` — start and keep a streaming Spark job running (it restarts itself after a failure: 10 s doubling to 5 min; gives up after `max_failures` within the window, then its run fails and the pipeline's notifications go out), stop it (checkpoints stay), and its state: starting / running / restarting / failed (gave up) / stopped / ended, running since, restarts, the last error, each query's last batch, rows and rows a second, and `run_id` (its log: `get_run`). `run_pipeline` refuses a streaming job.
- `link_git` / `unlink_git` — link the workspace to a git repository over HTTPS (workspace admins; a token that may push, kept encrypted), or unlink it; a server on your own network needs a gateway entry.
- `list_variable_libraries` / `save_variable_library` / `delete_variable_library` — values for pipelines and notebooks with a set per stage.
- `list_deployments` / `save_deployment` / `compare_stages` / `map_stage_lakehouses` / `deploy_items` / `delete_deployment` — deployment pipelines: 2 to 5 workspaces as stages, what would change, lakehouse mapping, deploy chosen items. Lakehouses are items too (`tables/…sql`, `lakehouses/<name>.json`): what's missing is made, differences are reported, data is never touched.
- `save_product_rules` / `get_product_rules` / `explain_access` — row rules and masks written once on a data product's semantic model (people: groups, `workspace:<name>` = that workspace's identity, so its pipelines and lake views, or *), holding on every table of the product through the model's relationships (a rule on customers limits sales through customer_id), ANDed with the tables' own rules (on its versions' views too, beside the tables' rules restated there); `explain_access(table)` says which rule of which product (and its owner) limits you.
- `plan_switch_to_product` / `switch_to_product` — after subscribing a workspace to a data product, move it off the plain shares of the same tables: its shortcuts read the subscription's views (same names), items naming the tables in full name the views, the plain shares end (the subscription needs nothing underneath; while its views can't run as the workspace, the shares become the subscription's). Plan first, show it, then switch with its plan_id. Spark can't read a product's view: the plan lists Spark notebooks reading a shortcut that switches (`spark_readers`), and the switch waits until they read it through the SQL endpoint (`poldrix.lakehouse(..).sql(...)`) or `spark_breaks` is passed.
- `plan_schema_move` / `move_to_schema` — tables to another schema of the same lakehouse (putting a layout right: `erp` → `bronze_erp`): moves as `[{"from": "schema" or "schema.table", "to": "new_schema"}]` (a whole schema leaves its table shortcuts where they are); plan first and show it, then `move_to_schema(plan_id=…)`. Tables are renamed (history kept), lake views and views made again, rules, quality, shares, roles and products follow, each old name forwards (retire later), items and dataflows naming old names, the lakehouse's views reading them, and copy steps landing in them are rewritten; a schema moved whole also takes its mirrors (a fresh copy), `CREATE SCHEMA` and names built in code (`lakehouse.schema.{name}`) with it, and a mirror into a schema moving in part is a problem. Refused for a table an eventhouse sink writes. A move that stopped half-way carries on when planned again.
- `plan_handover` / `hand_over` / `list_handovers` — hand tables (and the pipelines and notebooks that build them) to the team that owns them, in another workspace: always `plan_handover` first and show it; `hand_over(plan_id=…)` copies the rows, moves rules, quality checks and governance, keeps every share and re-points shortcuts, leaves a forwarding shortcut at the old name, moves the items with their schedules, and (rewrite_consumers) rewrites other workspaces' items that name the tables in full. Studio page: /handover. Later, `plan_retire_forwarding(lakehouse)` lists each old (forwarding) name with what still uses it (queries since the hand-over, lineage, lake views, views, shortcuts, items, products); `retire_forwarding(plan_id)` removes the unused ones and their share back (kept while the old workspace reads the moved table itself); `put_back_forwarding` undoes it. `repoint_forwarding(names, apply)` rewrites the items and dataflows still naming old names to the moved tables (dry run first; `kept` says what stays and why, e.g. a Spark notebook where the name now reads a product's view); then plan with `since` = when you repointed. `product_reads` (old names reading a product view, no share behind them, switched shortcuts included) can stay. Retiring a schema's last old names drops the empty schema. Repoint the users first; never retire a name that's listed as used.
- `reset_second_factor(person)` — someone lost their second factor (a new laptop, a lost phone): removes their passkeys, authenticator apps and recovery codes and signs them out; their password stays and Studio asks them to set up a new one at the next sign-in. `person`: email or username; guests and creators only (a platform admin's: `./poldrix reset-2fa <user>` on the server). Platform admins only, audited. Destructive: confirm with the person asking, and that it's really them, first.
- `admin_list_workspaces(offset, limit, search, domain)` / `admin_list_items(workspace='', type='', offset, limit)` / `admin_scan_workspaces(workspaces, lineage=True, users=True, schema=False)` — Fabric's admin APIs and scanner (platform admins only, read-only, audited): every workspace (also ones you're not in) with domain, owner, members and contents; every item; and per workspace (1–100 per scan) items and tables with their governance, private columns, shares, data sources (no secrets), members and the lineage Studio knows. Paged: follow `next_offset` until null. No data rows.
- `list_gateway` / `save_gateway_entry` / `remove_gateway_entry` — private servers (host and TCP port) the platform may reach: connections, webhooks, git, S3 shortcuts, notebooks and pipeline runs (platform admins).
- `platform_alerts` — (platform admins) open and lately resolved platform alerts (a Status problem that lasts: 5 min bad, 15 min warning), the last emails (failed ones too), who gets them. `test_platform_alerts` mails a test (one a minute).
- `ai_evals(suite='')` — (platform admins) the AI evals scoreboard: per AI use (sql, functions, complete, search, docs) the latest score with its model, the one before, whether it's out of date; with `suite`, that run's cases. `run_ai_evals(suite='all')` runs them in the background (after changing a use's model, check the score before and after).
- `run_limits()` / `set_run_limit(workspace | "*", runs)` — surge protection (platform admins): at most 1 or 2 pipeline runs at once for a workspace (or every workspace, `"*"`; 0 for one workspace = no limit; -1 removes the setting). The platform runs 3 at once; a limited workspace's other runs wait in the queue (status QUEUED), they aren't refused. A run that stays QUEUED while others of its workspace run is this, not a fault.
- `tenant_settings()` / `set_tenant_setting(key, on)` — features platform admins switch off for everyone: downloads (Studio, Superset exports, and over MCP more than 500 rows per call: with it off, row tools return at most 500, marked truncated), sharing, apps, subscriptions, git (outside hosts), external_ai. A tool for a feature that's off answers "… is turned off on this platform": say so; don't look for a way around it.
- `create_mirror` — Mirrored database: every table of a source schema (or only `tables=[...]`, names in that schema) into a lakehouse schema on a schedule; the connection may be one shared with the workspace; mode "overwrite" (whole each time) or "cdc" (Postgres, MySQL/MariaDB, SQL Server: only what changed, deletions too; needs wal_level=logical + REPLICATION; a row-format binary log + REPLICATION SLAVE, CLIENT; SQL Server: `EXEC sys.sp_cdc_enable_db` then `sys.sp_cdc_enable_table` per table, SQL Server Agent running, a user that may read the tables (db_datareader with @role_name = NULL). SQL Server tables without capture or a key are copied whole each run, and the log says which).
- `create_open_mirror(workspace, name, lakehouse, landing_zone='LandingZone', target_schema='mirror', schedule)` — Fabric open mirroring: tables kept current by change files another tool drops in `Files/<landing_zone>/<table>/` (`_metadata.json` with `keyColumns`; Parquet files numbered in order, `00000000000000000001.parquet`, each row optionally `__rowMarker__`: 0 insert, 1 update, 2 delete, 4 upsert). Each run (schedule or `run_pipeline`) applies the new files in order.
- `list_experiments` — ML experiments and registered models of a workspace (its own MLflow workspace).
- `create_experiment` — Create an ML experiment in the workspace.
- `list_ml_runs` — Runs of an experiment with their metrics and params, newest first.
- `ml_model_version` — a registered model's version: `action` "delete" (refused while an endpoint serves it), "alias" (champion, challenger, …: `models:/<model>@<alias>`; the alias moves from another version), "remove_alias". `list_experiments` shows each model's aliases.
- `create_automl` — AutoML (FLAML): a notebook that learns to predict `target` from a table's other columns within `budget_seconds` (60 to 3600), logs the best model to MLflow and registers it; `run_now` runs it at once.
