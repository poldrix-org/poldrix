# The Poldrix MCP server

`https://<domain>/mcp` (`<domain>`: the platform's address) exposes the whole platform as [MCP](https://modelcontextprotocol.io)
tools, so an agent (Claude Code, Claude Desktop, any MCP client) can build and run data workloads the
way a person does in Studio. It is part of Studio (`studio/app/mcp_server.py`, streamable HTTP,
stateless, JSON responses).

**Also as REST and a command line.** Every tool is also `POST /api/rest/<tool>` (arguments as a JSON object, the
same token), described by `/api/rest/openapi.json`; Files go up and down at `/api/rest/files/<lakehouse>/<path>`.
The `poldrix` command line (`/api/cli/poldrix.py`) is built on it. Studio's page *API and command line* (`/api`)
shows how (`studio/app/rest.py`). Spark also has a Livy API with the same token: batches and sessions at
`/api/livy/w/<workspace>/…` ([below](#livy-api-spark-batches-and-sessions-over-rest)).

**It acts as you.** Every call runs as the person whose token it carries, through the same code as
Studio's pages, so Lakekeeper/OpenFGA, Trino/OPA, Superset and workspace roles decide what is allowed.
The MCP server grants nothing by itself: a viewer's token can read, not write; a token can't reach a
workspace its person isn't a member of.

## Set it up (once per person)

1. In Studio, open **Access tokens · MCP** (bottom of the left nav, `/tokens`), name the token (e.g.
   "Agent on my laptop"), choose how long it lives (30 / 90 / 365 days), **Create token**.
   Studio sends you through Keycloak once more (no prompt while you're signed in) for an *offline*
   refresh token and shows the personal access token `poldrix_pat_…` **once**.
2. Add the server to your MCP client. For Claude Code, for example (the token page shows this command with your token
   filled in):
   ```bash
   claude mcp add --transport http --scope user poldrix https://<domain>/mcp \
     --header "Authorization: Bearer poldrix_pat_..."
   ```
3. Install the agent skill that teaches an agent how to use the tools (`skills/poldrix/`, in the Agent Skills format;
   it works with any MCP client that reads skills). For Claude Code:
   ```bash
   cp -r skills/poldrix ~/.claude/skills/
   ```
   Other clients: copy the folder to where they read skills from.
4. Restart the client. It lists `poldrix` with its tools (more than 400); ask "who am I on Poldrix?" to check.

Tokens: Studio keeps only a hash of the token and the offline refresh token (encrypted). Revoke one
on the same page (it stops working at once; Keycloak itself is told once the person has no
sign-in, token or permission left, because revoking one there would end them all). Keycloak forgets an offline token after 30 days
without use; a 401 from the server means: make a new token.

Other clients: any MCP client that speaks streamable HTTP and can send a header works the same way.
A plain Keycloak access token (`Authorization: Bearer <jwt>`) is accepted too, for scripts.

## What the tools cover

More than 400 tools, grouped (the full catalog with descriptions is in
[skills/poldrix/reference.md](../skills/poldrix/reference.md); the authoritative list is
`grep -n "^@tool" -A1 studio/app/mcp_server.py`). Every tool is also `POST /api/rest/<tool>` with the
same arguments as a JSON object.

| Area | Tools |
|---|---|
| Orientation | `whoami`, `list_people` (the platform's people: names and addresses, to name someone in other tools), `list_workspaces`, `get_workspace`, `find`, `search_catalog`, `monitor_runs`, `get_job` (a background job: a download, table maintenance, Load to table) |
| Workspaces & access | `create_workspace`, `rename_workspace`, `rename_item`, `create_folder`, `move_item`, `rename_folder`, `delete_folder`, `delete_workspace`, `copy_workspace`, `enable_workspace_identity`, `list_members` (with open invitations), `add_member`, `set_member_role`, `remove_member`, `revoke_invitation`, `mark_item` |
| Recycle bin | `list_recycle_bin`, `restore_from_recycle_bin`, `restore_dropped_table`, `list_deleted_workspaces`, `restore_workspace` |
| Lakehouses & SQL | `create_lakehouse`, `delete_lakehouse`, `list_tables`, `describe_table`, `run_sql` (inline SQL functions: `WITH FUNCTION … SELECT`), `query_files`, `create_table`, `drop_table`, `create_shortcut`, `create_files_shortcut`, `list_shortcuts`, `remove_shortcut`, `list_lake_views`, `set_lake_view_refresh`, `storage_report` |
| Table care | `maintain_tables`, `lakehouse_maintenance`, `table_history`, `restore_table`, `find_anomalies`, `get_table_security`, `save_table_security` |
| Data quality | `list_quality` (a workspace's tables with checks: n of m pass, score, per dimension; its state (failing, broken: a check can't run, warning, ok, new); per check its % correct, target, trend), `save_quality_checks` (all of a table's checks; every kind, with an example of each, is in its description), `preview_quality_check` (one check run now, unsaved: %, slices, up to 20 failing rows), `quality_failing_rows` (as they were at that run, read as you; checks over other datasets: what differed), `run_quality_checks` (one table or all, now), `quality_scores` (a workspace, domain or data product: score, tables clean, per dimension, lowest tables, 30-day trend), `list_quality_templates`, `save_quality_template` (a check with `{column}`), `apply_quality_template` (to a glossary term's columns, a domain's tables or columns by hand), `remove_quality_template`, `suggest_quality_checks` (AI drafts, measured on the data, nothing saved), `explain_quality_failure` (since when, where failures concentrate, upstream, downstream), `list_quality_incidents` (at most one per table; close after two passing runs), `act_on_quality_incident` (accept until a date, reopen, take), `export_quality_contract` / `import_quality_contract` (ODCS v3 YAML) |
| Files | `list_files`, `read_file`, `write_file`, `upload_file_from_url` (a slow or big download goes on in the background: a `job`), `make_folder`, `delete_file`, `load_file_to_table`, `ai_transform_files` (an AI function on a folder's files, also a shortcut's, into a table; as they arrive: a pipeline with an `ai` step) |
| Notebooks & workspace files | `write_notebook`, `read_notebook`, `edit_notebook_cell`, `run_notebook`, `schedule_notebook`, `list_notebook_versions`, `restore_notebook_version`, `list_workspace_files`, `read_workspace_file`, `write_workspace_file`, `delete_workspace_file`, `get_environment`, `set_environment`, `delete_environment`, `coedit_notebook` (the workspace's shared server: an address for the person), `list_notebook_comments`, `comment_on_notebook`, `resolve_notebook_comment` (threads on cells; @mentions mailed) |
| Pipelines & runs | `create_pipeline` (its description lists every step kind, e.g. `dataflow`, `semantic` (refresh a semantic model) and `sql` on a database connection (writes there; a stored procedure with parameters)), `update_pipeline` (all steps, or `step_ops` by name: replace, update, insert, move, delete), `list_pipelines`, `get_pipeline`, `delete_pipeline`, `run_pipeline`, `get_run` (`spark`: the Spark advisor's totals and hints of its notebooks and Spark jobs), `get_run_notebook`, `run_series` (a pipeline's or notebook's runs over time: duration, rows and bytes read and written, outliers), `cancel_run`, `rerun_failed_run` (a For each that failed: only its failed items, with their values; `get_run` lists them as `failed_items`), `answer_approval` |
| Copy jobs, Spark jobs, connections, mirroring | `create_connection`, `list_connections`, `delete_connection`, `set_connection_limits`, `share_connection` / `unshare_connection` (another workspace uses it in Copy steps, copy jobs and mirrors; workspace admins), `create_mirror` (`tables`: only some), `create_open_mirror`, `list_source_tables`, `query_connection`, `call_connection_api` (an HTTP request to a REST API or secret connection with its stored credentials), `save_copy_job`, `save_spark_job` (`mode="streaming"`: always on, structured streaming from eventstreams), `start_streaming_job`, `stop_streaming_job`, `get_streaming_job` |
| Variables, deployment, history, git | `list_variable_libraries`, `save_variable_library`, `delete_variable_library`, `list_deployments`, `save_deployment`, `compare_stages`, `map_stage_lakehouses`, `deploy_items`, `delete_deployment`, `workspace_history`, `history_commit`, `save_version`, `restore_from_history`, `branch_out`, `link_git`, `unlink_git`, `git_status`, `git_commit`, `git_update` |
| Query Studio | `build_query` (a query as steps, checked step by step: the rows after any step, rows per step, joins that lose or double rows), `sql_to_steps`, `profile_query` (per column: empty, distinct, range, most frequent, histogram), `explain_query` (the plan, what it reads), `promote_query` (view, lake view, table, dataflow, pipeline step, PySpark), `schedule_query` (run it, or write its result to a table, on a schedule) |
| Saved queries | `save_query` (`steps=` a visual query; `tabs=[{name, sql}]` with eventhouse=true: a KQL queryset), `run_saved_query` (`tab=`: one of a queryset's queries; without it all), `copy_query` (with its context, here or into another workspace), `export_query_result` (a result as CSV/Excel, base64: downloads switch, private data policy, audited), `delete_query` |
| Excel and Power BI Desktop | `excel_feed` (the address of an OData feed: a lakehouse schema's tables, a semantic model's views, or a model's question; Basic with a personal access token; a download: downloads switch, private data policy, audited; docs/excel.md) |
| Dataflows | `list_dataflows`, `save_dataflow` (source, steps incl. pivot / unpivot / split, joins with tables, files or connections; destination: checked against the columns), `preview_dataflow` (the rows after any step), `run_dataflow`, `suggest_dataflow_steps` (AI, checked) |
| Reports | `create_report`, `add_chart` (runs the chart's query first: one that fails isn't added, and the error says what to change), `delete_chart`, `resize_chart` (width of 12 columns, height), `move_chart` (to another row), `set_report_refresh`, `list_reports`, `delete_report`, `list_report_subscriptions`, `save_report_subscription`, `report_usage`, `chart_alert_sql`, `report_embed_code`, `embed_sites` / `set_embed_sites` (platform admins) |
| Semantic models | `list_semantic_models`, `suggest_semantic_model`, `save_semantic_model`, `query_semantic_model`, `publish_semantic_model`, `delete_semantic_model`, `export_semantic_model` / `import_semantic_model` (Apache Ossie YAML: Power BI / Fabric via Microsoft's converter, dbt, other agents; see below), `confirm_semantic_measure` (a draft measure an import couldn't be sure of) |
| Data agents, scorecards, functions, apps | `list_data_agents`, `save_data_agent`, `ask_data_agent`, `delete_data_agent`, `get_scorecard`, `save_scorecard`, `scorecard_check_in`, `delete_scorecard`, `list_functions`, `save_functions`, `run_function`, `delete_functions`, `let_functions_use_connection` (a database connection for functions' write-back; workspace admins), `list_apps`, `app_gallery`, `describe_app`, `app_guidelines`, `app_packages`, `save_app`, `allow_app_pipeline` / `disallow_app_pipeline` (an app's button starts a pipeline), `allow_app_function` / `disallow_app_function` (an app's button calls a user data function), `define_app_writeback` / `remove_app_writeback` (an app writes rows back through a function or pipeline, with approval), `submit_app_writeback` (ask for one; a person answers in Studio), `list_app_writeback_requests`, `test_app`, `delete_app`, `list_app_subscriptions`, `save_app_subscription` (a snapshot by email), `approve_app_package` / `remove_app_package` (platform admins), `function_packages` (what functions may import), `approve_function_package` / `remove_function_package` (platform admins; [functions.md](functions.md)) |
| Sharing | `share_table` (`shortcut_into`: the shortcut there too; `reason` and `until`: required across domains), `share_tables` (a list or a schema, with shortcuts), `renew_share`, `unshare_table`, `list_shared_tables` (policy, reason, end date, ending soon, make a product), `share_item`, `unshare_item`, `grant_pipeline_trigger`, `revoke_pipeline_trigger`, `list_pipeline_triggers` (another workspace may start a named pipeline) |
| Model endpoints | `list_model_endpoints`, `enable_model_endpoint`, `disable_model_endpoint`, `predict_with_model` |
| SQL databases | `create_sql_database`, `list_sql_databases`, `sql_database_login`, `query_sql_database`, `mirror_sql_database`, `delete_sql_database` |
| Data access roles | `list_data_roles`, `save_data_role`, `delete_data_role` (readers: `set_member_role` "reader") |
| Data products | `search_products` (published ones for everyone; `include_drafts`), `get_product` (version, warranty, terms, the views to query), `save_product_draft`, `submit_product`, `review_product` (publish or send back: the domain's owners and stewards), `delete_product_draft`, `subscribe_product` (accepting the terms for a workspace), `list_product_subscriptions`, `answer_product_request`, `end_product_subscription`, `accept_product_terms` (the new terms, when they changed), `set_product_public` (certified products only), `certify_product` (the domain's owners and stewards; the owner may promote), `measure_product`, `watch_product`, `set_product_owner`, `deprecate_product_version`, `extend_product_version`, `plan_product_move` (what moving to another version does to the workspace's items), `move_product_subscription` (repoints them), `undo_product_move`, `product_scorecard`, `purge_product` (platform admins: remove one altogether) ([data-products.md](data-products.md)) |
| Governance | `get_table_governance`, `document_table` (with glossary terms per column), `draft_table_docs`, `list_table_doc_drafts`, `decide_table_docs` (AI drafts the owner decides on), `get_table_contract`, `save_table_contract`, `remove_table_contract` (data contracts and schema history), `private_data_policy`, `set_private_data_policy`, `certify_table`, `request_certification`, `answer_certification_request`, `list_domains`, `save_domain`, `delete_domain`, `set_domain_person`, `set_workspace_domain`, `set_table_domain`, `list_brands`, `save_brand` / `delete_brand` (platform admins), `set_domain_brand` (domain owners), `apply_brand` (a workspace's reports now), `governance_todo`, `plan_schema_move` / `move_to_schema` (a lakehouse's tables to their layer's schema; old names forward), `demand_map` (what other workspaces read, join and compute of a lakehouse's tables; candidate products), `search_glossary`, `save_glossary_term` (`new_name` renames), `delete_glossary_term`, `private_data`, `mark_private_column`, `audit_log`, `query_insights` |
| Real-time | `enable_realtime`, `create_eventstream`, `list_eventstreams`, `list_all_eventstreams`, `delete_eventstream`, `send_events`, `peek_events`, `infer_event_schema` (fields, types and shapes from the latest events, kept as versions), `event_schema_versions`, `eventstream_stats`, `create_kafka_key`, `revoke_kafka_key`, `create_event_key`, `revoke_event_key`, `add_stream_source`, `list_stream_sources`, `start_sample`, `stop_sample`, `ingest_eventstream`, `eventhouse_sql`, `transform_events` (no-code: union, expand, join, filter, fields, aggregate per window), `derive_eventstream`, `set_eventhouse_retention`, `sink_to_lakehouse`, `read_lakehouse_table_in_eventhouse` / `list_eventhouse_lakehouse_tables` / `remove_eventhouse_lakehouse_table` (a lakehouse table joined in eventhouse queries), `set_workspace_events`, `set_workspace_monitoring` (the workspace's activity, queries and runs as tables in one of its lakehouses) |
| Alerts | `create_alert`, `list_alerts`, `get_streaming_alerts`, `save_streaming_alert`, `delete_streaming_alert` |
| Data science | `create_experiment`, `list_experiments`, `list_ml_runs`, `ml_model_version` (delete a version; champion / challenger aliases), `create_automl`, `score_table` |
| Gateway (platform admins) | `list_gateway`, `save_gateway_entry`, `remove_gateway_entry` |
| Platform alerts (platform admins) | `platform_alerts`, `test_platform_alerts` |
| AI evals (platform admins) | `ai_evals`, `run_ai_evals` |
| Tenant settings | `tenant_settings`, `set_tenant_setting`, `set_help_links` (platform admins) |
| Showcases (finished examples on public data, into a new workspace) | `list_showcases`, `import_showcase` |
| Groups for row and column security (audited) | `list_groups` (each group's domain, people, the tables whose rules name it, and member changes waiting), `create_group` (in a domain: its owners; platform-wide: platform admins), `set_group_domain` (platform admins), `rename_group`, `delete_group` (refused while a rule names it), `add_group_member`, `remove_group_member` (guests and creators, by email; a domain's group: a proposal), `answer_group_request` (the domain's owners and stewards, never the proposer); rules name them in `save_table_security` as `"group:<name or id>"` |
| The directory (SCIM 2.0 / OpenID Connect; [directory.md](directory.md)) | `directory_status` (platform admins: where people come from, the last round and what it found, accounts not made, the groups brought in, the to-dos, SCIM's endpoint and tokens), `search_directory_groups`, `bring_in_group` (a group whose members follow a directory group's; platform admins, or a domain's owners), `set_group_role` (a workspace role for everybody in a group, given and taken as people join and leave; workspace admins), `set_domain_group` (a group as a domain's owners or stewards), `scim_token` (made once, shown once; platform admins), `done_directory_todo`, `link_directory_accounts` (a running platform's guests and creators linked to its new directory by username: the plan, then apply with its check value; admins and local accounts stay local); `list_members` shows the groups' roles |
| People (platform admins, audited) | `reset_second_factor` (someone lost their passkey or phone: their second factors and recovery codes go, they set up a new one at the next sign-in; guests and creators; a platform admin's: `./poldrix reset-2fa` on the server) |
| Admin APIs (platform admins, read-only, audited) | `admin_list_workspaces` (every workspace: domain, owner, members, contents; paged), `admin_list_items` (every item, or one workspace's; paged), `admin_scan_workspaces` (Fabric's scanner: 1–100 workspaces' items, tables and their governance, data sources, members, lineage) |
| Surge protection | `run_limits`, `set_run_limit` (platform admins: pipeline runs at once per workspace, or for every workspace with `"*"`) |

Every tool declares the worst it can do, sent as MCP's hints: it **reads** (`readOnlyHint`), **adds** (makes something new,
or sets something the same call sets back, such as a name or an on/off) or **destroys** (`destructiveHint`: can delete or
replace data or work, take away access, or run SQL or code). `run_sql` is destructive because it can run a DELETE, also when
you give it a SELECT. Clients may use the hints to decide when to ask you; they protect nothing by themselves: access is
checked on every call.
`delete_workspace` / `delete_lakehouse` also need the exact name as `confirm_name`.
`rename_workspace` keeps the old name as an alias: tools and notebook code (`poldrix.lakehouse(..., workspace="old")`, `poldrix.mlflow(workspace="old")`) still find the workspace by it, and no other workspace can take it.
`rename_item` renames a notebook, query, pipeline, alert, mirror, report or connection; pipelines that run the notebook or use the connection follow (renaming a notebook in JupyterLab does the same). Lakehouses, eventstreams, experiments and models keep their names.

Workspace **folders** (Fabric: workspace folders) only organize items: `create_folder(workspace, "Sales / Raw")` makes each missing level, `move_item(workspace, item_type, name, folder)` files an item (or, with item_type `folder`, a folder) by path, `""` being the top. `get_workspace` gives each item's `folder` and the list of `folders`. They carry no permissions and don't change notebook paths; export/import keeps them.

Long work returns quickly with a run id: `run_pipeline` / `run_notebook` / `get_run` wait at most
50 s per call (MCP clients give up on a call after ~60 s), so agents poll `get_run`; a download
`upload_file_from_url` can't finish within its `wait_seconds` returns a `job` to poll with `get_job`. Failures come
back structured: the failing notebook cell with its traceback, or the step's error line.

## Prompts that work

With the skill installed, plain requests are enough. An agent with only the skill and these tools (tested with a
headless Claude Code session) carries out each of these end to end, in about 40 turns:

> Use the Poldrix skill and the Poldrix MCP tools. Replicate Microsoft Fabric's Real-Time
> Intelligence tutorial (London bicycles sample: eventstream, eventhouse table, KQL queries,
> materialized view, real-time dashboard, Activator alert) on Poldrix. Work ONLY in a new
> workspace named "Agent RTI tutorial" with a lakehouse named "bikes_agent". Verify each step with
> queries. Finish with a short report: what you built (items + URLs), what you verified, and
> anything that did not work or that you had to work around.

> Use the Poldrix skill and the Poldrix MCP tools. Replicate Microsoft Fabric's Lakehouse
> end-to-end tutorial (Wide World Importers: upload + load dimension_customer, Copy data of the WWI
> parquet files into Files, the two Spark notebooks creating the delta tables and the business
> aggregates, SQL endpoint queries, a Power BI-style report) on Poldrix. Work ONLY in a new
> workspace named "Agent lakehouse tutorial" with a lakehouse named "wwilakehouse_agent". Write the
> notebooks yourself from the tutorial text. Verify with row counts and queries. Finish with a short
> report.

Everyday prompts:

- "What's in the Lakehouse tutorial workspace on Poldrix? Which pipeline ran last and did it succeed?"
- "Load https://…/sales.csv into a new table bronze.sales in lakehouse `demo`, then show me revenue by month."
- "The 'WWI end-to-end' pipeline failed. Find out why and fix the notebook."
- "Create a notebook in workspace X that reads Files/raw/*.parquet and writes Tables/clean_orders, run it, and show me the row count."
- "Make a dashboard 'Sales overview' on dbo.aggregate_sale_by_date_city: profit by month, top 10 states, total profit."
- "Send ten test events to the `orders` eventstream and show me the eventhouse table they land in."
- "Add an alert that posts to https://ntfy.sh/my-topic when any bike point has no bikes, every 5 minutes."

Each Fabric tutorial, step by step (Fabric → Studio UI → MCP), is in [docs/tutorials/](tutorials/README.md). Running
the tutorials through MCP as a regression test, with a development user: [development.md](development.md).

## Livy API: Spark batches and sessions over REST

Fabric's Livy endpoint, in Apache Livy's JSON (`studio/app/livy.py`), so Livy clients (sparkmagic, Airflow's
`LivyOperator`, livy-python, curl) work. Same personal access token as MCP and REST; the caller's workspace roles decide:
viewers list and read the workspace's batches, contributors and admins submit and cancel them and start sessions; a session
is its owner's alone. The base is `https://<domain>/api/livy/w/<workspace>` (its name or id); every path also works
under `…/w/<workspace>/lakehouses/<lakehouse>/…`, which picks the lakehouse (else `"lakehouse"` in the body, or the
workspace's only one).

```bash
T="Authorization: Bearer $POLDRIX_TOKEN"; L=https://<domain>/api/livy/w/Sales
# a batch: a .py file of the workspace (write_workspace_file) run with Spark: `spark`, `lh`, sys.argv[1:] = args
curl -s -H "$T" -H 'Content-Type: application/json' $L/batches \
  -d '{"file": "agg.py", "lakehouse": "sales", "args": ["--day", "2026-11-29"], "conf": {"spark.sql.shuffle.partitions": "8"}}'
#  -> {"id": 7, "state": "starting", "appId": "<run id>", "appInfo": {"driverLogUrl": "<the run's page>"}, "log": [], ...}
curl -s -H "$T" $L/batches/7/state            # {"id": 7, "state": "running"}  (starting, running, success, dead, killed)
curl -s -H "$T" "$L/batches/7/log?size=50"    # {"id": 7, "from": …, "total": …, "log": ["…the file's output…"]}
curl -s -H "$T" "$L/batches?from=0&size=20"   # {"from": 0, "total": …, "sessions": [...]}
curl -s -H "$T" -X DELETE $L/batches/7        # cancels it; {"msg": "deleted"}

# a session: a kernel in your own notebook server, as you (kind pyspark: spark, sc, lh; python; sql)
curl -s -H "$T" -H 'Content-Type: application/json' $L/sessions -d '{"kind": "pyspark", "lakehouse": "sales"}'
curl -s -H "$T" $L/sessions/3/state           # not_started / starting -> idle (Spark is up) / busy / dead
curl -s -H "$T" -H 'Content-Type: application/json' $L/sessions/3/statements -d '{"code": "spark.range(10).count()"}'
curl -s -H "$T" $L/sessions/3/statements/0    # {"state": "available", "output": {"status": "ok", "data": {"text/plain": "10"}}}
curl -s -H "$T" -H 'Content-Type: application/json' $L/sessions/3/statements -d '{"code": "SELECT 1 AS x", "kind": "sql"}'
#  -> output.data["application/json"] = {"schema": {...}, "data": [[1]]} (up to 1,000 rows)
curl -s -H "$T" -X POST $L/sessions/3/statements/1/cancel
curl -s -H "$T" -X DELETE $L/sessions/3       # stops the kernel
```

A batch is a run of the workspace's Spark job definition **Livy: <file>** (made on first use; pipelines are enabled for the
workspace if they weren't), so it runs as the workspace identity, counts against the workspace's run limit and shows in
Monitor and on that item's page; `conf` is checked as a Spark job definition's (the platform's own settings refused),
`driverMemory` becomes `spark.driver.memory` (at most 3g). Livy's executor fields (`numExecutors`, `executorMemory`, …) are
accepted and ignored (Spark runs in local mode); `className`, `jars`, `pyFiles`, `files`, `archives` and `proxyUser` are
refused. A session runs statements one at a time in order; an error is an `available` statement whose output has
`status: "error"`, `ename`, `evalue` and `traceback`. A person has at most 2 sessions at once; a session ends when its kernel
does (after 30 idle minutes, or when the notebook server stops) and then reads `dead`. Scala and R aren't supported. With
`"conf": {"spark.poldrix.sharedSession": "true"}` a session joins the Spark session the person's notebooks share (high
concurrency: seconds instead of a new JVM, the same temp views) instead of starting its own.

## Good to know when an agent builds things

- **Best practices.** The server's instructions start with the short version of [best-practices.md](best-practices.md),
  and `best_practices(section)` returns any section in full. Answers of tools that make or share things carry
  `best_practice` warnings when a call goes against one (never blocking), and `best_practice_score` scores a workspace
  or domain with what to fix. Some clients (Claude Code among them) read at most 4,096
  characters of a server's instructions, so they stay under that; details live in the tools' descriptions and the skill.

- **Passing engine errors.** A pipeline's eventhouse, sql, lookup, refresh and alert statements are tried again after a
  known-transient engine error, up to twice (after 3 s, then 10 s), and each retry is logged. A statement runs again
  only when that's safe: reads, `DELETE` and `REFRESH` always; `INSERT`, `UPDATE` and `MERGE` only when the step says
  `"idempotent": true` (the editor's *Safe to run again*). A For each whose items fail lists them in `get_run`'s
  `failed_items`; `rerun_failed_run` runs only those.
- **Views run as their reader.** `run_sql` makes a `CREATE VIEW` that names no mode `SECURITY INVOKER`, so each reader
  needs their own access to what it reads and row and column security holds. Write `SECURITY DEFINER` only when a view
  must run as you ([security.md](security.md#row-and-column-security)).
- **Lakehouses in Git and deployments.** `git_commit` / `git_update` and `compare_stages` / `deploy_items` carry a
  lakehouse's definition (tables, views, lake views, schemas, shortcuts, quality checks, descriptions), never its data.
  Applying makes what's missing and never drops or changes a table; it reports how one differs (`ok: false`). Row and
  column security rules aren't in the files: a deployment by an admin of both stages copies them, otherwise a new table
  is closed to viewers until an admin sets them ([governance.md](governance.md)).
- **Semantic models as Apache Ossie** (vendor-neutral YAML; Power BI / Fabric through Microsoft's converter, dbt, other
  agents): `export_semantic_model` gives Ossie 0.1.1 with an `ai_context` for agents and Poldrix's own details in
  `custom_extensions`, so export and import give the same model. `import_semantic_model(workspace, name, yaml,
  lakehouse?, sources?, replace?, preview?)` reads 0.1.x to 0.3.0.dev0; `sources` maps a dataset to
  `<lakehouse>.<schema>.<table>`, `preview=true` only says what it would make. DAX measures are translated by rules
  (aggregations, `CALCULATE` filters, `DIVIDE`, time intelligence such as `TOTALYTD` and `SAMEPERIODLASTYEAR`); the
  rest goes to the AI and comes back as a **draft measure**, unused until `confirm_semantic_measure`. Not imported: DAX
  calculated columns, calculation groups, relationships of several columns. In Git a model is
  `semantic_models/<name>.ossie.yaml` ([semantic-models.md](semantic-models.md)).
