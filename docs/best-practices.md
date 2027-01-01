# Best practices

How to build on Poldrix the way it is designed to be used. Each practice follows from an architecture decision
([decisions/](decisions/README.md), [security.md](security.md), [governance.md](governance.md),
[data-products.md](data-products.md), [sharing.md](sharing.md)) and says why. AI agents working through the MCP
server follow the same practices ([For AI agents](#for-ai-agents)).

Each practice is marked:
**enforced**: the platform does it or refuses otherwise; **checked**: the platform warns or scores it; **guidance**: up to
you.

The examples use the demo company Wide World Importers (WWI): teams Sales, Purchasing, Finance, Warehouse, Logistics,
Planning, Customer Service, Executive, and Data & IT as the platform team.

## Principles

1. **The team that creates data owns it, from landing upward.** The people who know what the data means answer for it.
   The platform team (Data & IT at WWI) runs the platform, the source connections and the shared reference data; it is
   not every team's builder.
2. **Reference, don't copy.** Inside the organisation, another team's data is read through a data product's views, a
   share or a table shortcut, never copied into a table of your own without a reason. A copy loses the rules that protect
   the data and goes stale. (Data from *outside* the organisation is the opposite: it is copied in, never federated, so
   the query engine keeps no route out: [decision 0004](decisions/0004-external-tables-and-catalogs.md).)
3. **A data product before a table share.** A product gives a consumer a family of answers with the joins and measures
   right, a warranty and versions; a share gives one loose table.
4. **Rules are written once, where the data is owned,** and hold wherever it is read: SQL, reports, models, agents,
   downloads.
5. **Everything acts as a person.** Every engine checks the person (or the workspace's identity) behind a query; nothing
   relies on a path nobody knows about.
6. **Plan, show, then change; verify with evidence.** Moves, switches and retirements have a plan step; checks compare
   before and after.

## Workspaces and stages

- **Right-size stages to the workspace's role (two tiers):** *guidance*
  - **Shared / Production Domain** (teams publishing certified data products, e.g. Finance, Sales, Logistics): three
    stages — **dev, test, production** (*WWI Sales [dev]*, *WWI Sales [test]*, *WWI Sales*) linked by a deployment
    pipeline (`compare_stages` → `deploy_items`, `map_stage_lakehouses`), Git-linked, assigned to a domain, with
    analysts in production only.
  - **Solo / Exploratory / Showcase Workspace** (1–2 person team, prototype, or single-source public showcase): **one
    workspace + one lakehouse** is first-class — skip multi-stage ceremony, but still keep `bronze_`/`silver_`/`gold_`
    schemas, item prefixes, Title Case reports, and landing quality checks so promoting to 3 stages later takes zero
    renaming.
- **Test holds a copy of production data, with production's rules.** A pipeline loads it from production; row and column
  rules travel with a deployment made by an admin of both stages (otherwise a new table is closed to viewers until an
  admin sets them). *guidance; rules: enforced*
- **Dev and test read other teams' data from their production products.** Only your own team's data has stages; other
  teams' data comes from their production products, under the same rules, with no extra copies. *guidance*
- **A workspace belongs to its team's domain** (Settings › Domain), so governance, the share policy and copy flags know
  whose data it is. *guidance*

## Lakehouses and schemas

- **One lakehouse per team per stage, named after the team:** `sales` (production), `sales_test`, `sales_dev`. Lakehouse
  names are global and can't be renamed ([decision 0001](decisions/0001-tenancy-and-lakehouse-names.md)): they're in every
  query, so pick them once. No organisation prefix (one organisation per installation). *enforced: unique, no renames*
- **Layers are schemas with a layer prefix:**

  | Layer | Schema | Holds |
  |---|---|---|
  | bronze | `bronze_<source>` (`bronze_erp`, `bronze_crm`, `bronze_events`) | data as landed from one source system |
  | silver | `silver_<entity area>` (`silver_sales`, `silver_customers`) | cleaned, typed, deduplicated |
  | gold | `gold_<subject>` (`gold_core` conformed facts and dimensions, `gold_marts`) | what the team and others use |
  | (subscribed) | `product_<slug>` | other teams' products, made by subscribing |

  The prefix keeps layers together in every list, and a lakehouse's data access roles can give readers whole layers.
  *guidance*
- **Table history:** the platform's nightly maintenance with its default history (3 days per lakehouse); a restore beyond
  that comes from the backups. *enforced (nightly)*

## Landing data (bronze)

- **The platform team owns each source system's connection and shares it** (`share_connection`) with the teams that land
  from it. Teams never hold a source's password; a source only one team uses may be that team's own connection.
  *guidance; passwords never reach code: enforced*
- **Each team lands only its own data,** into its `bronze_<source>` schemas, with a copy job, a mirror or a pipeline Copy
  step through the shared connection. *guidance*
- **A landing carries the rules of what it copies** (masks of the source's columns). *enforced for landings from another
  lakehouse*
- **Every landing pipeline ends with a quality step** in warn mode: freshness, row counts, keys present.
  A new copy job starts that way: named `pl_bronze_<source>`, landing in `bronze_<source>`, its tables checked after each copy. *guidance*
- **Tiered raw-file retention (`Files/raw/<source>/`):** keep raw source files before parsing when they are **mutable
  or overwritten in place** (live catalog URLs, SFTP drops, API snapshots), **messy/non-tabular** (`.zip`, commented
  TSVs, nested JSON, PDFs), or modest in size (`< ~1 GB`) where re-parsing is likely. **Skip `Files/raw/` and land
  directly into `bronze_<source>`** when the source is already clean, immutable, versioned Parquet/CSV at multi-GB scale
  — on a single-node server, `bronze_<source>` *is* your lossless raw record and duplicating 20+ GB wastes disk and I/O.
  Raw files follow the same retention and access rules as the data parsed from them. *guidance*
- **Be gentle with source systems:** few parallel workers, a bounded run time per run, and an eye on the source's own load;
  a long history is loaded over several runs, not in one. *guidance*
- **A notebook reaches a source's API through its connection,** never a password in code: `poldrix.connection(name)`
  `.query(...)` for a database, `.get()` / `.post()` / `.request()` for an HTTP API: Studio adds the credentials and calls
  only that connection's host, and masks the credential where the API repeats it in its answer (as itself, URL-encoded,
  JSON-escaped or in a basic login; a secret under 8 characters isn't sent from code, as it couldn't be masked). *the
  credential stays out of the notebook's code and requests: enforced; masking an answer: best effort*
- **A long load can stop anywhere and run again:** it keeps a watermark of what it finished, written last (an extract log,
  or `lh.batch` below); on start it removes what an unfinished run left, and it upserts by key or rebuilds derived tables
  in full, so a rerun never counts twice. A run due while the last is still going is skipped by default (the pipeline's
  "When a run is still going"), so no lock file is needed. That covers runs of one pipeline: different pipelines that
  write the same tables are put in order (one starts after the other) or made one pipeline. *guidance; one run of a
  pipeline at a time: enforced by default*
- **Real-time:** the team whose system sends the events owns the eventstream and sinks it into its lakehouse as
  `bronze_<source>`; live views in the eventhouse are that team's, shared as products like any other data. *guidance*

## Building tables (silver and gold)

- **Three-step compute ladder (simplest tool that fits):** *guidance*
  1. **Landing (`bronze_*`):** `Copy data` / `Mirror` (or `For each` + `Copy`) first for databases, REST, SFTP, and
     clean CSV/TSV/Parquet/NDJSON/XLSX — `Copy data` streams multi-GB CSV & Parquet via DuckDB in ~400 MB RAM into
     Iceberg atomically. Use a **lightweight Python + PyIceberg/DuckDB notebook** inside a `pl_bronze_*` pipeline only
     when a source requires decompression (`.zip`/`.gz`), non-standard CSV dialects (`#` comments, fuzzy dates), or
     custom HTTP headers.
  2. **Silver & Gold transforms:** **Materialized lake views (SQL) first, always.** They refresh by dependency and give
     column/table lineage for free. Use a notebook only for what SQL genuinely cannot do (ML, scientific Python, NLP),
     and dataflows or Query Studio for people who don't write code. Pipelines orchestrate: land, refresh, check.
  3. **Apache Spark (`lh.spark()`):** strictly **last resort** — only when a single transform exceeds single-node
     Python/DuckDB memory or needs Spark-specific APIs (Structured Streaming, MLlib).
- **Within your own lakehouse, copy freely between layers:** bronze → silver → gold is the normal flow. *guidance*
- **Another team's data enters your tables through views, not copies** (next section). *checked*
- **Views run as their reader** (`SECURITY INVOKER`), so every reader's own rules hold. *enforced for views made in
  Studio and MCP*
- **A job that writes several tables per batch marks each batch complete last,** and its readers read only complete
  batches: Iceberg commits each table on its own, so another pipeline could otherwise read orders without their
  lines. In a notebook, `with lh.batch("orders", ["bronze_erp.orders", "bronze_erp.order_lines"]) as b:` gives the rows
  an id (`b.tag(df)`), records the batch in `dbo.batch_log` when it ends without an error and, when the next one starts,
  removes the rows a failed batch left; readers keep `batch_id <= lh.last_complete_batch("orders")` (in SQL,
  `max(batch_id)` from the log for that name). Share the log with the tables. It holds when: one writer per batch name at
  a time (its pipeline runs one at a time, the default); writes inside a batch are appends; and a reader takes the last
  complete id once and uses that same id for every table of one read. *guidance*
- **A notebook run has 3.5 GB, and the Spark driver counts in it.** Booting Spark's JVM costs ~1.5 GB RAM and 15–30s
  before reading a single row. When data fits in pandas/DuckDB/Arrow, write directly with PyIceberg (`cat = lh.catalog;
  cat.create_namespace_if_not_exists("bronze_x"); tbl = cat.create_table_if_not_exists("bronze_x.t",
  schema=arrow_table.schema); tbl.overwrite(arrow_table)`) instead of starting Spark; read large tables in slices
  (`scan(row_filter=...)`); free large arrays before writing. A heavy job that genuinely needs more asks for it (the
  pipeline's memory) rather than raising the default for every run. The run page shows peak memory and the cell that
  reached it. *guidance*
- **A model that must keep its versions gets a named environment** (Environment page, `set_environment(name=…)`): locked
  at its first use, so another project's upgrade can't change it. Runs record their data, code and packages by themselves.
- **Pin library versions in the workspace's `requirements.txt`, and state units** where a library's default may change
  (`index.as_unit("ns")` for timestamps): an upgrade then can't change results silently. *guidance*
- **Check results against what must hold:** parts add up to their total, a known total or a known historical value comes
  out right. Write these as quality checks on the table, so every run checks them, not only the first. *guidance*
- **Someone hears when a scheduled pipeline fails.** A new pipeline emails its creator when a run fails (once a day while
  it keeps failing); a team's pipelines may notify the team instead (a webhook), but never nobody. *on by default*

## Sharing and data products

- **Products first.** When another team needs your data, publish a data product (gold, or silver where the owning
  domain thinks detailed rows are fit to share) rather than sharing tables. *guidance; MCP warns*
- **Within a domain, a share and a shortcut are fine.** Sales and Customer Service (one domain) may share tables freely.
  A table read by three or more teams, or leaving the domain, should become a product. *checked: "make this a product"*
- **Across domains, a share needs a reason and an end date** (90 days by default, at most a year, renewable). *enforced*
- **A copy of another team's data needs a reason.** Legitimate reasons: an aggregate above every rule's grain, a
  point-in-time snapshot someone needs, a measured performance need. Record it by dismissing the copy flag with the
  reason. Copies are flagged across domains always, and within a domain when the copy lacks rules its source had.
  *checked*
- **Combining teams' data is a view over their products,** like Customer Service's *Customer 360* over the Sales and
  Finance products, and can itself be offered as a product. *guidance*
- **Before a table is shared outside its team or put in a product,** it has a description (table and columns), an owner
  and a data steward, and its private data is handled (masked, or marked not private). Missing items are warned about and
  recorded on the product's scorecard; the domain's reviewer decides. *checked (warned at publish and on cross-domain
  shares, in Studio and MCP)*
- **Certification:** a product can't go public uncertified (its domain's owners and stewards certify it). Everything
  else may start uncertified: data products, and tables shared or in products, without a certification or endorsement
  show an **Uncertified** badge, and the domain's to-do chases certification where many rely on the data (three or more
  subscribers, a cross-domain share beyond 90 days) after 60 days. *enforced (public); checked (badge, to-do)*
- **Versions:** changes that break consumers are a new major version they opt in to, the old one kept at least 90
  days: removing or renaming a column or table, changing a column's type or its meaning (revenue now excludes tax). Fixes,
  better descriptions and *added* columns or tables reach subscribers automatically (a subscription follows its major's
  newest minor). *enforced*
- **Moving ownership:** a hand-over (`plan_handover` → `hand_over`) moves tables, pipelines and notebooks to the owning
  team and leaves a forwarding name at each old address. Consumers repoint at their own pace; the source workspace's
  admin retires a forwarding name once nothing has used it for 30 days (`plan_retire_forwarding` →
  `retire_forwarding`; `put_back_forwarding` undoes it). *guidance; the plan checks use: enforced*
- **Putting a lakehouse's layout right:** a schema move (`plan_schema_move` → `move_to_schema`) moves tables to the
  schema of their layer within the lakehouse: tables are renamed (their history stays), lake views and views made again
  there, and rules, quality, shares, roles and data products follow; each old name forwards, as after a hand-over, and
  the items, dataflows and views naming it are rewritten. Move a schema whole: then mirrors landing in it, `CREATE
  SCHEMA` and names built in code (`lakehouse.schema.{name}`) follow too, and the empty schema goes when its old names are
  retired. A table an eventhouse sink writes moves once its sink is made at the new place.

## Security and rules

- **Write a rule once:** on the table, or on the product's semantic model (product rules, which hold for every subscriber).
  *enforced where written*
- **Name groups, not people.** Without a company identity provider, a domain's groups are kept in Studio: any member of
  the domain's workspaces may propose a change, a domain owner or steward approves it, nobody approves their own. With an
  identity provider (SCIM / OpenID Connect) the groups come from there. *enforced*
- **Builders see full data; their tables must carry the masks.** Contributors, admins and the workspace identity are
  exempt from row and column rules (as in Fabric), so they can build. A table they write from masked columns without the
  mask is flagged like a copy. *checked*
- **Never work around a refusal** by reading another path, a copy or an older layer. Ask the owner (`explain_access`
  names them). *guidance*

## Governance

- **Studio is the system of record:** descriptions, owners and stewards, glossary terms, certification, contracts.
- **Read meaning before writing it:** a table's description, its glossary terms and the semantic model before naming a
  measure or documenting a table. *guidance*
- **A data contract on every table a product publishes** (the columns and types promised). *guidance*
- **A best-practice score** per workspace and domain (workspace Settings › Domain › *Best-practice score*; a domain's
  page; MCP `best_practice_score`): shared tables ready, copies without a reason, products certified, forwarding names
  past 30 days, landing pipelines with a quality step (also when a notebook or script does the landing; copies into
  Files only don't count), product tables with a contract, lakehouse and schema names by
  layer, item name prefixes. Each check is the share of what passes; the score is their mean. The page
  lists what to fix first, the worst check on top, by name, each linked to where it's fixed. *checked*
- **This guide** is in Studio too (Data Governance › *Best practices*, `/best-practices`).

## Data quality

- **Landings end with a quality step** (warn mode). *guidance*
- **Every check is a % correct against a target;** the warranty of a product uses its tables' checks. *enforced*

## Semantic models, reports, data agents and apps

- **Measures are defined once, in a semantic model.** Reports, data agents and apps read a model where one exists (a
  product's model for another team's data); gold tables directly only for detail lists or where no model exists.
  *guidance*
- **Reports run as the viewer,** so rules hold. *enforced*
- **Choose the chart by the question it answers (Native Reports):** *guidance*
  - **One headline figure:** a big number (`big_number_total`, or `big_number` with sparkline/target), stating the period.
  - **Change over time:** a line or area chart (`echarts_timeseries_line`, `echarts_area`), adding vertical event
    `reference_lines` to mark inflection points directly on the chart. Prefer side-by-side charts for unrelated measures;
    use a dual-axis **`combo`** chart (Bar + Line) only when pairing a volume bar with its derived rate or percentage on
    the same X axis, with both axes explicitly titled and formatted.
  - **Parts of a whole (adding up to 100%):** stacked bars (`echarts_timeseries_bar` with `stack: "Stack"` or
    `"percent"`), one bar per period.
  - **Before/after or range comparison across items:** a horizontal dumbbell chart (`echarts_timeseries_bar` with
    `dumbbell_mode: true`) showing start → end dots and percentage-point/unit deltas.
  - **Ranking of many items:** horizontal bars (`orientation: "horizontal"`), sorted, top N.
  - **Distribution, correlation, or large point clouds (up to 50,000 points):** XY scatter or bubble (`scatter`,
    `scatter_mode: "xy"`, `scatter_raw: true` for ungrouped points), using `canvas_theme: "obsidian"` and lowered
    `point_opacity` for dense starfields with leader-line `annotations`.
  - **When or where patterns cluster (matrix):** a heatmap (`heatmap_v2`) — sequential perceptual ramp (`teal`, `magma`,
    `amber_crimson`) for 0-to-max magnitude, or `diverging` with `heatmap_center` when values diverge above/below a
    baseline (0, average, target).
  - **Exact figures to look up:** a plain table (`table` or `pivot_table_v2`), placed below the charts that tell the
    story.
- **No bars inside table cells** (`"show_cell_bars": false`, the default in Native Reports). Each column scales to its
  own maximum, so 6% and 43% look identical; a figure worth comparing gets its own chart. *guidance*
- **A chart's title says what it shows,** with its unit and period ("Returned orders per month, % of orders shipped"), and a
  caveat sits beside the number it qualifies, on the chart. *guidance*
- **Logic a chart can't hold goes into a view:** "the latest day" as a `*_latest` view rather than a subquery in a
  filter (charts refuse subqueries), a ranking or a band order as a column of the view. *enforced: charts with a
  subquery are refused*
- **Apps are read-only for data.** A button may start an allowed pipeline; writing back goes through the owning team's
  functions. *enforced*

## Writing back to source systems

- **Only the team that owns a source system writes back to it,** through its user data functions or pipelines with the
  shared connection; apps and other teams call those. Writes are audited and safe to run again (idempotent). *guidance*

## Item names

- **Engineering items: prefix by type, then layer and subject:** `pl_bronze_erp_sales` (pipeline), `nb_silver_orders`
  (notebook), `df_silver_customers` (dataflow), `q_gold_revenue_by_month` (saved query), `sm_sales_orders` (semantic
  model), `fn_credit_checks` (functions), `es_bronze_sensors` (eventstream). The layer is there for items that write one.
  Their builders find them by type and layer, and code refers to them by name. *guidance*
- **What people open is named for people:** reports, apps and data agents get a plain name in Title Case words, without
  a type prefix or underscores: *Customer Health* (report), *Call List* (app), *Sales Assistant* (data agent). Their
  names are their headings, so a name says what it's for, not how it's built. *guidance*
- Items can be renamed (lakehouses can't).

## For AI agents

Agents working through the MCP server follow everything above (the MCP tool `best_practices` serves this page, a
section at a time; the server's instructions carry the short version), and:

- **Propose the better way, then do what the person wants.** When a request goes against a practice, explain the
  practice and its why and offer it; if the person still wants their way and the platform allows it, do it and record
  the reason where there's a place for one (a share's reason, a copy flag's dismissal).
- **Act as the person, never around them.** Work within the caller's roles. When a tool refuses or a check stops you,
  say so and name the right path. People decisions stay with people: roles, domain owners and stewards, group members,
  accepting product terms, making data public or private.
- **Plan, show, then do** for every tool with a `plan_*` partner; pass its `plan_id`.
- **Verify with evidence:** compare counts or figures before and after; check that the items reading the data still
  resolve; report the evidence.
- **Prefer what can be undone:** forwarding names, versions and the recycle bin over drops and copies; confirm anything
  destructive.
- **MCP tools warn** when a call goes against a practice, in the answer's `best_practice` (a share of a table that's in a
  data product, SQL writing a table from another team's data, a schema or lakehouse not named by layer, an item without
  its type's prefix), with the better way. Studio's forms don't, on purpose: people get the score and this guide.
  *checked*
