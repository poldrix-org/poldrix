# The demand map

At a glance:

- For a lakehouse (or a workspace, or a domain), every table **other workspaces read**, and how they use it.
- Per table: who reads it, **which columns** each workspace uses, **how they join it**, and the **measures** they compute.
- **Candidate products**: tables the same consumers join together, with their joins and repeated measures, ready to
  start a product draft from.
- Governance › **Demand map**; MCP `demand_map`. Code: `studio/app/demand.py`.

A data product should start from what its consumers do, not from what the owner thinks they need. Studio already keeps
most of it: who reads a table (shares, shortcuts, product subscriptions, the query history, lineage) and the SQL of
what other workspaces built on it (saved queries, notebooks, pipelines, lake views, semantic models, reports). The
demand map reads it together ([sharing.md](sharing.md)).

## What it shows

For each table of the scope that another workspace reads:

| | From |
|---|---|
| **Reach**: shared with, shortcuts in, product views in | `table_shares`, table shortcuts, active product subscriptions |
| **Who reads it**: each workspace, its people, queries (distinct) and runs, last read | the query history, last 90 days (`insights.py`) |
| **Items** by kind (query, notebook, pipeline, lake view, semantic model, report, data agent, app) | the consumers' items, and lineage (writes made from the table) |
| **Columns used**, per workspace; **not used** by anyone | the items' SQL and the history's SQL, parsed (sqlglot) |
| **Joins**: `a.key = b.key`, which workspaces, how often | equalities between two source tables' columns in `ON` and `WHERE`, `USING`, semantic model relationships |
| **Measures**: aggregate or arithmetic expressions over the table's columns | the select lists, semantic model measures, report metrics |

Names are resolved the way the consumer's SQL means them: a consumer's table shortcut and a product's view stand for
the table they read; `schema.table` and a bare table name are read in the item's lakehouse (a saved query's, a pipeline
step's, a notebook's `poldrix.lakehouse("…")`, a lake view's own). A column without its table counts for the one table
of the query that has it (as Studio last saw the tables' columns).

**Measures rebuilt** are the same expression over the same columns in two or more workspaces: normalised (columns by
their table, `a + b` = `b + a`, no aliases, case), so `SUM(f.revenue - f.cost)` and `sum(revenue - cost)` meet.
`revenue - cost` and `cost - revenue` don't, nor `sum(a) - sum(b)` and `sum(a - b)`: they're shown apart.

## Candidate products

A graph of the tables: an edge where two or more workspaces join two tables (one workspace, when only one reads at
all), or where two tables are always read together, in the same statements, by everyone who reads either. Each
connected group is a candidate; a group of more than 8 tables is split at the table whose removal leaves the smallest
parts (typically a shared dimension such as a calendar), and that table goes into each part. A table on its own is a
candidate when three or more workspaces read it (the sharing plan's *make this a product* rule).

Each candidate has its tables, the columns its consumers use (a `*` reads them all), its joins as relationships (the
keys), the measures repeated across workspaces, and its consumers. **Draft a product** opens the product draft page in
the tables' workspace and lakehouse with those tables and columns ticked, a name, and a description listing the
consumers, the joins and the measures; the owner edits it, adds a warranty and terms, and sends it to review as any
draft ([data-products.md](data-products.md)). Relationships and measures are a starting point for the product's
semantic model, not made for you. A candidate over two lakehouses has no button: a product holds one lakehouse's
tables (shortcuts bring the others in).

Tables that are all in a published product already make no candidate: one line above the candidates names them (MCP:
`in_products`), and the table list below says who still reads them directly. A product whose versions are all retired
doesn't count.

## Who sees it

- **Platform admins**: any lakehouse, workspace or domain.
- A **domain's owners and stewards**: their domain, and its workspaces and lakehouses.
- A **workspace's admins**: its lakehouses.

The map is read from the consumers' items by Studio, so it shows only names and counts: which workspaces, which of the
owner's columns, which keys, which expressions over the owner's columns. Never the consumers' data, their SQL as
written, or their own tables (a join with a table outside the scope isn't shown).

## Limits

- **SQL built at run time** (f-strings, string concatenation, dataframe code with no SQL) shows its tables at most; an
  f-string's values become placeholders.
- **Spark reading files directly** (not through the SQL endpoint or a catalog name in SQL) is seen only through lineage,
  when it writes somewhere.
- **CTEs and subqueries** keep their columns, joins and measures inside them; a join between two CTEs, or a measure over
  a CTE's column, isn't followed back to the tables.
- **Reports** are read through the reports service (with a time limit); when it doesn't answer, the map says so, and the
  reports' queries in the history still count.
- **A query attributed** to the workspaces whose lakehouses it touched (and a workspace identity's queries to its
  workspace): a person reading a shared table from the source workspace's own SQL editor counts as the owner's.
- Join direction (which side is "many") isn't worked out: the relationships are pairs of keys.
