# Query Studio

Query Studio is the query editor in Studio. A saved query, a lakehouse's **SQL** pane and a dataflow all open in it. You
can build the same query in three views:

- **Visual**: steps as blocks, no SQL needed.
- **SQL**: Trino SQL in a code editor. The line under it gives the query more or less room: drag it, or use the arrow keys
  on it; double-click puts it back. The browser remembers the height.
- **✦ Ask**: describe a change in words and check the proposed steps before anything changes.

All three edit one query. Switching views keeps it: Visual → SQL shows the steps' SQL, and SQL → Visual reads the SQL
back into steps. Whatever the steps can't express stays SQL, word for word. You can edit the SQL and come back to the
steps.

Everything runs in the SQL engine as you, so your row rules and column masks apply everywhere: in results, profiles,
previews and plans.

## The SQL view

- Highlighting and completion: table names (`schema.table`) and their columns, with types.
- **Ctrl+Enter** runs the statement at the cursor, or the selection. **Ctrl+Shift+Enter** runs everything.
  **Run** runs the selection, or everything when nothing is selected.
- **Stop** cancels the statements still running.
- **Format** (Shift+Alt+F) lays the SQL out. Statements it can't read stay as they were, and so do Poldrix's own:
  `EXEC`, materialized lake views and `{{ parameters }}`.
- **Plan** shows how the engine runs the statement: what it reads (each table with the filters it hands to the table,
  estimated rows, data files and stored bytes) and the plan as a tree, the result at the top.
- **✦ Ask** opens a box above the query that writes, explains and fixes SQL; after a failed run **✦ Fix the error** stands on
  Run's line. The rows come right under the query. **Recent queries** lists your history.
- A saved query beside a **table list**: tables and views with their columns, *Certified* and *Promoted* badges,
  descriptions on hover, and what the table rules mask for you. Click a name to put it in the SQL.

The eventhouse's editor has the same code editor (streaming SQL), without Visual, profiles or plans.

## Results

- Click a column name to sort; type in **Find in these rows** to filter them; **Copy** gives the rows as tab-separated
  text (paste into Excel); **Show 2,000 rows** runs the query again for more (10,000 at most here: download for more).
- **Profiles**: each column header shows the share of rows that have a value, how many values are distinct, and a
  histogram (numbers) or the most frequent values (text, dates, true/false). The profile covers the whole result, not
  just the rows on screen. Past a million rows it comes from a sample, says so, and offers **Profile all rows**.
- **Click a bar** to keep only those rows. In Visual this adds a filter step after the selected block. In SQL the filter
  is written around your query as it is: `SELECT * FROM (…your query…) AS r WHERE …`. Further clicks add to that
  `WHERE`, and a sort replaces the `ORDER BY`. The column's **⋯** menu sorts, keeps empty or non-empty rows, and in
  Visual groups by the column or removes it.
- A note above the result says when a row rule shows you only some of a table's rows, and which columns are masked for you.

## The Visual view

A query is a source (a table, or SQL on the lakehouse) and up to 60 steps. Each block shows what it does in words and
**rows in → out**. Click a block to see the rows after it, double-click (or ✎) to change it, and use the **+** on the
line between two blocks, or **+ Step** at the end, to add one.

Steps: filter (conditions, or a SQL condition), keep or remove columns, rename, change a type, new column (an
expression), fill empty values, replace values, sort, keep top rows, remove duplicates, group (count, count distinct,
sum, avg, min, max, an aggregate expression, or a semantic model's **measure**), join, append, pivot, unpivot, split a
column, and a **SQL step**: a SELECT that reads the step before as `input`, kept as written, for anything the other
steps can't do (window functions, for example).

On a block you can:
- **◉ / ○** switch a step off. It is kept but skipped, which helps when you need to see what it does.
- **← / →** move it.
- **✕** remove it.

**Joins say what they do to the rows.** A join block shows:
- **unmatched**: rows whose key isn't in the other table. An inner join drops them; a left join leaves their new columns empty.
- **doubled**: rows that come out more than once because their key appears several times in the other table.

Doubled rows are the usual way a total silently doubles. **Fix: one row per key** keeps one row of the other table per
key (`"dedupe": true` on the step).

The block's caption says so ("one row per key").

**Measures**: the table list shows the workspace's semantic model measures. Click one in Visual to add it to the Group
step. A calculated measure's references are written out. Measures over time (`@ytd`) stay in the semantic model.

## Ask

Describe a change ("only customers in the United States, and the average order value per month"). You get the changes
as **+** (add a step), **~** (change one) and **−** (remove one), each with a reason. They're checked against the
columns before they're shown, and nothing changes until you **Accept**.

The AI model is the one set for dataflows (Configuration › AI). It gets the steps and their columns, not the rows.

## Promote

**Promote ▾** turns the query into something that lasts: the steps in Visual, or the selection (or the statement at the
cursor) in SQL. It can make:

- **a view**: reads the tables live, `SECURITY INVOKER`, so each reader sees what they may read.
- **a materialized lake view**: stored, and refreshed as set under the lakehouse's *Lake views*.
- **a table**: the rows as they are now.
- **a dataflow**: these steps with a destination and a schedule. From SQL, the SQL becomes the dataflow's source.
- **a chart on a report**: the query becomes a view, then you pick the chart.
- **a step of a pipeline**: writes a table each run.
- **notebook code**: the steps as PySpark DataFrame code; SQL steps go through `spark.sql`.

## Saved queries

A saved query keeps the view it was saved in. A visual one keeps its steps, and its SQL is made from them, so
`run_saved_query`, `EXEC` and pipelines run it like any other. Git, workspace bundles and **Copy the query…** (in the ⋯ menu) carry the steps. In
a `.sql` file they are the second line, `-- visual: {…}`, above the SQL they make. A new query opens in the view you
used last.

## Schedules

A saved query on a lakehouse can run on a schedule (the **Schedule** card under the editor, saved with the query). Each
run either **runs it as it is**, for queries and procedures that change data (`INSERT`, `MERGE`, `EXEC`), always with its
SQL of the moment, or **writes its result to a table** (one SELECT without parameters), replacing it or adding to it. It
runs as the workspace's pipeline *Query: <name>*, as the workspace identity, so its runs, failures and notifications are
in Monitor. "Only when I run it" removes the schedule. Over MCP: `schedule_query`.

## Dataflows

A dataflow is a visual query with a destination and a schedule. It opens in the same editor: Visual and Ask, the same
blocks and step kinds. One line above them says where it writes and when it runs; **Change** opens the fields. **Show the
rows** shows them after the step you picked; nothing is written. It can also start from a file in Files or a database or
REST connection. Their rows preview from the file, or from the connection's first rows, until the first run stages them.

## Over MCP

- `build_query`: the Visual view without a screen. It returns the steps in words, the columns after each step, the
  first failing step, the SQL, the rows after any step, row counts per step, and unmatched or doubled rows per join.
- `save_query(steps=…)`: saves a visual query.
- `sql_to_steps`: a SELECT as steps.
- `profile_query`: what each column holds.
- `explain_query`: the plan, and what it reads.
- `promote_query`: a view, lake view, table, dataflow, pipeline step or PySpark.

Results that leave the platform follow the private data policy, as `run_sql` does.

## How it fits together

| Piece | Where |
|---|---|
| The steps, compiled into one SQL query (CTEs), each checked against its columns | `studio/app/dataflow.py` |
| Steps ↔ SQL (patterns per CTE; the rest stays SQL) and readable SQL | `studio/app/stepsql.py` |
| The Visual view: words, checks, rows after a step, counts and join diagnostics, Ask | `studio/app/visualquery.py` |
| Format, profiles, a click as SQL, the plan | `studio/app/sqltools.py` |
| Promote and PySpark | `studio/app/querypromote.py` |
| The editor | `studio/app/static/qstudio.js`, `templates/_qstudio.html` (Ace 1.36.5, vendored) |
