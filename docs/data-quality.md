# Data quality

Checks on a table say what its data must keep: no empty keys, amounts in range, every order line's customer in the
customer table, totals that match the ledger. Every check, however complex, gives one number: **% correct**, the share
of what it looked at that passed, with its history. Failures are tied to the table's owner, the pipelines that write it
and the data products and reports that read it.

Where: a table's **Quality** tab, the workspace's **Data quality** page, **Data Governance › Data quality** (every
domain's score and the rule templates), a data product's scorecard, and MCP (`suggest_quality_checks`,
`preview_quality_check`, `save_quality_checks`, `run_quality_checks`, `list_quality`, `quality_scores`, ...;
[mcp.md](mcp.md), the skill's reference for each kind's JSON). Governance around it (owners, stewards, the to-do):
[governance.md](governance.md).

## Every check is a population and a test

- **The population** is what is counted: a table's rows (optionally filtered with `where`), the groups of a column, the
  keys of two datasets, or the rows of any query.
- **The test** passes or fails each of them.
- **% correct** = passed ÷ in scope. Empty values (NULL) are out of scope, except for "No empty values", which tests
  exactly that. A check with nothing in scope says "no data", never 0 % or 100 %.
- Each check has a **target** (the % that must pass; 100 by default, or *learned*, below), a **severity** (`fail`:
  alerts, opens an incident and fails a pipeline's quality step; `warn`: shown only), a **dimension** (completeness,
  validity, uniqueness, consistency, accuracy or timeliness; each kind has a default) and a **weight** (low, medium,
  high).
- `slice` (a column) shows the % per value of that column, so the failures' source stands out.

## Kinds of check

| Kind | Passes when |
|---|---|
| No empty values (`not_null`) | the column or expression isn't empty |
| Unique (`unique`) | the key occurs once |
| In range (`range`) | the number or date lies between the bounds |
| Matches a pattern (`pattern`), One of a list (`in_list`) | the value fits |
| A rule on each row (`rule`) | an expression holds (`ship_date >= order_date`) |
| A rule on each group (`group_rule`) | a condition over a group holds (order lines add up to the order's total) |
| Found in another table (`reference`) | the key is in the other table (referential integrity) |
| Matches another dataset (`reconcile`) | the key is on both sides and the compared columns agree, within a tolerance; the other side can be a lakehouse table or a query on a connection's database |
| Totals match (`aggregate`) | per group, the totals of both sides differ by at most the tolerance |
| A rule over a query (`query_rule`) | a condition holds for each row of any query (several tables, joins) |
| Fresh (`fresh`) | the table (or a timestamp column) changed within the hours given; its % is the share of runs on time over 30 days |
| Row count (`volume`) | the rows, or the rows added, lie within a band; without one it learns what's usual |
| SQL: rows that fail (`sql`) | the query returns no rows; with a `population` query it has a % too, without one only a count |
| SQL: total and passed (`ratio`) | as the query says (`total`, `passed`) |

SQL in a check reads only the workspace's own lakehouses, read-only, and is checked when it's saved and before each
run.

## Building checks

- **Preview before saving**: a check can be tried on the live data first: its %, the slices and up to 20 failing rows.
- **AI drafts**: describe the rule in words ("every invoice has a customer and totals match the ledger per day") or let
  it look at the table's columns and samples; each draft is measured on the data before it's offered, and nothing is
  saved until a person accepts it. Which model does this: [ai-models.md](ai-models.md).
- **Templates**: a check written once with `{column}` in it, applied to every column linked to a glossary term, every
  table of a domain (or the ones with a named column), or columns picked by hand. New columns and tables get the check
  within ten minutes. Platform admins make templates; a domain's owners and stewards make their domain's.
- **Contracts**: a table's checks can be exported and imported as the quality section of an Open Data Contract
  Standard (ODCS v3) document.

## Running them

Checks run on the table's schedule, by hand, or as a pipeline's **quality** step. A quality step fails when a `fail`
check fails, never fails in `warn` mode, and in **quarantine** mode first moves the rows failing the row checks (no
empty values, range, pattern, list, rule) to `<table>_quarantine`, with the check and the time, and checks again.

Each run keeps, per check: in scope, passed, the % and the table's Iceberg snapshot at that moment. Results are kept
400 days, at most 400 runs per check.

## Failing rows

Failing rows aren't copied anywhere. **Show failing rows** reads the table as it was at that run (Iceberg time travel to
the run's snapshot), as the person asking, so their own row and column rules hold. If table maintenance has expired
that snapshot, the rows failing now are shown instead. On the page the table's key comes first, then the check's own
column in red, then the columns it's worked out from (where a lake view says so), then the rest; tools get the table's own
order. Checks over other datasets or queries (`reconcile`, `aggregate`,
`query_rule`, `sql`) keep a sample of up to 100 failing rows with the run, readable by the workspace's
writers.

## Picklist drift

`drift` watches a column with a small set of values (a stage, a status). It fails when a value turns up that wasn't there
before, or when a value's share of the rows drops by more than `max_drop_pct` (default 50). What's expected is the list you
give (`expected`), or else every value seen in runs that passed; the shares are those of the last run that passed. An empty
or failing run changes neither.

The result everyone reads says how many values, not which: those are kept with the run for the workspace's writers. When
they're fine, a writer chooses **These values are fine** (over MCP: `act_on_quality_incident` with `accept_values`): they
are expected from then on, and the table is checked again. A list you wrote stays as you wrote it; the accepted values are
kept beside it, for writers only.

Comparing with a connection's database reads at most 100,000 rows of each side; for bigger tables compare totals per
group (`aggregate`).

## Scores

- **A table** shows "n of m checks pass" and a **quality score**: its checks' %, weighted (high 3, medium 2, low 1).
  Rows of different checks are never pooled.
- **A check that can't run** (its query reads a schema that was renamed) says nothing of the data: it's shown as "can't
  run" with the reason, left out of the "checks pass" count, and corrected in place with **Repair it** on the table's
  Quality tab, which checks the query, keeps the check's history and looks again. A serious one still alerts.
- **Workspaces, domains and data products** average their tables' scores (each table once), with the tables that are
  clean, the checks passing, the score per dimension, the lowest tables and a 30-day trend. The platform's overview names each domain's lowest table.
- A data product's warranty can promise a minimum score ([data-products.md](data-products.md)).

## Learned targets

A check's target can be **learned**: the lower edge of what's usual for it (the median of its last 30 runs less four
robust deviations, at least half a point). It passes while it learns, for its first five runs. `volume` learns its band
the same way. The workspace's Data quality page lists checks whose last % fell below their usual, even when they still
meet their target.

## Incidents

Incidents are built so they can't pile up:

- **Only `fail` checks open one**; warnings show on the quality pages and nothing more.
- **At most one open incident per table**: the table's other failing checks join it. When a table it's written from
  (lineage) has an open incident, its failures join that one as *affected* instead.
- **It closes itself** when every check in it has passed two runs in a row ("recovered", with how long it took). A
  failure within 7 days of closing reopens it.
- **Accepted**: the owner can mark it known and accepted until a date, with a note; it leaves the to-do and comes back
  when the date passes or a check's % gets worse than when it was accepted.
- **Who**: the table's owner, else its steward, else the workspace's admins. They get a mail when it opens (or comes
  back) and one daily digest of what's still open, not a mail per run. Incidents are also in the governance to-do.

- **Who is affected**: the incident's page lists what reads the table (data products, reports, semantic models, data
  agents, lake views and tables written from it) and who owns each, of the workspaces you're in; the rest is only
  counted. **Tell their owners** shows who would get a mail and sends it once you confirm. Without email, **Copy a message
  for them** copies the failing checks and the items, to paste in a chat.
- **What to do** is at the top of the incident's page: explain why it fails (writers), make it yours, accept it until a
  date. The workspace's Quality page shows each table's open incident in its row; closed ones are folded under the list.

**Why it fails** (`explain_quality_failure`) says since which run a check fails, where the failures concentrate (by
slice), what writes the table and how its sources' checks do, and what reads it downstream.

## Limits

- No warning band on a target: a `warn` check does that job.
- Checks measure the whole population every run; there is no "only rows added since the last run" scope.
- At most 50 checks per table.

## The line above what people read

A report, an app, a data agent and a scorecard say above their content what the data is like: the day it runs to and any
failing check on the tables they read, with a link to the checks (`dataline.py`).

- The day comes from a *fresh* check on a date column, from its last run. Of several tables it's the one furthest behind,
  named. Without such a check there's no date.
- A person can close the warning for themselves. It comes back when the problem changes: another check, a new incident,
  clearly worse, or late again after it was on time.
- A report's tables are its charts' datasets, a scorecard's and an agent's those of their semantic models (and the agent's
  own), an app's the ones its code names as `lakehouse.schema.table`.
- It covers only tables in the reader's own workspaces, and tables shared with the workspace. Tables without checks are counted.
