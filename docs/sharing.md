# Sharing data between teams: team-owned data and data products

How Poldrix supports teams that own the data they create and publish it to other teams as data products, and how an
organisation gets there from a central team that shares tables with everyone. The practices themselves (who owns what, reference don't copy, products before
shares) are in [best-practices.md](best-practices.md); this page is how the platform supports them. Data products
themselves are in [data-products.md](data-products.md).

Landing data centrally isn't the mistake: one team holding one connection to the ERP is sensible. The mistake is the
landing place also becoming the *owner*, deciding what other teams' facts mean.

## Teams own the data they create

Mostly organisational: every workspace in its domain, each shared table with an owning team, and the platform team
keeping reference data (calendars, geography) and the platform itself. What Studio adds: a hand-over moves tables to
the team that owns them without breaking anything (below), and the demand map shows who owns what and who reads it.

## A hand-over that breaks nothing

A hand-over moves chosen tables of one lakehouse, with the items that build them, into another workspace's lakehouse
(the page **Hand-over**, linked from Deployment pipelines; MCP `plan_handover`, `hand_over`, `list_handovers`).

1. **Plan** (read-only, shown first): the tables; the items that write them (from lineage, plus any named); tables those
   items read that stay behind (they get table shortcuts in the target, so unqualified names keep resolving, and a
   share when they're in another workspace); items writing tables outside the move (refused: move them too, or split);
   every consumer (shares, shortcuts pointing at a moved table, other workspaces' items naming it in full); what's
   carried (row and column rules, quality checks, descriptions, owners, glossary terms, certification, contracts,
   private-data findings); rules that name people who aren't in the target workspace (they'd stop matching).
2. **Apply**, as a person who administers both workspaces:
   - make the tables in the target (same columns and partitioning) and copy the rows (`INSERT … SELECT`);
   - move Studio's records keyed by the table to the new name;
   - share the new table with every workspace the old one was shared with (a hand-over keeps existing reach: no new
     reason asked); re-point every table shortcut that read the old table (consumers keep their names);
   - drop the old table (restorable from the dropped tables) and leave a **forwarding shortcut** at its name, for the
     source workspace's own items;
   - move the items (their text definitions, lakehouse names rewritten), with their schedules; the source's go to the
     recycle bin;
   - optionally rewrite other workspaces' items that name the old table in full, each shown as a diff first.
3. A **hand-over record** per move: what moved where, when, by whom; forwarding shortcuts listed until retired.

A forwarding shortcut is a view in the source's catalog, which other workspaces can't load. That's why consumers'
shortcuts are re-pointed and their full-name references rewritten rather than forwarded. A moved table starts a new
history: the old snapshots stay with the dropped table, restorable. Old names are retired with
`plan_retire_forwarding` / `retire_forwarding` once nothing uses them.

## One connection, landing per team

- **Shared connections:** a connection (database, REST, SFTP, S3) can be *made usable* by other workspaces by its
  workspace's admins. They use it by name in Copy jobs, Copy steps and mirrors; the secret never leaves the owner's
  workspace (it's released to the using workspace's pipeline runs, as for its own). The owner sees who uses it and can
  stop it; the user's list marks it *shared by …*.
- **Mirrors pick tables:** a mirror takes an optional table list (all tables of the schema when empty), so a team
  mirrors only its slice of the source.

Where: a connection's ⋯ menu on the Connections page shares it and stops it (the page also shows which pipelines, copy jobs and mirrors use each connection, and
their last run, and offers Delete only for one that isn't in use), MCP `share_connection` / `unshare_connection`, `list_connections` with
`used_by` and the connections shared in; a mirror's `tables` list in the Studio form, the step editor and `create_mirror`.

### Taking care of the source system

The database behind a connection usually runs a business process. Two things keep analytics from getting in its way:

- **Every query says who asks.** Its text starts with a comment, `/* poldrix user=ann item=pipeline:pl_bronze_erp ws=Sales
  run=1a2b3c4d */`, so whoever looks after the database sees in its own query list where a slow one comes from. Runs
  say the same in their session's name (Postgres `application_name`, SQL Server's program name), because a Postgres copy
  shows there as `FETCH` while it reads. So does a mirror that follows the change log (MySQL `program_name`).
- **Limits per connection** (workspace admins; Connections page, or MCP `set_connection_limits`): queries at once, over
  people, functions and all runs together (the next one waits); seconds and rows per query; and closed hours in the platform's
  time zone, when nothing is asked of it. A copy that would read more than the limit fails and says so: it's never cut
  short. Queries from code return at most that many rows, and say there were more.

A new database connection starts with 4 queries at once, 15 minutes and 10 million rows per query: raise them for a large
first load. Connections made before 2027.01 have no limits until someone sets them. Limits count for the workspaces a
connection is shared with too. Following a change log isn't limited, as it doesn't query the tables; the first full copy is.

## Data products before table shares

Data products ([data-products.md](data-products.md)) carry several tables, a semantic model, versions, a warranty and
subscriptions. Plain table shares stay possible, within limits:

- **Share policy:** a share across domains (the table's domain, else its workspace's, against the other workspace's)
  needs a **reason** and an **end date** (90 days by default; renewable by the sharing workspace's admins). Within a
  domain no reason is asked. Two workspaces both without a domain count as one domain. Ended shares are taken back by
  the hourly reconcile, both sides see it coming 14 days ahead in their governance to-do, and ended shares stay listed
  for 30 days.
- **Make this a product:** the governance to-do and the share list flag a table shared with three or more workspaces,
  and every cross-domain share, with a link to draft a product from it.
- **Hand-overs and subscriptions** keep their own shares (`by` = hand-over / data product) outside the policy.

Where: MCP `share_table(s)` with `reason` and `until`, `renew_share`; a table's Security tab and the governance to-do.

## Start from what consumers need: the demand map

For a lakehouse (or a workspace, or a domain), the demand map lists every table other workspaces read, with who reads
it, which columns they use and how they join it, measures rebuilt in several workspaces, and candidate products a
table's owner can open as a product draft. See [demand-map.md](demand-map.md).

## Views, not copies, across teams

- **A product may contain views** (in its lakehouse, `SECURITY INVOKER`): a customer overview as a view over the Sales,
  Finance and Logistics products it subscribes to.
- **A product's own views run as its workspace:** a version's views are `SECURITY DEFINER`, owned by the producing
  workspace's identity, and a subscription grants the subscribing workspace those views only, never the tables
  underneath. The tables' row and column rules are restated on the views by column lineage and applied per reader; a
  view whose rules can't be restated isn't published. See
  [data-products.md](data-products.md#who-reads-what-the-view-is-the-boundary).
- **Built on products:** a product whose views read other products records them as its *upstream*. Subscribing to it
  asks for subscriptions to its upstream products too (their terms, their owners' approval: each owner decides who uses
  their product); ending an upstream subscription warns that the downstream one stops working.
- **Copies flagged:** a table written (pipeline, notebook, dataflow, copy) from another domain's data (a shared table, a
  shortcut to one, or a product's views) gets a governance to-do: *copied from another team's data: rules and freshness
  don't follow; use a view*, with the source named. The owner can dismiss it with a reason (an aggregate above every
  rule's grain, say). MCP `dismiss_copy_flag`.
- Spark can't read for people limited by rules: they read through Trino (SQL, `%%sql` in a notebook).

## Rules on meaning

Row rules and masks can be written on a product's semantic model and are compiled down to every table of the product
through its relationships: a rule on `customer.sales_territory` filters `fact_sales` through `customer_id`. They are
stored with each table's own rules, and both hold. Every refusal says which rule and who owns it. MCP
`save_product_rules`, `get_product_rules`, `explain_access`.

## A landing carries its source's rules

When a team lands its own copy of a source table that another lakehouse already lands with row or column rules (the same
server, database and query), the Copy step's target gets those rules too, before its first row is written. Only what
means the same in the new workspace is carried: masks, filters and the groups they name; a target with rules of its own
keeps them.
