# Governance in Studio

Studio is where governance information lives (its system of record): descriptions, owners and stewards, the glossary,
certification and domains. In the menu this area is **Data Governance**, next to **Data Products**
([data-products.md](data-products.md)), which governs products, their warranty, terms, versions and consumers.

Studio keeps governance itself (`studio/app/datagov.py`) because:

- **the people who need it can reach it**: stewards and owners are ordinary workspace members, and there is one
  permission model (workspace roles) instead of a second one in a separate catalog;
- **the rest of governance is in Studio already**: endorsement and tags, quality checks, private-data detection, row and
  column rules, sharing, the audit log, query insights and lineage;
- **workflows need Studio's people, mail and audit log**: certification requests, reminders and a steward's to-do list;
- **one place**: one search, one MCP surface (agents and the data agent read descriptions and the glossary), no sync to
  keep healthy.

## The three roles

| Role | Accountable for | Scope |
|---|---|---|
| **Domain owner** | Which data belongs to a business area (Sales, Finance), who looks after it, and whether it can be trusted | One domain: its workspaces |
| **Domain steward** | Standards across the domain: terms, certification, documentation and quality coverage | One domain |
| **Data steward** | That particular tables are right, explained and safe | The tables they're steward of, in any workspace |

Each role is a responsibility, not a new kind of account. Domain owners and stewards are named on a domain; a data
steward (and a table's owner) is named on a table or item. They read and edit governance information (descriptions,
owners, terms, certification) without being able to read the data, the same way a platform admin sees a workspace
without its data. Access to the data itself stays with workspace roles.

What each role typically does:

- **Domain owner**: watches the domain's health on its Domain page, reassigns tables whose owner left, adds workspaces
  to the domain, names stewards, confirms or renews certifications, sets the domain's private data policy and brand.
- **Domain steward**: works through **Your to-do** (undocumented tables, expiring certifications, failing quality,
  unmasked private data), keeps the glossary, documents columns (with AI drafts), answers certification requests.
- **Data steward**: writes the table's description, contact and column descriptions, keeps its quality checks, points
  people at its lineage, keeps a data contract, asks for certification.

## Who may do what

| Action | Who |
|---|---|
| Make or delete a domain, name its owners | Platform admins |
| Name a domain's stewards, add or remove its workspaces | That domain's owners, platform admins |
| Give one table another domain than its workspace's (data of several business areas in one workspace) | The workspace's admins; taking a table out of a domain also needs that domain's owners (or a platform admin), as for a workspace |
| Choose the domain of a workspace | Its workspace admins (among existing domains); the domain's owners can take it out, and add workspaces they administer |
| Edit description, contact, column descriptions | Workspace writers, the table's owner and steward, the domain's owners and stewards |
| Name a table's owner and steward | Workspace admins, the domain's owners and stewards |
| Certify, or change something certified | Workspace admins, the domain's owners and stewards |
| Ask for certification | The table's owner and steward, workspace contributors |
| Glossary terms | A domain's terms: its owners and stewards; shared terms: platform admins and any domain owner. Linking a term to a column is describing the table: a term of its domain, a shared one, or an approved term of another domain (shown with that domain, which stays its owner; a draft or moved term lets go of the tables it no longer fits) |
| Private data policy | The platform's: platform admins (Configuration › Governance); a domain's (stricter only): its owners |
| Read governance information | Whoever can see the table in the Catalog, plus the domain's owners and stewards |

A domain's people can't pull a workspace into their domain: the workspace's admin chooses it (Settings), or adds it
from the domain page as its admin. Whoever makes a workspace can name its domain right away: that's a proposal, which the domain's
owners confirm or decline on the domain's **Workspaces** tab (they're mailed, and their home page shows it); until then the
workspace is in no domain. Owners and stewards (of a domain, of a table) are picked by name from the platform's people as you
type; only people on the platform can be picked (invited people who haven't signed in yet count). A table's contact may also be
an outside address or a channel (#sales-data). Over MCP they're still named by e-mail address.

## Features

### Domains

- A platform admin makes a domain and names its owners; owners name stewards.
- The domain holds workspaces; a single table can belong to another domain than its workspace's.
- **Domain page**: people, workspaces, the health summary, and a read-only **Data products** panel (which products hold
  the domain's tables, whether they're public, their subscribers and warranty).
- The Catalog has a domain filter. A domain can carry a brand, which its workspaces' apps and reports use.

### Descriptions, owners and stewards

- A table's **Columns** tab (after Preview) holds each column's type, **display name** (a header for people: "Total open" for
  `total_open`; Excel heads its columns so where people choose friendly names, in the add-in and Open in Excel; the column's
  own name stays what SQL, notebooks, contracts and other teams' views use; no two alike, nor another column's own name; it
  travels with the workspace's definitions and a shortcut or product view shows its source's), description, glossary term, how a number column is
  **shown** (dollars $1,235 or $1,234.56, 1,235, 1,234.56, a percentage of a fraction 12.3% or 12%; Excel shows it so through
  the feed, the add-in and Open in Excel; a shortcut and a data product's view take their source's unless they have their own;
  it travels with the workspace's definitions) and private-data mark, the
  AI drafts and the contract (one line: what it promises, who set it and when; **Show the promise** and **Change** open the
  rest) with its schema changes; its **About** tab the table's description, contact, owner and
  steward, domain and endorsement. Both come in one request (`_gov_table.html`, split). The governance page of a table
  (`/governance/t/...`, for people who look after it without opening the data) has the tabs About, Columns,
  Contract and, when something copies data into it, Copied data. Both are read first: About lists the facts, a row each, with
  what's missing on top, and each is changed and saved on its own; **Edit** turns the columns into fields, those without a
  description first. **Next in your to-do** goes on to the next table that needs you. Old `#schema`
  links open the Columns tab.
- Descriptions are also written to the table as SQL comments (`COMMENT ON`), so any SQL tool, and the catalog's sync,
  sees them.
- The Catalog shows owner and description. Find, the Catalog and `search_catalog` also search **by meaning**
  (`meaning.py`): what table names, columns and descriptions mean.
- **AI drafts** (`aidocs.py`): whoever may describe a table can have the AI model draft what's empty (description,
  column descriptions, glossary terms) from names, types and a few sample values read as them (never private columns).
  The **✦ Draft with AI** buttons sit beside the description and the columns' heading (the shared AI button style,
  `button.ai`); drafts wait on the Columns tab, marked AI. The owner or steward (or the domain's people; with neither,
  whoever may describe it) accepts each, edited or not, or rejects it. Accepted drafts are saved as that person's and
  written into the table's comments.
- The data agent reads table descriptions, column descriptions and linked glossary terms as part of what it knows.

### Glossary

- Terms with a definition, synonyms, a domain (or none: shared by all) and a status (draft / approved).
- A column links to a term. A term's page has tabs: **Used in** (the columns linked to it), **Quality rules** (the rule
  templates applied to the term, each with its check's last result per linked column; who may edit the term applies or
  takes one off there) and, for who may edit it, **Settings** (change or delete the term).

### Certification

- Certifying takes a reason and an optional "certified until" date. Expired certifications show as such and are listed.
- **Requests**: owners, stewards and contributors ask (the table's About tab); the domain's owners and stewards or the
  workspace's admins certify or decline with a reason, and the person who asked gets a mail. **Before you certify** lists what's missing
  first (owner, steward, descriptions, quality checks, contract, private data without a mask), then what's in order
  (`readiness.evidence`). It advises; certifying stays possible.
- **Reminders**: each hour, a certification that runs out within 30 days, or ran out, is mailed once to the table's
  owner and steward and the domain's stewards. "Certify again for a year" renews it in one click.
- **Uncertified**: a table others rely on (shared with another workspace, or in a data product) without certification
  or endorsement shows an **Uncertified** badge in the catalog and on its governance page (`get_table_governance`:
  `uncertified`). Data products show it too ([data-products.md](data-products.md#certification)). Starting uncertified
  is fine; where many rely on it, the domain's to-do asks for certification: a table shared with another domain for 60
  days or more, by a share running beyond 90 days (renewed, or given a later end), is listed as "relied on across
  domains, not certified" until it's certified.

### Health and the to-do

- A **health summary** per workspace and per domain: tables, % with description, % with owner, certified (and
  expired), unmasked private data, failing quality, owners who left.
- **Your to-do** on the Data Governance page: what needs you as owner or steward, sorted by how serious each item is
  (unmasked private data by what it holds, the most sensitive kinds first), with
  chips per domain and per issue. One line per table: what it needs, what exactly, and one button for the most pressing thing;
  the tables you own or steward come first, then those of the domains you look after. For an owner whose domains all have a
  steward, the domains' part starts folded, and isn't in the count (the menu, Home and the tab show the same one). A table
  you're asked to certify is under *Waiting for your answer*, and in the list only when something serious is wrong too. Above the tables,
  **Waiting for your answer** lists what other people asked and you can decide, the longest waiting first: certifications,
  access to your products, products to review, changes to groups. The rest of a product's chores stays in Data Products. Failing quality is a table whose checks fail, unless its quality
  incident was accepted until a date. Copies of another team's data (below) are on it too.
  The page lists production's tables: those of workspaces that are an earlier stage of a deployment pipeline wait under
  *Also dev and test*. Tables of one schema that need the same are one line, where you can name an owner or a steward for
  all of them at once, or have their descriptions drafted. That takes the same rights, table by table, and each table gets
  its own entry in the audit log.
- **Readiness**: sharing a table with a workspace in another domain warns (on the Security tab, before and after, and
  in `share_table` / `share_tables` answers' `warning` and `not_ready`) when the table lacks a description, an owner, a
  data steward, or has private data not handled; it's shared all the same.
- **Table shares** (the share policy, [shortcuts.md](shortcuts.md#tables-shared-from-other-workspaces)): a workspace admin
  also sees shares across domains that end within 14 days or ended lately, of their workspace's tables (with *Renew*) or
  shared with their workspace; and *Make these a data product*: tables their workspace shares with three or more workspaces,
  or across domains, each with a link that starts a product draft. Ending shares count in the menu's number; the product
  hints don't (only a hint).

### Copies flagged

A team building on another team's data reads it through a view (a table shortcut, or a data product's views), so the
other team's row and column rules hold and the data is current. A **copy** keeps neither: the rules don't follow it, and
it's as fresh as the last time something wrote it. So Studio flags one (`copyflags.py`): a table written (a pipeline,
notebook, dataflow, Copy step or SQL; what the engines report through OpenLineage, the table's Lineage tab) from **another
domain's data**:

- a table of another workspace (shared with the writer's, or read through a product's views: the engines name the tables
  underneath a view),
- a table shortcut to one (its source's domain),
- a data product's subscription views (`product_<slug>`: the product's domain).

Domains are a table's own (given to it on its governance page) or else its workspace's. Within one domain (and for
data of a workspace in no domain, whose it is can't be told) a copy is flagged only when it **lost rules its source
has**: the source has row rules and the copy none, or a column the source masks is in the copy (by name) without a
mask. That counts within one workspace too (a gold table written from a masked silver one), and it's how tables written
by the people exempt from rules are caught: contributors, admins and the workspace identity see full data so they can
build, and what they write must carry the masks. Carry the rules over (the table's Security tab, `save_table_security`)
and the flag goes by itself.

A flagged table is a to-do item, **Copied data**, naming the source and what was
lost, for the table's domain owners and stewards, its owner and steward, and its workspace's admins (also outside the
domain; MCP `governance_todo`'s `copied_from` and `rules_lost`). Its governance page shows the sources under **Copied
data**, each with what wrote it and the rules it lost. The workspace's admins, the table's owner or
steward, or its domain's people **dismiss** one with a reason (an aggregate above every rule's grain, say): the reason,
who and when stay on the page, and it leaves the to-do. A new source flags it again.

### Data quality

Checks live on each table's Quality tab and on the workspace's Data quality page (`quality.py`; how checks work:
[data-quality.md](data-quality.md)). Every check has a **% correct** (rows passed of rows in scope; NULLs are out
of scope except for "no empty values") against a target %, a dimension (completeness, validity, uniqueness, consistency,
accuracy, timeliness) and a weight. A table shows "n of m checks pass" and a quality score (its checks' %, weighted);
workspaces, domains and data products average their tables (`qualityscores.py`).

- A lakehouse opens on its tables' state (failing checks first, then certified tables; rows and last change as nightly
  maintenance measured them), and a table's heading says how many of its checks fail, next to its endorsement.
- **Data Governance > Data quality**: every domain's score and trend, the lowest first, and **rule templates** (`qualitytemplates.py`): a check
  written once with `{column}`, applied to every column of a glossary term, every table of a domain (or those with a named
  column) or columns by hand. Platform admins make templates; a domain's owners and stewards make their domain's.
- **Incidents** (`qualityincidents.py`): a failing `fail` check opens one, at most one per table; a table written from one
  with an open incident joins it as affected. It closes itself after two passing runs. Owner, else steward, else the
  workspace admins get a mail when it opens and a daily digest; it can be accepted until a date with a note.
- **Why it fails** (`qualityexplain.py`): since which run, where the failures concentrate, what writes the table and what's
  downstream.
- A domain page has tabs: Needs attention, Workspaces, Data products, Quality (its score), Terms, Members (owners,
  stewards, groups) and Settings (its private data policy, brand, name and description). The workspace's Data quality
  page lists checks that fell below their usual.

### Private data policy

`dlp.py`: off, warn or block, for the platform and (stricter) per domain. Under block, a table with unmasked private
columns can't be shared with another workspace, and a result that reads them (by name, or `SELECT *`) can't leave the
platform: downloaded from Studio, exported from Superset (charts, SQL Lab), read by an AI agent over MCP, or by a data agent (its queries' rows go to
the model). A query whose reads can't be told counts as reading every private column of the
workspace; SHOW and DESCRIBE statements (names, no rows) pass, SHOW STATS (a column's lowest and highest values) doesn't.
Warn lets it through and writes it to the audit log. The platform's policy page (Configuration › Platform policy) says how
many tables hold unmasked private columns now, which they are, and what each choice would do to them. Detection and one-click masking are on the workspace's private data scan.

### Data contracts and schema changes

`contracts.py`: the owner promises a table's readers its columns and types. A statement that would break that is stopped
in Studio's SQL editors and MCP `run_sql` until it's run again with `-- break contract`. Every column change is kept in
the table's schema history; a broken contract is mailed to the table's owner and steward and to the owners and stewards
of the tables built from it (lineage).

### Lineage

The table's Lineage tab (`governance.py`) merges what Studio knows itself (lake view dependencies, shortcuts) with
OpenLineage edges, with impact analysis of what reads a table downstream.

### Hand-overs: tables to the team that owns them

A table should belong to the team that creates it. The form lists the chosen lakehouse's tables to tick, with how many other
workspaces read each (names are typed for a lakehouse whose tables you can't list). **Hand over tables** (/handover, linked from Deployment pipelines;
MCP `plan_handover`, `hand_over`) moves chosen tables of a lakehouse, with the pipelines and notebooks that write them
(found from lineage), into another workspace's lakehouse. You administer both workspaces. The plan comes first and
changes nothing: what moves, the consumers it carries over, and what blocks it (an item that also writes other tables, a
table in a data product, a name taken in the target). Handing over:

- copies the rows into a new table of the same columns and partitioning (row counts compared);
- moves the table's row and column rules, quality checks, descriptions, owners, terms, certification, contracts,
  private-data findings and lineage to the new name;
- shares the new table with every workspace the old one was shared with, and re-points table shortcuts to it;
- drops the old table (restorable from the dropped tables) and leaves a forwarding shortcut at its name;
- moves the items with their schedules (the source's go to the recycle bin), with shortcuts for tables they read that stay;
- optionally rewrites other workspaces' items that name the table in full (a shortcut can't forward across workspaces).

**Retiring the old names** (MCP `plan_retire_forwarding`, `retire_forwarding`, `put_back_forwarding`; `forwarding.py`).
The forwarding shortcut, and the share back that lets the old workspace read the moved table, can go once nothing uses
the old name. The plan lists every forwarding name of a lakehouse with what still uses it:
- queries since the hand-over (from their SQL: the history's table list is what the engine read underneath a view);
- lineage, lake views, views and table shortcuts reading it;
- items naming it, in full or as `schema.table` in its own workspace;
- data products holding it.

Names that read a data product's view through the workspace's subscription, with no share behind them, are listed apart
(`product_reads`): they work as that subscription's shortcuts, so what uses them can stay. **Repointing**
(`repoint_forwarding`, dry run first) rewrites the items that name old names to name the moved tables: in full in every
workspace you can write in, and as `schema.table` in the old lakehouse's own workspace; dataflows' sources, joins,
appends and destinations too. When a schema moved whole (every table in it is an old name for one new schema),
`CREATE SCHEMA` of it and table names built from it in code (`f"lakehouse.schema.{name}"`) name the new schema; where it
moved only in part, such code is listed to check by hand. Plan again with `since` = the time you repointed, so earlier
queries don't count. Apps and user data functions read other workspaces' tables only through a shortcut in their own
lakehouse: when the old name is that shortcut, repointing leaves them (`kept`), and the name stays. Spark can't read a
data product's view: a Spark notebook reading a name that now reads one is kept too, until it reads through the SQL
endpoint.

Shortcuts switched to the workspace's own subscription (`switch_to_product`) are old names too: listed, repointed to the
product's view and retired the same way. Views Studio hasn't seen yet (made in SQL) are read from the catalog first, so
none is missed. Retiring the last old names of a schema drops it (not `dbo`, nor a mirror's target).

Names nothing uses are retired. The share back stays when the old workspace reads the moved table by its new name. Each
retirement is recorded and audited (`list_handovers` shows them), and `put_back_forwarding` makes the name and the share
back again.

A moved table starts a new history: its old snapshots stay with the dropped table. Rules that name people who aren't
in the new workspace are pointed out (they'd stop matching: name a group).

### OpenMetadata: an optional copy

The governance catalog (OpenMetadata) is optional. Studio doesn't read governance information from it; its sync sees
Studio's descriptions through the table comments. It is reached through the admins' Tools menu.

## MCP tools

- Tables: `get_table_governance`, `document_table` (description, contact, column descriptions, terms, formats and display names, owner,
  steward), `draft_table_docs`, `list_table_doc_drafts`, `decide_table_docs`, `set_table_domain`.
- Certification: `certify_table` (reason, until), `request_certification`, `answer_certification_request`.
- Domains: `list_domains`, `save_domain`, `delete_domain`, `set_domain_person` (owners, stewards),
  `set_workspace_domain`, `set_domain_brand`.
- Glossary: `search_glossary`, `save_glossary_term`, `delete_glossary_term`.
- Health and to-do: `governance_todo` (also table shares ending and tables to make a data product of: `renew_share`; `copied_from` for copies), `dismiss_copy_flag(table, source, reason)`.
- What other workspaces read, join and compute of a lakehouse's tables, and candidate products: `demand_map`
  (Governance › Demand map, or a domain's tab for its own tables; [demand-map.md](demand-map.md)).
- Private data: `private_data`, `mark_private_column`, `private_data_policy`, `set_private_data_policy`.
- Contracts: `get_table_contract`, `save_table_contract`, `remove_table_contract`.
- Data quality: `quality_scores`, `list_quality_templates`, `save_quality_template`, `apply_quality_template`,
  `remove_quality_template`, `list_quality_incidents`, `act_on_quality_incident` (checks themselves: [mcp.md](mcp.md)).
- Search: `search_catalog` (also by meaning).

Domain owners and stewards use these for their domain's tables without being members (no data).

## Limits

- **No sensitivity labels** (public, internal, confidential, restricted); private-data detection and masks cover it.
- **No health trends**: the health summary shows the present only. Changes made outside Studio aren't in the audit log.
- **No glossary terms on semantic model measures.** Lineage shows one hop at a time.
- **No guided tours per role.**
- Access requests for single tables: see [data-products.md](data-products.md#limits).
