# Data products

At a glance:

- A **data product** is a named set of tables of one lakehouse, with an owner, a warranty and acceptable-use terms.
- A workspace drafts it; the domain's owners or stewards review and publish it.
- Each major.minor version is a set of views with exactly that version's columns. A subscription follows its major: a
  new minor (which only adds) moves it along by itself.
- Other workspaces subscribe to a version; the owner approves (a public product needs no approval; only a product its
  domain certified can be public).
- Studio measures the warranty every 10 minutes, retires old versions on their date and keeps a scorecard.

**Data Products** (in the menu, next to Data Governance) is where a domain publishes data for other teams:
data products. A data product is a named set of tables with an owner, a warranty from its domain, and terms for
acceptable use. Code: `products.py` (drafts, review, versions), `productsubs.py` (subscriptions),
`productwarranty.py` (the warranty, measured), `productlife.py` (deprecation, retirement, moves) and
`productscore.py` (the scorecard) and `productmigrate.py` (moving subscribers' items to another version).

A product's page has who certified it and until when under its name, its description, what it's built on and, when
someone waits for access, a line with the button, above tabs (the address keeps the open tab, as on a table's or a
domain's page): **About** (what's in it: each table with its first columns, and the measures; then warranty, acceptable
use, what moved since the last major, who published the version), **Tables** (each table's view to query and its
columns), **Use it** (your workspace's subscriptions, and subscribing), **Versions** (lifecycle, the draft and its
review), **Scorecard**, **Subscribers** (for those who decide, with the requests waiting), and **Settings** (handing it
to another owner; removing it, for platform admins). A product never published shows its draft alone.

Where to start a product: the **demand map** ([demand-map.md](demand-map.md); Governance › Demand map, MCP
`demand_map`) shows what other workspaces read of a lakehouse's tables (columns, joins, measures they rebuild) and
groups the tables they use together into candidate products, each with a button that opens a draft with them ticked.

## Two governance teams, one base

| | Data Governance ([governance.md](governance.md)) | Data Products |
|---|---|---|
| Question | Is all our data **safe and correct**? | Which **products** do we offer, what do they promise, who uses them? |
| Covers | Privacy, row and column rules, quality checks, the glossary, certification | Products, their owners, warranty and terms, versions and lifecycle, access, adoption |
| Roles | Domain owner, domain steward, data steward | Product owner; the domain's owners and stewards as reviewers; consumers (subscribing workspaces) |
| Unit | A table (or an item) | A product: a named bundle of tables, optionally with a semantic model |

Each hub has its own landing page and to-do list, so neither team wades through the other's chores. Both sit on the
same per-table base: certification, contracts, quality checks, lineage, private-data detection, shortcuts.

**Data Governance has no gate on products.** Product owners decide alone; Data Governance's masking and row rules still
apply underneath every product, wherever a consumer reads it.

## Who does what

- **Product owner** (whoever drafts the product, until handed over): runs it, states its warranty and terms, publishes
  new versions, answers access requests, deprecates old versions, and gets the warranty mails.
- **Domain owners and stewards**: review drafts and publish them under the domain's name (a domain owner may publish
  their own draft, shown as *published without review*). Domain owners can also answer requests, end subscriptions,
  move retirement dates, and act as owner when the owner has left.
- **Consumers**: a workspace subscribes; a person in it (who may write there) accepts the terms on its behalf and is
  recorded. Its admins get the deprecation and retirement mail; anyone there can opt in to warranty mail.
- **Agents** find and use products the same way, over MCP.

## What a product has

- **Tables of one lakehouse**: its tables, table shortcuts (another workspace's table comes in that way), and its views
  (see *Products built on views* below: a view may read the views of products the workspace subscribes to). Tick a
  table for all its columns, or open it and tick the columns the product promises (picked, never typed; over MCP, the
  `columns` list is checked against the table's). One table per name: a product shows its tables by name.
- **A description**: what it holds and who it's for.
- **A warranty**, stated by its owner and **measured** (see *The warranty, measured* below): how fresh, the quality
  checks it keeps or a minimum quality score, who supports it and how quickly they answer.
- **Acceptable-use terms**: text, plus tags (*Internal use only*, *No export*, *No external AI*, *No re-sharing*).
  Tags are recorded with the terms, not enforced.
- **Optionally a semantic model** of its workspace, whose tables are all among the product's (see *Semantic-model
  products* below).
- **Its domain**: its workspace's. The domain warrants the product, so a workspace must be in a domain before its
  product can go to review.

## Drafting, review, publishing

1. **Draft**: anyone who may write in the workspace: Data Products › **New data product**, or MCP
   `save_product_draft`. Whoever drafts it is its owner.
2. **Send to review** (`submit_product`). It needs tables, a description and terms. Changing a draft in review sends
   it back to draft, so a reviewer never publishes something they didn't see.
3. **Review**: the domain's owners and stewards see it under **Waiting for your review** (and a count in the menu).
   They **publish** it, or **send it back** with what to change (`review_product`). Whoever sent it can't review it.
4. **A domain owner's own draft** (they changed or sent it last) can be published at once: the version then says
   **published without review**, with who and when.

**Readiness** (a warning, never a block): before a table goes in a product, it has a description, an owner, a data
steward, and its private data handled (masked by a column rule, or marked not private). The draft's page lists the
tables that fall short (**Not ready to share yet**; MCP `get_product`'s `draft.not_ready`), publishing says it again
(`review_product`'s `warning`), and the scorecard keeps it. The reviewer decides. The same warning comes with a table
share across domains ([governance.md](governance.md)).

## Versions

Each publish makes a version, numbered major.minor.patch from what changed since the last one:

| Changed | Version |
|---|---|
| A table or column gone, or a column's type changed | a new **major** (2.0.0) |
| A table or column added | a new **minor** (1.1.0) |
| Nothing a query could notice: description, warranty, terms, tags | a **patch** (1.0.1) |

**A major version says how to move to it.** Before a new major goes to review, its owner says, under **What changed**
on the draft (MCP `save_product_draft` `changes`; `get_product`'s `draft.what_changed` lists what needs saying, with
likely names), what became of each table and column the latest version has and the draft doesn't:

| Said | For example | Subscribers' items get |
|---|---|---|
| **renamed to** a column (or table) the new version adds | `phone` → `phone_number` | `phone_number AS phone` |
| **made from** an expression over the new version's columns | `delivery_address` → `concat_ws(', ', address_line_1, city, postal_code)` | the expression, `AS delivery_address` |
| **removed**, with what to use instead | `fax`: *we stopped faxing; use email* | nothing: the item is listed, with the note, to change by hand |

**Made from** opens a builder, so nobody has to type SQL. Studio compares up to 20 rows of both versions and suggests the
answer when it finds one (columns joined with text, a column times a number, two columns added, subtracted, multiplied or
divided, or just another name). Change it with **Combine columns** (click columns and the text between them; a column
without a value is left out, with its separator), **Calculate** (`quantity * unit_price`; the result keeps the old column's
type) or, with AI on, **Describe in words** (the model gets the columns' names and types, no values). The preview shows old
and new values side by side, what differs first. The SQL stays under **Advanced**, to read or to type yourself; nothing is
kept until **Save what changed**. Comparing needs a column that is unique in both versions, such as an id, and the old
values still readable: in the old version's view, or in the table as it was when that version was published.

The version keeps it (the product page's **Moving from 1.x**), and moving subscribers' items is worked out from it
(below). A type change needs nothing said: the column is still there.

A major or minor version is a set of views, one per table, in the lakehouse's schema `product_<slug>`:

```sql
SELECT * FROM sales_lh.product_sales_orders.orders__v1_1
```

Each view has exactly that version's columns, over the tables as they are now (the data keeps flowing; the interface
doesn't change). Older versions' views stay; a patch changes no view. The product page lists every version and who
reviewed it.

### Who reads what: the view is the boundary

A version's views **run as the producing workspace** (`SECURITY DEFINER`, made and owned by the workspace's identity),
as in Snowflake, Databricks or BigQuery: a subscribing workspace is granted the views, never the tables underneath. Its
people can't read the tables, nor the columns and rows the product leaves out (`productdefiner.py`).

- **The tables' rules still hold per reader.** Inside the view, the tables are read as the workspace (whom its own rules
  don't limit), so Studio puts the rules of what the view reads **on the view itself**, column by column, and the engine
  applies them to each reader: a column masked on the table (`redact` except the group *Customer care*) shows masked
  through the product's view for every subscriber outside *Customer care*; a row rule (`region = 'north'` for the group
  *North*) shows each subscriber the rows their groups give. They follow the tables' rules within the minute when the
  admins change them (the product page and `explain_access` name the table whose rule it is).
- **The product's own rules** (on its model, below) are put on its views as well. Both hold: a row must pass both, and a
  mask of either applies (the stricter wins).
- **A view whose rules can't be restated isn't published** (strict; the refusal says what to change): a masked column the
  view computes with (in an expression, a `WHERE`, a `JOIN`, `GROUP BY`, `DISTINCT`: the workspace would compute with the
  raw values), a row rule on a column the product doesn't show as it is (add it, unchanged), and a row rule on a table
  the view aggregates (other than by the rule's columns), puts through a window function, `LIMIT` or a `UNION`, or reads
  in a sub-query (the workspace would compute from rows the reader may not see). Make such a result a table of its own
  (a pipeline), or take the rule off.
- **Rules changed later** that the view can't carry (the table's admins mask a column the view computes with) close the
  view: nobody the rules limit sees a row until the owner changes it. Whoever saves the rule is told, and the product page
  and the governance to-do list it. Never silently open.
- **It needs the workspace identity**: publishing without one is refused (turn it on in the workspace's settings, or
  `enable_workspace_identity`). Every 10 minutes Studio checks whom each view runs as: one replaced by someone else, or
  owned by an identity since made again, is made again.
- **The private data policy looks at what the view shows** ([governance.md](governance.md)): the private columns of the
  tables underneath that reach the view's columns (as they are, or computed from) with no mask on the view (the tables'
  restated, or the product's). Under `block` granting the view to a subscriber is refused, naming the columns and the
  tables they come from; under `warn` it's granted, said and audited; `off`, nothing. A private column the product leaves
  out, or masks, doesn't count: the tables underneath aren't shared.
- **Only products' views** run as their owner. Every other view (the producer's own views, a subscriber's views in its
  `product_<slug>` schema, anything made in SQL) runs as its reader.
- **Keeping it so.** Every 10 minutes Studio checks that each live version's views run as the workspace's identity and
  makes any that don't again (the identity may not change a view someone else made, so the platform drops it and the
  identity makes it at once; if that fails, the old view is put back as it was). A share marked as made for a
  subscription that no subscription needs any more (one a forwarding name's put-back brought back, say) is taken back;
  a share made for another reason, with its own reason, stays. A version whose views can't run as the workspace (a
  rule that can't be restated) is listed on the product page (**Its views can't all run as the workspace**) and in the
  owner's governance to-do (`governance_todo`'s products, `get_product`'s `access_problems`); its subscriptions keep
  reading the tables underneath, shared whole, until the owner fixes it, and nobody new can subscribe to it.

**Subscriptions follow their major.** A new minor only adds tables and columns, so nothing a subscriber built can break:
within 10 minutes of its publishing, Studio moves every subscription on an older minor of that major to it (its views
are made, the subscriber's saved queries, notebooks, pipelines and agents naming the old views are repointed, the old
views go) and mails the subscribing workspace's admins what was added, and which items to change by hand (reports, apps,
models: Studio lists them). Asking for an older minor subscribes to its major's newest, and a subscription can't move
back to an older minor. A new **major** stays the workspace's choice: it moves when its people do (below), or when the
old major retires.

## Semantic-model products

A product can offer one of its workspace's semantic models (the draft's **Semantic model**; MCP `save_product_draft`
`model`). Every table the model reads must be in the product. Each version keeps its own copy of the model (measures,
dimensions, relationships; draft measures aren't promised), pointed at that version's views and checked against them
when it's published, so a measure that needs a column the version leaves out stops the publish.

The model counts toward the version number: a measure or dimension removed, or its expression changed, is a new
**major**; one added is a **minor**; descriptions and formats are a patch.

A subscribing workspace gets the version's model as a **read-only semantic model** named `<product>_v<major>_<minor>`
(for example `sales_orders_v1_1`) over its own views. Its data agents and scorecards can use it; it can't be edited or
deleted there (copy it into a model of your own to change it). Moving the subscription to another version changes the
copy in place (same model, so agents and scorecards keep it); ending the subscription removes it.

## The warranty, measured

The owner states, in the draft (a change is a patch version):

- **Freshness**, one of two ways:
  - *new data by a time each day* (for example 07:00 in the platform's time zone, every day or weekdays only): after
    each deadline, every table of the product must have changed since the deadline before it;
  - *never older than* N hours: every table's last change is at most N hours old.

  A table's last change is its last commit that isn't a compaction (as the quality checks' *fresh* reads it), or a later
  moment it was confirmed current, since a run that finds nothing new writes nothing:
  - a pipeline's Copy or Mirror step that loaded it successfully (a Mirror step counts for its whole schema);
  - for a materialized lake view, a refresh that found nothing it reads had changed. That counts only as far as what it
    reads in its own lakehouse was current then: a lake view, or a table a pipeline loads. So a load that failed upstream
    still shows. Another team's product it reads is left out (that product's own warranty covers it), and so is a table no
    pipeline loads.

  A table shortcut's is its source's.
- **Quality checks**, picked from the checks on its tables (a table's Quality tab; a shortcut's are its source's). One
  whose last run failed breaks the warranty, and so does one that was removed.
- **A minimum quality score** (`min_score`, a %; set on the product's edit page): the product's quality score (its tables'
  scores averaged, each table once; a table's is its checks' % correct, weighted) below it breaks the warranty. It can
  stand alone or next to picked checks.
- The **interface** is always measured: every published version's columns must still be in the tables with their types.

Studio measures every published product every 10 minutes (or **Measure now** on its page; MCP `measure_product`).
A draft says of each table how many other workspaces read it and how many of its columns, and warns when leaving out a table or
column that is read, or that would make the next version a new major. A search in the **Catalog** also lists the published products
that match and that none of your workspaces has yet, with **Ask for access**.

The product shows **Warranty kept**, or **Degraded** with what's wrong and since when, on its page, in the catalog
and over MCP (`get_product`'s `warranty_status`). A product that promises neither freshness, checks nor a
minimum score says *columns only* in the list. Its page still shows what was measured, marked *not promised* (when its
tables last changed, how many of their checks pass), and offers its editors to promise a freshness.
The list also has **Kept, 30 days** (the share of the last 30 days' measurements that kept the warranty) and **Used by**
(the workspaces with an active subscription).

**Who hears it.** When it becomes degraded, its owner gets one mail, and one more when it keeps its warranty again
(and it's on their list under **Your products need you**). People in a subscribing workspace can ask for the same two
mails: **Mail me if it breaks** on the product's **Use it** tab (MCP `watch_product`).

**When the owner leaves.** When the owner is no longer in the product's workspace, the product says so, the domain's
owners act for it (they get the warranty mails, and can answer requests), and it's on their list until they **hand it
to** someone (MCP `set_product_owner`; the owner can hand it over too). An owner who isn't in the workspaces of their products
finds them together under **Needs you** on the Data Products page: **Ask to join** sends a request to each workspace's admins, who
give them a role or say why not (workspace Settings › Members, *Asking to join*); an owner who also owns the domain can hand
them all over there.

## Using a product in your workspace (subscribing)

The subscriber is a **workspace**. On a product's page, **Use it in your workspace** (or MCP `subscribe_product`):

1. Pick one of your workspaces (where you may write) and its lakehouse, and a version (the latest by default; an
   older major stays possible, and the subscription follows that major's newest minor).
2. Read and **accept the terms** for the workspace: everyone who reads the product there is bound by them. Studio
   records who accepted, when, and which version's terms.
3. **Ask for access**: the product's owner approves or declines (with a reason), and gets a mail. Under the request they see
   who asked, how many people of the workspace would read it, which columns stay masked and which rows stay hidden for them (worked
   out from the version's own rules), and the terms accepted. A **public** product
   needs no approval: accepting the terms is enough. The owner (or the domain's owners) makes a product public or not
   under **Subscribers** (`set_product_public`), once it's certified (below).

### Certification

A product's domain vouches for it: the domain's owners and stewards **certify** it on its page (**Certify…**; MCP
`certify_product`) with why it can be relied on and until when (a year by default). Its owner may **promote** it (an
endorsement, not a certification). A product with neither shows an **Uncertified** badge in the catalog and on its page;
anyone may still subscribe. Only a certified product can be made **public**, and taking certification back makes a
public product ask first again (one whose certification runs out stays public, and is on the domain's to-do). The
domain's owners and stewards find on their to-do (**Your products need you**; MCP `governance_todo`'s `products`) each
product three or more workspaces subscribe to that is still uncertified 60 days after it was first published.

Once active, the product's tables are shared with your workspace (Studio's table sharing: everyone there and its
workspace identity may read them; the private data policy applies), and your lakehouse gets the version's views in
the schema `product_<slug>`:

```sql
SELECT * FROM fin_lh.product_sales_orders.orders__v1_0
```

Patches (fixes, new terms) reach your views; a new minor or major version is yours to move to (subscribe again to it
after ending this one). When a later version changes the terms, the page asks your workspace to **accept the new
terms** (shown, not enforced).

**Left-out columns are locked.** Your workspace is granted the product's views, which run as the producing workspace
(see *Who reads what*): the tables underneath aren't shared with you, so a column or row the product leaves out can't be
read. The masking and row rules of Data Governance hold for each of your readers, through the views.

A product holding a table shortcut can't be subscribed to (see *Limits*); the product page says so. A product built
on other products asks for those too (see *Products built on views*).

**Ending:** your workspace ends its own subscription (or withdraws a request); the product's owner or the domain's
owners can end it too, with a reason that's mailed to your workspace's admins. The views go, and so do the grants (and
any table shares from before the switch) only subscriptions needed (a share a workspace admin made by hand stays).

## Products built on views

A team builds on another team's product with a **view**, not a copy: the other team's rules hold and the data is current
(copies across domains are flagged in Data Governance's to-do: [governance.md](governance.md#copies-flagged)). Such a
view can itself be offered as a product. Customer Service's *Customer 360*, say, is a view in its lakehouse joining the
views of the Sales and Finance products it subscribes to with its own tables:

```sql
CREATE VIEW cs_lh.dbo.customer_360 SECURITY INVOKER AS
SELECT c.customer_id, c.name, o.orders, b.balance, t.open_tickets
FROM cs_lh.product_sales_orders.customers__v1_0 c
JOIN cs_lh.product_sales_orders.order_totals__v1_0 o USING (customer_id)
JOIN cs_lh.product_financial_position.balances__v2_0 b USING (customer_id)
JOIN cs_lh.dbo.tickets_open t USING (customer_id)
```

- **A product may hold views of its lakehouse** (they run as their reader: `SECURITY INVOKER`), picked like tables
  (Studio lists the lakehouse's views; their columns are the view's). A view may read the lakehouse's tables, its other
  views, and the views of products the workspace subscribes to (`product_<slug>` schemas). Not: its own product's views
  (a product isn't built on itself), and not another lakehouse's tables directly (subscribers couldn't be given them:
  read them through a product), nor table shortcuts, nor a view with row or column rules of its own (put them on the
  tables it reads).
- **The product's view puts them in.** A view that runs as its owner can't read a view without one, and the producer's
  own views keep running as their reader, so the version's view holds their SQL, word for word, as sub-queries, down to
  tables and the upstream products' views (themselves running as their workspaces). It's a copy of them as they were:
  when one changes, Studio makes the product's view again within 10 minutes, or, when the change can't hold the rules
  underneath, keeps the last one and lists why for the owner.
- **Its upstream.** Publishing reads the views' SQL (and the views they read, down the chain) and keeps, with the version,
  the products they read: **Built on: Sales orders 1.0, Financial position 2.0** on the product page and `built_on` in
  `get_product` (the draft shows it too).
- **What subscribers are granted.** Studio grants a subscribing workspace (its people and identity, following who's in
  it) `select` on the version's views (Lakekeeper view grants), nothing else. Inside, the upstream products' views are
  read as the producing workspace (Customer Service), through its own subscriptions: their owners' rules hold for it
  (name it in a rule, `workspace:<name>`, to decide what it may pass on), and they're restated on Customer 360's views
  for each reader as well. An upstream product's rule written through its model's relationships (a sub-query over its
  other views) can't be: publishing is refused, naming that product and rule (and a version made before is closed and
  listed), until its owner writes the rule on a column of that table itself.
- **Why subscribers need the upstream too.** Each upstream owner decides who uses their product: so a subscription to
  Customer 360 needs the subscribing workspace's own subscriptions to the products it's built on. So:
- **Subscribing to it asks for the upstream products too.** The request lists them; accepting the product's terms
  accepts theirs (each is on its own page; the subscribe form says so). When the owner approves, Studio asks for the
  subscribing workspace's subscriptions to the upstream products, into the same lakehouse and at the version the views
  read (or reuses the ones the workspace has, in any lakehouse and version: they share the same tables), each answered
  by its own owner (a public one is active at once). The subscription shows **Approved, waiting for the products it's
  built on** until all of those are active, and then becomes active itself (its views made, its grants given). An
  upstream request that's declined leaves it waiting; ending it withdraws it.
- **Ending an upstream subscription** that a downstream one needs is allowed, but warned about (in the answer, and on
  the product page): the downstream subscription's views then fail for the workspace's readers. Data Governance's
  to-do over MCP (`governance_todo`'s `broken_subscriptions`) lists it until the workspace subscribes again or ends it.
- **The warranty** of a view: its interface is the view's columns; its freshness is its stalest input's (the tables
  underneath, the upstream products' too). Quality checks are picked from the tables' as before.

## Rules on the product's model

Row rules and masks can be written once, on the product's semantic model, instead of on each table (MCP
`save_product_rules`, `get_product_rules`; `productrules.py`). The product's owner, its workspace's admins and its domain's
owners set them (they're what its subscribers were promised), not every contributor:

```
rows     [{"name": "Territory", "on": "customers", "people": ["group:Southeast sales"], "filter": "sales_territory = 'Southeast'"}]
columns  [{"name": "No names", "on": "customers", "column": "customer_name", "mask": "redact", "except": ["group:Customer care"]}]
```

A row rule is on one table of the model and holds on every table related to it through the model's (active, many to one)
relationships: a rule on `customers.sales_territory` limits `sales` through `customer_id`
(`customer_id IN (SELECT customer_id FROM … customers WHERE sales_territory = 'Southeast')`), and the tables related to
`sales`, through both. A table the rule can't reach isn't limited by it (`get_product_rules` lists them under
`not_reached`). A mask holds on its own table's column.

People are groups, workspaces, or everyone (`*`): a product's readers are other workspaces' people. A workspace
(`"workspace:WWI Finance"`) means its own identity, which its pipelines and the lake views it refreshes on change run as
(groups hold people only): with Finance's group in a mask's `except`, Finance's people see the column, and with
`workspace:WWI Finance` too, so do the lake views Finance keeps. A person sees the rows of every
rule of the product that's theirs; one in none sees no rows of a limited table. The tables' own rules (set by their
workspace's admins) hold too: both must let a row through. They hold for everyone who reads the tables, so for every
subscriber through the product's views, in SQL, reports, agents and downloads; the product's workspace's contributors
and admins aren't limited.

Every limit is explained: `explain_access(table)` and Query Studio's notice name the rule, the product and its owner,
so whoever sees fewer rows or a masked column knows whom to ask.

## Deprecating, retiring and moving versions

Under **Versions** on the product's page, its owner (or the domain's owners) **deprecates** a version: a retirement
date (after today) and a notice. Another live version must exist, unless the owner says **the product ends with
it** (MCP `ends_product`): then on the date its subscriptions end, and the product, with every version retired, leaves
the catalog (its page stays, marked *Retired*). From then on:

- nobody can subscribe to it (new subscriptions get the newest live version);
- the admins of every workspace subscribing to it are mailed now, two weeks before the date, and two days before;
- the owner can **move the date** later, with a reason subscribers are mailed; every extension is kept, and the
  scorecard counts them.

On the date the version is **retired**: each subscription on it moves to the newest version of the same major that
isn't retired (by contract nothing a query reads is gone, but the views get the new version's names), with a mail to
the workspace's admins; when there's no newer version of that major, the subscription ends as *retired* and the mail
names the version to subscribe to. Then the version's own views go.

A subscribing workspace can **Move** to another live version any time: see *Moving to another version* below.
On retirement, Studio repoints the subscribers' saved queries, notebooks, pipelines and data agents to the new views
itself (within a major only names change); the mail lists anything else that still names the old views.

MCP: `deprecate_product_version`, `extend_product_version`.

## Moving to another version, with what you built on it

A workspace's reports, notebooks and queries name its views (`orders__v1_0`), so moving to another version is more than
new views. On the product's page, under **Use it in your workspace**, **Move…** to a version shows the plan first
(MCP `plan_product_move`; nothing changes):

- **the views**: each old view and its new one, with what the owner said changed;
- **every item in the workspace that names them**: saved queries, notebooks (SQL cells, and SQL in Python strings),
  pipelines (SQL, conditions), lake views, semantic models, data agents, apps and reports (charts' tables and columns), table shortcuts reading the views (a
  workspace switched to the product) and the lakehouse's own views over them (a product built on this one),
  each with its diff and a state: **moves** (repointed), **needs you** (it uses something the new version removed: the
  owner's note says what instead), **check** (worth a look: Python that reads a column by its old name, `SELECT *`
  without some columns).

**Move to 2.0** then makes the new views, rewrites every item as you (notebooks and apps keep a version of each
change, the audit log names the move), and only then drops the old views. The rewrite edits the text in place, so
formatting and comments stay, and keeps old names where they're a result, so what reads the result doesn't notice:

```sql
-- before                                           -- after
SELECT c.phone, delivery_address                    SELECT c.phone_number AS phone, (CONCAT_WS(', ', c.address_line_1, c.city, c.postal_code)) AS delivery_address
FROM fin_lh.product_c360.customers__v1_0 c          FROM fin_lh.product_c360.customers__v2_0 c
```

`SELECT *` over a changed view reads the new one through a subquery that gives the old names. If an item can't be
written, the ones done are put back and nothing moves. If something changed since the plan was shown, the move is
refused and the plan is shown again. Items that need you stop the move, unless you tick **Move anyway** (their other
references still move, and they're listed to change by hand).

**Undo** (next to the subscription; MCP `undo_product_move`) goes back to the old version with the items as they
were, while that version isn't retired. An item changed since the move is left as it is, and listed.

MCP: `plan_product_move`, `move_product_subscription` (`repoint`, `plan_id`, `leave_broken`), `undo_product_move`.

## The scorecard

For product governance (the product's page for its workspace's members and its domain's people; MCP
`product_scorecard`), over the last 30 days:

- **Warranty kept**: the share of measurements that found it kept, how often it broke, how often by its interface;
- **Readiness** (`not_ready`): its tables lacking a description, an owner, a steward, or with private data not handled;
- **Subscribers** per version, and **queries** through its views per workspace (Trino's query log);
- **What's built on it**: reports (Superset datasets on its views), pipelines and notebooks (the queries' source), data
  agents (their tables, or its model's copy); worked out hourly, again when the product's page or scorecard opens (at
  most every 5 minutes, or at once when its views were read since) and when a subscription starts, moves or ends;
  queries count from the product's first version;
- **Quality**: the product's quality score, per dimension, tables clean and checks passing, with a 30-day trend
  (`qualityscores.py`; MCP `quality_scores(product=…)`);
- **Retirement dates moved**, and **unused**: published over 30 days ago with no subscriber and no query, a candidate
  to deprecate.

Per domain (the hub's **Scorecard by domain**): its products together, and **coverage**: of the domain's tables shared
with other workspaces, how many are in a published product (the rest are listed as shared directly).

Data Governance's domain page shows the domain's products read-only: which tables they hold, whether they're public,
their subscribers and warranty.

## Who sees what

- **Published products**: everyone signed in, in the catalog (search by name, description, tag, terms, table or
  column name; filter by domain) and over MCP (`search_products`, `get_product`). Seeing a product shows its columns,
  not its data: reading it takes a subscription.
- **Subscribers**: the product's owner and the domain's owners see every subscription (`list_product_subscriptions`);
  a workspace sees its own.
- **Drafts**: the workspace's members and the domain's owners and stewards.
- A draft never published can be deleted (`delete_product_draft`); a published product is deprecated and retired
  version by version.
- **Platform admins can remove a product altogether** (the product page's **Remove it altogether**, typing its name;
  MCP `purge_product`), for a demo reset or one published by mistake: its active subscriptions end (the workspaces'
  admins get the reason by mail), every version's views go (for good: not into the recycle bin) with the
  `product_<slug>` schemas they were in, its records go, and the name is free again. The audit log
  keeps who and why.

## Limits

- **Spark doesn't read a product's views** (they're SQL views on the SQL endpoint): a notebook
  reads a product with `%%sql` on the Python kernel, or `poldrix.lakehouse("<lakehouse>").sql("SELECT …")` (a pandas
  dataframe), not `spark.sql` / `spark.table`.
- **Products holding a table shortcut** (another workspace's table) can't be subscribed to: the source workspace would
  have to share the table, and Studio doesn't ask it to. The same holds for a product's view that reads a shortcut or
  another lakehouse's table directly.
- **A view's upstream is its views' SQL as published.** A view changed afterwards to read another product (or another
  version) isn't a new version by itself: publish one, so new subscribers are asked for it. Existing subscribers keep
  their upstream subscriptions; they cover any version of an upstream product with the same tables.
- **Upstream requests left behind**: a downstream request that's withdrawn or declined leaves the upstream requests it
  made (the workspace withdraws them, or keeps them).
- **Terms tags are recorded, not enforced** (*No export*, *No external AI*, …), and accepting changed terms is asked
  for, not required.
- **No review of what consumers build** on a product: misuse isn't flagged to the owner.
- **Moving rewrites what Studio can read as SQL.** Python that reads a column by name from a table it loaded without
  SQL (`spark.table(...)["phone"]`) is flagged to check, not rewritten; a chart that filters or aggregates a column now
  made from an expression needs a hand; reports on datasets of their own SQL aren't read. On retirement, Studio (acting
  as nobody) repoints only saved queries, notebooks, pipelines and agents.
- **No question thread on the product**: support is the owner's stated contact and response time.
- **Data Governance's hub shows no privacy status per product** (which product columns are private, and whether they're
  masked).
- **No access requests for single tables**: access to a table outside a product is a share by its workspace's admins.
