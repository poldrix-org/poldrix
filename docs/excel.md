# Excel and Power BI Desktop: the OData feed

Excel can read a lakehouse's tables and a semantic model's measures straight from Poldrix, and refresh them. Power BI Desktop can too.
Each person signs in as themself, so they get exactly what they see in Studio: their row rules, their masked columns.

## Connect Excel
**Use in Excel** in Studio gives the address to copy:
- on a lakehouse (⋯ › *Use in Excel*, or a table's *Use in Excel* button), with a schema picker, and what the private data policy will do to the private columns that aren't masked for you;
- on a semantic model (*Share and export › Use in Excel or Power BI Desktop*), with its views' feed, and a picker that builds a question's address as you tick measures and fields.

1. **Make a token.** In Studio: your name › **Access tokens** › *New token*. Copy it: it's shown once.
2. **Connect.** In Excel: **Data › Get Data › From Other Sources › From OData Feed**. Paste a feed's address (below).
3. **Sign in.** When asked how to sign in, choose **Basic**: any user name, and the token as the password. Excel keeps it for
   that address, on this computer. Choosing the address's first part (`https://<your Poldrix>/`) makes it count for every feed.
4. **Pick tables.** The Navigator lists the feed's tables. *Load* puts them on a sheet, *Transform Data* opens Power Query first.
   **Data › Refresh All** reads them again.

Power BI Desktop works the same way: **Get Data › OData feed**.

## Open in Excel (a workbook)
Next to each address, **Open in Excel** gives a small workbook (`.xlsx`) with the Power Query queries already in it, one sheet
per table: one table, a schema's tables (at most 50), a model's views, or the question you've ticked. It holds no rows. When it
opens, Excel asks to **Enable Content**, then to sign in (Basic and a token, as in step 3; once per computer), and fills the
sheets; **Data › Refresh All** reads them again. It's made for Excel for Windows. Sharing the file shares no data: whoever
opens it signs in as themself.

The workbook's address is the feed's with `/odata-workbook/` in place of `/odata/` (`?sets=orders,customers` for some tables);
MCP `excel_feed` gives it as `workbook`.

## The feeds

| Address | What's in it |
|---|---|
| `https://<your Poldrix>/odata/lakehouses/<lakehouse>/<schema>/` | The tables and views of one schema of a lakehouse that you may read (one layer: `gold_core`, a product's `product_<slug>`). |
| `https://<your Poldrix>/odata/models/<workspace id>/<model>/` | A semantic model's views: the questions its makers saved (measures by fields). |
| `https://<your Poldrix>/odata/models/<workspace id>/<model>/measures/revenue,margin/by/customers.region,month/` | Any question of a model: these measures, by these fields. One table, `result`. Leave out `by/…` for the totals; `revenue@ytd`, `@py`, `@yoy` work as in the model. |

- The workspace id is in the workspace's address in Studio (`/w/<id>`).
- MCP `excel_feed` gives a feed's address, and checks the model's measure names.
- **Measures are worked out by Poldrix**, defined once in the model, never again in Excel.
- **Filtering on a field the question is grouped by keeps them right.** For example, revenue and average order by region and month, filtered on one region, is exactly that region's numbers per month.
- **Totals over a field need a question without it**, not a sum in Excel: an average or a ratio doesn't add up.

## What it follows
- **Your access.** The feed runs as the token's person. Their row rules and masks hold, and tables they can't read aren't listed.
- **The downloads switch.** What Excel gets leaves the platform, so it's a download. With *Download query results* turned off (Configuration › Tenant settings), the feed's rows are refused. Its list of tables and their columns still answer.
- **The private data policy.**
  - Under *block*, rows that hold unmasked private columns are refused, saying which. Leave those columns out (Power Query's *Choose Columns* is done by Poldrix), or mask them.
  - Under *warn*, they go, and the feed says so.
- **The audit log.** Every read is in it, under *Excel (OData)*: who, which table or question, how many rows, the filter.
- **Your token.** Revoking it (Access tokens) stops every workbook that uses it. So does disabling the person.

## What Power Query hands to Poldrix
- **Done by Poldrix (in Trino), never ignored:**
  - choosing columns (`$select`);
  - filtering rows (`$filter`): comparisons, `and`/`or`/`not`, arithmetic, `contains`, `startswith`, `endswith`, `tolower`, `toupper`, `trim`, `length`, `year`, `month`, `day`, `hour`, `minute`, `second`, `in`;
  - sorting (`$orderby`), keeping the first rows (`$top`), skipping some (`$skip`), and counting (`$count`).
- **Refused** with a message: what it can't do (`$expand`, `$apply`, other functions). Power Query then shows the error; nothing is silently wrong.
- **Pages:** rows come in pages of 50,000. Power Query reads them all, and more than one page is read in a fixed order.
- **Most rows:** a feed stops at 1,000,000 rows with an error that says to filter. Filter in Power Query, ask a smaller question of a model, or make a gold table for it.
- **`_row`:** every table has an extra column, `_row`, the row's number in the result (OData wants a key). Remove it in Power Query if you like.
- **Types:**
  - Trino's types become Excel's. Timestamps without a time zone arrive as UTC.
  - Lists, maps and JSON arrive as JSON text.
  - A column name that isn't a plain name gets `_` for the odd characters (`odd col$` → `odd_col_`).

## When it doesn't work

| What Excel says | Why |
|---|---|
| Access to the resource is forbidden / 401 | The password isn't a current token: make a new one. A user name is needed, but any will do. |
| 403 … downloads | The downloads switch is off: ask a platform admin. |
| 403 … private data policy | The rows hold unmasked private columns: leave them out, or ask the table's owner to mask them. |
| 404 … no lakehouse / no schema | The address has a typo, or you have no role in that workspace. |
| 400 … stops at 1,000,000 rows | Filter first. |
| 501 … isn't supported | A Power Query step the feed can't do: do it after loading, or split the step. |

## The Poldrix add-in for Excel
A panel in Excel (**Data › Poldrix**) and a formula. Studio serves all of it; the page **/excel-addin** (also linked from *Use in Excel*)
has its manifest and how to install it: for yourself (**Home › Add-ins › More Add-ins › My Add-ins › Upload My Add-in**), or for
everyone (Microsoft 365 admin center › Settings › Integrated apps › Upload custom apps).

- **Sign in** opens a Studio window (Office's dialog): it makes a personal access token named *Excel add-in* (90 days), listed and
  revocable under Access tokens; **Sign out** in the panel revokes it.
- **Find** data products first (published ones: domain, owner, version, certified by whom and until when, whether its warranty is
  kept), then tables and semantic models you can see, with description, owner, steward, certification, quality checks, rows,
  last change, and what limits you (row rules, masked columns: `explain_access`). A product one of your workspaces subscribes to
  opens on its views (insert them, with your own rules) and *Ask its model* (the workspace's copy of the product's model); one
  it doesn't subscribe to shows its tables and a link to it in Studio, where a workspace admin subscribes and accepts its terms.
- **Insert** a table, a model's view or a question (ticked measures by fields) at the selection or in a new sheet: an Excel table,
  typed (dates are dates, text stays text), up to 100,000 rows (more: *Open in Excel*). A model's measures come in their format
  (*Shown as* in the model: $1,235, 12.3%, 1,234.5), and so do a table's number columns (*Shown as* on its Columns tab, set by
  whoever describes it; a shortcut or a data product's view shows its source's), which the feed's `$metadata` says in the OData Measures vocabulary
  (`Measures.ISOCurrency`, `Measures.Unit` "%", `Measures.Scale`). **Refresh all** reads every one again in place, formats included.
- **Headers** are the columns' **display names** where the table has them (*Friendly column names*, ticked unless you untick it;
  each inserted table keeps its choice when refreshed); the feed says them as `Common.Label` (SAP's Common vocabulary) and keeps
  the columns' own names, which Power BI and other tools build on. *Open in Excel* heads them so too, with a `Table.RenameColumns`
  step in its query (`?heads=technical` on its link: by their own names).
- **`=POLDRIX.MEASURE(model, measure, filters…)`**: one measure, worked out by Poldrix, filtered:
  `=POLDRIX.MEASURE("Sales/sm_sales", "revenue", "customers.region=West", "month>=2026-01-01")`. The model is `"<workspace>/<model>"`, or its
  name alone when it's the only one by that name you can see; filters are `field=value` (or `<>`, `>`, `>=`, `<`, `<=`, `in a|b`);
  `revenue@ytd` and the other times work as in the model. The number comes in the measure's format ($1,234,568), where Excel
  takes data types from add-ins (Microsoft 365); elsewhere it's the plain number.

Rows reach Excel through the OData feed, so they're downloads (the switch, the private data policy, the audit log). A measure's
value is one number, as an agent's answer is.

## Limits
- **Excel's "Organizational account"** (signing in with Microsoft Entra ID instead of a token): not supported.
- **Office SSO** (Entra) in the add-in, and a Teams app: not supported.
- **Live PivotTables** (Excel's connected PivotTables speak XMLA/MDX, which Poldrix doesn't serve).
