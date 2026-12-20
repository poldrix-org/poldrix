# Data apps (Streamlit)

Poldrix's own tutorial, not one of Microsoft's.
Guided tour: **Tours → Data apps** (a workspace of your own, lakehouse `appsales_<suffix>`).

**You build:** a table of 2,000 orders, a Streamlit app on it (a chart, then a region filter, numbers, a chart by product and the latest orders),
opened by everyone in the workspace, and a row rule after which each viewer sees only their own sales, in the same app.

**Agent prompt:**

> On Poldrix, in a new workspace "Data apps tutorial" with lakehouse "appsales", make sales.orders (order_date, region, product, sales_rep, amount),
> then an app "Sales explorer" that charts sales by month and region, with a region filter and totals (try it with test_app before save_app). Then add a row rule so viewers see
> only the rows where they're the sales rep.

## Steps

| # | What you do | In Studio |
|---|---|---|
| 1 | Workspace + lakehouse | New workspace · **+ New item → Lakehouse** `appsales` |
| 2 | Load data | the lakehouse's **SQL** pane: `CREATE SCHEMA sales`, `CREATE TABLE … AS SELECT` (the tour shows the script) |
| 3 | Create an app (describe it) | **+ New item → App** `Sales explorer`, a description → **Build it**: AI writes `app.py`, tries it out as you, puts it in the preview |
| 4 | Preview | the builder's **Preview** (the draft, live, as you) and **Code**; **▶ Run** after changing code |
| 5 | Iterate | ask in the chat: a region filter, numbers on top, a chart by product, the latest orders |
| 6 | Publish and share | **Publish**: everyone with a role in the workspace opens the app's page; earlier versions under **Versions** |
| 7 | Row-level security | the table `sales.orders`, its **Security** tab: a row rule for everyone, `sales_rep = {{ username }}` |

## Notes

The app reads data only through `poldrix_app.sql(...)`, as the person viewing it. So the row rule
in step 7 needs no change to the app: it applies inside the app as it does in SQL and reports.
No AI configured? Paste the tour's code into the **Code** tab instead of describing the app.

## Check it

- `SELECT count(*) FROM sales.orders` → 2,000; 500 orders for each sales rep (`ann`, `bob`, `chen`, `dara`).
- You (an admin of the workspace) still see all 2,000 orders in the app after the row rule: row
  rules limit viewers, not admins, members or contributors.
- A viewer whose username is `ann` sees only her 500 orders, in the app and in SQL. A viewer who is
  none of the four sales reps sees no rows.

## Differences from Fabric

| Fabric | Poldrix |
|---|---|
| Fabric's app SDK: JavaScript/TypeScript apps with app backends | Streamlit apps in Python, one file `app.py` |
| Packages of your choice | Streamlit, pandas, Altair and Plotly (and packages an admin approves); no network |
| The app's own identity and connections | The app reads **as the person viewing it**, read-only, through `poldrix_app.sql`; their row rules and masks apply |
| Shared with people or groups | Everyone with a role in the workspace (viewer, contributor, member, admin); people without a role can't open it |

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/data-apps.md](mcp/data-apps.md).
