# Shortcuts

Fabric's OneLake shortcuts: data that lives elsewhere, shown in a lakehouse as its own, without
copying. Code: `studio/app/shortcuts.py`.

## Table shortcuts

**+ New item › Shortcut** (or MCP `create_shortcut`): `<lakehouse>.<schema>.<name>` reads
`<source lakehouse>.<schema>.<table>` live.

| Reads it | How |
|---|---|
| SQL endpoint, saved queries, reports | Trino, as an Iceberg view (`SECURITY INVOKER`: readers need their own access to the source) |
| Spark in notebooks and pipelines | the same view carries a Spark SQL version next to Trino's; `poldrix` registers every lakehouse you can see as a Spark catalog, so `spark.table("shortcuts.orders")` and `spark.sql(...)` resolve the source |

A Trino-only shortcut view (`SELECT * FROM "a"."b"."c"`) gets its Spark version when Studio starts. PyIceberg (`lh.catalog.load_table`) doesn't read views:
read the source table, or use Spark / SQL.

## Files shortcuts

Lakehouse › **Files** › **New shortcut** (or MCP `create_files_shortcut`): a folder under Files/
that shows a folder elsewhere. Read-only (write to the source); **Remove shortcut** never touches
the source.

| Points to | Who can read | How |
|---|---|---|
| a folder of another lakehouse | each reader with their own access to the source lakehouse (as OneLake shortcuts) | Studio resolves the path (Files browser, Load to table, MCP); notebooks' Files credentials also read the source folder and `poldrix` maps `Files/<shortcut>/…` there (`spark.read.csv("Files/landing/x.csv")`, `lh.files()`, `lh.fs.open(lh.file_key("landing/x.csv"))`) |
| an S3 bucket / prefix, through an **S3 connection** (Connections › type S3: endpoint host, region, access key, secret key) | everyone who can read this lakehouse | SeaweedFS remote storage: the bucket is mounted into the lakehouse's Files, files are fetched on first read and cached; the keys stay on the server. New files in the bucket appear after a sync (Studio every 15 minutes, or **Sync now**) |

S3 endpoints on **private addresses** (a MinIO or NAS on the LAN) need two things: a platform admin allows the
S3 server's host and port under **Configuration › Gateway**, and the storage servers' own guard is switched off with
`SEAWEED_REMOTE_ALLOW_PRIVATE=true` in `.env` (compose passes it to `seaweed-filer`, `seaweed-s3` and `seaweed-volume`;
redeploying restarts storage). Studio then lets a shortcut use only the gateway's servers. A plain-http bucket is mounted at the address Studio
checked, not its name, so DNS can't point the storage servers elsewhere later; an https bucket keeps its name (its
certificate is checked), and its address is checked again before each sync. With the switch on, the storage servers'
guard is off for every private address: keep it off unless a LAN bucket is needed. Public cloud buckets need nothing.

## A workspace's Shortcuts page

A workspace's item list shows its shortcuts as **one Shortcuts item** ("37 into wwi_sales"), not a row each (department
workspaces have dozens). Its page (`/w/<workspace>/shortcuts`) lists every shortcut grouped by where it points (source
workspace › lakehouse, or S3 connection › bucket), with its kind, who made it and when, and whether it still works **for you**
(shortcuts read with each reader's own access): *OK*; *Stale* (the source's columns changed: **Heal** makes it again, as the
workspace identity when it has one — reading it through SQL heals it too); *Not shared* (another workspace's table that isn't
shared with this one any more); *Not readable*; *Source gone*; *Broken* (the shortcut's own view was dropped outside Studio).
The states are checked after the page opens (catalog reads only, 8 at a time, at most 5 seconds each) and kept for 10 minutes;
**Check now** checks again. Filter by source, kind, status or text; **Remove** one, or choose several. Opening a shortcut goes to
its table or folder in its lakehouse, and Studio's search still finds each shortcut by its table's or folder's name. MCP:
`get_workspace` lists the one item; `list_shortcuts(lakehouse, check=true)` has each with its state.

Studio shows shortcuts in the lakehouse explorer (as tables and folders), and also gathers a workspace's in one place, to
see what no longer works.

## Tables shared from other workspaces

A workspace admin can share a table, read-only, with other workspaces: the table's **Security** tab › *Shared with other workspaces*.
Everyone in those workspaces, and their pipelines, may then read that one table (nothing else of the workspace), and **New shortcut**
offers it under *Shared with this workspace*. The table's row and column rules hold for them as for its own viewers. People who join
or leave the other workspace get or lose access with it (right away when done in Studio, within 10 minutes otherwise). *Stop sharing*
takes the access back; shortcuts to the table there then stop working. MCP: `share_table`, `unshare_table`, `list_shared_tables`; `share_tables` shares a list of tables (or a whole schema) and, with `shortcut_into`, makes the shortcuts in a lakehouse of the other workspace in the same call.

**The share policy.** A share *across domains* (the table's domain, its own or else its workspace's, isn't the other
workspace's domain) needs a **reason** and an **end date**: 90 days ahead unless you choose, at most a year. The share form
asks for both when you pick a workspace marked *(another domain)*. Within a domain, and between two workspaces that are both
in no domain, no reason is asked and an end date is optional. The sharing workspace's admins **renew** a share (a new end
date, the reason kept or changed; audited); the day after its end date the hourly check ends it: the access is taken back as
with *Stop sharing*, and the share stays listed as *Ended lately* for 30 days, on both sides. Both workspaces' admins see a
share ending within 14 days, or ended lately, in their **governance to-do** (the owner with *Renew*). Shares that a
data product subscription or a hand-over makes are outside the policy. MCP: `share_table` / `share_tables` take `reason` and
`until` (an ISO date); `renew_share`; `list_shared_tables` shows each share's policy, reason, end date and whether it ends soon.

**Make this a data product.** A table shared with three or more workspaces, or across domains, is flagged on its Security tab
and in its workspace admins' governance to-do, with a link that starts a data product draft with that table ticked
(`list_shared_tables`' `make_a_product`, `governance_todo`). Only a hint: nothing is changed or removed by itself.

A semantic model or data agent in the other workspace can use the shared table through such a shortcut, or name it directly
(`<lakehouse>.<schema>.<table>` of the workspace that shared it; checked against the shares when saved, read as the person who asks,
so a share that ends stops it there). Read it with SQL, reports, agents and
pipelines' SQL steps there. Spark notebooks there read it too (`spark.table("<lakehouse>.<schema>.<table>")`, or the shortcut),
when it has no row or column rules: with rules it stays SQL-only (Spark reads the files, which can't hold rules).
A share is for the very table shared: when it's dropped and made anew (or its lakehouse is deleted), the share is suspended and an
admin shares the new one again.
