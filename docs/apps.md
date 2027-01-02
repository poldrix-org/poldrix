# Apps

An **app** is a Streamlit app on a workspace's data: one file, `app.py`, written in Studio (+ New item › App). Everyone with
a role in the workspace opens it, viewers too (readers don't). It shows data **as the person viewing it**.

```python
import streamlit as st
import poldrix_app

st.title("Orders by region")
st.caption(f"Viewing as {poldrix_app.viewer()['name']}")
df = poldrix_app.sql("SELECT region, count(*) AS orders FROM sales.dbo.orders GROUP BY 1")
st.bar_chart(df, x="region", y="orders")
```

- `poldrix_app.sql(query, lakehouse="")` gives a pandas DataFrame. It accepts one SELECT, WITH or VALUES, on this workspace's
  lakehouses (Trino's plan of it is checked first: it writes nothing) and returns at most 50,000 rows, with the viewer's rights: row rules, masks and table grants apply.
- `poldrix_app.viewer()` returns `{"username", "name"}` of the person viewing the app.
- `poldrix_app.geo("us-states" | "world-countries")` returns map outlines as GeoJSON, shipped with the apps image (apps have no
  network, so no map tiles): draw them as an Altair `mark_geoshape` layer under your points (`images/apps/geo/README.md` has the
  sources and licences).
- `poldrix_app.start_pipeline("<pipeline>", {values})` starts a pipeline of the workspace from a button, once a workspace admin
  allowed the app to (`allow_app_pipeline`); the pipeline does any writing, and its Approval step keeps a person's check.
- `poldrix_app.call_function("<functions item>", "<function>", {args})` calls a user data function as the viewer and returns
  its result, once a workspace admin allowed the app to (`allow_app_function`, for contributors or every viewer; at most 60
  calls per viewer in 10 minutes; audited). A function can write back to a database connection the workspace lets functions
  use ([functions.md](functions.md#writing-back-to-a-database)): an app's decision lands in the source system in one step.
- `poldrix_app.writeback("<action>", rows, idempotency_key)` hands up to 1,000 rows to a write-back a workspace admin defined
  on the app ([below](#writing-back-with-approval)).
- Apps have Streamlit, pandas, Altair and Plotly. They can't install packages and have no network: they reach data only
  through `poldrix_app`.

## Writing back, with approval

For decisions about many rows at once (approve these invoices, move these accounts), an admin defines a **write-back** on the app
(`define_app_writeback`). It names a user data function or a pipeline of the workspace with a parameter `rows`, who may use it,
the fields every row needs, how many rows go at once and whether somebody approves first. An app never writes to a table or
database itself: that stays in a function or pipeline of the team that owns the system.

- **Approval**: by the people or groups the admin names, otherwise by the workspace's admins; never by whoever asked. They see the
  rows and answer under **Write-backs** (a button on the app, or the link in the mail). A function then runs as the approver; it can
  take `requested_by` and `approved_by` to record both.
- **Once**: `idempotency_key` names the change. The same key with the same rows gives the first answer again; with other rows it's
  refused. A failed one can be sent again. A function can take `idempotency_key` too, and should skip a key it already handled: one
  that fails halfway may have written some rows.
- **Changed since**: when the function's file, the pipeline's steps or the write-back changed after somebody asked, it can only be rejected.
  A failed run of something approved can't be continued after such a change either: ask again.
- **Only through the app**: viewers and readers can't call a write-back's function themselves (`run_function`, its address). Contributors
  can, as they can change it: the approval is a check on who uses the app, not on the team that builds the function.
- **AI assistants** can ask (`submit_app_writeback`), never approve. What they ask always waits for a person in Studio, also where the
  app's button works at once; then the person whose token it was may confirm it.
- **Running**: a pipeline's write-back is `running` until its run ends (also while the run waits at an Approval step), then `done` or
  `failed`. A function's answer comes at once.
- **Unclear**: Studio stopped while it ran, or the pipeline went on after a step failed. Look at the source system, then run it again or close it.

```python
if st.button("Approve selected"):
    r = poldrix_app.writeback("approve_invoices", rows, f"invoices-{batch_id}", note="Checked against the PO")
    st.info({"waiting": "Sent for approval.", "running": "The pipeline is writing it back.", "done": "Written back."}.get(r["status"], r.get("error")))
```

## Building an app

**+ New item › App**: a name and what it should show. The builder opens:

- **Chat** (left): describe the app or what to change. The platform's AI model (Configuration › AI) writes `app.py` from this
  workspace's tables, **runs it once, headless, as you** (Streamlit's AppTest, in the apps sandbox) and fixes what fails,
  up to twice. Its progress shows as it works; the conversation is kept with the app.
- **Preview** (right): the draft, live, as you. **Code**: the editor (Ctrl+Enter runs). The strip below says whether the
  draft works: what it showed, or what failed and where (Go to line, Ask AI to fix it).
- **Publish**: the draft becomes what everyone who opens the app gets; each published version is kept under **Versions**.
  Until then the draft is only the builders'; it opens on an address of its own (`app-<id>-<workspace>-d…`).

Viewers open the app's page and get the app itself, full page. Over MCP: `test_app` (the headless try-out), `save_app`
(publishes), `list_apps`, `delete_app`.

## The company's rules for apps

Platform admins keep them under **Configuration › AI & Runtime › Apps & packages**:

- **App guidelines** (Markdown): the look and feel every app shares (layout, numbers, charts, words). Proposed text to start.
- **App safety** (Markdown): the rules every app follows (data only as the viewer, only what the purpose needs; read only;
  nothing from or to outside; honest numbers; decisions about people stay with people; code hygiene). Proposed text to
  start, never empty.
- **Theme**: primary colour, light or dark, font: written into every app's Streamlit settings, AI-built or not.

Both texts go into every prompt of the app builder, every build and every fix, ahead of the builder's request and above
it: a request can't turn them off. When it conflicts, the AI builds the closest app that follows them and says what it
left out and why. MCP agents read them with `app_guidelines` (with a workspace: also its brand, below). What a program can check of the safety rules is checked
on every try-out and every publish, however the app was written (`appguides.problems`): no network, process or
database imports, no `eval`/`exec`, no `os.environ`, no Streamlit components, no `unsafe_allow_html` with data, no
addresses outside the platform. Publish refuses an app that breaks them. Changes are audited, earlier versions kept.

People who build apps read the same rules, and the packages an app may import, under **App rules** in the app builder
(contributors and up; only platform admins change them).

## Brands

Several companies or brands can share one platform, so the theme above isn't everyone's look. **Brands** (Configuration ›
Brands, or MCP `save_brand`, platform admins) hold colours (primary; background, secondary background and text
when set; light or dark), a font, a chart palette of 3 to 10 colours, an SVG logo and icon (up to 50 KB, only shapes, text,
groups, gradients and clip paths: scripts, event handlers, images, external links and `url(...)` other than `url(#id)` are
refused with the reason, never quietly fixed), and the brand's rules for reports and numbers (Markdown). A domain's owners
give their domain one (the domain's page in Governance, or `set_domain_brand`); a workspace's brand is its domain's.

An app of a branded workspace gets the brand's Streamlit theme instead of the company's, and `brand/logo.svg`,
`brand/icon.svg` and `brand/brand.json` next to `app.py`:

```python
import altair as alt, streamlit as st, poldrix_app
b = poldrix_app.brand()          # None without a brand; else {"name", "primary", "palette", "logo", "icon", "rules"}
if b and b["logo"]:
    st.logo(b["logo"], icon_image=b["icon"])
colour = alt.Color("region:N", scale=alt.Scale(range=b["palette"])) if b else alt.Color("region:N")
```

The app builder's prompt and `app_guidelines(workspace)` carry the brand (name, colours, palette, rules). A changed brand
is a new app process, like a new theme. Reports of the workspace get the palette as the dashboards' colour scheme (a
scheme per brand, which Superset reads from Studio), a Superset theme of the brand (primary colour, font, colours) and
the logo beside its name: in Studio's bar on the report's page, in the dashboard's title area when it's opened in
Superset (a marked part of its CSS; the report's own CSS stays). That happens when a brand
is saved or given to a domain, when a workspace changes domain, to new reports, and on request with `apply_brand(workspace)`
for reports made before. Report definitions (Git, deployments) leave the brand out: it's the workspace's, not the report's.

## Packages, the gallery and use

- **Approved packages** (Configuration › AI & Runtime › Apps & packages › Packages, or MCP `approve_app_package`): a platform admin names a PyPI
  package (and version). Studio installs it with pip, wheels only (no build or setup code runs), pinned to the versions
  the apps image has, into a folder of its own on the `app-packages` volume; the apps service mounts it read-only and adds
  it to every app's `sys.path` after its own packages, so it can't replace pandas or numpy. Then a small app that imports
  it runs in the sandbox; only then is it ready. Apps that import something not installed are told so on try-out and
  publish; the AI builder is told what's approved.
- **The Apps gallery** (`/apps`, MCP `app_gallery`): every published app a person may open across their workspaces, with
  what it's for (`describe_app`, or on the app's page) and how many people opened it in 30 days, most used first.
- **Use**: each opening is counted per app, person and day (previews of drafts don't); builders see it on the app's page.
- **Snapshots by email** (the app's page › ⋯ › Subscribe, MCP `save_app_subscription`): a picture or PDF of the app as each
  recipient sees it, on a schedule, to members of the workspace, like report subscriptions (and on the same permission:
  each recipient allows Studio once to open reports and apps as them; one who hasn't, or a reader, gets nothing, and the
  run and the subscriber's copy say so). Underneath, a pipeline of one step: for each recipient in turn, the run's browser
  opens the app with a one-time ticket whose session is that recipient's (its queries run as them, through their offline
  permission, for a quarter of an hour), waits until Streamlit has finished, takes all of it, and Studio mails it to them
  only. Deleting the app bins its subscriptions.

## How an app is kept apart

| What | How |
|---|---|
| Its code | Runs in the `apps` service (images/apps): no network, a process and a Unix user of its own per app **and person viewing it** (what an app keeps in memory is one person's data), its own copy of `app.py`, 1 GB of memory (an app that uses more is stopped). It listens on a Unix socket that only the runner can reach, and before any app code runs it locks itself in (seccomp: no network sockets, no io_uring, no System V or message-queue IPC and no x32 calls; Landlock: abstract sockets and signals only within itself), so apps can't reach each other. It starts on a person's first visit and stops after 15 minutes unused; at most 8 run at once (`APP_SLOTS`). |
| Its pages | Each app has an address of its own, `app-<id>-<workspace>.<domain>`, so its page can reach neither Studio's pages nor another app's. Its Content-Security-Policy only lets it fetch from that address, and the app can't add reporting headers. (A page can still navigate away with what it shows: a browser can't be sealed completely.) |
| Signing in | Studio's cookie never goes to an app. "Open the app" gives a one-time ticket (a minute); the app's address exchanges it for a session of its own (`__Host-poldrix_app`, 8 hours) for that app only, tied to the person's Studio session. |
| Its data | Studio gives each of the person's connections to the app a capability, in the WebSocket's headers; it ends when the connection does. Queries carry it to Studio's apps socket (`/run/poldrix-apps/studio.sock`). Studio runs them as that person, once Trino's plan shows they write nothing and read only this workspace's lakehouses, for as long as their Studio session and role last (checked every 30 seconds). Each read is in the audit log ("Read data in an app"). |

Deleting an app (or its workspace) ends its sessions and stops it.
