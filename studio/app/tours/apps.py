"""Tour: a data app (Fabric: Apps / the Rayfin SDK).

Our own tour (Fabric's apps are in preview, without a tutorial of their own): a table of sales, a Streamlit app on it made in Studio,
opened on its own address, then made interactive; a row rule shows the point of an app that reads as the person viewing it.
"""
import asyncio
import logging
import time

from .. import db
from ..services import split_sql
from . import LH_SQL, Ctx, Step, Tour, call, has_item, table_rows, workspace_calls

APP, TABLE = "Sales explorer", "sales.orders"
REPS = ("ann", "bob", "chen", "dara")


def data_sql(lh: str) -> str:
    reps = ", ".join(f"'{r}'" for r in REPS)
    return f"""CREATE SCHEMA IF NOT EXISTS {lh}.sales;

CREATE TABLE {lh}.{TABLE} AS
SELECT n AS order_id,
       date_add('day', (n * 13) % 365, DATE '2025-01-01') AS order_date,
       element_at(ARRAY['West', 'East', 'North', 'South'], 1 + n % 4) AS region,
       element_at(ARRAY['Bikes', 'Helmets', 'Jerseys', 'Tires', 'Locks'], 1 + (n * 7) % 5) AS product,
       element_at(ARRAY[{reps}], 1 + (n * 3) % 4) AS sales_rep,
       round(20 + (n * 37) % 480 + (n % 7) * 1.5, 2) AS amount
FROM UNNEST(sequence(1, 2000)) AS t(n)"""


def first_code(lh: str) -> str:
    return f'''import streamlit as st
import poldrix_app                       # the workspace's data, as the person viewing the app

st.title("Sales explorer")
st.caption(f"Hello {{poldrix_app.viewer()['name']}}: this is the data you may see.")

df = poldrix_app.sql("""
    SELECT date_trunc('month', order_date) AS month, region, sum(amount) AS sales
    FROM {lh}.{TABLE} GROUP BY 1, 2 ORDER BY 1""")
st.line_chart(df, x="month", y="sales", color="region")
'''


def second_code(lh: str) -> str:
    return f'''import streamlit as st
import poldrix_app

st.title("Sales explorer")
st.caption(f"Hello {{poldrix_app.viewer()['name']}}: this is the data you may see.")

@st.cache_data(ttl=300)                # (per viewer: each person's data is their own)
def orders(viewer):
    return poldrix_app.sql("SELECT order_date, region, product, sales_rep, amount FROM {lh}.{TABLE}")

df = orders(poldrix_app.viewer()["username"])
regions = st.multiselect("Regions", sorted(df.region.unique()), default=sorted(df.region.unique()))
pick = df[df.region.isin(regions)]

a, b, c = st.columns(3)
a.metric("Sales", f"{{pick.amount.sum():,.0f}}")
b.metric("Orders", f"{{len(pick):,}}")
c.metric("Average order", f"{{pick.amount.mean():,.2f}}" if len(pick) else "–")

st.bar_chart(pick.groupby("product", as_index=False).amount.sum(), x="product", y="amount")
st.dataframe(pick.sort_values("order_date", ascending=False).head(100), hide_index=True)
'''


RULE = [{"people": ["*"], "filter": "sales_rep = {{ username }}"}]
ASK_FIRST = "Sales by month and region from the orders table, as a line per region."
ASK_MORE = ("Add a region filter, the total sales, the number of orders and the average order on top, sales by product as bars, "
            "and the 100 latest orders as a table.")


def _app(ctx: Ctx) -> dict | None:
    from .. import apps
    x = next((a for a in apps.list_for(ctx.pid) if a["name"].lower() == APP.lower()), None) or next(iter(apps.list_for(ctx.pid)), None)
    if x and ctx.state.get("app") != x["id"]:
        ctx.state["app"] = x["id"]
        ctx.save()
    return apps.get(ctx.pid, x["id"]) if x else None


def app_page(ctx: Ctx) -> str:
    return f"/w/{{pid}}/apps/{ctx.state['app']}/edit" if ctx.state.get("app") else "/w/{pid}/apps/new"


async def _draft(ctx: Ctx, code: str) -> int:
    """Into the app's draft (made first when there's no app yet), as the builder's AI or editor would."""
    from .. import apps
    x = _app(ctx)
    n = x["id"] if x else await apps.create(ctx.user, ctx.pid, APP)
    await apps.save_draft(ctx.user, ctx.pid, n, code)
    ctx.state["app"] = n
    ctx.save()
    return n


def _filtered(code: str) -> bool:
    return any(w in (code or "") for w in ("st.multiselect", "st.selectbox", "st.slider", "st.radio", "st.date_input", "st.toggle"))


# ── checks and doing ──────────────────────────────────────────────────────
async def lakehouse_check(ctx: Ctx):
    ok = await has_item(ctx, "lakehouse", ctx.vars["lh"])
    return ok, f"lakehouse {ctx.vars['lh']} {'exists' if ok else 'not created yet'}"


async def lakehouse_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_lakehouse(ctx.pid, ctx.vars["lh"])
    return f"Created {ctx.vars['lh']}."


_making: dict[int, asyncio.Task] = {}


async def data_check(ctx: Ctx):
    n = await table_rows(ctx.vars["lh"], TABLE)
    if n:
        return True, f"{TABLE}: {n:,} orders"
    t = _making.get(ctx.run["id"])
    if t and not t.done():
        return False, f"making {TABLE} (a new lakehouse's SQL endpoint takes up to two minutes to open)…"
    if t and t.exception():
        return False, f"couldn't make {TABLE}: {t.exception()}"
    return False, f"no {TABLE} yet"


async def data_do(ctx: Ctx):
    """In the background: a lakehouse made a moment ago may not answer SQL yet, so it tries again for a few minutes."""
    from .. import mcp_server as m
    from ..services import ApiError

    async def make():
        end = time.time() + 240
        while True:
            try:
                for st in split_sql(data_sql(ctx.vars["lh"])):                  # (a new lakehouse has no schemas: the script makes one)
                    await asyncio.wait_for(m.run_sql(st, lakehouse=ctx.vars["lh"]), 90)
                return None
            except asyncio.TimeoutError:
                logging.getLogger("studio.tours").warning("apps tour %s: CREATE TABLE got no answer in 90 s", ctx.run["id"])
                raise ApiError("The SQL endpoint didn't answer in 90 seconds: try again.") from None
            except ApiError as e:
                if "already exists" in str(e):
                    return None
                if time.time() > end or "getting ready" not in str(e):
                    logging.getLogger("studio.tours").warning("apps tour %s: %s", ctx.run["id"], e)
                    raise
            await asyncio.sleep(10)
    t = _making.get(ctx.run["id"])
    if not t or t.done():
        _making[ctx.run["id"]] = asyncio.create_task(make())
    try:
        await asyncio.wait_for(asyncio.shield(_making[ctx.run["id"]]), 20)
        return f"Made {TABLE} with 2,000 orders."
    except asyncio.TimeoutError:
        return f"Making {TABLE}: the new lakehouse's SQL endpoint is still opening…"


async def app_check(ctx: Ctx):
    x = _app(ctx)
    if not x:
        return False, "no app yet"
    code = x["draft"] or x["code"] or ""
    if "poldrix_app.sql" not in code:
        return False, f"app “{x['name']}” doesn't read data with poldrix_app.sql yet"
    if "orders" not in code.lower():
        return False, f"app “{x['name']}” is still on the starter example — wait for AI or paste the code into the Code tab"
    return True, f"app “{x['name']}” reads sales.orders"


async def app_do(ctx: Ctx):
    await _draft(ctx, first_code(ctx.vars["lh"]))
    return f"Wrote “{APP}” into its draft (the AI would have written something like it from the description)."


def _reads(ctx: Ctx) -> int:
    """How often this person's apps read data in the workspace (the audit log: each read is there)."""
    r = db.q("select coalesce(sum(n), 0) as n from audit where project_id=? and sub=? and via='app' and ok=1", ctx.pid, ctx.user.sub)
    return int(r[0]["n"]) if r else 0


async def open_check(ctx: Ctx):
    ok_app, msg = await app_check(ctx)
    if not ok_app:
        return False, msg
    n = _reads(ctx)
    return n > 0, f"the app read data as you {n} time{'s' if n != 1 else ''}" if n else "not opened yet: press ▶ Run or Open draft ↗"


async def open_do(ctx: Ctx):
    """What opening it does, without the browser: the app started, and its data read as you through a viewing session of yours."""
    import secrets
    import time
    from .. import apps
    x = _app(ctx)
    if not x:
        return "Make the app first (the step before)."
    await apps.running({**x, "code": x["draft"] or x["code"], "_draft": True}, ctx.user.sub)       # (the draft: what the preview shows)
    cap = secrets.token_urlsafe(32)
    db.x("insert into app_caps (cap, sid, project_id, app_id, expires) values (?,?,?,?,?)", cap, ctx.user.sid, ctx.pid, x["id"], time.time() + 60)
    try:
        out = await apps.answer({"cap": cap, "sql": f"SELECT count(*) AS orders FROM {ctx.vars['lh']}.{TABLE}"})
    finally:
        db.x("delete from app_caps where cap=?", cap)
    if out.get("error"):
        return out["error"]
    return f"Started the app and read its data as you ({out['rows'][0][0]:,} orders). It's in the Preview."


async def interactive_check(ctx: Ctx):
    x = _app(ctx)
    ok = bool(x) and _filtered(x["draft"] or x["code"])
    return ok, "the draft has a filter" if ok else "the draft has no filter yet"


async def interactive_do(ctx: Ctx):
    await _draft(ctx, second_code(ctx.vars["lh"]))
    return f"Changed the draft of “{APP}”: Run (or reload the preview) to see it."


async def publish_check(ctx: Ctx):
    x = _app(ctx)
    if not x or not x["code"]:
        return False, "not published yet"
    if (x["draft"] or "") != x["code"]:
        return False, "published, but the draft has changes since: Publish again"
    return _filtered(x["code"]), "published: everyone in the workspace gets this version" if _filtered(x["code"]) else "published, but without the filter"


async def publish_do(ctx: Ctx):
    from .. import apps
    x = _app(ctx)
    if not x:
        return "Make the app first."
    await apps.publish(ctx.user, ctx.pid, x["id"])
    return f"Published “{x['name']}”."


async def rule_check(ctx: Ctx):
    from .. import tablesecurity
    s = tablesecurity.get(ctx.pid, ctx.vars["lh"], *TABLE.split("."))
    rows = ((s or {}).get("definition") or {}).get("rows") or []
    ok = any("sales_rep" in (r.get("filter") or "") for r in rows)
    return ok, "viewers see only their own sales" if ok else f"{TABLE} has no row rule yet"


async def rule_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.save_table_security(ctx.vars["lh"], *TABLE.split("."), rows=RULE)
    return f"Viewers of {TABLE} now see only the rows where they're the sales rep."


MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "data": lambda ctx: [call("run_sql", sql=st, lakehouse=ctx.vars["lh"]) for st in split_sql(data_sql(ctx.vars["lh"]))],
    "app": lambda ctx: [call("save_app", workspace=ctx.ws, name=APP, code=first_code(ctx.vars["lh"]))],
    "open": lambda ctx: [call("test_app", workspace=ctx.ws, name=APP)],
    "interactive": lambda ctx: [call("test_app", workspace=ctx.ws, code=second_code(ctx.vars["lh"])),
                                call("save_app", workspace=ctx.ws, name=APP, code=second_code(ctx.vars["lh"]))],
    "publish": lambda ctx: [call("list_apps", workspace=ctx.ws, name=APP)],
    "rule": lambda ctx: [call("save_table_security", lakehouse=ctx.vars["lh"], schema="sales", table="orders", rows=RULE)],
}


TOUR = Tour(
    slug="apps", order=8, level="Core", minutes=15,
    title="Data apps",
    summary="Describe an app and AI builds it on your lakehouse: it writes a Streamlit app, tries it out as you, then changes it as you ask. "
            "Publish it to the workspace; each person sees only the data they may read.",
    fabric_url="https://learn.microsoft.com/en-us/fabric/fundamentals/microsoft-fabric-overview",
    tools=["SQL", "App", "Row rules"],
    lakehouses={"lh": "appsales"}, mcp=MCP,
    intro="A report shows the charts you designed. An <b>app</b> is a small program: filters, numbers, tables, whatever Python and Streamlit can draw. "
          "You write it once; anyone in the workspace opens it, and it reads the data <b>as them</b>.",
    outro="One file of Python became an app for the whole workspace. It runs on an address of its own, with no network, and reads data only through "
          "<code>poldrix_app</code>, as the person viewing it: the row rule you set applies inside the app too. Not here: Fabric's Rayfin SDK (JavaScript apps) and "
          "packages of your own (apps have Streamlit, pandas, Altair and Plotly).",
    steps=[
        Step("workspace", "Your tour workspace", "We made the workspace <b>{ws}</b> for this tour.", where="/w/{pid}", fabric="Create a workspace"),
        Step("lakehouse", "Create a lakehouse", "Create a lakehouse named <code>{lh}</code> for the sales data.", where="/w/{pid}/new/lakehouse",
             highlight='form[action$="/lakehouses"]', snippet="{lh}", snippet_label="Name", check=lakehouse_check, do=lakehouse_do, fabric="New item → Lakehouse"),
        Step("data", "Some sales",
             "Open the lakehouse's <b>SQL</b> pane and run this script: it makes a schema, <code>sales</code>, then 2,000 orders across four regions, each with its "
             "<b>sales rep</b>. The app will read this table.",
             where="/w/{pid}/lh/{lh}?pane=sql&lens=sql", highlight=LH_SQL, snippet=lambda ctx: data_sql(ctx.vars["lh"]), snippet_label="SQL (a script of two statements)",
             check=data_check, do=data_do, fabric="Load data into the lakehouse"),
        Step("app", "Describe the app",
             "<b>+ New item → App</b>. Call it <code>Sales explorer</code> and describe what it should show (below), then <b>Build it</b>.<br>"
             "The AI reads this workspace's tables, writes the app in Python (Streamlit), <b>tries it out as you</b>, fixes what fails, and puts it in "
             "the preview. (Prefer code? Press <b>Start from code</b> and paste the code below into the <b>Code</b> tab.)",
             where=app_page, highlight="#an-name, #an-ask, #an-go, #an-code, #ide-prompt", snippet=lambda ctx: [("Name", APP), ("Description", ASK_FIRST), ("Or the code", first_code(ctx.vars["lh"]))],
             check=app_check, do=app_do, fabric="Create a data app"),
        Step("open", "Look at it",
             "The <b>Preview</b> is the app, live, <b>as you</b>: it reads with your rights. The strip under it says what trying it out showed. "
             "<b>Code</b> has the app.py; change it and press <b>▶ Run</b> (Ctrl+Enter).",
             where=app_page, highlight="#tab-preview, #ide-frame, #ide-problems, #tab-code, #ide-run", check=open_check, do=open_do, fabric="Preview the app"),
        Step("interactive", "Change it by asking",
             "In the chat, ask for more (below) — or paste the code below into the <b>Code</b> tab and press <b>▶ Run</b> (Ctrl+Enter). "
             "<code>st.cache_data</code> keeps each person's data for five minutes, so filters are instant.",
             where=app_page, highlight="#ide-prompt, #ide-send, #tab-code, #ide-run", snippet=lambda ctx: [("Ask", ASK_MORE), ("Or the code", second_code(ctx.vars["lh"]))],
             check=interactive_check, do=interactive_do, fabric="Iterate on the app"),
        Step("publish", "Publish",
             "So far it's a <b>draft</b>: only builders see it, in the preview. <b>Publish</b> gives this version to everyone in the workspace: viewers "
             "open the app's page and get the app itself. Each published version is kept under <b>Versions</b>.",
             where=app_page, highlight="#ide-publish, #ide-versions", check=publish_check, do=publish_do, fabric="Publish and share the app"),
        Step("rule", "Same app, each person's data",
             "Open <code>{lh}.sales.orders</code>, its <b>Security</b> tab, <b>Add a row rule…</b>: pick <b>every viewer</b> under Who, paste <code>sales_rep = {{{{ username }}}}</code>, and press <b>Add</b>.<br>"
             "Now a <b>viewer</b> of this workspace who opens the app sees only their own sales: the app changes nothing, because it reads as them. "
             "You're the workspace's admin, so you still see everything. (To try it, add a colleague under <b>Manage access</b> as a viewer.)",
             where="/w/{pid}/lh/{lh}?schema=sales&table=orders", highlight='[data-tab="security"], [data-opens="#security-row"], #security-row button[type="submit"]',
             snippet=lambda ctx: "sales_rep = {{ username }}", snippet_label="Row filter", check=rule_check, do=rule_do, fabric="Row-level security (OneLake security roles)"),
    ],
)
