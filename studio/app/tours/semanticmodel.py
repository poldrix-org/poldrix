"""Tour: Microsoft's training lab "Design a semantic model for scale" (DP-600).

https://microsoftlearning.github.io/mslearn-fabric/Instructions/Labs/15-design-semantic-model-scale.html
A star schema made by a notebook, then a semantic model on it: relationships (one of them inactive), measures, measures made of
measures, time calculations (Fabric: a calculation group), sales by ship date (Fabric: USERELATIONSHIP), published as views and
used in a report. DAX becomes Trino SQL expressions; the notebook is our own, with the lab's tables and columns.
"""
from . import (Ctx, Step, Tour, add_charts, call, chart_calls, has_item, nb_cells, notebook_exists, report_has_charts, run_notebook_bg, run_state,
               table_rows, workspace_calls, write_notebook)

NB, MODEL, REPORT, SCHEMA = "Create sales data", "sales_model", "Sales model", "model"
TABLES = ("factsales", "dimdate", "dimproduct", "dimcustomer")

CODE_DIMS = '''# The dimension tables: every day of three years, ten products, eight customers
import random
from datetime import date, timedelta
import pandas as pd

days = [date(2022, 1, 1) + timedelta(days=n) for n in range(1096)]
dates = pd.DataFrame({"DateKey": [int(d.strftime("%Y%m%d")) for d in days], "FullDate": days, "Year": [d.year for d in days],
                      "Quarter": [(d.month + 2) // 3 for d in days], "Month": [d.month for d in days],
                      "MonthName": [d.strftime("%B") for d in days], "Day": [d.day for d in days]})

names = [("Alpine Trail", "Bikes", "Mountain bikes", 2499.99), ("Swift Road", "Bikes", "Road bikes", 1899.99), ("Long Haul", "Bikes", "Touring bikes", 1299.99),
         ("City Helmet", "Accessories", "Helmets", 49.99), ("Steel Bottle", "Accessories", "Bottles", 12.99), ("Chain Lock", "Accessories", "Locks", 29.99),
         ("Summer Jersey", "Clothing", "Jerseys", 79.99), ("Padded Shorts", "Clothing", "Shorts", 59.99),
         ("Trail Tire", "Components", "Tires", 35.99), ("Road Tire", "Components", "Tires", 32.99)]
products = pd.DataFrame([(i, *p) for i, p in enumerate(names, 1)], columns=["ProductKey", "ProductName", "Category", "Subcategory", "ListPrice"])

cities = [("Seattle", "West"), ("Portland", "West"), ("Denver", "Central"), ("Chicago", "Central"), ("Austin", "South"), ("Miami", "South"), ("Boston", "East"), ("New York", "East")]
customers = pd.DataFrame([(i, f"Customer {i}", c, r, "United States") for i, (c, r) in enumerate(cities, 1)],
                         columns=["CustomerKey", "CustomerName", "City", "Region", "Country"])

for name, df in (("DimDate", dates), ("DimProduct", products), ("DimCustomer", customers)):
    spark.createDataFrame(df).write.mode("overwrite").format("delta").saveAsTable(f"dbo.{name}")
    print(name, len(df), "rows")'''

CODE_FACT = '''# 5,000 sales: ordered on a random day, shipped two to eight weeks later, costing 40 to 69% of what they bring in
random.seed(15)                       # the same data every time
price = dict(zip(products.ProductKey, products.ListPrice))
rows = []
for n in range(1, 5001):
    ordered = days[random.randrange(1095)]
    shipped = ordered + timedelta(days=random.randint(14, 60))
    product, quantity = random.randint(1, 10), random.randint(1, 10)
    amount = round(quantity * price[product], 2)
    rows.append((f"SO-{n:05d}", 1, int(ordered.strftime("%Y%m%d")), int(shipped.strftime("%Y%m%d")), random.randint(1, 8), product, quantity,
                 price[product], amount, round(amount * random.randint(40, 69) / 100, 2)))
sales = pd.DataFrame(rows, columns=["SalesOrderNumber", "SalesOrderLineNumber", "OrderDateKey", "ShipDateKey", "CustomerKey", "ProductKey", "Quantity",
                                    "UnitPrice", "SalesAmount", "TotalCost"])
spark.createDataFrame(sales).write.mode("overwrite").format("delta").saveAsTable("dbo.FactSales")
print("FactSales", len(sales), "rows")'''


def setup(lh: str) -> str:
    return f'import poldrix\nspark = poldrix.lakehouse("{lh}").spark()   # Fabric: the attached default lakehouse'


def cells(lh: str) -> list[tuple[str, str]]:
    return [("md", "# Create sales data\nA small star schema for a semantic model: three dimension tables and a fact table."), ("code", setup(lh)), ("code", CODE_DIMS), ("code", CODE_FACT)]


# ── the model, part by part ───────────────────────────────────────────────
WHAT = {"factsales": "One row per sales order line", "dimdate": "One row per day, 2022 to 2024", "dimproduct": "Products with their category", "dimcustomer": "Customers with their region"}
RELATIONSHIPS = [{"from": "factsales.orderdatekey", "to": "dimdate.datekey"}, {"from": "factsales.customerkey", "to": "dimcustomer.customerkey"},
                 {"from": "factsales.productkey", "to": "dimproduct.productkey"}, {"from": "factsales.shipdatekey", "to": "dimdate.datekey", "inactive": True}]
MEASURES = [{"name": "total_sales", "table": "factsales", "expression": "sum(salesamount)", "format": ",.2f", "description": "Total Sales"},
            {"name": "total_cost", "table": "factsales", "expression": "sum(totalcost)", "format": ",.2f", "description": "Total Cost"},
            {"name": "profit", "expression": "[total_sales] - [total_cost]", "format": ",.2f", "description": "Profit"},
            {"name": "profit_margin", "expression": "[profit] / nullif([total_sales], 0)", "format": ".1%", "description": "Profit Margin"}]
HIDDEN = ["factsales.customerkey", "factsales.orderdatekey", "factsales.productkey", "factsales.shipdatekey"]      # (they only join)
SHIPPED = {"name": "sales_by_ship_date", "table": "factsales", "expression": "sum(salesamount)", "use": ["factsales.shipdatekey"], "format": ",.2f", "description": "Sales by Ship Date"}
MONTH = {"name": "fulldate_month", "table": "dimdate", "expression": "date_trunc('month', fulldate)", "description": "The month a day is in"}
VIEWS = [{"name": "sales_over_time", "measures": ["total_sales", "total_sales@ytd", "total_sales@py", "total_sales@yoy"], "by": ["fulldate_month"]},
         {"name": "sales_by_order_and_ship_year", "measures": ["total_sales", "sales_by_ship_date"], "by": ["dimdate.year"]}]


def tables(lh: str) -> list[dict]:
    return [{"name": t, "table": f"{lh}.dbo.{t}", "description": WHAT[t]} for t in TABLES]


def definition(lh: str, upto: str = "views") -> dict:
    """The model as it is after a step: tables, measures, time, ship or views. (After tables: the draft's two sums, as Accept all leaves them.)"""
    n = ("tables", "measures", "time", "ship", "views").index(upto)
    return {"tables": tables(lh), "relationships": RELATIONSHIPS, "dimensions": [MONTH] if n >= 2 else [],
            "measures": (MEASURES if n >= 1 else MEASURES[:2]) + ([SHIPPED] if n >= 3 else []), "views": VIEWS if n >= 4 else [], "hidden": HIDDEN, **({"time": {"date": "dimdate.fulldate", "offer": ["ytd", "py", "yoy"]}} if n >= 2 else {})}


def found(ctx: Ctx) -> dict | None:
    """The tour's model: the one of its name, else the first on its tables."""
    from .. import semantic
    ms = semantic.list_for(ctx.pid)
    x = next((m for m in ms if m["name"] == MODEL), None) or (ms[0] if ms else None)
    if x and ctx.state.get("model") != x["id"]:
        ctx.state["model"] = x["id"]
        ctx.save()
    return x


async def build(ctx: Ctx, upto: str) -> str:
    """What the step adds, on top of what the person made (nothing of theirs is taken away)."""
    from .. import mcp_server as m
    x, want = found(ctx), definition(ctx.vars["lh"], upto)
    d = {k: list((x["definition"] if x else {}).get(k) or []) for k in ("tables", "relationships", "dimensions", "measures", "views")}
    for k in d:
        key = (lambda r: (r["from"], r["to"])) if k == "relationships" else (lambda r: r["name"])
        have = {key(r) for r in d[k]}
        d[k] += [r for r in want[k] if key(r) not in have]
    inactive = {(r["from"], r["to"]) for r in want["relationships"] if r.get("inactive")}
    d["relationships"] = [{**r, "inactive": True} if (r["from"], r["to"]) in inactive else r for r in d["relationships"]]
    d.update({k: x["definition"][k] for k in ("hidden", "layout") if x and x["definition"].get(k)})
    d.setdefault("hidden", want["hidden"])
    if want.get("time") or (x and x["definition"].get("time")):
        d["time"] = (x["definition"].get("time") if x else None) or want["time"]
    r = await m.save_semantic_model(ctx.pid, x["name"] if x else MODEL, d, id=x["id"] if x else 0)
    ctx.state["model"] = r["id"]
    ctx.save()
    return "The semantic model is saved: every expression was checked against the tables."


def model_page(ctx: Ctx) -> str:
    return f"/w/{{pid}}/models/{ctx.state['model']}" if ctx.state.get("model") else "/w/{pid}/models/new"


# ── checks and doing ──────────────────────────────────────────────────────
async def lakehouse_check(ctx: Ctx):
    ok = await has_item(ctx, "lakehouse", ctx.vars["lh"])
    return ok, f"lakehouse {ctx.vars['lh']} {'exists' if ok else 'not created yet'}"


async def lakehouse_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_lakehouse(ctx.pid, ctx.vars["lh"])
    return f"Created {ctx.vars['lh']}."


async def notebook_check(ctx: Ctx):
    ok = await notebook_exists(ctx, NB)
    return ok, f"notebook “{NB}” {'is there' if ok else 'not made yet'}"


async def notebook_do(ctx: Ctx):
    await write_notebook(ctx, NB, cells(ctx.vars["lh"]), ctx.vars["lh"])
    return f"Wrote the notebook “{NB}”."


async def run_check(ctx: Ctx):
    n = {t: await table_rows(ctx.vars["lh"], f"dbo.{t}") for t in TABLES}
    if n["factsales"] and all(n.values()):
        return True, ", ".join(f"{t}: {k:,} rows" for t, k in n.items())
    _, txt = await run_state(ctx, "nbrun")
    return False, txt or "no tables yet: run the notebook"


async def run_do(ctx: Ctx):
    return await run_notebook_bg(ctx, "nbrun", NB)


async def tables_check(ctx: Ctx):
    x = found(ctx)
    if not x:
        return False, "no semantic model yet"
    d = x["definition"]
    used = {t["table"].split(".")[-1]: t["name"] for t in d["tables"]}
    have = {tuple(f"{used_name}.{c}" for used_name, c in ((r[k].split(".")) for k in ("from", "to"))): bool(r.get("inactive")) for r in d["relationships"]}
    missing = [t for t in TABLES if t not in used]
    if missing:
        return False, f"“{x['name']}” has no {', '.join(missing)} yet"
    want = [(f"{used[a]}.{ac}", f"{used[b]}.{bc}", r.get("inactive", False)) for r in RELATIONSHIPS for (a, ac), (b, bc) in [(r["from"].split("."), r["to"].split("."))]]
    left = [f"{a} → {b}{' (inactive)' if i else ''}" for a, b, i in want if have.get((a, b)) != i]
    return not left, f"“{x['name']}”: {len(d['tables'])} tables, {len(d['relationships'])} relationships" + (f"; still {', '.join(left)}" if left else "")


async def tables_do(ctx: Ctx):
    return await build(ctx, "tables")


async def measures_do(ctx: Ctx):
    return await build(ctx, "measures")


async def time_do(ctx: Ctx):
    return await build(ctx, "time")


async def ship_do(ctx: Ctx):
    return await build(ctx, "ship")


async def _measures(ctx: Ctx, names):
    x = found(ctx)
    have = {m["name"] for m in x["definition"]["measures"]} if x else set()
    left = [n for n in names if n not in have]
    return not left and bool(x), (f"still {', '.join(left)}" if left else f"measures: {', '.join(sorted(have))}") if x else "no semantic model yet"


async def measures_check(ctx: Ctx):
    return await _measures(ctx, [m["name"] for m in MEASURES])


async def time_check(ctx: Ctx):
    x = found(ctx)
    d = (x or {}).get("definition") or {}
    date = (d.get("time") or {}).get("date")
    if not date:
        return False, "the model has no date yet (Time)"
    has_month = any(
        dim.get("name") == "fulldate_month" or "month" in (dim.get("expression") or "").lower()
        for dim in (d.get("dimensions") or [])
    )
    if not has_month:
        return False, f"the model's date is {date} — still need fulldate_month (click fulldate → Field: its month, then Save)"
    return True, f"the model's date is {date}, with fulldate_month"


async def ship_check(ctx: Ctx):
    x = found(ctx)
    hit = [m["name"] for m in (x["definition"]["measures"] if x else []) if m.get("use")]
    return bool(hit), f"{', '.join(hit)} uses the inactive relationship" if hit else "no measure that uses the inactive relationship yet"


async def answer(ctx: Ctx):
    from .. import mcp_server as m
    return await m.query_semantic_model(ctx.pid, found(ctx)["id"], ["total_sales", "total_sales@yoy", "sales_by_ship_date"], ["dimdate.year"], order_by="dimdate.year", descending=False)


async def ask_check(ctx: Ctx):
    if not found(ctx):
        return False, "no semantic model yet"
    if not ctx.state.get("asked"):
        return False, "press Ask the model and run a question (e.g. total_sales + sales_by_ship_date by dimdate.year)"
    r = await answer(ctx)
    years = [row for row in r["rows"] if (row["year"] if isinstance(row, dict) else row[0]) is not None]
    cell = lambda row, i, k: row[k] if isinstance(row, dict) else row[i]      # noqa: E731
    said = "; ".join(f"{cell(y, 0, 'year')}: {float(cell(y, 1, 'total_sales')):,.0f}" + (f" ({float(cell(y, 2, 'total_sales_yoy')):+.1%})" if cell(y, 2, "total_sales_yoy") is not None else "") for y in years)
    return bool(years), f"the model says {said}"


async def ask_do(ctx: Ctx):
    r = await answer(ctx)
    ctx.state["asked"] = True
    ctx.save()
    return f"Asked: total sales, its growth and sales by ship date, per year ({len(r['rows'])} rows)."


async def publish_check(ctx: Ctx):
    x = found(ctx)
    if not x:
        return False, "no semantic model yet"
    made = [v["name"] for v in x["definition"]["views"]]
    left = [v["name"] for v in VIEWS if v["name"] not in made]
    if left:
        return False, f"the saved model has no view {' or '.join(left)} yet: keep it in Ask, name it, then Save and publish"
    pub = [p.split(".")[-1] for p in x["published"]]
    left = [v["name"] for v in VIEWS if v["name"] not in pub]
    if left:
        return False, f"saved, but not published yet: {', '.join(left)} (Save and publish)"
    if x["schema_name"] != SCHEMA:
        return False, f"published in schema {x['schema_name']}: publish again with schema {SCHEMA}, which the report uses"
    return True, f"published: {', '.join(pub)}"


async def publish_do(ctx: Ctx):
    from .. import mcp_server as m
    await build(ctx, "views")
    r = await m.publish_semantic_model(ctx.pid, found(ctx)["id"], ctx.vars["lh"], SCHEMA)
    return f"Published {len(r['views'])} views in {ctx.vars['lh']}.{SCHEMA}."


def charts(model: str = MODEL):
    fact = f"{model}_factsales"
    return [("Total sales by category", SCHEMA, fact, "echarts_timeseries_bar", {"x_axis": "dimproduct_category", "metrics": ["total_sales"], "orientation": "horizontal"}),
            ("Profit margin by region", SCHEMA, fact, "table", {"query_mode": "aggregate", "groupby": ["dimcustomer_region"], "metrics": ["total_sales", "profit", "profit_margin"]}),
            ("Year to date and last year", SCHEMA, "sales_over_time", "echarts_timeseries_line",
             {"x_axis": "fulldate_month", "time_grain_sqla": "P1M", "metrics": [_sum("total_sales_ytd", "Year to date"), _sum("total_sales", "Month"), _sum("total_sales_py", "Last year")]}),
            ("By order and by ship date", SCHEMA, "sales_by_order_and_ship_year", "echarts_timeseries_bar",
             {"x_axis": "year", "metrics": [_sum("total_sales", "By order date"), _sum("sales_by_ship_date", "By ship date")], "x_axis_force_categorical": True})]


def _sum(col, label):
    from . import metric
    return metric(col, label)


async def report_check(ctx: Ctx):
    return await report_has_charts(ctx, REPORT, 2)


async def report_do(ctx: Ctx):
    x = found(ctx)
    return await add_charts(ctx, REPORT, ctx.vars["lh"], charts(x["name"] if x else MODEL))


def _save(upto):
    return lambda ctx: [call("save_semantic_model", workspace=ctx.ws, name=MODEL, definition=definition(ctx.vars["lh"], upto), **({} if upto == "tables" else {"id": "<id from the first save>"}))]


MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "notebook": lambda ctx: [call("write_notebook", workspace=ctx.ws, notebook=NB, cells=nb_cells(cells(ctx.vars["lh"])), lakehouse=ctx.vars["lh"])],
    "run": lambda ctx: [call("run_notebook", workspace=ctx.ws, notebook=NB, wait_seconds=50)],
    "tables": _save("tables"), "measures": _save("measures"), "time": _save("time"), "ship": _save("ship"),
    "ask": lambda ctx: [call("query_semantic_model", workspace=ctx.ws, model=MODEL, measures=["total_sales", "total_sales@yoy", "sales_by_ship_date"], by=["dimdate.year"],
                             order_by="dimdate.year", descending=False)],
    "publish": lambda ctx: [*_save("views")(ctx), call("publish_semantic_model", workspace=ctx.ws, model=MODEL, lakehouse=ctx.vars["lh"], schema=SCHEMA)],
    "report": lambda ctx: chart_calls(ctx, REPORT, ctx.vars["lh"], charts()),
}


TOUR = Tour(
    slug="semanticmodel", order=7, level="Core", minutes=25,
    title="Semantic model",
    summary="A star schema from a notebook and a semantic model on it: drafted from the data, relationships (one inactive), measures made of measures, year to date and growth "
            "on last year for every measure, sales by ship date, then views and a report.",
    fabric_url="https://microsoftlearning.github.io/mslearn-fabric/Instructions/Labs/15-design-semantic-model-scale.html",
    tools=["Notebook", "Semantic model", "Time calculations", "Views", "Report"],
    lakehouses={"lh": "salesmodel"}, mcp=MCP,
    intro="Microsoft's training lab on designing a semantic model. The idea: say once what <b>total sales</b> or <b>profit margin</b> is and how the tables "
          "belong together, and let reports, questions and SQL all use that one definition.",
    outro="One definition, used everywhere: <b>relationships</b> join the star, <b>measures</b> say what numbers mean, <b>time</b> gives every measure its year to date and "
          "growth, and an <b>inactive relationship</b> counts sales by ship date. Not here: Fabric's query scale-out (a setting of its service) and its report's Copilot.",
    steps=[
        Step("workspace", "Your tour workspace", "We made the workspace <b>{ws}</b> for this tour.", where="/w/{pid}", fabric="Create a workspace"),
        Step("lakehouse", "Create a lakehouse", "Create a lakehouse named <code>{lh}</code> for the sales data.", where="/w/{pid}/new/lakehouse", highlight='form[action$="/lakehouses"]',
             snippet="{lh}", snippet_label="Name", check=lakehouse_check, do=lakehouse_do, fabric="New item → Lakehouse (SalesLakehouse)"),
        Step("notebook", "A notebook that makes the data",
             "Fabric's lab imports a notebook. Make one called <code>Create sales data</code> on <code>{lh}</code>, with the three code cells below. It makes a <b>star schema</b>: "
             "sales in the middle, and dates, products and customers around it.",
             where="/w/{pid}/new/notebook", highlight='form[action$="/notebooks"]',
             snippet=lambda ctx: [("Notebook name", NB), ("Cell 1: connect lakehouse", setup(ctx.vars["lh"])), ("Cell 2: the dimension tables", CODE_DIMS), ("Cell 3: the sales", CODE_FACT)],
             check=notebook_check, do=notebook_do, fabric="Import Create-Sales-Data.ipynb"),
        Step("run", "Run it",
             "Paste the three code cells below into the notebook (replacing the starter cells), click <b>Save</b>, then press <b>Run as a job</b> (or <b>Run all</b>). "
             "Four tables appear: 5,000 sales, 1,096 days, 10 products and 8 customers.",
             where=lambda ctx: "/w/{pid}/nb/Create%20sales%20data.ipynb", highlight='form[action$="/run"] button',
             snippet=lambda ctx: [("Cell 1: connect lakehouse", setup(ctx.vars["lh"])), ("Cell 2: the dimension tables", CODE_DIMS), ("Cell 3: the sales", CODE_FACT)],
             check=run_check, do=run_do, fabric="Run all"),
        Step("tables", "The model: tables and suggestions",
             "<b>+ New item → Semantic model</b>. Call it <code>sales_model</code>, tick the four tables under <code>{lh}.dbo</code> and press <b>Make a draft</b>.<br>Look at the suggestions: "
             "each says why, proved on the data. Sales lead to dates, customers and products; the second date, by shipping, is <b>inactive</b>, because only one can be followed by itself. "
             "Then <b>Accept all</b> and <b>Save</b>.",
             where=model_page, highlight="#mb-name, #mb-draft, #mb-accept, #mb-save", snippet=MODEL, snippet_label="Name", check=tables_check, do=tables_do,
             fabric="New semantic model; Manage relationships (one not active)"),
        Step("measures", "Measures made of measures",
             "The draft has <b>total_sales</b> and <b>total_cost</b>. Press <b>+ New</b> beside Measures for each of these two, made of other measures in square brackets; its value shows as you "
             "type. (Or say it under <b>Describe it in words</b>.) Then <b>Save</b>.",
             where=model_page, highlight="#mb-new-measure, #m-n, #mb-save",
             snippet=[s for i, m in enumerate(MEASURES[2:], 1) for s in ((f"Measure {i}: Name", m["name"]), (f"Measure {i}: Formula", m["expression"]))] + [("Shown as, for profit_margin", "12.3%")],
             check=measures_check, do=measures_do, fabric="New measure (DAX): Total Sales, Total Cost, Profit, Profit Margin"),
        Step("time", "Time calculations",
             "Fabric makes a <b>calculation group</b>: six formulas that work on any measure. Here it's a switch: on <b>Diagram</b>, click the heading of <code>dimdate</code>. The draft made its dates the "
             "model's dates and turned on Year to date, Same period last year and Growth on last year.<br>Then click <code>fulldate</code> and press <b>Field: its month</b> (creates <code>fulldate_month</code> — "
             "a year-month date, unlike calendar month 1–12), then <b>Save</b>.",
             where=model_page, highlight="#mb-tab-model, #mb-time, #a-month, #mb-save", check=time_check, do=time_do, fabric="New calculation group: Time Calculations"),
        Step("ship", "Sales by ship date",
             "On <b>Diagram</b>, click the dashed line (or <code>factsales.shipdatekey → dimdate</code> under Relationships) and press <b>New measure that uses it</b>: for this measure only, dates are ship dates. "
             "Call it <code>sales_by_ship_date</code>, then <b>Save</b>.",
             where=model_page, highlight="#mb-tab-model, #r-m, #m-n, #mb-save", snippet=SHIPPED["name"], snippet_label="Name",
             check=ship_check, do=ship_do, fabric="CALCULATE([Total Sales], USERELATIONSHIP(…))"),
        Step("ask", "Ask the model",
             "Press <b>Ask the model</b>, under the measures or the diagram: add the measures <b>total_sales</b> and <b>sales_by_ship_date</b> (or drag them there), <b>Growth on last year</b>, and by <code>dimdate.year</code>. "
             "Nobody wrote SQL; the SQL the model wrote is under the answer. Then add <code>dimproduct.category</code> as well.",
             where=model_page, highlight="#mb-t-ask, #mb-ask", check=ask_check, do=ask_do, fabric="Validate with a report (card, bar chart, slicer)"),
        Step("publish", "Keep two answers, and publish",
             "<b>1.</b> In <b>Ask</b>: <b>total_sales</b>, by <code>fulldate_month</code>, with <b>As it is</b>, <b>Year to date</b>, <b>Same period last year</b> and <b>Growth on last year</b>. "
             "<b>Keep as a view</b>, and name it as below.<br><b>2.</b> Again: <b>total_sales</b> and <b>sales_by_ship_date</b>, by <code>dimdate.year</code>, only <b>As it is</b>. <b>Keep as a view</b>, "
             "second name.<br><b>3.</b> <b>Save and publish</b>, in <code>{lh}</code>, schema <code>model</code>.<br>You also get <code>sales_model_factsales</code>: every sale joined to its dates, "
             "customer and product, with the measures ready for reports.",
             where=model_page, highlight="#ask-c, #mb-save-view, #v-n, #mb-publish", snippet=[("View 1: Name", VIEWS[0]["name"]), ("View 2: Name", VIEWS[1]["name"]), ("Schema", SCHEMA)],
             check=publish_check, do=publish_do, fabric="(the model is what reports connect to)"),
        Step("report", "Report",
             "Create a report called <code>Sales model</code> and add charts on the views in schema <code>model</code>: total sales by category (pick the semantic model <b>measure</b> in the Chart Inspector), "
             "and year to date next to last year from <code>sales_over_time</code>. By ship date, some sales fall in 2025: the date table ends in 2024, so those have no year (NaN).",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#nr-open-add, #nr-empty-add, #add-chart, form[action$="/reports"]', check=report_check, do=report_do, fabric="Report: Total Sales by Category with Time Period"),
    ],
)
