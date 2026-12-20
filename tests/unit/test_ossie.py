"""Semantic models as Apache Ossie: out and in again, Power BI's DAX, draft measures, and Git."""
import asyncio
import json

import pytest
import yaml

from app import aiconfig, aifunctions, datagov, db, dax, definitions as df, folders, marks, modeling, ossie, recycle, semantic as sm, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run

# a model with every feature
FULL = {"tables": [{"name": "sales", "table": "lh.gold.fact_sales", "description": "One row per order line", "columns": {"amount": "Net amount in EUR", "order_date": "When it was ordered"}},
                   {"name": "customers", "table": "lh.gold.dim_customer", "description": "", "columns": {"region": "Sales region"}},
                   {"name": "dates", "table": "lh.gold.dim_date", "description": "A row a day", "columns": {}}],
        "relationships": [{"from": "sales.customer_id", "to": "customers.id"}, {"from": "sales.ship_key", "to": "dates.key", "inactive": True}, {"from": "sales.date_key", "to": "dates.key"}],
        "dimensions": [{"name": "month", "table": "dates", "expression": "date_trunc('month', day)", "description": "First day of the month", "folder": "Calendar"},
                       {"name": "big_order", "table": "sales", "expression": "amount > 1000", "description": ""}],
        "measures": [{"name": "revenue", "table": "sales", "expression": "sum(amount)", "format": "$,.0f", "folder": "Revenue/Totals", "description": "Net revenue", "dax": "SUM(Sales[Amount])"},
                     {"name": "orders", "table": "sales", "expression": "count(DISTINCT order_id)", "format": ",.0f"},
                     {"name": "shipped", "table": "sales", "expression": "sum(amount)", "use": ["sales.ship_key"], "description": "By ship date"},
                     {"name": "avg_order", "expression": "[revenue] / nullif([orders], 0)", "format": ",.2f"},
                     {"name": "revenue_growth", "expression": "[revenue@ytd] - [revenue@py]"}],
        "time": {"date": "dates.day", "offer": ["ytd", "py", "yoy"]},
        "hierarchies": [{"name": "calendar", "levels": ["dates.year", "month"]}],
        "views": [{"name": "revenue_by_month", "measures": ["revenue", "revenue@ytd"], "by": ["month"]}],
        "hidden": ["sales.customer_id"], "layout": {"sales": [10, 20], "dates": [300, 20]},
        "draft_measures": [{"name": "rank_region", "table": "", "expression": "", "dax": "RANKX(ALL(Customer[Region]), [Revenue])", "why": "no rule fits (RANKX has no rule)"}]}
COLS = {"fact_sales": {"order_id": "bigint", "customer_id": "bigint", "product_key": "bigint", "date_key": "integer", "ship_key": "integer", "amount": "double", "order_date": "date", "qty": "integer",
                       "unit_price": "double"},
        "dim_customer": {"id": "bigint", "region": "varchar", "name": "varchar"}, "dim_date": {"key": "integer", "day": "date", "year": "integer"},
        "dim_product": {"product_key": "bigint", "color": "varchar"}}

# shaped as Microsoft's converter writes a Power BI model (converters/microsoft: semantic_model_to_ossie)
PBI = """version: 0.2.0.dev0
name: Sales Model
datasets:
- name: Sales
  source: dbo.fact_sales
  fields:
  - name: Sales Amount
    expression:
      dialects:
      - dialect: ANSI_SQL
        expression: amount
    description: Net amount
  - name: Quantity
    expression: {dialects: [{dialect: ANSI_SQL, expression: qty}]}
  - name: Unit Price
    expression: {dialects: [{dialect: ANSI_SQL, expression: unit_price}]}
  - name: ProductKey
    expression: {dialects: [{dialect: ANSI_SQL, expression: product_key}]}
  - name: DateKey
    expression: {dialects: [{dialect: ANSI_SQL, expression: date_key}]}
  - name: Line Total
    expression: {dialects: [{dialect: DAX, expression: "Sales[Quantity] * Sales[Unit Price]"}]}
  custom_extensions:
  - vendor_name: POWER_BI
    data: '{"_v": 1, "partitions": []}'
- name: Product
  source: dim_product
  fields:
  - name: ProductKey
    expression: {dialects: [{dialect: ANSI_SQL, expression: product_key}]}
  - name: Color
    expression: {dialects: [{dialect: ANSI_SQL, expression: color}]}
- name: Date
  source: dbo.dim_date
  fields:
  - name: DateKey
    expression: {dialects: [{dialect: ANSI_SQL, expression: key}]}
  - name: Date
    expression: {dialects: [{dialect: ANSI_SQL, expression: day}]}
    datatype: Date
    dimension: {is_time: true}
relationships:
- name: Sales_Product
  from: Sales
  to: Product
  from_columns: [ProductKey]
  to_columns: [ProductKey]
- name: Sales_Date
  from: Sales
  to: Date
  from_columns: [DateKey]
  to_columns: [DateKey]
metrics:
- name: Total Sales
  expression: {dialects: [{dialect: DAX, expression: "SUM(Sales[Sales Amount])"}]}
  description: All sales
  custom_extensions:
  - vendor_name: POWER_BI
    data: '{"_v": 1, "displayFolder": "Revenue\\\\Totals", "formatString": "\\\\$#,0.00", "table": "Sales"}'
- name: Red Sales
  expression: {dialects: [{dialect: DAX, expression: "CALCULATE([Total Sales], Product[Color] = \\"Red\\")"}]}
- name: Sales YTD
  expression: {dialects: [{dialect: DAX, expression: "TOTALYTD([Total Sales], 'Date'[Date])"}]}
- name: Sales PY
  expression: {dialects: [{dialect: DAX, expression: "CALCULATE([Total Sales], SAMEPERIODLASTYEAR('Date'[Date]))"}]}
- name: Margin Base
  expression: {dialects: [{dialect: DAX, expression: "SUMX(Sales, Sales[Quantity] * Sales[Unit Price])"}]}
- name: Sales Rank
  expression: {dialects: [{dialect: DAX, expression: "RANKX(ALL(Product[Color]), [Total Sales])"}]}
- name: Rank Share
  expression: {dialects: [{dialect: DAX, expression: "DIVIDE([Sales Rank], 10)"}]}
- name: Broken
  expression: {dialects: [{dialect: DAX, expression: "AVERAGE(Sales[Quantity])"}]}
"""


@pytest.fixture
def lake(monkeypatch):
    db.init()
    for m_ in (sm, folders, marks, recycle, datagov):
        m_.init()
    for t in ("semantic_models", "recycle"):
        db.x(f"delete from {t}")
    ran = []

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        ran.append(sql)
        if "information_schema.columns" in sql:
            return [], [("gold" if t != "dim_product" else "dbo", t, c, typ) for t, cs in COLS.items() for c, typ in cs.items()] + \
                [("dbo", t, c, typ) for t, cs in COLS.items() if t != "dim_product" for c, typ in cs.items()]
        if "information_schema.tables" in sql:
            return [], [("dbo", "dim_product"), ("gold", "fact_sales")]
        if "typeof" in sql:
            return [], [("date",)]
        if "avg(" in sql:                                  # (the measure Broken doesn't run)
            raise ApiError("line 1:8: Query exceeded the memory limit")
        if "count(DISTINCT" in sql and "SELECT DISTINCT" in sql:
            return [], [(True,)]
        return ["x"], [(5,)]
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(sm.lakefiles, "project_of", lambda c: "w" if c == "lh" else None)
    modeling._kept.clear()
    yield ran
    for t in ("semantic_models", "recycle"):
        db.x(f"delete from {t}")


def row(d, name="sales"):
    return {"name": name, "definition": sm.clean(d), "types": {}}


# ── out and in ────────────────────────────────────────────────────────────
SCHEMA_011 = {                                             # (what core-spec/osi-schema.json of 0.1.1 allows, object by object)
    "doc": {"version", "dialects", "vendors", "semantic_model"}, "model": {"name", "description", "ai_context", "datasets", "relationships", "metrics", "custom_extensions"},
    "dataset": {"name", "source", "primary_key", "unique_keys", "description", "ai_context", "fields", "custom_extensions"},
    "field": {"name", "expression", "dimension", "label", "description", "ai_context", "custom_extensions"},
    "relationship": {"name", "from", "to", "from_columns", "to_columns", "ai_context", "custom_extensions"}, "metric": {"name", "expression", "description", "ai_context", "custom_extensions"}}


def _valid_011(doc):
    assert set(doc) <= SCHEMA_011["doc"] and doc["version"] == "0.1.1"
    for m in doc["semantic_model"]:
        assert set(m) <= SCHEMA_011["model"] and m["datasets"]
        objs = [("dataset", d) for d in m["datasets"]] + [("field", f) for d in m["datasets"] for f in d.get("fields", [])] + \
            [("relationship", r) for r in m.get("relationships", [])] + [("metric", x) for x in m.get("metrics", [])] + [("model", m)]
        for kind, o in objs:
            assert set(o) <= SCHEMA_011[kind], (kind, set(o) - SCHEMA_011[kind])
            for e in o.get("custom_extensions", []):
                assert set(e) == {"vendor_name", "data"} and e["vendor_name"] == "COMMON" and isinstance(e["data"], str)
            if "expression" in o:
                assert set(o["expression"]) == {"dialects"}
                assert {x["dialect"] for x in o["expression"]["dialects"]} <= {"ANSI_SQL", "DAX"}
            if isinstance(o.get("ai_context"), dict):
                assert set(o["ai_context"]) <= {"instructions", "synonyms", "examples"}


def test_out_and_in_again_is_the_same_model():
    x = row(FULL)
    text = ossie.dumps(ossie.document(x))
    doc = yaml.safe_load(text)
    _valid_011(doc)
    assert text.startswith('version: "0.1.1"\nsemantic_model:\n')
    m = doc["semantic_model"][0]
    assert [d["name"] for d in m["datasets"]] == ["sales", "customers", "dates"] and m["datasets"][0]["source"] == "lh.gold.fact_sales"
    assert [r["name"] for r in m["relationships"]] == ["sales_customer_id_to_customers", "sales_date_key_to_dates"]       # (the inactive one only in ours)
    rev = next(x for x in m["metrics"] if x["name"] == "revenue")
    assert rev["expression"]["dialects"] == [{"dialect": "ANSI_SQL", "expression": "sum(sales.amount)"}, {"dialect": "DAX", "expression": "SUM(Sales[Amount])"}]
    assert next(x for x in m["metrics"] if x["name"] == "avg_order")["expression"]["dialects"][0]["expression"] == "revenue / nullif(orders, 0)"
    assert ossie.ours(rev) == {"expression": "sum(amount)", "table": "sales", "format": "$,.0f", "folder": "Revenue/Totals"}
    assert next(x for x in m["metrics"] if x["name"] == "rank_region")["expression"]["dialects"][0]["dialect"] == "DAX"       # (a draft: for what reads DAX)
    assert "revenue@ytd" in m["ai_context"]["instructions"].replace("<metric>@ytd", "revenue@ytd")
    d, report = run(ossie.definition_of(U, "w", text))
    assert sm.clean(d) == x["definition"] and report["draft_measures"] == [{"name": "rank_region", "why": "no rule fits (RANKX has no rule)"}]
    assert ossie.dumps(ossie.document({"name": "sales", "definition": sm.clean(d), "types": {}})) == text          # (the same bytes: Git)


def test_what_an_agent_reads(monkeypatch):
    """With the columns the person sees and governance: every column a field, descriptions, glossary terms as synonyms; still the same model."""
    x = row(FULL)
    cols = {"sales": COLS["fact_sales"], "customers": COLS["dim_customer"], "dates": COLS["dim_date"]}
    gov = {"customers": {"description": "Customers, one row each", "endorsement": "Certified: the CRM's.", "contact": "", "terms": ["Region"],
                         "columns": {"region": {"description": "Where they buy", "term": "Region", "definition": "A sales area", "synonyms": ["territory", "area"]}}}}
    doc = yaml.safe_load(ossie.dumps(ossie.document(x, cols, gov)))
    _valid_011(doc)
    m = doc["semantic_model"][0]
    cust = next(d for d in m["datasets"] if d["name"] == "customers")
    region = next(f for f in cust["fields"] if f["name"] == "region")
    assert region["description"] == "Sales region" and region["ai_context"]["synonyms"] == ["Region", "territory", "area"]
    assert "Where they buy" in region["ai_context"]["instructions"] and "Type: varchar." in region["ai_context"]["instructions"]
    assert cust["ai_context"] == {"instructions": "Customers, one row each Certified: the CRM's.", "synonyms": ["Region"]} and cust["primary_key"] == ["id"]
    day = next(f for f in next(d for d in m["datasets"] if d["name"] == "dates")["fields"] if f["name"] == "day")
    assert day["dimension"] == {"is_time": True} and len(next(d for d in m["datasets"] if d["name"] == "sales")["fields"]) == 10
    assert next(x for x in m["metrics"] if x["name"] == "avg_order")["ai_context"]["synonyms"] == ["avg order"]
    d, _ = run(ossie.definition_of(U, "w", ossie.dumps(ossie.document(x, cols, gov))))
    assert sm.clean(d) == x["definition"]


def test_ossie_versions_and_shapes_read():
    base = {"name": "m", "datasets": [{"name": "t", "source": "lh.gold.fact_sales", "fields": [{"name": "amount", "expression": {"dialects": [{"dialect": "ANSI_SQL", "expression": "amount"}]}}]}]}
    for doc in ({"version": "0.1.0", "semantic_model": [base]}, {"version": "0.2.0.dev0", **base}, {"version": "0.3.0.dev0", **base, "nonportable_extensions": []}):
        assert ossie.pick(yaml.safe_load(yaml.safe_dump(doc)))["name"] == "m"
    assert ossie.dialects({"sql": "SUM(t.a)"}) == {"OSSIE_SQL_2026": "SUM(t.a)"} and ossie.dialects([{"dialect": "ansi_sql", "expression": "a"}]) == {"ANSI_SQL": "a"}
    assert ossie.ours({"nonportable_extensions": [{"vendor_name": "COMMON", "data": {"poldrix": {"a": 1}}}]}) == {"a": 1}


# ── DAX ───────────────────────────────────────────────────────────────────
N = lambda: dax.Names(tables={"sales": "sales", "product": "products", "date": "dates"},        # noqa: E731
                      columns={("sales", "amount"): ("sales", "amount"), ("sales", "qty"): ("sales", "qty"), ("sales", "price"): ("sales", "unit_price"),
                               ("sales", "order id"): ("sales", "order_id"), ("date", "date"): ("dates", "day"), ("product", "color"): ("products", "color"),
                               ("sales", "year"): ("sales", "year")},
                      measures={"total sales": "total_sales", "orders": "orders", "sales py": "sales_py"})


@pytest.mark.parametrize("text,expression,table", [
    ("SUM(Sales[Amount])", "sum(amount)", "sales"),
    ("= AVERAGE('Sales'[Amount])", "avg(amount)", "sales"),
    ("MIN(Sales[Amount])", "min(amount)", "sales"),
    ("MAX(Sales[Amount])", "max(amount)", "sales"),
    ("COUNT(Sales[Order ID])", "count(order_id)", "sales"),
    ("DISTINCTCOUNT(Sales[Order ID])", "count(DISTINCT order_id)", "sales"),
    ("COUNTROWS(Sales)", "count(*)", "sales"),
    ("COUNTROWS(FILTER(Sales, Sales[Qty] > 1))", "count(*) FILTER (WHERE qty > 1)", "sales"),
    ("SUMX(Sales, Sales[Qty] * Sales[Price])", "sum(qty * unit_price)", "sales"),
    ("SUM(Sales[Year])", 'sum("year")', "sales"),
    ("DIVIDE([Total Sales], [Orders])", "CAST([total_sales] AS double) / nullif([orders], 0)", ""),
    ("DIVIDE([Total Sales], [Orders], 0)", "coalesce(CAST([total_sales] AS double) / nullif([orders], 0), 0)", ""),
    ("[Total Sales] / [Orders]", "CAST([total_sales] AS double) / [orders]", ""),
    ("[Total Sales] - [Sales PY]", "[total_sales] - [sales_py]", ""),
    ('CALCULATE(SUM(Sales[Amount]), Product[Color] = "Red")', "sum(amount) FILTER (WHERE products.color = 'Red')", "sales"),
    ('CALCULATE(SUM(Sales[Amount]), Product[Color] IN {"Red", "Blue"}, Sales[Qty] >= 2)', "sum(amount) FILTER (WHERE (products.color IN ('Red', 'Blue')) AND (qty >= 2))", "sales"),
    ('CALCULATE(SUM(Sales[Amount]), KEEPFILTERS(Product[Color] <> "Red"))', "sum(amount) FILTER (WHERE products.color <> 'Red')", "sales"),
    ("TOTALYTD([Total Sales], 'Date'[Date])", "[total_sales@ytd]", ""),
    ("TOTALQTD([Total Sales], 'Date'[Date])", "[total_sales@qtd]", ""),
    ("CALCULATE([Total Sales], SAMEPERIODLASTYEAR('Date'[Date]))", "[total_sales@py]", ""),
    ("CALCULATE([Total Sales], DATEADD('Date'[Date], -1, YEAR))", "[total_sales@py]", ""),
    ("CALCULATE([Total Sales], PARALLELPERIOD('Date'[Date], -1, YEAR))", "[total_sales@year_before]", ""),
    ("CALCULATE([Total Sales], DATESYTD('Date'[Date]))", "[total_sales@ytd]", ""),
    ("IF(ISBLANK([Orders]), 0, [Total Sales])", "CASE WHEN [orders] IS NULL THEN 0 ELSE [total_sales] END", ""),
])
def test_each_dax_rule(text, expression, table):
    got = dax.translate(text, N(), "x")
    assert (got["expression"], got["table"]) == (expression, table)
    sm.check_expression(got["expression"], "x")


def test_dax_rules_that_need_more():
    n = N()
    n.formulas["total_sales"] = dax.E(lambda h, w: "sum(amount)" + (f" FILTER (WHERE {w(h)})" if w else ""), {"sales"})
    assert dax.translate('CALCULATE([Total Sales], Product[Color] = "Red")', n, "red")["expression"] == "(sum(amount) FILTER (WHERE products.color = 'Red'))"
    assert dax.translate("[Total Sales] - SUM(Sales[Qty])", n, "net")["expression"] == "(sum(amount)) - sum(qty)"        # (mixed: the formula written out)
    got = dax.translate("TOTALYTD(SUM(Sales[Qty]), 'Date'[Date])", n, "units_ytd")
    assert got["expression"] == "[units_ytd_base@ytd]" and got["helpers"] == [{"name": "units_ytd_base", "table": "sales", "expression": "sum(qty)"}] and got["time"] == "dates.day"
    n.time = "sales.order_date"
    for bad, why in (("RANKX(ALL(Product), [Total Sales])", "RANKX has no rule"), ("VAR x = 1 RETURN x", "VAR"), ("SUM(Sales[Nope])", "no column"),
                     ("CALCULATE([Total Sales], ALL(Product))", "ALL"), ("TOTALYTD([Total Sales], 'Date'[Date])", "model's date is sales.order_date"),
                     ("SUM(Sales[Amount]) / SUM(Product[Color])", "several tables"), ("42", "constant"), ("CALCULATE([Orders], Product[Color] = \"Red\")", "formula isn't known")):
        with pytest.raises(dax.NoRule, match=why):
            dax.translate(bad, n, "x")


def test_power_bi_model_comes_in(lake, monkeypatch):
    asked = []

    async def one_text(conn, system, text):
        asked.append(text)
        return '{"expression": "count(DISTINCT color)", "table": "product"}', ""
    monkeypatch.setattr(aiconfig, "model_for", lambda f, with_key=False: {"provider": "ollama", "model": "m"})
    monkeypatch.setattr(aiconfig, "allowed", lambda u: True)
    monkeypatch.setattr(aifunctions, "_one_text", one_text)
    preview = run(ossie.plan(U, "w", PBI, "lh"))
    s = ossie.summary(preview)
    assert [t["table"] for t in s["tables"]] == ["lh.dbo.fact_sales", "lh.dbo.dim_product", "lh.dbo.dim_date"] and not s["unresolved"]
    assert [t["as"] for t in s["tables"]] == ["sales", "product", "date_table"]                 # (date is a word of SQL)
    assert {x["from"].split(" ")[0] for x in s["measures"]} == {"DAX"} and s["time"] == "date_table.day"
    assert any("Line Total" in n and "calculated column" in n for n in s["notes"])
    r = run(ossie.import_model(U, "w", "sales_model", PBI, "lh"))
    x = sm.get("w", r["id"])
    d = x["definition"]
    ms = {m["name"]: m for m in d["measures"]}
    assert ms["total_sales"] == {"name": "total_sales", "table": "sales", "expression": "sum(amount)", "description": "All sales", "format": "$,.2f", "folder": "Revenue/Totals",
                                 "dax": "SUM(Sales[Sales Amount])"}
    assert ms["red_sales"]["expression"] == "(sum(amount) FILTER (WHERE product.color = 'Red'))" and ms["sales_ytd"]["expression"] == "[total_sales@ytd]"
    assert ms["sales_py"]["expression"] == "[total_sales@py]" and ms["margin_base"]["expression"] == "sum(qty * unit_price)"
    assert d["time"] == {"date": "date_table.day"} and {(r_["from"], r_["to"]) for r_ in d["relationships"]} == {("sales.product_key", "product.product_key"), ("sales.date_key", "date_table.key")}
    drafts = {m["name"]: m for m in d["draft_measures"]}
    assert set(drafts) == {"sales_rank", "rank_share", "broken"} and "sales_rank" not in ms
    assert drafts["sales_rank"]["expression"] == "count(DISTINCT color)" and drafts["sales_rank"]["why"].startswith("AI-made") and "RANKX" in drafts["sales_rank"]["dax"]
    assert "draft measure sales_rank" in drafts["rank_share"]["why"] and "check failed" in drafts["broken"]["why"] and drafts["broken"]["expression"] == "avg(qty)"
    assert len(asked) == 1 and "RANKX" in asked[0]
    assert d["tables"][0]["columns"] == {"amount": "Net amount"}
    # (out again: DAX under its dialect, drafts only for what reads DAX)
    m = yaml.safe_load(ossie.dumps(ossie.document(x)))["semantic_model"][0]
    assert {e["dialect"]: e["expression"] for e in next(t for t in m["metrics"] if t["name"] == "sales_ytd")["expression"]["dialects"]}["DAX"] == "TOTALYTD([Total Sales], 'Date'[Date])"
    assert {t["name"] for t in m["metrics"] if ossie.ours(t) == {"draft": True}} == {"sales_rank", "rank_share", "broken"}


def test_without_ai_untranslatable_ones_are_empty_drafts(lake, monkeypatch):
    monkeypatch.setattr(aiconfig, "model_for", lambda f, with_key=False: None)
    d, report = run(ossie.definition_of(U, "w", PBI, "lh"))
    rank = next(m for m in d["draft_measures"] if m["name"] == "sales_rank")
    assert rank["expression"] == "" and "AI isn't available" in rank["why"] and "RANKX has no rule" in rank["why"]
    assert {x["name"] for x in report["translated"]} >= {"total_sales", "red_sales", "sales_ytd"}


# ── drafts ────────────────────────────────────────────────────────────────
def test_draft_measures_are_used_by_nothing_until_confirmed(lake):
    d = {**{k: FULL[k] for k in ("tables", "relationships", "dimensions", "time")}, "measures": FULL["measures"][:2],
         "draft_measures": [{"name": "units", "table": "sales", "expression": "sum(qty)", "dax": "SUM(Sales[Qty])", "why": "AI-made"},
                            {"name": "ratio", "expression": "", "dax": "RANKX(x)", "why": "no rule"}]}
    i = run(sm.save(U, "w", None, "m", d))
    x = sm.get("w", i)
    with pytest.raises(ApiError, match="no measure units"):
        run(sm.compile(U, x, ["units"]))
    assert "units" not in sm.described(x, {}) and sm.measures_of("lh", "s", "m_sales") == []
    with pytest.raises(ApiError, match="no Trino expression"):
        run(sm.confirm(U, "w", i, "ratio"))
    # (an editor that doesn't know of them keeps them, and the DAX of a measure that didn't change)
    run(sm.save(U, "w", i, "m", {k: v for k, v in d.items() if k != "draft_measures"} | {"measures": [{k: v for k, v in FULL["measures"][0].items() if k != "dax"}, FULL["measures"][1]]}))
    x = sm.get("w", i)
    assert [m["name"] for m in x["definition"]["draft_measures"]] == ["units", "ratio"] and x["definition"]["measures"][0]["dax"] == "SUM(Sales[Amount])"
    r = run(sm.confirm(U, "w", i, "units"))
    x = sm.get("w", i)
    assert r == {"measure": "units", "confirmed": True, "discarded": False, "draft_measures": ["ratio"]}
    assert next(m for m in x["definition"]["measures"] if m["name"] == "units") == {"name": "units", "table": "sales", "expression": "sum(qty)", "description": "", "format": "",
                                                                                     "dax": "SUM(Sales[Qty])"}
    assert "sum(\"sales\".\"qty\")" in run(sm.compile(U, x, ["units"]))
    run(sm.confirm(U, "w", i, "ratio", discard=True))
    assert "draft_measures" not in sm.get("w", i)["definition"]
    with pytest.raises(ApiError, match="no draft measure"):
        run(sm.confirm(U, "w", i, "ratio"))


def test_measures_over_time_by_reference():
    m = sm.Model(sm.clean(FULL))
    cols = {"sales": COLS["fact_sales"], "customers": COLS["dim_customer"], "dates": COLS["dim_date"]}
    s = m.sql(["revenue_growth"], ["dates.year"], [], cols)
    assert '("revenue@ytd" - "revenue@py") AS "revenue_growth"' in s and s.count("UNION ALL") == 1
    assert m.over_time("revenue_growth") and not m.over_time("avg_order")
    with pytest.raises(ApiError, match="over time"):
        sm.clean({**FULL, "time": None, "views": [], "hierarchies": [], "draft_measures": []})
    with pytest.raises(ApiError, match="one of"):
        sm.clean({**FULL, "measures": [*FULL["measures"], {"name": "z", "expression": "[revenue@later]"}]})


# ── Git and deployments ───────────────────────────────────────────────────
def test_git_file_out_and_in(lake, monkeypatch):
    from app import agents, items, pipelines, scorecards, udf, variables
    for m_ in (pipelines, items, variables, agents, scorecards, udf):
        m_.init()
    run(sm.save(U, "w", None, "sales", FULL))

    async def nothing(*a, **k):
        return []
    for name in ("list_files",):
        monkeypatch.setattr(df.nbstore, name, nothing)
    monkeypatch.setattr(df.pl, "list_for", lambda pid: [])
    monkeypatch.setattr(df.reportdefs, "export", lambda pid: _done(({}, [])))
    monkeypatch.setattr(df, "tables_out", nothing)
    monkeypatch.setattr(df.rt, "info", lambda pid: None)
    monkeypatch.setattr(df.svc, "lakehouses", nothing)
    files, _ = run(df.export(U, "w"))
    assert "semantic_models/sales.ossie.yaml" in files and not any(p.startswith("models/") for p in files)
    assert df.split("semantic_models/sales.ossie.yaml") == ("semantic_models", "sales") and df.KINDS["semantic_models"] == ("semantic", "Semantic model")
    text = files["semantic_models/sales.ossie.yaml"]
    assert ossie.pick(ossie.loads(text.decode()))["name"] == "sales"
    # (into another stage, whose lakehouse has another name; and the JSON of before still reads)
    staged = df.renamed({"semantic_models/sales.ossie.yaml": text}, {"lh": "lh_test"})["semantic_models/sales.ossie.yaml"].decode()
    assert "source: lh_test.gold.fact_sales" in staged
    db.x("delete from semantic_models")
    log = run(df.apply(U, "w", "W", {"semantic_models/sales.ossie.yaml": text}))
    assert log[0]["ok"] and log[0]["message"].startswith("added (1 draft measure to confirm: rank_region)"), log
    x = next(x for x in sm.list_for("w") if x["name"] == "sales")
    assert x["definition"] == sm.clean(FULL)
    old = {"tables": FULL["tables"], "measures": FULL["measures"][:2], "relationships": FULL["relationships"][:1]}
    log = run(df.apply(U, "w", "W", {"models/legacy.json": json.dumps(old).encode()}, ["semantic_models/legacy.ossie.yaml"]))
    assert [r_["ok"] for r_ in log] == [True, True] and "kept" in log[1]["message"] and any(x["name"] == "legacy" for x in sm.list_for("w"))
    assert df.compare({"semantic_models/a.ossie.yaml": b"x"}, {"models/a.json": b"y"})[1]["label"] == "Semantic model"


async def _done(v):
    return v


# ── what can't come in ────────────────────────────────────────────────────
def test_import_errors(lake):
    for text, why in (("", "a text"), ("[1, 2]", "isn't an Ossie document"), ("version: 9.0\nsemantic_model: []", "this reads"), ("a: &x [1]\nb: *x\nversion: 0.1.1", "aliases"),
                      ("version: 0.1.1\nsemantic_model: []", "no semantic model"), ("version: 0.1.1\nsemantic_model: [{name: m, datasets: []}]", "no datasets"),
                      ("version: 0.1.1\nsemantic_model: [{name: a, datasets: [{name: t, source: x}]}, {name: b, datasets: [{name: t, source: x}]}]", "has 2 models"),
                      ("version: 0.1.1\nsemantic_model: [{name: m, datasets: [{name: t: x}]}]", "line 2")):
        with pytest.raises(ApiError, match=why):
            run(ossie.definition_of(U, "w", text))
    with pytest.raises(ApiError, match="Dim Store, Orders"):
        run(ossie.definition_of(U, "w", "version: 0.1.1\nsemantic_model: [{name: m, datasets: [{name: Dim Store, source: store}, {name: Orders, source: \"SELECT * FROM o\"}]}]"))
    with pytest.raises(ApiError, match="isn't a lakehouse of this workspace"):
        run(ossie.plan(U, "w", PBI, "elsewhere"))
    p = run(ossie.plan(U, "w", "version: 0.1.1\nsemantic_model: [{name: m, datasets: [{name: Orders, source: \"SELECT * FROM o\"}, {name: Stores, source: store}]}]", "lh",
                       {"Orders": "lh.gold.fact_sales"}))
    assert [t["table"] for t in p["tables"]] == ["lh.gold.fact_sales", None] and p["unresolved"] == ["Stores"]
    with pytest.raises(ApiError, match="other.gold.x isn't in this workspace"):
        run(ossie.definition_of(U, "w", "version: 0.1.1\nsemantic_model: [{name: m, datasets: [{name: t, source: other.gold.x}]}]"))


def test_the_pages_render(lake):
    from starlette.requests import Request
    from app.main import tpl
    req = Request({"type": "http", "path": "/w/w/models/1", "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})
    p = run(ossie.plan(U, "w", PBI, "lh"))
    h = tpl.get_template("semantic_import.html").render(request=req, user=None, nav_workspaces=[], ws={"project-id": "w", "project-name": "W"}, s=ossie.summary(p),
                                                       text=PBI, name="sales_model", lakehouse="lh", sources="", have=None, lakehouses=["lh"])
    assert "lh.dbo.dim_product" in h and "<td>sales_rank</td>" in h and 'name="go" value="1"' in h
    x = {"id": 1, "name": "m", "definition": sm.clean(FULL), "published": [], "lakehouse": "", "schema_name": ""}
    h = tpl.get_template("semantic.html").render(request=req, user=None, nav_workspaces=[], ws={"project-id": "w", "project-name": "W"}, x=x, can_write=True, error="",
                                                 sharing=None, shared_from="", data={"write": True, "lakehouses": ["lh"]}, static_v="1")
    assert "1 draft measure to confirm" in h and "/w/w/models/1/drafts/rank_region" in h and "Download m.ossie.yaml" in h and "RANKX" in h
