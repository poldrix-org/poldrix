"""Building semantic models: suggestions, YAML, what's asked of a model that isn't finished, drafts."""
import asyncio
import re

import pytest

from app import db, lakefiles, modeling as mo, semantic as sm, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="s", sub="u", username="ann", name="Ann", token="t")
COLS = {"sales": {"order_no": "varchar", "orderdatekey": "integer", "shipdatekey": "integer", "customerkey": "bigint", "product_id": "integer", "salesorderlinenumber": "integer", "quantity": "integer", "unitprice": "double", "salesamount": "double", "year": "integer"},
        "dim_date": {"datekey": "integer", "fulldate": "date", "year": "integer"}, "customers": {"customerkey": "bigint", "name": "varchar", "country_id": "integer"}, "dim_products": {"id": "integer", "name": "varchar"},
        "countries": {"id": "integer", "name": "varchar"}}


def test_names():
    L = mo.likely
    assert L("customer_id", "id", "customers", "bigint", "integer") == 90 and L("customer_id", "id", "products", "bigint", "integer") == 0
    assert L("orderdatekey", "datekey", "dim_date", "integer", "integer") == 80 and L("customerkey", "customerkey", "dimcustomer", "bigint", "bigint") == 120
    assert L("id", "id", "returns", "integer", "integer") == 0 and L("name", "name", "customers", "varchar", "varchar") == 0 and L("year", "year", "dates", "integer", "integer") == 0
    assert L("customer_id", "id", "customers", "varchar", "integer") == 0 and L("order_date", "day", "calendar", "date", "date") == 50 and L("order_date", "day", "sales", "date", "date") == 0 and L("order_date", "date", "calendar", "date", "date") == 50
    assert L("paid", "id", "pa", "boolean", "integer") == 0 and L("billing_customer_id", "id", "customers", "bigint", "bigint") == 80
    assert "customer" in mo.nouns("dim_customers") and "country" in mo.nouns("countries") and "product" in mo.nouns("DimProduct".lower())
    assert mo.aliases(["lh.a.sales", "lh.b.sales", "lh.a._x"]) == {"sales": "lh.a.sales", "sales_2": "lh.b.sales", "t_x": "lh.a._x"}


@pytest.fixture
def trino(monkeypatch):
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: "p" if lh == "lh" else "other")
    mo._kept.clear()
    rows = {"sales": 5000, "dim_date": 1096, "customers": 8, "dim_products": 10, "countries": 3}

    async def run(user, q, catalog=None, schema=None, limit=500):
        assert catalog == "lh"
        if "information_schema" in q:
            return ["a"], [("dbo", t, c, ty) for t, cs in COLS.items() for c, ty in cs.items()]
        t = next(n for n in rows if f'"{n}"' in q)
        if q.startswith("SELECT count(*) FROM"):
            return ["a"], [(rows[t],)]
        if "LEFT JOIN" in q:
            return ["a"], [(5000, 4800 if "shipdatekey" in q else 5000)]
        if q.startswith("SELECT count("):
            out = []
            for _ in re.finditer(r'count\("(\w+)"\), count\(DISTINCT "\w+"\)', q):
                out += [rows[t], rows[t] if t != "sales" else 7]
            for _ in re.finditer(r"date_diff", q):
                out += [rows[t], rows[t], rows[t]]
            return ["a"], [tuple(out)]
        raise AssertionError(q)
    monkeypatch.setattr(svc, "run_sql", run)


def _d(*ts):
    return {"tables": [{"name": t, "table": f"lh.dbo.{t}"} for t in ts]}


def test_suggestions(trino):
    r = asyncio.run(mo.suggest(U, "p", _d(*COLS)))
    s = {x["title"]: x for x in r["suggestions"]}
    rel = [x["item"] for x in r["suggestions"] if x["kind"] == "rel"]
    assert {(x["from"], x["to"], x.get("inactive", False)) for x in rel} == {("sales.orderdatekey", "dim_date.datekey", False), ("sales.shipdatekey", "dim_date.datekey", True), ("sales.customerkey", "customers.customerkey", False),
                                                                             ("sales.product_id", "dim_products.id", False), ("customers.country_id", "countries.id", False)}
    assert "96%" in s["sales.shipdatekey → dim_date.datekey"]["why"] and "only one way" in s["sales.shipdatekey → dim_date.datekey"]["why"] and "100%" in s["sales.orderdatekey → dim_date.datekey"]["why"]
    assert next(x for x in r["suggestions"] if x["kind"] == "date")["item"] == {"date": "dim_date.fulldate", "offer": ["ytd", "py", "yoy"]}
    ms = {x["item"]["name"]: x["item"]["expression"] for x in r["suggestions"] if x["kind"] == "measure"}
    assert ms == {"total_quantity": "sum(quantity)", "total_sales": "sum(salesamount)", "sales_rows": "count(*)"}
    assert next(x for x in r["suggestions"] if x["kind"] == "hide")["item"] == ["customers.country_id", "sales.customerkey", "sales.orderdatekey", "sales.product_id", "sales.shipdatekey"]
    whole = sm.clean(mo.accepted(_d(*COLS), r["suggestions"]))
    sm.Model(whole).sql(["total_sales", "total_sales@yoy"], ["dim_date.year", "countries.name"], [], COLS)
    again = asyncio.run(mo.suggest(U, "p", whole))
    assert again["suggestions"] == []
    with pytest.raises(ApiError, match="isn't in this workspace"):
        asyncio.run(mo.suggest(U, "p", {"tables": [{"name": "x", "table": "elsewhere.dbo.x"}]}))
    for bad in ({"tables": [{"name": "x", "table": 'lh.dbo.x"; drop'}]}, {"tables": [{"name": "nope", "table": "lh.dbo.nope"}]}):
        with pytest.raises(ApiError):
            asyncio.run(mo.suggest(U, "p", bad))


FULL = {"tables": [{"name": "sales", "table": "lh.dbo.sales", "description": "orders: all", "columns": {"amount": "in euros"}}, {"name": "dates", "table": "lh.dbo.dates"}],
        "relationships": [{"from": "sales.k", "to": "dates.k"}, {"from": "sales.ship", "to": "dates.k", "inactive": True}],
        "dimensions": [{"name": "no", "table": "dates", "expression": "date_trunc('month', day)"}],
        "measures": [{"name": "on", "table": "sales", "expression": "sum(\"Amount\") FILTER (WHERE kind <> 'x: #y')", "format": ",.2f", "description": "Yes"}, {"name": "half", "expression": "[on] / 2"},
                     {"name": "shipped", "table": "sales", "expression": "sum(a)", "use": ["sales.ship"]}],
        "views": [{"name": "v", "measures": ["on", "on@ytd"], "by": ["no"]}], "time": {"date": "dates.day", "offer": ["ytd", "yoy"]}, "hidden": ["sales.k"], "layout": {"sales": [10, 20.6], "gone": [1, 1], "dates": ["x", 2]}}


def test_yaml_there_and_back():
    d = sm.clean(FULL)
    assert d["hidden"] == ["sales.k"] and d["layout"] == {"sales": [10, 21]} and d["time"] == {"date": "dates.day", "offer": ["ytd", "yoy"]}
    text = mo.to_yaml(d, "m1")
    name, back = mo.from_yaml(text)
    assert name == "m1" and sm.clean(back) == d and "measures: [on, on@ytd]" in text.replace("'", "") and "uses: [sales.ship]" in text
    assert mo.from_yaml("tables:\n  a: lh.dbo.a\ntime: a.day\nmeasures:\n  n:\n    table: a\n    formula: count(*)\n")[1]["time"] == {"date": "a.day"}
    for bad, why in (("tables: [", "line"), ("- 1", "YAML"), ("tablez:\n  a: b", "tablez"), ("tables: &x\n  a: lh.b.c\nviews: *x", "anchors"), ("measures:\n  a:\n    sql: x", "sql"), ("tables: [a]", "colon"), ("[" * 5000, "YAML"),
                     ("measures:\n  a:\n    formula: x\n    formulas: y", "formulas"), ("time:\n  when: x", "when"), ("relationships:\n  a: b", "list"), ("measures:\n  a:\n    formula: x\n  a:\n    formula: y", "line 4: a is there twice")):
        with pytest.raises(ApiError, match=why):
            mo.from_yaml(bad)
    with pytest.raises(ApiError):
        mo.from_yaml("x" * 400_000)
    with pytest.raises(ApiError):
        mo.from_yaml("!!python/object/apply:os.system ['true']")


def test_only_what_a_question_needs():
    d = {**FULL, "measures": [*FULL["measures"], {"name": "broken", "table": "sales", "expression": "sum("}], "views": [{"name": "bad", "measures": ["nope"], "by": []}]}
    p = mo.pruned(d, ["half@ytd"], ["no"])
    assert [m["name"] for m in p["measures"]] == ["on", "half"] and [x["name"] for x in p["dimensions"]] == ["no"] and "views" not in p
    sm.clean(p)
    with pytest.raises(ApiError):
        sm.clean(mo.pruned(d, ["broken"], []))
    assert mo.pruned(None, [], [])["tables"] == []


def test_agents_dont_see_hidden_columns_or_times_not_offered():
    t = sm.described({"definition": sm.clean({**FULL, "measures": FULL["measures"][:2]}), "types": {}}, {"sales": {"k": "integer", "amount": "double"}, "dates": {"day": "date"}})
    assert "sales.k" not in t and "sales.amount" in t and "@ytd" in t and "@mtd" not in t
    none = sm.clean({**FULL, "time": {"date": "dates.day", "offer": []}})
    assert "@" not in sm.described({"definition": none, "types": {}}, {"dates": {"day": "date"}})


def test_drafts():
    mo.init()
    db.x("delete from semantic_drafts")
    mo.keep_draft("p", 0, "a", "n", {"tables": [{"name": "half", "table": ""}]}, 0)
    mo.keep_draft("p", 0, "a", "n2", {"tables": []}, 5)
    assert mo.draft("p", 0, "a")["name"] == "n2" and mo.draft("p", 0, "b") is None and mo.draft("p", 1, "a") is None
    mo.keep_draft("p", 3, "a", "n", {"tables": []}, 0, [{"kind": "rel"}], "name: x")
    assert mo.draft("p", 3, "a")["suggestions"] == [{"kind": "rel"}] and mo.draft("p", 3, "a")["yaml"] == "name: x" and mo.draft("p", 0, "a")["definition"] == {"tables": []}
    with pytest.raises(ApiError):
        mo.keep_draft("p", 0, "a", "n", {"x": "y" * 700_000}, 0)
    mo.drop_draft("p", 0, "a")
    assert mo.draft("p", 0, "a") is None


def test_words(monkeypatch, trino):
    from app import aiconfig, aifunctions as af
    d = {**_d("sales"), "measures": [{"name": "total", "table": "sales", "expression": "sum(salesamount)"}]}
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: None)
    with pytest.raises(ApiError, match="AI isn't available"):
        asyncio.run(mo.words(U, "p", d, "average"))
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"options": {}})
    monkeypatch.setattr(aiconfig, "allowed", lambda u: True)
    monkeypatch.setattr(af, "_count", lambda *a: None)
    said, got = iter(["I think…", '```json\n{"expression": "[total] / 2", "table": "sales", "format": "weird"}\n```']), []

    async def one(conn, system, text):
        got.append((system, text))
        return next(said), ""

    async def value(user, pid, dd, name):
        assert dd["measures"][-1]["name"] == name and dd["measures"][-1]["table"] == ""
        return {"value": "5", "years": []}
    monkeypatch.setattr(af, "_one_text", one)
    monkeypatch.setattr(mo, "value", value)
    r = asyncio.run(mo.words(U, "p", d, "half  of it"))
    assert r == {"expression": "[total] / 2", "table": "", "format": ",.2f", "value": "5", "years": []} and "salesamount double" in got[0][0] and "half of it" in got[0][1] and "was wrong" in got[1][1]


def test_a_field_made_of_a_related_table(trino, monkeypatch):
    d = {**_d("sales", "customers"), "relationships": [{"from": "sales.customerkey", "to": "customers.customerkey"}], "dimensions": [{"name": "who", "table": "sales", "expression": "customers.name || order_no"}],
         "measures": [{"name": "n", "table": "sales", "expression": "count(*)"}]}
    was, seen = svc.run_sql, []

    async def run(user, q, catalog=None, schema=None, limit=500):
        if "typeof" in q:
            seen.append(q)
            return ["a"], [("varchar",)]
        return await was(user, q, catalog, schema, limit)
    monkeypatch.setattr(svc, "run_sql", run)
    x, cols = asyncio.run(mo.prepared(U, "p", d, ["n"], ["who"]))
    assert x["types"] == {"who": "varchar"} and "LEFT JOIN" in seen[0] and "LEFT JOIN" in sm.model(x).sql(["n"], ["who"], [], cols)
