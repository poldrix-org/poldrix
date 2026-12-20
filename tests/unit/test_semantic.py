"""Semantic models: from measures and fields to SQL."""
import asyncio
import json

import pytest

from app import agents, aiconfig, aiproviders, db, folders, marks, recycle, semantic as sm, services as svc
from app.auth import User
from app.services import ApiError

D = {"tables": [{"name": "sales", "table": "lh.gold.sales"}, {"name": "customers", "table": "lh.gold.customers"}, {"name": "regions", "table": "lh.gold.regions"},
                {"name": "returns", "table": "lh.gold.returns"}],
     "relationships": [{"from": "sales.customer_id", "to": "customers.id"}, {"from": "customers.region_id", "to": "regions.id"}, {"from": "returns.customer_id", "to": "customers.id"}],
     "dimensions": [{"name": "month", "table": "sales", "expression": "date_trunc('month', order_date)"}],
     "measures": [{"name": "revenue", "table": "sales", "expression": "sum(amount - discount)"}, {"name": "orders", "table": "sales", "expression": "count(DISTINCT order_id)"},
                  {"name": "returned", "table": "returns", "expression": "sum(amount) FILTER (WHERE reason <> 'sum(x)')"},
                  {"name": "avg_order", "expression": "[revenue] / nullif([orders], 0)"}, {"name": "net", "expression": "[revenue] - coalesce([returned], 0)"}]}
C = {"sales": {"order_id": "bigint", "customer_id": "bigint", "amount": "double", "discount": "double", "order_date": "date"},
     "customers": {"id": "bigint", "name": "varchar", "region_id": "bigint"}, "regions": {"id": "bigint", "name": "varchar"},
     "returns": {"customer_id": "bigint", "amount": "double", "reason": "varchar"}}


@pytest.fixture
def m():
    return sm.Model(sm.clean(D))


def test_one_table(m):
    assert m.sql(["revenue"], [], [], C, limit=5) == \
        'SELECT "revenue" AS "revenue" FROM (SELECT sum("sales"."amount" - "sales"."discount") AS "revenue" FROM "lh"."gold"."sales" AS "sales" GROUP BY ()) AS _m LIMIT 5'
    s = m.sql(["revenue", "avg_order"], ["month"], [], C, order="revenue")
    assert "date_trunc('month', \"sales\".\"order_date\") AS \"month\"" in s and "GROUP BY 1" in s and 'ORDER BY "revenue" DESC NULLS LAST' in s
    assert '("revenue" / nullif("orders", 0)) AS "avg_order"' in s and s.count('AS "orders"') == 1


def test_joins_go_to_the_one_side_only(m):
    s = m.sql(["revenue"], ["regions.name", "customers.name"], [], C)
    assert s.count("LEFT JOIN") == 2 and 'ON "sales"."customer_id" = "customers"."id"' in s and 'ON "customers"."region_id" = "regions"."id"' in s
    assert '"regions"."name" AS "name"' in s and '"customers"."name" AS "name_2"' in s
    with pytest.raises(ApiError, match="no relationship"):
        m.sql(["returned"], ["sales.order_date"], [], C)


def test_two_fact_tables_meet_after_aggregating(m):
    s = m.sql(["net", "returned"], ["regions.name"], [{"field": "regions.name", "op": "=", "value": "O'Neil"}], C)
    assert s.count("UNION ALL") == 1 and s.count("'O''Neil'") == 2 and 'max("revenue") AS "revenue"' in s and 'NULL AS "returned"' in s
    assert "FILTER (WHERE \"returns\".\"reason\" <> 'sum(x)')" in s and '("revenue" - coalesce("returned", 0)) AS "net"' in s


def test_filters_are_typed(m):
    f = lambda field, op, v=None: m.sql(["revenue"], [], [{"field": field, "op": op, "value": v}], C)
    assert '"sales"."amount" >= 10.5' in f("sales.amount", ">=", "10.5") and "DATE '2026-01-01' AND DATE '2026-01-31'" in f("sales.order_date", "between", ["2026-01-01", "2026-01-31"])
    assert "IN ('a', 'b')" in f("customers.name", "in", ["a", "b"]) and "IS NULL" in f("customers.name", "is null")
    for bad in (("sales.amount", "=", "1 OR 1=1"), ("sales.order_date", "=", "x' OR '1"), ("sales.nope", "=", 1), ("x.y", "=", 1), ("sales.amount", "~", 1), ("sales.order_date", "between", ["2026-01-01"])):
        with pytest.raises(ApiError):
            f(*bad)
    assert sm.literal("2026-01-01T10:00:00Z", "timestamp(6) with time zone") == "TIMESTAMP '2026-01-01 10:00:00 UTC'"
    with pytest.raises(ApiError):
        m.sql(["revenue"], [], [], C, order="1; drop")
    with pytest.raises(ApiError):
        m.sql(["nope"], [], [], C)


def test_what_is_refused():
    def bad(match, **k):
        with pytest.raises(ApiError, match=match):
            sm.clean({**D, **k})
    me = lambda e, **k: [{"name": "x", "table": "sales", "expression": e, **k}]
    for e in ("sum(a); drop table x", "(SELECT 1)", "sum(a -- c\n)", "sum(a /* c */)", "sum((a)", "sum(a))(", "'x", "", "a" * 2001):
        bad("x", measures=me(e))
    bad("made of itself", measures=[{"name": "a", "expression": "[b] + 1"}, {"name": "b", "expression": "[a] + 1"}])
    bad("no measure", measures=[{"name": "a", "expression": "[zz] + 1"}])
    bad("pick the table", measures=me("sum(a)", table="zz"))
    bad("already", dimensions=[{"name": "revenue", "table": "sales", "expression": "a"}])
    bad("two tables", tables=D["tables"] + D["tables"][:1])
    bad("Relationship", relationships=[{"from": "sales.a", "to": "nope.b"}])
    bad("lakehouse.schema.table", tables=[{"name": "t", "table": 'lh.a."x'}])
    sm.clean({**D, "measures": me("count_if(status = 'it''s; -- ok')")})                      # text may hold anything


def test_column_names_that_are_words():
    e, used = sm._qualified('sum("order") + max(date) FILTER (WHERE year > 1)', "t", {"order", "date", "year"})
    assert e == 'sum("t"."order") + max("t"."date") FILTER (WHERE "t"."year" > 1)' and used == {"t"}


U = User(sid="", sub="u", username="u", name="", token="")
run = asyncio.run


@pytest.fixture
def kept(monkeypatch):
    db.init()
    for m_ in (sm, agents, folders, marks, recycle):
        m_.init()
    for t in ("semantic_models", "agents", "recycle"):
        db.x(f"delete from {t}")
    ran = []

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        ran.append(sql)
        if "information_schema.columns" in sql:
            return [], [("gold", {"sales": "sales", "customers": "customers", "regions": "regions", "returns": "returns"}[t], c, typ) for t, cs in C.items() for c, typ in cs.items()]
        if "typeof" in sql:
            return [], [("date",)]
        if "bad_fn" in sql:
            raise ApiError("line 1:8: Function 'bad_fn' not registered")
        if sql.startswith("EXPLAIN (TYPE IO"):
            return [], [(json.dumps({"inputTableColumnInfos": [{"table": {"catalog": "lh", "schemaTable": {"schema": "gold", "table": "sales"}}}]}),)]
        if "information_schema.tables" in sql:
            return [], [("mine", "VIEW")]
        return ["revenue"], [(5,)]
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(sm.lakefiles, "project_of", lambda c: "w" if c == "lh" else "other")
    yield ran
    for t in ("semantic_models", "agents", "recycle"):
        db.x(f"delete from {t}")


def test_saving_checks_every_expression(kept):
    d = {**D, "views": [{"name": "by_month", "measures": ["revenue"], "by": ["month"]}]}
    i = run(sm.save(U, "w", None, "Sales", d))
    x = sm.get("w", i)
    assert x["types"] == {"month": "date"} and sum(s.startswith("EXPLAIN (TYPE VALIDATE)") for s in kept) == 6
    assert "DATE '2026-01-01'" in run(sm.compile(U, x, ["revenue"], ["month"], [{"field": "month", "op": ">=", "value": "2026-01-01"}]))
    for k, msg in (({"measures": [{"name": "m", "table": "sales", "expression": "bad_fn(amount)"}]}, "Measure m: There.s no function"),
                   ({"relationships": [{"from": "sales.nope", "to": "customers.id"}]}, "no column nope"),
                   ({"tables": [{"name": "t", "table": "lh2.a.b"}], "relationships": [], "dimensions": [], "measures": []}, "isn't in this workspace"),
                   ({"views": [{"name": "v", "measures": ["zz"]}]}, "no measure zz")):
        with pytest.raises(ApiError, match=msg):
            run(sm.save(U, "w", None, "other", {**D, **k}))
    with pytest.raises(ApiError, match="already"):
        run(sm.save(U, "w", None, "sales", D))


def test_base_views_and_their_measures(kept):
    x = sm.get("w", run(sm.save(U, "w", None, "sales", D)))
    sql, names = sm.base_view(x, "sales", C)
    assert sql.count("LEFT JOIN") == 2 and '"customers"."name" AS "customers_name"' in sql and '"sales"."amount" AS "amount"' in sql and 'AS "month"' in sql
    assert sm.metric(x, "revenue", C, names) == 'sum("amount" - "discount")' and sm.metric(x, "returned", C, names) is None
    assert sm.metric(x, "avg_order", C, names) == '(sum("amount" - "discount")) / nullif((count(DISTINCT "order_id")), 0)' and sm.metric(x, "net", C, names) is None


def test_no_measures_counted_per_row_of_another_table(kept):
    d = {**D, "measures": [*D["measures"], {"name": "customers_n", "table": "customers", "expression": "count(*)"}, {"name": "per_customer", "expression": "[revenue] / [customers_n]"}]}
    x = sm.get("w", run(sm.save(U, "w", None, "sales", d)))
    assert {k["name"] for k in sm._metrics(x, "sales_sales", C, sm.base_view(x, "sales", C)[1])} == {"revenue", "orders", "avg_order"}


def test_publishing_again_after_it_failed_half_way(kept, monkeypatch):
    i, real, made = run(sm.save(U, "w", None, "sales", D)), svc.run_sql, []

    async def run_sql(user, sql, *a, **k):
        if "information_schema.tables" in sql:
            return [], [(n, "VIEW") for n in made]
        if sql.startswith("CREATE OR REPLACE VIEW"):
            if made and not fine:
                raise ApiError("Trino went away")
            made.append(sql.split('"')[5])
        return await real(user, sql, *a, **k)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    fine = False
    with pytest.raises(ApiError, match="went away"):
        run(sm.publish(U, "w", i, "lh", "models"))
    fine = True
    assert len(run(sm.publish(U, "w", i, "lh", "models"))["views"]) == 2


def test_publishing(kept, monkeypatch):
    from app import reports as rpt
    sent = {}

    class S:
        def __init__(self, u):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            pass

        async def ensure_dataset(self, lh, s, t):
            return {"sales_sales": 1, "sales_returns": 2}[t]

    async def set_metrics(ds, ms):
        sent[ds] = {m["name"] for m in ms}
    monkeypatch.setattr(rpt, "Superset", S)
    monkeypatch.setattr(rpt, "set_metrics", set_metrics)
    monkeypatch.setattr(rpt, "remember_dataset", lambda *a: None)
    i = run(sm.save(U, "w", None, "sales", {**D, "views": [{"name": "by_month", "measures": ["revenue"], "by": ["month"]}]}))
    r = run(sm.publish(U, "w", i, "lh", "models"))
    assert r["views"] == ["lh.models.sales_sales", "lh.models.sales_returns", "lh.models.by_month"] and r["notes"] == []
    assert sent == {1: {"revenue", "orders", "avg_order"}, 2: {"returned"}} and all("SECURITY INVOKER" in s for s in kept if "CREATE OR REPLACE VIEW" in s)
    assert {m["name"] for m in sm.measures_of("lh", "models", "sales_sales")} == {"revenue", "orders", "avg_order"} and sm.measures_of("lh", "models", "x") == []
    run(sm.give(U, 7, "lh", "models", "sales_returns"))
    run(sm.give(U, 8, "lh", "models", "by_month"))
    assert sent[7] == {"returned"} and 8 not in sent
    run(sm.save(U, "w", i, "sales", {**D, "views": [{"name": "mine", "measures": ["revenue"], "by": []}]}))
    with pytest.raises(ApiError, match="didn't make"):
        run(sm.publish(U, "w", i, "lh", "models"))
    run(sm.save(U, "w", i, "sales", D))
    assert run(sm.publish(U, "w", i, "lh", "models"))["dropped"] == ["lh.models.by_month"]


def test_an_agent_with_a_model(kept, monkeypatch):
    i = run(sm.save(U, "w", None, "sales", D))
    with pytest.raises(ApiError):
        agents.save("w", None, "a", [], "", "", U)
    aid = agents.save("w", None, "a", [], "", "", U, i)
    with pytest.raises(ApiError, match="use this model"):
        recycle.semantic("w", i, U)
    seen = {}
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "x"})

    async def chat(conn, system, msgs, tools, call):
        seen.update(system=system, tools=[t["name"] for t in tools])
        yield {"t": "tool", "name": "query_model", "args": {}}
        seen["bad"] = await call("query_model", {"measures": ["nope"]})
        seen["ok"] = await call("query_model", {"measures": ["revenue"], "by": ["month"]})
        yield {"t": "text", "v": "It is 5."}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)

    async def go():
        return [json.loads(x) async for x in agents.ask(U, "w", agents.get("w", aid), "How much?", [])]
    ev = run(go())
    assert seen["tools"] == ["query_model", "query"] and "- revenue: sum(amount - discount)" in seen["system"] and "no measure nope" in seen["bad"] and seen["ok"].splitlines()[-1] == "5"
    assert [e["t"] for e in ev] == ["tool", "query", "text", "done"] and 'AS "revenue"' in ev[1]["sql"]

    async def chat2(conn, system, msgs, tools, call):         # an answer that corrects itself is written again, once, from the results
        if not tools:
            seen["again"] = msgs[-1]["content"]
            yield {"t": "text", "v": "Revenue is 5."}
            return
        yield {"t": "tool", "name": "query_model", "args": {}}
        await call("query_model", {"measures": ["revenue"]})
        yield {"t": "text", "v": "It is 4... wait, that's wrong. Let me re-check: it is 5."}
    monkeypatch.setattr(aiproviders, "chat", chat2)
    ev = run(go())
    assert [e["t"] for e in ev] == ["tool", "query", "text", "replace", "done"] and ev[3]["v"] == "Revenue is 5." and "query_model" in seen["again"]
    db.x("delete from agents")
    recycle.semantic("w", i, U)
    run(recycle.restore(U, "w", recycle.list_for("w")[0]["id"]))
    assert sm.list_for("w")[0]["name"] == "sales"


# ── over time, and by an inactive relationship ────────────────────────────
TD = {"tables": [{"name": "sales", "table": "lh.dbo.sales"}, {"name": "dates", "table": "lh.dbo.dates"}, {"name": "products", "table": "lh.dbo.products"}],
      "relationships": [{"from": "sales.order_key", "to": "dates.key"}, {"from": "sales.ship_key", "to": "dates.key", "inactive": True}, {"from": "sales.product", "to": "products.id"}],
      "dimensions": [{"name": "month", "table": "dates", "expression": "date_trunc('month', day)"}],
      "measures": [{"name": "total", "table": "sales", "expression": "sum(amount)"}, {"name": "cost", "table": "sales", "expression": "sum(cost)"}, {"name": "profit", "expression": "[total] - [cost]"},
                   {"name": "shipped", "table": "sales", "expression": "sum(amount)", "use": ["sales.ship_key"]}],
      "views": [{"name": "v", "measures": ["total", "total@ytd"], "by": ["month"]}], "time": {"date": "dates.day"}}
TC = {"sales": {"order_key": "integer", "ship_key": "integer", "product": "integer", "amount": "double", "cost": "double", "at": "date"}, "dates": {"key": "integer", "day": "date", "year": "integer"}, "products": {"id": "integer", "name": "varchar"}}


def test_inactive_relationships():
    import pytest
    from app import semantic as s
    from app.services import ApiError
    d = s.clean(TD)
    assert d["relationships"][1]["inactive"] is True and "inactive" not in d["relationships"][0] and d["measures"][3]["use"] == ["sales.ship_key"] and d["time"] == {"date": "dates.day"}
    m = s.Model(d)
    q = m.sql(["total", "shipped"], ["dates.year"], [], TC)
    assert q.count("LEFT JOIN") == 2 and '"sales"."order_key" = "dates"."key"' in q and '"sales"."ship_key" = "dates"."key"' in q and "UNION ALL" in q
    assert "ship_key" not in m.sql(["total"], ["dates.year"], [], TC)
    bad = lambda **k: s.clean({**TD, **k})                                                                          # noqa: E731
    for ms in ([{"name": "x", "table": "sales", "expression": "sum(amount)", "use": ["sales.order_key"]}], [{"name": "x", "table": "sales", "expression": "sum(amount)", "use": "nope"}],
               [{"name": "t", "table": "sales", "expression": "sum(amount)"}, {"name": "x", "expression": "[t] * 2", "use": ["sales.ship_key"]}]):
        with pytest.raises(ApiError):
            bad(measures=ms, views=[])
    assert s.metric({"definition": d, "types": {}}, "shipped", TC, {}) is None


def test_over_time():
    import pytest
    from app import semantic as s
    from app.services import ApiError
    m = s.Model(s.clean(TD))
    for t in s.TIMES:
        for by, f in (([], []), (["dates.year"], []), (["month", "products.name"], [{"field": "dates.year", "op": "=", "value": 2024}, {"field": "products.name", "op": "=", "value": "x"}])):
            q = m.sql([f"total@{t}", "profit", f"profit@{t}"], by, f, TC, order=f"total@{t}")
            assert f'AS "total_{t}"' in q and f'ORDER BY "total_{t}"' in q and q.count("(") == q.count(")")
    q = m.sql(["total@ytd"], ["dates.year", "products.name"], [{"field": "dates.year", "op": "=", "value": 2024}, {"field": "products.name", "op": "=", "value": "x"}], TC)
    inner, outer = q[q.index(" JOIN (SELECT c._k0"):q.index(") AS _p")], q[q.index(") AS _p"):]
    assert '"dates"."year" = 2024' in inner and "products" not in inner and "\"products\".\"name\" = 'x'" in outer and '"year" = 2024' not in outer      # (the year decides the dates, the product the rows)
    assert "@py" in m.sql(["total@yoy"], [], [], TC) and "nullif" in m.sql(["total@yoy"], [], [], TC)
    for bad in ("total@", "total@nope", "nope@ytd", "total@ytd@qtd"):
        if bad != "total@":
            with pytest.raises(ApiError):
                m.sql([bad], [], [], TC)
    with pytest.raises(ApiError, match="Time"):
        s.Model(s.clean({k: v for k, v in TD.items() if k not in ("time", "views")})).sql(["total@ytd"], [], [], TC)
    for d in ("nope.x", "dates", "dates.day; drop"):
        with pytest.raises(ApiError, match="Time"):
            s.clean({**TD, "time": {"date": d}})
    with pytest.raises(ApiError, match="date or a timestamp"):
        s.Model(s.clean({**TD, "time": {"date": "dates.year"}})).sql(["total@ytd"], [], [], TC)
    # the date in the counted table itself: only what's made of it decides the dates
    own = s.Model(s.clean({**TD, "time": {"date": "sales.at"}, "dimensions": [{"name": "m", "table": "sales", "expression": "date_trunc('month', at)"}], "views": []}))
    q = own.sql(["total@mtd"], ["m", "sales.product"], [], TC)
    assert '_p._k0 AS "m"' in q and '"sales"."product" AS "product"' in q
    clash = s.Model(s.clean({**TD, "measures": [*TD["measures"], {"name": "total_ytd", "table": "sales", "expression": "max(amount)"}]}))
    with pytest.raises(ApiError, match="same name"):
        clash.sql(["total@ytd", "total_ytd"], [], [], TC)


def test_shown_formats():
    from app import semantic as s
    d = s.clean({**TD, "measures": [{"name": "total", "table": "sales", "expression": "sum(amount)", "format": ",.2f"}, {"name": "n", "table": "sales", "expression": "count(*)", "format": "~s"},
                                    {"name": "usd", "table": "sales", "expression": "sum(amount)", "format": "$,.0f"}]})
    rows = s.shown({"definition": d}, ["year", "total", "total_yoy", "n", "usd"], [[2024, 1234.5678, 0.0991, 7, 1234.5], [None, None, None, None, None]])
    assert rows == [[2024, "1,234.57", "9.9%", 7, "$1,234"], ["–"] * 5]


def test_a_date_that_isnt_in_a_date_table():
    """Several rows a day (orders): only what's made of the date says which dates are meant; a stored year can't."""
    import pytest
    from app import semantic as s
    from app.services import ApiError
    d = s.clean({"tables": [{"name": n, "table": f"lh.dbo.{n}"} for n in ("lines", "orders", "customers")], "time": {"date": "orders.order_date"},
                 "relationships": [{"from": "lines.order_id", "to": "orders.id"}, {"from": "orders.customer_id", "to": "customers.id"}],
                 "dimensions": [{"name": "y", "table": "orders", "expression": "year(order_date)"}], "measures": [{"name": "total", "table": "lines", "expression": "sum(amount)"}]})
    c = {"lines": {"order_id": "integer", "amount": "double"}, "customers": {"id": "integer", "region": "varchar", "birth_year": "integer"},
         "orders": {"id": "integer", "customer_id": "integer", "order_date": "date", "status": "varchar", "order_year": "integer", "monthname": "varchar", "ship_date": "date"}}
    m = s.model({"definition": d, "types": {"@calendar": "no"}})
    q = m.sql(["total@ytd"], ["y", "customers.region"], [{"field": "orders.status", "op": "=", "value": "x"}], c)
    days, rows = q[q.index(" JOIN (SELECT c._k0"):q.index(") AS _p")], q[q.index(") AS _p"):]
    assert "region" not in days and "status" not in days and '"orders"."status" = \'x\'' in rows and '"customers"."region" AS "region"' in q
    for f in ("orders.order_year", "orders.monthname"):
        with pytest.raises(ApiError, match="several rows a day"):
            m.sql(["total@ytd"], [f], [], c)
        with pytest.raises(ApiError, match="several rows a day"):
            m.sql(["total@py"], [], [{"field": f, "op": "=", "value": 1}], c)
        m.sql(["total"], [f], [], c)                                                          # (as it is: fine)
    m.sql(["total@ytd"], ["customers.birth_year", "orders.ship_date", "orders.status"], [], c)


def test_labels_avoid_base_measures():
    from app import semantic as s
    q = s.Model(s.clean(TD)).sql(["profit"], ["sales.cost"], [], TC)
    assert 'AS "cost_2"' in q and q.count('AS "cost"') == 1


def test_a_table_where_its_called_something():
    import pytest
    from app import semantic as s
    from app.services import ApiError
    for t in ({"name": "lh_1.dbo.sales"}, {"name": "lh_1.dbo.sales", "table": "lh_1.dbo.sales"}, {"table": "lh_1.dbo.sales"}, {"name": "sales", "table": "lh_1.dbo.sales"}):
        assert [(x["name"], x["table"]) for x in s.clean({"tables": [t]})["tables"]] == [("sales", "lh_1.dbo.sales")]
    with pytest.raises(ApiError, match="goes under Table"):
        s.clean({"tables": [{"name": "lh_1.dbo.sales", "table": "lh_1.dbo.other"}]})


def test_why_in_plain_words():
    from app import semantic as s
    from app.services import ApiError
    w = lambda t: s._why(ApiError(t))                                                                    # noqa: E731
    assert w("line 1:8: '\"sales\".\"amount\"' must be an aggregate expression or appear in GROUP BY clause") == "Say how amount is added up, such as sum(amount)."
    assert w("line 1:1: 'sales.amount' must be an aggregate expression or appear in GROUP BY clause") == "Say how amount is added up, such as sum(amount)."
    assert "nullif" in w("line 1:8: Function 'divide' not registered") and "no function foo" in w("Function 'foo' not registered")


def test_names_as_ai_writes_them():
    from app import semantic as s
    m = s.Model(s.clean(TD))
    for o, want in (('"total" DESC', '"total" DESC'), ("total desc", '"total" DESC'), ("total ASC", '"total" ASC'), ('"total DESC"', '"total" DESC'), ("total@ytd", '"total_ytd" DESC')):
        assert f"ORDER BY {want}" in m.sql(["total", "total@ytd"], ["dates.year"], [], TC, order=o)
    assert "date_trunc" in m.sql(["total"], ["dates.month"], [], TC) and "date_trunc" in m.sql(["total"], [], [{"field": '"dates.month"', "op": "is not null"}], TC)


def test_what_the_data_is_of(monkeypatch):
    import asyncio
    from app import semantic as s, services as svc
    d, seen = s.clean(TD), []

    async def run(user, q, catalog=None, schema=None, limit=500):
        seen.append(q)
        return ["a", "b"], [["2022-01-01", "2024-12-31"]] if "min(" in q else [["Bikes"], ["Parts"]]
    monkeypatch.setattr(svc, "run_sql", run)
    x = {"definition": d, "types": {"month": "date"}}
    assert asyncio.run(s.coverage(None, x, TC)) == {"sales": ("2022-01-01", "2024-12-31")} and "LEFT JOIN" in seen[0] and "ship_key" not in seen[0]
    assert asyncio.run(s.coverage(None, {"definition": {**d, "time": {}}, "types": {}}, TC)) == {}
    assert asyncio.run(s.values(None, x, "products.name", TC)) == "products.name holds 'Bikes', 'Parts'" and "goes from 2022-01-01" in asyncio.run(s.values(None, x, "dates.day", TC)) and "goes from" in asyncio.run(s.values(None, x, "month", TC))


def test_conditions_on_measures(m):
    """having: which ones went down or are above a number, by the query (not the AI comparing numbers)."""
    s = m.sql(["revenue", "orders"], ["customers.name"], [], C, order="revenue", having=[{"measure": "revenue", "op": ">", "value": 100}])
    assert s.index('WHERE "revenue" > 100.0') < s.index("ORDER BY") and s.count("(") == s.count(")")
    s = m.sql(["revenue", "orders"], ["customers.name"], [], C, having=[{"measure": "revenue", "op": "<", "value": "orders"}, {"measure": "orders", "op": "!=", "value": "3"}])
    assert 'WHERE "revenue" < "orders" AND "orders" <> 3.0' in s
    from app import semantic as sx
    t = sx.Model(sx.clean(TD))
    q = t.sql(["total", "total@py"], ["products.name"], [{"field": "dates.year", "op": "=", "value": 2024}], TC, having=[{"measure": "total", "op": "<", "value": "total@py"}])
    assert " WHERE " in q[q.rindex(") AS _m"):] and q.count("(") == q.count(")")
    for bad, msg in (({"measure": "net", "op": ">", "value": 1}, "asked for"), ({"measure": "revenue", "op": "like", "value": 1}, "op"),
                     ({"measure": "revenue", "op": ">", "value": "1; drop"}, "no measure"), ("revenue > 1", "measure, op, value")):
        with pytest.raises(ApiError, match=msg):
            m.sql(["revenue"], ["customers.name"], [], C, having=[bad])


def test_agent_states_conditions():
    assert agents.in_words(["units", "units@py"], ["product"], [], "", set(), [{"measure": "units", "op": "<", "value": "units@py"}]) == \
        "units, units py by product having units < units py"


def test_sql_whose_line_breaks_were_lost():
    """Words run into the keyword after them get their space back; what's quoted and what parses stays as it is."""
    bad = ("WITH y AS (SELECT i.product, SUM(o.qty) as total_qtyFROM cmp.dbo.orders oJOIN cmp.dbo.items i ON o.item_id = i.idWHERE YEAR(o.d) IN (2023, 2024)"
           "GROUP BY i.product)SELECT * FROMy")
    assert agents.unglued(bad) == ("WITH y AS (SELECT i.product, SUM(o.qty) as total_qty FROM cmp.dbo.orders o JOIN cmp.dbo.items i ON o.item_id = i.id WHERE YEAR(o.d) IN (2023, 2024)"
                                   " GROUP BY i.product) SELECT * FROM y")
    q = """SELECT sum(IF(year(d) = 2024, qty)) AS sales_2024FROM t WHERE name = 'aFROM bWHERE' AND "colFROM" > 1"""
    assert agents.unglued(q) == """SELECT sum(IF(year(d) = 2024, qty)) AS sales_2024 FROM t WHERE name = 'aFROM bWHERE' AND "colFROM" > 1"""
    ok = "SELECT userID, createdAt, isOK FROM t WHERE a = 1 AND b = 2 ORDER BY c LIMIT 5"
    assert agents.unglued(ok) == ok


def test_an_agent_puts_lost_line_breaks_back(monkeypatch):
    ran = []

    async def reads(user, sql, lh):
        if "qtyFROM" in sql:
            raise ApiError("line 1:30: mismatched input 'cmp'")
        return {"lh.dbo.t"}

    async def run_sql(user, sql, catalog=None, limit=None):
        ran.append(sql)
        return ["n"], [[1]]
    monkeypatch.setattr(agents, "reads", reads)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    a = {"tables": ["lh.dbo.t"]}
    r = asyncio.run(agents.query(U, a, "SELECT sum(qty) AS qtyFROM lh.dbo.t", {"lh.dbo.t"}))
    assert r["sql"] == "SELECT sum(qty) AS qty FROM lh.dbo.t" and r["rows"] == [[1]] and ran == [r["sql"]]
    r = asyncio.run(agents.query(U, a, "SELECT nope(FROM", {"lh.dbo.t"}))       # (nothing to put back: its own error)
    assert "error" in r or r["rows"] == [[1]]


def test_folders_and_hierarchies():
    d = {**D, "measures": [{**x, "folder": " Revenue / Margins "} if i == 0 else x for i, x in enumerate(D["measures"])],
         "hierarchies": [{"name": "geo", "levels": ["regions.name", "customers.city"]}]}
    c = sm.clean(d)
    assert c["measures"][0]["folder"] == "Revenue/Margins" and "folder" not in c["measures"][1]
    assert c["hierarchies"] == [{"name": "geo", "levels": ["regions.name", "customers.city"]}]
    for bad, msg in (({"hierarchies": [{"name": "geo", "levels": ["regions.name"]}]}, "2 to 6"),
                     ({"hierarchies": [{"name": "geo", "levels": ["regions.name", "regions.name"]}]}, "2 to 6"),
                     ({"hierarchies": [{"name": "geo", "levels": ["regions.name", "nowhere.x"]}]}, "isn't a field"),
                     ({"hierarchies": [{"name": "geo", "levels": ["regions.name", "customers.city"]}] * 2}, "two hierarchies"),
                     ({"measures": [{**D["measures"][0], "folder": "a/b/c/d"}] + D["measures"][1:]}, "folder")):
        with pytest.raises(ApiError, match=msg):
            sm.clean({**D, **bad})
    text = sm.described({"definition": c, "types": {}}, {})
    assert "Drill path geo: regions.name > customers.city" in text


def test_yaml_keeps_folders_and_hierarchies():
    from app import modeling
    d = sm.clean({**D, "measures": [{**D["measures"][0], "folder": "Sales"}] + D["measures"][1:],
                  "hierarchies": [{"name": "geo", "levels": ["regions.name", "customers.city"]}]})
    name, back = modeling.from_yaml(modeling.to_yaml(d, "m"))
    c = sm.clean(back)
    assert c["hierarchies"] == d["hierarchies"] and c["measures"][0]["folder"] == "Sales" and name == "m"


def test_big_ids_stay_exact():
    import decimal
    from app import modeling
    assert modeling._plain(2**60) == str(2**60) and modeling._plain(decimal.Decimal(2**60)) == str(2**60)
    assert modeling._plain(7) == 7 and modeling._plain(decimal.Decimal("1.5")) == 1.5


def test_formats_of_an_answer_and_dollars_as_a_person_reads_them():
    x = {"definition": {"measures": [{"name": "revenue", "format": "$,.0f"}, {"name": "price", "format": "$,.2f"}, {"name": "margin", "format": ".1%"},
                                     {"name": "rows", "format": ""}]}}
    f = sm.formats(x)
    assert f["revenue"] == f["revenue_ytd"] == "$,.0f" and f["revenue_yoy"] == ".1%" and "rows" not in f
    assert sm.shown(x, ["revenue", "price", "margin", "rows"], [[1234567.4, -5.5, 0.123, 7], [None, 0, 0, 0]]) == [
        ["$1,234,567", "-$5.50", "12.3%", 7], ["–", "$0.00", "0.0%", 0]]
