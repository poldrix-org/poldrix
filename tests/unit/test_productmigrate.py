"""Moving a subscriber's items to another data product version: SQL rewritten in place (renames kept under their old
output names, expressions, SELECT * through a subquery, removed columns stop the item), Python strings, composing."""
from app import productmigrate as pm

V1 = ("cs_lh", "product_customer_360", "customers__v1_0")
CHANGES = {"phone": {"to": "phone_number"}, "delivery_address": {"expr": "concat_ws(', ', address_line_1, city, postal_code)"},
           "fax": {"gone": "the company stopped faxing; use email"}}
MOVES = pm.Moves({V1: {"view": "customers__v2_0", "columns": ["customer_id", "name", "phone", "fax", "delivery_address"], "changes": CHANGES}},
                 catalog="cs_lh", schema="dbo")


def rw(sql):
    return pm.rewrite(sql, MOVES)


def test_untouched_when_not_named():
    r = rw("select 1 from cs_lh.dbo.tickets")
    assert not r["changed"] and r["sql"] == "select 1 from cs_lh.dbo.tickets"


def test_table_only_keeps_formatting_and_comments():
    sql = "SELECT name,\n       customer_id  -- who\nFROM cs_lh.product_customer_360.customers__v1_0\nWHERE name LIKE 'A%'"
    r = rw(sql)
    assert r["changed"] and r["sql"] == sql.replace("__v1_0", "__v2_0") and not r["problems"]


def test_rename_keeps_output_name_and_qualifier():
    r = rw("select c.phone, upper(phone) p2 from cs_lh.product_customer_360.customers__v1_0 c where c.phone is not null")
    assert r["sql"] == ("select c.phone_number AS phone, upper(phone_number) p2 from cs_lh.product_customer_360.customers__v2_0 c "
                        "where c.phone_number is not null")


def test_expression_replaces_column():
    r = rw("select delivery_address from cs_lh.product_customer_360.customers__v1_0")
    assert r["sql"] == ("select (CONCAT_WS(', ', address_line_1, city, postal_code)) AS delivery_address "
                        "from cs_lh.product_customer_360.customers__v2_0")


def test_expression_qualified_in_a_join():
    r = rw("select c.delivery_address, t.id from cs_lh.product_customer_360.customers__v1_0 c join cs_lh.dbo.tickets t on t.cid = c.customer_id")
    assert "(CONCAT_WS(', ', c.address_line_1, c.city, c.postal_code)) AS delivery_address" in r["sql"]
    assert "customers__v2_0 c join cs_lh.dbo.tickets t" in r["sql"]


def test_gone_column_is_a_problem():
    r = rw("select fax from cs_lh.product_customer_360.customers__v1_0")
    assert r["problems"] == ["uses fax of customers__v1_0, which is gone: the company stopped faxing; use email"]


def test_star_reads_through_a_subquery_with_old_names():
    r = rw('select * from "cs_lh"."product_customer_360"."customers__v1_0" c where c.phone > \'0\'')
    assert r["sql"].startswith('select * from (SELECT customer_id, name, phone_number AS phone, '
                               "(CONCAT_WS(', ', address_line_1, city, postal_code)) AS delivery_address FROM "
                               '"cs_lh"."product_customer_360"."customers__v2_0") c where c.phone')
    assert r["notes"] and "fax is gone" in r["notes"][0]


def test_star_without_alias_keeps_the_name():
    r = rw("select * from product_customer_360.customers__v1_0")
    assert r["sql"].endswith("FROM product_customer_360.customers__v2_0) AS customers__v1_0")


def test_quoted_names_stay_quoted():
    r = rw('select "phone" from cs_lh.product_customer_360."customers__v1_0"')
    assert r["sql"] == 'select "phone_number" AS "phone" from cs_lh.product_customer_360."customers__v2_0"'


def test_subquery_and_cte():
    r = rw("with x as (select phone from cs_lh.product_customer_360.customers__v1_0) select phone from x")
    assert r["sql"] == "with x as (select phone_number AS phone from cs_lh.product_customer_360.customers__v2_0) select phone from x"


def test_unparsable_falls_back_to_names():
    r = rw("select phone from cs_lh.product_customer_360.customers__v1_0 where ((")
    assert "customers__v2_0" in r["sql"] and r["notes"]


def test_gone_view():
    m = pm.Moves({V1: {"view": None, "gone": "merged into accounts", "columns": [], "changes": {}}})
    r = pm.rewrite("select 1 from cs_lh.product_customer_360.customers__v1_0", m)
    assert r["problems"] == ["reads customers__v1_0, which is gone: merged into accounts"] and not r["changed"]


def test_python_strings():
    code = ('df = spark.sql("""SELECT phone FROM cs_lh.product_customer_360.customers__v1_0""")\n'
            't = spark.table("cs_lh.product_customer_360.customers__v1_0")\nprint(t["phone"])\n')
    r = pm.rewrite_python(code, MOVES)
    assert 'spark.sql("""SELECT phone_number AS phone FROM cs_lh.product_customer_360.customers__v2_0""")' in r["sql"]
    assert 'spark.table("cs_lh.product_customer_360.customers__v2_0")' in r["sql"]
    assert any("old names" in n for n in r["notes"])


def test_sql_cell():
    r = pm.rewrite_cell("%%sql\nSELECT phone FROM cs_lh.product_customer_360.customers__v1_0", MOVES)
    assert r["sql"] == "%%sql\nSELECT phone_number AS phone FROM cs_lh.product_customer_360.customers__v2_0"


def test_compose_across_majors():
    a = {"columns": {"customers": {"phone": {"to": "phone_number"}, "fax": {"gone": "no fax"}, "addr": {"expr": "concat(street, city)"}}}}
    b = {"tables": {"customers": {"to": "accounts"}}, "columns": {"customers": {"phone_number": {"to": "phone_e164"}, "city": {"to": "town"}}}}
    c = pm.compose(a, b)
    assert c["tables"] == {"customers": {"to": "accounts"}}
    cols = c["columns"]["customers"]
    assert cols["phone"] == {"to": "phone_e164"} and cols["fax"] == {"gone": "no fax"}
    assert cols["addr"] == {"expr": "CONCAT(street, town)"} and cols["city"] == {"to": "town"}


# ── the owner's "what changed", and a subscriber moved with its items ────────────────────────────────────────────
import asyncio  # noqa: E402

import pytest  # noqa: E402

from test_productlife import DANA, MARCO, PRIYA, env  # noqa: E402,F401  (the products fixture: Sales orders 1.0 of orders(id, amount))
from app import agents, apps, datagov, db, items, nbstore, productlife as pl, products as pr, productsubs as ps, reportdefs, sharing  # noqa: E402
from app.services import ApiError  # noqa: E402

run = asyncio.run


@pytest.fixture
def consumer(env, monkeypatch):
    p, log = env
    items.init(); agents.init(); apps.init(); pm.init()
    for t in ("queries", "agents", "product_migrations"):
        db.x(f"delete from {t}")

    async def no_files(pid):
        return []

    async def no_reports(pid):
        return {}, []
    monkeypatch.setattr(nbstore, "list_files", no_files)
    monkeypatch.setattr(reportdefs, "export", no_reports)
    monkeypatch.setattr(apps, "list_for", lambda pid: [])
    monkeypatch.setattr(sharing, "usable", lambda pid, t: True)
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    qid = items.save_query("p-fin", None, "Big orders", "lakehouse:fin_lh",
                           "SELECT id, amount -- money\nFROM fin_lh.product_sales_orders.orders__v1_0\nWHERE amount > 100", MARCO)
    aid = agents.save("p-fin", None, "Orders agent", ["fin_lh.product_sales_orders.orders__v1_0"], "Use orders__v1_0 for orders.",
                      ["Which order in orders__v1_0 is biggest?"], MARCO)
    return p, log, s, qid, aid


def _v2(p):
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("total", "double"), ("day", "date")])
    return pr.update(PRIYA, pr.get(p["id"]), tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "total"]}])


def test_a_major_says_what_changed(consumer):
    p = _v2(consumer[0])
    o = pr.out(p, see_draft=True)
    assert o["draft"]["what_changed"] == [{"gone": "orders.amount", "told": None, "maybe": [], "new": ["total"]}]    # (not alike: offered, not guessed)
    with pytest.raises(ApiError, match="Say how subscribers move.*orders.amount is gone"):
        pr.send(DANA, p)
    with pytest.raises(ApiError, match="a column the new version adds"):
        pr.update(PRIYA, p, changes={"columns": {"orders": {"amount": {"to": "nope"}}}})
    with pytest.raises(ApiError, match="nope isn't a column"):
        pr.update(PRIYA, p, changes={"columns": {"orders": {"amount": {"expr": "nope * 2"}}}})
    with pytest.raises(ApiError, match="still there"):
        pr.update(PRIYA, p, changes={"columns": {"orders": {"id": {"gone": "x"}}}})
    with pytest.raises(ApiError, match="say what subscribers use instead"):
        pr.update(PRIYA, p, changes={"columns": {"orders": {"amount": {"gone": " "}}}})
    p = pr.update(PRIYA, p, changes={"columns": {"orders": {"amount": {"to": "total"}}}})
    got = run(pr.publish(DANA, pr.send(DANA, p)))
    assert got["published"] == "2.0.0" and pr.latest(p["id"])["changes"] == {"columns": {"orders": {"amount": {"to": "total"}}}}
    assert pr.get(p["id"])["changes"] == {}                                     # (the draft starts clean for the next one)
    assert pr.out(pr.get(p["id"]))["version"]["changes"]["columns"]["orders"]["amount"] == {"to": "total"}


def test_plan_apply_undo(consumer):
    p, log, s, qid, aid = consumer
    p = pr.update(PRIYA, _v2(p), changes={"columns": {"orders": {"amount": {"to": "total"}}}})
    run(pr.publish(DANA, pr.send(DANA, p)))
    p = pr.get(p["id"])
    got = run(pm.plan(MARCO, s, p, "2.0"))
    assert got["from"] == "1.0" and got["to"] == "2.0" and got["moves"] == 2 and got["needs_you"] == 0
    assert got["views"][0]["changes"] == {"amount": "renamed to total"}
    q = next(i for i in got["items"] if i["kind"] == "Saved query")
    assert "+SELECT id, total AS amount -- money" in q["diff"]
    out = run(pm.apply(MARCO, s, p, "2.0", plan_id=got["plan_id"]))
    assert out["subscription"]["version"] == "2.0" and len(out["rewritten"]) == 2
    assert items.get_query("p-fin", qid)["sql"] == "SELECT id, total AS amount -- money\nFROM fin_lh.product_sales_orders.orders__v2_0\nWHERE total > 100"
    a = agents.get("p-fin", aid)
    assert a["tables"] == ["fin_lh.product_sales_orders.orders__v2_0"] and a["instructions"] == "Use orders__v2_0 for orders."
    assert a["examples"] == ["Which order in orders__v2_0 is biggest?"]
    assert "fin_lh.product_sales_orders.orders__v1_0" in log["dropped"]
    with pytest.raises(ApiError, match="on 2.0 already"):
        run(pm.plan(MARCO, ps.get(s["id"]), p, "2.0"))
    # undo: back to 1.0, the items as they were (one changed since stays)
    items.save_query("p-fin", qid, "Big orders", "lakehouse:fin_lh", "SELECT 1", MARCO)
    back = run(pm.undo(MARCO, ps.get(s["id"]), p, out["migration"]))
    assert back["subscription"]["version"] == "1.0" and back["left_as_they_are"] == ["Saved query Big orders"]
    assert items.get_query("p-fin", qid)["sql"] == "SELECT 1"
    assert agents.get("p-fin", aid)["tables"] == ["fin_lh.product_sales_orders.orders__v1_0"]
    with pytest.raises(ApiError, match="undone already"):
        run(pm.undo(MARCO, ps.get(s["id"]), p, out["migration"]))


def test_removed_column_stops_the_move_unless_asked(consumer):
    p, log, s, qid, aid = consumer
    p = pr.update(PRIYA, _v2(p), changes={"columns": {"orders": {"amount": {"gone": "Use invoices for money"}}}})
    run(pr.publish(DANA, pr.send(DANA, p)))
    p = pr.get(p["id"])
    got = run(pm.plan(MARCO, s, p, "2.0"))
    assert got["needs_you"] == 1 and "Use invoices for money" in got["items"][0]["problems"][0]
    with pytest.raises(ApiError, match="Look at the plan first"):                     # (no plan, no move)
        run(pm.apply(MARCO, s, p, "2.0"))
    with pytest.raises(ApiError, match="use what the new version removed"):
        run(pm.apply(MARCO, s, p, "2.0", plan_id=got["plan_id"]))
    assert ps.get(s["id"])["version"] == "1.0" and items.get_query("p-fin", qid)["sql"].endswith("amount > 100")
    out = run(pm.apply(MARCO, s, p, "2.0", plan_id=got["plan_id"], leave_broken=True))
    assert out["subscription"]["version"] == "2.0" and out["change_by_hand"][0]["item"] == "Saved query Big orders"
    assert items.get_query("p-fin", qid)["sql"].startswith("SELECT id, amount -- money\nFROM fin_lh.product_sales_orders.orders__v2_0")


def test_a_failing_item_puts_back_what_was_done(consumer, monkeypatch):
    p, log, s, qid, aid = consumer
    p = pr.update(PRIYA, _v2(p), changes={"columns": {"orders": {"amount": {"to": "total"}}}})
    run(pr.publish(DANA, pr.send(DANA, p)))
    p = pr.get(p["id"])

    def broken(*a, **k):
        raise ApiError("agent store down")
    monkeypatch.setattr(agents, "save", broken)
    got = run(pm.plan(MARCO, s, p, "2.0"))
    with pytest.raises(ApiError, match="Data agent Orders agent couldn't be changed.*nothing moved"):
        run(pm.apply(MARCO, s, p, "2.0", plan_id=got["plan_id"]))
    assert ps.get(s["id"])["version"] == "1.0" and items.get_query("p-fin", qid)["sql"].endswith("amount > 100")
    assert "fin_lh.product_sales_orders.orders__v2_0" in log["dropped"]                # (the new views made for it are gone again)


def test_retirement_repoints_what_studio_can(consumer):
    import datetime as dt
    p, log, s, qid, aid = consumer
    p = pr.update(PRIYA, pr.get(p["id"]), tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "day"]}])
    run(pr.publish(DANA, pr.send(DANA, p)))                                     # 1.1.0
    p = pr.get(p["id"])
    run(pl.deprecate(PRIYA, p, "1.0", (pl.today() + dt.timedelta(days=3)).isoformat(), "Use 1.1"))
    run(pl.tick(pl.today() + dt.timedelta(days=3)))
    assert ps.get(s["id"])["version"] == "1.1"
    assert items.get_query("p-fin", qid)["sql"].startswith("SELECT id, amount -- money\nFROM fin_lh.product_sales_orders.orders__v1_1")
    assert agents.get("p-fin", aid)["tables"] == ["fin_lh.product_sales_orders.orders__v1_1"]
    assert pm.migrations(s["id"])[0]["by"] == "Studio"


def test_a_lake_view_is_replaced():
    assert pm.replacing("-- daily\nCREATE MATERIALIZED LAKE VIEW IF NOT EXISTS s.v AS SELECT 1") == "-- daily\nCREATE OR REPLACE MATERIALIZED LAKE VIEW s.v AS SELECT 1"
    assert pm.replacing("create or replace materialized lake view s.v as select 1") == "create or replace materialized lake view s.v as select 1"


def test_a_product_ends_with_its_last_version(consumer):
    import datetime as dt
    p, log, s, qid, aid = consumer
    with pytest.raises(ApiError, match="only live version"):
        run(pl.deprecate(PRIYA, p, "1.0", (pl.today() + dt.timedelta(days=3)).isoformat()))
    run(pl.deprecate(PRIYA, p, "1.0", (pl.today() + dt.timedelta(days=3)).isoformat(), "Use the orders feed instead", ends_product=True))
    assert pr.out(pr.get(p["id"]))["status"] == "Ending" and "ends with this version" in log["text"][-1]
    assert [x["name"] for x in pr.search("orders")] == ["Sales orders"]
    run(pl.tick(pl.today() + dt.timedelta(days=3)))
    assert ps.get(s["id"])["status"] == "retired" and pr.out(pr.get(p["id"]))["status"] == "Retired"
    assert pr.search("orders") == []


def test_removing_a_product_also_drops_an_ended_subscriptions_schema(consumer, monkeypatch):
    """Access revoked first, the product removed after: the old subscriber's emptied schema goes too."""
    from types import SimpleNamespace as U
    p, log, s, qid, aid = consumer
    later = []
    monkeypatch.setattr(pl, "drop_schema_later", lambda pid, lh, schema: later.append((pid, lh, schema)))
    run(ps.end(PRIYA, s, p, "Not for marketing lists"))
    assert later == [("p-fin", "fin_lh", "product_sales_orders")]                       # (revoked: the schema follows its views)
    dropped_schemas = []

    async def drop(ops, pid, lh, schema):
        dropped_schemas.append((lh, schema))
        return True
    monkeypatch.setattr(pl, "drop_schema", drop)
    out = run(pl.purge(U(sub="s-adm", username="adm", name="Admin", kind="admin"), pr.get(p["id"]), "Demo reset"))
    assert sorted(dropped_schemas) == [("fin_lh", "product_sales_orders"), ("sales_lh", "product_sales_orders")]
    assert out["subscriptions_ended"] == 0


def test_dropping_a_schema_waits_for_the_catalog(monkeypatch):
    from app import dropped, services as svc_
    monkeypatch.setattr(pl, "DROP_PAUSE", 0)

    async def bin_(user, pid, lh, strict=False):
        return []
    monkeypatch.setattr(dropped, "list_for", bin_)
    monkeypatch.setattr(sharing, "_warehouse", lambda lh: f"wh-{lh}")
    tries = []

    async def rest(ops, method, path, **k):
        tries.append(path)
        if len(tries) < 3:
            raise ApiError("409 Namespace is not empty")
    monkeypatch.setattr(svc_, "_rest", rest)
    assert run(pl.drop_schema(None, "p-fin", "fin_lh", "product_x")) is True and len(tries) == 3
    tries.clear()

    async def full(ops, method, path, **k):
        tries.append(path)
        raise ApiError("409 Namespace is not empty")                     # (someone's own table in it: it stays)
    monkeypatch.setattr(svc_, "_rest", full)
    assert run(pl.drop_schema(None, "p-fin", "fin_lh", "product_x")) is False and len(tries) == pl.DROP_TRIES


def test_close_names_are_guessed(consumer):
    p = consumer[0]
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount_usd", "double"), ("fax_note", "varchar")])
    p = pr.update(PRIYA, pr.get(p["id"]), tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount_usd", "fax_note"]}])
    assert pr.out(p, see_draft=True)["draft"]["what_changed"][0]["maybe"] == ["amount_usd"]


def test_a_platform_admin_removes_a_product_altogether(consumer, monkeypatch):
    from types import SimpleNamespace as U
    p, log, s, qid, aid = consumer
    admin = U(sub="s-adm", username="adm", name="Admin", kind="admin")
    with pytest.raises(ApiError, match="Say why"):
        run(pl.purge(admin, p, " "))
    from app import dropped
    emptied = []

    async def bin_(user, pid, lh, strict=False):
        return [{"id": "t1", "schema": "product_sales_orders"}, {"id": "t2", "schema": "dbo"}]

    async def purge_many(user, pid, lh, ids):
        emptied.append((lh, ids))
        return set()
    monkeypatch.setattr(dropped, "list_for", bin_)
    monkeypatch.setattr(dropped, "purge_many", purge_many)
    rest = []

    async def rest_(ops, method, path, **k):
        rest.append((method, path))
    from app import services as svc_
    monkeypatch.setattr(svc_, "_rest", rest_)
    monkeypatch.setattr(sharing, "_warehouse", lambda lh: f"wh-{lh}")
    out = run(pl.purge(admin, p, "Demo reset"))
    assert sorted(rest) == [("DELETE", "/wh-fin_lh/namespaces/product_sales_orders"), ("DELETE", "/wh-sales_lh/namespaces/product_sales_orders")]
    assert sorted(emptied) == [("fin_lh", {"t1"}), ("sales_lh", {"t1"})]               # (only the product's own schema)
    assert out == {"removed": "Sales orders", "subscriptions_ended": 1}
    assert "fin_lh.product_sales_orders.orders__v1_0" in log["dropped"] and "sales_lh.product_sales_orders.orders__v1_0" in log["dropped"]
    assert log["mail"][-1] == ("p-fin", "The data product Sales orders was removed")
    for t in ("products", "product_versions", "product_subs", "product_shares"):
        assert db.q(f"select count(*) n from {t}")[0]["n"] == 0
    p2 = pr.create(PRIYA, "p-sales", "sales_lh", "Sales orders", description="d", terms="t", tables=[{"schema": "dbo", "table": "orders"}])
    assert p2["name"] == "Sales orders" and p2["slug"] == "sales_orders"                       # (the name is free again)


def test_a_product_counts_in_its_workspace_domain_only(consumer):
    from app import productscore as sc
    p = consumer[0]
    other = datagov.save_domain(None, "Finance", "", "admin")
    db.x("insert into asset_info (project_id, ref, domain_id) values ('p-sales', 'sales_lh.dbo.orders', ?)", other)   # (a table given to Finance)
    assert [x["name"] for x in sc.domain_card(other)["products"]] == []
    assert [x["name"] for x in sc.domain_card(pr.domain(p)["id"])["products"]] == ["Sales orders"]


def test_usage_counts_from_the_first_version_and_is_forgotten_when_subscriptions_change(consumer):
    import time
    from app import productscore as sc
    p, log, s, qid, aid = consumer
    sc.init()

    def q(at):
        db.x("insert into trino_queries (query_id, at, sql, projects) values (?,?,?,?)", f"q{at}", at,
             "select * from fin_lh.product_sales_orders.orders__v1_0", "p-fin")
    first = db.q("select min(at) at from product_versions where product_id=?", p["id"])[0]["at"]
    q(first - 3600)                                                  # (an older product of that name)
    q(time.time())
    assert sc._usage_of(p, [], time.time())["queries"] == 1
    now = time.time()
    db.x("insert or replace into product_usage values (?,?,?)", p["id"], now, "{}")
    assert not sc._queried_since(p, now)
    q(now + 1)                                                       # (the consumer ran a query a minute after the page last worked it out)
    assert sc._queried_since(p, now)
    run(ps.end(MARCO, ps.get(s["id"]), p, by_consumer=True))
    assert not db.q("select 1 from product_usage where product_id=?", p["id"])


def test_a_raw_tables_sort_is_kept_and_renamed():
    from app import reports
    q = reports.query_context(7, "table", {"query_mode": "raw", "all_columns": ["name", "open_balance"],
                                           "order_by_cols": ['["open_balance", false]', '["name", true]', "junk"]})["queries"][0]
    assert q["orderby"] == [["open_balance", False], ["name", True]]
    mv = {"view": "c__v2_0", "columns": ["phone", "fax", "name"], "changes": {"phone": {"to": "phone_number"}, "fax": {"gone": "no fax"}}}
    out = {"problems": [], "notes": []}
    got = pm._chart_cols({"order_by_cols": ['["phone", false]', '["name", true]', '["fax", true]']}, mv, out)
    assert got["order_by_cols"] == ['["phone_number", false]', '["name", true]', '["fax", true]']
    assert out["problems"] == ["a chart sorts by fax, which is gone: no fax"]


def test_shortcuts_and_views_reading_the_old_views_move(monkeypatch):
    """A switched workspace's table shortcuts, and its own views over the product (a product built on it), would break
    when the old views go: they're rewritten too (a view from its catalog metadata, as the query engine won't SHOW CREATE
    a view; renamed columns kept under old names)."""
    import asyncio
    import json
    from app import db, productviews, services as svc, shortcuts
    db.init()
    shortcuts.init()
    productviews.init()
    db.x("delete from shortcuts where catalog='cs_lh'")
    db.x("delete from view_defs where catalog='cs_lh'")
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "cs_lh", "table", "core.customers", json.dumps({"table": ".".join(V1)}), "x", 1)
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "cs_lh", "table", "core.other", json.dumps({"table": "x.y.z"}), "x", 1)
    db.x("insert into view_defs values (?,?,?,?,?,?,?,?,?)", "cs_lh", "care", "c360", "u", f"SELECT phone FROM {'.'.join(V1)}", "", "", "[]", 1)
    sql = f"SELECT c.phone\nFROM\n  {'.'.join(V1)} c"
    meta = {"view-uuid": "u", "current-version-id": 2, "properties": {"comment": "Care's view: it's ours"},
            "versions": [{"version-id": 2, "schema-id": 0, "representations": [{"dialect": "trino", "sql": sql}], "default-namespace": ["care"]}],
            "schemas": [{"schema-id": 0, "fields": [{"name": "phone", "type": "string"}]}]}

    async def ops():
        return object()

    async def rest(o, method, path):
        assert method == "GET" and path.endswith("/views/c360")
        return {"metadata": meta}
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(productviews, "_wh", lambda c: "wh")
    assert asyncio.run(productviews.create_statement("cs_lh", "care", "c360")) == \
        f'CREATE VIEW "cs_lh"."care"."c360" COMMENT \'Care\'\'s view: it\'\'s ours\' SECURITY INVOKER AS\n{sql}'
    assert productviews.get("cs_lh", "care", "c360")["default_schema"] == "care"
    got = []
    asyncio.run(pm._shortcuts_and_views("cs_lh", MOVES, object(), lambda kind, ref, name, before, after, r: got.append((kind, name, after, r))))
    assert [(k, n) for k, n, _, _ in got] == [("shortcut", "cs_lh.core.customers"), ("view", "care.c360")]
    assert got[0][2] == "cs_lh.product_customer_360.customers__v2_0"
    assert got[0][3]["problems"] == ["shows fax, which is gone: the company stopped faxing; use email"]
    assert "c.phone_number AS phone" in got[1][2] and "customers__v2_0" in got[1][2] and "SECURITY INVOKER" in got[1][2]
    assert pm.replacing(got[1][2]).startswith("CREATE OR REPLACE VIEW")
    db.x("delete from shortcuts where catalog='cs_lh'")
    db.x("delete from view_defs where catalog='cs_lh'")


def test_a_diff_keeps_its_lines_apart_without_a_final_newline():
    from app import productmigrate as pm
    d = pm.diff("SELECT a FROM v1 ORDER BY 1", "SELECT a FROM v2 ORDER BY 1")
    assert "-SELECT a FROM v1 ORDER BY 1\n+SELECT a FROM v2 ORDER BY 1\n" in d
    assert pm.diff("x\ny\n", "x\nz\n").splitlines()[-2:] == ["-y", "+z"]
