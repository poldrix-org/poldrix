"""Hand-overs (docs/sharing.md): references to a moved table, and Studio's records of it moving along."""
import json
from types import SimpleNamespace as U

import pytest

from app import datagov, db, handover, openlineage, quality, tablesecurity
from app.services import ApiError


def test_references_in_any_quoting():
    t = ("shop_gold", "core", "fact_sales")
    assert handover.references("select * from shop_gold.core.fact_sales s", *t)
    assert handover.references('from "shop_gold"."core"."fact_sales"', *t)
    assert handover.references("FROM `shop_gold`.`core`.`fact_sales`", *t)
    assert handover.references('{"sql": "select * from \\"shop_gold\\".\\"core\\".\\"fact_sales\\""}', *t)
    assert not handover.references("select * from shop_gold.core.fact_sales_v2", *t)
    assert not handover.references("select * from x_shop_gold.core.fact_sales", *t)
    assert not handover.references("select * from shop_gold.core.fact_sales2", *t)


def test_rewrite_keeps_the_quoting():
    old, new = ("shop_gold", "core", "fact_sales"), ("sales_gold", "core", "fact_sales")
    sql = 'select * from shop_gold.core.fact_sales a join "shop_gold"."core"."fact_sales" b on 1=1 join `shop_gold`.`core`.`fact_sales` c'
    out = handover.rewrite_reference(sql, old, new)
    assert out == 'select * from sales_gold.core.fact_sales a join "sales_gold"."core"."fact_sales" b on 1=1 join `sales_gold`.`core`.`fact_sales` c'
    j = json.dumps({"sql": 'select 1 from "shop_gold"."core"."fact_sales", shop_gold.core.dim_date'})
    out = json.loads(handover.rewrite_reference(j, old, new))["sql"]
    assert out == 'select 1 from "sales_gold"."core"."fact_sales", shop_gold.core.dim_date'


def test_records_move_with_the_table():
    db.init()
    for m in (datagov, openlineage, quality, tablesecurity):
        m.init()
    old, new = ("shop_gold", "core", "fact_sales"), ("sales_gold", "core", "fact_sales")
    for t in ("table_security", "quality_tables", "asset_info", "lineage_writes"):
        db.x(f"delete from {t}")
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition) values (?,?,?,?,?)", "dit", *old, json.dumps({"rows": []}))
    db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values (?,?,?,?)", "dit", *old)
    db.x("insert into asset_info (project_id, ref, description) values (?,?,?)", "dit", "table:shop_gold.core.fact_sales", "Sales lines")
    db.x("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen) values (?,?,?,?,?,?,?,?,?,?)",
         *old, "table", "shop_silver.s.orders", "pipeline", "3", "x", "trino", 1)
    db.x("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen) values (?,?,?,?,?,?,?,?,?,?)",
         "fin_gold", "f", "margin", "table", "shop_gold.core.fact_sales", "pipeline", "9", "x", "trino", 1)
    handover._rekey(old, new, "sales")
    assert db.q("select project_id, catalog from table_security")[0] == {"project_id": "sales", "catalog": "sales_gold"}
    assert db.q("select project_id, catalog from quality_tables")[0] == {"project_id": "sales", "catalog": "sales_gold"}
    assert db.q("select project_id, ref from asset_info")[0] == {"project_id": "sales", "ref": "table:sales_gold.core.fact_sales"}
    assert openlineage.into(*new) and not openlineage.into(*old)
    assert [r["out_table"] for r in openlineage.out_of(*new)] == ["margin"]
    for t in ("table_security", "quality_tables", "asset_info", "lineage_writes"):
        db.x(f"delete from {t}")


def test_an_item_writing_elsewhere_is_found():
    db.init()
    openlineage.init()
    db.x("delete from lineage_writes")
    for out in ("a", "b"):
        db.x("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen) values (?,?,?,?,?,?,?,?,?,?)",
             "lh", "s", out, "table", "lh.s.src", "pipeline", "7:shared/build.ipynb", "x", "spark", 1)
    assert handover._item_writes({"kind": "pipeline", "id": 7, "name": "p"}) == {"lh.s.a", "lh.s.b"}
    assert handover._item_writes({"kind": "notebook", "name": "build"}) == {"lh.s.a", "lh.s.b"}
    assert handover._item_writes({"kind": "pipeline", "id": 8, "name": "q"}) == set()
    db.x("delete from lineage_writes")


def test_a_lake_view_moves_with_its_names_in_full():
    v = {"catalog": "shop_gold", "schema": "core", "name": "customer_360", "comment": "One row per customer's",
         "constraints": [{"name": "has_id", "check": "customer_id IS NOT NULL", "trino": "customer_id IS NOT NULL", "action": "drop"}],
         "select_sql": "WITH x AS (SELECT 1 AS k) SELECT d.customer_id, s.n FROM core.dim_customer d "
                       "JOIN shop_gold.core.dim_date dd ON 1=1 JOIN shop_silver.sales.orders s ON s.c = d.customer_id JOIN x ON 1=1"}
    moves = {("shop_gold", "core", "dim_customer"): ("shop_sales", "core", "dim_customer"),
             ("shop_gold", "core", "customer_360"): ("shop_sales", "core", "customer_360")}
    sql = handover.lake_view_statement(v, ("shop_sales", "core", "customer_360"), moves)
    assert sql.startswith("CREATE OR REPLACE MATERIALIZED LAKE VIEW shop_sales.core.customer_360 (CONSTRAINT has_id CHECK (customer_id IS NOT NULL) ON MISMATCH DROP)")
    assert "COMMENT 'One row per customer''s'" in sql
    assert "shop_sales.core.dim_customer" in sql and "shop_gold.core.dim_date" in sql and "shop_silver.sales.orders" in sql
    assert sql.endswith("JOIN x ON 1 = 1")                              # (the CTE's name isn't given a lakehouse)
    from app import lakeviews
    again = lakeviews.parse_create(sql, "shop_sales", "trino")
    assert ("shop_sales", "core", "dim_customer") in again["deps"] and ("shop_gold", "core", "dim_date") in again["deps"]
    assert again["constraints"][0]["action"] == "drop" and again["comment"] == "One row per customer's"



def test_a_lake_view_reads_a_product_view_under_its_versioned_name():
    """Switching to a product (productswitch.py): a table read under another name; columns qualified by the old name
    (or by an alias) still resolve."""
    v = {"catalog": "fin", "schema": "finance", "name": "profit", "comment": "", "constraints": [],
         "select_sql": "SELECT fact_sales.revenue, c.customer_name FROM shop_sales.core.fact_sales "
                       "JOIN shop_sales.core.dim_customer c ON c.customer_id = fact_sales.customer_id"}
    moves = {("shop_sales", "core", "fact_sales"): ("fin", "product_sales", "fact_sales__v1_0"),
             ("shop_sales", "core", "dim_customer"): ("fin", "product_sales", "dim_customer__v1_0")}
    sql = handover.lake_view_statement(v, ("fin", "finance", "profit"), moves)
    assert "FROM fin.product_sales.fact_sales__v1_0 AS fact_sales" in sql and "JOIN fin.product_sales.dim_customer__v1_0 AS c" in sql
    assert "shop_sales" not in sql

def test_the_moved_record_wins_over_one_made_with_the_new_table():
    db.init()
    datagov.init()
    db.x("delete from asset_info")
    db.x("insert into asset_info (project_id, ref, description, owner_name) values (?,?,?,?)", "dit", "table:a.s.t", "Old words", "Ann")
    db.x("insert into asset_info (project_id, ref, description, owner_name) values (?,?,?,?)", "sales", "table:b.s.t", "From the comment", "")
    handover._rekey(("a", "s", "t"), ("b", "s", "t"), "sales")
    assert db.q("select ref, description, owner_name from asset_info") == [{"ref": "table:b.s.t", "description": "Old words", "owner_name": "Ann"}]
    db.x("delete from asset_info")


def test_lake_views_are_remade_as_their_workspace_identity(monkeypatch):
    """A hand-over, switch or version move re-makes other workspaces' lake views as the workspace identity that refreshes
    them: as the person, masks holding for that person would be stored in them."""
    import asyncio
    from app import lakefiles, lakeviews, pipelines as pl

    class P:
        username = "admin"
    ident = object()

    async def identity_user(pid):
        if pid == "broken":
            raise RuntimeError("keycloak away")
        return ident
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales_lh": "sales", "bare_lh": "bare", "x_lh": "broken"}.get(c))
    monkeypatch.setattr(pl, "identity", lambda pid: None if pid == "bare" else {"id": 1})
    monkeypatch.setattr(pl, "identity_user", identity_user)
    assert asyncio.run(lakeviews.as_owner("sales_lh", P)) is ident
    assert asyncio.run(lakeviews.as_owner("bare_lh", P)) is P            # (no identity: the person)
    import pytest
    from app.services import ApiError
    with pytest.raises(ApiError):                                          # (identity there but unusable: refused, not the person)
        asyncio.run(lakeviews.as_owner("x_lh", P))


def _plan_env(monkeypatch, products_):
    """handover.plan with the platform around it stubbed: sales_lh (p-sales) hands dbo.orders over to ops_lh (p-ops)."""
    import asyncio
    from app import definitions, lakefiles, lakeviews, products, productsubs, services as svc, sharing, shortcuts
    db.init(); sharing.init(); shortcuts.init(); productsubs.init(); tablesecurity.init()
    db.x("delete from product_shares")

    async def nothing(*a, **k):
        return None

    async def yes(*a, **k):
        return a[1] == "sales_lh"

    async def none(*a, **k):
        return []

    async def export(*a, **k):
        return {}, None

    async def roles(*a, **k):
        return {}
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales_lh": "p-sales", "ops_lh": "p-ops"}.get(c))
    monkeypatch.setattr(handover, "_admin", nothing)
    monkeypatch.setattr(handover, "_is_table", yes)
    monkeypatch.setattr(handover, "_builders", lambda *a: ([], []))
    monkeypatch.setattr(handover, "_readers_of_moved", lambda keys: [])
    monkeypatch.setattr(handover, "quality_steps_emptied", lambda *a: [])
    monkeypatch.setattr(svc, "workspaces", none)
    monkeypatch.setattr(svc, "_ops", nothing)
    monkeypatch.setattr(svc, "roles", roles)
    monkeypatch.setattr(shortcuts, "get", lambda *a: None)
    monkeypatch.setattr(sharing, "of_table", lambda *a: [])
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(lakeviews, "get", lambda *a: None)
    monkeypatch.setattr(products, "all_products", lambda: products_)
    return lambda: asyncio.run(handover.plan(object(), "sales_lh", ["dbo.orders"], "ops_lh"))["problems"]


def test_a_table_a_product_reads_isnt_handed_over(monkeypatch):
    """A hand-over makes the moved table's shares "hand-over" shares, for good. A table a data product
    reads through its view, or holds in a live version its draft has dropped, or that a subscription shares, is a problem in
    the plan, not only one in the product's draft (else ending the subscription no longer takes the share back)."""
    from app import productlife, productviews
    p = {"id": 7, "name": "Sales orders", "catalog": "sales_lh", "tables": [{"schema": "gold", "table": "v_orders"}]}
    monkeypatch.setattr(productlife, "live", lambda pid: [])
    monkeypatch.setattr(productviews, "reach", lambda p_, tabs: {"tables": [("dbo", "orders")] if tabs else [], "views": [("gold", "v_orders")] if tabs else []})
    problems = _plan_env(monkeypatch, [p])
    assert any("data product Sales orders" in x for x in problems()), problems()            # (read by the product's view)

    q = {"id": 8, "name": "Old orders", "catalog": "sales_lh", "tables": []}
    monkeypatch.setattr(productlife, "live", lambda pid: [{"tables": [{"schema": "dbo", "table": "orders"}]}] if pid == 8 else [])
    monkeypatch.setattr(productviews, "reach", lambda p_, tabs: {"tables": [(x["schema"], x["table"]) for x in tabs], "views": []})
    problems = _plan_env(monkeypatch, [q])
    assert any("data product Old orders" in x for x in problems()), problems()              # (in a live version only)

    problems = _plan_env(monkeypatch, [])
    assert problems() == []
    db.x("insert into product_shares values (1, 'sales_lh', 'dbo', 'orders', 'p-fin')")
    assert any("subscriptions" in x for x in problems()), problems()                         # (a subscription shares it)
    db.x("delete from product_shares")


def test_a_hand_over_that_fails_in_step_one_takes_back_what_it_made(monkeypatch):
    """When the copy's rows don't match (a pipeline still appends) the hand-over stops; the target's
    copies go (out of its dropped tables too), the rules held for them and the shares made for the target are taken back,
    and the shortcut the table was to replace is made again: a new plan finds things as they were."""
    import asyncio
    from app import definitions, dropped, lakefiles, lakeviews, services as svc, sharing, shortcuts
    db.init(); sharing.init(); shortcuts.init(); tablesecurity.init()
    db.x("delete from table_shares")
    db.x("delete from table_security where catalog in ('sales_lh', 'ops_lh')")
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
         "values ('p-sales', 'sales_lh', 'dbo', 'orders', '{\"rows\": [], \"columns\": []}', '{}', '{}', 'x', 0)")
    plan = {"problems": [], "plan_id": "P", "source": {"lakehouse": "sales_lh"}, "target": {"lakehouse": "ops_lh"},
            "_ids": {"source_pid": "p-sales", "target_pid": "p-ops", "builders": []}, "tables": ["dbo.orders"], "lake_views": [],
            "shares_for_target": ["hr_lh.dbo.staff"], "replaces_shortcuts": ["dbo.orders"]}
    sql, made, purged = [], [], []

    async def the_plan(*a, **k):
        return plan

    async def run_sql(user, q, *a, **k):
        sql.append(q)
        if q.startswith("SELECT count(*)"):
            return [], [[10 if "sales_lh" in q else 9]]
        return [], []

    async def drop_table(user, c, s, t, view=False):
        sql.append(f"DROP {'VIEW' if view else 'TABLE'} {c}.{s}.{t}")

    async def nothing(*a, **k):
        return None

    async def none(*a, **k):
        return []

    async def export(*a, **k):
        return {}, None

    async def listed(user, pid, catalog, strict=False):
        return [{"id": "d1", "schema": "dbo", "name": "orders", "at": __import__("time").time()}]

    async def purge(user, pid, catalog, ids):
        purged.append(ids)
        return set()

    async def cut(user, c, s, t, source):
        made.append((c, s, t, source))

    async def tid(*a):
        return "tid"
    monkeypatch.setattr(handover, "plan", the_plan)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales_lh": "p-sales", "ops_lh": "p-ops", "hr_lh": "p-hr"}.get(c))
    monkeypatch.setattr(svc, "workspaces", none)
    monkeypatch.setattr(svc, "_ops", nothing)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(svc, "drop_table", drop_table)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    monkeypatch.setattr(tablesecurity, "refresh", nothing)
    monkeypatch.setattr(tablesecurity, "_wait_opa", nothing)
    monkeypatch.setattr(sharing, "_table_id", tid)
    monkeypatch.setattr(sharing, "sync_table", nothing)
    monkeypatch.setattr(definitions, "export", export)
    monkeypatch.setattr(lakeviews, "get", lambda *a: None)
    monkeypatch.setattr(dropped, "list_for", listed)
    monkeypatch.setattr(dropped, "purge_many", purge)
    monkeypatch.setattr(shortcuts, "create_table", cut)
    with pytest.raises(ApiError, match="9 rows in ops_lh.*Nothing was handed over.*what was made in the target is gone"):
        asyncio.run(handover.apply(U(username="ann", sub="s-ann"), "sales_lh", ["dbo.orders"], "ops_lh", plan_id="P"))
    assert "INSERT INTO \"ops_lh\".\"dbo\".\"orders\" SELECT * FROM \"sales_lh\".\"dbo\".\"orders\"" in sql
    assert "DROP TABLE ops_lh.dbo.orders" in sql and purged == [{"d1"}]
    assert not db.q("select 1 from table_security where catalog='ops_lh'")                  # (the rules held for the copy)
    assert db.q("select 1 from table_security where catalog='sales_lh'")
    assert not db.q("select 1 from table_shares where to_pid='p-ops'")                     # (the share made for the target)
    assert made == [("ops_lh", "dbo", "orders", "sales_lh.dbo.orders")]                     # (its shortcut, made again)
    db.x("delete from table_security where catalog in ('sales_lh', 'ops_lh')")


def test_the_form_opens_with_no_items():
    """form.items (and form["items"] when it isn't there) is the dict's method: it was written into "More items to move"."""
    import re
    from starlette.requests import Request
    from app.main import tpl
    req = Request({"type": "http", "path": "/handover", "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})
    field = lambda form: re.search(r'<textarea name="items"[^>]*>(.*?)</textarea>', tpl.get_template("handover.html").render(  # noqa: E731
        request=req, user=None, nav_workspaces=[], lakehouses=[], plan=None, form=form, error="", past=[], names={}), re.S).group(1)
    assert field({"source": "lh"}) == "" and field({"source": "lh", "items": "pipeline:pl_x"}) == "pipeline:pl_x"


def test_tables_are_ticked_or_typed_when_they_cant_be_listed(monkeypatch):
    import asyncio
    from types import SimpleNamespace as U
    from app import datagov, db, services as svc
    from app.main import tpl
    from app.web import deployments
    db.init()
    db.x("delete from lakehouses where catalog='pick_lh'")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('pick_lh', 'p-pick', 'wh')")
    allowed = {"read_grants"}

    async def acts(user, pid):
        return allowed

    async def refresh(pid, force=False):
        raise ApiError("away")                                     # (what Studio knows will do)
    monkeypatch.setattr(svc, "allowed", acts)
    monkeypatch.setattr(datagov, "refresh", refresh)
    monkeypatch.setattr(datagov, "inventory", lambda pid: [("pick_lh", "dbo", "orders"), ("pick_lh", "dbo", "lines"), ("pick_lh", "product_x", "v"), ("other", "dbo", "t")])
    show = lambda ticked: tpl.get_template("_handover_tables.html").render(                      # noqa: E731
        pick=asyncio.run(deployments._handover_tables(U(sub="s"), "pick_lh", ticked)))
    page = show(["dbo.orders", "dbo.gone"])
    assert page.count('type="checkbox"') == 2 and page.count("checked") == 1 and "Not a table of pick_lh: dbo.gone" in page and "product_x" not in page
    allowed.clear()
    page = show(["dbo.orders"])
    assert "<textarea" in page and "dbo.orders" in page and "type their names" in page
    db.x("delete from lakehouses where catalog='pick_lh'")


def test_private_json_paths_and_locks_follow_the_table():
    """Without its JSON paths, a column with an e-mail address and a phone number was suggested the e-mail mask."""
    from app import history, privatedata, schemamove, tablebranch
    for m in (history, privatedata, tablebranch):
        m.init()
    tables = {"private_json_paths": "column_name", "private_schema_seen": "columns_json", "period_locks": "tag", "iceberg_branches": "branch_name"}

    def where(t):
        return [r["catalog"] + "." + r["schema_name"] for r in db.q(f"select * from {t} where table_name='moving'")]
    for renamed in (False, True):
        for t, col in tables.items():
            db.x(f"delete from {t} where table_name='moving'")
            db.x(f"insert into {t} (catalog, schema_name, table_name, {col}) values ('a','s','moving','x')")
        handover._rekey(("a", "s", "moving"), ("b", "s2", "moving"), "sales", renamed=renamed)
        assert where("private_json_paths") == where("private_schema_seen") == ["b.s2"]
        # a copy starts with a history of its own: no snapshot of the old table is locked or branched there
        assert where("period_locks") == where("iceberg_branches") == (["b.s2"] if renamed else ["a.s"])
    assert schemamove.handover_rows(("b", "s2", "moving")) and not schemamove.handover_rows(("a", "s", "moving"))
    for t in tables:
        db.x(f"delete from {t} where table_name='moving'")
