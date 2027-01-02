"""A data product's views run as the producing workspace (productdefiner.py): subscribers are granted the
version's views, never the tables underneath; the rules of what the views read are restated on them per reader; a view
whose rules can't be restated isn't published; existing subscriptions are switched (only the shares subscriptions alone
needed are taken back); every other view keeps running as its reader."""
import asyncio
import json
from types import SimpleNamespace as U

import pytest

from app import (datagov, db, dlp, lakefiles, maintenance, pipelines as pl, products as pr, productdefiner as pd, productsubs as ps,
                 productviews as pv, productwarranty, sharing, services as svc, shortcuts, tablesecurity as ts, tenant, viewsec)
from app.services import ApiError

REAL_RUN, REAL_REFRESH = pd._run, ts.refresh                           # (the fixture stands in for both; two tests run the real ones)
PRIYA = U(sub="s-priya", username="priya", name="Priya", kind="user")      # Sales: owns the product
DANA = U(sub="s-dana", username="dana", name="Dana", kind="user")          # the domain's owner
MARCO = U(sub="s-marco", username="marco", name="Marco", kind="user")      # Finance: the subscriber
run = asyncio.run
LAKES = {"sales_lh": "p-sales", "fin_lh": "p-fin", "new_lh": "p-new"}
ORDERS = [("id", "bigint"), ("amount", "double"), ("email", "varchar"), ("region", "varchar")]


def meta(sql: str, cols, uuid: str = "vid", catalog: str = "sales_lh", ns=("dbo",)) -> dict:
    return {"view-uuid": uuid, "current-version-id": 1, "schemas": [{"schema-id": 0, "fields": [{"name": n, "type": t} for n, t in cols]}],
            "versions": [{"version-id": 1, "schema-id": 0, "default-catalog": catalog, "default-namespace": list(ns),
                          "representations": [{"type": "sql", "dialect": "trino", "sql": sql}]}]}


def rules(table: str, rows=(), columns=(), catalog="sales_lh", schema="dbo", types=None):
    """A table's own rules (its workspace's admins), as tablesecurity.save keeps them."""
    db.x("insert or replace into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
         "values (?,?,?,?,?,?,'','admin',0)", LAKES[catalog], catalog, schema, table, json.dumps({"rows": list(rows), "columns": list(columns)}),
         json.dumps(types or dict(ORDERS)))


@pytest.fixture
def env(monkeypatch):
    db.init(); datagov.init(); sharing.init(); shortcuts.init(); maintenance.init(); ps.init(); pr.init(); ts.init()
    for t in ("products", "product_versions", "product_subs", "product_shares", "product_sub_needs", "domains", "domain_people",
              "workspace_domains", "table_shares", "view_defs", "view_shares", "view_grants", "product_definer", "table_security"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('sales_lh', 'fin_lh', 'new_lh')")
    for c, pid in LAKES.items():
        db.x("insert into lakehouses (catalog, project_id, warehouse_id) values (?, ?, ?)", c, pid, f"wh-{c}")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: LAKES.get(c))
    datagov.remember_columns("sales_lh", "dbo", "orders", ORDERS)
    datagov.remember_columns("sales_lh", "dbo", "customers", [("id", "bigint"), ("name", "varchar")])
    did = datagov.save_domain(None, "Sales", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    db.x("insert into workspace_domains values ('p-sales', ?, 'admin', 0)", did)
    log = {"made": [], "sub_sql": [], "synced": [], "granted": [], "mail": []}

    async def made(p, sqls):                                         # (as the workspace's identity)
        log["made"].extend(sqls)

    async def run_in(pid, catalog, sqls, user=None):
        log["sub_sql"].extend(sqls)

    async def nothing(*a, **k):
        return None

    async def tid(ops, c, s, t):
        return f"tid-{t}"

    async def sync(c, s, t, ops=None):
        log["synced"].append(f"{c}.{s}.{t}")
        return 0

    async def ops():
        return U(token="ops")

    async def vid(ops, c, s, v):
        return f"vid-{v}"

    async def sync_view(c, s, v, ops=None):
        log["granted"].append(f"{c}.{s}.{v}")
        return 0

    async def refresh(pids=None):
        pd.sync_rules()
        return True

    async def rest(user, method, path, **kw):                       # (the catalog: views hold their owner)
        return {"metadata": {"properties": {"trino.run-as-owner": "ws-sales"}}}
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(pd, "_run", made)
    monkeypatch.setattr(pd, "_wait", nothing)
    monkeypatch.setattr(ts, "refresh", refresh)
    monkeypatch.setattr(svc, "write_opa_data", lambda *a, **k: None)
    monkeypatch.setattr(pr, "_run", lambda p, user, sqls: made(p, sqls))
    monkeypatch.setattr(ps, "_run_in", run_in)
    monkeypatch.setattr(sharing, "_table_id", tid)
    monkeypatch.setattr(sharing, "sync_table", sync)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(ps, "_mail_admins", nothing)
    monkeypatch.setattr(ps, "_mail_owner", nothing)
    monkeypatch.setattr(datagov, "reload_columns", nothing)
    monkeypatch.setattr(dlp, "check_share", lambda *a, **k: None)
    monkeypatch.setattr(tenant, "require", lambda *a: None)
    monkeypatch.setattr(pv, "refresh", nothing)
    monkeypatch.setattr(pv, "view_id", vid)
    monkeypatch.setattr(pv, "sync_view", sync_view)
    yield log
    import sqlite3
    for t in ("private_columns", "dlp_policy", "table_security", "product_definer"):    # (nothing of it left for the others)
        try:
            db.x(f"delete from {t}")
        except sqlite3.OperationalError:
            pass


def _product(name="Sales orders", tables=None, publish=True):
    p = pr.create(PRIYA, "p-sales", "sales_lh", name, description="Orders.", terms="Internal reporting only.",
                  tables=tables or [{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "email", "region"]}])
    if publish:
        run(pr.publish(DANA, pr.send(PRIYA, p)))
    return pr.get(p["id"])


def _subscribe(p):
    return run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))


def _view_rules(view="orders__v1_0", schema="product_sales_orders") -> dict:
    r = db.q("select definition from table_security where catalog='sales_lh' and schema_name=? and table_name=?", schema, view)
    return json.loads(r[0]["definition"]) if r else {}


# ── subscribers read the product's views only ─────────────────────────────────────────────────────────────────────
def test_a_subscriber_gets_the_view_and_nothing_underneath(env):
    """Subscribing never shares the table underneath (a subscriber could read it directly, left-out columns included):
    the view runs as the workspace, is the only thing granted, and shows only the version's columns."""
    p = _product(tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount"]}])      # (email and region left out)
    assert env["made"][-1] == ('CREATE OR REPLACE VIEW "sales_lh"."product_sales_orders"."orders__v1_0" SECURITY DEFINER AS '
                               'SELECT "id", "amount" FROM "sales_lh"."dbo"."orders"')
    s = _subscribe(p)
    assert s["status"] == "active" and s["runs_as"] == pd.DEFINER
    assert not db.q("select 1 from table_shares") and not db.q("select 1 from product_shares") and env["synced"] == []
    assert env["granted"] == ["sales_lh.product_sales_orders.orders__v1_0"]
    assert [(r["catalog"], r["schema_name"], r["view_name"]) for r in db.q("select * from view_shares")] == [
        ("sales_lh", "product_sales_orders", "orders__v1_0")]
    assert env["sub_sql"][-1] == ('CREATE OR REPLACE VIEW "fin_lh"."product_sales_orders"."orders__v1_0" SECURITY INVOKER AS '
                                  'SELECT "id", "amount" FROM "sales_lh"."product_sales_orders"."orders__v1_0"')
    assert "email" not in env["sub_sql"][-1] and "email" not in env["made"][-1]
    assert ps.out(ps.get(s["id"]))["reads"].startswith("the product's views only")


def test_a_view_needs_the_workspace_identity(env, monkeypatch):
    """Its owner is the workspace's identity: without one, nothing is made as a person instead."""
    monkeypatch.setattr(pd, "_run", REAL_RUN)
    monkeypatch.setattr(pl, "identity", lambda pid: None)
    with pytest.raises(pd.Refused, match="no identity"):
        run(pd._run({"project_id": "p-sales", "catalog": "sales_lh"}, ["CREATE VIEW x SECURITY DEFINER AS SELECT 1"]))


# ── the rules of what it reads, per reader ────────────────────────────────────────────────────────────────────────
def test_a_masked_column_stays_masked_per_reader_and_rows_per_reader(env, monkeypatch):
    """Inside the view the base table is read as the workspace (exempt): its mask and row rule are restated on the view,
    and the engine applies those per reader: Mia (in the groups) sees the raw e-mail and the north, Marco neither."""
    rules("orders", rows=[{"people": ["group:north"], "filter": "region = 'north'"}],
          columns=[{"column": "email", "mask": "redact", "except": ["group:care"]}])
    p = _product()
    d = _view_rules()
    assert d["restated"] == [{"from": "sales_lh.dbo.orders", "rows": [{"people": ["group:north"], "filter": "\"region\" = 'north'"}],
                              "columns": [{"column": "email", "mask": "redact", "except": ["group:care"]}]}]
    _subscribe(p)
    monkeypatch.setattr(ts, "refresh", REAL_REFRESH)                 # (the real refresh, with the platform's answers stood in)

    async def ops():
        return U(token="ops")

    async def known(o):
        return []

    async def roles(o, pid):
        return {"p-sales": {"oidc~s-priya": "admin"}, "p-fin": {"oidc~marco": "viewer", "oidc~mia": "viewer"}}.get(pid, {})

    async def readers(o, pid):
        return {"p-fin": {"oidc~marco", "oidc~mia", "oidc~ws-fin"}}.get(pid, set())
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "known_users", known)
    monkeypatch.setattr(svc, "roles", roles)
    monkeypatch.setattr(sharing, "readers", readers)
    monkeypatch.setattr(svc, "write_opa_data", lambda *a, **k: None)
    monkeypatch.setattr(ts, "member_of", lambda: {"oidc~mia": {"group:care", "group:north"}})
    run(ts.refresh())
    got = ts.opa_data()["sales_lh"]["product_sales_orders"]["orders__v1_0"]
    assert "email" in got["users"]["marco"]["masks"] and got["users"]["marco"]["rows"] == ["false"]
    assert "email" not in got["users"]["mia"]["masks"] and got["users"]["mia"]["rows"] == ["(\"region\" = 'north')"]
    assert "s-priya" in got["exempt"] and got["default"]["rows"] == ["false"] and "email" in got["default"]["masks"]
    why = ts.for_person("oidc~marco", "fin_lh.product_sales_orders.orders__v1_0")   # (the subscriber's own view: told whose rules)
    assert why["rows"] and "email" in why["masked"] and any("sales_lh.dbo.orders" in w for w in why["why"])


def test_a_renamed_column_carries_its_rule(env):
    pv.remember("sales_lh", "gold", "orders_v", meta('SELECT id, region AS area, email AS mail FROM dbo.orders', [("id", "long"), ("area", "string"), ("mail", "string")]))
    rules("orders", rows=[{"people": ["*"], "filter": "region <> 'secret' AND {{ email }} IS NOT NULL"}],
          columns=[{"column": "email", "mask": "email", "except": []}])
    _product(tables=["gold.orders_v"])
    d = _view_rules("orders_v__v1_0")
    assert d["restated"][0]["rows"][0]["filter"] == "\"area\" <> 'secret' AND {{ email }} IS NOT NULL"
    assert d["restated"][0]["columns"] == [{"column": "mail", "mask": "email", "except": []}]


@pytest.mark.parametrize("sql,cols,rule,why", [
    ("SELECT id, lower(email) AS mail FROM dbo.orders", [("id", "long"), ("mail", "string")],
     {"columns": [{"column": "email", "mask": "redact", "except": []}]}, "uses it in an expression"),
    ("SELECT id, amount FROM dbo.orders WHERE email LIKE '%@corp.example'", [("id", "long"), ("amount", "double")],
     {"columns": [{"column": "email", "mask": "redact", "except": []}]}, "uses it in a WHERE"),
    ("SELECT id, amount FROM dbo.orders", [("id", "long"), ("amount", "double")],
     {"rows": [{"people": ["*"], "filter": "region = 'north'"}]}, "doesn't show as it is"),
    ("SELECT sum(amount) AS total FROM dbo.orders", [("total", "double")],
     {"rows": [{"people": ["*"], "filter": "region = 'north'"}]}, "aggregates all of its rows"),
    ("SELECT email, sum(amount) AS total FROM dbo.orders GROUP BY email", [("email", "string"), ("total", "double")],
     {"rows": [{"people": ["*"], "filter": "region = 'north'"}]}, "doesn't show as it is"),
    ("SELECT id, region, sum(amount) OVER (PARTITION BY region) AS s FROM dbo.orders", [("id", "long"), ("region", "string"), ("s", "double")],
     {"rows": [{"people": ["*"], "filter": "region = 'north'"}]}, "window function"),
    ("SELECT DISTINCT email FROM dbo.orders", [("email", "string")],
     {"columns": [{"column": "email", "mask": "redact", "except": []}]}, "DISTINCT"),
])
def test_a_rule_that_cant_be_restated_refuses_publishing(env, sql, cols, rule, why):
    pv.remember("sales_lh", "gold", "v", meta(sql, cols))
    rules("orders", **rule)
    p = _product(tables=["gold.v"], publish=False)
    with pytest.raises(ApiError, match=why):
        run(pr.publish(DANA, pr.send(PRIYA, p)))
    assert pr.latest(p["id"]) is None and not any("SECURITY DEFINER" in x for x in env["made"])


def test_rows_grouped_by_the_rules_column_are_fine(env):
    """GROUP BY the very column a row rule filters on: filtering the groups is filtering the rows."""
    pv.remember("sales_lh", "gold", "by_region", meta("SELECT region, sum(amount) AS total FROM dbo.orders GROUP BY region",
                                                     [("region", "string"), ("total", "double")]))
    rules("orders", rows=[{"people": ["*"], "filter": "region = 'north'"}])
    p = _product(tables=["gold.by_region"])
    assert pd.ready(p, pr.latest(p["id"])) and _view_rules("by_region__v1_0")["restated"][0]["rows"][0]["filter"] == "\"region\" = 'north'"


def test_rules_changed_later_close_the_view_and_say_so(env):
    """The admins of the table underneath add a mask the view can't carry: the view is closed (no rows for anyone the rules
    limit), never left open, and its owner is told (product page, governance to-do) and so is whoever saved the rule."""
    pv.remember("sales_lh", "gold", "v", meta("SELECT id, amount * 2 AS doubled FROM dbo.orders", [("id", "long"), ("doubled", "double")]))
    p = _product(tables=["gold.v"])
    assert _view_rules("v__v1_0") == {}                              # (no rules underneath: none on it)
    rules("orders", columns=[{"column": "amount", "mask": "null", "except": []}])
    pd.sync_rules()
    d = _view_rules("v__v1_0")
    assert d["restated"][0]["rows"] == [{"people": ["*"], "filter": "false"}]
    probs = pd.problems(p)
    assert len(probs) == 1 and probs[0]["problem"].startswith("Closed") and "amount of sales_lh.dbo.orders is masked" in probs[0]["problem"]
    assert pd.closed_by("sales_lh", "dbo", "orders") == ["sales_lh.product_sales_orders.v__v1_0"]
    assert pr.out(pr.get(p["id"]))["access_problems"][0]["view"] == "product_sales_orders.v__v1_0"
    assert any(x["kind"] == "access" for x in productwarranty.to_do(PRIYA))
    db.x("delete from table_security where catalog='sales_lh' and schema_name='dbo'")                # (taken off again: open)
    pd.sync_rules()
    assert _view_rules("v__v1_0") == {} and pd.problems(p) == []


def test_the_products_own_rules_hold_on_its_views_too(env):
    """Product rules (on its model) are compiled onto the version's views as well, beside the restated ones: both hold."""
    from app import productrules, semantic
    semantic.init(); productrules.init()
    db.x("delete from product_rules")
    rules("orders", columns=[{"column": "email", "mask": "redact", "except": []}])
    mid = db.x("insert into semantic_models (project_id, name, definition, types, updated_at) values ('p-sales', 'sales', ?, '{}', 0)",
               json.dumps({"tables": [{"name": "orders", "table": "sales_lh.dbo.orders"}], "relationships": [], "measures": [], "dimensions": []}))
    p = _product()
    db.x("update products set model_id=? where id=?", mid, p["id"])
    db.x("insert into product_rules values (?,?,?,?,?)", p["id"], json.dumps({"rows": [{"name": "North", "on": "orders", "people": ["*"], "filter": "region = 'north'"}],
                                                                            "columns": []}), "{}", "priya", 0)
    pd.sync_rules()
    d = _view_rules()
    assert d["model"]["rows"] == [{"people": ["*"], "filter": "region = 'north'", "rule": "North"}] and d["model"]["product"] == "Sales orders"
    assert d["restated"][0]["columns"][0]["column"] == "email"
    res = ts.resolve(d, dict(ORDERS), {"oidc~marco": "viewer"}, {}, [], {})
    assert res["users"]["marco"]["rows"] == ["(region = 'north')"] and "email" in res["users"]["marco"]["masks"]


def test_a_product_rule_on_a_model_table_the_version_lacks_doesnt_close_its_views(env):
    """A mask on a model table that isn't in the version (dropped in a major, or never in the product) doesn't reach its views:
    the version's own masks still hold and nothing closes; a ROW rule on such a table closes that version's views only."""
    from app import productrules, semantic
    semantic.init(); productrules.init()
    db.x("delete from product_rules")
    mid = db.x("insert into semantic_models (project_id, name, definition, types, updated_at) values ('p-sales', 'sales_ka', ?, '{}', 0)",
               json.dumps({"tables": [{"name": "orders", "table": "sales_lh.dbo.orders"},
                                      {"name": "key_accounts", "table": "sales_lh.dbo.key_accounts"}],
                           "relationships": [], "measures": [], "dimensions": []}))
    p = _product()
    db.x("update products set model_id=? where id=?", mid, p["id"])
    masks = [{"name": "Mail", "on": "orders", "column": "email", "mask": "redact", "except": []},
             {"name": "KA names", "on": "key_accounts", "column": "name", "mask": "redact", "except": []}]
    db.x("insert into product_rules values (?,?,?,?,?)", p["id"], json.dumps({"rows": [], "columns": masks}), "{}", "priya", 0)
    pd.sync_rules()
    d = _view_rules()
    assert d["model"]["rows"] == [] and [c["column"] for c in d["model"]["columns"]] == ["email"]
    assert pd.problems(p) == []
    db.x("update product_rules set definition=? where product_id=?", json.dumps(
        {"rows": [{"name": "KA only", "on": "key_accounts", "people": ["*"], "filter": "tier = 'gold'"}], "columns": masks}), p["id"])
    pd.sync_rules()
    assert _view_rules()["model"]["rows"][0]["filter"] == "false"
    db.x("update product_rules set definition=? where product_id=?", json.dumps({"rows": [], "columns": masks}), p["id"])
    run(pd.reconcile())                                              # (the round brings views already made up to date by itself)
    assert _view_rules()["model"]["rows"] == [] and [c["column"] for c in _view_rules()["model"]["columns"]] == ["email"]


# ── existing subscriptions switched at once ───────────────────────────────────────────────────────────────────────
def _old_style(p, log):
    """A subscription as Studio made them before: the product's views ran as their reader, the table was shared whole."""
    db.x("delete from product_definer")
    s = ps.get(db.x("insert into product_subs (product_id, to_pid, lakehouse, major, minor, status, terms_version, terms_hash, accepted_by_sub, "
                    "accepted_by, accepted_at, views) values (?,?,?,?,?,?,?,?,?,?,?,?)", p["id"], "p-fin", "fin_lh", 1, 0, "active", "1.0.0",
                    "h", MARCO.sub, "Marco", 0, json.dumps(["fin_lh.product_sales_orders.orders__v1_0", "fin_lh.product_sales_orders.customers__v1_0"])))
    for t, by in (("orders", ps.BY), ("customers", "an admin")):                 # (customers: also shared by hand, with a reason)
        db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at) values ('p-sales','sales_lh','dbo',?,'p-fin',?,0)", t, by)
        db.x("insert into product_shares values (?,?,?,?,?)", s["id"], "sales_lh", "dbo", t, "p-fin")
    log["made"].clear()
    return s


def test_the_upgrade_switches_an_existing_subscription_and_takes_back_only_its_own_shares(env, monkeypatch):
    p = _product(tables=["dbo.orders", "dbo.customers"])
    s = _old_style(p, env)
    assert not pd.ready(p, pr.latest(p["id"])) and "not switched yet" in ps.out(s)["reads"]
    got = run(pd.reconcile())
    assert got["switched"] == 1 and got["problems"] == 0
    assert [x for x in env["made"] if "VIEW" in x] == [
        'CREATE OR REPLACE VIEW "sales_lh"."product_sales_orders"."orders__v1_0" SECURITY DEFINER AS SELECT "id", "amount", "email", "region" FROM "sales_lh"."dbo"."orders"',
        'CREATE OR REPLACE VIEW "sales_lh"."product_sales_orders"."customers__v1_0" SECURITY DEFINER AS SELECT "id", "name" FROM "sales_lh"."dbo"."customers"']
    assert all('FROM "sales_lh"."product_sales_orders".' in x for x in env["sub_sql"] if "VIEW" in x)
    s = ps.get(s["id"])
    assert s["runs_as"] == pd.DEFINER and not db.q("select 1 from product_shares")
    assert [(r["table_name"], r["by"]) for r in db.q("select * from table_shares")] == [("customers", "an admin")]   # (its own reason: stays)
    assert "sales_lh.dbo.orders" in env["synced"]                                                     # (the orders grant taken back)
    assert {r["view_name"] for r in db.q("select * from view_shares where sub_id=?", s["id"])} == {"orders__v1_0", "customers__v1_0"}
    env["made"].clear()
    assert run(pd.reconcile()) == {"views": 0, "switched": 0, "problems": 0, "taken_back": 0} and env["made"] == []   # (done once: nothing again)
    noted = []

    async def remember(p_, s_, names, ops=None):
        noted.extend(names)
    monkeypatch.setattr(ps, "remember_views", remember)
    db.x("delete from view_defs where catalog='fin_lh'")                                              # (forgotten: noted again)
    run(pd.reconcile())
    assert sorted(noted) == ["customers__v1_0", "orders__v1_0"]


def test_what_cant_be_switched_keeps_working_and_is_listed_loudly(env):
    rules("orders", rows=[{"people": ["*"], "filter": "region = 'north'"}])
    p = _product(tables=["dbo.orders"], publish=False)
    p = pr.update(PRIYA, p, tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount"]}])
    db.x("delete from table_security")                               # (published before the rule; the rule came later)
    run(pr.publish(DANA, pr.send(PRIYA, p)))
    p = pr.get(p["id"])
    db.x("delete from product_shares"); db.x("delete from table_shares")
    s = _old_style(p, env)
    rules("orders", rows=[{"people": ["*"], "filter": "region = 'north'"}])
    got = run(pd.reconcile())
    assert got["switched"] == 0 and got["problems"] == 1
    assert {r["table_name"] for r in db.q("select * from table_shares")} == {"orders", "customers"}   # (as before, until it's fixed)
    assert ps.get(s["id"])["runs_as"] is None and "not switched yet" in ps.out(ps.get(s["id"]))["reads"]
    probs = pd.problems(p)
    assert probs and "region" in probs[0]["problem"] and "doesn't show as it is" in probs[0]["problem"]
    todo = [x for x in productwarranty.to_do(PRIYA) if x["kind"] == "access"]
    assert todo and todo[0]["why"].startswith("SUBSCRIBERS STILL READ THE TABLES UNDERNEATH")
    with pytest.raises(ApiError, match="don't run as its workspace yet"):                            # (nobody new the old way)
        run(ps.activate(run(ps.request(U(sub="s-x", username="x", name="X", kind="user"), p, "p-new", "new_lh", accept=True)), p, "Priya"))


# ── every other view keeps running as its reader ──────────────────────────────────────────────────────────────────
def test_only_product_views_run_as_their_owner(env):
    """The producer's own view a product holds is put into the product's view, not changed; the subscriber's view and any
    view made in SQL run as their reader."""
    pv.remember("sales_lh", "gold", "big", meta("SELECT o.id, o.amount, c.name FROM dbo.orders o JOIN dbo.customers c ON c.id = o.id",
                                               [("id", "long"), ("amount", "double"), ("name", "string")]))
    p = _product(tables=["gold.big"])
    views = [x for x in env["made"] if "VIEW" in x]
    assert views == ['CREATE OR REPLACE VIEW "sales_lh"."product_sales_orders"."big__v1_0" SECURITY DEFINER AS SELECT "id", "amount", "name" FROM '
                     '(SELECT o.id, o.amount, c.name FROM "sales_lh"."dbo"."orders" o JOIN "sales_lh"."dbo"."customers" c ON c.id = o.id) AS "big"']
    _subscribe(p)
    assert all("SECURITY INVOKER" in x for x in env["sub_sql"] if "VIEW" in x)
    assert viewsec.parse("CREATE OR REPLACE VIEW sales_lh.gold.big AS SELECT 1").security == "INVOKER"
    assert viewsec.as_invoker("CREATE VIEW x.y.z SECURITY DEFINER AS SELECT 1") == "CREATE VIEW x.y.z SECURITY INVOKER AS SELECT 1"


def test_a_view_reading_a_view_with_rules_of_its_own_or_a_shortcut_is_refused(env):
    pv.remember("sales_lh", "gold", "inner", meta("SELECT id, amount FROM dbo.orders", [("id", "long"), ("amount", "double")]))
    rules("inner", schema="gold", columns=[{"column": "amount", "mask": "null", "except": []}])
    with pytest.raises(pd.Refused, match="rules of its own"):
        pd.body({"catalog": "sales_lh", "slug": "x"}, {"schema": "gold", "table": "inner", "columns": [["id", "bigint"]]}, {})


# ── lineage ───────────────────────────────────────────────────────────────────────────────────────────────────────
def test_lineage_follows_names_through_subqueries_and_ctes():
    cols = {"lh.gold.t": [["id", "bigint"], ["email", "varchar"], ["region", "varchar"]], "lh.gold.u": [["id", "bigint"], ["name", "varchar"]]}
    r = pd.lineage('SELECT "id", "mail", "name" FROM (WITH c AS (SELECT id, email AS mail FROM lh.gold.t) '
                   'SELECT c.id, c.mail, u.name FROM c JOIN lh.gold.u u ON u.id = c.id) AS "v"', cols, ["id", "mail", "name"])
    t = next(o for o in r["occ"] if o["rel"] == "lh.gold.t")
    assert t["pass"] == {"id": ["id"], "email": ["mail"]} and t["used"] == {"id": "in a JOIN"} and t["rows"] is None
    r = pd.lineage('SELECT "id" FROM (SELECT id FROM lh.gold.t WHERE id IN (SELECT id FROM lh.gold.u)) AS "v"', cols, ["id"])
    assert next(o for o in r["occ"] if o["rel"] == "lh.gold.u")["rows"].startswith("reads it in a sub-query")
    r = pd.lineage('SELECT "id" FROM (SELECT id FROM lh.gold.t UNION ALL SELECT id FROM lh.gold.u) AS "v"', cols, ["id"])
    assert all(o["rows"] and "UNION" in o["rows"] and o["used"] == {"id": "in a UNION"} for o in r["occ"])


def test_a_filter_is_renamed_outside_subqueries_only():
    f = "region = {{ username }} AND id IN (SELECT id FROM x WHERE region = 'a')"
    assert pd.rename(f, {"region": "area", "id": "key"}) == "\"area\" = {{ username }} AND \"key\" IN (SELECT id FROM x WHERE region = 'a')"
    assert pd.filter_columns(f) == {"region", "id"}


def test_a_relationship_rule_of_an_upstream_product_refuses_and_closes(env):
    """An upstream product's rule written through its model's relationships is a sub-query over its other views, which this
    view's readers aren't granted: it can't hold per reader, so it's refused, naming the product and the rule, and a view
    made before it is closed."""
    up = "up_lh.product_up.lines__v1_0"
    db.x("insert or replace into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
         "values ('p-up','up_lh','product_up','lines__v1_0',?,'{}','','studio',0)",
         json.dumps({"rows": [], "columns": [], "model": {"product": "Order lines", "rows": [
             {"people": ["group:g1"], "rule": "Territory", "filter": "order_id IN (SELECT order_id FROM up_lh.product_up.orders__v1_0 WHERE region = 'n')"}],
             "columns": []}}))
    occ = {"rel": up, "pass": {"order_id": ["order_id"]}, "distinct": [], "used": {}, "rows": None}
    parts, probs, _ = pd.restate({"occ": [occ], "rels": [up]}, "sales_lh", {})
    assert len(probs) == 1 and "Order lines" in probs[0] and "'Territory'" in probs[0] and "relationships" in probs[0]
    p = _product()                                                   # (a view made before: its lineage now reads the upstream view)
    db.x("update product_definer set lineage=? where view_name='orders__v1_0'", json.dumps({"occ": [occ], "rels": [up]}))
    pd.sync_rules()
    assert _view_rules()["restated"][0]["rows"] == [{"people": ["*"], "filter": "false"}]
    assert "Territory" in pd.problems(p)[0]["problem"] and pd.problems(p)[0]["problem"].startswith("Closed")


def test_a_view_owned_by_anyone_but_the_identity_as_it_is_now_is_made_again(env, monkeypatch):
    p = _product()
    v = pr.latest(p["id"])
    owner = {"now": "sa-old"}

    async def rest(user, method, path, **kw):
        return {"metadata": {"properties": {"trino.run-as-owner": owner["now"]}}}
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(pv, "_wh", lambda c: "wh")
    ident = {"sa_user_id": "sa-old", "client_id": "ws-sales"}
    monkeypatch.setattr(pl, "identity", lambda pid: ident)
    env["made"].clear()
    assert run(pd.ensure(p, v, look=True)) and env["made"] == []                     # (runs as the identity: left as it is)
    ident["sa_user_id"] = "sa-new"                                                   # (the identity made again)

    async def made(p_, sqls):
        env["made"].extend(sqls)
        owner["now"] = "sa-new"
    monkeypatch.setattr(pd, "_run", made)
    assert run(pd.ensure(p, v, look=True)) and any("SECURITY DEFINER" in x for x in env["made"])
    env["made"].clear()
    owner["now"] = "mallory"                                                         # (someone replaced it)
    assert run(pd.ensure(p, v, look=True)) and any("SECURITY DEFINER" in x for x in env["made"])
    env["made"].clear()
    owner["now"] = "service-account-ws-sales"                                       # (the engine naming the identity by its client)
    assert run(pd.ensure(p, v, look=True)) and env["made"] == []


def _dlp(monkeypatch, level):
    """email and region of orders private; the platform's policy at level; what's audited."""
    from app import audit, privatedata
    privatedata.init(); dlp.init()
    db.x("delete from private_columns"); db.x("delete from dlp_policy")
    for c, k in (("email", "email"), ("region", "address")):
        db.x("insert into private_columns (catalog, schema_name, table_name, column_name, kind, share, dismissed_by, at) values "
             "('sales_lh','dbo','orders',?,?,1,'',0)", c, k)
    dlp.set_level("platform", level, "admin")
    seen = []
    monkeypatch.setattr(audit, "record", lambda *a, **k: seen.append((a, k)))
    return seen


@pytest.mark.parametrize("level", ["off", "warn", "block"])
def test_the_private_data_policy_looks_at_what_the_view_shows(env, monkeypatch, level):
    """A subscription is judged by the private columns the product's view shows unmasked, not by the tables underneath
    (which aren't shared): shown raw, it's refused under block, warned of and audited under warn, let through when off."""
    seen = _dlp(monkeypatch, level)
    p = _product(tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "email"]}])     # (email shown, raw)
    if level == "block":
        with pytest.raises(ApiError, match=r"doesn't let product_sales_orders.orders__v1_0 leave .* email \(e-?mail"):
            _subscribe(p)
        assert not db.q("select 1 from view_shares") and env["granted"] == []
        return
    s = _subscribe(p)
    assert s["status"] == "active" and env["granted"] == ["sales_lh.product_sales_orders.orders__v1_0"]
    audited = [k["detail"]["why"] for a, k in seen if a[3] == "Shared unmasked private data"]
    assert (audited and "email" in audited[0] and "region" not in audited[0]) if level == "warn" else not audited


@pytest.mark.parametrize("how", ["left out", "masked on the table", "masked by the product"])
def test_a_private_column_the_view_doesnt_show_raw_doesnt_count(env, monkeypatch, how):
    _dlp(monkeypatch, "block")
    cols = ["id", "amount"] if how == "left out" else ["id", "amount", "email"]
    if how == "masked on the table":
        rules("orders", columns=[{"column": "email", "mask": "email", "except": ["group:care"]}])
    p = _product(tables=[{"schema": "dbo", "table": "orders", "columns": cols}])
    if how == "masked by the product":
        db.x("update table_security set definition=? where table_name='orders__v1_0'",
             json.dumps({"rows": [], "columns": [], "restated": [], "model": {"rows": [], "columns": [{"column": "email", "mask": "redact", "except": []}]}}))
        if not db.q("select 1 from table_security where table_name='orders__v1_0'"):
            db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved, changed_by, changed) "
                 "values ('p-sales','sales_lh','product_sales_orders','orders__v1_0',?,'{}','','studio',0)",
                 json.dumps({"rows": [], "columns": [], "model": {"rows": [], "columns": [{"column": "email", "mask": "redact", "except": []}]}}))
    assert _subscribe(p)["status"] == "active"                                       # (region, private too, isn't in the view)


def test_a_private_column_computed_from_counts(env, monkeypatch):
    _dlp(monkeypatch, "block")
    pv.remember("sales_lh", "gold", "v", meta("SELECT id, lower(email) AS mail FROM dbo.orders", [("id", "long"), ("mail", "string")]))
    p = _product(tables=["gold.v"])
    with pytest.raises(ApiError, match=r"email \(computed from\)"):
        _subscribe(p)


def _catalog(monkeypatch, env, owner_of_old=""):
    """The catalog as the platform operator sees it: the old view (SECURITY INVOKER, made by whoever published: no
    run-as owner) until it's dropped; what's made as the identity after."""
    old = meta('SELECT "id", "amount", "email", "region" FROM "sales_lh"."dbo"."orders"', ORDERS, uuid="u-old",
               ns=("product_sales_orders",))
    if owner_of_old:
        old["properties"] = {"trino.run-as-owner": owner_of_old}
    cat = {"view": old, "calls": []}

    async def rest(user, method, path, **kw):
        cat["calls"].append((method, path.rsplit("/", 1)[-1]))
        if method == "GET":
            return {"metadata": cat["view"]} if cat["view"] else None
        if method == "DELETE":
            cat["view"] = None
        if method == "POST":
            cat["view"] = {**kw["json"]["view-version"], "restored": kw["json"]}
        return None
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(pl, "identity", lambda pid: {"sa_user_id": "sa-ws", "client_id": "ws-sales"})
    return cat


def test_the_upgrade_drops_a_view_the_identity_doesnt_own_and_makes_it_as_the_identity(env, monkeypatch):
    """Live on a test installation: the identity may not change the security mode of a view someone else made (Lakekeeper's
    change_security_mode on the view), so CREATE OR REPLACE over the old invoker view failed. Now the platform operator
    drops it and the identity makes it at once; its grants are given again (a new view to the catalog)."""
    p = _product(tables=["dbo.orders"])
    s = _old_style(p, env)
    cat = _catalog(monkeypatch, env)

    async def made(p_, sqls):
        assert cat["view"] is None, "made over the old view instead of after dropping it"
        env["made"].extend(sqls)
        cat["view"] = meta("x", ORDERS, uuid="u-new")
        cat["view"]["properties"] = {"trino.run-as-owner": "sa-ws"}
    monkeypatch.setattr(pd, "_run", made)
    got = run(pd.reconcile())
    assert got["switched"] == 1 and got["problems"] == 0
    assert [c for c in cat["calls"] if c[0] != "GET"] == [("DELETE", "orders__v1_0")]
    assert any('"orders__v1_0" SECURITY DEFINER' in x for x in env["made"])
    assert ps.get(s["id"])["runs_as"] == pd.DEFINER and env["granted"][-1] == "sales_lh.product_sales_orders.orders__v1_0"
    env["made"].clear(); cat["calls"].clear()
    assert run(pd.reconcile())["switched"] == 0 and env["made"] == []                     # (the identity's now: left as it is)
    assert ("DELETE", "orders__v1_0") not in cat["calls"]


def test_the_old_view_is_given_back_when_making_it_as_the_identity_fails(env, monkeypatch):
    p = _product(tables=["dbo.orders"])
    s = _old_style(p, env)
    cat = _catalog(monkeypatch, env)
    was = cat["view"]

    async def fails(p_, sqls):
        raise RuntimeError("ICEBERG_CATALOG_ERROR: Failed to create view")
    monkeypatch.setattr(pd, "_run", fails)
    got = run(pd.reconcile())
    assert got["switched"] == 0 and got["problems"] == 1
    assert [c[0] for c in cat["calls"] if c[0] != "GET"] == ["DELETE", "POST"]                 # (dropped, then given back)
    back = cat["view"]["restored"]
    assert back["name"] == "orders__v1_0" and back["view-version"]["representations"] == was["versions"][0]["representations"]
    assert back["schema"]["fields"] == was["schemas"][0]["fields"] and "trino.run-as-owner" not in back["properties"]
    assert ps.get(s["id"])["runs_as"] is None                                                   # (as before: its shares kept)
    assert {r["table_name"] for r in db.q("select * from table_shares")} == {"orders", "customers"}
    assert "Failed to create view" in pd.problems(p)[0]["problem"]


def test_a_view_the_identity_owns_is_replaced_in_place(env, monkeypatch):
    p = _product(tables=["dbo.orders"])
    cat = _catalog(monkeypatch, env, owner_of_old="sa-ws")
    db.x("update product_definer set sql='old'")                                             # (what it reads changed)
    env["made"].clear()
    assert run(pd.ensure(p, pr.latest(p["id"])))
    assert [c for c in cat["calls"] if c[0] != "GET"] == [] and any("SECURITY DEFINER" in x for x in env["made"])


def test_one_products_long_rules_dont_stop_anothers(env, monkeypatch):
    """Rules that take long to go through, or fail: that view is closed at most; the others get theirs."""
    datagov.remember_columns("sales_lh", "dbo", "big", ORDERS)
    _product("First", tables=[{"schema": "dbo", "table": "big", "columns": ["id", "amount", "email", "region"]}])
    _product("Second")
    rules("big", rows=[{"people": ["*"], "filter": "+".join(["id"] * 664) + ">0"}] * 50)
    rules("orders", columns=[{"column": "email", "mask": "redact", "except": []}], rows=[{"people": ["*"], "filter": "region = 'north'"}])
    pd.sync_rules()
    assert "redact" in str(_view_rules("orders__v1_0", "product_second")) and "north" in str(_view_rules("orders__v1_0", "product_second"))
    assert "id+id" in str(_view_rules("big__v1_0", "product_first")).replace('"', "")
    rules("orders", rows=[{"people": ["*"], "filter": "region = 'south'"}])
    real = pd.restate

    def restate(lin, own, types):
        if "big" in str(lin):
            raise RuntimeError("no")
        return real(lin, own, types)
    monkeypatch.setattr(pd, "restate", restate)
    pd.sync_rules()
    assert "'filter': 'false'" in str(_view_rules("big__v1_0", "product_first")) and "south" in str(_view_rules("orders__v1_0", "product_second"))


def test_a_product_rule_too_deep_to_read_closes_its_own_view_only(env, monkeypatch):
    first = _product("First")
    _product("Second")
    rules("orders", columns=[{"column": "email", "mask": "redact", "except": []}], rows=[{"people": ["*"], "filter": "region = 'north'"}])
    deep = "(" * 900 + "region = 'north'" + ")" * 900
    assert pd.filter_columns(deep) is None and pd.filter_columns("region = 'x'") == {"region"}
    real = pd._model_parts
    monkeypatch.setattr(pd, "_model_parts", lambda p: {"*": {"rows": [{"people": ["*"], "filter": deep, "rule": "r"}], "columns": []}}
                        if p["id"] == (first["id"] if isinstance(first, dict) else first) else real(p))
    pd.sync_rules()
    assert "false" in str(_view_rules("orders__v1_0", "product_first")) and "north" in str(_view_rules("orders__v1_0", "product_second"))
    keep = pd._sync

    def _sync(r, p, by, changed):
        if p["name"] == "First":
            raise MemoryError("whatever")
        return keep(r, p, by, changed)
    d = _view_rules("orders__v1_0", "product_first")       # (a rule people set on the view itself)
    db.x("update table_security set definition=? where table_name='orders__v1_0' and schema_name='product_first'",
         json.dumps({**d, "rows": [{"people": ["*"], "filter": "id > 7"}], "columns": [{"column": "email", "mask": "null", "except": []}]}))
    monkeypatch.setattr(pd, "_sync", _sync)
    rules("orders", rows=[{"people": ["*"], "filter": "region = 'south'"}])
    pd.sync_rules()
    assert "can't be worked out" in str(_view_rules("orders__v1_0", "product_first")) and "south" in str(_view_rules("orders__v1_0", "product_second"))
    now = _view_rules("orders__v1_0", "product_first")
    assert "id > 7" in str(now["rows"]) and now["columns"]
    monkeypatch.setattr(pd, "_sync", keep)
    monkeypatch.setattr(pd, "_model_parts", real)
    pd.sync_rules()                                        # (worked out again: open again, with what people set)
    now = _view_rules("orders__v1_0", "product_first")
    assert "south" in str(now["restated"]) and "false" not in str(now) and "id > 7" in str(now["rows"]) and now["columns"]
