"""Data products' life cycle: versions deprecated, extended, retired (subscriptions moved to the newest of the same major, or
ended), moved by hand; semantic-model products (a copy per version, read-only for subscribers); the scorecard."""
import asyncio
import datetime as dt
import json
from types import SimpleNamespace as U

import pytest

from app import (datagov, db, dlp, lakefiles, productlife as pl, products as pr, productscore as sc, productsubs as ps, semantic, services as svc,
                 sharing, shortcuts, tenant)
from app.services import ApiError

PRIYA = U(sub="s-priya", username="priya", name="Priya", kind="user")
DANA = U(sub="s-dana", username="dana", name="Dana", kind="user")
MARCO = U(sub="s-marco", username="marco", name="Marco", kind="user")
run = asyncio.run
MODEL = {"tables": [{"name": "orders", "table": "sales_lh.dbo.orders", "columns": {}}], "relationships": [],
         "dimensions": [{"name": "day", "table": "orders", "expression": "day"}],
         "measures": [{"name": "revenue", "table": "orders", "expression": "sum(amount)", "format": "", "description": "Money in"}],
         "draft_measures": [{"name": "maybe", "expression": "1"}]}


@pytest.fixture
def env(monkeypatch):
    from app import agents, insights, modeling
    db.init(); datagov.init(); sharing.init(); shortcuts.init(); ps.init(); pr.init(); semantic.init(); modeling.init(); insights.init(); agents.init()
    for t in ("products", "product_versions", "product_subs", "product_shares", "product_extensions", "product_status_log", "product_usage",
              "domains", "domain_people", "workspace_domains", "table_shares", "semantic_models", "product_definer", "view_shares", "view_grants"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('sales_lh', 'fin_lh')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('sales_lh', 'p-sales', 'whS')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('fin_lh', 'p-fin', 'whF')")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales_lh": "p-sales", "fin_lh": "p-fin"}.get(c))
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount", "double"), ("day", "date")])
    datagov.remember_columns("sales_lh", "dbo", "customers", [("id", "bigint"), ("name", "varchar")])
    did = datagov.save_domain(None, "Sales", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    db.x("insert into workspace_domains values ('p-sales', ?, 'admin', 0)", did)
    log = {"sql": [], "dropped": [], "mail": [], "text": [], "checked": []}       # (mail: (workspace, subject); text: its body)

    async def run_sql(p, user, sqls):
        log["sql"].extend(sqls)

    async def run_in(pid, catalog, sqls, user=None):
        log["sql"].extend(sqls)

    async def drop(s, p):
        log["dropped"].extend(s["views"])

    async def nothing(*a, **k):
        return None

    async def tid(*a):
        return "tid"

    async def mail(pid, subject, text):
        log["mail"].append((pid, subject))
        log["text"].append(text)

    async def checked(user, pid, d):
        log["checked"].append(d)
        return d, {"day": "date"}

    async def checker(p, user):
        return user
    monkeypatch.setattr(pr, "_run", run_sql)
    monkeypatch.setattr(pr, "_checker", checker)
    monkeypatch.setattr(ps, "_run_in", run_in)
    monkeypatch.setattr(ps, "_drop_views", drop)
    monkeypatch.setattr(ps, "_mail_admins", mail)
    monkeypatch.setattr(ps, "_mail_owner", nothing)
    monkeypatch.setattr(sharing, "_table_id", tid)
    monkeypatch.setattr(sharing, "sync_table", nothing)
    monkeypatch.setattr(svc, "_ops", nothing)
    monkeypatch.setattr(datagov, "reload_columns", nothing)
    monkeypatch.setattr(dlp, "check_share", lambda *a, **k: None)
    monkeypatch.setattr(tenant, "require", lambda *a: None)
    monkeypatch.setattr(semantic, "checked", checked)
    from app import productviews as pv                                  # (subscribers are granted the version's views)

    async def vid(ops, c, s, v):
        return f"vid-{v}"

    async def granted(c, s, v, ops=None):
        return 0
    monkeypatch.setattr(pv, "view_id", vid)
    monkeypatch.setattr(pv, "sync_view", granted)
    p = pr.create(PRIYA, "p-sales", "sales_lh", "Sales orders", description="d", terms="t", tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount"]}])
    run(pr.publish(DANA, pr.send(DANA, p)))                                             # 1.0.0
    return pr.get(p["id"]), log


def _minor(p, **kw):
    p = pr.update(PRIYA, pr.get(p["id"]), **kw)
    return run(pr.publish(DANA, pr.send(DANA, p)))


def test_deprecate_extend_remind_and_retire_moving_subscribers(env, monkeypatch):
    p, log = env
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    today = pl.today()
    with pytest.raises(ApiError, match="only live version"):
        run(pl.deprecate(PRIYA, p, "1.0", (today + dt.timedelta(days=30)).isoformat()))
    _minor(p, tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "day"]}])          # 1.1.0
    with pytest.raises(ApiError, match="after today"):
        run(pl.deprecate(PRIYA, p, "1.0", today.isoformat()))
    x = run(pl.deprecate(PRIYA, p, "1.0", (today + dt.timedelta(days=20)).isoformat(), "Use 1.1: it has the day"))
    assert x["state"] == "deprecated" and log["mail"][-1] == ("p-fin", f"Sales orders 1.0 is deprecated: retired on {x['retire_on']}")
    assert ps.pick_version(pr.get(p["id"]), "1.0")["version"] == "1.1.0"                   # (a deprecated minor: its major's newest)
    assert ps.pick_version(pr.get(p["id"]))["version"] == "1.1.0"                           # (the default: the newest live one)
    with pytest.raises(ApiError, match="Say why"):
        run(pl.extend(PRIYA, p, "1.0", (today + dt.timedelta(days=40)).isoformat(), ""))
    run(pl.extend(DANA, p, "1.0", (today + dt.timedelta(days=40)).isoformat(), "Finance is mid-move"))
    assert pl.line(p["id"], "1.0")["extensions"][0]["reason"] == "Finance is mid-move" and "moved to" in log["mail"][-1][1]
    n = len(log["mail"])
    assert run(pl.tick(today + dt.timedelta(days=27)))["reminded"] == 1                    # (13 days before: the two-week one)
    assert run(pl.tick(today + dt.timedelta(days=28)))["reminded"] == 0 and len(log["mail"]) == n + 1
    assert run(pl.tick(today + dt.timedelta(days=38)))["reminded"] == 1                    # (two days before)
    log["sql"].clear()
    got = run(pl.tick(today + dt.timedelta(days=40)))
    assert got["retired"] == 1 and pl.line(p["id"], "1.0")["state"] == "retired"
    s = ps.get(s["id"])
    assert s["status"] == "active" and s["version"] == "1.1" and s["views"] == ["fin_lh.product_sales_orders.orders__v1_1"]
    assert "fin_lh.product_sales_orders.orders__v1_0" in log["dropped"] and "sales_lh.product_sales_orders.orders__v1_0" in log["dropped"]
    assert "now uses 1.1" in log["mail"][-1][1]


def test_subscriptions_follow_their_major(env, monkeypatch):
    """A new minor only adds: every round, subscriptions on an older minor of its major move to it, the items Studio can
    rewrite repointed, the workspace's admins told what was added. Asking for an older minor gets the newest."""
    from app import productmigrate
    p, log = env
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    assert run(pl.tick())["followed"] == 0
    asked = []

    async def quietly(sub, prod, version, user):
        asked.append(version)
        return {"rewritten": ["query Revenue"], "left": []}
    unquiet = {"left": ["Table shortcut shop.core.orders"]}

    async def left(sub, prod, version, user):
        return unquiet["left"]
    monkeypatch.setattr(productmigrate, "quietly", quietly)
    monkeypatch.setattr(productmigrate, "unquiet", left)
    _minor(p, tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "day"]}, "dbo.customers"])    # 1.1.0
    # an item Studio can't repoint on its own: the subscription stays (its views would go from under it), admins told once
    assert run(pl.tick())["followed"] == 0 and asked == [] and ps.get(s["id"])["version"] == "1.0"
    assert log["mail"][-1] == ("p-fin", "Sales orders 1.1: move your subscription")
    n = len(log["mail"])
    run(pl.tick())
    assert len(log["mail"]) == n                                                            # (told once)
    unquiet["left"] = []
    assert run(pl.tick())["followed"] == 1 and asked == ["1.1"]
    s = ps.get(s["id"])
    assert s["version"] == "1.1" and "fin_lh.product_sales_orders.orders__v1_0" in log["dropped"]
    assert set(s["views"]) == {"fin_lh.product_sales_orders.orders__v1_1", "fin_lh.product_sales_orders.customers__v1_1"}
    assert log["mail"][-1] == ("p-fin", "Sales orders: your workspace now uses 1.1")
    assert pl.added(pr.get(p["id"]), {"major": 1, "minor": 0}, pl.line(p["id"], "1.1")) == ["orders.day", "customers (a new table)"]
    assert run(pl.tick())["followed"] == 0                                                  # (once)
    assert ps.pick_version(pr.get(p["id"]), "1.0")["version"] == "1.1.0"                   # (asking for 1.0 gets 1.1)
    with pytest.raises(ApiError, match="follow the newest minor"):
        run(pl.move(s, pr.get(p["id"]), "1.0"))


def test_retired_without_a_newer_minor_ends_and_says_what_next(env):
    p, log = env
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount", "varchar"), ("day", "date")])
    assert _minor(p, description="Amount is text now.")["published"] == "2.0.0"
    run(pl.deprecate(PRIYA, p, "1.0", (pl.today() + dt.timedelta(days=3)).isoformat()))
    run(pl.tick(pl.today() + dt.timedelta(days=3)))
    assert ps.get(s["id"])["status"] == "retired" and "Subscribe to 2.0" in log["text"][-1]
    assert "subscription ended" in log["mail"][-1][1]


def test_moving_by_hand(env):
    p, log = env
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    _minor(p, tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount"]}, "dbo.customers"])   # 1.1.0: a table more
    s = run(pl.move(s, pr.get(p["id"]), "1.1"))
    assert s["version"] == "1.1" and set(s["views"]) == {"fin_lh.product_sales_orders.orders__v1_1", "fin_lh.product_sales_orders.customers__v1_1"}
    assert not db.q("select * from product_shares where sub_id=?", s["id"]) and not db.q("select 1 from table_shares")   # (no table underneath)
    assert {r["view_name"] for r in db.q("select * from view_shares where sub_id=?", s["id"])} == {"orders__v1_1", "customers__v1_1"}   # (1.0's taken back)
    with pytest.raises(ApiError, match="on 1.1 already"):
        run(pl.move(s, pr.get(p["id"]), "1.1"))
    with pytest.raises(ApiError, match="follow the newest minor"):                       # (subscriptions follow their major)
        run(pl.move(s, pr.get(p["id"]), "1.0"))


def test_a_semantic_model_product(env):
    p, log = env
    mid = db.x("insert into semantic_models (project_id, name, definition, types, updated_at) values ('p-sales', 'sales', ?, '{}', 0)", json.dumps(MODEL))
    with pytest.raises(ApiError, match="add it to the product first"):
        pr.update(PRIYA, pr.get(p["id"]), model="sales", tables=["dbo.customers"])
    p = pr.update(PRIYA, pr.get(p["id"]), model="sales", tables=["dbo.orders"])
    nxt = pr.out(p, see_draft=True)["draft"]["next"]
    assert nxt["kind"] == "minor" and "the model sales is new" in nxt["why"]
    got = run(pr.publish(DANA, pr.send(DANA, p)))
    assert got["published"] == "1.1.0"
    d = log["checked"][-1]
    assert d["tables"][0]["table"] == "sales_lh.product_sales_orders.orders__v1_1" and "draft_measures" not in d    # (checked against the version's views)
    v = pr.latest(p["id"])
    assert v["model"]["tables"] == {"orders": "orders"} and v["model"]["types"] == {"day": "date"}
    assert pr.out(pr.get(p["id"]))["version"]["model"]["measures"][0]["name"] == "revenue"
    s = run(ps.activate(run(ps.request(MARCO, pr.get(p["id"]), "p-fin", "fin_lh", accept=True)), pr.get(p["id"]), "Priya"))
    copy = [m for m in semantic.list_for("p-fin") if m.get("product_sub_id") == s["id"]][0]
    assert copy["name"] == "sales_orders_v1_1" and copy["definition"]["tables"][0]["table"] == "fin_lh.product_sales_orders.orders__v1_1"
    assert ps.out(ps.get(s["id"]))["model"] == "sales_orders_v1_1"
    with pytest.raises(ApiError, match="comes with a data product"):
        run(semantic.save(MARCO, "p-fin", copy["id"], "mine", MODEL))
    from app import recycle
    with pytest.raises(ApiError, match="comes with a data product"):
        recycle.semantic("p-fin", copy["id"], MARCO)
    m2 = json.loads(json.dumps(MODEL)); m2["measures"][0]["expression"] = "sum(amount) * 1.21"
    db.x("update semantic_models set definition=? where id=?", json.dumps(m2), mid)
    nxt = pr.out(pr.get(p["id"]), see_draft=True)
    assert pr.bump(pr.latest(p["id"]), pr.interface(pr.get(p["id"])), pr._model_now(pr.get(p["id"])))[1] == ["measure revenue changed"]
    run(ps.end(MARCO, ps.get(s["id"]), pr.get(p["id"]), by_consumer=True))
    assert not [m for m in semantic.list_for("p-fin") if m.get("product_sub_id")]


def test_scorecard(env):
    p, log = env
    now = 2_000_000_000.0
    for i, st in enumerate(["kept", "kept", "degraded", "kept"]):
        sc.logged(p["id"], st, [{"kind": "interface"}] if st == "degraded" else [], now - 3600 * (4 - i))
    w = sc.warranty(p["id"], now)
    assert w == {"kept_pct": 75.0, "measurements": 4, "breaks": 1, "interface_breaks": 1}
    db.x("insert into trino_queries (query_id, at, sql, source, projects) values ('q1', ?, ?, 'pipeline:12:Daily.ipynb', ',p-fin,')", now - 60,
         'SELECT * FROM "fin_lh"."product_sales_orders"."orders__v1_0"')
    db.x("insert into trino_queries (query_id, at, sql, source, projects) values ('q2', ?, ?, 'poldrix-studio', ',p-fin,')", now - 60,
         'CREATE OR REPLACE VIEW "fin_lh"."product_sales_orders"."orders__v1_0" AS SELECT 1')
    u = sc._usage_of(p, [{"dash": 7, "name": "fin_lh.product_sales_orders.orders__v1_0"}, {"dash": 8, "name": "fin_lh.dbo.x"}], now)
    assert u["queries"] == 1 and u["queries_by_workspace"] == {"p-fin": 1} and u["pipelines"] == ["12"] and u["notebooks"] == ["Daily.ipynb"] and u["reports"] == [7]
    db.x("delete from trino_queries where query_id in ('q1', 'q2')")
    # a query through the views reaches the producer's own upstream (here: sales_lh's tables under a view): it counts for
    # the workspace whose lakehouse holds the views it names, not for every workspace it touched
    db.x("insert into trino_queries (query_id, at, sql, source, projects) values ('q3', ?, ?, 'poldrix-studio', ',p-fin,p-sales,p-up,')", now - 60,
         "SELECT * FROM fin_lh.product_sales_orders.orders__v1_0 o JOIN fin_lh.dbo.x ON true")
    db.x("insert into trino_queries (query_id, at, sql, source, projects) values ('q4', ?, ?, 'poldrix-studio', ',p-fin,p-up,')", now - 60,
         'SELECT * FROM "product_sales_orders"."orders__v1_0"')                           # (no lakehouse named: as before)
    u = sc._usage_of(p, [], now)
    assert u["queries"] == 2 and u["queries_by_workspace"] == {"p-fin": 2, "p-up": 1}
    db.x("delete from trino_queries where query_id in ('q3', 'q4')")
    c = sc.card(p, now)
    assert c["subscribers"] == 0 and c["unused"]                                             # (published long before "now", nobody uses it)
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at) values ('p-sales', 'sales_lh', 'dbo', 'orders', 'p-x', 'a', 0)")
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at) values ('p-sales', 'sales_lh', 'dbo', 'customers', 'p-x', 'a', 0)")
    cov = sc.domain_card(datagov.domains()[0]["id"], now)["coverage"]
    assert cov == {"shared_tables": 2, "in_a_product": 1, "pct": 50.0, "shared_directly": ["sales_lh.dbo.customers"]}


def test_what_a_follow_can_repoint_by_itself(env, monkeypatch):
    """Text items always; lake views, table shortcuts and views only as the workspace's identity (without one, a follow
    would leave them naming views it drops: it's held instead)."""
    from app import pipelines, productmigrate as pm
    p, _ = env
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    _minor(p, tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "day"]}, "dbo.customers"])
    items = [{"kind": k, "name": k, "ref": k, "before": "a", "after": "b", "problems": []} for k in ("query", "lakeview", "shortcut", "view", "report")]
    items.append({"kind": "query", "name": "unchanged", "ref": "q2", "before": "a", "after": "a", "problems": []})

    async def found(pid, moves, user):
        return items
    monkeypatch.setattr(pm, "found", found)
    monkeypatch.setattr(pipelines, "identity", lambda pid: None)
    assert run(pm.unquiet(ps.get(s["id"]), pr.get(p["id"]), "1.1", None)) == ["Lake view lakeview", "Table shortcut shortcut", "View view", "Report report"]
    monkeypatch.setattr(pipelines, "identity", lambda pid: {"sa_user_id": "x"})
    assert run(pm.unquiet(ps.get(s["id"]), pr.get(p["id"]), "1.1", None)) == ["Report report"]


def test_a_request_on_a_deprecated_version_is_declined_not_approved(env):
    """A request waiting on a version that is deprecated (or retired) meanwhile is declined, saying
    which version to ask for, and approving it (the owner's page still showing it) is refused: no new subscription on a
    version that takes none."""
    p, log = env
    s = run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True))                       # (1.0)
    _minor(p, tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "day"]}])          # 1.1.0
    run(pl.deprecate(PRIYA, pr.get(p["id"]), "1.0", (pl.today() + dt.timedelta(days=20)).isoformat()))
    got = ps.get(s["id"])
    assert got["status"] == "declined" and "1.0 is deprecated: ask for 1.1" in got["answer"]
    db.x("update product_subs set status='requested' where id=?", s["id"])             # (as if it had been missed)
    with pytest.raises(ApiError, match="deprecated"):
        run(ps.approve(PRIYA, s, pr.get(p["id"]), "Priya"))
    with pytest.raises(ApiError, match="deprecated"):
        run(ps.activate(s, pr.get(p["id"]), "Priya"))
    assert not db.q("select 1 from table_shares") and ps.get(s["id"])["status"] == "requested"


def test_retiring_doesnt_end_a_subscription_on_a_passing_error(env, monkeypatch):
    """A version is retired on its date and its subscriptions move to the newer minor. A move that
    fails (the catalog not answering, a grant not seen yet) leaves the subscription and the version as they are, and the
    next round tries again; only a subscription with no newer minor of its major ends."""
    p, log = env
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    _minor(p, tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount", "day"]}])          # 1.1.0
    today = pl.today()
    run(pl.deprecate(PRIYA, pr.get(p["id"]), "1.0", (today + dt.timedelta(days=20)).isoformat()))
    real, fails = pl.move, [1]

    async def flaky(*a, **k):
        if fails:
            fails.pop()
            raise ApiError("Access Denied")
        return await real(*a, **k)
    monkeypatch.setattr(pl, "move", flaky)
    monkeypatch.setattr(pl, "follow", lambda p_: asyncio.sleep(0, {"moved": 0}))           # (this test is about retiring)
    got = run(pl.tick(today + dt.timedelta(days=20)))
    assert got["retired"] == 0 and pl.line(p["id"], "1.0")["state"] == "deprecated"
    assert ps.get(s["id"])["status"] == "active" and ps.get(s["id"])["version"] == "1.0"
    got = run(pl.tick(today + dt.timedelta(days=20)))
    assert got["retired"] == 1 and pl.line(p["id"], "1.0")["state"] == "retired"
    assert ps.get(s["id"])["status"] == "active" and ps.get(s["id"])["version"] == "1.1"
