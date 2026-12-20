"""Products built on views (productviews.py): a product holding a view of its lakehouse that reads
other products' subscription views; its upstream, kept with the version; subscribing to it asks for the upstream products
too and waits for them; the views of the chain granted to the subscriber's readers; ending an upstream one warns."""
import asyncio
from types import SimpleNamespace as U

import pytest

from app import datagov, db, dlp, lakefiles, maintenance, products as pr, productsubs as ps, productviews as pv, sharing, services as svc, shortcuts, tenant
from app.services import ApiError

PRIYA = U(sub="s-priya", username="priya", name="Priya", kind="user")      # Sales: owns Sales orders
DANA = U(sub="s-dana", username="dana", name="Dana", kind="user")          # owner of both domains
CARL = U(sub="s-carl", username="carl", name="Carl", kind="user")          # Customer Service: owns Customer 360
MARCO = U(sub="s-marco", username="marco", name="Marco", kind="user")      # Finance: the consumer
run = asyncio.run
LAKES = {"sales_lh": "p-sales", "cs_lh": "p-cs", "fin_lh": "p-fin"}


def meta(sql: str, cols, uuid: str = "vid", catalog: str = "cs_lh", ns=("dbo",)) -> dict:
    """Iceberg view metadata as the catalog gives it."""
    return {"view-uuid": uuid, "current-version-id": 1, "schemas": [{"schema-id": 0, "fields": [{"name": n, "type": t} for n, t in cols]}],
            "versions": [{"version-id": 1, "schema-id": 0, "default-catalog": catalog, "default-namespace": list(ns),
                          "representations": [{"type": "sql", "dialect": "trino", "sql": sql}]}]}


C360_SQL = ("SELECT o.id, o.amount, c.name FROM product_sales_orders.orders__v1_0 o "
            "JOIN dbo.customers c ON c.id = o.id")


@pytest.fixture
def env(monkeypatch):
    db.init(); datagov.init(); sharing.init(); shortcuts.init(); maintenance.init(); ps.init()
    for t in ("products", "product_versions", "product_subs", "product_shares", "product_sub_needs", "domains", "domain_people",
              "workspace_domains", "table_shares", "view_defs", "view_shares", "view_grants", "product_definer"):
        db.x(f"delete from {t}")
    db.x("delete from shortcuts where catalog in ('sales_lh', 'cs_lh', 'fin_lh')")
    db.x("delete from lakehouses where catalog in ('sales_lh', 'cs_lh', 'fin_lh')")
    for c, pid in LAKES.items():
        db.x("insert into lakehouses (catalog, project_id, warehouse_id) values (?, ?, ?)", c, pid, f"wh-{c}")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: LAKES.get(c))
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount", "double")])
    datagov.remember_columns("cs_lh", "dbo", "customers", [("id", "bigint"), ("name", "varchar")])
    for name, pid, owner in (("Sales", "p-sales", DANA), ("Customer Service", "p-cs", DANA)):
        did = datagov.save_domain(None, name, "", "admin")
        datagov.set_person(did, {"sub": owner.sub, "name": owner.name}, "owner", True, "admin")
        db.x("insert into workspace_domains values (?, ?, 'admin', 0)", pid, did)
    log = {"sql": [], "synced": [], "views": [], "mail": []}

    async def nothing(*a, **k):
        return None

    async def run_sql(*a, **k):
        log["sql"].extend(a[-1] if isinstance(a[-1], list) else [])

    async def run_in(pid, catalog, sqls, user=None):
        log["sql"].extend(sqls)

    async def tid(ops, c, s, t):
        return f"tid-{t}"

    async def sync(c, s, t, ops=None):
        log["synced"].append(f"{c}.{s}.{t}")
        return 0

    async def ops():
        return U(token="ops")

    async def mail_owner(p, s, who):
        log["mail"].append(("owner", p["name"], s["to_pid"]))

    async def drop_views(s, p):
        log["sql"].extend(f"DROP VIEW {v}" for v in s["views"])

    async def reload(*a):
        return True

    async def load(c, s, v, ops=None):
        return pv.is_view(c, s, v)

    async def vid(ops, c, s, v):
        return f"vid-{v}"

    async def sync_view(c, s, v, ops=None):
        log["views"].append(f"{c}.{s}.{v}")
        return 0
    monkeypatch.setattr(pr, "_run", lambda p, user, sqls: run_sql(sqls))
    monkeypatch.setattr(ps, "_run_in", run_in)
    monkeypatch.setattr(sharing, "_table_id", tid)
    monkeypatch.setattr(sharing, "sync_table", sync)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(ps, "_mail_admins", nothing)
    monkeypatch.setattr(ps, "_mail_owner", mail_owner)
    monkeypatch.setattr(ps, "_drop_views", drop_views)
    monkeypatch.setattr(datagov, "reload_columns", reload)
    monkeypatch.setattr(dlp, "check_share", lambda *a, **k: None)
    monkeypatch.setattr(tenant, "require", lambda *a: None)
    monkeypatch.setattr(pv, "refresh", nothing)
    monkeypatch.setattr(pv, "load", load)
    monkeypatch.setattr(pv, "view_id", vid)
    monkeypatch.setattr(pv, "sync_view", sync_view)
    sales = pr.create(PRIYA, "p-sales", "sales_lh", "Sales orders", description="Orders.", terms="Internal reporting only.", tables=["dbo.orders"])
    run(pr.publish(DANA, pr.send(PRIYA, sales)))
    sales = pr.get(sales["id"])
    cs_sub = run(ps.activate(run(ps.request(CARL, sales, "p-cs", "cs_lh", accept=True)), sales, "Priya"))   # CS reads Sales' product
    pv.remember("cs_lh", "product_sales_orders", "orders__v1_0", meta('SELECT "id", "amount" FROM "sales_lh"."product_sales_orders"."orders__v1_0"',
                                                                       [("id", "long"), ("amount", "double")], "vid-sub"))
    pv.remember("cs_lh", "dbo", "customer_360", meta(C360_SQL, [("id", "long"), ("amount", "double"), ("name", "string")], "vid-c360"))
    for k in log:
        log[k].clear()
    return {"sales": sales, "cs_sub": cs_sub, "log": log}


def _c360():
    p = pr.create(CARL, "p-cs", "cs_lh", "Customer 360", description="Every customer with their orders.", terms="Service use only.",
                  tables=["dbo.customer_360"])
    run(pr.publish(DANA, pr.send(CARL, p)))
    return pr.get(p["id"])


def test_what_a_view_reads():
    d = {"catalog": "cs_lh", "schema_name": "dbo", "view_name": "v", "default_catalog": "", "default_schema": "",
         "sql": "WITH recent AS (SELECT * FROM Orders WHERE d > current_date - interval '7' day) "
                "SELECT * FROM recent r JOIN other.dbo.x ON true JOIN gold.t2 ON true"}
    assert sorted(pv.reads(d)) == [("cs_lh", "dbo", "orders"), ("cs_lh", "gold", "t2"), ("other", "dbo", "x")]
    with pytest.raises(ApiError, match="doesn't read as SQL"):
        pv.reads({**d, "sql": "SELECT FROM WHERE ((("})


def test_a_view_can_go_into_a_product_and_its_chain_is_known(env):
    assert ("cs_lh", "dbo", "customer_360") in pr.pickable("p-cs")
    assert ("cs_lh", "product_sales_orders", "orders__v1_0") not in pr.pickable("p-cs")       # (a product's view: not on its own)
    assert pr.columns_of("cs_lh", "dbo", "customer_360") == [["id", "bigint"], ["amount", "double"], ["name", "varchar"]]
    c = pv.chain("cs_lh", "dbo", "customer_360")
    assert c == {"views": [("dbo", "customer_360")], "tables": [("dbo", "customers")], "products": [("product_sales_orders", "orders__v1_0")],
                 "shortcuts": [], "outside": []}


def test_its_upstream_is_kept_with_the_version_and_shown(env):
    p = _c360()
    v = pr.latest(p["id"])
    assert v["upstream"] == [{"product_id": env["sales"]["id"], "product": "Sales orders", "version": "1.0"}]
    # (it runs as the workspace: the views it reads go in, as written, down to tables and other products' views: productdefiner.py)
    assert env["log"]["sql"][-1] == ('CREATE OR REPLACE VIEW "cs_lh"."product_customer_360"."customer_360__v1_0" SECURITY DEFINER AS '
                                     'SELECT "id", "amount", "name" FROM (SELECT o.id, o.amount, c.name FROM (SELECT "id", "amount" FROM '
                                     '"sales_lh"."product_sales_orders"."orders__v1_0") o JOIN "cs_lh"."dbo"."customers" c ON c.id = o.id) AS "customer_360"')
    o = pr.out(p)
    assert o["version"]["built_on"] == [{"product": "Sales orders", "version": "1.0"}]
    assert "built_on" not in pr.out(env["sales"])["version"]


def test_a_product_isnt_built_on_itself_nor_holds_product_views(env):
    p = _c360()
    pv.remember("cs_lh", "dbo", "loop", meta("SELECT * FROM product_customer_360.customer_360__v1_0", [("id", "long")]))
    with pytest.raises(ApiError, match="built on itself"):
        pr.update(CARL, p, tables=["dbo.customer_360", "dbo.loop"])
    with pytest.raises(ApiError, match="product's view"):
        pr.update(CARL, p, tables=["product_sales_orders.orders__v1_0"])


def test_subscribing_asks_for_the_upstream_and_waits_for_it(env):
    log = env["log"]
    p = _c360()
    log["sql"].clear()
    s = run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True, note="Churn"))
    assert s["status"] == "requested" and ps.out(s)["built_on"] == ["Sales orders 1.0"]
    s = run(ps.approve(CARL, s, p, "Carl"))
    assert s["status"] == "waiting" and log["sql"] == [] and log["views"] == []                 # (nothing readable yet)
    up = ps.current(env["sales"]["id"], "p-fin")                                                  # (asked for Finance, for Priya to answer)
    assert up["status"] == "requested" and up["lakehouse"] == "fin_lh" and up["version"] == "1.0" and up["accepted_by"] == "Marco"
    assert "Customer 360" in up["note"] and ("owner", "Sales orders", "p-fin") in log["mail"]
    assert ps.needs(s) == [{"product": "Sales orders", "product_id": env["sales"]["id"], "status": "requested"}]
    assert [x["id"] for x in ps.to_decide(PRIYA)] == [up["id"]]
    run(ps.approve(PRIYA, up, env["sales"], "Priya"))                                             # (Sales says yes: both active)
    s = ps.get(s["id"])
    assert ps.get(up["id"])["status"] == "active" and s["status"] == "active" and s["decided_by"] == "Carl"
    assert s["views"] == ["fin_lh.product_customer_360.customer_360__v1_0"]
    # (the product's own views granted, nothing underneath: its view runs as Customer Service, and reads Sales as it)
    assert set(log["views"]) == {"cs_lh.product_customer_360.customer_360__v1_0", "sales_lh.product_sales_orders.orders__v1_0"}
    assert not db.q("select * from table_shares where to_pid='p-fin'")
    assert {(r["schema_name"], r["view_name"]) for r in db.q("select * from view_shares where sub_id=?", s["id"])} == \
        {("product_customer_360", "customer_360__v1_0")}
    assert 'FROM "cs_lh"."product_customer_360"."customer_360__v1_0"' in log["sql"][-1]



def test_a_waiting_subscription_that_failed_to_activate_is_approved_again(env, monkeypatch):
    """Its upstream became active but making it active failed (the private data policy, say): it stays waiting, and
    approving it again tries again (it used to say there was no request)."""
    p = _c360()
    s = run(ps.approve(CARL, run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Carl"))
    up = ps.current(env["sales"]["id"], "p-fin")
    real = ps.activate

    async def refuse(sub, prod, by, user=None):
        if sub["id"] == s["id"]:
            raise ApiError("private columns")
        return await real(sub, prod, by, user)
    monkeypatch.setattr(ps, "activate", refuse)
    run(ps.approve(PRIYA, up, env["sales"], "Priya"))
    assert ps.get(s["id"])["status"] == "waiting"
    with pytest.raises(ApiError, match="private columns"):
        run(ps.approve(CARL, ps.get(s["id"]), p, "Carl"))                                       # (the reason, said now)
    monkeypatch.setattr(ps, "activate", real)
    s = run(ps.approve(CARL, ps.get(s["id"]), p, "Carl again"))
    assert s["status"] == "active" and s["decided_by"] == "Carl"


def test_the_private_data_policy_looks_at_what_the_view_shows_through_its_chain(env, monkeypatch):
    """Nothing underneath is shared any more (the view runs as its workspace): the private data policy looks at what the
    view shows, followed down its chain (the view of Customer Service it puts in, the tables under it)."""
    from app import dlp, privatedata
    privatedata.init(); dlp.init()
    db.x("delete from private_columns"); db.x("delete from dlp_policy")
    db.x("insert into private_columns (catalog, schema_name, table_name, column_name, kind, share, dismissed_by, at) values "
         "('cs_lh','dbo','customers','name','name',1,'',0)")
    dlp.set_level("platform", "block", "admin")
    run(ps.activate(run(ps.request(MARCO, env["sales"], "p-fin", "fin_lh", accept=True)), env["sales"], "Priya"))
    p = _c360()
    try:
        with pytest.raises(ApiError, match=r"doesn't let product_customer_360.customer_360__v1_0 leave .*name .*from cs_lh.dbo.customers"):
            run(ps.approve(CARL, run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Carl"))
    finally:
        db.x("delete from private_columns"); db.x("delete from dlp_policy")


def test_a_product_nobody_could_subscribe_to_says_so_before_and_after_publishing(env):
    """A view reading another lakehouse's table directly: the draft says no other workspace could subscribe, and so does
    the published version (it used to publish silently, and only a subscriber found out)."""
    pv.remember("cs_lh", "dbo", "direct", meta('SELECT "id" FROM "sales_lh"."dbo"."orders"', [("id", "long")], "vid-direct"))
    p = pr.create(CARL, "p-cs", "cs_lh", "Direct", description="Reads Sales directly.", terms="Service use.", tables=["dbo.direct"])
    assert "another lakehouse directly" in pr.out(pr.get(p["id"]), see_draft=True)["draft"]["cant_subscribe"]
    run(pr.publish(DANA, pr.send(CARL, p)))
    assert "another lakehouse directly" in pr.out(pr.get(p["id"]))["version"]["cant_subscribe"]
    assert "cant_subscribe" not in pr.out(_c360())["version"]

def test_an_upstream_subscription_it_has_is_used(env):
    run(ps.activate(run(ps.request(MARCO, env["sales"], "p-fin", "fin_lh", accept=True)), env["sales"], "Priya"))
    p = _c360()
    from app import marks
    marks.save(p["project_id"], f"product:{p['id']}", "certified", [], "test", True, product_ok=True)
    ps.set_public(p, True)
    s = run(ps.request(MARCO, pr.get(p["id"]), "p-fin", "fin_lh", accept=True))
    assert s["status"] == "active" and s["decided_by"] == "public"
    assert len(db.q("select * from product_subs where to_pid='p-fin' and product_id=?", env["sales"]["id"])) == 1


def test_ending_an_upstream_subscription_warns_and_shows_it_broken(env):
    run(ps.activate(run(ps.request(MARCO, env["sales"], "p-fin", "fin_lh", accept=True)), env["sales"], "Priya"))
    p = _c360()
    s = run(ps.approve(CARL, run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Carl"))
    assert s["status"] == "active" and ps.broken(["p-fin"]) == []
    got = run(ps.end(MARCO, ps.current(env["sales"]["id"], "p-fin"), env["sales"], by_consumer=True))
    assert got["status"] == "ended" and "Customer 360" in got["warning"] and "stop working" in got["warning"]
    b = ps.broken(["p-fin"])
    assert [(x["product"], x["missing"]) for x in b] == [("Customer 360", ["Sales orders"])]
    assert "no longer subscribes to Sales orders" in ps.out(ps.get(s["id"]))["broken"]
    got = run(ps.end(MARCO, ps.get(s["id"]), p, by_consumer=True))                                # (the downstream one: no warning)
    assert "warning" not in got and ps.broken(["p-fin"]) == []


def test_a_view_reading_another_lakehouse_directly_cant_be_subscribed(env):
    pv.remember("cs_lh", "dbo", "direct", meta("SELECT id FROM sales_lh.dbo.orders", [("id", "long")]))
    p = pr.create(CARL, "p-cs", "cs_lh", "Direct", description="d", terms="t", tables=["dbo.direct"])
    run(pr.publish(DANA, pr.send(CARL, p)))
    with pytest.raises(ApiError, match="another lakehouse directly"):
        run(ps.request(MARCO, pr.get(p["id"]), "p-fin", "fin_lh", accept=True))


def test_view_grants_follow_the_subscribing_workspace(monkeypatch):
    db.init(); sharing.init(); pv.init()
    for t in ("view_shares", "view_grants"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='cs_lh'")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('cs_lh', 'p-cs', 'whC')")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: LAKES.get(c))
    calls, readers = [], {"p-fin": {"oidc~marco", "oidc~ws-fin"}}

    async def rest(user, method, path, **kw):
        return {"metadata": {"view-uuid": "u1"}} if path == "/whC/namespaces/dbo/views/customer_360" else None

    async def lk(user, method, path, project=None, **kw):
        calls.append((method, path, project, kw.get("json")))
        return {"assignments": []} if method == "GET" else None

    async def who(ops, pid):
        return set(readers.get(pid, set()))
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(sharing, "readers", who)
    ops = U(token="ops")
    run(pv.share({"id": 7, "to_pid": "p-fin"}, "cs_lh", [("dbo", "customer_360")], ops))
    assert calls[-1] == ("POST", "/permissions/warehouse/whC/view/u1/assignments", "p-cs",
                         {"writes": [{"type": "select", "user": "oidc~marco"}, {"type": "select", "user": "oidc~ws-fin"}]})
    readers["p-fin"].discard("oidc~marco")                                                       # (Marco left Finance)
    assert run(pv.sync_view("cs_lh", "dbo", "customer_360", ops)) == 1
    assert calls[-1][3] == {"deletes": [{"type": "select", "user": "oidc~marco"}]}
    run(pv.unshare({"id": 7}, ops))
    assert calls[-1][3] == {"deletes": [{"type": "select", "user": "oidc~ws-fin"}]} and not db.q("select 1 from view_grants")
    with pytest.raises(ApiError, match="no view dbo.gone"):
        run(pv.share({"id": 7, "to_pid": "p-fin"}, "cs_lh", [("dbo", "gone")], ops))


def test_a_producers_views_made_again_are_granted_again(monkeypatch):
    """Customer Service's Customer 360 view read Sales 1.1's views; its subscription moved to 1.2, so the view reads the 1.2
    views now: Customer 360's subscribers get those granted, and the grants on the 1.1 views (gone) are taken back."""
    import asyncio
    from app import db, products as pr, productsubs as ps, productviews as pv
    db.init()
    pv.init()
    db.x("delete from view_shares where catalog='svc_lh'")
    db.x("insert into view_shares values (?,?,?,?,?)", 46, "svc_lh", "care", "c360", "dit")
    db.x("insert into view_shares values (?,?,?,?,?)", 46, "svc_lh", "product_sales", "dim_customer__v1_1", "dit")
    p = {"id": 43, "name": "C360", "catalog": "svc_lh", "slug": "c360"}
    monkeypatch.setattr(pr, "all_products", lambda: [p, {"id": 9, "name": "other", "catalog": "x"}])
    monkeypatch.setattr(ps, "of_product", lambda pid, st: [{"id": 46, "to_pid": "dit", "major": 1, "minor": 0}] if pid == 43 else 1 / 0)
    monkeypatch.setattr(ps, "version_of", lambda p, a, b: {"tables": [{"schema": "care", "table": "c360"}]})
    monkeypatch.setattr(pv, "reach", lambda p, t: {"tables": [], "views": [("care", "c360")], "products": [("product_sales", "dim_customer__v1_2")],
                                                    "shortcuts": [], "outside": []})
    granted, synced = [], []

    async def grant(p, s, v, ops):
        for x in [("care", "c360"), ("product_sales", "dim_customer__v1_2")]:
            db.x("insert or ignore into view_shares values (?,?,?,?,?)", s["id"], p["catalog"], *x, s["to_pid"])
        granted.append(s["id"])

    async def sync_view(c, s, v, ops=None):
        synced.append((c, s, v))
        return 1
    monkeypatch.setattr(ps, "grant", grant)
    monkeypatch.setattr(pv, "sync_view", sync_view)
    assert asyncio.run(ps.regrant("svc_lh", object())) == 1
    assert granted == [46] and synced == [("svc_lh", "product_sales", "dim_customer__v1_1")]
    assert sorted(r["view_name"] for r in db.q("select view_name from view_shares where catalog='svc_lh'")) == ["c360", "dim_customer__v1_2"]
    db.x("delete from view_shares where catalog='svc_lh'")


_REFRESH = pv.refresh                                                    # (the real one: the fixture stubs it out)


def test_the_views_refresh_keeps_the_subscriptions_views(env, monkeypatch):
    """A workspace's views refresh lists its lakehouses' schemas but not product_* ones (a subscription remembers its views
    there): it forgets views gone from the others, never a subscription's (else a product built on it can't be planned)."""
    for sch, v in (("product_sales_orders", "orders__v1_0"), ("gold", "gone_view")):
        db.x("insert into view_defs (catalog, schema_name, view_name, view_id, sql, at) values ('fin_lh', ?, ?, 'x', 'SELECT 1', 0)", sch, v)

    async def listing(ops, path, key):
        return [["gold"], ["product_sales_orders"]] if key == "namespaces" else []

    async def ops():
        return U(token="ops")
    monkeypatch.setattr(datagov, "_all", listing)
    monkeypatch.setattr(svc, "_ops", ops)
    asyncio.run(_REFRESH(LAKES["fin_lh"], force=True))
    assert pv.is_view("fin_lh", "product_sales_orders", "orders__v1_0") and not pv.is_view("fin_lh", "gold", "gone_view")
