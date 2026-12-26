"""Subscribing to data products (productsubs.py): asking with the terms accepted, the owner's answer, public products,
the shares and views it makes, ending, terms that change."""
import asyncio
import datetime as dt
import time
from types import SimpleNamespace as U

import pytest

from app import datagov, db, dlp, lakefiles, products as pr, productsubs as ps, sharing, services as svc, shortcuts, tenant
from app.services import ApiError

PRIYA = U(sub="s-priya", username="priya", name="Priya", kind="user")      # the product's owner (Sales)
DANA = U(sub="s-dana", username="dana", name="Dana", kind="user")          # the domain's owner
MARCO = U(sub="s-marco", username="marco", name="Marco", kind="user")      # Finance: the consumer
run = asyncio.run
REAL_DROP = ps._drop_views                                             # (the fixture stands in for it)


@pytest.fixture
def env(monkeypatch):
    db.init(); datagov.init(); sharing.init(); shortcuts.init(); ps.init(); pr.init()
    db.x("delete from item_marks where ref like 'product:%'")
    from app import productviews as pv
    for t in ("products", "product_versions", "product_subs", "product_shares", "domains", "domain_people", "workspace_domains", "table_shares",
              "product_definer", "view_shares", "view_grants"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('sales_lh', 'fin_lh')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('sales_lh', 'p-sales', 'whS')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('fin_lh', 'p-fin', 'whF')")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales_lh": "p-sales", "fin_lh": "p-fin"}.get(c))
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount", "double"), ("email", "varchar")])
    datagov.remember_columns("sales_lh", "dbo", "customers", [("id", "bigint"), ("name", "varchar")])
    did = datagov.save_domain(None, "Sales", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    db.x("insert into workspace_domains values ('p-sales', ?, 'admin', 0)", did)
    log = {"sql": [], "synced": [], "mail": [], "granted": []}

    async def run_pr(p, user, sqls):
        log["sql"].extend(sqls)

    async def run_in(pid, catalog, sqls, user=None):
        log["sql"].extend(sqls)

    async def tid(ops, c, s, t):
        return f"tid-{t}"

    async def sync(c, s, t, ops=None):
        log["synced"].append(t)
        return 0

    async def ops():
        return U(token="ops")

    async def mail_admins(pid, subject, text):
        log["mail"].append((pid, subject))

    async def mail_owner(p, s, who):
        log["mail"].append(("owner", p["name"]))

    async def drop_views(s, p):
        log["sql"].extend(f"DROP VIEW {v}" for v in s["views"])

    async def reload(*a):
        return True

    async def vid(ops, c, s, v):
        return f"vid-{v}"

    async def sync_view(c, s, v, ops=None):
        log["granted"].append(f"{c}.{s}.{v}")
        return 0
    monkeypatch.setattr(pv, "view_id", vid)
    monkeypatch.setattr(pv, "sync_view", sync_view)
    monkeypatch.setattr(pr, "_run", run_pr)
    monkeypatch.setattr(ps, "_run_in", run_in)
    monkeypatch.setattr(sharing, "_table_id", tid)
    monkeypatch.setattr(sharing, "sync_table", sync)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(ps, "_mail_admins", mail_admins)
    monkeypatch.setattr(ps, "_mail_owner", mail_owner)
    monkeypatch.setattr(ps, "_drop_views", drop_views)
    monkeypatch.setattr(datagov, "reload_columns", reload)
    monkeypatch.setattr(dlp, "check_share", lambda *a, **k: None)
    monkeypatch.setattr(tenant, "require", lambda *a: None)
    p = pr.create(PRIYA, "p-sales", "sales_lh", "Sales orders", description="Orders.", terms="Internal reporting only.",
                  tables=[{"schema": "dbo", "table": "orders", "columns": ["id", "amount"]}])
    run(pr.publish(DANA, pr.send(PRIYA, p)))
    log["sql"].clear()
    return pr.get(p["id"]), log


def test_asked_approved_and_readable(env):
    p, log = env
    s = run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True, note="Monthly revenue"))
    assert s["status"] == "requested" and s["version"] == "1.0" and s["accepted_by"] == "Marco" and s["terms_version"] == "1.0.0"
    assert log["mail"] == [("owner", "Sales orders")] and log["sql"] == []
    assert [x["id"] for x in ps.to_decide(PRIYA)] == [s["id"]] and [x["id"] for x in ps.to_decide(DANA)] == [s["id"]] and ps.to_decide(MARCO) == []
    s = run(ps.activate(s, p, "Priya"))
    assert s["status"] == "active" and s["views"] == ["fin_lh.product_sales_orders.orders__v1_0"]
    # (its view reads the producer's view, which runs as the producing workspace)
    assert log["sql"] == ['CREATE SCHEMA IF NOT EXISTS "fin_lh"."product_sales_orders"',
                          'CREATE OR REPLACE VIEW "fin_lh"."product_sales_orders"."orders__v1_0" SECURITY INVOKER AS SELECT "id", "amount" '
                          'FROM "sales_lh"."product_sales_orders"."orders__v1_0"']
    assert not db.q("select * from table_shares") and log["synced"] == []                    # (nothing underneath is shared)
    assert log["granted"] == ["sales_lh.product_sales_orders.orders__v1_0"]                   # (the producer's view only)
    assert [(r["schema_name"], r["view_name"], r["to_pid"]) for r in db.q("select * from view_shares")] == [("product_sales_orders", "orders__v1_0", "p-fin")]


def test_studio_notes_what_a_subscriptions_views_say(env, monkeypatch):
    """Retiring a forwarding name asks Studio's notes of views what reads it: a subscription's views are noted when made, and
    forgotten when dropped, or the notes keep naming a moved table's old address."""
    from app import productviews
    p, log = env
    noted = []

    async def load(catalog, schema, view, ops=None):
        noted.append((catalog, schema, view))
        return True
    monkeypatch.setattr(productviews, "load", load)
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    assert noted == [("fin_lh", "product_sales_orders", "orders__v1_0")]
    db.x("insert or replace into view_defs values ('fin_lh','product_sales_orders','orders__v1_0','','old sql','','','[]',0)")
    monkeypatch.setattr(ps, "_drop_views", REAL_DROP)
    from app import services as svc, sharing

    async def rest(*a, **k):
        return {}
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(svc, "_ops", lambda: asyncio.sleep(0, "ops"))
    monkeypatch.setattr(sharing, "_warehouse", lambda c: "wh")
    run(ps._drop_views(s, p))
    assert not db.q("select 1 from view_defs where catalog='fin_lh' and view_name='orders__v1_0'")


def test_public_is_at_once_and_what_isnt_taken(env):
    p, log = env
    with pytest.raises(ApiError, match="Accept"):
        run(ps.request(MARCO, p, "p-fin", "fin_lh"))
    with pytest.raises(ApiError, match="own workspace"):
        run(ps.request(MARCO, p, "p-sales", "sales_lh", accept=True))
    with pytest.raises(ApiError, match="No lakehouse"):
        run(ps.request(MARCO, p, "p-fin", "sales_lh", accept=True))
    with pytest.raises(ApiError, match="no version 3.1"):
        run(ps.request(MARCO, p, "p-fin", "fin_lh", "3.1", accept=True))
    with pytest.raises(ApiError, match="must be certified first"):
        ps.set_public(p, True)
    pr.certify(DANA, p, "certified", "Reconciled")
    ps.set_public(p, True)
    s = run(ps.request(MARCO, pr.get(p["id"]), "p-fin", "fin_lh", accept=True))
    assert s["status"] == "active" and s["decided_by"] == "public" and log["mail"] == []
    with pytest.raises(ApiError, match="subscribes to Sales orders already"):
        run(ps.request(MARCO, pr.get(p["id"]), "p-fin", "fin_lh", accept=True))


def test_a_failed_activation_takes_back_what_it_did(env, monkeypatch):
    p, log = env
    pr.certify(DANA, p, "certified")
    ps.set_public(p, True)

    async def boom(pid, catalog, sqls, user=None):
        raise ApiError("SQL engine down")
    monkeypatch.setattr(ps, "_run_in", boom)
    with pytest.raises(ApiError, match="down"):
        run(ps.request(MARCO, pr.get(p["id"]), "p-fin", "fin_lh", accept=True))
    assert not db.q("select 1 from table_shares") and not db.q("select 1 from product_subs") and not db.q("select 1 from product_shares")


def test_ending_takes_back_only_what_only_it_needed(env):
    p, log = env
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    q = pr.create(PRIYA, "p-sales", "sales_lh", "Orders slim", description="d", terms="t", tables=["dbo.orders", "dbo.customers"])
    run(pr.publish(DANA, pr.send(PRIYA, q)))
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at) values ('p-sales', 'sales_lh', 'dbo', 'customers', 'p-fin', 'an admin', 0)")
    s2 = run(ps.activate(run(ps.request(MARCO, pr.get(q["id"]), "p-fin", "fin_lh", accept=True)), pr.get(q["id"]), "Priya"))
    with pytest.raises(ApiError, match="Say why"):
        run(ps.end(PRIYA, s, p, ""))                                    # (the owner ending it: a reason, for the mail)
    log["sql"].clear()
    assert {r["table_name"] for r in db.q("select * from table_shares")} == {"customers"}      # (subscribing shares no table)
    run(ps.end(MARCO, s, p, by_consumer=True))
    assert log["sql"][0] == "DROP VIEW fin_lh.product_sales_orders.orders__v1_0" and log["mail"][-1][0] != "p-fin"
    assert {(r["schema_name"], r["view_name"]) for r in db.q("select * from view_shares")} == {("product_orders_slim", "orders__v1_0"),
                                                                                              ("product_orders_slim", "customers__v1_0")}
    run(ps.end(PRIYA, ps.get(s2["id"]), pr.get(q["id"]), "Misused"))
    assert [r["by"] for r in db.q("select * from table_shares")] == ["an admin"]              # (one made by hand stays)
    assert not db.q("select 1 from view_shares")
    assert log["mail"][-1] == ("p-fin", "Priya ended your workspace's subscription to Orders slim")
    with pytest.raises(ApiError, match="ended already"):
        run(ps.end(MARCO, ps.get(s["id"]), p, by_consumer=True))


def test_an_older_minor_gets_the_newest_and_terms_that_change(env):
    p, log = env
    p = pr.update(PRIYA, p, tables=["dbo.orders"])
    run(pr.publish(DANA, pr.send(PRIYA, p)))                                                     # 1.1.0: email added
    log["sql"].clear()
    s = run(ps.activate(run(ps.request(MARCO, pr.get(p["id"]), "p-fin", "fin_lh", "1.0", accept=True)), pr.get(p["id"]), "Priya"))
    assert s["views"] == ["fin_lh.product_sales_orders.orders__v1_1"] and '"email"' in log["sql"][-1]      # (1.0 asked: its major's newest)
    assert not ps.terms_changed(s, pr.get(p["id"]))
    run(pr.publish(DANA, pr.send(PRIYA, pr.update(PRIYA, pr.get(p["id"]), terms="Internal reporting; no exports."))))   # 1.1.1
    assert ps.terms_changed(ps.get(s["id"]), pr.get(p["id"]))
    s = ps.accept_again(MARCO, ps.get(s["id"]), pr.get(p["id"]))
    assert not ps.terms_changed(s, pr.get(p["id"])) and s["terms_version"] == "1.1.1"


def test_a_product_holding_a_shortcut_cant_be_subscribed(env, monkeypatch):
    p, log = env
    monkeypatch.setattr(datagov, "shortcut_source", lambda c, s, t: ("p-gold", ["gold", "dbo", t]) if t == "orders" else None)
    with pytest.raises(ApiError, match="another workspace's table"):
        run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True))


def test_who_decides_and_public_needs_a_version(env):
    p, log = env
    assert ps.may_decide(PRIYA, p) and ps.may_decide(DANA, p) and not ps.may_decide(MARCO, p)
    d = pr.create(PRIYA, "p-sales", "sales_lh", "Unpublished")
    with pytest.raises(ApiError, match="Publish it first"):
        ps.set_public(d, True)


def test_a_new_share_seen_a_moment_later_is_waited_for(env, monkeypatch):
    p, log = env
    tries = []

    async def slow_grants(pid, catalog, sqls, user=None):
        tries.append(1)
        if len(tries) < 3:
            raise ApiError("Access Denied: Cannot select from columns [id] in table or view sales_lh.dbo.orders")
        log["sql"].extend(sqls)
    monkeypatch.setattr(ps, "_run_in", slow_grants)
    real = ps._fresh_grants
    monkeypatch.setattr(ps, "_fresh_grants", lambda make: real(make, wait=5, every=0.01))
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    assert s["status"] == "active" and len(tries) == 3

    async def broken(pid, catalog, sqls, user=None):
        raise ApiError("Schema 'x' does not exist")
    monkeypatch.setattr(ps, "_run_in", broken)
    tries.clear()
    with pytest.raises(ApiError, match="does not exist"):                # (anything else: at once, not waited)
        run(real(lambda: broken("p", "c", []), wait=5, every=0.01))


def test_dropping_goes_through_the_catalog_as_the_operator(env, monkeypatch):
    p, log = env
    calls = []

    async def rest(user, method, path, **kw):
        calls.append((user.token, method, path))
        if method == "DELETE" and path.endswith("/namespaces/product_sales_orders"):
            raise ApiError("DELETE ...: 409 Namespace is not empty")
        return {"identifiers": []} if method == "GET" else None
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(sharing, "_warehouse", lambda c: "whF")
    s = run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    run(REAL_DROP(s, p))
    assert ("ops", "DELETE", "/whF/namespaces/product_sales_orders/views/orders__v1_0") in calls
    assert calls[-1] == ("ops", "DELETE", "/whF/namespaces/product_sales_orders")          # (not empty: kept, quietly)



def test_certifying_a_product_and_the_uncertified_badge(env):
    """The domain certifies its products (owners and stewards; a year by default); its owner may only promote. Only a
    certified product goes public; taking certification back makes it ask first again."""
    from app import marks, productlife
    p, log = env
    assert pr.out(pr.get(p["id"]))["certification"] == {"state": "uncertified"} and not marks.endorsed(pr.cert(p))
    with pytest.raises(ApiError, match="certify its products"):
        pr.certify(PRIYA, p, "certified")
    assert pr.certify(PRIYA, p, "promoted")["state"] == "promoted" and marks.endorsed(pr.cert(p)) and not pr.certified(p)
    with pytest.raises(ApiError, match="must be certified"):
        ps.set_public(pr.get(p["id"]), True)
    m = pr.certify(DANA, pr.get(p["id"]), "certified", "Reconciled with the ledger")
    assert m["until"] == (productlife.today() + dt.timedelta(days=365)).isoformat() and pr.certified(pr.get(p["id"]))
    assert pr.out(pr.get(p["id"]))["certification"]["state"] == "certified"
    ps.set_public(pr.get(p["id"]), True)
    with pytest.raises(ApiError, match="certify its products"):
        pr.certify(PRIYA, pr.get(p["id"]), "")                   # (the owner can't take the domain's certification back)
    pr.certify(DANA, pr.get(p["id"]), "")
    assert not pr.get(p["id"])["public"] and pr.cert(pr.get(p["id"]))["state"] == ""
    d = pr.create(PRIYA, "p-sales", "sales_lh", "Unpublished")
    with pytest.raises(ApiError, match="Publish it first"):
        pr.certify(DANA, d, "certified")
    db.x("update product_versions set deprecated_at=?, retire_on='2026-01-01', retired_at=? where product_id=?", time.time(), time.time(), p["id"])
    with pytest.raises(ApiError, match="retired"):                                       # (nothing left to rely on)
        pr.certify(DANA, pr.get(p["id"]), "certified")
    pr.certify(DANA, pr.get(p["id"]), "")                                                # (taking it back still works)


def test_products_many_rely_on_are_chased(env, monkeypatch):
    from app import productwarranty as pw
    p, log = env
    for i, ws in enumerate(("p-fin", "p-a", "p-b")):
        db.x("insert into product_subs (product_id, to_pid, lakehouse, status, major, minor) values (?,?,?,?,1,0)", p["id"], ws, f"lh{i}", "active")
    assert not [x for x in pw.to_do(DANA) if x["kind"] == "certify"]                 # (published today: not yet)
    db.x("update product_versions set at=? where product_id=?", time.time() - 61 * 86400, p["id"])
    got = [x for x in pw.to_do(DANA) if x["kind"] == "certify"]
    assert len(got) == 1 and "3 workspaces subscribe" in got[0]["why"]
    assert not [x for x in pw.to_do(MARCO) if x["kind"] == "certify"]                # (not his domain)
    pr.certify(DANA, p, "certified")
    assert not [x for x in pw.to_do(DANA) if x["kind"] == "certify"]


def test_tables_others_rely_on(env):
    """Shared, or in a published product: relied on (the Uncertified badge when not endorsed); a cross-domain share 60+ days
    old running beyond 90 days puts the table on the domain's to-do until it's certified."""
    from app import marks
    p, log = env
    assert "table:sales_lh.dbo.orders" in marks.relied_on("p-sales") and "table:sales_lh.dbo.customers" not in marks.relied_on("p-sales")
    today = dt.date.today()
    old = time.time() - 70 * 86400
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, until, policy) values (?,?,?,?,?,?,?,?,?)",
         "p-sales", "sales_lh", "dbo", "customers", "p-fin", "dana", old, (today + dt.timedelta(days=60)).isoformat(), "across")
    assert "table:sales_lh.dbo.customers" in marks.relied_on("p-sales")
    assert datagov.relied_on_long("p-sales", today) == {"table:sales_lh.dbo.customers": dt.date.fromtimestamp(old).isoformat()}
    db.x("update table_shares set until=? where table_name='customers'", (dt.date.fromtimestamp(old) + dt.timedelta(days=90)).isoformat())
    assert datagov.relied_on_long("p-sales", today) == {}                                          # (a 90-day share: not chased)


def test_readiness_is_warned_not_blocking(env, monkeypatch):
    """Before a table is shared outside its team or put in a product: a description, an owner, a steward, private data
    handled. Publishing and cross-domain shares say what's missing, and go ahead; the scorecard keeps it."""
    from app import privatedata, productscore, readiness, tablesecurity
    p, log = env
    privatedata.init(); tablesecurity.init()
    monkeypatch.setattr(privatedata, "tables_with", lambda pid: {"sales_lh.dbo.orders": ["email"]})
    monkeypatch.setattr(tablesecurity, "list_for", lambda pid: [])
    assert readiness.gaps("p-sales", "sales_lh", "dbo", "orders") == ["description", "owner", "steward", "private"]
    got = readiness.of_product(p)
    assert got == [{"table": "sales_lh.dbo.orders", "missing": [readiness.WHAT[k] for k in ("description", "owner", "steward", "private")]}]
    assert "sales_lh.dbo.orders lacks a description" in readiness.said(got)
    assert productscore.card(pr.get(p["id"]))["not_ready"] == got
    pr.update(PRIYA, pr.get(p["id"]), description="new words")
    out = run(pr.publish(DANA, pr.send(PRIYA, pr.get(p["id"]))))
    assert out["published"] == "1.0.1" and out.get("not_ready")                      # (published all the same)
    monkeypatch.setattr(tablesecurity, "list_for", lambda pid: [{"catalog": "sales_lh", "schema_name": "dbo", "table_name": "orders"}])
    datagov.save_info("p-sales", datagov.table_ref("sales_lh", "dbo", "orders"), "priya", description="Orders",
                      owner={"sub": "s-priya", "name": "Priya"}, steward={"sub": "s-dana", "name": "Dana"})
    assert readiness.gaps("p-sales", "sales_lh", "dbo", "orders") == [] and productscore.card(pr.get(p["id"]))["not_ready"] == []


def test_one_change_at_a_time_withdrawn_stays_withdrawn(env, monkeypatch):
    """Approving and withdrawing a request race. Each change claims the subscription while it still
    has the status it read: an approval of a request withdrawn meanwhile is refused (nothing shared, no views); a withdrawal
    while an approval is making its shares and views is refused, not overwritten by it; a decline of one approved
    meanwhile is refused."""
    p, log = env
    s = run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True))
    assert run(ps.end(MARCO, s, p, by_consumer=True))["status"] == "ended"
    with pytest.raises(ApiError, match="right now, or just changed"):
        run(ps.activate(s, p, "Priya"))                                  # (the owner's page still showed it asked)
    assert ps.get(s["id"])["status"] == "ended" and not db.q("select 1 from table_shares") and not db.q("select 1 from product_shares")
    assert log["sql"] == []

    s = run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True))
    withdrawn = []
    real = ps._run_in

    async def meanwhile(pid, catalog, sqls, user=None):
        try:
            await ps.end(MARCO, s, p, by_consumer=True)                  # (the consumer withdraws while it's being made)
            withdrawn.append("ended")
        except ApiError as e:
            withdrawn.append(str(e))
        await real(pid, catalog, sqls, user)
    monkeypatch.setattr(ps, "_run_in", meanwhile)
    got = run(ps.activate(s, p, "Priya"))
    assert "right now" in withdrawn[0] and got["status"] == "active"
    monkeypatch.setattr(ps, "_run_in", real)
    with pytest.raises(ApiError, match="answered this request just now"):
        ps.decline(PRIYA, s, "Not for Finance")                          # (the snapshot said asked; it's active now)
    assert ps.get(s["id"])["status"] == "active" and ps.get(s["id"])["busy"] is None


def test_a_claim_left_by_a_stopped_studio_runs_out(env):
    p, log = env
    s = run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True))
    db.x("update product_subs set busy='x', busy_at=? where id=?", time.time() - ps.BUSY_FOR - 1, s["id"])
    assert run(ps.activate(s, p, "Priya"))["status"] == "active"


def test_with_sharing_off_no_new_product_share(env, monkeypatch):
    """The tenant's "Share with other workspaces" switch stops every new share, not only new
    requests: approving one asked before the switch went off makes none."""
    p, log = env
    s = run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True))

    def require(key):
        if key == "sharing":
            raise ApiError("Sharing is turned off on this platform")
    monkeypatch.setattr(tenant, "require", require)
    with pytest.raises(ApiError, match="turned off"):
        run(ps.approve(PRIYA, s, p, "Priya"))
    assert not db.q("select 1 from table_shares") and not db.q("select 1 from view_shares") and ps.get(s["id"])["status"] == "requested"


def test_a_steward_doesnt_review_their_own_change(env, monkeypatch):
    """Four eyes on a product's review means neither whoever sent it nor whoever made its last
    change publishes it as reviewed; a domain owner's own change goes through as published without review."""
    p, log = env
    STAN = U(sub="s-stan", username="stan", name="Stan", kind="user")
    did = datagov.domain_of("p-sales")["id"]
    datagov.set_person(did, {"sub": STAN.sub, "name": "Stan"}, "steward", True, "admin")

    async def powers(user, pid, ref=None):
        return {"member": True, "write": True, "admin": False, "domain": None, "domain_roles": set(), "platform_admin": False, "ws_domain": None}
    monkeypatch.setattr(datagov, "powers", powers)
    q = pr.send(PRIYA, pr.update(STAN, p, description="Orders, by Stan."))
    w = run(pr.powers(STAN, q))
    assert not w["review"] and not w["self_publish"] and q["id"] not in [x["id"] for x in pr.to_review(STAN)]
    assert run(pr.powers(DANA, q))["review"]
    q = pr.send(PRIYA, pr.update(DANA, pr.get(p["id"]), description="Orders, by Dana."))
    d = run(pr.powers(DANA, q))
    assert not d["review"] and d["self_publish"]
    v = run(pr.publish(DANA, q))
    assert pr.latest(p["id"])["self_published"] == 1 and v["published"]


def test_only_the_owner_admins_and_domain_owners_set_a_products_rules(env, monkeypatch):
    """A product's rules are the boundary its subscribers were given: a contributor of its workspace
    doesn't loosen them; its owner (still in the workspace), the workspace's admins and the domain's owners do."""
    from app import productrules, productwarranty
    p, log = env
    CARL = U(sub="s-carl", username="carl", name="Carl", kind="user")
    admin = {"carl": False}

    async def powers(user, pid, ref=None):
        return {"member": True, "write": True, "admin": admin.get(user.username, False), "domain": None, "domain_roles": set(),
                "platform_admin": False, "ws_domain": None}

    async def stayed(p_):
        return False
    monkeypatch.setattr(datagov, "powers", powers)
    monkeypatch.setattr(productwarranty, "owner_left", stayed)
    with pytest.raises(ApiError, match="owner, its workspace's admins"):
        run(productrules.save(CARL, p, {"rows": [], "columns": []}))
    for who in (PRIYA, DANA):                                            # (past the check: the product has no model here)
        with pytest.raises(ApiError, match="has no semantic model"):
            run(productrules.save(who, p, {"rows": [], "columns": []}))
    admin["carl"] = True
    with pytest.raises(ApiError, match="has no semantic model"):
        run(productrules.save(CARL, p, {"rows": [], "columns": []}))


def test_a_certificate_lasts_a_year_from_the_products_today(env, monkeypatch):
    """The year a certificate lasts starts on the day the product dates go by (productlife.today(), in the installation's
    zone), not the server's own date."""
    import datetime as dt
    from app import marks, productlife
    p, _ = env
    monkeypatch.setattr(productlife, "today", lambda: dt.date(2031, 12, 31))
    pr.certify(DANA, p, "certified", "Checked")
    assert marks.get(p["project_id"], f"product:{p['id']}")["until"] == "2032-12-30"


def test_a_tables_lineage_names_the_products_that_serve_it(env, monkeypatch):
    """Who sees a product's subscribers on its page sees how many read it; everybody else only the published product."""
    from app import governance, nbstore
    p, _ = env

    async def access(user, pid):
        return (user.sub, pid) == (PRIYA.sub, "p-sales"), False
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "allowed", lambda user, pid: asyncio.sleep(0, set()))
    run(ps.activate(run(ps.request(MARCO, p, "p-fin", "fin_lh", accept=True)), p, "Priya"))
    of = lambda user, table: run(governance.products_of(user, "sales_lh", "dbo", table))                        # noqa: E731
    assert of(PRIYA, "orders") == [{"id": p["id"], "name": "Sales orders", "workspaces": 1}] == of(DANA, "orders")
    assert of(MARCO, "orders") == [{"id": p["id"], "name": "Sales orders", "workspaces": None}]
    assert of(PRIYA, "customers") == []


def test_how_far_a_change_reaches():
    from app.governance import reaches
    table, report, p = {"name": "a.b.c"}, {"name": "R", "dash_id": 3}, lambda n: {"id": 1, "name": "P", "workspaces": n}
    assert reaches([], []) == ""
    assert reaches([table, table, report], [p(8)]) == "2 tables, 1 report and 1 data product that 8 workspaces read"
    assert reaches([table], [p(1)]) == "1 table and 1 data product that 1 workspace reads"
    assert reaches([], [p(None)]) == "1 data product"
