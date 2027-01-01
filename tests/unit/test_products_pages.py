"""Data Products pages (main.py /products): a draft made, sent, reviewed and published by clicking through, then found
in the catalog by someone else; who sees which button."""
import re

import pytest

from app import datagov, db, lakefiles, nbstore, products as pr, services as svc
from app.auth import User

PRIYA = User(sid="s1", sub="s-priya", username="priya", name="Priya", token="t")
SAM = User(sid="s2", sub="s-sam", username="sam", name="Sam", token="t")
EVE = User(sid="s3", sub="s-eve", username="eve", name="Eve", token="t")
MARCO = User(sid="s4", sub="s-marco", username="marco", name="Marco", token="t")
P = "0c000000-0000-0000-0000-00000000000c"
F = "0f000000-0000-0000-0000-00000000000f"


@pytest.fixture
def app(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main
    from app.auth import current_user
    from app import productsubs as ps, sharing, dlp, tenant
    db.init(); datagov.init(); pr.init(); sharing.init(); ps.init(); from app import productviews; productviews.init()
    for t in ("products", "product_versions", "domains", "domain_people", "workspace_domains", "product_subs", "product_shares", "table_shares", "product_definer", "view_shares", "view_grants"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('prod_lh', 'fin_lh')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('prod_lh', ?, 'whP')", P)
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('fin_lh', ?, 'whF')", F)
    datagov.remember_columns("prod_lh", "dbo", "orders", [("id", "bigint"), ("amount", "double")])
    did = datagov.save_domain(None, "Sales", "", "admin")
    datagov.set_person(did, {"sub": SAM.sub, "name": "Sam"}, "steward", True, "admin")
    db.x("insert into workspace_domains values (?, ?, 'admin', 0)", P, did)
    who = {"u": PRIYA}
    real_project_of = lakefiles.project_of
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"prod_lh": P, "fin_lh": F}.get(c) or real_project_of(c))

    async def wss(user):
        return [{"project-id": P, "project-name": "Sales"}] if user is PRIYA else [{"project-id": F, "project-name": "Finance"}] if user is MARCO else []

    async def access(user, pid):
        ok = (user is PRIYA and pid == P) or (user is MARCO and pid == F)
        return (ok, ok)

    async def powers(user, pid, ref=None):
        w = user is PRIYA
        return {"member": w, "write": w, "admin": False, "domain": None, "domain_roles": set(), "platform_admin": False, "ws_domain": None}

    async def member(user, pid):
        return user is PRIYA

    async def names():
        return {P: "Sales", F: "Finance"}

    async def nothing(*a, **k):
        return 0
    c_sql = []

    async def run_in(pid, catalog, sqls, user=None):
        c_sql.extend(sqls)

    async def tid(*a):
        return "tid"
    monkeypatch.setattr(ps, "_run_in", run_in)
    monkeypatch.setattr(sharing, "_table_id", tid)
    monkeypatch.setattr(sharing, "sync_table", nothing)
    monkeypatch.setattr(svc, "_ops", nothing)
    monkeypatch.setattr(ps, "_mail_admins", nothing)
    monkeypatch.setattr(ps, "_mail_owner", nothing)
    monkeypatch.setattr(ps, "_drop_views", nothing)
    monkeypatch.setattr(dlp, "check_share", lambda *a, **k: None)
    monkeypatch.setattr(tenant, "require", lambda *a: None)
    from app import productviews as pv                                  # (subscribers are granted the version's views)

    async def vid(ops, c, s, v):
        return f"vid-{v}"

    async def granted(c, s, v, ops=None):
        return 0
    monkeypatch.setattr(pv, "view_id", vid)
    monkeypatch.setattr(pv, "sync_view", granted)

    async def run(p, user, sqls):
        return None

    async def reload(*a):
        return True
    monkeypatch.setattr(svc, "workspaces", wss)
    monkeypatch.setattr(svc, "is_member", member)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(datagov, "powers", powers)
    monkeypatch.setattr(datagov, "reload_columns", reload)
    from app.web import governance as web_gov, products as web_products
    for m in (main, web_gov, web_products):          # (the routes: app/web/governance.py, app/web/products.py)
        monkeypatch.setattr(m, "_all_workspaces", names)
    monkeypatch.setattr(pr, "_run", run)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    main.app.dependency_overrides[current_user] = lambda: who["u"]
    try:
        with TestClient(main.app) as c:
            c.who = who
            yield c
    finally:
        main.app.dependency_overrides.clear()


def _flash(r):
    from urllib.parse import unquote
    return unquote(r.headers.get("set-cookie", ""))


def test_draft_send_review_publish_and_find(app):
    r = app.get(f"/products/new?ws={P}&lakehouse=prod_lh")
    assert r.status_code == 200 and 'value="dbo.orders"' in r.text
    assert 'name="c:dbo.orders" value="id"' in r.text and 'name="c:dbo.orders" value="amount"' in r.text and "2 columns" in r.text
    assert 'name="cols:' not in r.text                                          # (columns are picked, never typed)
    r = app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Sales orders", "description": "Every order.", "t": "dbo.orders",
                                    "c:dbo.orders": "id", "terms": "Internal reporting.", "tag": "internal", "w_fresh_by": "daily 07:00"},
                 follow_redirects=False)
    assert r.status_code == 303 and "Drafted Sales orders" in _flash(r)
    url = r.headers["location"]
    p = pr.get("Sales orders")
    assert p["tables"] == [{"schema": "dbo", "table": "orders", "columns": ["id"]}] and p["tags"] == ["internal"]
    r = app.get(url)
    assert re.search(r'name="c:dbo.orders" value="id" checked', r.text) and not re.search(r'value="amount" checked', r.text)
    assert "1 of 2 columns" in r.text
    assert "Send to review" in r.text and "/publish" not in r.text
    assert "Sent Sales orders to the Sales domain" in _flash(app.post(url + "/send", follow_redirects=False))

    app.who["u"] = SAM                                                          # the domain's steward
    r = app.get("/products")
    assert "Waiting for your review" in r.text and 'nav-badge soft' in r.text
    r = app.get(url)
    assert re.search(r'<button type="submit">Publish</button>', r.text) and "Send back" in r.text and "Save the draft" not in r.text
    assert "Published Sales orders 1.0.0" in _flash(app.post(url + "/publish", data={"note": "First"}, follow_redirects=False))

    app.who["u"] = EVE                                                          # anyone: the catalog
    r = app.get("/products?q=orders")
    assert "Sales orders" in r.text and "columns only" in r.text and "not measured yet" in r.text
    r = app.get(url)
    assert "prod_lh.product_sales_orders.orders__v1_0" in r.text and "reviewed by Sam" in r.text and "Save the draft" not in r.text
    assert "Only a draft" in _flash(app.post(url + "/delete", follow_redirects=False))


def test_a_draft_is_not_for_everyone(app):
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Hidden", "t": "dbo.orders"}, follow_redirects=False)
    p = pr.get("Hidden")
    app.who["u"] = EVE
    assert app.get(f"/products/{p['id']}").status_code == 404 and "Hidden" not in app.get("/products").text
    assert "write" in _flash(app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Mine"}, follow_redirects=False))
    app.who["u"] = PRIYA
    assert "Deleted the draft Hidden" in _flash(app.post(f"/products/{p['id']}/delete", follow_redirects=False))


def test_ask_approve_and_end_a_subscription(app):
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Sales orders", "description": "d", "t": "dbo.orders", "terms": "Internal only."},
             follow_redirects=False)
    p = pr.get("Sales orders")
    url = f"/products/{p['id']}"
    datagov.set_person(datagov.domains()[0]["id"], {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    app.post(url + "/publish", follow_redirects=False)                       # (Priya: a domain owner now, her own draft)
    app.who["u"] = MARCO
    r = app.get(url)
    assert "Ask for access" in r.text and "Finance · fin_lh" in r.text and "Internal only." in r.text and 'id="subscribers"' not in r.text
    assert "Accept" in _flash(app.post(url + "/subscribe", data={"target": f"{F}|fin_lh"}, follow_redirects=False))
    assert "Asked Priya" in _flash(app.post(url + "/subscribe", data={"target": f"{F}|fin_lh", "accept": "on", "note": "Reporting"}, follow_redirects=False))
    assert "waiting for Priya" in app.get(url).text and "Requested" in app.get("/products").text
    app.who["u"] = PRIYA
    r = app.get("/products")
    assert "Access requests for your products" in r.text
    r = app.get(url)
    assert 'id="subscribers"' in r.text and "Reporting" in r.text and "made public once" in r.text
    sid = db.q("select id from product_subs")[0]["id"]
    assert "Approved" in _flash(app.post(f"{url}/subs/{sid}/approve", follow_redirects=False))
    app.who["u"] = MARCO
    assert "fin_lh.product_sales_orders.orders__v1_0" in app.get(url).text
    assert "Ended" in _flash(app.post(f"{url}/subs/{sid}/end", follow_redirects=False))
    app.who["u"] = EVE
    assert "may write" in _flash(app.post(url + "/subscribe", data={"target": f"{F}|fin_lh", "accept": "on"}, follow_redirects=False))
    assert "owner" in _flash(app.post(url + "/public", data={"on": "1"}, follow_redirects=False))


def test_warranty_on_the_page_hand_over_and_mails(app, monkeypatch):
    from app import productwarranty as pw
    datagov.set_person(datagov.domains()[0]["id"], {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Orders", "description": "d", "t": "dbo.orders", "terms": "t",
                                "w_fresh_mode": "age", "w_fresh_hours": "26"}, follow_redirects=False)
    p = pr.get("Orders")
    url = f"/products/{p['id']}"
    assert p["warranty"]["fresh_mode"] == "age" and p["warranty"]["fresh_hours"] == 26
    r = app.get(url)
    assert 'name="w_fresh_mode"' in r.text and "No quality checks on its tables yet" in r.text
    app.post(url + "/publish", follow_redirects=False)

    async def measure(q, now=None):
        db.x("insert or replace into product_status (product_id, state, problems, since, checked, owner_left, mailed) values (?, 'degraded', ?, 1, 2, 0, '')", q["id"], '[{"kind": "late", "text": "orders is late", "since": 1}]')
        return pw.status(q["id"])
    monkeypatch.setattr(pw, "measure", measure)
    assert "Degraded" in _flash(app.post(url + "/measure", follow_redirects=False))
    r = app.get(url)
    assert "orders is late" in r.text and "never older than 26 hours" in r.text and "Hand it to" in r.text
    assert "Orders" in app.get("/products").text and "Your products need you" in app.get("/products").text

    async def person(text):
        return {"sub": "s-new", "name": "Noor", "username": "noor", "email": ""}
    monkeypatch.setattr(datagov, "person", person)
    app.who["u"] = EVE
    assert "hand it" in _flash(app.post(url + "/owner", data={"person": "noor"}, follow_redirects=False))
    app.who["u"] = PRIYA
    assert "Noor owns Orders now" in _flash(app.post(url + "/owner", data={"person": "noor"}, follow_redirects=False))
    assert pr.get(p["id"])["owner_name"] == "Noor"


def test_versions_deprecated_scorecard_and_model_picker(app):
    from app import productlife, semantic
    import datetime as dt
    datagov.set_person(datagov.domains()[0]["id"], {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    semantic.init()
    db.x("insert into semantic_models (project_id, name, definition, types, updated_at) values (?, 'sales', ?, '{}', 0)", P,
         '{"tables": [{"name": "o", "table": "prod_lh.dbo.orders", "columns": {}}], "measures": [], "dimensions": [], "relationships": []}')
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Life", "description": "d", "t": "dbo.orders", "c:dbo.orders": "id", "terms": "t"},
             follow_redirects=False)
    p = pr.get("Life")
    url = f"/products/{p['id']}"
    assert '<option value="' in app.get(url).text and ">sales</option>" in app.get(url).text        # (the model picker)
    app.post(url + "/publish", follow_redirects=False)                                                # 1.0
    app.post(url, data={"name": "Life", "description": "d", "t": "dbo.orders", "terms": "t"}, follow_redirects=False)   # all columns: 1.1
    app.post(url + "/publish", follow_redirects=False)
    when = (productlife.today() + dt.timedelta(days=30)).isoformat()
    assert "is deprecated" in _flash(app.post(url + "/versions/1.0/deprecate", data={"retire_on": when, "notice": "Use 1.1"}, follow_redirects=False))
    r = app.get(url)
    assert "Deprecated" in r.text and f"retired on <b>{when}</b>" in r.text and "Move the date" in r.text and 'id="scorecard"' in r.text
    assert "Scorecard by domain" in app.get("/products").text
    app.who["u"] = EVE
    assert "Its owner" in _flash(app.post(url + "/versions/1.1/deprecate", data={"retire_on": when}, follow_redirects=False))


def test_what_changed_then_move_a_subscriber_with_its_items_and_undo(app, monkeypatch):
    from app import apps, items, reportdefs

    async def none(pid):
        return []

    async def no_reports(pid):
        return {}, []
    monkeypatch.setattr(nbstore, "list_files", none)
    monkeypatch.setattr(reportdefs, "export", no_reports)
    monkeypatch.setattr(apps, "list_for", lambda pid: [])
    datagov.set_person(datagov.domains()[0]["id"], {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Sales orders", "description": "d", "t": "dbo.orders", "terms": "Internal."},
             follow_redirects=False)
    p = pr.get("Sales orders")
    url = f"/products/{p['id']}"
    app.post(url + "/publish", follow_redirects=False)                                       # 1.0.0
    assert "must be certified first" in _flash(app.post(url + "/public", data={"on": "1"}, follow_redirects=False))
    assert "Uncertified" in app.get(url).text and "Uncertified" in app.get("/products").text
    assert "Certified Sales orders until" in _flash(app.post(url + "/certify", data={"state": "certified", "reason": "Checked",
                                                                                     "until": "2099-01-01"}, follow_redirects=False))
    assert "Uncertified" not in app.get(url).text
    app.post(url + "/public", data={"on": "1"}, follow_redirects=False)
    app.who["u"] = MARCO
    app.post(url + "/subscribe", data={"target": f"{F}|fin_lh", "accept": "on"}, follow_redirects=False)
    qid = items.save_query(F, None, "Big orders", "lakehouse:fin_lh", "SELECT amount FROM fin_lh.product_sales_orders.orders__v1_0", MARCO)
    sid = db.q("select id from product_subs")[0]["id"]

    app.who["u"] = PRIYA                                                                 # amount is total now
    datagov.remember_columns("prod_lh", "dbo", "orders", [("id", "bigint"), ("total", "double")])
    app.post(url, data={"name": "Sales orders", "description": "d", "t": "dbo.orders", "terms": "Internal."}, follow_redirects=False)
    r = app.get(url)
    assert 'id="what-changed"' in r.text and "<code>orders.amount</code>" in r.text and "not said yet" in r.text
    assert 'data-made-from="orders.amount"' in r.text and "/static/column-builder.js" in r.text               # (the builder: madefrom.py)
    asked = []

    async def sample(user, q, catalog=None, **k):
        asked.append(q)
        return ["x"], ([["1"], ["2"], ["3"]] if q.startswith("SELECT") and "__now" not in q else [["1", "10.0", "10.0", "1", "10.0"]])
    monkeypatch.setattr(svc, "run_sql", sample)
    look = lambda **b: app.post(url + "/changes/check", json={"column": "orders.amount", **b})               # noqa: E731
    o = look(how="open").json()
    assert o["version"] == "1.0.0" and {"name": "total", "type": "double", "new": True} in o["columns"] and o["number"] is True
    got = look(how="calc", formula="total * 2").json()
    assert got["sql"] == "CAST(total * 2 AS DOUBLE)" and "preview" in got
    assert "isn't a column" in look(how="sql", sql="nope + 1").json()["error"] and "not a query" in look(how="sql", sql="(SELECT max(total) FROM x)").json()["error"]
    assert "leaves out" in app.post(url + "/changes/check", json={"column": "orders.id", "how": "open"}).json()["error"]
    assert app.post(url + "/changes/check", data={"column": "x"}).status_code == 415 and not (pr.get(int(url.rsplit("/", 1)[1])).get("changes") or {})
    app.who["u"] = EVE
    assert look(how="open").status_code in (403, 404)
    app.who["u"] = PRIYA
    assert "Say how subscribers move" in _flash(app.post(url + "/publish", follow_redirects=False))
    assert "more than one has something typed in" in _flash(app.post(url + "/changes", data={"to:orders.amount": "total", "note:orders.amount": "x"},
                                                                     follow_redirects=False))
    # (typed in without ticking its choice, or with another one ticked and its field empty: what's typed is saved)
    assert "Saved what changed" in _flash(app.post(url + "/changes", data={"how:orders.amount": "gone", "to:orders.amount": "total"}, follow_redirects=False))
    assert "2.0.0" in _flash(app.post(url + "/publish", follow_redirects=False))
    assert "Moving from 1.x" in app.get(url).text

    app.who["u"] = MARCO
    r = app.get(url)
    assert f'action="/products/{p["id"]}/subs/{sid}/move"' in r.text
    r = app.get(f"{url}/subs/{sid}/move?version=2.0")
    assert r.status_code == 200 and "1 repointed" in r.text and "renamed to total" in r.text and "+SELECT total AS amount" in r.text
    plan_id = re.search(r'name="plan_id" value="(\w+)"', r.text).group(1)
    assert "Moved to 2.0 and repointed 1 item" in _flash(app.post(f"{url}/subs/{sid}/migrate", data={"version": "2.0", "plan_id": plan_id},
                                                                   follow_redirects=False))
    assert items.get_query(F, qid)["sql"] == "SELECT total AS amount FROM fin_lh.product_sales_orders.orders__v2_0"
    r = app.get(url)
    assert "Moved from 1.0" in r.text and ">Undo<" in r.text
    mid = re.search(r'name="reason" value="(\d+)"><small class="muted">Moved from', r.text).group(1)
    assert "Back on 1.0" in _flash(app.post(f"{url}/subs/{sid}/undo", data={"reason": mid}, follow_redirects=False))
    assert items.get_query(F, qid)["sql"].endswith("orders__v1_0")
    app.who["u"] = EVE
    assert "may write" in _flash(app.get(f"{url}/subs/{sid}/move?version=2.0", follow_redirects=False))


def test_columns_are_ticked_not_typed(app):
    # a column ticked without its table: the table comes with it, those columns only; the table alone: all of them
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Picked", "description": "d", "c:dbo.orders": ["amount", "id"],
                                "terms": "t"}, follow_redirects=False)
    assert pr.get("Picked")["tables"] == [{"schema": "dbo", "table": "orders", "columns": ["id", "amount"]}]
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Whole", "description": "d", "t": "dbo.orders", "terms": "t"},
             follow_redirects=False)
    assert pr.get("Whole")["tables"] == [{"schema": "dbo", "table": "orders", "columns": None}]
    assert "all 2 columns" in app.get(f"/products/{pr.get('Whole')['id']}").text


def test_a_product_without_a_domain_in_review_says_how_it_gets_one():
    """Not "the None domain's owners": the page says the workspace needs a domain first."""
    import time
    from app.main import tpl
    p = {"id": 1, "name": "Orders", "status": "review", "sent_at": time.time() - 60, "sent_by": "Ann"}
    html = tpl.get_template("_product_draft.html").render(p=p, o={"domain": None}, v=None, pw={})
    assert "None" not in html and "has no domain yet" in html and "Settings › Domain" in html
    html = tpl.get_template("_product_draft.html").render(p=p, o={"domain": "Sales"}, v=None, pw={})
    assert "the Sales domain's owners and stewards publish it" in html
