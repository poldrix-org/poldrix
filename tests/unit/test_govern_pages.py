"""Governance's pages: what waits for an answer, products beside the catalog's tables, who reads a table before it goes, a
request's meaning for who answers it, products owned from outside their workspace, asking to join a workspace, a new
workspace's domain and second admin, and settings' members."""
import asyncio
import json
import re
import time
from types import SimpleNamespace as U
from urllib.parse import unquote

import pytest

from app import (audit, bestpractice, datagov, dataroles, db, groups, items, products as pr, productsubs as ps, productwarranty as pw, services as svc,
                 waiting, wsrequests)
from app.auth import User
from app.services import ApiError, Forbidden
from test_productdefiner import DANA, MARCO as FIN, _product, env, rules  # noqa: F401 — (the fixture)
from test_products_pages import EVE, F, MARCO, P, PRIYA, SAM, _flash, app  # noqa: F401 — (the fixture)

run = asyncio.run


def words(html):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))


def _published(app, name="Sales orders"):
    datagov.set_person(datagov.domains()[0]["id"], {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": name, "description": "Orders.", "t": "dbo.orders", "terms": "Internal only."},
             follow_redirects=False)
    p = pr.get(name)
    app.post(f"/products/{p['id']}/publish", follow_redirects=False)
    return pr.get(p["id"])


@pytest.fixture
def members(monkeypatch):
    """{workspace: {member id: role}}, as Lakekeeper would say."""
    who = {P: {"oidc~s-sam": "admin"}, F: {"oidc~s-marco": "contributor"}}

    async def workspace_roles(pid):
        return who.get(pid, {})
    monkeypatch.setattr(dataroles, "workspace_roles", workspace_roles)

    async def role_of(user, pid):
        return who.get(pid, {}).get(user.lakekeeper_id, "")
    monkeypatch.setattr(dataroles, "role_of", role_of)
    wsrequests.init()
    for t in ("join_requests", "domain_proposals", "audit"):
        db.x(f"delete from {t}")

    async def require(user, pid, what, doing):
        if who.get(pid, {}).get(user.lakekeeper_id) != "admin":
            raise Forbidden(f"Only its admins {doing}.")
    monkeypatch.setattr(svc, "require", require)

    async def names(pid=None):
        return {P: "Sales", F: "Finance"}
    monkeypatch.setattr(datagov, "workspace_names", names)

    async def add(user, pid, member, role):
        who[pid][member] = role
    monkeypatch.setattr(svc, "add_member", add)

    async def mine(user):
        return [{"project-id": p, "project-name": n} for p, n in ((P, "Sales"), (F, "Finance")) if user.lakekeeper_id in who[p]]
    monkeypatch.setattr(svc, "my_workspaces", mine)

    async def no_tables(user, **_):
        return []
    monkeypatch.setattr(items, "catalog", no_tables)
    return who


# ── Governance, Your to-do: waiting for your answer ─────────────────────────────────────────────────────────────────
def test_only_what_somebody_can_answer_waits_for_them_oldest_first(app, members):
    p = _published(app)
    app.who["u"] = MARCO
    app.post(f"/products/{p['id']}/subscribe", data={"target": f"{F}|fin_lh", "accept": "on", "note": "Reporting"}, follow_redirects=False)
    db.x("delete from cert_requests")
    db.x("insert into cert_requests (project_id, ref, by_sub, by_name, at, note, status) values (?,?,?,?,?,?,'open')", P, "table:prod_lh.dbo.orders", "s-eve", "Eve", 5, "Ready")
    members[P]["oidc~s-priya"] = "contributor"
    names = {P: "Sales", F: "Finance"}
    got = run(waiting.for_person(PRIYA, names))
    assert [x["kind"] for x in got] == ["certification", "access"] and got[0]["title"] == "Certify dbo.orders" and got[0]["who"] == "Eve"
    assert got[1]["url"] == f"/products/{p['id']}#subscribers" and got[1]["note"] == "Reporting"
    assert [x["kind"] for x in run(waiting.for_person(SAM, names))] == ["certification"]           # (a steward certifies, doesn't let anybody in)
    assert run(waiting.for_person(EVE, names)) == [] and run(waiting.for_person(MARCO, names)) == []
    app.who["u"] = PRIYA
    page = app.get("/governance").text
    assert "Waiting for your answer" in page and "Certify dbo.orders" in page and 'id="look-after"' not in page      # (not in the list below too)


def test_an_owner_who_left_the_workspace_isnt_asked(app, members):
    p = _published(app)
    app.who["u"] = MARCO
    app.post(f"/products/{p['id']}/subscribe", data={"target": f"{F}|fin_lh", "accept": "on"}, follow_redirects=False)
    db.x("delete from domain_people where sub=?", PRIYA.sub)
    db.x("delete from cert_requests")
    assert run(waiting.for_person(PRIYA, {P: "Sales", F: "Finance"})) == []


def test_group_changes_wait_for_others_than_who_proposed_them(app, members, monkeypatch):
    did = datagov.domains()[0]["id"]
    monkeypatch.setattr(groups, "find", lambda ref: {"id": "g1", "name": "Care", "domain_id": did})
    ask = {"group_id": "g1", "action": "add", "sub": "s-x", "name": "Noor", "email": "", "by_sub": SAM.sub, "by_name": "Sam", "note": "", "at": 3}
    monkeypatch.setattr(groups, "requests", lambda *a: [ask])
    datagov.set_person(did, {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    assert [x["title"] for x in waiting._groups(PRIYA)] == ["Add Noor to Care"]
    assert waiting._groups(SAM) == [] and waiting._groups(EVE) == []
    ask["sub"] = PRIYA.sub                                                    # (nobody approves their own addition)
    assert waiting._groups(PRIYA) == []


# ── the catalog: products the person doesn't have yet ───────────────────────────────────────────────────────────────
def test_a_catalog_search_finds_products_nobody_subscribed_to_here(app, members):
    p = _published(app)
    app.who["u"] = MARCO
    page = app.get("/catalog?q=orders").text
    assert f"/products/{p['id']}#subscribe" in page and "Ask for access" in page
    assert f"/products/{p['id']}" not in app.get("/catalog").text                             # (only when searching)
    app.post(f"/products/{p['id']}/subscribe", data={"target": f"{F}|fin_lh", "accept": "on"}, follow_redirects=False)
    assert "Asked for, no answer yet" in app.get("/catalog?q=orders").text
    db.x("update product_subs set status='active'")
    assert "Ask for access" not in app.get("/catalog?q=orders").text
    members[P]["oidc~s-priya"] = "contributor"
    app.who["u"] = PRIYA                                                       # (their own workspace's)
    assert "Ask for access" not in app.get("/catalog?q=orders").text


def test_a_draft_isnt_found_in_the_catalog(app, members):
    app.post("/products", data={"ws": P, "lakehouse": "prod_lh", "name": "Hidden orders", "t": "dbo.orders"}, follow_redirects=False)
    app.who["u"] = MARCO
    assert "Hidden orders" not in app.get("/catalog?q=orders").text


# ── a request to use a product: what a yes means ────────────────────────────────────────────────────────────────────
def _ask(monkeypatch, there, fin):
    p = pr.get("Sales orders")
    s = run(ps.request(FIN, p, "p-fin", "fin_lh", accept=True))
    roles = {"p-sales": there, "p-fin": fin}

    async def of(*a):
        return roles[a[-1]]
    monkeypatch.setattr(dataroles, "workspace_roles", of)
    monkeypatch.setattr(svc, "roles", of)
    db.x("delete from identities where project_id='p-fin'")
    db.x("insert into identities (project_id, sa_user_id) values ('p-fin', 'ws-fin')")

    async def visible(user):
        return [{"id": "care", "name": "Customer care"}]
    monkeypatch.setattr(groups, "visible", visible)
    return p, ps.get(s["id"])


FOLK = {"oidc~s-marco": "contributor", "oidc~s-mia": "viewer", "oidc~s-rita": "reader"}


def test_a_request_says_what_its_people_would_see(env, monkeypatch):  # noqa: F811
    rules("orders", rows=[{"people": ["group:north"], "filter": "region = 'north'"}], columns=[{"column": "email", "mask": "redact", "except": ["group:care"]}])
    _product()
    p, s = _ask(monkeypatch, {}, FOLK)
    a = run(ps.asks_for(DANA, p, s, {"p-fin": "Finance"}))
    assert (a["role"], a["people"], a["pipelines"], a["holds"], a["terms"]) == ("contributor", 2, True, "1 table, 4 columns.", "Internal reporting only.")   # (a reader isn't let in)
    assert "email stays masked for all 2 of them: nobody there is in Customer care." in a["sees"] and "orders: no rows for all 2 of them." in a["sees"]
    assert "marco" not in json.dumps(a).lower() and "mia" not in json.dumps(a).lower()       # (counts: the members are their workspace's business)

    monkeypatch.setattr(groups, "membership", lambda: {"oidc~s-mia": {"group:care", "group:north"}})
    a = run(ps.asks_for(DANA, p, s, {"p-fin": "Finance"}))
    assert "email stays masked for 1 of the 2." in a["sees"] and "orders: no rows for 1 of the 2." in a["sees"] and "orders: only some rows for 1 of the 2." in a["sees"]


def test_a_group_the_owner_cant_see_isnt_named(env, monkeypatch):  # noqa: F811
    rules("orders", columns=[{"column": "email", "mask": "redact", "except": ["group:secret"]}])
    _product()
    p, s = _ask(monkeypatch, {}, FOLK)
    assert run(ps.asks_for(DANA, p, s, {}))["sees"][0] == "email stays masked for all 2 of them."


def test_a_request_without_rules_and_one_that_cant_be_worked_out(env, monkeypatch):  # noqa: F811
    _product()
    p, s = _ask(monkeypatch, {}, FOLK)
    assert run(ps.asks_for(DANA, p, s, {}))["sees"] == ["No row rules or masks: they see everything in it."]
    db.x("update product_definer set state='invoker'")
    assert "can't be worked out" in run(ps.asks_for(DANA, p, s, {}))["sees"][0]

    async def down(*a):
        raise ApiError("away")
    monkeypatch.setattr(dataroles, "workspace_roles", down)
    a = run(ps.asks_for(DANA, p, s, {}))
    assert a["people"] is None and "can't be read" in a["sees"][0]


def test_the_request_on_the_products_page(app, members):
    p = _published(app)
    app.who["u"] = MARCO
    app.post(f"/products/{p['id']}/subscribe", data={"target": f"{F}|fin_lh", "accept": "on"}, follow_redirects=False)
    app.who["u"] = PRIYA
    text = words(app.get(f"/products/{p['id']}").text)
    assert "Marco, contributor in Finance" in text and "1 table, 2 columns." in text and "Internal only. accepted for the workspace" in text


# ── products owned from outside their workspace ─────────────────────────────────────────────────────────────────────
def _stray(p):
    db.x("insert or replace into product_status (product_id, state, problems, since, checked, owner_left, mailed) values (?, 'kept', '[]', 1, 2, 1, '')", p["id"])


def test_ask_to_join_the_workspace_of_ones_products(app, members):
    p = _published(app)
    assert "but aren't in" not in app.get("/products").text
    _stray(p)
    page = app.get("/products").text
    assert "you own 1 product but aren't in its workspace" in words(page) and "Ask to join" in page and "Hand over…" in page
    assert 'id="products-todo"' in page and 'id="prod-later"' in page
    assert "Asked the admins of Sales" in _flash(app.post("/products/join", follow_redirects=False))
    assert members[P] == {"oidc~s-sam": "admin"}                               # (asked: nobody joined)
    assert "asked already" in _flash(app.post("/products/join", follow_redirects=False)) and len(wsrequests.open_joins(P)) == 1
    page = words(app.get("/products").text)
    assert "You asked to join Sales" in page and "Ask to join" not in page
    assert run(wsrequests.waiting_for(SAM)) == [{"what": "join", "url": f"/w/{P}/settings#tab-members"}] and run(wsrequests.waiting_for(EVE)) == []

    rid = wsrequests.open_joins(P)[0]["id"]
    with pytest.raises(Forbidden):
        run(wsrequests.answer_join(PRIYA, P, rid, "admin"))
    with pytest.raises(ApiError, match="Say why"):
        run(wsrequests.answer_join(SAM, P, rid, ""))
    assert run(wsrequests.answer_join(SAM, P, rid, "contributor"))["status"] == "approved"
    assert members[P]["oidc~s-priya"] == "contributor" and "but aren't in" not in app.get("/products").text
    with pytest.raises(ApiError, match="answered already"):
        run(wsrequests.answer_join(SAM, P, rid, "viewer"))
    assert {"Asked to join the workspace", "Let someone join the workspace"} <= {r["action"] for r in db.q("select action from audit where project_id=?", P)}


def test_who_asks_to_join_is_shown_with_their_address_and_a_cut_off_answer_opens_again(app, members, monkeypatch):
    who = U(sub="s-new", lakekeeper_id="oidc~s-new", username="new", name="New", claims={"email": "new@example.com"})
    assert run(wsrequests.ask_to_join(who, P, "reports"))
    j = wsrequests.open_joins(P)[-1]
    assert j["email"] == "new@example.com"
    db.x("update join_requests set status='answering' where id=?", j["id"])          # (Studio stopped in the middle of the answer)
    wsrequests.init()
    assert j["id"] in [x["id"] for x in wsrequests.open_joins(P)]
    db.x("delete from join_requests where id=?", j["id"])


def test_nobody_gives_a_role_above_their_own_or_answers_themselves(app, members, monkeypatch):
    run(wsrequests.ask_to_join(PRIYA, P, "I own a product"))
    rid = wsrequests.open_joins(P)[0]["id"]

    async def fails(*a):
        raise ApiError("Lakekeeper is away")
    monkeypatch.setattr(svc, "add_member", fails)
    with pytest.raises(ApiError, match="away"):
        run(wsrequests.answer_join(SAM, P, rid, "viewer"))
    assert wsrequests.open_joins(P)                                             # (still to answer)
    members[P]["oidc~s-priya"] = "admin"
    with pytest.raises(ApiError, match="own request"):
        run(wsrequests.answer_join(PRIYA, P, rid, "viewer"))
    assert run(wsrequests.answer_join(SAM, P, rid, "", "Ask Sam's team instead"))["status"] == "declined" and not wsrequests.open_joins(P)


def test_hand_several_products_over_each_with_its_checks(app, members, monkeypatch):
    a, b = _published(app), _published(app, "Order lines")
    _stray(a); _stray(b)

    async def person(text):
        if text != "noor":
            raise ApiError("Nobody uses that.")
        return {"sub": "s-new", "name": "Noor", "username": "noor", "email": ""}
    monkeypatch.setattr(datagov, "person", person)
    page = app.get("/products").text
    assert "you own 2 products but aren't in their workspace" in words(page) and "data-confirm" in page and page.count('name="product" value="') == 2
    both = {"product": [a["id"], b["id"]]}
    assert "Nobody uses" in _flash(app.post("/products/hand-over", data={**both, "person": "x"}, follow_redirects=False))
    app.who["u"] = MARCO                                                        # (not theirs to give)
    assert "Not handed over" in _flash(app.post("/products/hand-over", data={**both, "person": "noor"}, follow_redirects=False))
    assert {pr.get(x["id"])["owner_name"] for x in (a, b)} == {"Priya"}
    app.who["u"] = PRIYA
    assert "Noor owns Sales orders, Order lines now" in _flash(app.post("/products/hand-over", data={**both, "person": "noor"}, follow_redirects=False))
    assert db.q("select count(*) n from audit where action='Handed a data product to someone'")[0]["n"] == 2
    assert "but aren't in" not in app.get("/products").text


def test_an_owner_who_isnt_the_domains_can_only_ask_to_join(app, members):
    p = _published(app)
    _stray(p)
    db.x("delete from domain_people where sub=?", PRIYA.sub)
    page = words(app.get("/products").text)
    assert "Ask to join" in page and "Hand over…" not in page and "Only the domain's owners can hand it" in page


def test_the_list_puts_ones_own_first_and_says_only_the_stricter_label(app, members):
    a, b = _published(app, "A list"), _published(app, "B list")
    for p in (a, b):
        db.x("update product_versions set tags=? where product_id=?", '["internal", "no-export"]' if p is a else '["internal"]', p["id"])
    db.x("update products set owner_sub='s-marco', owner_name='Marco' where id=?", a["id"])
    page = app.get("/products").text
    rows = page.split('id="products"')[1].split("</table>")[0]
    assert rows.index("B list") < rows.index("A list")                          # (Priya's own)
    assert "Internal use only" not in rows and "No export" in rows and "inside the company unless" in page
    db.x("update product_versions set tags='[]' where product_id=?", b["id"])
    page = app.get("/products").text
    assert "Internal use only" in page and "inside the company unless" not in page


def test_a_product_shows_whats_in_it_and_who_certified_it(app, members):
    p = _published(app)
    url = f"/products/{p['id']}"
    page = app.get(url).text
    about = words(page.split('id="tab-about"')[1].split('id="tab-tables"')[0])
    assert "orders 2 columns id, amount" in about and about.index("What's in it") < about.index("Warranty") and "Measures" not in about
    assert re.search(r'<section[^>]* id="certification"[^>]* hidden>', page) and "Certify…" in page and "No quality checks on its 1 table" in words(page)
    app.post(url + "/certify", data={"state": "certified", "reason": "Reconciled", "until": "2999-01-31"}, follow_redirects=False)
    page = words(app.get(url).text)
    assert "certified by Priya · until 2999-01-31" in page and "Change certification" in page
    app.who["u"] = MARCO                                                        # (a reader: who and until when, no form)
    page = app.get(url).text
    assert "until 2999-01-31" in page and 'id="certification"' not in page


# ── a new workspace's domain and second admin ───────────────────────────────────────────────────────────────────────
NEW = "0a000000-0000-0000-0000-00000000000a"


@pytest.fixture
def new_ws(app, members, monkeypatch):
    from app import people, pipelines as pl, realtime as rt
    from app.web import governance as web_gov
    members[NEW] = {"oidc~s-marco": "admin"}

    async def create(user, name):
        return NEW

    async def nothing(*a, **k):
        return None

    async def find(user, email):
        return {"id": "oidc~s-eve", "name": "Eve", "email": email} if email == "eve@x.test" else None

    async def names(*a):
        return {P: "Sales", F: "Finance", NEW: "Forecasts"}
    monkeypatch.setattr(svc, "create_workspace", create)
    monkeypatch.setattr(pl, "enable", nothing)
    monkeypatch.setattr(rt, "enable", nothing)
    monkeypatch.setattr(pl, "identity", lambda pid: None)
    monkeypatch.setattr(svc, "find_person", find)

    async def kc(method, path, **kw):
        raise ApiError("nobody is invited from this form")
    monkeypatch.setattr(people, "_kc", kc)

    async def nobody():
        return []
    monkeypatch.setattr(people, "people", nobody)
    monkeypatch.setattr(datagov, "workspace_names", names)
    monkeypatch.setattr(web_gov, "_all_workspaces", names)
    app.who["u"] = MARCO
    db.x("delete from workspace_domains where project_id=?", NEW)
    return datagov.domains()[0]["id"]


def _make(app, **data):
    r = app.post("/workspaces", data={"name": "Forecasts", **data}, follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"] == f"/w/{NEW}"
    return _flash(r)


def test_a_new_workspace_as_before(app, new_ws):
    assert "Made" not in _make(app) and not db.q("select 1 from domain_proposals")


def test_its_domain_waits_for_the_domains_owners(app, new_ws, members):
    did = new_ws
    datagov.set_person(did, {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    said = _make(app, domain_id=str(did), second_admin="eve@x.test")
    assert "Sales's owners were asked to confirm" in said and "Eve is an admin too" in said
    assert members[NEW]["oidc~s-eve"] == "admin" and datagov.domain_of(NEW) is None and wsrequests.proposal(NEW)["domain"] == "Sales"
    assert run(wsrequests.waiting_for(PRIYA)) == [{"what": "domain", "url": f"/governance/domains/{did}#workspaces"}] and run(wsrequests.waiting_for(SAM)) == []
    app.who["u"] = SAM                                                          # (a steward doesn't decide)
    assert "Only the domain's owners" in _flash(app.post(f"/governance/domains/{did}/workspaces/{NEW}", data={"on": "1"}, follow_redirects=False))
    app.who["u"] = PRIYA
    page = app.get(f"/governance/domains/{did}").text
    assert "Forecasts" in page and "says it holds Sales" in words(page) and ">Confirm<" in page
    assert "is now in Sales" in _flash(app.post(f"/governance/domains/{did}/workspaces/{NEW}", data={"on": "1"}, follow_redirects=False))
    assert datagov.domain_of(NEW)["id"] == did and wsrequests.proposal(NEW) is None


def test_a_domain_declined_and_one_whose_proposer_left(app, new_ws, members):
    did = new_ws
    datagov.set_person(did, {"sub": PRIYA.sub, "name": "Priya"}, "owner", True, "admin")
    _make(app, domain_id=str(did))
    app.who["u"] = PRIYA
    members[NEW] = {"oidc~s-eve": "admin"}                                      # (who proposed it isn't its admin any more: nobody there agrees)
    assert "Only its admins" in _flash(app.post(f"/governance/domains/{did}/workspaces/{NEW}", data={"on": "1"}, follow_redirects=False))
    assert "Declined" in _flash(app.post(f"/governance/domains/{did}/workspaces/{NEW}", data={"on": "0"}, follow_redirects=False))
    assert wsrequests.proposal(NEW) is None and datagov.domain_of(NEW) is None


def test_what_fails_after_it_was_made_is_said_and_it_stays(app, new_ws, members):
    said = _make(app, second_admin="nobody@x.test")
    assert "Forecasts is made, but there's no second admin yet" in said and "isn't on the platform" in said
    assert members[NEW] == {"oidc~s-marco": "admin"}
    r = app.post("/workspaces", data={"name": "X", "domain_id": "999"}, follow_redirects=False)
    assert "No such domain" in r.text or "No such domain" in _flash(r)           # (before anything is made)


# ── settings: people, and the accounts the platform needs ───────────────────────────────────────────────────────────
def test_a_member_that_isnt_a_person_says_what_it_is():
    from app import config
    k = lambda uid, name, prog=False: svc.service_kind(uid, name, prog, {"oidc~ws"})                 # noqa: E731
    assert [k(f"oidc~{config.OPS_SUB}", "x"), k("oidc~ws", "x"), k("oidc~a", "Governance metadata scanner", True), k("oidc~b", "Loader", True)] == [
        "operator", "identity", "scanner", "program"]
    assert k("oidc~p", "Governance metadata scanner fan") == ""                  # (a person's name doesn't make them a program)


def test_settings_open_on_the_people_with_service_accounts_apart(app, members, monkeypatch):
    from app.web import settings
    people = [{"id": "oidc~s-priya", "name": "Priya", "email": "", "role": "admin"}, {"id": "oidc~b", "name": "Loader", "email": "", "role": "contributor", "service": "program"},
              {"id": "oidc~ws", "name": "Sales pipelines", "email": "", "role": "contributor", "service": "identity"}]

    async def ws(user, pid):
        return {"project-id": pid, "project-name": "Sales"}

    async def listed(user, pid):
        return people

    async def lk(user, method, path, *a, **k):
        return {"allowed-actions": ["read_grants"], "users": [], "assignments": [], "warehouses": []}
    monkeypatch.setattr(settings, "_workspace", ws)
    monkeypatch.setattr(svc, "members", listed)
    monkeypatch.setattr(svc, "lk", lk)
    page = app.get(f"/w/{P}/settings").text
    panel = lambda k: re.search(rf'<section[^>]*data-stab-panel="{k}"[^>]*>', page).group(0)          # noqa: E731
    assert "hidden" not in panel("members") and "hidden" in panel("general")
    people_, services = page.split('id="service-accounts"')
    assert "Loader" in people_ and "Sales pipelines" not in people_.split('data-stab-panel="members"')[-1]
    assert "Sales pipelines" in services.split("</table>")[0] and "Remove" not in services.split("</table>")[0]     # (removing it would stop every pipeline)


# ── the worst first ─────────────────────────────────────────────────────────────────────────────────────────────────
def test_unmasked_private_data_sorts_by_what_it_holds():
    from app import privatedata
    row = lambda t, kinds: {"table": t, "kinds": ["private"], "private": kinds, "issues": []}          # noqa: E731
    assert [x["table"] for x in datagov.by_severity([row("a", ["email"]), row("b", ["name", "iban"]), row("c", ["postcode"])])] == ["b", "a", "c"]
    assert privatedata.in_words(["email", "iban"]).endswith(privatedata.KINDS["email"])


def test_a_domains_lowest_table_is_named_only_below_100(app, members, monkeypatch):
    from app import qualityscores
    real = qualityscores.domain
    low = {"project_id": P, "catalog": "prod_lh", "schema": "dbo", "table": "orders", "name": "prod_lh.dbo.orders", "score": 40.0}
    got = {"score": 70.0, "tables": 2, "tables_passing": 1, "worst": [low]}
    monkeypatch.setattr(qualityscores, "domain", lambda did: {**real(did), **got})
    app.who["u"] = SAM
    assert "Lowest: prod_lh.dbo.orders" in words(app.get("/governance/quality").text.replace("<wbr>", ""))
    got.update(tables_passing=2, worst=[{**low, "score": 100.0}])
    assert "Lowest:" not in app.get("/governance/quality").text


# ── best practices: what a finding is about ─────────────────────────────────────────────────────────────────────────
def test_a_finding_keeps_its_text_and_says_what_its_about():
    c = bestpractice._check("k", "Label", 0, 1, ["lh.dbo.t has no contract"], [bestpractice._table_item("w1", "lh.dbo.t", "gov-contract")], "No contract")
    assert c["findings"] == ["lh.dbo.t has no contract"]
    assert (c["items"][0]["kind"], c["items"][0]["id"], c["items"][0]["url"]) == ("table", "lh.dbo.t", "/governance/t/w1/lh/dbo/t#gov-contract")


def test_certification_request_grammar_matches_singular_and_plural():
    from app.web.governance import _asked_todo_msg
    assert _asked_todo_msg({"stewards": [{"name": "Marcus Bell"}], "owners": []}) == "Asked: Marcus Bell sees it in their to-do."
    assert _asked_todo_msg({"stewards": [{"name": "Marcus Bell"}, {"name": "Elena Varga"}], "owners": []}) == "Asked: Marcus Bell, Elena Varga see it in their to-do."
    assert _asked_todo_msg(None) == "Asked: the workspace admins see it in their to-do."
