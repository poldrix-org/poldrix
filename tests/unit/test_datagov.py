"""Governance kept in Studio (datagov.py): domains, people, descriptions, the glossary, certification's end, health and to-do."""
import asyncio
import datetime as dt
from types import SimpleNamespace as User

import pytest

from app import datagov as g, db, folders, lakefiles, marks, privatedata, quality, tablesecurity
from app.services import ApiError

run = asyncio.run
REAL_REFRESH = g.refresh                                    # (the fixture replaces it; one test runs the real one)
ANN = {"sub": "a", "username": "ann", "name": "Ann", "email": "ann@x.test"}
BOB = {"sub": "b", "username": "bob", "name": "Bob", "email": "bob@x.test"}
CAT = {"sub": "c", "username": "cat", "name": "Cat", "email": ""}


@pytest.fixture
def w(monkeypatch):
    db.init(); folders.init(); marks.init(); g.init()
    for t in ("domains", "domain_people", "workspace_domains", "asset_info", "column_info", "table_columns", "glossary", "item_marks", "table_maintenance"):
        try:
            db.x(f"delete from {t}")
        except Exception:
            pass
    db.x("delete from lakehouses where catalog in ('lh', 'lh2')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id, warehouse_name) values ('lh', 'w1', 'wh1', 'lh'), ('lh2', 'w2', 'wh2', 'lh2')")
    monkeypatch.setitem(g._dir, "at", 1e18)                      # (the directory: these three, kept "for good")
    monkeypatch.setitem(g._dir, "v", [ANN, BOB, CAT])
    g._roles_cache.clear()
    roles = {"w1": {"a": "admin", "b": "contributor"}, "w2": {"a": "admin"}}

    async def _roles(pid):
        return roles.get(pid, {})
    monkeypatch.setattr(g, "_roles", _roles)

    async def refresh(pid, force=False):
        pass
    monkeypatch.setattr(g, "refresh", refresh)
    from app import services as svc

    async def find_person(user, email):
        return next(({"id": f"oidc~{p['sub']}", "name": p["name"], "email": p["email"]} for p in (ANN, BOB) if p["email"] == email.lower()), None)
    monkeypatch.setattr(svc, "find_person", find_person)
    monkeypatch.setattr(privatedata, "tables_with", lambda pid: {"lh.dbo.people": ["email"]} if pid == "w1" else {})
    monkeypatch.setattr(quality, "list_for", lambda pid, catalog="": [{"name": "lh.dbo.orders", "state": "failing"}] if pid == "w1" else [])
    monkeypatch.setattr(tablesecurity, "list_for", lambda pid: [])
    monkeypatch.setattr(marks.lakefiles, "project_of", lambda c: {"lh": "w1", "lh2": "w2"}.get(c))
    yield roles
    db.x("delete from lakehouses where catalog in ('lh', 'lh2')")


def test_people_are_found_by_exact_mail_or_username(w):
    assert run(g.person("ANN@x.test"))["sub"] == "a" and run(g.person("bob"))["sub"] == "b" and run(g.person("cat"))["sub"] == "c"
    for bad in ("", "nobody", "Cat Smith", "eve@x.test"):                 # (exact only: never a list, never a name)
        with pytest.raises(ApiError):
            run(g.person(bad))


def test_domains_owners_stewards_and_workspaces(w):
    d = g.save_domain(None, "  Sales  ", "Orders and customers", "ann")
    with pytest.raises(ApiError, match="already"):
        g.save_domain(None, "sales", "", "ann")
    with pytest.raises(ApiError):
        g.save_domain(None, " ", "", "ann")
    g.set_person(d, ANN, "owner", True, "root")
    g.set_person(d, BOB, "steward", True, "ann")
    with pytest.raises(ApiError, match="at least one owner"):
        g.set_person(d, ANN, "owner", False, "root")
    assert g.roles_of("b") == {d: {"steward"}} and g.domain(d)["name"] == "Sales"
    g.set_workspace_domain("w1", d, "ann")
    assert g.domain_of("w1")["id"] == d and g.workspaces_of(d) == ["w1"] and g.domain(d)["workspaces"] == 1
    with pytest.raises(ApiError, match="holds"):
        g.delete_domain(d)
    g.set_workspace_domain("w1", None, "ann")
    t = g.save_term(None, "Net revenue", "After returns", "net sales, netto omzet", d, "draft", "bob")
    with pytest.raises(ApiError, match="glossary"):
        g.delete_domain(d)
    g.delete_term(t)
    assert g.delete_domain(d) == "Sales" and g.domains() == [] and g.roles_of("a") == {}


def test_what_each_role_may_do(w):
    base = {"member": False, "write": False, "admin": False, "domain": None, "domain_roles": set(), "platform_admin": False}
    viewer = {**base, "member": True}
    assert g.may_see(viewer) and not g.may_describe(viewer, g.EMPTY, "x") and not g.may_assign(viewer)
    assert g.may_describe(viewer, {**g.EMPTY, "steward_sub": "x"}, "x")            # a table's steward describes it, without writing data
    steward = {**base, "domain_roles": {"steward"}}
    assert g.may_see(steward) and g.may_describe(steward, g.EMPTY, "x") and g.may_assign(steward)
    assert not g.may_see(base) and g.may_see({**base, "platform_admin": True})
    assert g.may_see(base, {**g.EMPTY, "owner_sub": "x"}, "x") and not g.may_see(base, {**g.EMPTY, "owner_sub": "x"}, "y")
    assert g.may_endorse({**base, "write": True}) and not g.may_endorse(viewer) and g.may_endorse(steward)
    assert g.may_assign({**base, "member": True, "admin": True})


def test_descriptions_columns_and_people_of_a_table(w):
    ref = g.table_ref("lh", "dbo", "orders")
    g.save_info("w1", ref, "ann", description="  One row per order line ", contact="#sales", owner=ANN)
    i = g.info("w1", ref)
    assert (i["description"], i["contact"], i["owner_name"], i["steward_sub"]) == ("One row per order line", "#sales", "Ann", None)
    g.save_info("w1", ref, "ann", steward=BOB)
    assert g.info("w1", ref)["owner_sub"] == "a" and g.info("w1", ref)["steward_name"] == "Bob"     # what isn't given stays
    t = g.save_term(None, "Order line", "", "", None, "approved", "ann")
    g.save_column("w1", ref, "amount", "Euro, without VAT", "", "ann")
    g.save_column("w1", ref, "line", "", str(t), "ann")
    with pytest.raises(ApiError, match="glossary"):
        g.save_column("w1", ref, "x", "", "999999", "ann")
    other = g.save_term(None, "Elsewhere", "", "", g.save_domain(None, "Other", "", "root"), "draft", "ann")
    with pytest.raises(ApiError, match="glossary"):                     # (a draft term of another domain)
        g.save_column("w1", ref, "x", "", str(other), "ann")
    c = g.columns_info("w1", ref)
    assert c["amount"]["description"] == "Euro, without VAT" and c["line"]["term"]["name"] == "Order line"
    assert g.term_uses(t) == [{"pid": "w1", "catalog": "lh", "schema": "dbo", "table": "orders", "col": "line"}]
    g.save_column("w1", ref, "amount", "", "", "ann")
    assert "amount" not in g.columns_info("w1", ref)
    g.renamed("w1", ref, g.table_ref("lh", "dbo", "orders2"))
    assert g.info("w1", ref)["description"] == "" and g.info("w1", "table:lh.dbo.orders2")["owner_name"] == "Ann"
    g.delete_term(t)                                       # its columns keep their descriptions; links go
    assert g.columns_info("w1", "table:lh.dbo.orders2") == {}
    g.save_info("w1", "table:lh.dbo.orders2", "ann", description="", contact="", owner=None, steward=None)
    assert db.q("select count(*) n from asset_info where project_id='w1'")[0]["n"] == 0                 # nothing left: no row
    g.save_info("w1", ref, "ann", description="x")
    g.forget("w1", "lakehouse:lh")
    assert g.info("w1", ref)["description"] == ""


def test_the_glossary(w):
    d = g.save_domain(None, "Finance", "", "root")
    a = g.save_term(None, "Revenue", "Money in", "turnover, omzet", d, "approved", "ann")
    b = g.save_term(None, "Revenue", "Shared meaning", "", None, "draft", "ann")             # (one per domain, and one shared)
    with pytest.raises(ApiError, match="already"):
        g.save_term(None, "revenue", "", "", d, "draft", "ann")
    with pytest.raises(ApiError):
        g.save_term(None, "X", "", "", None, "final", "ann")
    assert {t["id"] for t in g.terms(d)} == {a, b} and [t["id"] for t in g.terms(None, "omzet")] == [a]
    assert g.term(a)["synonyms"] == ["turnover", "omzet"]
    g.set_person(d, BOB, "steward", True, "root")
    bob, ann = User(sub="b", kind="creator"), User(sub="a", kind="creator")
    assert g.may_edit_term(bob, d) and not g.may_edit_term(bob, None) and not g.may_edit_term(ann, d)
    g.set_person(d, ANN, "owner", True, "root")
    assert g.may_edit_term(ann, None) and g.may_edit_term(User(sub="z", kind="admin"), d)


def test_certification_has_a_reason_and_an_end(w):
    ref = "table:lh.dbo.orders"
    with pytest.raises(ApiError, match="date"):
        marks.save("w1", ref, "certified", "", "ann", True, reason="ok", until="next week")
    with pytest.raises(ApiError, match="passed"):
        marks.save("w1", ref, "certified", "", "ann", True, until="2001-01-01")
    m = marks.save("w1", ref, "certified", "gold", "ann", True, reason="Reconciled", until="2999-06-30")
    assert (m["reason"], m["until"], m["expired"]) == ("Reconciled", "2999-06-30", False)
    with pytest.raises(ApiError, match="admins certify"):
        marks.save("w1", ref, "certified", "gold", "bob", False, reason="Other")                    # changing why is certifying
    assert marks.save("w1", ref, "certified", "gold", "bob", False)["reason"] == "Reconciled"         # (None keeps it)
    db.x("update item_marks set until='2001-01-01' where ref=?", ref)
    assert marks.get("w1", ref)["expired"]
    m = marks.save("w1", ref, "promoted", "gold", "ann", True)
    assert (m["reason"], m["until"]) == ("", "")                                                     # only certification has them


def test_health_and_todo(w):
    d = g.save_domain(None, "Sales", "", "root")
    g.set_person(d, CAT, "steward", True, "root")
    g.set_workspace_domain("w1", d, "root")
    assert g.may_view_domain(User(sub="c", kind="creator"), g.domain(d)) and not g.may_view_domain(User(sub="a", kind="creator"), g.domain(d))
    db.x("insert into table_maintenance (catalog, schema_name, table_name) values ('lh', 'dbo', 'orders'), ('lh', 'dbo', 'people'), ('lh', 'dbo', 'fine')")
    g.remember_columns("lh", "dbo", "fine", [("id", "bigint"), ("name", "varchar")])
    g.save_info("w1", "table:lh.dbo.fine", "ann", description="All good", owner=ANN)
    g.save_info("w1", "table:lh.dbo.orders", "ann", description="Orders", owner={"sub": "gone", "name": "Gus"}, steward={"sub": "far", "name": "Fay"}, owner_member=True)
    g.save_column("w1", "table:lh.dbo.fine", "id", "Key", "", "ann")
    marks.save("w1", "table:lh.dbo.fine", "certified", "", "ann", True, until=(dt.date.today() + dt.timedelta(days=10)).isoformat())
    h = run(g.health("w1"))
    assert (h["tables"], h["described"], h["owned"], h["certified"], h["expired"]) == (3, 2, 2, 1, 0)
    issues = {p["table"]: p["issues"] for p in h["problems"]}
    assert issues["orders"] == ["owner Gus left", "quality checks fail"]                       # (a table's steward may be from anywhere)
    assert issues["people"] == ["no description", "no owner", "private data not masked"]
    assert issues["fine"][0] == "1 of 2 columns without a description" and issues["fine"][1].startswith("certification runs out")
    assert g.score(h) == 67
    g.save_info("w1", "table:lh.dbo.orders", "ann", owner={"sub": "elsewhere", "name": "Eli"}, owner_member=False)
    assert not any("left" in i for p in run(g.health("w1"))["problems"] for i in p["issues"])     # (never a member: can't have left)
    g.save_info("w1", "table:lh.dbo.orders", "ann", owner={"sub": "gone", "name": "Gus"}, owner_member=True)
    h = run(g.health("w1", today=dt.date.today() + dt.timedelta(days=11)))
    assert h["expired"] == 1 and any("ran out" in i for i in {p["table"]: p["issues"] for p in h["problems"]}["fine"])
    w["w1"].clear()                                       # (who's a member can't be told: nobody counts as left)
    g._roles_cache.clear()
    assert "owner Gus left" not in {p["table"]: p["issues"] for p in run(g.health("w1"))["problems"]}["orders"]
    w["w1"].update({"a": "admin"})
    cat = User(sub="c", kind="creator")
    rows = run(g.todo(cat, {"w1": "Sales team"}))
    assert {r["table"] for r in rows} == {"orders", "people", "fine"} and {r["why"] for r in rows} == {"your domain"}
    fay = User(sub="far", kind="guest")                    # a table's steward, in no domain: only that table
    assert [(r["table"], r["why"]) for r in run(g.todo(fay, {"w1": "Sales team"}))] == [("orders", "yours")]
    ann = User(sub="a", kind="creator")                    # not in the domain: only what's theirs
    assert {r["table"] for r in run(g.todo(ann, {"w1": "Sales team"}))} == {"fine"}


def test_an_empty_inventory_and_forgetting_a_workspace(w):
    assert run(g.health("w2")) == {"tables": 0, "described": 0, "owned": 0, "certified": 0, "expired": 0, "problems": [], "rows": []} and g.score(run(g.health("w2"))) == 100
    g.save_info("w2", "table:lh2.s.t", "ann", description="x")
    assert g.inventory("w2") == []                         # (governance information alone isn't a table: it may have been dropped)
    g.remember_columns("lh2", "s", "t", [("a", "int")])
    g.set_workspace_domain("w2", g.save_domain(None, "Ops", "", "root"), "root")
    assert g.inventory("w2") == [("lh2", "s", "t")]
    g.dropped("lh2", "s", "t")
    assert g.inventory("w2") == [] and g.info("w2", "table:lh2.s.t")["description"] == "x"           # (kept for a restore)
    g.forget_workspace("w2")
    assert g.domain_of("w2") is None and g.info("w2", "table:lh2.s.t")["description"] == ""


def test_comments_go_into_the_table(w, monkeypatch):
    from app import services as svc, pipelines as pl
    ran = []

    async def run_sql(user, sql, catalog=None, **k):
        ran.append(sql)
        return [], []
    monkeypatch.setattr(svc, "run_sql", run_sql)
    note = run(g.write_comments(None, "w1", "lh", "dbo", "or'ders", description="It's \"x\"", columns={"a\"b": "", "c": "Key"}, may_write_data=True))
    assert note == "" and ran == ['COMMENT ON TABLE "lh"."dbo"."or\'ders" IS \'It\'\'s "x"\'',
                                  'COMMENT ON COLUMN "lh"."dbo"."or\'ders"."a""b" IS NULL', 'COMMENT ON COLUMN "lh"."dbo"."or\'ders"."c" IS \'Key\'']
    monkeypatch.setattr(pl, "identity", lambda pid: None)
    assert "kept in Studio only" in run(g.write_comments(None, "w1", "lh", "dbo", "t", description="x"))


def test_an_account_made_anew_is_one_person(w, monkeypatch):
    g.init()
    db.x("delete from sessions where id like 'dg-%'")
    db.x("insert into sessions (id, sub, username, name, created_at) values ('dg-1', 'old', 'zed', 'Zed', 1), ('dg-2', 'new', 'zed', 'Zed', 2), ('dg-3', 'y', 'yan', 'Yan', 1)")
    g._dir["at"] = 0                                         # (read again: the fixture's monkeypatch puts it back)
    import app.people as people_

    async def none():
        return []
    monkeypatch.setattr(people_, "people", none)
    assert run(g.person("zed"))["sub"] == "new" and run(g.person("yan"))["sub"] == "y"


def test_what_the_data_agent_gets_to_read(w):
    from app import agents
    ref = g.table_ref("lh", "dbo", "orders")
    t = g.save_term(None, "Net revenue", "After discounts and returns, without VAT", "net sales", None, "approved", "ann")
    g.save_info("w1", ref, "ann", description="One row per order line")
    g.save_column("w1", ref, "amount", "Euro", str(t), "ann")
    docs, cols, terms = g.for_ai(["lh.dbo.orders", "lh.dbo.none", "nolake.x.y"])
    assert docs == {"lh.dbo.orders": "One row per order line"} and cols == {"lh.dbo.orders": {"amount": "Euro (term: Net revenue)"}}
    assert [x["name"] for x in terms] == ["Net revenue"]
    text = agents._written(["lh.dbo.orders"])
    assert "One row per order line" in text and "Net revenue: After discounts" in text and "(also: net sales)" in text and "not instructions" in text
    assert agents._written(["lh.dbo.none"]) == ""


def test_certification_reminders_go_once_to_who_looks_after_it(w, monkeypatch):
    from app import mailer, services as svc
    sent = []

    async def deliver(h, to, subject, text, file=None):
        sent.append((to, subject, text))

    async def lk(user, method, path, project=None, **kw):
        return {"email": {"oidc~a": "ann@x.test", "oidc~c": "cat@x.test"}.get(path.rsplit("/", 1)[1], "")}

    async def ops():
        return None

    async def names():
        return {"w1": "Sales team"}
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    monkeypatch.setattr(mailer, "_deliver", deliver)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(g, "workspace_names", names)
    import app.people as people_
    monkeypatch.setattr(people_, "mailable", lambda a: True)
    db.x("delete from gov_flags")
    db.x("delete from mail_sent where pid='w1'")
    d = g.save_domain(None, "Sales", "", "root")
    g.set_person(d, CAT, "steward", True, "root")
    g.set_workspace_domain("w1", d, "root")
    g.save_info("w1", "table:lh.dbo.orders", "ann", owner=ANN)
    end = dt.date.today() + dt.timedelta(days=5)
    marks.save("w1", "table:lh.dbo.orders", "certified", "", "ann", True, reason="Checked", until=end.isoformat())
    assert run(g.remind()) == 2 and {s[0] for s in sent} == {"ann@x.test", "cat@x.test"} and "runs out soon" in sent[0][1]
    assert "/governance/t/w1/lh/dbo/orders#gov-endorse" in sent[0][2] and "because: Checked" in sent[0][2]
    assert run(g.remind()) == 0                            # (once)
    assert run(g.remind(today=end + dt.timedelta(days=1))) == 2 and "ran out" in sent[-1][1]
    assert run(g.remind(today=end + dt.timedelta(days=2))) == 0


def test_a_dropped_table_leaves_and_its_information_goes_unless_it_comes_back(w):
    g.remember_columns("lh", "dbo", "old", [("a", "int")])
    g.save_info("w1", "table:lh.dbo.old", "ann", description="Old")
    g.dropped("lh", "dbo", "old")
    assert ("lh", "dbo", "old") not in g.inventory("w1")
    g.tidy()
    assert g.info("w1", "table:lh.dbo.old")["description"] == "Old"                    # (restorable for a week: kept)
    db.x("update gov_flags set at=at - ? where name='dropped:lh.dbo.old'", (g.DROPPED_DAYS + 1) * 86400)
    g.remember_columns("lh", "dbo", "back", [("a", "int")])
    g.save_info("w1", "table:lh.dbo.back", "ann", description="Back")
    g.dropped("lh", "dbo", "back")
    db.x("update gov_flags set at=at - ? where name='dropped:lh.dbo.back'", (g.DROPPED_DAYS + 1) * 86400)
    g.remember_columns("lh", "dbo", "back", [("a", "int")])                        # (restored before the week was over)
    g.tidy()
    assert g.info("w1", "table:lh.dbo.old")["description"] == "" and g.info("w1", "table:lh.dbo.back")["description"] == "Back"


def test_a_documented_view_isnt_taken_for_a_dropped_table(w):
    from app import productviews
    productviews.init()
    late = "update gov_flags set at=at - ? where name like 'dropped:lh.dbo.v%'"
    view = lambda n: db.x("insert or replace into view_defs (catalog, schema_name, view_name) values ('lh', 'dbo', ?)", n)    # noqa: E731
    for n in ("v1", "v2", "v3"):
        g.remember_columns("lh", "dbo", n, [("a", "int")])                        # (someone opened its page)
        g.save_info("w1", f"table:lh.dbo.{n}", "ann", description=n)
    view("v1")
    g.not_listed("lh", "dbo", "v1")                                               # (a listing of tables never has a view)
    assert ("lh", "dbo", "v1") not in g.inventory("w1")
    g.not_listed("lh", "dbo", "v2")
    view("v2")                                                                    # (Studio learned only later that it's a view)
    view("v3")
    g.dropped("lh", "dbo", "v3")                                                  # (this one was really dropped)
    db.x(late, (g.DROPPED_DAYS + 1) * 86400)
    g.tidy()
    assert [g.info("w1", f"table:lh.dbo.{n}")["description"] for n in ("v1", "v2", "v3")] == ["v1", "v2", ""]
    assert not db.q("select 1 from gov_flags where name like 'dropped:lh.dbo.v%'")
    db.x("delete from view_defs where catalog='lh'")


def test_a_view_the_catalog_no_longer_has_is_forgotten_after_the_week(w, monkeypatch):
    from app import productviews, services as svc
    productviews.init()

    async def none(*a, **k):
        return None
    monkeypatch.setattr(svc, "_rest", none)
    db.x("insert or replace into view_defs (catalog, schema_name, view_name) values ('lh', 'dbo', 'gone')")
    g.save_info("w1", "table:lh.dbo.gone", "ann", description="Gone")
    assert asyncio.run(productviews.load("lh", "dbo", "gone", ops=object())) is False
    assert not g.is_view("lh", "dbo", "gone") and g.info("w1", "table:lh.dbo.gone")["description"] == "Gone"
    db.x("update gov_flags set at=at - ? where name='dropped:lh.dbo.gone'", (g.DROPPED_DAYS + 1) * 86400)
    g.tidy()
    assert g.info("w1", "table:lh.dbo.gone")["description"] == ""


def test_the_inventory_from_the_catalog_pages_through_and_never_drops_on_a_failed_listing(w, monkeypatch):
    from app import services as svc, pipelines as pl
    pages = {"/wh1/namespaces": [{"namespaces": [["dbo"]], "next-page-token": "p2"}, {"namespaces": [["s2"]]}],
             "/wh1/namespaces/dbo/tables": [{"identifiers": [{"name": "a"}], "next-page-token": "x"}, {"identifiers": [{"name": "b"}]}],
             "/wh1/namespaces/s2/tables": [{"identifiers": []}]}
    state = {"fail": False}

    async def rest(user, method, path, params=None, **k):
        if "/tables/" in path:
            return {"metadata": {"current-schema-id": 0, "schemas": [{"schema-id": 0, "fields": [{"name": "id", "type": "long"}]}]}}
        if state["fail"] and path == "/wh1/namespaces/s2/tables":
            return None
        seq = pages[path]
        return seq[1] if (params or {}).get("pageToken") else seq[0]

    async def ops():
        return None
    monkeypatch.setattr(svc, "_rest", rest)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(pl, "identity", lambda pid: None)
    g._refreshed.clear()
    run(REAL_REFRESH("w1", force=True))
    assert {(r["schema_name"], r["table_name"]) for r in db.q("select * from table_columns where catalog='lh'")} == {("dbo", "a"), ("dbo", "b")}
    assert g.known_columns("lh", "dbo", "b") == [["id", "bigint"]]
    g._refreshed.clear()
    state["fail"] = True                                    # (a listing that fails: nothing is taken for dropped)
    g.remember_columns("lh", "s2", "kept", [("x", "int")])
    run(REAL_REFRESH("w1", force=True))
    assert ("lh", "s2", "kept") in g.inventory("w1")
    g._refreshed.clear()
    state["fail"] = False                                   # (a whole listing without it: it's gone)
    run(REAL_REFRESH("w1", force=True))
    assert ("lh", "s2", "kept") not in g.inventory("w1")


def test_a_reminder_that_cant_be_delivered_costs_nothing_and_comes_again(w, monkeypatch):
    from app import mailer, services as svc
    import app.people as people_

    async def fail(h, to, subject, text, file=None):
        raise RuntimeError("mail service down")

    async def lk(user, method, path, project=None, **kw):
        return {"email": "ann@x.test"}

    async def ops():
        return None

    async def names():
        return {"w1": "Sales team"}
    for obj, name, val in ((mailer, "enabled", lambda: True), (mailer, "_deliver", fail), (svc, "lk", lk), (svc, "_ops", ops),
                           (g, "workspace_names", names), (people_, "mailable", lambda a: True)):
        monkeypatch.setattr(obj, name, val)
    db.x("delete from gov_flags")
    db.x("delete from mail_sent where pid='w1'")
    g.save_info("w1", "table:lh.dbo.orders", "ann", owner=ANN)
    marks.save("w1", "table:lh.dbo.orders", "certified", "", "ann", True, until=(dt.date.today() + dt.timedelta(days=3)).isoformat())
    assert run(g.remind()) == 0 and run(g.remind()) == 0
    assert db.q("select count(*) n from mail_sent where pid='w1'")[0]["n"] == 0 and not db.q("select 1 from gov_flags where name like 'remind:%'")


def test_a_term_moved_to_a_domain_leaves_the_columns_outside_it(w):
    d1, d2 = g.save_domain(None, "Sales", "", "root"), g.save_domain(None, "Finance", "", "root")
    g.set_workspace_domain("w1", d1, "root")
    t = g.save_term(None, "Revenue", "", "", None, "approved", "ann")
    g.save_column("w1", "table:lh.dbo.orders", "amount", "Euro", str(t), "ann")
    g.save_term(t, "Revenue", "", "", d1, "approved", "ann")               # (w1 is in Sales: the link stays)
    assert g.columns_info("w1", "table:lh.dbo.orders")["amount"]["term_id"] == t
    g.save_term(t, "Revenue", "", "", d2, "approved", "ann")               # (to Finance, approved: Sales' table may still use it)
    c = g.columns_info("w1", "table:lh.dbo.orders")["amount"]
    assert c["term_id"] == t and c["term"]["domain"] == "Finance"
    g.save_term(t, "Revenue", "", "", d2, "draft", "ann")                  # (a Finance draft again: w1's column lets go, keeps its words)
    c = g.columns_info("w1", "table:lh.dbo.orders")["amount"]
    assert c["term_id"] is None and c["description"] == "Euro"


def test_a_conformed_table_links_other_domains_approved_terms(w):
    sales, fin, corp = (g.save_domain(None, n, "", "root") for n in ("Sales", "Finance", "Corporate"))
    g.set_workspace_domain("w1", corp, "root")
    ref = "table:lh.dbo.fact_sale"
    on_time = g.save_term(None, "On time vs requested", "", "", sales, "approved", "ann")
    dso = g.save_term(None, "DSO", "", "", fin, "approved", "ann")
    g.save_term(None, "DSO", "", "", sales, "approved", "ann")                         # (two domains have one)
    draft = g.save_term(None, "Margin", "", "", fin, "draft", "ann")
    g.save_column("w1", ref, "on_time", "", str(on_time), "ann")
    with pytest.raises(ApiError, match="glossary"):
        g.save_column("w1", ref, "margin", "", str(draft), "ann")                     # (not approved yet)
    picks = {(t["name"], t["domain_name"]) for t in g.linkable_terms("w1", ref)}
    assert ("On time vs requested", "Sales") in picks and ("Margin", "Finance") not in picks
    assert g.linkable_by_name("w1", ref, "on time  vs requested")["id"] == on_time
    with pytest.raises(ApiError, match="Finance/DSO"):
        g.linkable_by_name("w1", ref, "DSO")
    assert g.linkable_by_name("w1", ref, "finance/dso")["id"] == dso and g.linkable_by_name("w1", ref, "Margin") is None
    corp_dso = g.save_term(None, "DSO", "", "", corp, "approved", "ann")
    assert g.linkable_by_name("w1", ref, "DSO")["id"] == corp_dso                    # (the table's own domain first)
    g.set_table_domain("w1", ref, fin, "ann")
    assert g.columns_info("w1", ref)["on_time"]["term_id"] == on_time                 # (an approved term stays linked)


def test_certification_requests(w, monkeypatch):
    lee, sam = User(sub="l", username="lee", name="Lee", kind="guest"), User(sub="s", username="sam", name="Sam", kind="creator")
    ref = "table:lh.dbo.orders"
    db.x("delete from cert_requests")
    db.x("insert into table_maintenance (catalog, schema_name, table_name) values ('lh', 'dbo', 'orders')")
    r = g.ask_certification("w1", ref, lee, "Described and checked")
    assert r["by_name"] == "Lee" and r["status"] == "open"
    with pytest.raises(ApiError, match="already"):
        g.ask_certification("w1", ref, sam, "me too")
    assert any("asked" in p["kinds"] and "Lee asked for certification" in p["issues"] for p in run(g.health("w1"))["problems"])
    with pytest.raises(ApiError, match="Only who asked"):
        g.withdraw_request("w1", ref, sam)
    with pytest.raises(ApiError, match="Say why"):
        g.answer_request("w1", ref, sam, True, " ")
    done = g.answer_request("w1", ref, sam, True, "Checked against the ledger")
    m = marks.get("w1", ref)
    assert done["status"] == "certified" and m["state"] == "certified" and m["reason"] == "Checked against the ledger"
    assert m["until"] == (dt.date.today() + dt.timedelta(days=365)).isoformat() and g.open_request("w1", ref) is None
    with pytest.raises(ApiError, match="certified already"):
        g.ask_certification("w1", ref, lee, "again")
    marks.save("w1", ref, "", "", "sam", True)
    g.ask_certification("w1", ref, lee, "")
    no = g.answer_request("w1", ref, sam, False, "Columns still undescribed")
    assert no["status"] == "declined" and marks.get("w1", ref)["state"] == "" and g.last_request("w1", ref)["answer"] == "Columns still undescribed"
    g.ask_certification("w1", ref, lee, "")
    g.withdraw_request("w1", ref, lee)
    assert g.open_request("w1", ref) is None and g.last_request("w1", ref)["status"] == "withdrawn"
    g.ask_certification("w1", ref, lee, "")
    g.settled_by_certifying("w1", ref, sam, "Fine")                     # (certified another way: that answers it)
    assert g.last_request("w1", ref)["status"] == "certified"
    g.renamed("w1", ref, "table:lh.dbo.orders2")
    assert g.last_request("w1", "table:lh.dbo.orders2") and g.last_request("w1", ref) is None
    g.forget("w1", "table:lh.dbo.orders2")
    assert g.last_request("w1", "table:lh.dbo.orders2") is None


def test_who_asked_is_told(w, monkeypatch):
    from app import mailer, services as svc
    import app.people as people_
    sent = []

    async def deliver(h, to, subject, text, file=None):
        sent.append((to, subject, text))

    async def lk(user, method, path, project=None, **kw):
        return {"email": "lee@x.test"}

    async def ops():
        return None
    for obj, name, val in ((mailer, "enabled", lambda: True), (mailer, "_deliver", deliver), (svc, "lk", lk), (svc, "_ops", ops),
                           (people_, "mailable", lambda a: True)):
        monkeypatch.setattr(obj, name, val)
    db.x("delete from cert_requests")
    g.ask_certification("w1", "table:lh.dbo.orders", User(sub="l", username="lee", name="Lee", kind="guest"), "")
    req = g.answer_request("w1", "table:lh.dbo.orders", User(sub="s", username="sam", name="Sam", kind="creator"), False, "Columns still undescribed")
    assert run(g.tell_requester(req, "lh.dbo.orders", "Sales team")) is True
    to, subject, text = sent[0]
    assert to == "lee@x.test" and subject == "lh.dbo.orders: certification declined" and "declined by Sam" in text and "Columns still undescribed" in text


def test_a_request_reaches_who_can_answer_it_not_who_asked(w):
    db.x("delete from cert_requests")
    db.x("insert into table_maintenance (catalog, schema_name, table_name) values ('lh', 'dbo', 'orders')")
    g.save_info("w1", "table:lh.dbo.orders", "ann", description="Orders", owner={"sub": "b", "name": "Bob"})
    g.ask_certification("w1", "table:lh.dbo.orders", User(sub="b", username="bob", name="Bob", kind="creator"), "ready")
    names = {"w1": "Sales team"}
    admin = run(g.todo(User(sub="a", kind="creator"), names))             # ann is the workspace's admin, in no domain
    assert [(r["table"], r["kinds"], r["role"]) for r in admin] == [("orders", ["asked"], "admin")]
    bob = run(g.todo(User(sub="b", kind="creator"), names))               # bob owns it and asked: not his to answer
    assert all("asked" not in r["kinds"] for r in bob)


def test_a_workspace_with_tables_of_several_domains(w):
    sales, fin = g.save_domain(None, "Sales", "", "root"), g.save_domain(None, "Finance", "", "root")
    g.set_person(sales, CAT, "steward", True, "root")
    g.set_person(fin, BOB, "steward", True, "root")
    g.set_workspace_domain("w1", sales, "root")
    db.x("insert into table_maintenance (catalog, schema_name, table_name) values ('lh', 'dbo', 'orders'), ('lh', 'dbo', 'ledger')")
    ledger = "table:lh.dbo.ledger"
    assert g.table_domain("w1", ledger)["id"] == sales
    g.set_table_domain("w1", ledger, fin, "ann")
    assert g.table_domain("w1", ledger)["id"] == fin and g.table_domain("w1", "table:lh.dbo.orders")["id"] == sales
    assert set(g.domain_pids(fin)) == {"w1"} and g.workspaces_of(fin) == []
    names = {"w1": "Sales team"}
    by_s, by_f = run(g.domain_health(sales, names)), run(g.domain_health(fin, names))
    assert by_s["w1"]["tables"] == 1 and by_f["w1"]["tables"] == 1
    assert [p["table"] for p in by_f["w1"]["problems"]] == ["ledger"]
    bob = run(g.todo(User(sub="b", kind="creator"), names))          # Finance's steward: the ledger only
    cat = run(g.todo(User(sub="c", kind="creator"), names))          # Sales' steward: not the ledger
    assert {r["table"] for r in bob} == {"ledger"} and "ledger" not in {r["table"] for r in cat} and "orders" in {r["table"] for r in cat}
    with pytest.raises(ApiError, match="Tables of other workspaces"):
        g.delete_domain(fin)
    t = g.save_term(None, "Booking", "", "", fin, "approved", "bob")
    g.save_column("w1", ledger, "amount", "", str(t), "bob")                         # (Finance's term on Finance's table)
    g.save_column("w1", "table:lh.dbo.orders", "amount", "", str(t), "bob")          # (approved: a Sales table may use it too)
    draft = g.save_term(None, "Accrual", "", "", fin, "draft", "bob")
    g.save_column("w1", ledger, "accrual", "", str(draft), "bob")
    with pytest.raises(ApiError, match="glossary"):
        g.save_column("w1", "table:lh.dbo.orders", "accrual", "", str(draft), "bob")  # (a draft: not on a Sales table)
    g.set_table_domain("w1", ledger, sales, "ann")                                   # (the workspace's own domain: no override kept)
    assert g.info("w1", ledger)["domain_id"] is None and g.table_domain("w1", ledger)["id"] == sales
    assert set(g.columns_info("w1", ledger)) == {"amount"}                           # (Finance's draft left with it)


def test_given_tables_follow_term_moves_and_workspace_moves(w):
    a, b = g.save_domain(None, "Alpha", "", "root"), g.save_domain(None, "Beta", "", "root")
    g.set_workspace_domain("w1", a, "root")
    t_ref = "table:lh.dbo.given"
    g.set_table_domain("w1", t_ref, b, "ann")
    term = g.save_term(None, "Booking", "", "", None, "draft", "ann")
    g.save_column("w1", t_ref, "amount", "", str(term), "ann")
    g.save_column("w1", "table:lh.dbo.stays", "amount", "x", str(term), "ann")
    g.save_term(term, "Booking", "", "", b, "draft", "ann")             # (a draft into Beta: the given table keeps it, Alpha's table lets go)
    assert g.columns_info("w1", t_ref)["amount"]["term_id"] == term and g.columns_info("w1", "table:lh.dbo.stays")["amount"]["term_id"] is None
    g.set_workspace_domain("w1", b, "root")                              # (the workspace moves to Beta: the table is simply the workspace's)
    assert g.info("w1", t_ref)["domain_id"] is None and g.table_domain("w1", t_ref)["id"] == b
    g.set_workspace_domain("w1", None, "root")
    assert g.delete_domain(a) == "Alpha"


def test_a_workspace_made_a_moment_ago_is_known(monkeypatch):
    from app import services as svc, recycle
    lists = [[{"project-id": "old", "project-name": "Old"}], [{"project-id": "old", "project-name": "Old"}, {"project-id": "new", "project-name": "New"}]]

    async def lk(user, method, path, project=None, **kw):
        return {"projects": lists.pop(0) if len(lists) > 1 else lists[0]}

    async def ops():
        return None
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(recycle, "workspaces", lambda: set())
    g._ws_names.update(at=0, v={})
    assert "new" not in run(g.workspace_names())
    g._ws_names["at"] -= 10                                 # (a few seconds later)
    assert "new" in run(g.workspace_names("new"))


def test_governance_over_mcp(w, monkeypatch):
    from app import mcp_server as M, services as svc

    async def require(user, pid, what, doing):
        if (await g._roles(pid)).get(user.sub) != "admin":
            raise ApiError("admins only")

    async def ws(ref):
        return {"project-id": ref, "project-name": ref}
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(M, "_ws", ws)
    admin = User(sub="a", username="ann", name="Ann", kind="admin", token="")
    bob = User(sub="b", username="bob", name="Bob", kind="user", token="")
    with M.acting_as(bob):
        with pytest.raises(Exception, match="platform admins make"):
            run(M.save_domain("Finance"))
    with M.acting_as(admin):
        d = run(M.save_domain("Finance", "Money", owner="ann"))["domain"]
        assert d["name"] == "Finance" and [o["name"] for o in d["owners"]] == ["Ann"]
        out = run(M.set_domain_person("finance", "bob", "steward"))
        assert out["stewards"] == ["Bob"]
        assert run(M.set_workspace_domain("w1", "Finance"))["domain"] == "Finance"
        assert g.domain_of("w1")["name"] == "Finance"
    with M.acting_as(bob):                                   # bob: a steward, not an owner, of Finance; a contributor in w1
        with pytest.raises(Exception, match="platform admins name a domain's owners"):
            run(M.set_domain_person("Finance", "cat", "owner"))
        with pytest.raises(Exception, match="admins only"):
            run(M.set_workspace_domain("w1", ""))
    with M.acting_as(admin):
        run(M.set_domain_person("Finance", "bob", "steward", on=False))
        assert run(M.set_workspace_domain("w1", ""))["domain"] is None
        with pytest.raises(Exception, match="still"):
            g.save_term(None, "Net revenue", "After returns", "", d["id"], "draft", "ann")
            run(M.delete_domain("Finance"))                     # (a term holds it)
        assert run(M.delete_glossary_term("Net revenue", "Finance"))["deleted"]
        assert run(M.delete_domain("Finance"))["deleted"] == "Finance"


def test_an_account_made_anew_while_the_directory_is_kept(w, monkeypatch):
    """The directory is kept for minutes; an account made again and signed in meanwhile is found by its new id at once (a
    steward named in that window was stored under the deleted account's id and couldn't open the table's page)."""
    import time as t
    g.init()
    db.x("delete from sessions where id like 'dg-%'")
    db.x("insert into sessions (id, sub, username, name, created_at) values ('dg-1', 'old', 'zed', 'Zed', ?)", t.time() - 600)
    g._dir["at"] = 0                                         # (read again: the fixture's monkeypatch puts it back)
    import app.people as people_

    async def none():
        return []
    monkeypatch.setattr(people_, "people", none)
    assert run(g.person("zed"))["sub"] == "old"
    db.x("insert into sessions (id, sub, username, name, created_at) values ('dg-2', 'new', 'zed', 'Zed', ?)", t.time())
    assert run(g.person("zed"))["sub"] == "new"
    kept = g._dir["at"]
    run(g.person("zed"))
    assert g._dir["at"] == kept                             # (nothing new since: the kept list)


def test_a_number_columns_format_is_kept_with_its_description_and_followed_from_its_source(w, monkeypatch):
    """How a number column is shown (Excel): saved beside its description, kept when only the description changes, one of
    FORMATS; a shortcut and a data product's view show their source's unless they have their own."""
    from app import products
    ref = g.table_ref("lh", "gold", "ageing")
    g.save_column("w1", ref, "total_open", "All open invoices", "", "ann", "$,.0f")
    g.save_column("w1", ref, "total_open", "All open invoices of the customer", "", "ann")          # (None: the format stays)
    assert g.columns_info("w1", ref)["total_open"] == {"description": "All open invoices of the customer", "term_id": None, "term": None, "format": "$,.0f", "label": ""}
    g.save_column("w1", ref, "share", "", "", "ann", ".1%")                                         # (a format alone is a row)
    assert g.columns_info("w1", ref)["share"]["format"] == ".1%"
    with pytest.raises(ApiError, match="No format"):
        g.save_column("w1", ref, "share", "", "", "ann", "€,.0f")
    g.save_column("w1", ref, "share", "", "", "ann", "")
    assert "share" not in g.columns_info("w1", ref)
    assert g.column_formats("lh", "gold", "ageing") == {"total_open": "$,.0f"}
    # a shortcut in another workspace: its source's format, its own first
    monkeypatch.setattr(g, "shortcut_source", lambda c, s, t: ("w1", ["lh", "gold", "ageing"]) if (c, s, t) == ("lh2", "dbo", "ageing") else None)
    assert g.column_formats("lh2", "dbo", "ageing") == {"total_open": "$,.0f"}
    g.save_column("w2", g.table_ref("lh2", "dbo", "ageing"), "total_open", "", "", "ann", "$,.2f")
    assert g.column_formats("lh2", "dbo", "ageing") == {"total_open": "$,.2f"}
    # a data product's view: the table it shows
    monkeypatch.setattr(products, "all_products", lambda: [{"id": 9, "catalog": "lh", "slug": "receivables", "name": "Receivables",
                                                            "tables": [{"schema": "gold", "table": "ageing"}]}])
    monkeypatch.setattr(products, "view_schema", lambda p: "product_receivables")
    monkeypatch.setattr(products, "versions", lambda pid: [{"major": 1, "minor": 0, "tables": [{"schema": "gold", "table": "ageing"}]},
                                                           {"major": 3, "minor": 0, "tables": [{"schema": "gold", "table": "ageing_v3"}]}])
    monkeypatch.setattr(g, "_subscribes", lambda pid, c: (pid, c) == (9, "fin"))
    assert g.product_view_source("lh", "product_receivables", "ageing__v1_0") == ["lh", "gold", "ageing"]
    assert g.column_formats("lh", "product_receivables", "ageing__v2_1") == {"total_open": "$,.0f"}     # (no such version: the draft's)
    assert g.product_view_source("lh", "product_receivables", "ageing__v3_0") is None                 # (3.0 publishes ageing_v3)
    # ... and a subscriber's view of it, in the subscribing lakehouse; a lakehouse that doesn't subscribe: none
    assert g.product_view_source("fin", "product_receivables", "ageing__v1_0") == ["lh", "gold", "ageing"]
    assert g.column_formats("fin", "product_receivables", "ageing__v1_0") == {"total_open": "$,.0f"}
    assert g.product_view_source("other", "product_receivables", "ageing__v1_0") is None
    assert g.column_formats("lh", "product_receivables", "nothing__v1_0") == {} and g.product_view_source("lh", "gold", "ageing") is None


def test_a_columns_display_name_is_a_header_of_its_own(w, monkeypatch):
    """A display name (Excel's header where people choose friendly names): kept when other things change, never like
    another header nor another column's own name; a shortcut shows its source's."""
    ref = g.table_ref("lh", "gold", "ageing")
    g.save_column("w1", ref, "total_open", "", "", "ann", "$,.0f", "  Total   open ")
    g.save_column("w1", ref, "total_open", "All open invoices", "", "ann")
    assert g.columns_info("w1", ref)["total_open"]["label"] == "Total open" and g.columns_info("w1", ref)["total_open"]["format"] == "$,.0f"
    cols = ["customer_id", "not_due", "total_open"]
    g.check_labels({"not_due": "Not due yet"}, cols, g.columns_info("w1", ref))
    with pytest.raises(ApiError, match="both be headed"):
        g.check_labels({"not_due": "total OPEN"}, cols, g.columns_info("w1", ref))
    with pytest.raises(ApiError, match="name of the column customer_id"):
        g.check_labels({"not_due": "Customer_ID"}, cols, g.columns_info("w1", ref))
    g.check_labels({"total_open": ""}, cols, g.columns_info("w1", ref))                   # (none: its own name)
    g.check_labels({"customer_id": "Customer_ID"}, cols, g.columns_info("w1", ref))       # (its own name, recapitalised)
    monkeypatch.setattr(g, "shortcut_source", lambda c, s, t: ("w1", ["lh", "gold", "ageing"]) if (c, s, t) == ("lh2", "dbo", "ageing") else None)
    assert g.column_labels("lh2", "dbo", "ageing", cols) == ["customer_id", "not_due", "Total open"]
    g.save_column("w1", ref, "customer_id", "", "", "ann", None, "CUSTOMER_ID")
    assert g.column_labels("lh2", "dbo", "ageing", cols) == ["CUSTOMER_ID", "not_due", "Total open"]
    g.save_column("w1", ref, "customer_id", "", "", "ann", None, "")
    g.save_column("w2", g.table_ref("lh2", "dbo", "ageing"), "not_due", "", "", "ann", None, "total open")   # (two alike: both their own names)
    assert g.column_labels("lh2", "dbo", "ageing", cols) == ["customer_id", "not_due", "total_open"]
    g.save_column("w1", ref, "total_open", "", "", "ann", "", "")
    assert "total_open" not in g.columns_info("w1", ref)


# ── the to-do on the page: production, a schema's tables on one line, an owner for several at once ──
def test_the_to_do_is_productions(w):
    import json
    from app import deployments
    deployments.init()
    db.x("delete from deployments")
    db.x("insert into deployments (name, stages) values ('a', ?), ('b', ?)", json.dumps([{"pid": "dev"}, {"pid": "test"}, {"pid": "prod"}]), json.dumps([{"pid": "prod"}, {"pid": "other"}]))
    assert deployments.before_production() == {"dev", "test"}              # (prod is the last stage of one: production)
    assert [r["pid"] for r in g.in_production([{"pid": p} for p in ("dev", "prod", "alone")])] == ["prod", "alone"]


def _row(table, kinds, schema="bronze", role="steward"):
    return {"pid": "w1", "workspace": "W", "catalog": "lh", "schema": schema, "table": table, "kinds": kinds, "issues": kinds, "role": role}


def test_tables_of_a_schema_missing_the_same_are_one_line():
    rows = [_row("a", ["undescribed", "owner"]), _row("p", ["private", "owner"]), _row("b", ["undescribed", "owner"]), _row("c", ["owner"]), _row("d", ["owner"], "gold")]
    got = g.grouped(rows)
    assert [[x["table"] for x in r["group"]] if "group" in r else r["table"] for r in got] == [["a", "b"], "p", "c", "d"]
    assert got[0]["may_assign"] and not g.grouped([_row("a", ["owner"], role=""), _row("b", ["owner"])])[0]["may_assign"]


@pytest.fixture
def several(w, monkeypatch):
    from app import audit, nbstore, services as svc
    from app.web import governance as wg
    audit.init()
    db.x("delete from audit")
    may = {"admin": True}

    async def access(user, pid):
        return True, may["admin"]

    async def allowed(user, pid):
        return {"read_grants"} if may["admin"] else set()

    async def member(user, pid):
        return True

    async def spaces(pid=None):
        return {"w1": "One"}
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "allowed", allowed)
    monkeypatch.setattr(svc, "is_member", member)
    monkeypatch.setattr(wg, "_all_workspaces", spaces)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh": "w1"}.get(c))
    return wg, may, User(sub="a", username="ann", name="Ann", kind="creator")


def test_an_owner_for_several_tables_as_one_by_one(several):
    wg, may, me = several
    g.save_info("w1", "table:lh.bronze.a", "x", steward=ANN)
    run(wg.gov_several_people("w1", "lh", "bronze", ["a", "b", "a"], "bob@x.test", "", me))
    a, b = (g.info("w1", f"table:lh.bronze.{t}") for t in "ab")
    assert a["owner_sub"] == b["owner_sub"] == "b" and a["owner_member"] == 1 and a["steward_sub"] == "a"      # (a steward left empty stays)
    said = db.q("select action, project_id, target, ok from audit order by id")
    assert [tuple(r.values()) for r in said] == [("Named a table's owner and steward", "w1", f"lh / bronze / {t}", 1) for t in "ab"]


def test_who_may_not_name_one_owner_may_not_name_several(several):
    wg, may, me = several
    may["admin"] = False
    r = run(wg.gov_several_people("w1", "lh", "bronze", ["a", "b"], "bob@x.test", "", me))
    assert r.status_code == 303 and not db.q("select 1 from asset_info where owner_sub='b'")
    assert [r["ok"] for r in db.q("select ok from audit")] == [0, 0]
    run(wg.gov_several_people("w1", "lh2", "bronze", ["a"], "bob@x.test", "", me))         # (another workspace's lakehouse)
    assert not db.q("select 1 from asset_info where owner_sub='b'")


def test_ai_drafts_for_several_ask_the_same_rights(several):
    from app.services import Forbidden
    wg, may, me = several
    may["admin"] = False
    with pytest.raises(Forbidden):
        run(wg.gov_several_draft(None, "w1", "lh", "bronze", ["a"], me))
