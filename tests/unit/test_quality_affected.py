"""Who an incident touches (lineage, products, reports), only as far as the person may see it, and telling the owners: nothing
goes out before somebody confirms who, each owner gets one mail, and it says so when mail is off."""
import json
import time

import pytest

from app import datagov, db, lakefiles, mailer, openlineage, people, qualityaffected as qa, qualityincidents as qi, reports
from app.auth import User
from app.services import ApiError

from test_quality import run

U = User(sid="", sub="me", username="me", name="Sam", token="t")
OWNERS = {"p": "p", "lh": "p", "other": "q"}


@pytest.fixture
def inc(monkeypatch):
    for t in ("quality_incidents", "quality_incident_checks", "lineage_writes", "lake_views", "products", "product_versions", "product_subs", "reports", "datasets", "asset_info", "semantic_models", "agents"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(lakefiles, "project_of", OWNERS.get)
    sent = []

    async def everyone():
        return [{"sub": s, "username": s, "name": s.title(), "email": f"{s}@x.example", "enabled": True} for s in ("ann", "bob", "me")]

    async def send(pid, to, subject, text, *a, **k):
        if to == ["bob@x.example"]:
            raise ApiError("Bob isn't a member any more.")
        sent.append((pid, to, subject, text))
    monkeypatch.setattr(people, "people", everyone)
    monkeypatch.setattr(mailer, "send", send)
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    iid = db.x("insert into quality_incidents (project_id, table_id, catalog, schema_name, table_name, state, opened_at, updated_at, owner_name) values ('p',1,'lh','gold','sales','open',?,?,'x')", time.time(), time.time())
    db.x("insert into lake_views (catalog, schema_name, name, deps, refreshed_at) values ('lh','gold','rhythm',?,5)", json.dumps([["lh", "gold", "sales"]]))
    db.x("insert into lake_views (catalog, schema_name, name, deps) values ('lh','gold','unrelated',?)", json.dumps([["lh", "gold", "sales_old"]]))
    for cat, tab in (("lh", "rhythm"), ("lh", "deals"), ("other", "secret_copy")):
        openlineage.record(cat, "gold", tab, "table", "lh.gold.sales", "notebook", "nb_x.ipynb", "x", "spark")
    datagov.save_info("p", "table:lh.gold.deals", "x", owner={"sub": "ann", "name": "Ann"})
    datagov.save_info("p", "table:lh.gold.rhythm", "x", owner={"sub": "bob", "name": "Bob"})
    pid = db.x("insert into products (slug, name, project_id, catalog, tables, status, owner_sub, owner_name) values ('sales','Sales','p','lh',?,'published','ann','Ann')", json.dumps([{"schema": "gold", "table": "sales"}]))
    db.x("insert into product_versions (product_id, version, major, minor, patch, tables, warranty, tags, at) values (?,'1.0.0',1,0,0,?,'{}','[]',1)", pid, json.dumps([{"schema": "gold", "table": "sales"}]))
    for to in ("q", "r"):
        db.x("insert into product_subs (product_id, to_pid, status) values (?,?,'active')", pid, to)
    return qi.get(iid), sent


def test_what_is_affected_as_far_as_the_person_may_see(inc):
    i, _ = inc
    got = run(qa.of(U, i, {"p"}))
    assert {(x["kind"], x["name"], x["how"]) for x in got["items"]} == {
        ("product", "Sales", "2 workspaces subscribe"), ("lakeview", "lh.gold.rhythm", "refreshed from it"), ("table", "lh.gold.deals", "written by notebook nb_x")}
    assert got["hidden"] == 1 and "secret_copy" not in json.dumps(got)
    assert run(qa.of(U, i, {"p", "q"}))["hidden"] == 0


def test_reports_come_from_superset_and_say_so_when_it_is_away(inc, monkeypatch):
    i, _ = inc
    db.x("insert into datasets values ('p',9,'lh','gold','sales')")
    for pid, d, t in (("p", 1, "Performance"), ("q", 2, "Theirs"), ("p", 3, "Other")):
        db.x("insert into reports values (?,?,?,'ann','')", pid, d, t)

    class Superset:
        def __init__(self, user):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            pass

        async def call(self, method, path):
            assert (method, path) == ("GET", "/api/v1/dataset/9/related_objects")
            return {"dashboards": {"result": [{"id": 1}, {"id": 2}]}}
    monkeypatch.setattr(reports, "Superset", Superset)
    got = run(qa.of(U, i, {"p"}))
    assert [x["name"] for x in got["items"] if x["kind"] == "report"] == ["Performance"] and got["hidden"] == 2

    async def away(self, *a):
        raise OSError("away")
    monkeypatch.setattr(Superset, "call", away)
    got = run(qa.of(U, i, {"p"}))
    assert got["reports"] is False and len(got["items"]) == 3


def test_owners_are_listed_first_and_only_the_confirmed_get_one_mail(inc):
    i, sent = inc
    who = run(qa.owners(run(qa.of(U, i, {"p"}))["items"], U.sub))
    assert [(t["name"], len(t["items"])) for t in who["tell"]] == [("Ann", 2), ("Bob", 1)] and not sent
    with pytest.raises(ApiError, match="at least one"):
        run(qa.tell(U, i, {"p"}, set()))
    with pytest.raises(ApiError, match="at least one"):
        run(qa.tell(U, i, {"p"}, {"somebody-else"}))
    got = run(qa.tell(U, i, {"p"}, {"ann", "bob"}, "Back  tomorrow"))
    assert got["sent"] == ["Ann"] and got["failed"] == [("Bob", "Bob isn't a member any more.")]
    assert len(sent) == 1 and sent[0][0] == "p" and "lh.gold.deals" in sent[0][3] and "Back tomorrow" in sent[0][3] and "secret_copy" not in sent[0][3]
    assert qi.get(i["id"])["told_by"] == "Sam"


def test_without_mail_nothing_is_sent_and_it_says_so(inc, monkeypatch):
    i, sent = inc
    monkeypatch.setattr(mailer, "enabled", lambda: False)
    with pytest.raises(ApiError, match="Email isn't set up"):
        run(qa.tell(U, i, {"p"}, {"ann"}))
    assert not sent
