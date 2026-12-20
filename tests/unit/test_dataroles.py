"""Data access roles (dataroles.py): Files scopes for readers, saving, and grants that follow roles and people."""
import asyncio

import pytest

from app import dataroles as dr, db, lakefiles, services as svc
from app.auth import User
from app.services import ApiError

run = asyncio.run
ANN = User(sid="", sub="ann", username="ann", name="", token="t")      # workspace admin
RAY = User(sid="", sub="ray", username="ray", name="", token="t")      # reader
VIC = User(sid="", sub="vic", username="vic", name="", token="t")      # viewer


@pytest.fixture
def lh(monkeypatch):
    db.init(); dr.init()
    db.x("delete from data_roles"); db.x("delete from data_role_grants")
    db.x("insert or replace into lakehouses (catalog, project_id, warehouse_id) values ('sales_lh', 'w1', 'wh1')")
    dr._roles_cache.clear()
    roles = {"oidc~ann": "admin", "oidc~ray": "reader", "oidc~vic": "viewer"}

    async def ops():
        return ANN

    async def wroles(user, pid):
        return dict(roles)

    async def allowed(user, pid):
        return {"read_grants"} if user.sub == "ann" else set()

    async def find(user, email):
        return {"id": "oidc~" + email.split("@")[0]} if email.split("@")[0] in ("ann", "ray", "vic") else None
    objects = {"dbo": ("namespace", "ns-dbo"), "dbo.orders": ("table", "t-orders"), "raw.events": ("table", "t-events")}

    async def obj(ops_, wh, item):
        return objects.get(item)
    calls = []

    async def lk(user, method, path, project=None, json=None, **k):
        calls.append((method, path, json))
        return {}
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "roles", wroles)
    monkeypatch.setattr(svc, "allowed", allowed)
    monkeypatch.setattr(svc, "find_person", find)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(dr, "_object", obj)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w1" if c == "sales_lh" else None)
    yield {"roles": roles, "calls": calls, "objects": objects}
    db.x("delete from data_roles"); db.x("delete from data_role_grants"); db.x("delete from lakehouses where catalog='sales_lh'")


def test_folders_and_scopes():
    assert dr.clean_folder("Files/raw/sales/") == "Files/raw/sales/"
    assert dr.clean_folder("raw//sales") == "Files/raw/sales/"
    assert dr.clean_folder("Files") == "Files/"
    assert dr.clean_folder("filesx/a") == "Files/filesx/a/"            # (a folder whose name starts with "files")
    with pytest.raises(ApiError):
        dr.clean_folder("Files/../other")
    scope = ["Files/raw/sales/"]
    assert dr.in_scope("Files/raw/sales/2026/jan.csv", scope) and dr.in_scope("raw/sales", scope)
    assert not dr.in_scope("Files/raw/hr/pay.csv", scope) and not dr.in_scope("Files/raw/salesX/a", scope)
    assert dr.leads_to("Files/raw", scope) and dr.leads_to("Files/", scope) and not dr.leads_to("Files/raw/hr", scope)
    assert dr.in_scope("anything", None)
    entries = [{"name": "sales", "dir": True}, {"name": "hr", "dir": True}, {"name": "readme.txt", "dir": False}]
    assert [e["name"] for e in dr.filter_listing(entries, "Files/raw", scope)] == ["sales"]
    assert [e["name"] for e in dr.filter_listing(entries, "Files/", scope)] == []
    assert dr.filter_listing(entries, "Files/raw", None) == entries


def test_save_checks_and_grants_follow(lh):
    with pytest.raises(ApiError, match="admins"):
        run(dr.save(RAY, "w1", "sales_lh", "Mine", ["dbo"], [], []))
    with pytest.raises(ApiError, match="isn't in this workspace"):
        run(dr.save(ANN, "w1", "sales_lh", "Sales", ["dbo"], [], ["zed@x.example.net"]))
    with pytest.raises(ApiError, match="schema or schema.table"):
        run(dr.save(ANN, "w1", "sales_lh", "Sales", ["a.b.c"], [], []))
    r = run(dr.save(ANN, "w1", "sales_lh", "Sales", ["dbo", "raw.events", "gold.kpis"], ["Files/raw/sales"], ["ray@x.example.net", "vic@x.example.net"]))
    assert r["tables"] == ["dbo", "gold.kpis", "raw.events"] and r["folders"] == ["Files/raw/sales/"] and r["missing"] == ["gold.kpis"]
    posts = {c[1]: c[2] for c in lh["calls"] if c[0] == "POST"}
    assert posts["/permissions/namespace/ns-dbo/assignments"] == {"writes": [{"type": "select", "user": "oidc~ray"}]}   # (the viewer reads all anyway)
    assert posts["/permissions/warehouse/wh1/table/t-events/assignments"] == {"writes": [{"type": "select", "user": "oidc~ray"}]}
    with pytest.raises(ApiError, match="already"):
        run(dr.save(ANN, "w1", "sales_lh", "sales", [], [], []))
    lh["calls"].clear()
    run(dr.save(ANN, "w1", "sales_lh", "Sales", ["dbo"], [], ["ray@x.example.net"], role_id=r["id"]))               # raw.events taken out
    posts = {c[1]: c[2] for c in lh["calls"] if c[0] == "POST"}
    assert posts == {"/permissions/warehouse/wh1/table/t-events/assignments": {"deletes": [{"type": "select", "user": "oidc~ray"}]}}
    lh["calls"].clear()
    lh["roles"]["oidc~ray"] = "viewer"                                                                       # (no longer a reader)
    run(dr.members_changed("w1"))
    assert [c for c in lh["calls"] if c[0] == "POST"] == [("POST", "/permissions/namespace/ns-dbo/assignments", {"deletes": [{"type": "select", "user": "oidc~ray"}]})]
    assert not db.q("select 1 from data_role_grants")


def test_files_scope_is_for_readers_only(lh):
    run(dr.save(ANN, "w1", "sales_lh", "Sales", [], ["Files/raw/sales", "Files/ref"], ["ray@x.example.net"]))
    run(dr.save(ANN, "w1", "sales_lh", "Other", [], ["Files/ref", "Files/x"], []))
    assert run(dr.files_scope(RAY, "w1", "sales_lh")) == ["Files/raw/sales/", "Files/ref/"]
    assert run(dr.files_scope(VIC, "w1", "sales_lh")) is None
    run(dr.check_files(RAY, "w1", "sales_lh", "Files/raw/sales/a.csv"))
    run(dr.check_files(RAY, "w1", "sales_lh", "Files/raw", folder=True))          # (on the way)
    with pytest.raises(ApiError, match="Readers"):
        run(dr.check_files(RAY, "w1", "sales_lh", "Files/x/secret.csv"))
    with pytest.raises(ApiError):
        run(dr.check_files(RAY, "w1", "sales_lh", "Files/raw", folder=False))


def test_deleting_takes_back_and_forgetting_the_lakehouse(lh):
    r = run(dr.save(ANN, "w1", "sales_lh", "Sales", ["dbo.orders"], [], ["ray@x.example.net"]))
    lh["calls"].clear()
    run(dr.delete(ANN, "w1", "sales_lh", r["id"]))
    assert ("POST", "/permissions/warehouse/wh1/table/t-orders/assignments", {"deletes": [{"type": "select", "user": "oidc~ray"}]}) in lh["calls"]
    run(dr.save(ANN, "w1", "sales_lh", "Again", ["dbo"], [], ["ray@x.example.net"]))
    dr.forget_lakehouse("sales_lh")
    assert not dr.of_lakehouse("sales_lh") and not db.q("select 1 from data_role_grants")


def test_a_readers_credentials_reach_only_their_folders():
    p = lakefiles.files_policy("ws/w1/sales_lh/Files/raw/sales/", False, ["ws/w1/sales_lh/Files/ref/"], [])
    res = [r for st in p["Statement"] for r in (st["Resource"] if isinstance(st["Resource"], list) else [st["Resource"]])]
    assert any(r.endswith("Files/raw/sales/*") for r in res) and any(r.endswith("Files/ref/*") for r in res)
    assert not any(r.endswith("/Files/*") for r in res)
    assert all("PutObject" not in str(st["Action"]) for st in p["Statement"])


def test_fails_closed_and_identities_read_all(lh):
    nobody = User(sid="", sub="zed", username="zed", name="", token="t")       # (not in the workspace: a platform admin looking in)
    assert run(dr.files_scope(nobody, "w1", "sales_lh")) == []
    db.x("insert or replace into identities (project_id, client_id, sa_user_id) values ('w1', 'ws-w1', 'idsub')")
    ident = User(sid="", sub="idsub", username="service-account-ws-w1", name="", token="t")
    assert run(dr.files_scope(ident, "w1", "sales_lh")) is None
    db.x("delete from identities where project_id='w1'")
    with pytest.raises(ApiError, match="eventhouse"):
        run(dr.no_eventhouse(RAY, "w1"))
    run(dr.no_eventhouse(VIC, "w1"))
    with pytest.raises(ApiError, match="Not a folder"):
        dr.clean_folder("Files/a*")


def test_a_failing_object_doesnt_stop_the_others_and_shared_grants_stay(lh, monkeypatch):
    r = run(dr.save(ANN, "w1", "sales_lh", "Sales", ["dbo", "raw.events"], [], ["ray@x.example.net"]))
    calls = lh["calls"]

    async def lk(user, method, path, project=None, json=None, **k):
        calls.append((method, path, json))
        if "ns-dbo" in path:
            raise ApiError("POST: 500 boom")
        return {}
    monkeypatch.setattr(svc, "lk", lk)
    db.x("insert or replace into table_grants values ('sales_lh', 'raw', 'events', 'wh1', 't-events', 'oidc~ray')")   # (sharing holds it too)
    calls.clear()
    run(dr.save(ANN, "w1", "sales_lh", "Sales", [], [], ["ray@x.example.net"], role_id=r["id"]))
    posts = [c for c in calls if c[0] == "POST"]
    assert any("ns-dbo" in c[1] for c in posts)                                  # (tried, failed)
    assert not any("t-events" in c[1] for c in posts)                            # (sharing's: not deleted in Lakekeeper)
    left = {(g["object_id"], g["user_id"]) for g in db.q("select * from data_role_grants")}
    assert left == {("ns-dbo", "oidc~ray")}                                      # (failed: noted still, tried again next round)
    db.x("delete from table_grants where table_id='t-events'")
