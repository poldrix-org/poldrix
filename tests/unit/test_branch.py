"""Branching out to a new workspace."""
import asyncio

import pytest

from app import branch as b, db, recycle, services as svc
from app.services import ApiError

run = asyncio.run


@pytest.fixture
def w(monkeypatch):
    db.init()
    db.x("delete from lakehouses")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id, warehouse_name) values ('sales', 'p', 'w', 'sales')")
    monkeypatch.setattr(recycle, "lakehouse_taken", lambda n: n == "sales_old")
    yield
    db.x("delete from lakehouses")


def test_new_names(w):
    assert b.renames(["sales", "raw_1"], " B1 ") == {"sales": "sales_b1", "raw_1": "raw_1_b1"}
    for bad in ("", "a-b", "a b", "_x", "x" * 21, "../x", "x;drop"):
        with pytest.raises(ApiError, match="ending"):
            b.renames(["sales"], bad)
    with pytest.raises(ApiError, match="already"):
        b.renames(["sales"], "old")
    db.x("insert into lakehouses (catalog, project_id) values ('sales_new', 'q')")
    with pytest.raises(ApiError, match="already"):
        b.renames(["sales"], "new")
    with pytest.raises(ApiError, match="too long"):
        b.renames(["x" * 60], "abcdef")


def test_what_still_names_the_first_ones():
    f = {"queries/a.sql": b"select * from sales_b1.dbo.x", "files/b.py": b"LH = 'sales'\n", "notebooks/c.ipynb": b"{\"x\": \"presales sales_x my.sales\"}", "workspace.json": b"sales"}
    assert b.still_named(f, ["sales"]) == ["File b.py (sales)"]


def test_names_after_a_line_end_in_json():
    from app import bundle
    t = '{"sql": "SELECT * FROM\\nsales.dbo.orders JOIN\\tsales.dbo.x"}'
    assert bundle.rewrite(t, {"sales": "sales_b1"}) == t.replace("sales.", "sales_b1.")
    assert b.still_named({"models/m.json": t.encode()}, ["sales"]) and b.still_named({"queries/q.sql": b"select * from SALES.dbo.t"}, ["sales"])
    assert bundle.rewrite("presales.dbo.x nsales.dbo.x", {"sales": "s1"}) == "presales.dbo.x nsales.dbo.x"


def test_one_that_fails_halfway_says_where_it_is(w, monkeypatch):
    class U:
        username, sub, sid = "ann", "s", ""

    async def check(*a):
        return {}, {}, []

    async def create(user, name):
        return "new"

    async def broken(*a):
        raise RuntimeError("token ran out")
    monkeypatch.setattr(b, "check", check)
    monkeypatch.setattr(svc, "create_workspace", create)
    monkeypatch.setattr(b, "_fill", broken)
    r = run(b.make(U(), "p", "Sales", "abcdef1", "Try", "b1"))
    assert r["pid"] == "new" and "token ran out" in b.summary(r)


def test_making_one(w, monkeypatch):
    from app import definitions as df, items, localgit, nbstore, shortcuts
    made, applied, linked = [], {}, []

    class U:
        username, sub, kind, sid = "ann", "s", "member", ""

    async def then(pid, sha):
        return {"workspace.json": b'{"lakehouses": ["sales"], "eventstreams": []}', "queries/q.sql": b"-- runs on: lakehouse:sales\nSELECT * FROM sales.dbo.t\n", "files/b.py": b"x = 'sales'\n"}

    async def access(user, pid):
        return pid == "p", False

    async def workspaces(user):
        return [{"project-id": "p", "project-name": "Sales"}]

    async def create(user, name):
        made.append(name)
        return "new"

    async def lakehouse(user, pid, name):
        made.append((pid, name))

    async def catalog(user):
        return [{"pid": "p", "endpoint": "sales", "schema": "dbo", "name": "t"}, {"pid": "other", "endpoint": "x", "schema": "dbo", "name": "t"}]

    async def link(user, cat, schema, name, src):
        linked.append((cat, schema, name, src))

    async def apply(user, pid, name, files, remove=(), schedules=True):
        assert pid == "new" and schedules is False and not remove
        applied.update(files)
        return [{"path": p, "ok": not p.startswith("files/"), "message": "m"} for p in files]

    async def settle(pid, user=None, message=""):
        made.append(message)
    for o, n, v in ((b, "then", then), (nbstore, "access", access), (svc, "workspaces", workspaces), (svc, "create_workspace", create), (svc, "create_lakehouse", lakehouse), (items, "catalog", catalog),
                    (shortcuts, "create_table", link), (df, "apply", apply), (localgit, "settle", settle), (svc, "workspace_quota", lambda u: 3), (svc, "workspaces_created", lambda u: 0)):
        monkeypatch.setattr(o, n, v)
    r = run(b.make(U(), "p", "Sales", "abcdef1234", "Try", "b1"))
    assert made == ["Try", ("new", "sales_b1"), "Branched out from Sales as of abcdef12"] and linked == [("sales_b1", "dbo", "t", "sales.dbo.t")]
    assert b"sales_b1.dbo.t" in applied["queries/q.sql"] and b"lakehouse:sales_b1" in applied["queries/q.sql"] and "workspace.json" not in applied
    assert len(r["warnings"]) == 1 and "b.py" in r["warnings"][0] and "1 not" in b.summary(r) and "Check these" in b.summary(r)
    linked.clear()
    run(b.make(U(), "p", "Sales", "abcdef1234", "Try 2", "b2", "empty"))
    assert not linked
    made.clear()
    for pid, name, msg in (("q", "Try", "access"), ("p", " ", "name"), ("p", "sales", "already")):
        with pytest.raises(ApiError, match=msg):
            run(b.make(U(), pid, "Sales", "abcdef1234", name, "b3"))
    monkeypatch.setattr(svc, "workspaces_created", lambda u: 3)
    with pytest.raises(ApiError, match="more workspaces"):
        run(b.make(U(), "p", "Sales", "abcdef1234", "Try", "b3"))
    assert made == []
