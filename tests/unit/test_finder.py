"""Search everywhere, favorites and what was opened last: only what somebody has access to."""
import asyncio
from types import SimpleNamespace as User

import pytest

from app import db, finder as f, items, overview

P, P2 = "00000000-0000-7000-8000-00000000000c", "00000000-0000-7000-8000-00000000000d"
A = User(sub="a", username="ann", name="Ann", token="", kind="admin")
B = User(sub="b", username="bob", name="Bob", token="", kind="member")
run = asyncio.run


@pytest.fixture
def w(monkeypatch):
    f.init()
    db.x("delete from item_stars")
    db.x("delete from item_opens")
    monkeypatch.setattr(f, "_index", {})
    monkeypatch.setattr(f, "_last", 0)
    st = {"a": [P, P2], "b": [P2], "built": 0}
    names = {P: "Sales", P2: "Team"}

    async def mine(user):
        return [{"pid": p, "name": names[p], "write": True} for p in st[user.sub]]

    async def its(user, pid, name=""):
        st["built"] += 1
        if pid == P:
            return [{"type": "notebook", "name": "Load orders", "url": f"/w/{P}/nb/Load orders.ipynb"}, {"type": "pipeline", "name": "Nightly", "url": f"/w/{P}/pipelines/7"}, {"type": "lakehouse", "name": "x", "url": None}]
        return [{"type": "query", "name": "reorder <b>", "url": f"/w/{P2}/queries/3"}]

    async def catalog(user):
        return [{"workspace": names[p], "pid": p, "lakehouse": "lh", "endpoint": "lh", "schema": "dbo", "name": "orders & more", "kind": "table"} for p in st[user.sub] if p == P]
    monkeypatch.setattr(overview, "mine", mine)
    monkeypatch.setattr(items, "workspace_items", its)
    monkeypatch.setattr(items, "catalog", catalog)
    return st


def names(u, q):
    return [r["name"] for r in run(f.search(u, q))]


def test_search(w):
    assert names(A, "order") == ["orders & more", "Load orders", "reorder <b>"]
    assert names(B, "order") == ["reorder <b>"]
    assert names(A, "load sales") == ["Load orders"] and names(A, "pipeline night") == ["Nightly"] and names(A, "zzz") == []
    assert run(f.search(A, "orders & more"))[0]["url"] == f"/w/{P}/lh/lh?schema=dbo&table=orders%20%26%20more"
    assert "Audit log" in names(A, "audit") and "Audit log" not in names(B, "audit") and "Catalog" in names(B, "catal")
    assert [r["where"] for r in run(f.search(B, "settings"))] == ["Team"]
    assert names(A, "") == []


def test_somebody_who_left_sees_nothing_of_it(w):
    assert names(A, "nightly") == ["Nightly"]
    assert run(f.star(A, f"/w/{P}/pipelines/7", True)) and run(f.home(A))["stars"]
    w["a"] = [P2]
    assert names(A, "nightly") == [] and run(f.home(A)) == {"stars": []}


def test_the_index_is_kept_for_a_minute(w):
    names(A, "x")
    n = w["built"]
    names(A, "y")
    assert w["built"] == n
    f._index["a"] = (f._index["a"][0] - 10, f._index["a"][1])
    names(A, "orders")
    assert w["built"] == n
    names(A, "made just now")                                               # nothing there: looked again, once
    assert w["built"] > n
    n = w["built"]
    names(A, "made just now")
    assert w["built"] == n


def test_a_change_is_seen_at_once(w):
    names(A, "orders")
    n = w["built"]
    f.changed()
    names(A, "orders")
    assert w["built"] > n


def test_stars_and_opened(w):
    nb = f"/w/{P}/nb/Load%20orders.ipynb"
    f.opened("a", nb)
    for no in ("/", f"/w/{P}", f"/w/{P}/pipelines/new", f"/w/{P}/settings", "/w/x/nb/y", f"/w/{P}/nb/a/versions"):
        f.opened("a", no)
    assert list(f.opened_urls("a")) == [f"/w/{P}/nb/Load orders.ipynb"]
    assert names(A, "") == ["Load orders"]
    assert run(f.star(A, nb, True)) and not run(f.star(B, nb, True)) and not run(f.star(A, "https://evil.example/", True)) and not run(f.star(A, f"/w/{P}/nb/gone.ipynb", True))
    h = run(f.home(A))
    assert [r["name"] for r in h["stars"]] == ["Load orders"] and "opens" not in h and run(f.home(B)) == {"stars": []}
    f.renamed(P, "notebook:Load orders.ipynb", "notebook:New.ipynb")
    assert list(f.starred_urls("a")) == [f"/w/{P}/nb/New.ipynb"]
    for i in range(60):
        f.opened("a", f"/w/{P}/pipelines/{i}")
    assert len(f.opened_urls("a")) == f.KEEP
    f.forget_workspace(P)
    assert not f.starred_urls("a") and not f.opened_urls("a")
    assert run(f.star(A, nb, False)) is False


def test_every_type_is_in_one_group():
    flat = [t for ts in items.GROUPS.values() for t in ts]
    assert sorted(flat) == sorted(items.TYPES) and len(flat) == len(set(flat))
