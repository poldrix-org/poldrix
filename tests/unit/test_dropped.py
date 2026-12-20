"""Dropped tables."""
import asyncio

import pytest

from app import db, dropped, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="")
run = asyncio.run


@pytest.fixture
def lk(monkeypatch):
    db.init()
    db.x("delete from lakehouses")
    db.x("insert into lakehouses values (?,?,?,?,?,?)", "lh", "w", "wh1", "lh", "x", 0)
    calls = []
    tab = lambda i, n: {"id": i, "name": n, "namespace": ["dbo"], "typ": "table", "deleted-at": "2026-11-24T10:00:00Z", "expiration-date": "2026-12-01T10:00:00Z"}

    async def fake(user, method, path, project=None, **k):
        calls.append((method, path, k.get("json")))
        if path.endswith("deleted-tabulars"):
            return {"tabulars": [tab("t1", "orders"), tab("t2", "_upsert_7_1797000000_0a1b2c3d"), tab("t3", "_upsert_mine")], "next-page-token": None}
        if path.endswith("undrop") and k["json"]["targets"][0]["id"] == "clash":
            raise ApiError("409 Tabular with the same name already exists in the namespace")
        if path.endswith("task/list"):
            return {"tasks": [{"task-id": "k1", "entity": {"type": "table", "table-id": "t1"}, "entity-name": ["dbo", "orders"]},
                              {"task-id": "k2", "entity": {"type": "table", "table-id": "t2"}, "entity-name": ["dbo", "_upsert_7_1797000000_0a1b2c3d"]},
                              {"task-id": "k3", "entity": {"type": "table", "table-id": "t3"}, "entity-name": ["dbo", "_upsert_mine"]}]}
        if method == "GET":
            return {"delete-profile": {"type": "hard"}}

    async def ops():
        return U

    async def grants(*a):
        pass
    monkeypatch.setattr(svc, "lk", fake)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "ensure_grants", grants)
    yield calls
    db.x("delete from lakehouses")


def test_listing_restoring_and_purging(lk):
    t, mine = run(dropped.list_for(U, "w"))
    assert mine["name"] == "_upsert_mine"                    # (a person's own table of that name: listed like any other)
    assert (t["lakehouse"], t["schema"], t["name"], t["expires"] - t["at"]) == ("lh", "dbo", "orders", 7 * 86400)
    assert run(dropped.list_for(U, "other")) == []
    assert run(dropped.restore(U, "w", "t1")) == "lh.dbo.orders" and lk[-1][2] == {"targets": [{"type": "table", "id": "t1"}]}
    for bad in (("other", "t1"), ("w", "t9"), ("w", "t2")):
        with pytest.raises(ApiError):
            run(dropped.restore(U, *bad))
    run(dropped.purge(U, "w", "t1"))
    assert lk[-1][2] == {"action": {"action-type": "run-now"}, "task-ids": ["k1"]}


def test_soft_delete_everywhere_and_no_leftovers_of_upserts(lk):
    assert run(dropped.enable_all()) == 1 and lk[-1][2] == {"delete-profile": dropped.PROFILE}
    assert run(dropped.sweep()) == 1 and lk[-1][2]["task-ids"] == ["k2"]
    run(dropped.purge_all(U, "w", "wh1"))
    assert lk[-1][2]["task-ids"] == ["k1", "k2", "k3"] and any(c[2] == {"delete-profile": {"type": "hard"}} for c in lk)
