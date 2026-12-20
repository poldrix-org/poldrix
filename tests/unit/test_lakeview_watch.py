"""Lake views refreshed when what they read changes (lakeviews.watch_once)."""
import asyncio
import json

from app import db, lakefiles, lakeviews as lv, pipelines as pl

run = asyncio.run


def views():
    return [{"catalog": "lh", "schema": "silver", "name": "clean", "deps": [["lh", "bronze", "orders"]]},
            {"catalog": "lh", "schema": "gold", "name": "kpi", "deps": [["lh", "silver", "clean"]]},
            {"catalog": "lh", "schema": "gold", "name": "other", "deps": [["lh", "bronze", "people"]]}]


def test_downstream_follows_views_that_read_views():
    assert lv._downstream(views(), {"lh.bronze.orders"}) == [("lh", "gold", "kpi"), ("lh", "silver", "clean")]
    assert lv._downstream(views(), {"lh.bronze.people"}) == [("lh", "gold", "other")]
    assert lv._downstream(views(), set()) == []


def test_watch_refreshes_only_after_a_change(monkeypatch):
    db.init(); lv.init()
    db.x("delete from lake_view_watch")
    lv.set_on_change("lh", True, "ann")
    monkeypatch.setattr(lv, "list_for", lambda cat: views())
    snaps = {"lh.bronze.orders": 1, "lh.bronze.people": 7}

    async def snapshots(tables):
        return {".".join(t): snaps[".".join(t)] for t in tables}
    monkeypatch.setattr(lv, "_snapshots", snapshots)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w1")
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"})

    async def ident(pid):
        return "the identity"
    monkeypatch.setattr(pl, "identity_user", ident)
    done = []

    async def refresh(user, cat, names, trigger="manual"):
        done.append((user, cat, names, trigger))
        return {"status": "success", "views": []}
    monkeypatch.setattr(lv, "refresh", refresh)
    assert run(lv.watch_once()) == 0 and not done                      # (the first look only notes the snapshots)
    assert run(lv.watch_once()) == 0                                   # (nothing changed)
    snaps["lh.bronze.orders"] = 2
    assert run(lv.watch_once()) == 1
    assert done == [("the identity", "lh", [("lh", "gold", "kpi"), ("lh", "silver", "clean")], "change")]
    snaps["lh.bronze.people"] = 8
    assert run(lv.watch_once()) == 0                                   # (too soon after the last one: next round)
    db.x("update lake_view_watch set last=0")
    assert run(lv.watch_once()) == 1 and done[-1][2] == [("lh", "gold", "other")]
    lv.set_on_change("lh", False, "ann")
    snaps["lh.bronze.orders"] = 3
    db.x("update lake_view_watch set last=0")
    assert run(lv.watch_once()) == 0
    assert json.loads(db.q("select seen from lake_view_watch where catalog='lh'")[0]["seen"] or "null") is None
    db.x("delete from lake_view_watch")
