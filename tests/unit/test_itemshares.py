"""Semantic models and reports shared with other workspaces (itemshares.py): read-only there, Superset roles follow."""
import asyncio
from types import SimpleNamespace

import pytest

from app import db, itemshares as ish, reports, semantic, services as svc
from app.services import ApiError

run = asyncio.run
ANN = SimpleNamespace(sub="a", username="ann")


@pytest.fixture
def two(monkeypatch):
    from app import recycle
    db.init(); semantic.init(); ish.init(); recycle.init()
    db.x("delete from item_shares"); db.x("delete from semantic_models where project_id in ('w1','w2')")
    db.x("insert into semantic_models (project_id, name, definition, updated_at) values ('w1', 'sales', ?, 0)",
         '{"tables": [{"name": "o", "table": "lh1.gold.orders"}], "relationships": [], "dimensions": [], "measures": []}')
    mid = db.q("select id from semantic_models where project_id='w1' and name='sales'")[0]["id"]

    async def wss(user):
        return [{"project-id": "w1", "project-name": "Sales"}, {"project-id": "w2", "project-name": "Finance"}]

    async def require(user, pid, what, doing):
        if pid != "w1":
            raise ApiError("admins only")
    synced = []

    async def sync(pids=None):
        synced.append(pids)
        return True
    monkeypatch.setattr(svc, "workspaces", wss)
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(reports, "sync_workspaces", sync)
    return mid, synced


def test_a_shared_model_is_read_only_there(two):
    mid, _ = two
    with pytest.raises(ApiError):
        semantic.readable("w2", mid)                                         # not shared yet
    r = run(ish.share(ANN, "w1", "model", mid, "w2"))
    assert r["with"] == "Finance"
    x = semantic.readable("w2", mid)
    assert x["shared_from"] == "w1" and x["name"] == "sales"
    with pytest.raises(ApiError):
        semantic.get("w2", mid)                                              # (writes go through get: never to a shared one)
    assert [m["name"] for m in semantic.list_for("w2")] == [] and [m.get("shared_from") for m in semantic.list_for("w2", shared=True)] == ["w1"]
    for bad, says in [(("w1", "model", mid, "w1"), "already"), (("w1", "model", mid, "w9"), "you're in"), (("w2", "model", mid, "w1"), "isn't an item"),
                      (("w1", "thing", mid, "w2"), "model or a report")]:
        with pytest.raises(ApiError, match=says):
            run(ish.share(ANN, *bad))
    run(ish.unshare(ANN, "w1", ish.of_item("model", mid)[0]["id"]))
    with pytest.raises(ApiError):
        semantic.readable("w2", mid)


def test_a_shared_reports_dashboard_gets_the_other_role(two):
    _, synced = two
    db.x("delete from reports where dashboard_id=77")
    db.x("insert into reports (project_id, dashboard_id, title, created_by, created_at) values ('w1', 77, 'Revenue', 'ann', 0)")
    run(ish.share(ANN, "w1", "report", 77, "w2"))
    assert synced[-1] == {"w1"} and ish.dashboard_roles("w1") == {"77": ["w2"]}
    assert reports._workspace_entry("w1")["shared"] == {"77": ["w2"]}
    assert ish.is_shared("report", 77, "w2") and not ish.is_shared("report", 77, "w3")
    ish.forget_workspace("w2")
    assert ish.dashboard_roles("w1") == {}


def test_which_tables_they_cant_read(two, monkeypatch):
    from app import lakefiles, sharing
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh1": "w1", "lh2": "w2"}.get(c))
    monkeypatch.setattr(sharing, "shared_with", lambda pid: [{"catalog": "lh1", "schema_name": "gold", "table_name": "customers"}])
    out = run(ish.unreadable_tables(ANN, ["lh1.gold.orders", "lh1.gold.Customers", "lh2.x.y", "bad"], "w2"))
    assert out == ["lh1.gold.orders"]


def test_a_shortcut_is_its_owners_to_share(two, monkeypatch):
    """A table shortcut points at another workspace's table: the warning names its owner (who decides who reads it) and says
    whether the other workspace can read the source already (then the chart or model should read it there)."""
    from app import lakefiles, sharing, shortcuts
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh1": "w1", "wh": "w3"}.get(c))
    shared_with = {"w2": [], "w4": [{"catalog": "wh", "schema_name": "warehouse", "table_name": "quarantine"}]}
    monkeypatch.setattr(sharing, "shared_with", lambda pid: shared_with.get(pid, []))
    monkeypatch.setattr(shortcuts, "get", lambda cat, kind, path: {"source": {"table": "wh.warehouse.quarantine"}}
                        if (cat, kind, path) == ("lh1", "table", "warehouse.quarantine") else None)
    tables = ["lh1.gold.orders", "lh1.warehouse.quarantine"]
    assert run(ish.unreadable_details(ANN, tables, "w2")) == [
        {"table": "lh1.gold.orders"},
        {"table": "lh1.warehouse.quarantine", "source": "wh.warehouse.quarantine", "owner_pid": "w3", "source_readable": False}]
    # the owner shared its table with w4: they can read it there, just not through w1's shortcut
    assert run(ish.unreadable_details(ANN, tables, "w4"))[1]["source_readable"] is True
    # the owner itself reads its own table
    assert run(ish.unreadable_details(ANN, ["lh1.warehouse.quarantine"], "w3"))[0]["source_readable"] is True
