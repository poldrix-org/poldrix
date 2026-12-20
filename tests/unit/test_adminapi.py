"""Admin APIs: every workspace, its items, the scanner (platform admins, read-only)."""
import asyncio
import json

import pytest

from app import adminapi, agents, db, datagov, folders, items as itm, marks, mcp_server as m, nbstore, recycle, semantic, services as svc, sharing
from app.auth import User
from app.services import ApiError

run = asyncio.run


class _Admin(User):
    @property
    def kind(self):
        return "admin"


ADMIN = _Admin(sid="", sub="a", username="admin", name="", token="")
PERSON = User(sid="", sub="p", username="person", name="", token="")


@pytest.fixture
def platform(monkeypatch):
    db.init(); folders.init(); marks.init(); recycle.init(); sharing.init(); agents.init(); semantic.init(); datagov.init()
    from app import connections, itemshares, lakeviews, maintenance, openlineage, privatedata, shortcuts, tablesecurity
    for x in (itemshares, lakeviews, maintenance, privatedata, shortcuts, tablesecurity):
        x.init()
    with db.conn() as c:
        c.executescript(openlineage.SCHEMA)
    if hasattr(connections, "init"):
        connections.init()
    for t in ("table_shares", "agents", "semantic_models"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('lh_a', 'lh_b')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('lh_a', 'A', 'wa'), ('lh_b', 'B', 'wb')")
    wss = [{"project-id": "B", "project-name": "Beta"}, {"project-id": "A", "project-name": "alpha"}, {"project-id": "C", "project-name": "Gamma"}]

    async def lk(user, method, path, *a, **k):
        assert path == "/project-list" and user.sub == "poldrix-ops"
        return {"projects": wss}

    async def ops():
        return User(sid="", sub="poldrix-ops", username="poldrix-ops", name="", token="")

    async def roles(user, pid):
        return {"A": {"oidc~p": "admin", "oidc~q": "viewer"}}.get(pid, {})

    async def workspace_items(user, pid, name=""):
        return [{"type": "notebook", "name": f"nb_{pid}", "ref": f"notebook:nb_{pid}.ipynb", "url": f"/w/{pid}/nb"},
                {"type": "shortcut", "name": "s", "hidden": True}]

    async def files(pid):
        return []

    async def people_():
        return {}
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "roles", roles)
    monkeypatch.setattr(itm, "workspace_items", workspace_items)
    monkeypatch.setattr(itm, "counts", lambda pid, n=None: ["1 lakehouse"])
    monkeypatch.setattr(nbstore, "list_files", files)
    monkeypatch.setattr(adminapi, "_people", people_)
    monkeypatch.setattr(recycle, "workspaces", lambda: {"C"})
    yield
    db.x("delete from lakehouses where catalog in ('lh_a', 'lh_b')")
    db.x("delete from table_shares")


def test_workspaces_paged(platform):
    r = run(adminapi.workspaces(0, 1))
    assert [w["name"] for w in r["workspaces"]] == ["alpha"] and r["total"] == 2 and r["next_offset"] == 1   # (deleted C left out)
    assert r["workspaces"][0]["members"] == 2 and r["workspaces"][0]["admins"] == 1 and r["workspaces"][0]["lakehouses"] == ["lh_a"]
    r = run(adminapi.workspaces(1, 1))
    assert [w["name"] for w in r["workspaces"]] == ["Beta"] and r["next_offset"] is None
    assert [w["id"] for w in run(adminapi.workspaces(search="bet"))["workspaces"]] == ["B"]


def test_items_paged(platform):
    r = run(adminapi.items(None, "", 0, 1))
    assert [i["name"] for i in r["items"]] == ["nb_A"] and r["next_offset"] == 1       # (shortcuts as one: hidden ones left out)
    r = run(adminapi.items(None, "", 1, 5))
    assert [i["name"] for i in r["items"]] == ["nb_B"] and r["next_offset"] is None
    assert run(adminapi.items("B", "notebook"))["items"][0]["workspace"] == "Beta"
    with pytest.raises(ApiError):
        run(adminapi.items("C"))


def test_scan(platform):
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id) values "
         "('A', 'lh_a', 'gold', 'sales', 'B', 'x', 0, 'wa', 't1')")
    r = run(adminapi.scan(["A", "beta", "nope"]))
    assert [w["id"] for w in r["workspaces"]] == ["A", "B"] and r["not_found"] == ["nope"]
    a = r["workspaces"][0]
    assert a["members"] == [{"id": "oidc~p", "email": None, "role": "admin"}, {"id": "oidc~q", "email": None, "role": "viewer"}]
    assert {"from": "lh_a.gold.sales", "to": "workspace:B", "via": "shared"} in a["lineage"]
    assert "lineage" not in run(adminapi.scan(["A"], lineage=False))["workspaces"][0]
    with pytest.raises(ApiError):
        run(adminapi.scan([]))
    with pytest.raises(ApiError):
        run(adminapi.scan([str(i) for i in range(101)]))


def test_platform_admins_only(platform, monkeypatch):
    for fn, kw in ((m.admin_list_workspaces, {}), (m.admin_list_items, {}), (m.admin_scan_workspaces, {"workspaces": ["A"]})):
        monkeypatch.setattr(m, "me", lambda: PERSON)
        with pytest.raises(m.ToolError, match="platform admins"):
            run(fn(**kw))
    monkeypatch.setattr(m, "me", lambda: ADMIN)
    seen = []
    monkeypatch.setattr(m.audit, "record", lambda *a, **k: seen.append(a[3]))
    assert run(m.admin_scan_workspaces(workspaces=["A"]))["workspaces"][0]["name"] == "alpha"
    assert seen == ["Scanned workspaces (admin API)"]
