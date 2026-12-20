"""The recycle bin."""
import asyncio
import json
import time

import pytest

from app import alerts, connections, db, folders, items, marks, pipelines as pl, realtime as rt, recycle, subs, triggers
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="ann", username="ann", name="", token="t")
run = asyncio.run


@pytest.fixture
def b(monkeypatch):
    db.init()
    for m in (pl, rt, items, connections, folders, marks, alerts, subs, triggers, recycle):
        m.init()
    for t in ("recycle", "queries", "item_folders", "folders", "item_marks", "pipelines", "report_subs", "lakehouses", "workspace_owners"):
        db.x(f"delete from {t}")

    async def nothing(*a, **k):
        return None
    yield recycle
    db.x("delete from recycle")


def q(pid="w", name="q"):
    return db.x("insert into queries (project_id,name,target,sql,created_by,updated_at) values (?,?,?,?,?,?)", pid, name, "lakehouse:lh", "select 1", "a", 1.0)


def test_a_query_comes_back_as_it_was(b):
    i = q()
    f = folders.create("w", None, "Reports")
    folders.place("w", f"query:{i}", f)
    marks.save("w", f"query:{i}", "promoted", "gold", "ann", False)
    before = db.q("select * from queries")
    run(items.delete(U, "w", f"query:{i}"))
    assert db.q("select * from queries") == [] and folders.placement("w") == {} and marks.all_for("w") == {}
    e, = b.list_for("w")
    assert (e["kind"], e["name"], e["by"]) == ("query", "q", "ann")
    with pytest.raises(ApiError):
        run(b.restore(U, "other", e["id"]))                    # not from another workspace
    run(b.restore(U, "w", e["id"]))
    assert db.q("select * from queries") == before and folders.placement("w") == {f"query:{i}": f}
    assert marks.get("w", f"query:{i}")["state"] == "promoted" and b.list_for("w") == []
    with pytest.raises(ApiError):
        run(b.restore(U, "w", e["id"]))


def test_a_pipeline_keeps_its_id_schedule_and_subscription(b, monkeypatch):
    gone = []

    async def outputs(pid, i=None):
        gone.append(i)
    monkeypatch.setattr(pl, "delete_outputs", outputs)
    i = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at,settings) values (?,?,?,?,?,?,?)", "w", "n",
             json.dumps([{"kind": "wait", "value": "1"}]), "0 5 * * *", "ann", 1.0, "{}")
    db.x("insert into report_subs (pipeline_id, project_id, owner_sub) values (?,?,?)", i, "w", "ann")
    before = db.q("select * from pipelines")
    run(b.pipeline("w", i, U))
    assert db.q("select * from pipelines") == [] and db.q("select * from report_subs") == [] and gone == []
    e, = b.list_for("w")
    assert e["kind"] == "subscription"
    run(b.restore(U, "w", e["id"]))
    assert db.q("select * from pipelines") == before and db.q("select owner_sub from report_subs")[0]["owner_sub"] == "ann"
    run(b.pipeline("w", i, U))
    run(b.purge("w", b.list_for("w")[0]["id"], U))
    assert gone == [i] and b.list_for("w") == []


def test_expiry(b, monkeypatch):
    from app import services as svc

    async def ops():
        return U
    monkeypatch.setattr(svc, "_ops", ops)
    for n in ("old", "new"):
        run(items.delete(U, "w", f"query:{q(name=n)}"))
    db.x("update recycle set at=? where name='old'", time.time() - 8 * 86400)
    assert run(b.expire()) == 1 and [e["name"] for e in b.list_for("w")] == ["new"]

    async def broken(*a):
        raise ApiError("no")
    monkeypatch.setattr(b, "_purge", broken)
    assert run(b.expire(time.time() + 30 * 86400)) == 0 and b.list_for("w")[0]["error"] == "no"


def test_after_a_restore_the_bin_keeps_what_it_had_for_a_day(b, monkeypatch):
    import os
    from app import config, services as svc

    async def ops():
        return U
    monkeypatch.setattr(svc, "_ops", ops)
    run(items.delete(U, "w", f"query:{q(name='purged by mistake')}"))
    db.x("update recycle set at=? where name='purged by mistake'", time.time() - 9 * 86400)
    marker = os.path.join(os.path.dirname(config.DB_PATH), "restored-at")
    with open(marker, "w") as f:
        f.write(f"{int(time.time())}\n")                     # (scripts/restore.sh, just now)
    try:
        assert run(b.expire()) == 0 and [e["name"] for e in b.list_for("w")] == ["purged by mistake"]
        assert run(b.expire(time.time() + 2 * 86400)) == 1 and b.list_for("w") == []     # (a day on: the bin's own days again)
    finally:
        os.remove(marker)


def test_a_deleted_workspace_is_hidden_and_runs_nothing(b, monkeypatch):
    from app import services as svc
    b.add("w", "workspace", "workspace:", "W", {"lakehouses": [{"catalog": "lh_x"}], "owner": []}, U)
    db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at,settings) values (?,?,?,?,?,?,?)", "w", "n", "[]", None, "ann", 1.0, "{}")

    async def lk(*a, **k):
        return {"projects": [{"project-id": "w", "project-name": "W"}, {"project-id": "x", "project-name": "X"}]}
    monkeypatch.setattr(svc, "lk", lk)
    svc.forget_access()
    assert [w["project-id"] for w in run(svc.workspaces(U))] == ["x"]
    svc.forget_access()
    assert pl.all_specs() == [] and b.lakehouse_taken("lh_x") and not b.lakehouse_taken("lh_y")
    with pytest.raises(ApiError, match="deleted"):
        pl.launch_spec({"project_id": "w", "id": 1, "steps": [], "name": "n"}, "manual", "a")
    assert b.list_for("w") == []                               # (it isn't an item of its own bin)


def test_another_workspaces_lakehouse_stays(b, monkeypatch):
    from app import services as svc
    db.x("insert into lakehouses values (?,?,?,?,?,?)", "theirs", "other", "wid-other", "theirs", "x", 0)
    dropped = []

    async def lk(*a, **k):
        return {"warehouses": [{"id": "mine"}]}

    async def purge(*a):
        dropped.append(a)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(svc, "purge_lakehouse", purge)
    for wid in ("wid-other", "unknown"):
        with pytest.raises(ApiError, match="No such lakehouse"):
            run(b.lakehouse(U, "w", wid))
    assert dropped == [] and db.q("select 1 from lakehouses where catalog='theirs'")


def test_a_restore_that_fails_half_way_loses_nothing(b, monkeypatch):
    from app import services as svc
    row = {"catalog": "lh_r", "project_id": "w", "warehouse_id": "wr", "warehouse_name": "lh_r", "created_by": "x", "created_at": 0}
    b.add("w", "lakehouse", "lakehouse:lh_r", "lh_r", {"row": row}, U)
    broken, purged = [1], []

    async def lk(*a, **k):
        return {}

    async def endpoint(*a):
        if broken:
            raise ApiError("Trino is down")

    async def purge(*a):
        purged.append(a)

    async def nothing(*a, **k):
        return None

    async def access(*a):
        return True, True
    from app import nbstore
    monkeypatch.setattr(nbstore, "access", access)
    for k, f in (("lk", lk), ("create_sql_endpoint", endpoint), ("purge_lakehouse", purge)):
        monkeypatch.setattr(svc, k, f)
    monkeypatch.setattr(b, "_after_lakehouses", nothing)
    e, = b.list_for("w")
    with pytest.raises(ApiError, match="Trino"):
        run(b.restore(U, "w", e["id"]))
    assert db.q("select 1 from lakehouses where catalog='lh_r'") == [] and len(b.list_for("w")) == 1
    broken.clear()
    run(b.restore(U, "w", e["id"]))
    assert db.q("select 1 from lakehouses where catalog='lh_r'") and b.list_for("w") == []
    b.add("w", "lakehouse", "lakehouse:lh_r", "lh_r", {"row": row}, U)                  # (an entry left behind although it's back)
    run(b.purge("w", b.list_for("w")[0]["id"], U))
    assert purged == [] and b.list_for("w") == [] and db.q("select 1 from lakehouses where catalog='lh_r'")
    db.x("delete from lakehouses")


def test_a_report_linked_again_is_not_deleted(b, monkeypatch):
    from app import reports as rpt
    gone = []

    async def purge(*a):
        gone.append(a)
    monkeypatch.setattr(rpt, "purge", purge)
    rep = {"project_id": "w", "dashboard_id": 12, "title": "R", "created_by": "x", "created_at": 0}
    b.add("w", "report", "report:12", "R", {"rows": {"reports": [rep]}, "published": True}, U)
    with pytest.raises(ApiError, match="recycle bin"):
        rpt.link("w", 12, "R", U)
    db.x("insert into reports (project_id, dashboard_id, title) values ('x', 12, 'R')")
    run(b.purge("w", b.list_for("w")[0]["id"], U))
    assert gone == [] and b.list_for("w") == []
    db.x("delete from reports")
