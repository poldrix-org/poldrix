"""Monitor shows the runs of the workspaces a person belongs to; a workspace they see only through a table shared with
them isn't theirs to watch: its runs, failures and filters don't show (platform admins: every workspace)."""
import json
import time

import pytest

from app import approvals, db, jobs, monitor as _mon, tours
from app.auth import User

jobs.init()
_mon.init()
approvals.init()
tours.init()

ME = User(sid="", sub="u-me", username="me", name="Me", token="")


@pytest.fixture
def client(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, monitor as mon, nbstore, runs as rq, services as svc
    from app.auth import current_user
    rq.init()
    db.x("delete from runs")
    ids = {}
    for pid, name in (("w-mine", "Ours Nightly"), ("w-shared", "Theirs Nightly")):
        ids[pid] = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at) values (?,?,?,?,?,?)",
                        pid, name, "[]", None, "x", 1.0)
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended) values (?,?,?,?,?,?,?,?)",
             f"run-{pid}", ids[pid], pid, "FAILURE", json.dumps({"poldrix/workspace": pid, "poldrix/pipeline": str(ids[pid])}),
             time.time() - 60, time.time() - 60, time.time() - 30)

    async def workspaces(user):
        return [{"project-id": "w-mine", "project-name": "Sales"}, {"project-id": "w-shared", "project-name": "Finance"}]

    async def mine(user):
        return [w for w in await workspaces(user) if w["project-id"] == "w-mine"]

    async def access(user, pid):
        return None, False
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "my_workspaces", mine)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    mon._badge.clear()
    main.app.dependency_overrides[current_user] = lambda: ME
    try:
        with TestClient(main.app) as c:                 # (its start makes every table)
            yield c
    finally:
        main.app.dependency_overrides.clear()
        db.x("delete from runs")
        for pid in ids.values():
            db.x("delete from pipelines where id=?", pid)


def test_monitor_hides_runs_of_workspaces_seen_only_through_a_share(client):
    html = client.get("/monitor?view=runs&range=24h").text
    assert "Ours Nightly" in html and "Theirs Nightly" not in html and "Finance" not in html
    html = client.get("/monitor?view=runs&ws=w-shared").text          # (asking for it shows nothing of it either)
    assert "Theirs Nightly" not in html


def test_the_failure_badge_counts_only_ones_own_workspaces():
    import asyncio
    from app import monitor as mon, runs as rq
    rq.init()
    mon._badge.clear()
    db.x("delete from runs")
    for pid in ("w-a", "w-b"):
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, ended) values (?,?,?,?,?,?,?)",
             f"f-{pid}", 1, pid, "FAILURE", "{}", time.time(), time.time())
    try:
        assert asyncio.run(mon.unseen_failures(User(sid="", sub="u-badge", username="b", name="", token=""), {"w-a": "A"})) == 1
    finally:
        db.x("delete from runs")
        mon._badge.clear()
