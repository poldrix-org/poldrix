"""The lakehouse SQL editor runs only for a member of the workspace, on one of the workspace's own lakehouses: the
same check as the editor's history and the other SQL targets."""
import asyncio
from types import SimpleNamespace

import pytest

from app import lakefiles, services as svc
from app.services import ApiError, Forbidden
from app.web import queries


class _Request:
    async def form(self):
        return {}


@pytest.fixture
def ran(monkeypatch):
    calls = []

    async def workspaces(user):
        return [{"project-id": "p1"}]

    async def in_workspace(user, pid):
        return pid == "p1"

    async def run_sql(*a, **k):
        calls.append(a)
        return [], []
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "in_workspace", in_workspace)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(lakefiles, "project_of", lambda catalog: {"sales": "p1", "hr": "p2"}.get(catalog))
    return calls


USER = SimpleNamespace(sub="u1", kind="creator", lakekeeper_id="oidc~u1", groups=[])


def test_not_a_member(ran):
    with pytest.raises(Forbidden):
        asyncio.run(queries.sql(_Request(), "p2", "hr", "select * from people", USER))
    assert ran == []


def test_another_workspaces_lakehouse_through_mine(ran):
    with pytest.raises(ApiError, match="Not a lakehouse of this workspace"):
        asyncio.run(queries.sql(_Request(), "p1", "hr", "select * from people", USER))
    assert ran == []
