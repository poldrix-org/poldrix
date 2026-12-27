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


def test_the_files_beside_sql_on_files_come_with_a_first_query_and_only_what_the_person_may_see(ran, monkeypatch):
    from app import dataroles, shortcuts
    from app.web import lakehouse as lh
    scope, odd = {"v": None}, "jan's.csv"
    names = [odd]

    async def resolve(user, pid, catalog, path):
        return "p2", "hr", "exports"                          # (the folder is a shortcut to another lakehouse's)

    async def listing(pid, catalog, folder=""):
        assert (pid, catalog, folder) == ("p2", "hr", "exports")
        return [{"name": "deep", "path": "exports/deep", "dir": True}, *({"name": n, "path": f"exports/{n}", "dir": False} for n in names)]

    async def files_scope(user, pid, catalog):
        return scope["v"] if catalog == "hr" else None
    monkeypatch.setattr(shortcuts, "resolve", resolve)
    monkeypatch.setattr(shortcuts, "decorate", lambda c, path, entries, listed_from=None: entries)
    monkeypatch.setattr(lakefiles, "listing", listing)
    monkeypatch.setattr(dataroles, "files_scope", files_scope)
    monkeypatch.setattr(lh, "_part", lambda request, name, user, **k: k)
    got = asyncio.run(lh.files_sql_list(None, "p1", "sales", "from_hr", USER))["entries"]
    assert [e["path"] for e in got] == ["from_hr/deep", "from_hr/jan's.csv"]          # as this lakehouse names them
    assert got[1]["quoted"] == "'Files/from_hr/jan''s.csv'" and "read_csv('Files/from_hr/jan''s.csv'" in got[1]["example"]
    scope["v"] = ["Files/exports/deep/"]
    refused = asyncio.run(lh.files_sql_list(None, "p1", "sales", "from_hr", USER))    # (a name the folder rules can't judge: nothing at all)
    assert refused["entries"] == [] and refused["error"]
    names[:] = ["feb.csv"]
    assert [e["name"] for e in asyncio.run(lh.files_sql_list(None, "p1", "sales", "from_hr", USER))["entries"]] == ["deep"]
    with pytest.raises(ApiError, match="Not a lakehouse of this workspace"):
        asyncio.run(lh.files_sql_list(None, "p1", "hr", "", USER))
