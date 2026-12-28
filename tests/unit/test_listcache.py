"""Lists kept for a moment (listcache.py): per person, emptied by every change made in Studio, never keeping what's incomplete."""
import asyncio

import pytest

from app import items, listcache, services as svc
from app.auth import User

ANN, BOB = (User(sid="", sub=s, username=s, name=s, token="t") for s in ("u-ann", "u-bob"))


@pytest.fixture(autouse=True)
def empty():
    listcache.forget()
    yield
    listcache.forget()


@pytest.fixture
def engine(monkeypatch):
    st = {"asked": 0, "tables": [("gold", "orders", "BASE TABLE")]}

    async def run_sql(user, sql, *a, **k):
        st["asked"] += 1
        return [], [("gold",)] if sql.startswith("SHOW") else list(st["tables"])
    monkeypatch.setattr(svc, "run_sql", run_sql)
    return st


def test_a_list_is_kept_for_the_person_who_asked_and_can_be_changed_by_its_reader(engine):
    async def go():
        first = await svc.explore_shown(ANN, "lh")
        first[0]["tables"][0]["name"] = "changed by the page"
        assert (await svc.explore_shown(ANN, "lh"))[0]["tables"][0]["name"] == "orders" and engine["asked"] == 2
        await svc.explore_shown(BOB, "lh")                 # (asked as Bob: he may see other tables)
        await svc.explore_shown(ANN, "other")
        assert engine["asked"] == 6
        await svc.explore(ANN, "lh")                       # (what decides something always asks)
        assert engine["asked"] == 8
    asyncio.run(go())


def test_it_ends_by_itself_and_with_every_change(engine, monkeypatch):
    async def go():
        await svc.explore_shown(ANN, "lh")
        svc.forget_access()
        await svc.explore_shown(ANN, "lh")
        assert engine["asked"] == 4
        now = listcache.time.monotonic()
        monkeypatch.setattr(listcache.time, "monotonic", lambda: now + listcache.LISTS + 1)
        await svc.explore_shown(ANN, "lh")
        assert engine["asked"] == 6
    asyncio.run(go())


def test_an_answer_that_was_under_way_during_a_change_isnt_kept():
    async def go():
        async def ask():
            listcache.forget()
            return ["old"]

        async def new():
            return ["new"]
        assert await listcache.kept(("k",), 30, ask) == ["old"]
        assert await listcache.kept(("k",), 30, new) == ["new"]
    asyncio.run(go())


def test_nothing_listed_isnt_kept(engine):
    engine["tables"] = []

    async def go():
        assert [s["tables"] for s in await svc.explore_shown(ANN, "lh")] == [[]]
        engine["tables"] = [("gold", "orders", "BASE TABLE")]
        assert (await svc.explore_shown(ANN, "lh"))[0]["tables"]
    asyncio.run(go())


@pytest.mark.parametrize("error, kept", [("GET /x: 403 no", True), ("GET /x: 503 busy", False)])
def test_a_catalog_that_misses_a_lakehouse_for_now_isnt_kept(monkeypatch, error, kept):
    st = {"n": 0}

    async def workspaces(user):
        st["n"] += 1
        return [{"project-id": "p", "project-name": "P"}]

    async def lakehouses(user, pid):
        raise svc.ApiError(error)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "lakehouses", lakehouses)

    async def go():
        await items.catalog_shown(ANN)
        await items.catalog_shown(ANN)
        assert st["n"] == (1 if kept else 2)
    asyncio.run(go())


@pytest.mark.parametrize("sql, ends", [("create table a.b as select 1", True), ("ALTER TABLE x RENAME TO y", True), ("drop view v", True), ("select 1", False)])
def test_statements_that_change_tables_end_it(sql, ends, monkeypatch):
    class Cur:
        description = []

        def execute(self, q): ...
        def fetchmany(self, n): return []

    class Conn:
        def cursor(self): return Cur()
        def close(self): ...
    monkeypatch.setattr(svc.trino.dbapi, "connect", lambda **k: Conn())
    before = listcache._turn
    svc._run_sql("t", sql, None, None, 10)
    assert (listcache._turn != before) is ends


@pytest.mark.parametrize("method, path, ends", [("POST", "/warehouse", True), ("DELETE", "/warehouse/w", True), ("POST", "/warehouse/w/task/list", False), ("GET", "/project", False)])
def test_a_change_in_lakekeeper_ends_it_and_a_question_doesnt(method, path, ends, monkeypatch):
    class Client:
        async def request(self, *a, **k):
            return type("R", (), {"status_code": 200, "content": b""})()
    monkeypatch.setattr(svc, "shared_client", lambda: Client())
    before = listcache._turn
    asyncio.run(svc.lk(ANN, method, path))
    assert (listcache._turn != before) is ends


@pytest.mark.parametrize("method, path, ends", [("POST", "/w/p/items", True), ("GET", "/w/p", False), ("POST", "/mcp", False),
                                                ("POST", "/recent/gone", False), ("POST", "/api/v1/trino-events", False), ("POST", "/api/v1/pipelines/runs/r1/log", False),
                                                ("POST", "/w/p/sql-explain", False), ("POST", "/w/p/lh/c/sql", True), ("POST", "/w/p/lh/c/new-table", True),
                                                ("POST", "/w/p/items/rename", True), ("POST", "/w/p/agents", True), ("DELETE", "/w/p/x", True)])
def test_a_change_through_studio_ends_it(method, path, ends):
    from app.web.middleware import Guard

    async def app(scope, receive, send): ...
    before = listcache._turn
    asyncio.run(Guard(app)({"type": "http", "method": method, "path": path, "headers": []}, None, None))
    assert (listcache._turn != before) is ends
