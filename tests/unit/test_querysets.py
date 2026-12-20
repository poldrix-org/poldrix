"""KQL querysets (querysets.py): tabs in a saved eventhouse query, run one or all, results as charts."""
import asyncio
import datetime as dt

import pytest

from app import db, items as itm, querysets as qs
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="ann", name="", token="t")


def test_tabs_in_the_text():
    text = qs.text([{"name": "Errors  per minute", "sql": "SELECT 1;"}, {"name": "", "sql": " SELECT 2 "}])
    assert text == "-- tab: Errors per minute\nSELECT 1;\n\n-- tab: Query 2\nSELECT 2\n"
    assert qs.tabs(text) == [{"name": "Errors per minute", "sql": "SELECT 1;"}, {"name": "Query 2", "sql": "SELECT 2"}]
    assert qs.tabs("SELECT 0\n-- TAB: b\nSELECT 1") == [{"name": "Query 1", "sql": "SELECT 0"}, {"name": "b", "sql": "SELECT 1"}]
    assert qs.is_set({"target": "eventhouse", "sql": text}) and not qs.is_set({"target": "lakehouse:x", "sql": text}) \
        and not qs.is_set({"target": "eventhouse", "sql": "SELECT 1 -- tab: no"})
    assert qs.pick(text, 2)["sql"] == "SELECT 2" and qs.pick(text, "errors PER minute")["sql"] == "SELECT 1;"
    for bad, msg in (([], "1 to 20"), ([{"name": "a"}, {"name": "A"}], "Two tabs"), ([{"name": "a", "sql": "x\n-- tab: y"}], "another tab"), (["x"], "name, sql")):
        with pytest.raises(ApiError, match=msg):
            qs.text(bad)
    with pytest.raises(ApiError, match="No tab"):
        qs.pick(text, "nope")


def test_charts():
    t0 = dt.datetime(2026, 11, 29, 10, 0)
    line = qs.chart(["minute", "errors", "note"], [[t0 + dt.timedelta(minutes=k), k * 2, "x"] for k in (2, 0, 1)])
    assert line["kind"] == "line" and [s["name"] for s in line["series"]] == ["errors"] and line["max"] == 4
    assert line["series"][0]["points"].split()[0] == "4.0,196.0" and line["first"].startswith("2026-11-29 10:00")
    bar = qs.chart(["device", "n", "avg"], [["a", 3, 1.5], ["b", 1, None]])
    assert bar["kind"] == "bar" and len(bar["series"]) == 2 and bar["series"][0]["bars"][0]["label"] == "a: 3"
    assert qs.chart(["a"], [[1]]) is None and qs.chart(["a", "b"], [["x", "y"]]) is None and qs.chart(["a", "b"], []) is None


def test_mcp_saves_and_runs_tabs(monkeypatch):
    from app import mcp_server as m, nbstore
    itm.init()
    db.x("delete from queries")

    async def writer(workspace):
        return {"project-id": "w"}

    async def access(user, pid):
        return True, True
    ran = []

    async def run_query(user, pid, target, sql, can_write):
        ran.append((target, sql))
        if "boom" in sql:
            raise ApiError("no such table boom")
        return ["n"], [(len(ran),)]
    monkeypatch.setattr(m, "_writer", writer)
    monkeypatch.setattr(m, "_ws", writer)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(itm, "run_query", run_query)
    with m.acting_as(U):
        got = asyncio.run(m.save_query("ws", "Live", eventhouse=True, tabs=[{"name": "A", "sql": "SELECT 1;"}, {"name": "B", "sql": "SELECT * FROM boom"}]))
        assert got["tabs"] == ["A", "B"]
        all_ = asyncio.run(m.run_saved_query("ws", "Live"))
        assert all_["queryset"] and all_["tabs"][0]["tab"] == "A" and all_["tabs"][0]["rows"] == [[1]] and "boom" in all_["tabs"][1]["error"]
        assert ran[0] == ("eventhouse", "SELECT 1")                                     # (one statement, without its ;)
        one = asyncio.run(m.run_saved_query("ws", got["query_id"], tab="a"))
        assert one["tab"] == "A" and "tabs" not in one
        with pytest.raises(Exception, match="eventhouse=true"):
            asyncio.run(m.save_query("ws", "x", lakehouse="lh", tabs=[{"name": "a", "sql": "SELECT 1"}]))
        with pytest.raises(Exception, match="give the sql"):
            asyncio.run(m.save_query("ws", "x", lakehouse="lh"))
