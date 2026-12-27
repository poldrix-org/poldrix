"""Scorecards: goals, states, their days, and as text."""
import asyncio
import datetime as dt
from zoneinfo import ZoneInfo

import pytest

from app import db, definitions, nbstore, pipelines as pl, quality, recycle, scorecards as sc, semantic, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run
MODEL = {"tables": [{"name": "s", "table": "lh.gold.s"}], "relationships": [], "dimensions": [], "measures": [{"name": "revenue", "table": "s", "expression": "sum(amount)"}], "views": []}
G = {"name": "Revenue", "model": "Sales", "measure": "revenue", "target": "100", "unit": "€"}
T = ("scorecards", "scorecard_values", "scorecard_mine", "semantic_models", "recycle")


@pytest.fixture
def w(monkeypatch):
    db.init()
    for m in (sc, semantic, recycle):
        m.init()
    for t in T:
        db.x(f"delete from {t}")
    import json
    st = {"write": True, "value": 95.0, "identity": {"x": 1}, "asked": []}
    st["model"] = db.x("insert into semantic_models (project_id, name, definition) values ('p', 'sales', ?)", json.dumps(MODEL))

    async def access(user, pid):
        return True, st["write"]

    async def ask(user, x, measures, by=(), filters=(), **k):
        st["asked"].append((user.token, measures, filters))
        if st["value"] == "fail":
            raise ApiError("Access Denied")
        return {"rows": [[st["value"]]]}

    async def token(pid):
        return {"access_token": "identity"}
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(semantic, "ask", ask)
    monkeypatch.setattr(pl, "identity", lambda pid: st["identity"])
    monkeypatch.setattr(pl, "identity_token", token)
    yield st
    for t in T:
        db.x(f"delete from {t}")


def test_goals(w):
    i = sc.save("p", None, "Sales", "", [G, {"name": "NPS", "target": 50, "direction": "higher", "due": "2026-12-31", "owner": "Ann"}], U)
    a = sc.get("p", i)["goals"]
    assert a[0]["model_id"] == w["model"] and a[0]["target"] == 100 and a[0]["margin"] == 10 and a[1]["model_id"] == 0
    for bad, msg in (({**G, "target": ""}, "a number"), ({**G, "target": "nan"}, "a number"), ({**G, "measure": "x"}, "no measure"), ({**G, "model": "nope"}, "no semantic model"), ({**G, "model_id": 999}, "isn't in this"),
                     ({**G, "due": "soon"}, "due date"), ({**G, "margin": 200}, "0 to 100"), ({**G, "direction": "up"}, "better"), ({**G, "filters": "x"}, "filters"), ({**G, "name": ""}, "a name")):
        with pytest.raises(ApiError, match=msg):
            sc.save("p", i, "Sales", "", [bad], U)
    with pytest.raises(ApiError, match="Two goals"):
        sc.save("p", i, "Sales", "", [G, {**G, "name": "revenue"}], U)
    with pytest.raises(ApiError, match="already"):
        sc.save("p", None, "SALES", "", [], U)
    with pytest.raises(ApiError):
        sc.get("other", i)


def test_states():
    g = {"target": 100, "direction": "higher", "margin": 10}
    assert [sc.state(g, v) for v in (None, 100, 95, 90, 89)] == ["unknown", "met", "risk", "risk", "behind"]
    assert [sc.state({**g, "direction": "lower"}, v) for v in (100, 105, 120)] == ["met", "risk", "behind"]
    assert sc.show(1234567.8, "€") == "€1,234,568" and sc.show(0.5, "%") == "0.5%" and sc.show(None) == "—" and sc.show(12, "orders") == "12 orders"
    assert sc.show(57225430.8, "$") == "$57,225,431" and sc.show(-1200, "$") == "-$1,200" and sc.show(0.8761, "ratio") == "87.6%"


def test_values_by_day(w):
    i = sc.save("p", None, "Sales", "", [G, {"name": "NPS", "target": 50}], U)
    assert run(sc.refresh("p", i, U, "u")) == {"measured": 1, "failed": []} and w["asked"][0] == ("identity", ["revenue"], [])
    b = sc.board(sc.get("p", i))
    assert b[0]["value"] == 95 and b[0]["state"] == "risk" and b[1]["state"] == "unknown" and b[0]["spark"] is None
    gid = b[0]["id"]
    db.x("insert into scorecard_values (scorecard_id, goal, day, value) values (?,?,?,?)", i, gid, "2026-01-01", 80)
    b = sc.board(sc.get("p", i))[0]
    assert b["change"] == 15 and len(b["spark"]["points"]) == 2 and b["spark"]["points"][0]["y"] > b["spark"]["points"][1]["y"] > b["spark"]["target"]
    w["value"] = "fail"                                                     # (the day's value stays; what went wrong is said)
    assert "Access Denied" in run(sc.refresh("p", i, U, "u"))["failed"][0]
    b = sc.board(sc.get("p", i))[0]
    assert b["value"] == 95 and b["error"] == "Access Denied"
    w["value"] = 120
    run(sc.refresh("p", i, U, "u"))
    b = sc.board(sc.get("p", i))[0]
    assert b["state"] == "met" and not b["error"] and len(b["history"]) == 2
    run(sc.check_in(U, "p", i, "NPS", "40", "survey closed"))
    run(sc.check_in(U, "p", i, "Revenue", "", "strong week"))
    b = sc.board(sc.get("p", i))
    assert b[1]["value"] == 40 and b[1]["note"] == "survey closed" and b[0]["note"] == "strong week" and b[0]["value"] == 120
    run(sc.refresh("p", i, U, "u"))
    assert sc.board(sc.get("p", i))[0]["note"] == "strong week"
    for a, msg in ((("Revenue", "5"), "measured by"), (("NPS", ""), "value or a note"), (("zz", "1"), "isn't on"), (("NPS", "x"), "a number")):
        with pytest.raises(ApiError, match=msg):
            run(sc.check_in(U, "p", i, *a))
    # renaming keeps the history (by id), another measure or filter starts anew
    g = sc.get("p", i)["goals"]
    sc.save("p", i, "Sales", "", [{**g[0], "name": "Turnover"}, g[1]], U)
    assert len(sc.history(i, gid)) == 2
    sc.save("p", i, "Sales", "", [{**g[0], "filters": [{"field": "s.year", "value": 2026}]}, g[1]], U)
    assert not sc.history(i, gid)
    run(sc.refresh("p", i, U, "u"))
    sc.save("p", i, "Sales", "", [{**g[0], "filters": [{"field": "s.year", "value": "2026"}]}, g[1]], U)      # (as a form sends it: the same)
    assert len(sc.history(i, gid)) == 1
    sc.save("p", i, "Sales", "", [], U)
    assert not db.q("select 1 from scorecard_values")
    w["write"] = False
    with pytest.raises(ApiError, match="viewer"):
        run(sc.check_in(U, "p", i, "NPS", "1"))


def test_once_a_day(w):
    i = sc.save("p", None, "Sales", "", [G], U)
    tz = ZoneInfo("Europe/Amsterdam")
    run(sc.daily(dt.datetime(2026, 11, 24, 5, 59, tzinfo=tz)))
    assert not w["asked"]
    run(sc.daily(dt.datetime(2026, 11, 24, 6, 5, tzinfo=tz)))
    assert len(w["asked"]) == 1
    db.x("update scorecards set snapshot='2026-11-24' where id=?", i)
    run(sc.daily(dt.datetime(2026, 11, 24, 9, 0, tzinfo=tz)))
    assert len(w["asked"]) == 1
    w["identity"] = None
    run(sc.daily(dt.datetime(2026, 11, 25, 9, 0, tzinfo=tz)))
    assert len(w["asked"]) == 1


def test_deleted_restored_and_as_text(w):
    i = sc.save("p", None, "Sales", "d", [G, {"name": "NPS", "target": 50}], U)
    run(sc.refresh("p", i, U, "u"))
    d = sc.definition(sc.get("p", i), {w["model"]: "sales"})
    assert d["goals"][0]["model"] == "sales" and "id" not in d["goals"][0] and "model" not in d["goals"][1]
    data = definitions.dump(d) if isinstance(definitions.dump(d), bytes) else definitions.dump(d).encode()
    assert run(definitions._one(U, "p", "scorecards", "Sales", data)) == "replaced" and len(sc.history(i, sc.get("p", i)["goals"][0]["id"])) == 1
    assert run(definitions._one(U, "p", "scorecards", "Copy", data)) == "added"
    with pytest.raises(ApiError, match="Scorecard"):
        recycle.semantic("p", w["model"], U)
    recycle.scorecard("p", i, U)
    assert not db.q("select 1 from scorecard_values where scorecard_id=?", i)
    run(recycle.restore(U, "p", db.q("select id from recycle where kind='scorecard'")[0]["id"]))
    assert len(sc.history(i, sc.get("p", i)["goals"][0]["id"])) == 1
    sc.forget_workspace("p")
    assert not sc.list_for("p") and not db.q("select 1 from scorecard_values")


def test_viewers_see_their_own(w):
    """Contributors see the workspace's numbers; a viewer's are measured as them, once a day unless they ask, kept apart."""
    i = sc.save("p", None, "Sales", "", [G, {"name": "NPS", "target": 50}], U)
    run(sc.refresh("p", i, U, "u"))
    run(sc.check_in(U, "p", i, "NPS", "40", "survey"))
    x, v = sc.get("p", i), User(sid="", sub="v", username="v", name="", token="viewer")
    goals, failed, own = run(sc.for_person(U, "p", x))
    assert goals[0]["value"] == 95 and not own and not failed
    w["write"], w["value"], w["asked"] = False, 10.0, []
    goals, failed, own = run(sc.for_person(v, "p", x))
    assert own and goals[0]["value"] == 10 and w["asked"] == [("viewer", ["revenue"], [])]
    assert goals[1]["value"] == 40 and goals[1]["note"] == "survey"               # (typed in by hand: everyone's)
    db.x("insert into scorecard_values (scorecard_id, goal, day, value) values (?,?,?,?)", i, goals[0]["id"], "2026-01-01", 80)
    goals, _, _ = run(sc.for_person(v, "p", x))
    assert len(w["asked"]) == 1 and [d["value"] for d in goals[0]["history"]] == [10]      # once a day; no workspace history
    w["value"] = "fail"
    goals, failed, _ = run(sc.for_person(v, "p", x, again=True))
    assert "Access Denied" in failed[0] and goals[0]["value"] is None and goals[0]["error"] == "Access Denied"
    w["write"] = True
    assert run(sc.for_person(U, "p", x))[0][0]["value"] == 95
    sc.save("p", i, "Sales", "", [], U)
    assert not db.q("select 1 from scorecard_mine")


def test_renamed_keeps_its_goals_and_their_days(w):
    from app import items
    i = sc.save("p", None, "Worldwide goals", "", [G], U)
    sc.save("p", None, "Other", "", [], U)
    db.x("insert into scorecard_values (scorecard_id, goal, day, value) values (?, ?, '2026-12-01', 90)", i, sc.get("p", i)["goals"][0]["id"])
    assert run(items.rename(U, "p", f"scorecard:{i}", "  Global  goals ")) == {"type": "scorecard", "old": "Worldwide goals", "new": "Global goals"}
    assert sc.get("p", i)["name"] == "Global goals" and sc.get("p", i)["goals"][0]["name"] == "Revenue"
    assert db.q("select count(*) n from scorecard_values where scorecard_id=?", i)[0]["n"] == 1
    for bad, msg in (("other", "already"), ("a/b", "no /"), ("x" * 101, "100 characters")):
        with pytest.raises(ApiError, match=msg):
            run(items.rename(U, "p", f"scorecard:{i}", bad))
    with pytest.raises(ApiError, match="not found"):
        run(items.rename(U, "other", f"scorecard:{i}", "x"))
    assert "scorecard" in items.RENAMABLE


def test_the_gap_the_change_and_the_days_left_in_words(monkeypatch):
    monkeypatch.setattr(sc, "today", lambda: "2026-12-26")
    g = lambda **k: {"target": 100, "direction": "higher", "margin": 5, "due": "2026-12-31", "unit": "$", **k}      # noqa: E731
    v = lambda *xs: [{"day": d, "value": x} for d, x in xs]                                                          # noqa: E731
    got = sc.words(g(target=54_000_000), v(("2026-12-25", 53_455_915), ("2026-12-26", 53_455_915)), "risk")
    assert (got["gap"], got["changed"], got["left"]) == ("$544,085 to go", "the same since yesterday", "5 days left") and not got["stands"]
    got = sc.words(g(target=0.5, unit="ratio"), v(("2026-12-20", 0.484), ("2026-12-26", 0.494)), "risk")
    assert (got["gap"], got["changed"]) == ("0.6 points to go", "+1 point since 20 Dec")
    got = sc.words(g(direction="lower", unit="", due="2026-12-26"), v(("2026-12-26", 103)), "risk")
    assert (got["gap"], got["changed"], got["left"]) == ("3 above the target", "", "due today")
    assert sc.words(g(due=None), v(("2025-12-01", 1), ("2026-12-26", 120)), "met") == {"gap": "", "changed": "+$119 since 1 Dec 2025", "stands": False, "days_left": None, "left": ""}
    assert sc.words(g(due="2026-12-01"), [], "unknown")["left"] == "" and sc.words(g(), [], "unknown")["gap"] == ""


def test_a_goal_that_stands_still_says_since_when(monkeypatch):
    monkeypatch.setattr(sc, "today", lambda: "2026-12-26")
    g = lambda **k: {"target": 100, "direction": "higher", "margin": 5, "due": "2026-12-31", "unit": "", "model_id": 4, **k}      # noqa: E731
    v = lambda *xs: [{"day": d, "value": x} for d, x in xs]                                                          # noqa: E731
    vals = v(("2026-12-14", 80), ("2026-12-15", 90), ("2026-12-20", 90.0001), ("2026-12-26", 90))                    # (what shows the same is the same)
    got = sc.words(g(), vals, "risk")
    assert got["changed"] == "the same since 15 Dec" and got["stands"]
    assert not sc.words(g(model_id=0), vals, "risk")["stands"]                                  # (typed in by hand: whoever types knows)
    assert not sc.words(g(due="2026-12-26"), vals, "met")["stands"] and sc.words(g(), vals, "met")["stands"]        # (met and over: nothing to look into)
    assert not sc.words(g(), v(("2026-12-24", 90), ("2026-12-26", 90)), "risk")["stands"]
    assert sc.words(g(), v(("2026-12-15", 90), ("2026-12-20", 91), ("2026-12-26", 90)), "risk")["changed"] == "−1 since 20 Dec"


def test_newer_data_than_the_numbers_is_said_as_far_as_the_person_may_read(w, monkeypatch):
    from app import dataline, status, tablestate
    zone, asked, times = ZoneInfo(__import__("app.schedules", fromlist=["TZ"]).TZ), [], {}
    at = lambda h, m=0: dt.datetime.combine(dt.date.fromisoformat(sc.today()), dt.time(h, m), tzinfo=zone).timestamp()         # noqa: E731
    i = sc.save("p", None, "Sales", "", [G, {"name": "NPS", "target": 50}], U)
    run(sc.refresh("p", i, U, "u"))
    db.x("update scorecard_values set at=?", at(6, 3))
    monkeypatch.setattr(dataline, "of_models", lambda pid, ids: ["lh.gold.s"])

    async def changed(user, names):
        asked.append((user.token, names))
        return dict(times)
    monkeypatch.setattr(tablestate, "changed", changed)
    said = lambda: (status._cache.clear(), run(sc.newer(U, "p", sc.board(sc.get("p", i)))))[1]                       # noqa: E731
    assert said() == "" and asked == [("t", ["lh.gold.s"])]                                     # (not known, or not theirs to read)
    times["lh.gold.s"] = at(5)
    assert said() == ""
    times["lh.gold.s"] = at(8, 37)
    text = said()
    assert text == "These numbers were measured today at 06:03; the tables behind them changed at 08:37." and "gold" not in text
    run(sc.check_in(U, "p", i, "Revenue", "", "asked the shop"))                                # (a note isn't a measurement)
    w["value"] = "fail"
    run(sc.refresh("p", i, U, "u"))                                                             # (nor is one that failed: the value is the one of 06:03)
    assert said() == text and sc.board(sc.get("p", i))[0]["note"] == "asked the shop"

    async def busy(user, names):
        raise ApiError("busy")
    monkeypatch.setattr(tablestate, "changed", busy)
    assert said() == ""
    status._cache.clear()
