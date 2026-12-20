"""Data agents."""
import asyncio
import json

import pytest

from app import agents as ag, aiconfig, aiproviders, db, folders, marks, recycle, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="")
run = asyncio.run


@pytest.fixture
def a(monkeypatch):
    db.init(); folders.init(); marks.init(); ag.init(); recycle.init()
    db.x("delete from agents")
    monkeypatch.setattr(ag.lakefiles, "project_of", lambda c: "w" if c == "lh" else "other")
    i = ag.save("w", None, " Sales  agent ", ["lh.dbo.orders", "lh.dbo.orders", "lh.gold.v"], "Count orders.", "How many?\n\nWhy?", U)
    return ag.get("w", i)


def test_saving(a):
    assert (a["name"], a["tables"], a["examples"]) == ("Sales agent", ["lh.dbo.orders", "lh.gold.v"], ["How many?", "Why?"])
    for bad in (dict(name=""), dict(tables=[]), dict(tables=["else.dbo.t"]), dict(tables=["lh.dbo"]), dict(tables=['lh.dbo.t"; drop'])):
        with pytest.raises(ApiError):
            ag.save("w", None, **{"name": "x", "tables": ["lh.dbo.t"], "instructions": "", "examples": "", "user": U, **bad})
    with pytest.raises(ApiError):
        ag.get("other", a["id"])
    with pytest.raises(ApiError):
        ag.save("other", a["id"], "x", ["lh.dbo.t"], "", "", U)


def plan(*tables, out=None):
    return json.dumps({"inputTableColumnInfos": [{"table": {"catalog": c, "schemaTable": {"schema": s, "table": t}}} for c, s, t in tables], "outputTable": out})


@pytest.fixture
def trino(monkeypatch):
    ran = []

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        if sql.startswith("EXPLAIN"):
            if "secret" in sql:
                return ["p"], [[plan(("lh", "dbo", "secret"))]]
            if "gold" in sql:
                return ["p"], [[plan(("lh", "silver", "base"))]]
            return ["p"], [[plan(("lh", "dbo", "orders"))]]
        ran.append(sql)
        if "information_schema" in sql:
            return [], [("dbo", "orders", "id", "bigint"), ("dbo", "secret", "x", "varchar")]
        return ["n"], [(3,)]
    monkeypatch.setattr(svc, "run_sql", run_sql)
    return ran


def test_only_reading_and_only_its_tables(a, trino):
    allowed = run(ag.allowed_tables(U, a))
    assert allowed == {"lh.dbo.orders", "lh.gold.v", "lh.silver.base"}                # what its view reads, too
    assert run(ag.query(U, a, "SELECT count(*) FROM lh.dbo.orders;", allowed))["rows"] == [[3]]
    assert "may not read lh.dbo.secret" in run(ag.query(U, a, "SELECT * FROM lh.dbo.secret", allowed))["error"]
    for sql in ("DELETE FROM lh.dbo.orders", "SELECT 1; DROP TABLE x", "SHOW TABLES", "EXPLAIN ANALYZE DELETE FROM t"):
        assert "error" in run(ag.query(U, a, sql, allowed))
    assert len(trino) == 1
    with pytest.raises(ValueError):
        ag._reads(plan(out={"catalog": "lh"}))


def test_an_answer_with_its_query(a, trino, monkeypatch):
    seen = {}
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "x"})

    async def chat(conn, system, msgs, tools, call):
        seen.update(system=system, msgs=msgs, tools=tools)
        yield {"t": "tool", "name": "query", "args": {}}
        seen["result"] = await call("query", {"sql": "SELECT count(*) FROM lh.dbo.orders"})
        yield {"t": "text", "v": "Three."}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)

    async def go():
        return [json.loads(x) async for x in ag.ask(U, "w", a, "How many?", [{"role": "assistant", "content": "x"}, {"role": "user", "content": "hi"}])]
    ev = run(go())
    assert [e["t"] for e in ev] == ["tool", "query", "text", "done"] and ev[1]["rows"] == [[3]]
    assert "lh.dbo.orders(id bigint)" in seen["system"] and "secret" not in seen["system"] and "Count orders." in seen["system"]
    assert seen["msgs"][0]["content"] == "hi" and seen["result"].splitlines()[-1] == "3" and "row_count: 1" in seen["result"]


def test_the_recycle_bin(a):
    recycle.agent("w", a["id"], U)
    assert ag.list_for("w") == []
    run(recycle.restore(U, "w", recycle.list_for("w")[0]["id"]))
    assert ag.get("w", a["id"])["tables"] == a["tables"]
    db.x("delete from agents")


def test_no_numbers_without_a_query(a, trino, monkeypatch):
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "x"})
    turns, asked = [], []

    async def chat(conn, system, msgs, tools, call):
        asked.append(msgs)
        for e in turns.pop(0):
            if e == "query":
                yield {"t": "tool", "name": "query", "args": {}}
                await call("query", {"sql": "SELECT count(*) FROM lh.dbo.orders"})
            elif e == "bad":
                yield {"t": "tool", "name": "query", "args": {}}
                await call("query", {"sql": "SELECT * FROM lh.dbo.secret"})
            else:
                yield {"t": "text", "v": e}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)

    def ask(*t):
        turns[:] = [list(x) for x in t]
        asked.clear()

        async def go():
            return [json.loads(x) async for x in ag.ask(U, "w", a, "And the other?", [])]
        ev = run(go())
        return "".join(e["v"] for e in ev if e["t"] == "text"), sum(e["t"] == "query" for e in ev), [e["t"] for e in ev][-1], len(asked)
    assert ask(["It was ", "20."], ["query", "It is 3."]) == ("It is 3.", 1, "done", 2) and "without a query" in asked[1][-1]["content"]
    text, n, last, calls = ask(["20."], ["Still 20."])
    assert "20" not in text and "couldn't answer" in text and (n, last, calls) == (0, "done", 2)
    assert "20" not in ask(["bad", "It is 20."], ["bad", "20 then."])[0]                      # (a refused query isn't one)
    assert ask(["Let me see… ", "query", "3."]) == ("3.", 1, "done", 1)
    assert ask(["Which region do you mean?"]) == ("Which region do you mean?", 0, "done", 1)


def test_earlier_queries_come_along(a, trino, monkeypatch):
    seen = {}
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "x"})

    async def chat(conn, system, msgs, tools, call):
        seen["msgs"] = msgs
        yield {"t": "text", "v": "Which one?"}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)
    hist = [{"role": "user", "content": "Total?"}, {"role": "assistant", "content": "Three.", "queries": [{"sql": "SELECT count(*) FROM lh.dbo.orders", "columns": ["n"], "rows": [[3]]}, {"sql": 5}, "x"]}]

    async def go():
        return [x async for x in ag.ask(U, "w", a, "And per month?", hist)]
    run(go())
    assert "SELECT count(*) FROM lh.dbo.orders" in seen["msgs"][-1]["content"] and "->\nn\n3" in seen["msgs"][-1]["content"] and seen["msgs"][-1]["content"].startswith("And per month?") and seen["msgs"][1]["content"] == "Three."
    assert ag._earlier(None) == "" and ag._earlier([{"sql": "x"}]) == "" and len(ag._earlier([{"sql": "s" * 9000, "rows": [["x" * 9000]]}])) < 4000


def test_never_nothing_and_never_the_same_twice(a, trino, monkeypatch):
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "x"})
    results, asked = [], []
    script = []

    async def chat(conn, system, msgs, tools, call):
        asked.append(msgs)
        for e in script.pop(0):
            if e == "q":
                out = await call("query", {"sql": "SELECT count(*) FROM lh.dbo.orders"})
                results.append(json.loads(out) if out.startswith("{") else {"text": out})       # (rows: a table, as text)
            else:
                yield {"t": "text", "v": e}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)

    def ask(*t):
        script[:] = [list(x) for x in t]
        results.clear()
        asked.clear()

        async def go():
            return [json.loads(x) async for x in ag.ask(U, "w", a, "How many?", [])]
        ev = run(go())
        return "".join(e["v"] for e in ev if e["t"] == "text"), sum(e["t"] == "query" for e in ev)
    assert ask(["q", "q", "Three."]) == ("Three.", 1) and "exactly this already" in results[1]["error"] and "3" in results[1]["result"]
    text, n = ask(["q"], ["It's 3."])                                                           # used its turns up: asked for the answer
    assert (text, n) == ("It's 3.", 1) and "Answer my last question now" in asked[1][-1]["content"] and "3" in asked[1][-1]["content"]
    text, n = ask(["q"], [])
    assert "as far as I got" in text and n == 1

    was = svc.run_sql

    async def sql(user, q, catalog=None, schema=None, limit=500):
        return await was(user, q, catalog=catalog) if q.startswith("EXPLAIN") or "information_schema" in q else (["a"], [])
    monkeypatch.setattr(svc, "run_sql", sql)
    text, n = ask(["q"], [])
    assert "Nothing in the data matches" in text and "No rows" in results[0]["note"]


def test_data_that_ends_early():
    import datetime
    d, now = {"a": ("2020-01-01", "2024-12-30"), "b": ("2020-01-01", "2026-11-24"), "c": ("2020-01-01", "2026-03-31"), "planned": ("2026-01-01", "2027-06-30"), "odd": ("x", "y")}, datetime.date(2026, 11, 25)
    assert ag.early(d, {"b"}, now) is None and ag.early(d, {"planned", "odd", "not there"}, now) is None and ag.early({}, {"a"}, now) is None
    assert str(ag.early(d, {"a"}, now)) == "2024-12-30" and str(ag.early(d, {"b", "c"}, now)) == "2026-03-31"          # (b isn't held back by c on its own)
    assert ag.early({"m": ("2020-01-01", "2026-10-31")}, {"m"}, now) is None
    assert ag.latest(datetime.date(2024, 1, 15)) == "the latest month is 2024-01, the latest quarter 2024 Q1, the latest year 2024"


def test_a_question_in_words():
    w = ag.in_words(["total_sales", "total_sales@yoy"], ["p.category"], [{"field": "p.category", "op": "in", "value": ["Bikes", "Parts"]}], "s from 2022-01-01 to 2024-12-30", {"d.year", "month"})
    assert w == "total_sales, total_sales yoy by p.category where p.category in Bikes, Parts; all dates (s from 2022-01-01 to 2024-12-30)"
    assert "all dates" not in ag.in_words(["a"], [], [{"field": '"D.Year"', "op": "=", "value": 2024}], "x to y", {"d.year"}) and ag.in_words(["a"], [], [{"field": "m", "op": "between", "value": [1, 2]}], "", set()) == "a where m between 1 to 2"


def test_where_the_data_ends_is_said():
    import datetime
    d, now = {"s": ("2022-01-01", "2024-12-30"), "r": ("2022-01-01", "2026-11-24")}, datetime.date(2026, 11, 25)
    f = lambda q, a_, of: ag._ends(d, of, q, a_, now)                                                                # noqa: E731
    assert f("top products this year?", "Bikes.", {"s"}) == "The data ends on 2024-12-30."
    assert f("wat verkochten we dit jaar?", "Fietsen.", {"s", "r"}) == "The data ends on 2024-12-30."                # (any language: it goes by what was asked)
    for q, a_, of in (("sales in 2024", "5", {"s"}), ("this year", "The data ends on 2024-12-30: 5", {"s"}), ("this year", "It ends on December 30, 2024.", {"s"}),
                      ("how many products are there?", "10", set()), ("this year", "Up.", {"r"})):
        assert f(q, a_, of) == ""


def test_nothing_is_said_of_data_not_seen(a, trino, monkeypatch):
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "x"})
    script, asked, was = [], [], svc.run_sql
    rows = {"none": [], "some": [[3]]}

    async def sql(user, q, catalog=None, schema=None, limit=500):
        if q.startswith("EXPLAIN") or "information_schema" in q:
            return await was(user, q, catalog=catalog)
        return ["a"], rows["some" if "some" in q else "none"]
    monkeypatch.setattr(svc, "run_sql", sql)

    async def chat(conn, system, msgs, tools, call):
        asked.append(msgs)
        for e in script.pop(0):
            if e in ("none", "some"):
                await call("query", {"sql": f"SELECT count(*) AS {e} FROM lh.dbo.orders"})
            else:
                yield {"t": "text", "v": e}
        yield {"t": "done"}
    monkeypatch.setattr(aiproviders, "chat", chat)

    def ask(*t):
        script[:] = [list(x) for x in t]
        asked.clear()

        async def go():
            return [json.loads(x) async for x in ag.ask(U, "w", a, "Top categories?", [])]
        return "".join(e["v"] for e in run(go()) if e["t"] == "text")
    assert ask(["none", "Footwear leads."], ["some", "Three orders."]) == "Three orders." and "haven't seen" in asked[1][-1]["content"]
    t = ask(["none", "Footwear leads."], ["none", "Still footwear."])
    assert "ootwear" not in t and "Nothing in the data matches" in t
    assert ask(["none", "some", "Three."]) == "Three."


def test_has_rows():
    assert ag.has_rows({"rows": [[1]]}) and ag.has_rows({"rows": [[None, 1]]}) and not ag.has_rows({"rows": []}) and not ag.has_rows({"rows": [[None, None]]}) and not ag.has_rows({"error": "x"})


def test_the_latest_period_instead():
    import datetime
    e, df = datetime.date(2024, 12, 30), {"d.year", "d.day", "month"}
    f = lambda *fl: ag.instead(list(fl), e, df, "d.day")                                                               # noqa: E731
    F = lambda field, op, v: {"field": field, "op": op, "value": v}                                                    # noqa: E731
    cat = F("p.cat", "=", "x")
    assert f(F("d.year", "=", 2026), cat) == [cat, F("d.day", "between", ["2024-01-01", "2024-12-30"])]
    assert f(F("d.day", "between", ["2026-10-01", "2026-10-31"])) == [F("d.day", "between", ["2024-12-01", "2024-12-30"])] == f(F("month", "=", "2026-10-01"))
    assert f(F("d.day", ">=", "2026-07-01"), F("d.day", "<=", "2026-09-30")) == [F("d.day", "between", ["2024-10-01", "2024-12-30"])] and f(F("d.day", ">=", "2026-01-01"))[0]["value"][0] == "2024-01-01"
    for no in ([F("d.year", "=", 2023)], [cat], [F("d.year", "in", [2024, 2026])], [F("d.day", "=", "soon")], [F("d.year", "!=", 2026)], []):
        assert f(*no) is None
    now = datetime.date(2026, 11, 25)
    u = lambda last, *fl: ag.unfinished(list(fl), last, df, now)                                                       # noqa: E731
    assert "2026 isn't over" in u("2026-11-24", F("d.year", "=", 2026)) and u("2024-12-30", F("d.year", "=", 2026)) == "" and u("2026-11-24", F("d.year", "=", 2025)) == "" and u("2026-11-24", cat) == ""


def test_values_reach_the_model_as_they_are():
    """Quotes and accents in a value reach the model as written: JSON gave it \\"The Gu\\" (and \\u00e9), and the answer
    repeated the backslashes."""
    t = ag.for_model({"row_count": 2, "columns": ["item", "size", "n"],
                      "rows": [['"The Gu" red shirt XML tag t-shirt (Black)', "5XL", 3], ["Café\tcrème\nlatte", None, 1.5]], "note": ""})
    assert '"The Gu" red shirt XML tag t-shirt (Black)\t5XL\t3' in t and "\\" not in t and "\\u" not in t
    assert "Café crème latte\tnull\t1.5" in t                         # (a tab or line break in a value: a space)
    assert t.splitlines()[0] == "row_count: 2" and "note" not in t and "item\tsize\tn" in t
    e = ag._earlier([{"sql": "SELECT item FROM t", "columns": ["item"], "rows": [['"The Gu" shirt']]}])
    assert '"The Gu" shirt' in e and "\\" not in e


def test_date_columns_keep_their_names_when_they_have_a_description():
    lines = ["order_date date -- the order date", "shipped date -- when it shipped", "ts timestamp(6) with time zone",
             "odd name date", "amount double -- a date-free note", "noted varchar -- the date it was noted", "at timestamp(3)"]
    assert ag.date_columns(lines) == ["order_date", "shipped", "ts", "odd name", "at"]
