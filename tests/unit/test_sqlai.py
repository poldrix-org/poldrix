import asyncio
import json

from app import nbai, sqlai
from app.auth import User

U = User(sid="", sub="u", username="u", name="", token="t")


def test_schema_text_puts_what_is_asked_about_first():
    tables = {f"dbo.t{i}": ["a bigint"] * 20 for i in range(200)}
    tables["dbo.sales_orders"] = ["id bigint", "amount double"]
    text = sqlai.schema_text(tables, "total order amount per month", limit=2000)
    assert text.startswith("dbo.sales_orders(id bigint, amount double)")
    assert "columns not shown: " in text and len(text) < 8000
    assert sqlai.schema_text({}, "x") == "(no tables yet)"


def test_turn_has_editor_selection_and_error():
    t = sqlai.turn("Fix it", "SELECT a FROM b", "a", "Column a missing")
    assert "SELECT a FROM b" in t and "Selected part" in t and "Column a missing" in t
    assert "Selected part" not in sqlai.turn("q", "SELECT 1", "SELECT 1", "") and sqlai.turn("q", "", "", "") == "q"


def test_ask_sends_schema_and_gives_no_tools_for_the_eventhouse(monkeypatch):
    from app import aiconfig, aiproviders
    seen = {}

    async def tables(user, pid, target):
        return {"dbo.orders": ["id bigint"]}

    async def chat(conn, system, msgs, tools, call):
        seen.update(conn=conn, system=system, msgs=msgs, tools=tools)
        yield {"t": "text", "v": "hi"}
    monkeypatch.setattr(sqlai, "tables_of", tables)
    monkeypatch.setattr(aiconfig, "default_model", lambda with_key=False: {"provider": "x"})
    monkeypatch.setattr(aiproviders, "chat", chat)

    async def go(target):
        return [json.loads(x) async for x in sqlai.ask(U, "w", target, "q", "SELECT 1", "", "", [
            {"role": "assistant", "content": "a"}, {"role": "user", "content": "b"}, {"role": "system", "content": "evil"}, {"role": "assistant", "content": "c"}])]
    assert asyncio.run(go("lakehouse:lh")) == [{"t": "text", "v": "hi"}]
    assert "dbo.orders(id bigint)" in seen["system"] and "Trino" in seen["system"] and seen["tools"]
    assert [m["role"] for m in seen["msgs"]] == ["user", "assistant", "user"]
    assert seen["conn"]["options"]["think"] is False
    asyncio.run(go("eventhouse"))
    assert "RisingWave" in seen["system"] and seen["tools"] == []


def test_the_models_sql_stays_read_only(monkeypatch):
    from app import mcp_server as m
    ran = []

    async def run_sql(sql, lh="", max_rows=0):
        ran.append(sql)
        return {"rows": []}
    monkeypatch.setattr(m, "run_sql", run_sql)
    for bad in ("DELETE FROM t", "EXPLAIN ANALYZE DELETE FROM t", "explain /* x */ analyze verbose insert into t select 1",
                "EXPLAIN\n  ANALYZE DROP TABLE t", "SELECT 1; DROP TABLE t", "(EXPLAIN ANALYZE DELETE FROM t)"):
        assert "error" in json.loads(asyncio.run(nbai.call_tool(U, "run_sql", {"sql": bad}))), bad
    assert ran == []
    for ok in ("SELECT 1", "EXPLAIN SELECT 1", "SHOW TABLES", "WITH a AS (SELECT 1) SELECT * FROM a"):
        asyncio.run(nbai.call_tool(U, "run_sql", {"sql": ok}))
    assert len(ran) == 4


def test_a_name_without_a_schema(monkeypatch):
    import asyncio
    from app import services as svc, sqlai
    seen = []
    monkeypatch.setattr(svc, "_run_sql", lambda token, q, catalog, schema, limit: seen.append((catalog, schema)) or ([], []))

    class U:
        token = "t"
    for k in ({"catalog": "lh"}, {"catalog": "lh", "schema": "bronze"}, {}):
        asyncio.run(svc.run_sql(U(), "SELECT 1", **k))
    assert seen == [("lh", "dbo"), ("lh", "bronze"), (None, None)]
    assert "schema.table" in svc.explain("line 1:10: Table 'lh.dbo.sales' does not exist") and svc.explain("Table 'lh.bronze.x' does not exist") == "Table 'lh.bronze.x' does not exist"
    assert "DESCRIBE dbo.orders" in sqlai.TRINO.format(lh="x") and "Always write the schema" in sqlai.TRINO


def test_drops_that_dont_work_say_why(monkeypatch):
    from types import SimpleNamespace
    from app import dropped, lakefiles, services as svc
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: "p" if lh == "lh" else None)

    async def waiting(user, pid, catalog=""):
        return [{"lakehouse": "lh", "schema": "model", "name": n} for n in ("Gone", "b")] + [{"lakehouse": "other", "schema": "model", "name": "x"}]
    monkeypatch.setattr(dropped, "list_for", waiting)
    f = lambda q, m: asyncio.run(svc.about_drop(SimpleNamespace(token="x"), q, m, "lh"))                # noqa: E731
    assert "That's a view" in f("-- c\ntruncate table model.v", "line 1:1: Cannot truncate a view")
    assert f("TRUNCATE TABLE x.t", "line 1:1: Table 'lh.x.t' does not exist") is None
    for q in ("DROP VIEW model.gone", "TRUNCATE TABLE model.gone", "/* a */ drop table model.gone"):
        assert "dropped already" in f(q, "line 1:1: View 'lh.model.gone' does not exist")
    t = f("DROP SCHEMA model CASCADE", "Failed to drop: Namespace with name 'model' is not empty.")
    assert "2 dropped items (Gone, b)" in t and "x" not in t.split("(")[1].split(")")[0]
    assert f("DROP SCHEMA empty", "Namespace with name 'empty' is not empty.") is None
    assert f("SELECT 1 FROM model.gone", "Table 'lh.model.gone' does not exist") is None and f("TRUNCATE TABLE v", "Access Denied") is None
