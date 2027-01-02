"""Small requests that would take gigabytes: refused, or done where only a process of its own ends (dbapart.py)."""
import asyncio
import io
import json

import pytest

from app import dbapart, filesql, lakefiles, limits, nativereports as nr, services as svc
from app.services import ApiError


def test_a_databases_process_says_when_it_cant_get_in_and_goes_on():
    async def go():
        job = {"connect": {"host": "127.0.0.1", "port": 1, "user": "x", "password": "y", "dbname": "z", "connect_timeout": 2},
               "before": [], "sql": "select 1", "limit": 5, "most": 1000, "commit": False, "cut": True}
        for _ in range(2):
            with pytest.raises(dbapart.BadLogin):
                await dbapart.run("ann", job, 10)
        assert len(dbapart._idle) == 1                     # (kept for the next one)
    asyncio.run(go())
    while dbapart._idle:
        dbapart._idle.pop().stop()


def test_what_may_be_cut_short_by_hanging_up():
    from app import dbwork
    assert dbwork.plain("select 1") and dbwork.plain(" SHOW tables; ")
    for q in ("with x as (insert into t values (1) returning *) select * from x", "insert into t values (1) returning *", "select 1; create table t (a int)"):
        assert not dbwork.plain(q)


def test_an_arrow_result_that_is_small_only_there():
    import pyarrow as pa
    t = pa.table({"a": pa.array([[True] * 20_000_000])})
    assert t.nbytes < 10_000_000 and filesql._heavy(t)
    assert filesql._heavy(pa.table({"a": pa.array(["x" * 100_000] * 10_000).dictionary_encode()}))
    ok = pa.table({"a": list(range(1000)), "b": ["x"] * 1000, "c": [[1, 2]] * 1000, "d": [{"a": 1, "b": None}] * 1000, "e": [None] * 1000,
                   "f": pa.array([[("k", 1)]] * 1000, pa.map_(pa.string(), pa.int64())), "g": pa.array(["x", "y"] * 500).dictionary_encode()})
    assert not filesql._heavy(ok) and not filesql._heavy(pa.table({}))


def test_small_files_that_unpack_into_gigabytes():
    import pyarrow as pa
    import pyarrow.parquet as pq

    def parquet(t, **k):
        b = io.BytesIO()
        pq.write_table(t, b, **k)
        return b.getvalue()
    with pytest.raises(ApiError, match="over 1 GB"):
        lakefiles._to_arrow(parquet(pa.table({"a": pa.array(["x" * 1_000_000]).take(pa.array([0] * 1500))}), compression="zstd"), "a.parquet")
    t = pa.table({"a b": ["x", None, "y"], "n": [1, 2, 3], "l": [["a"], [], None]})
    got = lakefiles._to_arrow(parquet(t), "a.parquet")
    assert got.column("a_b").to_pylist() == ["x", None, "y"] and got.schema.field("a_b").type == pa.string() and got.column("l").to_pylist() == [["a"], [], None]


def test_json_of_very_many_lists():
    assert limits.light(b'{"cells": []}') == b'{"cells": []}'
    with pytest.raises(ValueError):
        limits.light(b"[" * 4_000_001)
    sent, seen = [], []

    async def app(scope, receive, send):
        seen.append(len((await receive())["body"]))

    async def ask(body, kind):
        async def receive():
            return {"type": "http.request", "body": body}

        async def send(m):
            sent.append(m)
        await limits.BodyLimit(app)({"type": "http", "path": "/w/x/qs/ask", "headers": [(b"content-type", kind)]}, receive, send)
    asyncio.run(ask(b"[],", b"application/json"))
    asyncio.run(ask(b"[]," * 1_000_001, b"multipart/form-data; boundary=x"))
    assert len(seen) == 2 and not sent
    asyncio.run(ask(b"[]," * 1_000_001, b"application/json"))
    assert len(seen) == 2 and sent[0]["status"] == 413


def test_a_chart_with_very_much_in_it():
    sql = lambda e: {"expressionType": "SQL", "sqlExpression": e, "label": e[:9]}           # noqa: E731
    nr.compile_chart_sql("lh.dbo.t", "table", {"metrics": [sql("sum(a)" + "+1" * 300)], "groupby": ["b"]})
    for m in ([sql("+".join(["a"] * 60_000))], [sql(f"sum(a{i})" + " " * 0 + "+1" * 900) for i in range(100)]):
        with pytest.raises(ApiError, match="characters together"):
            nr.compile_chart_sql("lh.dbo.t", "table", {"metrics": m, "groupby": ["b"]})
    with pytest.raises(ApiError, match="values together"):
        nr.compile_chart_sql("lh.dbo.t", "table", {"metrics": ["count"], "groupby": ["b"]}, [{"column": "a", "op": "IN", "value": [1] * 20_001}])


def test_sql_too_long_to_look_at():
    from app import results
    with pytest.raises(ApiError, match="2,000,000"):
        asyncio.run(svc.run_sql(None, "a;" * 1_100_000, catalog="lh"))
    with pytest.raises(ApiError, match="2,000,000"):
        results.reads("a;" * 1_100_000)


def test_an_apps_code_nested_too_deep():
    from app import apps
    with pytest.raises(ApiError, match="app.py"):
        apps.check_code("x = " + "-" * 150_000 + "1")
    assert json.dumps(apps.check_code("x = 1")) == '"x = 1"'


def test_what_a_value_holds():
    import decimal

    from app.dbread import held, weight
    assert held("x" * 100) == 112 and held(5) == held(None) == 8 and weight(("a", 1)) == 37
    assert held([[]] * 1000) > 15_000 and held({"a": [1] * 1000}) > 8_000 and held(decimal.Decimal("7" * 100_000)) > 30_000
    assert weight([1] * 20) * 100_000 < svc.MAX_RESULT < weight(["ab"] * 270) * 100_000
    deep = []
    for _ in range(100_000):
        deep = [deep]
    assert held(deep) > 1_000_000


def test_a_trino_result_is_weighed_row_by_row(monkeypatch):
    asked = []

    class Cur:
        description = [("a", "varchar")]

        def execute(self, q):
            pass

        def fetchone(self):
            asked.append(1)
            return ["x" * 10_000_000]

        def cancel(self):
            asked.append("cancelled")
    monkeypatch.setattr(svc.trino.dbapi, "connect", lambda **k: type("C", (), {"cursor": lambda s: Cur(), "close": lambda s: None})())
    with pytest.raises(ApiError, match="too large"):
        svc._run_sql("t", "select 1", "lh", "dbo", 500)
    assert asked == [1] * 7 + ["cancelled"]


def test_notebooks_of_very_many_values():
    with pytest.raises(ValueError):
        limits.light(b'{"cells": [' + b"1e9," * 9_000_000)
    limits.light('{"cells": ["' + "a, b" * 1_000_000 + '"]}')


def test_which_statements_give_rows():
    from app.dbread import reads
    for q in ("with e as (select 'update' k) select * from e", "select 'put into' x", "select 1", "/* poldrix user=ann */ (select 1)", "with a as (select 1) select * from a", "-- x\nshow server_version", "values (1)"):
        assert reads(q), q
    for q in ("insert into t select 1", "create table t as select 1", "with a as (insert into t values (1)) select 1", "select * into t from u", "/* a */ update t set a = 1"):
        assert not reads(q), q


def test_renaming_lakehouses_in_long_texts_is_quick():
    import time

    from app import bundle
    t = time.process_time()
    for text in ("a_b.c " * 5_000_000, '"image/png": "' + "iVBORw0KGgo" * 3_000_000 + '"', "sales_dev " * 190_000):
        assert bundle.rewrite(text, {"sales_dev": "sales_test"}, code=True) == text
    assert bundle.rewrite("x" * 65_000_000, {"sales_dev": "sales_test"}) is not None
    assert time.process_time() - t < 6
    with pytest.raises(ApiError, match="times"):
        bundle.rewrite("sales_dev " * 200_001, {"sales_dev": "sales_test"})
    with pytest.raises(ApiError, match="million characters"):
        bundle.rewrite("sales_dev.a.b " + "x" * 64_000_000, {"sales_dev": "sales_test"})
    sql = "use sales_dev.a; select * from sales_dev.a.b, xsales_dev.a.b where x = 'sales_dev.a.b'; show schemas from sales_dev"
    got = bundle.rewrite(sql, {"sales_dev": "s2"})
    assert got.startswith("use s2.a; select * from s2.a.b, xsales_dev.a.b") and got.endswith("show schemas from s2")
