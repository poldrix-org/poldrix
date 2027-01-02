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
    from psycopg.types.range import Range
    assert held(Range("9" * 500, "x" * 500)) > 1000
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
        bundle.rewrite("sales_dev " * 600_001, {"sales_dev": "sales_test"})
    with pytest.raises(ApiError, match="million characters"):
        bundle.rewrite("sales_dev.a.b " + "x" * 64_000_000, {"sales_dev": "sales_test"})
    sql = "use sales_dev.a; select * from sales_dev.a.b, xsales_dev.a.b where x = 'sales_dev.a.b'; show schemas from sales_dev"
    got = bundle.rewrite(sql, {"sales_dev": "s2"})
    assert got.startswith("use s2.a; select * from s2.a.b, xsales_dev.a.b") and got.endswith("show schemas from s2")


def test_small_files_that_become_large_tables():
    import resource

    from app import lakefiles
    was = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    with pytest.raises(ApiError, match="too much memory|over 1 GB"):
        lakefiles._to_arrow(b"\n".join(b'{"k%d": 1}' % i for i in range(20_000)), "a.json")
    assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss - was < 200_000
    assert lakefiles._to_arrow(b'{"a": 1}\n{"b": "x"}\n', "a.json").to_pylist() == [{"a": 1, "b": None}, {"a": None, "b": "x"}]
    with pytest.raises(ApiError, match="a.json can't be read"):
        lakefiles._to_arrow(b'{"a": 1', "x/a.json")


def test_a_folder_of_files_is_one_table(monkeypatch):
    import asyncio

    from app import lakefiles, openlineage
    from app.auth import User
    got, data = [], {"d/1.csv": b"zip,n\n007,1\n", "d/2.csv": b"zip,m\n12,x\n"}

    async def listing(pid, cat, path):
        return [{"dir": False, "name": k[2:], "path": k, "size": len(v)} for k, v in data.items()]

    async def read(pid, cat, path):
        return data[path]
    monkeypatch.setattr(lakefiles, "listing", listing)
    monkeypatch.setattr(lakefiles, "read", read)
    monkeypatch.setattr(lakefiles, "_types", lambda *a: None)
    monkeypatch.setattr(lakefiles, "_load", lambda token, c, s, t, arrow, mode: got.append(arrow.to_pylist()))
    monkeypatch.setattr(openlineage, "record", lambda *a, **k: None)
    u = User(sid="", sub="u", username="u", name="u", token="t")
    assert asyncio.run(lakefiles.load_to_table(u, "p", "lh", "d", "dbo", "t")) == 2
    assert got == [[{"zip": "007", "n": 1, "m": None}, {"zip": "12", "n": None, "m": "x"}]] and lakefiles._reading == 0
    data["d/2.csv"] = b"a,b\n1\n"
    with pytest.raises(ApiError, match="2.csv can't be read"):
        asyncio.run(lakefiles.load_to_table(u, "p", "lh", "d", "dbo", "t"))
    assert lakefiles._reading == 0


def test_a_list_of_tables_that_is_cut_short(monkeypatch):
    from app import connections as cn, copyjobs
    answers = [{"rows": [["s", "a", "BASE TABLE"], ["s", "b", "VIEW"]], "truncated": False},
               {"rows": [["s", "a", "id", "integer"], ["s", "b", "id", "integer"]], "truncated": True}, {"rows": [["s", "a", "id"]], "truncated": False}]
    monkeypatch.setattr(cn, "_query", lambda c, q, p, n, s: answers.pop(0))
    c = {"kind": "postgres", "host": "h", "port": 1, "database": "d", "username": "u", "password": "p", "options": "", "project_id": "p"}
    got = copyjobs._tables_sync(c)
    assert [(t["table"], t["keys"]) for t in got["tables"]] == [("a", ["id"])] and got["total"] == 2


def test_excel_has_so_many_columns():
    from app import results
    with pytest.raises(ApiError, match="16,384"):
        results.as_xlsx([f"c{i}" for i in range(16_385)], [])


def test_dictionaries_that_differ_and_files_in_another_encoding():
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq
    from app import lakefiles
    out, t = io.BytesIO(), [pa.table({"n": pa.array(v).dictionary_encode()}) for v in ([1, 2], [3, 2, 1])]
    with pq.ParquetWriter(out, t[0].schema) as w:
        for x in t:
            w.write_table(x)
    assert lakefiles._to_arrow(out.getvalue(), "a.parquet").column("n").to_pylist() == [1, 2, 3, 2, 1]
    with pytest.raises(ApiError, match="a.csv can't be read: its text isn't UTF-8"):
        lakefiles._to_arrow("é,b\n1,2\n".encode("latin-1"), "a.csv", {"b"})
    with pytest.raises(ApiError, match="10,000"):
        lakefiles._to_arrow((",".join(f"c{i}" for i in range(10_001)) + "\n" + ",".join("1" * 10_001) + "\n").encode(), "a.csv")


def test_long_scripts_are_refused_before_theyre_split():
    import time
    from app import copyjobs
    t = time.process_time()
    with pytest.raises(ApiError, match="5,000,000"):
        svc.split_sql("a;" * 12_000_000)
    for k in ("sql", "where"):
        with pytest.raises(ApiError, match="20,000"):
            copyjobs._what("a.b", {k: "a;" * 12_000_000}, [], [])
    assert time.process_time() - t < 1


def test_git_is_stopped_at_its_limit(monkeypatch, tmp_path):
    import asyncio
    import subprocess

    from app import gitcmd as gc
    repo = str(tmp_path / "r.git")

    def git(*a, data=b""):
        return subprocess.run(["git", "--git-dir", repo, *a], input=data, capture_output=True, check=True).stdout.decode().strip()
    subprocess.run(["git", "init", "-q", "--bare", repo], check=True)
    blob = git("hash-object", "-w", "--stdin", data=b"x")
    t = git("mktree", data="".join(f"100644 blob {blob}\tf{i}\n" for i in range(100)).encode())
    small = t
    for _ in range(4):
        t = git("mktree", data="".join(f"040000 tree {t}\td{i}\n" for i in range(32)).encode())
    big = git("-c", "user.name=x", "-c", "user.email=x@x", "commit-tree", t, "-m", "x")
    monkeypatch.setattr(gc, "MAX_OUT", 2_000_000)

    async def go():
        assert len(await gc.tree(repo, small)) == 100
        assert await gc.git(repo, "cat-file", "--batch-check", data=f"{blob}\n".encode() * 20_000)          # (both ways at once)
        with pytest.raises(gc.GitError, match="too much output"):
            await gc.tree(repo, big)
        with pytest.raises(gc.GitError, match="single revision"):
            await gc.git(repo, "rev-parse", "--verify", "nope^{commit}:nope")
        with pytest.raises(gc.GitError, match="too long"):
            await gc.git(repo, "cat-file", "--batch-check", data=f"{blob}\n".encode() * 10_000, timeout=0.0001)
    asyncio.run(go())


def test_only_two_files_are_read_at_once(monkeypatch):
    import asyncio

    from app import lakefiles, openlineage
    from app.auth import User
    now, most, size = [0], [0], [10]

    async def listing(*a):
        return []

    async def size_of(*a):
        return size[0]

    async def load(*a):
        now[0] += 1
        most[0] = max(most[0], now[0])
        await asyncio.sleep(0.02)
        now[0] -= 1
        import pyarrow as pa
        return pa.table({"a": [1]})
    monkeypatch.setattr(lakefiles, "listing", listing)
    monkeypatch.setattr(lakefiles, "size_of", size_of)
    monkeypatch.setattr(lakefiles, "_load_files", load)
    monkeypatch.setattr(openlineage, "record", lambda *a, **k: None)
    u = User(sid="", sub="u", username="u", name="u", token="t")
    one = lambda: lakefiles.load_to_table(u, "p", "lh", "a.csv", "dbo", "t")       # noqa: E731

    async def go():
        await asyncio.gather(*(one() for _ in range(6)))
    asyncio.run(go())
    assert most == [2] and lakefiles._reading == 0
    size[0] = lakefiles.MAX_UPLOAD + 1
    with pytest.raises(ApiError, match="file too large"):
        asyncio.run(one())


def test_scripts_are_left_out_of_a_page():
    import re
    import time

    from app.aitransform import _text_of, _without_code
    for t in ("a<script>x</script>b<STYLE a>y</style >z</Style>c", "<script>a<style>b</script>c</style>d", "<script><script>a</script>b</script>c",
              "<scripts>a</script>", "<style>a<script>b</script>c", "x</script><script>y"):
        assert _without_code(t) == re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", t), t
    t = time.process_time()
    _text_of(b"<script" * 700_000, "x.html")
    _text_of(b"<script></style>" * 300_000, "x.html")
    assert time.process_time() - t < 4
