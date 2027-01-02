"""Small requests that would take gigabytes: refused, or done where only a process of its own ends (dbapart.py)."""
import asyncio
import json

import pytest

from app import dbapart, filesql, services as svc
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
    assert t.nbytes < 10_000_000 and filesql._heavy(t, 400_000_000)
    assert filesql._heavy(pa.table({"a": pa.array(["x" * 100_000] * 10_000).dictionary_encode()}), 400_000_000)
    ok = pa.table({"a": list(range(1000)), "b": ["x"] * 1000, "c": [[1, 2]] * 1000, "d": [{"a": 1, "b": None}] * 1000, "e": [None] * 1000,
                   "f": pa.array([[("k", 1)]] * 1000, pa.map_(pa.string(), pa.int64())), "g": pa.array(["x", "y"] * 500).dictionary_encode()})
    assert not filesql._heavy(ok, 400_000_000) and not filesql._heavy(pa.table({}), 400_000_000)


def test_an_apps_code_nested_too_deep():
    from app import apps
    with pytest.raises(ApiError, match="app.py"):
        apps.check_code("x = " + "-" * 150_000 + "1")
    assert json.dumps(apps.check_code("x = 1")) == '"x = 1"'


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


def test_which_statements_give_rows():
    from app.dbread import reads
    for q in ("with e as (select 'update' k) select * from e", "select 'put into' x", "select 1", "/* poldrix user=ann */ (select 1)", "with a as (select 1) select * from a", "-- x\nshow server_version", "values (1)", "TABLE t", "-- x\nselect 'insert'"):
        assert reads(q), q
    for q in ("insert into t select 1", "create table t as select 1", "with a as (insert into t values (1)) select 1", "select * into t from u", "/* a */ update t set a = 1", "insert into t values (1) returning a;"):
        assert not reads(q), q


def test_renaming_lakehouses_in_long_texts_is_quick():
    import time

    from app import bundle
    t = time.process_time()
    for text in ("a_b.c " * 5_000_000, '"image/png": "' + "iVBORw0KGgo" * 3_000_000 + '"', "sales_dev " * 190_000):
        assert bundle.rewrite(text, {"sales_dev": "sales_test"}, code=True) == text
    assert bundle.rewrite("x" * 65_000_000, {"sales_dev": "sales_test"}) is not None
    assert time.process_time() - t < 6
    assert bundle.rewrite("sales_dev.a.b " + "x" * 64_000_000, {"sales_dev": "sales_test"}).startswith("sales_test.a.b x")      # (however long)
    sql = "use sales_dev.a; select * from sales_dev.a.b, xsales_dev.a.b where x = 'sales_dev.a.b'; show schemas from sales_dev"
    got = bundle.rewrite(sql, {"sales_dev": "s2"})
    assert got.startswith("use s2.a; select * from s2.a.b, xsales_dev.a.b") and got.endswith("show schemas from s2")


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
