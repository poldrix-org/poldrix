"""SQL over Files: the paths of a query, whose files it may read, and results as tables."""
import asyncio
import io
import json
import struct

import pyarrow as pa
import pytest

from app import filesql as fq, lakefiles, nbstore, shortcuts
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run


def rw(sql):
    return fq.rewrite(sql, lambda p: "S:" + p)


def test_paths_become_storage_paths_where_a_path_is_expected():
    assert rw("select * from 'Files/a/*.csv' x join 'files/b.parquet' y on x.a = 'Files/no'") == "select * from 'S:a/*.csv' x join 'S:b.parquet' y on x.a = 'Files/no'"
    assert rw("from read_csv(['Files/a.csv', 'Files/b''c.csv'], delim = 'Files/') where p = 'Files/x'") == "from read_csv(['S:a.csv', 'S:b''c.csv'], delim = 'S:') where p = 'Files/x'"
    assert rw("select 'Files/n', 'Files/m' from t a, 'Files/a', (select 'Files/n' x, 'Files/n') where 1 in (1) order by 1, 'Files/n'") == "select 'Files/n', 'Files/m' from t a, 'S:a', (select 'Files/n' x, 'Files/n') where 1 in (1) order by 1, 'Files/n'"
    for q in ("select 'Files/a'", "select * from t where x in ('Files/a')", "-- from 'Files/a'\nselect 1", "/* from 'Files/a' */ select 1", "select \"from\", 'Files/x'",
              "select $$from 'Files/a'$$", "from upper('Files/a')"):
        assert rw(q) == q
    # a quote that stays open in one reading and not in another
    assert rw(r"select E'\' from ''Files/a'' ', 1 from 'Files/b'") == r"select E'\' from ''Files/a'' ', 1 from 'S:b'"
    for q in ("select 'a", "select /* x", "select $a$ x", 'select "a'):
        with pytest.raises(ApiError):
            rw(q)


def test_openrowset():
    assert rw("SELECT * FROM OPENROWSET(BULK 'Files/a.csv', FORMAT='CSV', PARSER_VERSION = '2.0', HEADER_ROW = TRUE, FIELDTERMINATOR = ';') AS r") \
        == "SELECT * FROM read_csv('S:a.csv', header = TRUE, delim = ';') AS r"
    assert rw("from openrowset('Files/x/', format = 'parquet')") == "from read_parquet('S:x/*.parquet')"
    assert rw("from OPENROWSET(BULK 'Files/x.jsonl')") == "from read_json('S:x.jsonl')" and rw("from OPENROWSET(BULK 'Files/x.csv', FIRSTROW = 2)") == "from read_csv('S:x.csv', skip = 1)"
    for q in ("from OPENROWSET(BULK 'https://x/a.csv')", "from OPENROWSET(BULK 'Files/a', FORMAT = 'DELTA')", "from OPENROWSET(BULK 'Files/a.csv', HEADER_ROW = (select 1))",
              "from OPENROWSET(BULK 'Files/a.csv', WHAT = 1)", "from OPENROWSET(BULK 'Files/a.csv'", "from OPENROWSET", "from OPENROWSET(BULK 'Files/a.csv', FIRSTROW = 1 + 1)"):
        with pytest.raises(ApiError):
            rw(q)


@pytest.fixture
def lh(monkeypatch):
    monkeypatch.setattr(lakefiles, "lakehouse_key", lambda pid, c: f"ws/{pid}/{c}")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh": "p", "other": "q"}.get(c))
    may = {"p": (True, True), "q": (True, False)}

    async def access(user, pid):
        return may.get(pid, (False, False))
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(shortcuts, "list_for", lambda c, kind=None: [{"path": "ext", "source": {"lakehouse": "other", "path": "raw"}}] if c == "lh" else [])
    from app import dataroles
    scopes = {}

    async def files_scope(user, pid, catalog):
        return scopes.get(pid)
    monkeypatch.setattr(dataroles, "files_scope", files_scope)
    may["scopes"] = scopes
    return may


def test_a_query_reads_its_lakehouse_and_the_shortcuts_it_names(lh):
    q, allowed = run(fq._prepared(U, "p", "lh", "from 'Files/a/*.csv'"))
    assert q.endswith("/ws/p/lh/Files/a/*.csv'") and allowed == ["ws/p/lh/Files/"]
    q, allowed = run(fq._prepared(U, "p", "lh", "from 'Files/ext/d/*.csv' join read_csv('Files/ext/x.csv')"))
    assert "/ws/q/other/Files/raw/d/*.csv'" in q and "/ws/q/other/Files/raw/x.csv'" in q and allowed == ["ws/p/lh/Files/", "ws/q/other/Files/raw/"]
    q, allowed = run(fq._prepared(U, "p", "lh", "from 'Files/extra/x.csv'"))
    assert allowed == ["ws/p/lh/Files/"]
    lh["q"] = (False, False)
    with pytest.raises(ApiError, match="can't read other"):
        run(fq._prepared(U, "p", "lh", "from 'Files/ext/*.csv'"))
    for bad, msg in (("from 'Files/../x.csv'", "Not a path"), ("from 'Files/ext/../../x'", "Not a path"), ("select 1", "Name the files"), ("from 's3://lakehouse/x.csv'", "Name the files")):
        with pytest.raises(ApiError, match=msg):
            run(fq._prepared(U, "p", "lh", bad))
    lh["p"] = (False, False)
    with pytest.raises(ApiError, match="can't read this"):
        run(fq.run(U, "p", "lh", "from 'Files/a.csv'"))
    lh["p"] = (True, False)
    with pytest.raises(ApiError, match="viewer"):
        run(fq.save(U, "p", "lh", "from 'Files/a.csv'", "bronze", "t"))
    with pytest.raises(ApiError, match="Not a lakehouse"):
        run(fq.run(U, "p", "other", "from 'Files/a.csv'"))
    with pytest.raises(ApiError, match="one statement"):
        run(fq.run(U, "p", "lh", "from 'Files/a.csv'; select 1"))


def test_a_query_end_to_end_with_a_stand_in_engine(lh, monkeypatch, tmp_path):
    got, policy = {}, {}

    def assume(p, session, seconds):
        policy.update(p=p, seconds=seconds)
        return {"AccessKeyId": "k", "SecretAccessKey": "s", "SessionToken": "t"}
    monkeypatch.setattr(lakefiles, "_assume", assume)
    monkeypatch.setattr(fq, "SOCKET", str(tmp_path / "s"))
    t = pa.table([[1, 2], [None, b"\x01"]], names=["a", "a"])
    buf = io.BytesIO()
    with pa.ipc.new_stream(buf, t.schema) as w:
        w.write_table(t)
    answer = [(b"A", buf.getvalue()[:50]), (b"A", buf.getvalue()[50:]), (b"Z", b"{}")]

    async def go(sql="from 'Files/a.csv'"):
        async def serve(r, w):
            got.update(json.loads(await r.readline()))
            for k, d in answer:
                w.write(k + struct.pack(">I", len(d)) + d)
            await w.drain()
            w.close()
        async with await asyncio.start_unix_server(serve, fq.SOCKET, limit=1 << 20):
            return await fq.run(U, "p", "lh", sql)
    cols, rows = run(go())
    assert cols == ["a", "a"] and rows == [(1, None), (2, "01")]
    assert got["allowed"] == ["s3://lakehouse/ws/p/lh/Files/"] and policy["seconds"] == 900 and "Put" not in json.dumps(policy) and not fq._busy
    answer[:] = [(b"E", json.dumps({"error": "No files found that match the pattern \"s3://lakehouse/ws/p/lh/Files/a.csv\""}).encode())]
    with pytest.raises(ApiError, match='"Files/a.csv"'):
        run(go())
    answer[:] = [(b"A", b"rubbish"), (b"Z", b"{}")]
    with pytest.raises(ApiError, match="can't be read"):
        run(go())
    answer[:] = [(b"A", b"x")]
    with pytest.raises(ApiError, match="isn't available"):
        run(go())
    assert not fq._busy


def test_a_result_as_a_table():
    import datetime as dt
    t = fq.tidy(pa.table({"A b": pa.array([1], pa.uint64()), "t": pa.array([dt.datetime(2026, 1, 1)], pa.timestamp("ns")), "n": pa.nulls(1),
                          "s": pa.array([{"x": 1}], pa.struct([("x", pa.uint8())])), "l": pa.array([[1]], pa.list_(pa.int16()))}))
    assert t.column_names == ["a_b", "t", "n", "s", "l"]
    assert [str(f.type) for f in t.schema] == ["decimal128(20, 0)", "timestamp[us]", "string", "struct<x: int32>", "list<item: int32>"]
    with pytest.raises(ApiError, match="Two columns"):
        fq.tidy(pa.table([[1], [2]], names=["a", "A"]))
    with pytest.raises(ApiError, match="cast it"):
        fq.tidy(pa.table({"d": pa.array([1], pa.duration("us"))}))


def test_examples_are_queries_on_files():
    for p in ("a/", "a.csv", "it's.parquet", "a.xlsx", "a.jsonl", ""):
        assert len(fq.paths(fq.example(p))) == 1


def test_a_file_from_a_link_goes_where_it_was_asked(monkeypatch):
    """(the address fetched isn't the place it's written to)"""
    import httpx
    from app import jobs, mcp_server as m
    jobs.init()
    put = {}

    async def lh(name, write=False):
        return "p"

    async def at(pid, lakehouse, path, write=False):
        return pid, lakehouse, path

    async def resolve(url):
        return httpx.URL("https://93.184.216.34/x.csv"), {"Host": "h"}, {}

    async def write(pid, lakehouse, path, data):
        put[path] = b"".join([x async for x in data])

    class Net:
        def get_extra_info(self, k):
            return ("93.184.216.34", 443)
    real = httpx.AsyncClient
    monkeypatch.setattr(m, "_lh", lh)
    monkeypatch.setattr(m, "_files_at", at)
    monkeypatch.setattr(m, "_resolve_public", resolve)
    monkeypatch.setattr(m.lakefiles, "write", write)
    monkeypatch.setattr(m.httpx, "AsyncClient", lambda **k: real(transport=httpx.MockTransport(
        lambda r: httpx.Response(200, content=b"a,b", extensions={"network_stream": Net()}))))
    for path, where in (("raw/c.csv", "raw/c.csv"), ("", "x.csv")):
        assert run(m.upload_file_from_url("lh", "https://good.example/x.csv", path)) == {"written": "Files/" + where, "size": 3} and put[where] == b"a,b"


def test_a_reader_of_a_shortcuts_source_gets_only_their_folders_of_it(lh):
    """The storage credentials cover only the folders of the shortcut's source the reader's roles give, never its
    siblings."""
    lh["scopes"]["q"] = ["Files/raw/d/"]                              # (a reader of the source: one folder of it)
    q, allowed = run(fq._prepared(U, "p", "lh", "from 'Files/ext/d/*.csv'"))
    assert "/ws/q/other/Files/raw/d/*.csv'" in q and allowed == ["ws/p/lh/Files/", "ws/q/other/Files/raw/d/"]
    q, allowed = run(fq._prepared(U, "p", "lh", "from 'Files/ext/d/x/y.csv'"))
    assert allowed[1] == "ws/q/other/Files/raw/d/x/"
    for outside in ("from 'Files/ext/e/*.csv'", "from 'Files/ext/*.csv'", "from 'Files/ext/x.csv'", "from 'Files/ext/*/a.csv'"):
        with pytest.raises(ApiError, match="data access roles"):
            run(fq._prepared(U, "p", "lh", outside))
