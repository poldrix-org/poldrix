"""Copy sources: REST paging, credentials only to the connection's host, flattening; REST/SFTP options and connections."""
import asyncio
import importlib.util

import pytest

from app import connections as cn, db, pipelines as pl
from app.auth import User
from app.services import ApiError
from support import repo_path

spec = importlib.util.spec_from_file_location("copysources", repo_path("images/pipelines/poldrix_pipelines/copysources.py"))
cs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cs)
CONN = {"host": "api.example.com", "port": 443, "database": "/v1", "username": "bearer", "password": "tok", "options": ""}
U = User(sid="", sub="a", username="a", name="", token="t")


def run_pages(get, opts, path="/orders", conn=CONN):
    log = []
    out = [r for page in cs.pages(get, conn, path, opts, log.append) for r in page]
    return out, log


def test_page_numbers_until_a_short_page():
    seen = []

    def get(method, url, params, headers, basic, body):
        seen.append((url, dict(params), headers.get("Authorization")))
        p = params["page"]
        return 200, {}, {"data": [{"id": i} for i in range((p - 1) * 10, min(p * 10, 25))]}
    out, _ = run_pages(get, {"records": "data", "paging": "page", "size": 10})
    assert [r["id"] for r in out] == list(range(25)) and len(seen) == 4          # (on to an empty page: a short one may be a cap)
    assert seen[0][0] == "https://api.example.com/v1/orders" and seen[0][1] == {"page": 1, "per_page": 10} and seen[0][2] == "Bearer tok"


def test_cursor_and_query_auth():
    conn = {**CONN, "username": "query:api_key", "password": "k"}

    def get(method, url, params, headers, basic, body):
        start = int(params.get("cursor", 0))
        assert params["api_key"] == "k" and "Authorization" not in headers
        nxt = start + 10 if start + 10 < 25 else None
        return 200, {}, {"data": [{"id": i} for i in range(start, min(start + 10, 25))], "meta": {"next": nxt}}
    out, _ = run_pages(get, {"records": "data", "paging": "cursor", "cursor_param": "cursor", "cursor_from": "meta.next"}, conn=conn)
    assert [r["id"] for r in out] == list(range(25))


def test_link_paging_never_leaves_the_host():
    urls = []

    def get(method, url, params, headers, basic, body):
        urls.append(url)
        n = len(urls)
        nxt = f"https://api.example.com/v1/orders?page={n + 1}" if n < 3 else "https://evil.example.com/steal?page=4"
        return 200, {"Link": f'<{nxt}>; rel="next"'}, [{"id": n}]
    out, log = run_pages(get, {"paging": "link"})
    assert len(out) == 3 and all(u.startswith("https://api.example.com/") for u in urls)
    assert any("another host" in m for m in log)


def test_max_pages_and_records_path_errors():
    def get(method, url, params, headers, basic, body):
        return 200, {}, {"data": [{"id": params["page"]}]}
    with pytest.raises(cs.Problem, match="max_pages"):                       # (more than it may read: partial data isn't written)
        run_pages(get, {"records": "data", "paging": "page", "max_pages": 4})

    def bad(method, url, params, headers, basic, body):
        return 200, {}, {"data": "nope"}
    with pytest.raises(cs.Problem, match="not a list"):
        run_pages(bad, {"records": "data"})


def test_flattening():
    cols, rows = cs.flatten([{"id": 1, "customer": {"name": "a", "city": "Delft"}, "tags": ["x"], "Total €": 2},
                             {"id": 2, "customer": {"name": "b"}, "tags": [], "Total €": "3"}, 7])
    assert cols == ["id", "customer_name", "customer_city", "tags", "total", "value"]
    assert rows[0][3] == '["x"]' and rows[1][4] == "3" and rows[0][4] == "2"          # (mixed kinds: text)
    assert rows[1][2] is None and rows[2][5] == 7 and rows[0][0] == 1


def test_auth_kinds():
    assert cs.auth_of({**CONN, "username": "basic:alice", "password": "pw"}) == ({}, {}, ("alice", "pw"))
    assert cs.auth_of({**CONN, "username": "header:X-API-Key", "password": "k"}) == ({"X-API-Key": "k"}, {}, None)
    assert cs.auth_of({**CONN, "username": "none", "password": ""}) == ({}, {}, None)
    assert cs.base_url({**CONN, "options": '{"plain": true}', "port": 8080, "database": ""}) == "http://api.example.com:8080"


def test_rest_options_checked():
    assert pl.rest_options('{"records": "data.items", "paging": "page", "size": 50}')["size"] == 50
    for bad, msg in (('{"paging": "sideways"}', "paging is"), ('{"size": 0}', "whole number"), ('{"nope": 1}', "unknown options"),
                     ('{"paging": "cursor"}', "cursor paging"), ('{"records": "a b"}', "path of field names"), ("[1]", "JSON object")):
        with pytest.raises(ApiError, match=msg):
            pl.rest_options(bad)


def test_rest_and_sftp_connections(monkeypatch):
    saved = []
    monkeypatch.setattr(cn, "check_host", lambda h, p: "203.0.113.5")
    monkeypatch.setattr(cn.db, "x", lambda *a: saved.append(a))
    asyncio.run(cn.save("w1", "rest", "crm-api", "api.example.com", 0, "/v1", "header:X-API-Key", "k", U, test=False))
    assert saved[-1][5] == 443 and saved[-1][7] == "header:X-API-Key"
    asyncio.run(cn.save("w1", "rest", "open-api", "api.example.com", 0, "", "", "", U, test=False))
    assert saved[-1][7] == "none"
    with pytest.raises(ApiError, match="REST auth"):
        asyncio.run(cn.save("w1", "rest", "x", "api.example.com", 0, "", "digest:me", "k", U, test=False))
    with pytest.raises(ApiError, match="token, password or key"):
        asyncio.run(cn.save("w1", "rest", "x", "api.example.com", 0, "", "bearer", "", U, test=False))
    with pytest.raises(ApiError, match="host key"):
        asyncio.run(cn.save("w1", "sftp", "s", "sftp.example.com", 0, "md5:aa", "u", "pw", U, test=False))
    asyncio.run(cn.save("w1", "sftp", "s", "sftp.example.com", 0, "SHA256:" + "A" * 43, "u", "pw", U, test=False))
    assert saved[-1][5] == 22


def test_copy_steps_validated(monkeypatch):
    db.init()
    kinds = {"api": "rest", "files": "sftp", "pg": "postgres"}
    monkeypatch.setattr(cn, "get", lambda pid, name, with_secret=False: {"kind": kinds[name]})
    ok = [{"kind": "copy", "connection": "api", "lakehouse": "lh", "source_url": "/orders", "target": "raw.orders", "mode": "append",
           "parameters": '{"records": "data", "paging": "page"}'},
          {"kind": "copy", "connection": "files", "lakehouse": "lh", "source_url": "/outgoing/*.csv", "target": "Files/in", "mode": "append"},
          {"kind": "copy", "connection": "files", "lakehouse": "lh", "source_url": "/outgoing/a.csv", "target": "raw.a", "mode": "overwrite"}]
    for s in ok:
        pl._validate_rendered("w1", [{**s, "name": "c"}], None)
    for s, msg in (({**ok[0], "source_url": "orders"}, "path"), ({**ok[1], "source_url": "/a/../etc/passwd"}, "path on the server"),
                   ({**ok[1], "mode": "upsert"}, "as they are"), ({**ok[0], "target": "Files/x"}, "schema"),
                   ({"kind": "copy", "connection": "pg", "lakehouse": "lh", "target": "raw.t"}, "source query")):
        with pytest.raises(ApiError, match=msg):
            pl._validate_rendered("w1", [{**s, "name": "c"}], None)


def test_a_page_that_does_not_move_fails():
    def same(method, url, params, headers, basic, body):
        return 200, {}, {"data": [{"id": 1}, {"id": 2}]}                       # (the API ignores the page parameter)
    with pytest.raises(cs.Problem, match="same as the one before"):
        run_pages(same, {"records": "data", "paging": "page", "page_param": "pg"})

    def stuck(method, url, params, headers, basic, body):
        return 200, {}, {"data": [{"id": int(params.get("c", 0)) + 1}], "next": "7"}
    with pytest.raises(cs.Problem, match="came back again"):
        run_pages(stuck, {"records": "data", "paging": "cursor", "cursor_param": "c", "cursor_from": "next"})


def test_same_origin_as_requests_reads_it():
    base = "https://api.example.com/v1"
    assert cs.same_origin("https://api.example.com/v1/x?page=2", base)
    for bad in ("https://evil.com\\@api.example.com/x", "https://user@api.example.com/x", "https://evil.com/x", "http://api.example.com/x",
                "https://api.example.com:8443/x", "https://api.example.com:99999/x", "https://api.example.com/x\ny"):
        assert not cs.same_origin(bad, base), bad


def test_sftp_wildcards_skip_hidden_and_fresh_files():
    import stat
    import types
    now = 10_000
    files = [("a.csv", now - 600), (".hidden.csv", now - 600), ("b.csv.part", now - 600), ("c.csv", now - 10), ("d.txt", now - 600)]
    ent = [types.SimpleNamespace(filename=n, st_mode=stat.S_IFREG, st_size=1, st_mtime=t) for n, t in files]
    sftp = types.SimpleNamespace(listdir_iter=lambda folder: iter(ent))
    assert [p for p, _, _ in cs.matching(sftp, "/out/*.csv*", now=now)] == ["/out/a.csv"]
