"""Query insights."""
import time

import pytest

from app import db, insights as ins


@pytest.fixture
def i():
    db.init(); ins.init()
    db.x("delete from trino_queries")
    db.x("insert or replace into lakehouses values (?,?,?,?,?,?)", "ins_a", "pa", "wa", "ins_a", "x", 0)
    db.x("insert or replace into lakehouses values (?,?,?,?,?,?)", "ins_b", "pb", "wb", "ins_b", "x", 0)
    yield ins
    db.x("delete from trino_queries")
    db.x("delete from lakehouses where catalog like 'ins_%'")


N = iter(range(10000, 99999))


def event(sql, inputs=(("ins_a", "dbo", "t"),), out=None, kind="SELECT", sub="ann", fail=None, wall=2.0):
    return {"metadata": {"queryId": f"20261124_010203_{next(N)}_abcde", "query": sql, "queryState": "FAILED" if fail else "FINISHED"},
            "context": {"principal": sub, "source": "poldrix-studio", "queryType": kind, "catalog": "ins_a"},
            "statistics": {"wallTime": wall, "cpuTime": "500ms", "totalBytes": 10, "outputRows": 3},
            "ioMetadata": {"inputs": [{"catalogName": c, "schema": s, "table": t} for c, s, t in inputs], "output": out},
            "failureInfo": fail, "createTime": time.time()}


def test_queries_belong_to_the_workspaces_they_touch(i):
    assert i.add(event("SELECT * FROM t WHERE a = 1"))
    assert i.add(event("SELECT *\nFROM t where a = 22"))
    assert i.add(event("INSERT INTO x SELECT 1", (), {"catalogName": "ins_b", "schema": "dbo", "table": "x"}, "INSERT", "bob", wall=9))
    assert [r["n"] for r in i.rows("frequent", "pa", 7)] == [2, 1] and i.totals(None, 7)["n"] == 3
    assert [r["n"] for r in i.rows("frequent", "pb", 7)] == [1] and i.totals("pb", 7)["people"] == 1 and i.totals("p", 7)["n"] == 0
    assert i.rows("slow", None, 7)[0]["avg"] == 9 and i.rows("recent", "pa", 7, "INSERT", "ann") == []
    assert {r["sub"]: r["n"] for r in i.rows("people", None, 7)} == {"ann": 2, "bob": 1} and i.rows("recent", None, 7)[0]["cpu"] == 0.5


def test_failures_and_what_is_not_kept(i):
    i.add(event("SELECT nope", fail={"errorCode": {"name": "COLUMN_NOT_FOUND"}, "failureMessage": "no column"}))
    assert i.rows("failed", "pa", 7)[0]["error"] == "COLUMN_NOT_FOUND: no column"
    assert not i.add(event("SHOW TABLES", (("ins_a", "information_schema", "tables"),)))
    assert not i.add(event("DESCRIBE t", (), kind="DESCRIBE")) and not i.add(event("CREATE CATALOG x USING iceberg", ()))
    assert not i.add({"metadata": {"queryId": "../x", "query": "a"}}) and not i.add({})
    i.prune(time.time() + 91 * 86400)
    assert i.totals(None, 90)["n"] == 0


def test_shapes_and_durations(i):
    assert i.shape("select 'it''s', 1 -- x") == i.shape("SELECT  'b',2") != i.shape("SELECT 'b'")
    assert i.shape("x in (1,2,3)") == i.shape("x in (4)") and i.seconds("1.50m") == 90 and i.seconds(None) == 0


def test_sorting_by_any_column():
    from app import db as d, insights as ins
    d.init()
    ins.init()
    d.x("delete from trino_queries")
    cols = [r["name"] for r in d.q("pragma table_info(trino_queries)")]
    now = __import__("time").time()
    for i, (sql, wall, by) in enumerate((("SELECT b", 5, 10), ("SELECT a", 1, 99), ("select c", 9, 50))):
        row = {"query_id": f"s{i}", "at": now - i, "sql": sql, "shape": sql, "wall": wall, "cpu": wall, "bytes": by, "rows": i, "sub": f"u{i}", "error": "", "tables": "", "source": "", "projects": ",p,"}
        row = {k: v for k, v in row.items() if k in cols}
        d.x(f"insert into trino_queries ({','.join(row)}) values ({','.join('?' * len(row))})", *row.values())
    got = lambda v, s="", dr="": "".join(r["sql"][-1] if "sql" in r else r["sub"][-1] for r in ins.rows(v, "p", 7, "", "", True, s, dr))     # noqa: E731
    assert got("recent") == "bac" and got("recent", "query") == "abc" and got("recent", "query", "desc") == "cba" and got("recent", "read") == "acb" and got("recent", "took", "asc") == "abc"
    assert got("slow") == "cba" and got("frequent", "read", "asc") == "bca" and got("people", "person") == "012" and got("people", "read") == "120"
    for v in ins.VIEWS:
        for k, _, _ in ins.COLUMNS[v]:
            for dr in ("asc", "desc"):
                ins.rows(v, "p", 7, "", "", True, k, dr)
        for bad in ("at; drop table audit", "nope", "sql desc --"):
            assert ins.ordered(v, bad, "x") == ins.ordered(v, "", "") and ins.rows(v, "p", 7, "", "", True, bad, "; x") == ins.rows(v, "p", 7)
    assert ins.ordered("recent", "took", "sideways")[1] == "desc"


def test_a_passkey_comes_first(monkeypatch):
    import asyncio
    from app import audit, people
    calls, kinds = [], []

    class R:
        def __init__(self, code, body=None):
            self.status_code, self.body = code, body

        def json(self):
            return self.body

    async def kc(method, path, **kw):
        calls.append((method, path))
        return R(200, [{"id": f"c{i}", "type": k} for i, k in enumerate(kinds)]) if method == "GET" else R(204)
    monkeypatch.setattr(people, "_kc", kc)
    sub = "00000000-0000-4000-8000-0000000000a1"
    go = lambda *k, s=sub: (kinds.__setitem__(slice(None), k), calls.clear(), asyncio.run(people.passkey_first(s)), [c for c in calls if c[0] == "POST"])[2:]     # noqa: E731
    assert go("password", "otp", "webauthn") == (True, [("POST", f"/users/{sub}/credentials/c2/moveToFirst")])
    for k in (("password", "webauthn", "otp"), ("password", "otp"), ("password", "webauthn"), ()):
        assert go(*k) == (False, [])
    assert go("otp", "webauthn", s="../x") == (False, []) and not calls
    audit.init()
    audit._credentials.clear()
    audit.signins([{"id": "pk1", "time": __import__("time").time() * 1000, "type": "UPDATE_CREDENTIAL", "userId": sub, "details": {"username": "ann"}}])
    assert audit._credentials == {sub}
    audit._credentials.clear()


def test_the_time_is_remembered_per_person():
    from app import db as d, insights as ins
    d.init()
    ins.init()
    d.x("delete from insights_range")
    assert ins.chosen("a") == "7d" and ins.chosen("a", "1d") == "1d" and ins.chosen("a") == "1d" and ins.chosen("b") == "7d" and ins.chosen("a", "nonsense") == "1d"
