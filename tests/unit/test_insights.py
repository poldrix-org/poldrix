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


def upkeep(table="ins_a.events.readings", fail=None):
    c, s, t = table.split(".")
    e = event(f'ALTER TABLE "{c}"."{s}"."{t}" EXECUTE optimize', () if fail else ((c, s, t),), kind="ALTER_TABLE_EXECUTE", sub="sa-a",
              fail=fail and {"errorCode": {"name": "GENERIC_INTERNAL_ERROR"}, "failureMessage": fail})
    e["context"]["source"] = ins.UPKEEP
    return e


def test_poldrix_own_queries_are_counted_apart(i):
    i.add(event("SELECT * FROM t")); i.add(upkeep()); i.add(upkeep(fail="gone"))
    assert len(i.rows("recent", "pa", 7)) == 3 and [r["sub"] for r in i.rows("recent", "pa", 7, own=False)] == ["ann"]
    t = i.totals("pa", 7, own=False)
    assert (t["n"], t["own"], t["own_failed"]) == (1, 2, 1) and i.totals("pa", 7)["n"] == 3
    # what ran before the maintenance had its own source: by what it does, and only as a workspace's identity
    sql = 'ALTER TABLE "a"."b"."c" EXECUTE optimize'
    assert ins.is_own("poldrix-studio", "sa-a", sql, "", {"sa-a"}) and not ins.is_own("poldrix-studio", "ann", sql, "", {"sa-a"})
    assert not ins.is_own("poldrix-studio", "sa-a", "SELECT * FROM a.b.c", "a.b.c", {"sa-a"}) and not ins.is_own("superset", "sa-a", sql, "", {"sa-a"})
    assert ins.is_own("poldrix-studio", "ann", "x", "a.b.c$files, a.b.c$snapshots", set()) and not ins.is_own("poldrix-studio", "ann", "x", "a.b.c, a.b.c$files", set())


def test_what_most_failures_have_in_common(i):
    assert i.failing("pa", 7) is None
    for _ in range(4):
        i.add(upkeep(fail="Failed to get status for file: x.parquet"))
    assert i.failing("pa", 7) is None                                       # (a few failures aren't a pattern)
    for _ in range(2):
        i.add(upkeep(fail="Failed to get status for file: x.parquet"))
    i.add(upkeep()); i.add(event("SELECT nope", fail={"errorCode": {"name": "COLUMN_NOT_FOUND"}, "failureMessage": "no column"}))
    f = i.failing("pa", 7)
    assert (f["table"], f["n"], f["total"], f["runs"], f["runs_failed"], f["what"], f["own"]) == ("ins_a.events.readings", 6, 7, 7, 6, "optimize", True)
    assert f["error"] == "Failed to get status for file: x.parquet" and i.failing("pb", 7) is None
    for k in range(20):                                                     # spread over many tables: nothing stands out
        i.add(event(f"SELECT * FROM t{k}", (("ins_a", "dbo", f"t{k}"),), fail={"errorCode": {"name": "X"}, "failureMessage": "y"}))
    assert i.failing("pa", 7) is None


def test_the_tests_queries_are_left_out_without_comparing_each_with_every_test_workspace(i):
    from app import testtraces
    testtraces.init()
    try:
        db.x("insert or ignore into test_workspaces values ('pb')")
        i.add(event("SELECT 1 FROM t")); i.add(event("SELECT 2 FROM x", (("ins_b", "dbo", "x"),)))
        i.add(event("SELECT 3 FROM t, x", (("ins_a", "dbo", "t"), ("ins_b", "dbo", "x"))))
        assert i.totals(None, 7)["n"] == 3 and i.totals(None, 7, tests=False)["n"] == 1
        with db.conn() as c:                                                # as on a busy install: many queries, many test workspaces
            c.executemany("insert or ignore into test_workspaces values (?)", [(f"tw-{k}",) for k in range(1500)])
            c.executemany("insert into trino_queries (query_id, at, sub, source, projects, tables, sql, shape, wall, error) values (?,?,?,?,?,?,?,?,1,'')",
                          [(f"q{k}", time.time(), "ann", "poldrix-studio", ",pa," if k % 9 else f",tw-{k % 1500},", "ins_a.dbo.t", "s", f"s{k % 50}") for k in range(20000)])
        t0 = time.process_time()
        n = i.totals(None, 7, tests=False)["n"]; i.rows("frequent", None, 7, tests=False); i.rows("people", None, 7, tests=False); i.failing(None, 7, tests=False)
        assert n == 1 + sum(1 for k in range(20000) if k % 9) and time.process_time() - t0 < 3      # (it took over 10 s)
    finally:
        db.x("delete from test_workspaces")


def test_an_existing_install_gets_its_own_queries_marked(i):
    i.add(event('SELECT * FROM "t$files"', (("ins_a", "dbo", "t$files"),))); i.add(event("SELECT * FROM t"))
    with db.conn() as c:
        c.execute("alter table trino_queries drop column own")
    ins.init(); ins.init()
    assert i.totals("pa", 7, own=False)["n"] == 1 and i.totals("pa", 7, own=False)["own"] == 1


def test_checks_are_known_by_their_table_and_not_as_their_source(i):
    e = event("SELECT count(*), count_if(x) FROM ins_a.dbo.t")
    e["context"]["source"] = i.checks_source("ins_a.dbo.t")
    assert i.add(e)
    r, = i.rows("recent", "pa", 7)
    assert (r["source"], r["checks"], i.titled(r)) == ("poldrix-checks", "ins_a.dbo.t", ("Checks", "ins_a.dbo.t")) and i.source_label(r["source"]) == "Quality checks"
    assert i.checks_source("ins_a.dbo.t\u00e9") == "poldrix-checks"                               # (a header: plain letters only)
    old = 'SELECT count(*), count_if(a IS NULL), count_if((a IS NULL) AND ("d" > 1)) FROM "ins_a"."dbo"."t"'
    assert i.checked_before(old, "") == "ins_a.dbo.t" and i.checked_before("SELECT count(*) FROM t", "ins_a.dbo.t") == ""


def test_a_query_that_writes_says_what_it_does(i):
    assert i.writes("-- nightly\nCREATE OR REPLACE TABLE gold.x AS SELECT 1", "", "ins_a") == ("Builds", "ins_a.gold.x")
    assert i.writes('insert into "ins_a"."dbo"."My t" select 1') == ("Adds to", "ins_a.dbo.My t")
    assert i.writes("MERGE INTO t USING s ON 1=1", "ins_a.dbo.t, ins_a.dbo.s") == ("Updates", "ins_a.dbo.t")
    assert i.writes("DELETE FROM a.b.c WHERE x") == ("Deletes from", "a.b.c") and i.writes("SELECT 'insert into x'") is None
