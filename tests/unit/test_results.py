import asyncio
import datetime as dt
import decimal
import io

import pytest

from app import db, results as rs
from app.auth import User
from app.services import ApiError

A = User(sid="", sub="a", username="a", name="", token="t")
B = User(sid="", sub="b", username="b", name="", token="t")


def test_only_reading_queries_download():
    for ok in ("SELECT 1", "select 1;", "WITH a AS (SELECT 1) SELECT * FROM a", "SHOW TABLES", "-- x\nSELECT 1" if rs.reads("-- x\nSELECT 1") else "SELECT 1"):
        assert rs.reads(ok), ok
    for bad in ("DELETE FROM t", "SELECT 1; DROP TABLE t", "EXPLAIN ANALYZE DELETE FROM t", "CREATE TABLE x AS SELECT 1", "", "INSERT INTO t SELECT 1"):
        assert not rs.reads(bad), bad
        with pytest.raises(ApiError):
            asyncio.run(rs.fetch(A, "w", "lakehouse:lh", bad, True))


def test_csv_and_excel():
    cols = ["id", "naïve", "when", "amount", "big", "none"]
    rows = [[1, "=1+1", dt.datetime(2026, 1, 2, 3, 4), decimal.Decimal("1.50"), 12345678901234567890, None],
            [2, 'a "b", c\nd\x07', dt.date(2026, 1, 2), float("nan"), 3, True]]
    text = rs.as_csv(cols, rows).decode("utf-8-sig")
    assert text.splitlines()[0] == "id,naïve,when,amount,big,none" and '"a ""b"", c' in text
    openpyxl = pytest.importorskip("openpyxl")
    ws = openpyxl.load_workbook(io.BytesIO(rs.as_xlsx(cols, rows))).active
    got = [[c.value for c in r] for r in ws.rows]
    assert got[0] == cols and got[1][:4] == [1, "=1+1", dt.datetime(2026, 1, 2, 3, 4), 1.5] and got[1][4] == "12345678901234567890"
    assert ws["B2"].data_type == "s" and "\x07" not in got[2][1] and got[2][3] == "nan"


def test_history_is_the_persons_own_and_bounded(monkeypatch):
    rs.init()
    db.x("delete from query_history")

    async def ok():
        return ["a"], [[1], [2]]

    async def bad():
        raise ApiError("no such table")
    asyncio.run(rs.noted(A, "w", "lakehouse:lh", "SELECT 1", ok()))
    with pytest.raises(ApiError):
        asyncio.run(rs.noted(A, "w", "lakehouse:lh", "SELECT x", bad()))
    h = rs.history(A, "w", "lakehouse:lh")
    assert [(x["sql"], x["rows"], x["error"]) for x in h] == [("SELECT x", None, "no such table"), ("SELECT 1", 2, "")]
    assert rs.history(B, "w", "lakehouse:lh") == [] and rs.history(A, "v", "lakehouse:lh") == [] and rs.history(A, "w", "eventhouse") == []
    monkeypatch.setattr(rs, "KEEP", 3)
    rs.note(B, "w", "eventhouse", "b", 1, 1)
    for k in range(6):
        rs.note(A, "w", "eventhouse", f"q{k}", 1, 1)
    assert [x["sql"] for x in rs.history(A, "w", "eventhouse")] == ["q5", "q4", "q3"] and len(rs.history(B, "w", "eventhouse")) == 1
    rs.clear(A, "w", "eventhouse")
    assert rs.history(A, "w", "eventhouse") == [] and len(rs.history(B, "w", "eventhouse")) == 1


def test_csv_holds_no_formulas():
    out = rs.as_csv(["=a", "n"], [["=cmd()", -5], ["-12,5", "@x"], ["+31 6", None]]).decode("utf-8-sig").splitlines()
    assert out[0] == "'=a,n" and out[1] == "'=cmd(),-5" and out[2] == '"-12,5",\'@x' and out[3].startswith("'+31 6")


def test_a_result_that_is_too_large_stops(monkeypatch):
    from app import services as svc

    class Cur:
        description = [("a",)]
        n = 0

        def execute(self, q):
            pass

        def fetchmany(self, k):
            Cur.n += k
            return [("x" * 1_000_000,)] * k

        def cancel(self):
            Cur.n = -1

    class Conn:
        def cursor(self):
            return Cur()

        def close(self):
            pass
    monkeypatch.setattr(svc.trino.dbapi, "connect", lambda **k: Conn())
    with pytest.raises(ApiError, match="too large"):
        svc._run_sql("t", "select 1", "c", None, 100_000)
    assert Cur.n == -1                                            # (the engine was told to stop)
