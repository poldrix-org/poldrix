"""SQL made to keep Studio busy: refused after a moment, wherever sqlglot reads or writes it (app/sqlguard.py)."""
import asyncio
import time

import pytest
import sqlglot
from support import repo_path

from app import audit, columnlineage, sqlguard, sqltools, udf
from app.services import ApiError


@pytest.fixture(autouse=True)
def soon(monkeypatch):
    monkeypatch.setattr(sqlguard, "MAX_CPU", 0.3)


@pytest.mark.parametrize("opens,closes", [("array[", "]"), ("decimal(", ")"), ("row(", ")"), ("varchar(", ")"), ("sort_array(1,", ")")])
def test_nested_sql_is_refused_in_time(opens, closes):
    sql = "select " + opens * 40 + "1" + closes * 40
    t = time.perf_counter()
    with pytest.raises(sqlglot.errors.ParseError) as e:
        sqlglot.parse_one(sql, read="trino")
    assert isinstance(e.value, ApiError) and "too deeply" in str(e.value)
    audit.tables_in(sql[:299])
    with pytest.raises(ApiError):
        sqltools.format_sql(sql)
    assert time.perf_counter() - t < 6
    assert sqlglot.parse_one("select 1", read="trino").sql() == "SELECT 1"                # (the next one has its own time)


def test_a_translation_that_repeats_its_argument_is_refused():
    tree = sqlglot.parse_one("select " + "greatest(" * 26 + "a" + ",1)" * 26, read="trino")
    with pytest.raises(ApiError):
        tree.sql(dialect="duckdb")


def test_many_texts_of_one_request_share_their_time(monkeypatch):
    monkeypatch.setattr(sqlguard, "BUDGET", 0.5)
    bad = "select " + "array[" * 40 + "1" + "]" * 40

    async def request():
        t = time.thread_time()
        for i in range(sqlguard.REFUSALS - 5):
            with pytest.raises(ApiError):
                sqlglot.parse_one(f"{bad} -- {i}", read="trino")
        assert sqlglot.parse_one("select a, count(*) from lh.gold.t where b > 1 group by a", read="trino")      # (ordinary SQL still goes)
        return time.thread_time() - t
    assert asyncio.run(request()) < 2.5
    with pytest.raises(ApiError):
        sqltools.format_sql(";".join([bad] * 50))                                   # (stops at the first)


def test_what_is_written_has_a_limit(monkeypatch):
    monkeypatch.setattr(sqlguard, "MAX_CPU", 2)
    tree = sqlglot.parse_one("select " + "xor(" * 16 + "a" * 2000 + ",1)" * 16, read="trino")
    with pytest.raises(ApiError):
        tree.sql(dialect="trino")


def test_many_pieces_share_one_longest_output(monkeypatch):
    monkeypatch.setattr(sqlguard, "MAX_CPU", 2)
    monkeypatch.setattr(sqlguard, "MAX_OUT", 2_000_000)
    one = "xor(" * 10 + "a" * 300 + ",1)" * 10
    sqlglot.parse_one("select " + one, read="trino").sql(dialect="trino")                 # (alone it fits)
    with pytest.raises(ApiError):
        sqlglot.parse_one("select " + ", ".join([one] * 30), read="trino").sql(dialect="trino")


def test_the_statements_of_one_request_share_one_longest_output(monkeypatch):
    monkeypatch.setattr(sqlguard, "MAX_CPU", 2)
    monkeypatch.setattr(sqlguard, "MAX_OUT", 2_000_000)
    one = "select " + "xor(" * 10 + "a" * 300 + ",1)" * 10

    async def request(n):
        return sqltools.format_sql(";".join([one] * n))
    assert asyncio.run(request(1))
    with pytest.raises(ApiError):
        asyncio.run(request(30))


def test_sql_too_long_to_read_is_refused_before_any_work_and_not_let_through(monkeypatch):
    from app import contracts
    sql = "select " + "1," * 4_000_000 + "1"
    t = time.perf_counter()
    with pytest.raises(ApiError, match="too long"):
        sqlglot.parse_one(sql, read="trino")
    contracts.check_sql(sql, "lh", "gold")                                                   # (a long query: Trino says)
    with pytest.raises(ApiError, match="contracts"):
        contracts.check_sql("drop table lh.gold.orders -- " + "x" * 600_000, "lh", "gold")
    assert time.perf_counter() - t < 2

    async def request():
        for _ in range(100):
            sqlglot.parse_one("select 1 -- " + "x" * 60_000, read="trino")
    with pytest.raises(ApiError):
        asyncio.run(request())


def test_after_many_refusals_the_rest_is_refused_at_once(monkeypatch):
    monkeypatch.setattr(sqlguard, "BUDGET", 0.5)
    bad = "select " + "array[" * 40 + "1" + "]" * 40

    async def request():
        t = time.thread_time()
        for i in range(1000):
            with pytest.raises(ApiError):
                sqlglot.parse_one(f"{bad} -- {i}", read="trino")
        return time.thread_time() - t
    assert asyncio.run(request()) < 4


def test_long_ordinary_work_in_one_task_goes(monkeypatch):
    """A job that reads and writes many long statements: past the budget each still gets what it needs."""
    monkeypatch.setattr(sqlguard, "BUDGET", 0.2)
    sql = "select " + ", ".join(f"cast(json_extract_scalar(p, '$.a{i}') as decimal(18,2)) as c{i}" for i in range(400))

    async def job():
        for _ in range(12):
            assert sqlglot.parse_one(sql, read="trino").sql(dialect="trino")
    asyncio.run(job())


def test_clearing_up_memory_isnt_the_texts_doing(monkeypatch):
    import gc
    monkeypatch.setattr(sqlguard, "MAX_CPU", 0.2)
    sql = "select " + ", ".join(f"a{i}" for i in range(300))
    real, slow = sqlguard._check, [True]

    def check():
        if slow and getattr(sqlguard._now, "until", None) is not None:      # (one long collection while it's read)
            slow.clear()
            sqlguard._collecting("start", {})
            t = time.thread_time()
            while time.thread_time() - t < 0.6:
                pass
            sqlguard._collecting("stop", {})
        real()
    monkeypatch.setattr(sqlguard, "_check", check)
    assert sqlglot.parse_one(sql, read="trino") and not slow and sqlguard._collecting in gc.callbacks


def test_ordinary_sql_goes():
    deep = "select cast(x as row(a row(b array(row(c decimal(10,2), d map(varchar, array(row(e timestamp(6)))))))))"
    wide = "select " + ", ".join(f"cast(json_extract_scalar(p, '$.a{i}') as decimal(18,2)) as c{i}" for i in range(200))
    for sql in (deep, wide, "select * from (" * 15 + "select 1 as x" + ")" * 15):
        assert sqlglot.parse_one(sql, read="trino").sql(dialect="trino")


def test_sqlglot_isnt_used_without_the_guard():
    """Every module imports services (which installs it), or is imported by one that does: the app always has it."""
    assert "sqlguard" in repo_path("studio/app/services.py").read_text()
    assert sqlglot.parser.Parser._poldrix_guard


def test_lineage_through_ctes_read_twice_stays_small():
    sql = "with c0 as (select a as x from t)" + "".join(
        f", c{i} as (select l.x + r.x as x from c{i - 1} l cross join c{i - 1} r)" for i in range(1, 40)) + " select x from c39"
    t = time.perf_counter()
    edges = columnlineage._edges(sql, "lh.gold.y", "lh", "gold")
    assert edges and len(edges) < 5 and time.perf_counter() - t < 5


@pytest.mark.parametrize("sql", ['select * from"producer"."gold"."people"', "select * from producer.gold.people",
                                 'select 1 "a ", p.* from producer.gold.people p, (select 1) ".b.c"'])
def test_a_function_names_no_other_lakehouse_however_its_written(sql, monkeypatch):
    monkeypatch.setattr(udf.db, "q", lambda *a: [{"catalog": "producer"}, {"catalog": "mine"}])
    assert udf.named(sql, ["mine"]) == {"producer"}


def test_the_steps_that_follow_each_step():
    from app import pipelines as pl
    steps = [{"name": "a"}, {"name": "b"}, {"name": "c", "after": '[{"step": "a", "on": "failure"}]'}]
    assert pl.followers(steps) == {"a": [("b", "success"), ("c", "failure")]}


def test_a_long_old_value_isnt_taken_apart():
    from app import madefrom
    assert madefrom.guess_text([("x" * 5000, {"a": "y"}), ("z" * 5000, {"a": "w"})], ["a"]) is None
