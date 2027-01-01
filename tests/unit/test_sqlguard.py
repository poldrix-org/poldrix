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
    assert isinstance(e.value, ApiError) and "nested too deeply" in str(e.value)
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
        for i in range(20):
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
