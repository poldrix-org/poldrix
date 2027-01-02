"""Ordinary SQL, also long and nested, is read and written; and what Studio tells from it."""
import time

import pytest
import sqlglot

from app import columnlineage, udf


def test_ordinary_sql_goes():
    deep = "select cast(x as row(a row(b array(row(c decimal(10,2), d map(varchar, array(row(e timestamp(6)))))))))"
    wide = "select " + ", ".join(f"cast(json_extract_scalar(p, '$.a{i}') as decimal(18,2)) as c{i}" for i in range(200))
    for sql in (deep, wide, "select * from (" * 15 + "select 1 as x" + ")" * 15):
        assert sqlglot.parse_one(sql, read="trino").sql(dialect="trino")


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
