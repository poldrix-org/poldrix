"""AI evals: the reference answers run, and right answers written differently still count as right."""
import pytest
from app import aievals


def test_every_reference_query_runs_and_answers_something():
    c = aievals._data()
    for q, ref in aievals.SQL_QUESTIONS:
        assert c.execute(ref).fetchall(), q


def test_a_right_answer_in_trino_counts():
    c = aievals._data()
    trino = "SELECT c.region, round(sum(o.amount), 1) AS total FROM dbo.orders o JOIN dbo.customers c ON o.customer_id = c.customer_id GROUP BY 1 ORDER BY 2 DESC"
    ref = dict(aievals.SQL_QUESTIONS)["Total sales amount per region, highest first."]
    assert aievals._norm(aievals.run_on_copy(c, trino)) == aievals._norm(c.execute(ref).fetchall())


def test_months_count_by_their_numbers():
    c = aievals._data()
    trino = ("SELECT date_trunc('month', CAST(order_date AS date)) AS m, sum(amount) AS s, sum(sum(amount)) OVER (ORDER BY date_trunc('month', CAST(order_date AS date))) "
             "FROM dbo.orders GROUP BY 1 ORDER BY 1")
    ref = dict(aievals.SQL_QUESTIONS)["Sales amount per month of 2026, with a running total."]
    assert aievals.same(aievals.run_on_copy(c, trino), c.execute(ref).fetchall(), True)


def test_a_wrong_answer_doesnt():
    c = aievals._data()
    ref = dict(aievals.SQL_QUESTIONS)["How many orders are there?"]
    assert aievals._norm(aievals.run_on_copy(c, "SELECT count(DISTINCT customer_id) FROM dbo.orders")) != aievals._norm(c.execute(ref).fetchall())


def test_sql_from_an_answer():
    assert aievals.sql_of("Here:\n```sql\nSELECT 1;\n```\nDone.") == "SELECT 1"


def test_extra_columns_are_fine_missing_ones_not():
    c = aievals._data()
    ref = dict(aievals.SQL_QUESTIONS)["For each region, the product with the highest sales amount."]
    with_totals = ("SELECT region, name, total FROM (SELECT c.region, p.name, sum(o.amount) AS total, row_number() OVER (PARTITION BY c.region ORDER BY sum(o.amount) DESC) AS rn "
                   "FROM dbo.orders o JOIN dbo.customers c ON c.customer_id = o.customer_id JOIN dbo.products p ON p.product_id = o.product_id GROUP BY c.region, p.name) t WHERE rn = 1")
    assert aievals.same(aievals.run_on_copy(c, with_totals), c.execute(ref).fetchall())
    assert not aievals.same(aievals.run_on_copy(c, "SELECT DISTINCT region FROM dbo.customers"), c.execute(ref).fetchall())


def test_a_models_sql_only_reads_and_stops_in_time(monkeypatch):
    import sqlite3
    from app import aievals as ev
    c = ev._data()
    assert ev.run_on_copy(c, "SELECT count(*) FROM dbo.customers")
    for bad in ("ATTACH DATABASE '/tmp/x.db' AS x", "PRAGMA writable_schema = 1", "DELETE FROM dbo.customers"):
        with pytest.raises(Exception):
            ev.run_on_copy(c, bad)
    monkeypatch.setattr(ev, "RUN_SECONDS", 0.5)
    with pytest.raises(sqlite3.OperationalError, match="interrupt"):
        ev.run_on_copy(c, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) SELECT count(*) FROM n")


def test_they_run_by_themselves_only_once_an_admin_turned_that_on(monkeypatch):
    import asyncio
    from app import aiconfig
    aiconfig.init()
    aievals.init()
    ran = []

    async def run(suite, by=""):
        ran.append(suite)
    monkeypatch.setattr(aievals, "run", run)
    monkeypatch.setattr(aievals, "board", lambda: [{"suite": s, "stale": True, "last": None, "model_now": "m"} for s in aievals.RUNNERS])
    db_default = aiconfig.setting("evals_auto", "")
    try:
        aiconfig.set_setting("evals_auto", "")                                    # (a new installation: nothing set)
        assert not aievals.automatic()

        async def changed():
            out = aievals.when_changed("t")
            await asyncio.gather(*aievals._tasks)
            return out
        assert asyncio.run(changed()) == [] and ran == []
        asyncio.run(asyncio.wait_for(_loop_without_the_wait(monkeypatch), 5))
        assert ran == []                                                          # (not after a start either)
        aievals.set_automatic(True)
        assert asyncio.run(changed()) == list(aievals.RUNNERS) and ran == list(aievals.RUNNERS)
        assert not aievals._tasks                                                 # (kept while running, let go when done)

        async def asked():                                                        # (an admin's Run works either way)
            aievals.set_automatic(False)
            out = aievals.schedule(["sql"], "admin")
            await asyncio.gather(*aievals._tasks)
            return out
        assert asyncio.run(asked()) == ["sql"] and ran[-1] == "sql"
    finally:
        aiconfig.set_setting("evals_auto", db_default)


async def _loop_without_the_wait(monkeypatch):
    real = aievals.asyncio.sleep

    async def no_wait(s):
        await real(0)
    monkeypatch.setattr(aievals.asyncio, "sleep", no_wait)
    await aievals.loop()
