"""Optimal refresh of materialized lake views: nothing when nothing changed, only the new rows of a plain view over one
table that only had appends, everything otherwise."""
import asyncio
import json

from app import lakeviews as lv

V = {"catalog": "lh", "schema": "silver", "name": "big", "deps": [("lh", "bronze", "orders")], "constraints": [],
     "select_sql": "SELECT id, amount FROM lh.bronze.orders AS o WHERE amount > 10"}


def plan(monkeypatch, was, snaps, history, v=V, full=False):
    async def snapshots(tables):
        return {".".join(t): snaps.get(".".join(t)) for t in tables}

    async def sql(user, q, cat):
        return ["snapshot_id", "parent_id", "operation"], history
    monkeypatch.setattr(lv, "_snapshots", snapshots)
    monkeypatch.setattr(lv, "_sql", sql)
    return asyncio.run(lv._plan(None, {**v, "inc": json.dumps(was) if was else None}, full))


def test_which_views_can_add_rows():
    assert lv.appendable(V["select_sql"]) is not None
    for q in ("SELECT region, sum(amount) FROM t GROUP BY region", "SELECT DISTINCT id FROM t", "SELECT * FROM a JOIN b ON a.id = b.id",
              "SELECT * FROM t ORDER BY id LIMIT 5", "SELECT id, row_number() OVER (ORDER BY id) FROM t", "SELECT * FROM t WHERE id IN (SELECT id FROM u)",
              "SELECT * FROM a UNION ALL SELECT * FROM b", "SELECT * FROM t OFFSET 10", "SELECT * FROM t FETCH FIRST 5 ROWS ONLY"):
        assert lv.appendable(q) is None, q


def test_reads_through_the_given_source_keeping_its_alias():
    t = lv.appendable(V["select_sql"])
    out = lv._with_source(V["select_sql"], t, 'SELECT * FROM "lh"."bronze"."orders" FOR VERSION AS OF 7')
    assert "FOR VERSION AS OF 7" in out and ") AS o WHERE" in out and out.count("orders") == 1


def test_the_plan(monkeypatch):
    d = lv._definition(V)
    now = {"lh.bronze.orders": 3, "lh.silver.big": 50}
    was = {"def": d, "snaps": {"lh.bronze.orders": 1}, "view_snap": 50}
    hist = [(1, None, "append"), (2, 1, "append"), (3, 2, "append")]
    p = plan(monkeypatch, was, now, hist)
    assert p["mode"] == "incremental" and p["ids"] == [3, 2] and p["new"] == 3
    assert plan(monkeypatch, {**was, "snaps": {"lh.bronze.orders": 3}}, now, hist)["mode"] == "unchanged"
    assert "delete" in plan(monkeypatch, was, now, [(1, None, "append"), (2, 1, "delete"), (3, 2, "append")])["why"]
    assert plan(monkeypatch, was, now, hist, full=True)["mode"] == "full"
    assert plan(monkeypatch, None, now, hist)["why"] == "first refresh"
    assert "its table changed" in plan(monkeypatch, {**was, "view_snap": 49}, now, hist)["why"]       # (somebody wrote to the view's table)
    assert "definition" in plan(monkeypatch, {**was, "def": "x"}, now, hist)["why"]
    assert "expired" in plan(monkeypatch, was, now, [(3, 2, "append")])["why"]
    agg = {**V, "select_sql": "SELECT count(*) AS n FROM lh.bronze.orders"}
    assert plan(monkeypatch, {**was, "def": lv._definition(agg)}, now, hist, v=agg)["mode"] == "full"
