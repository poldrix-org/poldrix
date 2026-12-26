"""CORE-06 unit tests: Period-Locked Financial Snapshots & 'Why Did History Move?' Variance Diff."""
import asyncio
import json

import pytest

from app import audit, db, history, lakefiles, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="s1", sub="u-fpa", username="hannah", name="Hannah Brooks", token="")
run = asyncio.run


@pytest.fixture
def h_env(monkeypatch):
    db.init()
    audit.init()
    history.init()
    db.x("delete from period_locks")
    db.x("delete from table_restores")
    db.x("delete from audit")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w-fin" if c == "fin" else None)
    tags_created = []
    tags_removed = []
    monkeypatch.setattr(history, "_create_iceberg_tag", lambda tok, c, s, t, sid, tag, days: tags_created.append((c, s, t, sid, tag, days)))
    monkeypatch.setattr(history, "_remove_iceberg_tag", lambda tok, c, s, t, tag: tags_removed.append((c, s, t, tag)))
    return {"created": tags_created, "removed": tags_removed}


def test_validate_tag_and_build_variance_sql():
    assert history.validate_tag("2026-Q3-CLOSE") == "2026-Q3-CLOSE"
    for bad in ("", "main", "bad tag!", "../x"):
        with pytest.raises(ApiError):
            history.validate_tag(bad)

    sql = history.build_variance_sql("fin", "gold", "arr_bridge", 1001, ["account_id"], "arr", group_by="region", limit=25)
    assert "FOR VERSION AS OF 1001" in sql
    assert "FULL OUTER JOIN" in sql
    assert "'remapped'" in sql and "'value_changed'" in sql and "'added'" in sql and "'deleted'" in sql
    assert "place <= 25" in sql

    sql2 = history.build_variance_sql("fin", "gold", "arr_bridge", 1001, ["account_id"], "arr", compare_sid=1002)
    assert "FOR VERSION AS OF 1002" in sql2

    with pytest.raises(ApiError):
        history.build_variance_sql("fin", "gold", "arr_bridge", 1001, [], "arr")
    with pytest.raises(ApiError):
        history.build_variance_sql("fin", "gold", "arr_bridge", 1001, ['bad"col'], "arr")


def test_lock_unlock_listing_and_variance_diff(h_env, monkeypatch):
    async def fake_describe(user, c, s, t):
        return [{"name": "account_id", "type": "varchar"}, {"name": "region", "type": "varchar"}, {"name": "arr", "type": "double"}]

    async def fake_sql(user, sql, catalog=None, limit=None, **kw):
        if "$refs" in sql:
            return ["snapshot_id"], [(1001,)]
        if "$snapshots" in sql:
            return [], [(1002, 2000.0, "overwrite", 2, 1, 101, 0, 0, 0), (1001, 1000.0, "append", 100, 0, 100, 0, 0, 0)]
        if "HAVING count(*) > 1" in sql:
            return ["a", "b"], [(0, 0)]
        if "FULL OUTER JOIN" in sql:
            return ["key_id", "category", "locked_val", "current_val", "delta", "locked_group", "current_group", "n", "total"], [
                ("acct-99", "added", None, 18000.0, 18000.0, "", "EMEA", 1, 18000.0),
                ("acct-12", "value_changed", 10000.0, 6250.0, -3750.0, "EMEA", "EMEA", 1, -3750.0),
                ("acct-07", "remapped", 25000.0, 25000.0, 0.0, "EMEA", "DACH", 1, 0.0),
                ("acct-03", "deleted", 0.0, None, 0.0, "NA", "", 1, 0.0),
            ]
        if "sum(cast(" in sql and "FOR VERSION AS OF 1001" in sql:
            return ["t"], [(100000.0,)]
        if "sum(cast(" in sql:
            return ["t"], [(114250.0,)]
        return [], []

    monkeypatch.setattr(svc, "describe", fake_describe)
    monkeypatch.setattr(svc, "run_sql", fake_sql)

    # 1. Lock 2026-Q3-CLOSE
    lk = run(history.lock_period(U, "fin", "gold", "arr_bridge", "2026-Q3-CLOSE", note="Q3 board close"))
    assert lk["tag"] == "2026-Q3-CLOSE" and lk["snapshot_id"] == "1001"
    assert len(h_env["created"]) == 1 and h_env["created"][0][4] == "2026-Q3-CLOSE"
    assert len(db.q("select * from audit where action='Locked a period snapshot'")) == 1

    # Duplicate tag is refused (immutable close!)
    with pytest.raises(ApiError, match="already exists"):
        run(history.lock_period(U, "fin", "gold", "arr_bridge", "2026-Q3-CLOSE"))

    # listing() annotates snapshot 1001 with its Period Lock tag
    lst = run(history.listing(U, "fin", "gold", "arr_bridge"))
    s1001 = next(s for s in lst["states"] if s["id"] == "1001")
    assert s1001["tags"] == ["2026-Q3-CLOSE"] and len(lst["locks"]) == 1

    # 2. Run "Why Did History Move?" variance diff (with a simulated new column in current schema!)
    async def fake_describe_v2(user, c, s, t):
        return [{"name": "account_id", "type": "varchar"}, {"name": "region", "type": "varchar"},
                {"name": "arr", "type": "decimal(18,2)"}, {"name": "segment", "type": "varchar"}]
    monkeypatch.setattr(svc, "describe", fake_describe_v2)

    diff = run(history.variance_diff(U, "fin", "gold", "arr_bridge", "2026-Q3-CLOSE", ["account_id"], "arr", group_by="region"))
    assert diff["locked_total"] == 100000.0 and diff["current_total"] == 114250.0 and diff["net_delta"] == 14250.0
    assert diff["pct_change"] == 14.25
    assert diff["categories"]["added"]["count"] == 1 and diff["categories"]["added"]["delta"] == 18000.0
    assert diff["categories"]["value_changed"]["delta"] == -3750.0
    assert diff["categories"]["remapped"]["count"] == 1 and diff["categories"]["remapped"]["samples"][0]["to_group"] == "DACH"
    assert diff["schema_diff"]["added"] == ["segment"]
    assert diff["schema_diff"]["retyped"][0]["column"] == "arr"
    assert "added/backdated" in diff["summary"] and "attribute remap" in diff["summary"] and "schema changed" in diff["summary"]

    # 3. MCP tools work end-to-end
    from app import mcp_server as ms
    monkeypatch.setattr(ms, "me", lambda: U)
    async def _lh(name, write=False):
        return "w-fin"
    monkeypatch.setattr(ms, "_lh", _lh)
    assert len(run(ms.list_period_locks("fin", "gold", "arr_bridge"))["locks"]) == 1
    mcp_diff = run(ms.compare_period_variance("fin", "gold", "arr_bridge", "2026-Q3-CLOSE", ["account_id"], "arr", "region"))
    assert mcp_diff["net_delta"] == 14250.0
    lk2 = run(ms.lock_period_snapshot("fin", "gold", "arr_bridge", "2026-Q4-PRELIM", snapshot_id="1002", note="prelim"))
    assert lk2["tag"] == "2026-Q4-PRELIM"

    # 4. Unlock requires a reason and records audit entry
    with pytest.raises(ApiError, match="requires a reason"):
        run(ms.unlock_period_snapshot("fin", "gold", "arr_bridge", "2026-Q4-PRELIM", ""))
    un = run(ms.unlock_period_snapshot("fin", "gold", "arr_bridge", "2026-Q4-PRELIM", "re-running prelim close"))
    assert un["unlocked"] == "2026-Q4-PRELIM" and len(h_env["removed"]) == 1
    assert len(db.q("select * from audit where action='Unlocked a period snapshot'")) == 1


# ── the SQL itself, run (DuckDB: the two states as two tables) ──
@pytest.fixture
def two_states(h_env, monkeypatch):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()

    async def sql(user, q, catalog=None, limit=None, **kw):
        q = q.replace('"fin"."gold"."t" FOR VERSION AS OF 1001', "locked_t").replace('"fin"."gold"."t"', "now_t")
        cur = con.execute(q)
        return [d[0] for d in cur.description], cur.fetchall()

    async def describe(user, c, s, t):
        return []
    monkeypatch.setattr(svc, "run_sql", sql)
    monkeypatch.setattr(svc, "describe", describe)
    run(history.lock_period(U, "fin", "gold", "t", "Q3", snapshot="1001"))

    def fill(locked, now):
        for name, rows in (("locked_t", locked), ("now_t", now)):
            con.execute(f"create or replace table {name} (id integer, region varchar, amount double)")
            if rows:
                con.executemany(f"insert into {name} values (?,?,?)", rows)
    return fill


def _diff(**kw):
    return run(history.variance_diff(U, "fin", "gold", "t", "Q3", ["id"], "amount", group_by="region", **kw))


def test_totals_count_every_difference_not_only_the_examples(two_states):
    two_states([(1, "EMEA", 100.0)], [(1, "EMEA", 90.0), *((i, "EMEA", 10.0) for i in range(2, 202))])
    got = _diff(limit=5)
    c = got["categories"]
    assert c["added"]["count"] == 200 and c["added"]["delta"] == 2000.0 and len(c["added"]["samples"]) == 5
    assert c["value_changed"]["count"] == 1 and c["value_changed"]["delta"] == -10.0
    assert sum(x["delta"] for x in c.values()) == got["net_delta"] == 1990.0
    assert "+2,000.00 from 200 added" in got["summary"]


def test_a_group_that_was_or_became_empty_is_a_remap(two_states):
    two_states([(1, None, 5.0), (2, "NA", 5.0), (3, None, 5.0), (4, "NA", 5.0)], [(1, "EMEA", 5.0), (2, None, 5.0), (3, None, 5.0), (4, "EMEA", 7.0)])
    c = _diff()["categories"]
    assert c["remapped"]["count"] == 2 and c["remapped_and_changed"]["count"] == 1 and c["value_changed"]["count"] == 0
    assert {(x["key"], x["from_group"], x["to_group"]) for x in c["remapped"]["samples"]} == {("1", None, "EMEA"), ("2", "NA", None)}


def test_keys_that_dont_name_one_row_are_refused(two_states):
    two_states([(1, "EMEA", 5.0), (1, "NA", 5.0)], [(1, "EMEA", 5.0), (2, "NA", 5.0)])
    with pytest.raises(ApiError, match="doesn't name one row: 1 of its values"):
        _diff()


def test_a_tag_that_cant_be_removed_leaves_the_period_locked(h_env, monkeypatch):
    run(history.lock_period(U, "fin", "gold", "t", "Q3", snapshot="1001"))

    def broken(*a):
        raise RuntimeError("catalog away")
    monkeypatch.setattr(history, "_remove_iceberg_tag", broken)
    with pytest.raises(ApiError, match="stays locked: catalog away"):
        run(history.unlock_period(U, "fin", "gold", "t", "Q3", "reopen"))
    assert history.get_period_lock("fin", "gold", "t", "Q3") and not db.q("select 1 from audit where action='Unlocked a period snapshot'")
