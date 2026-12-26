"""CORE-07 unit tests: Zero-Copy Iceberg Table Branching & Safe Idempotent Partition-Aware Backfill Runner."""
import asyncio
import json

import pytest

from app import audit, db, lakefiles, pipelines, services as svc, tablebranch as tb
from app.auth import User
from app.services import ApiError

U = User(sid="s1", sub="u-de", username="de", name="Data Engineer", token="")
run = asyncio.run


@pytest.fixture
def tb_env(monkeypatch):
    db.init()
    audit.init()
    pipelines.init()
    tb.init()
    for t in ("iceberg_branches", "backfill_runs", "pipelines", "audit"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w-de" if c == "lh" else None)
    ops = {"created": [], "dropped": [], "merged": []}
    monkeypatch.setattr(tb, "_create_iceberg_branch", lambda tok, c, s, t, sid, br: ops["created"].append((c, s, t, sid, br)))
    monkeypatch.setattr(tb, "_drop_iceberg_branch", lambda tok, c, s, t, br: ops["dropped"].append((c, s, t, br)))
    monkeypatch.setattr(tb, "_fast_forward_branch", lambda tok, c, s, t, br: (ops["merged"].append(br) or 2002))
    return ops


def test_zero_copy_branch_lifecycle_diff_and_breaking_merge_guard(tb_env, monkeypatch):
    with pytest.raises(ApiError):
        tb.validate_branch("main")
    with pytest.raises(ApiError):
        tb.validate_branch("../bad")

    cur_schema = [[{"name": "id", "type": "bigint"}, {"name": "amount", "type": "double"}]]
    async def fake_describe(user, c, s, t):
        return cur_schema[0]
    async def fake_sql(user, sql, catalog=None, limit=None, **kw):
        if "$refs" in sql and "IN (" in sql:
            return ["name", "snapshot_id"], [("main", 1001), ("feat/pricing-v2", 2002)]
        if "$refs" in sql:
            return ["snapshot_id"], [(1001,)]
        if "FOR VERSION AS OF 1001" in sql:
            return ["n"], [(1000,)]
        if "FOR VERSION AS OF 2002" in sql:
            return ["n"], [(1050,)]
        return [], []
    monkeypatch.setattr(svc, "describe", fake_describe)
    monkeypatch.setattr(svc, "run_sql", fake_sql)

    br = run(tb.create_branch(U, "lh", "gold", "orders", "feat/pricing-v2", note="test new pricing join"))
    assert br["branch_name"] == "feat/pricing-v2" and br["base_snapshot_id"] == "1001"
    assert len(tb_env["created"]) == 1
    assert len(tb.list_branches("lh", "gold", "orders")) == 1
    assert len(tb.list_branches("lh")) == 1
    with pytest.raises(ApiError, match="already exists"):
        run(tb.create_branch(U, "lh", "gold", "orders", "feat/pricing-v2"))

    # Compatible schema + +50 rows -> merge allowed
    diff = run(tb.diff_branch(U, "lh", "gold", "orders", "feat/pricing-v2"))
    assert diff["main_rows"] == 1000 and diff["branch_rows"] == 1050 and diff["row_delta"] == 50
    assert diff["breaking_schema_change"] is False

    # Simulate breaking schema change (dropped `amount`) -> merge refused unless allow_breaking=True
    cur_schema[0] = [{"name": "id", "type": "bigint"}, {"name": "net_amount", "type": "decimal(18,2)"}]
    with pytest.raises(ApiError, match="breaking schema changes"):
        run(tb.merge_branch(U, "lh", "gold", "orders", "feat/pricing-v2"))

    merged = run(tb.merge_branch(U, "lh", "gold", "orders", "feat/pricing-v2", allow_breaking=True))
    assert merged["merged_snapshot_id"] == "2002" and tb_env["merged"] == ["feat/pricing-v2"]

    dropped = run(tb.drop_branch(U, "lh", "gold", "orders", "feat/pricing-v2"))
    assert dropped["dropped"] == "feat/pricing-v2" and tb.list_branches("lh", "gold", "orders") == []


def test_idempotency_checker_and_partition_planner():
    assert tb.check_idempotency("MERGE INTO lh.gold.t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.a")["pattern"] == "merge"
    assert tb.check_idempotency("DELETE FROM lh.gold.t WHERE dt >= DATE '{{start}}' AND dt < DATE '{{end}}'; INSERT INTO lh.gold.t SELECT * FROM s")["pattern"] == "delete_then_insert"
    assert tb.check_idempotency("INSERT OVERWRITE TABLE lh.gold.t SELECT * FROM s")["pattern"] == "insert_overwrite"
    assert tb.check_idempotency("CREATE OR REPLACE TABLE lh.gold.t AS SELECT 1")["pattern"] == "create_or_replace"

    bad = tb.check_idempotency("INSERT INTO lh.gold.t SELECT * FROM s WHERE dt = '{{start}}'")
    assert bad["idempotent"] is False and bad["pattern"] == "append_only_insert"

    days = tb.plan_partitions("2026-01-01", "2026-01-03", "day")
    assert len(days) == 3 and days[0] == {"partition": "2026-01-01", "start": "2026-01-01", "end": "2026-01-02"}
    weeks = tb.plan_partitions("2026-01-01", "2026-01-14", "week")
    assert len(weeks) == 2
    months = tb.plan_partitions("2026-11-01", "2027-01-15", "month")
    assert [m["partition"] for m in months] == ["2026-11", "2026-12", "2027-01"]

    with pytest.raises(ApiError):
        tb.plan_partitions("2026-02-01", "2026-01-01")
    with pytest.raises(ApiError):
        tb.plan_partitions("2026-01-01", "2026-01-02", "hour")


def test_backfill_pauses_and_restores_schedules_and_mcp_tools(tb_env, monkeypatch):
    # Insert a pipeline with 2 schedules (1 enabled, 1 disabled) in pipelines.settings
    pl_id = db.x(
        "insert into pipelines (project_id, name, steps, schedule, settings, created_by, created_at) values (?,?,?,?,?,?,?)",
        "w-de", "Daily Orders", "[]", "0 2 * * *",
        json.dumps({"schedules": [{"cron": "0 2 * * *", "on": True}, {"cron": "0 4 * * *", "on": False}]}),
        "de", 1.0,
    )

    executed = []
    schedule_states_during_run = []
    async def fake_sql(user, sql, catalog=None, limit=None, **kw):
        executed.append(sql)
        cur_s = json.loads(db.q("select settings from pipelines where id=?", pl_id)[0]["settings"])["schedules"]
        schedule_states_during_run.append(cur_s[0]["on"])
        if "2026-01-02" in sql and "FAIL_DAY2" in sql:
            raise ApiError("simulated partition failure")
        return [], []
    monkeypatch.setattr(svc, "run_sql", fake_sql)

    # Non-idempotent bare INSERT refused by default
    with pytest.raises(ApiError, match="not idempotent"):
        run(tb.run_backfill(U, "w-de", "lh", "gold", "orders", "INSERT INTO lh.gold.orders SELECT * FROM s WHERE dt='{{start}}'", "2026-01-01", "2026-01-02"))

    # Dry-run plans without executing SQL or pausing schedules
    dry = run(tb.run_backfill(
        U, "w-de", "lh", "gold", "orders",
        "DELETE FROM lh.gold.orders WHERE dt='{{start}}'; INSERT INTO lh.gold.orders SELECT * FROM s WHERE dt='{{start}}'",
        "2026-01-01", "2026-01-02", pause_pipeline_id=pl_id, dry_run=True,
    ))
    assert dry["status"] == "dry_run" and dry["partitions_done"] == 2 and executed == []

    # Live run pauses schedule 0 during replay and restores it afterwards!
    live = run(tb.run_backfill(
        U, "w-de", "lh", "gold", "orders",
        "DELETE FROM lh.gold.orders WHERE dt='{{start}}'; INSERT INTO lh.gold.orders SELECT * FROM s WHERE dt='{{start}}'",
        "2026-01-01", "2026-01-02", pause_pipeline_id=pl_id,
    ))
    assert live["status"] == "ok" and live["partitions_done"] == 2 and live["paused_schedules"] == [0]
    assert all(s is False for s in schedule_states_during_run)
    after_s = json.loads(db.q("select settings from pipelines where id=?", pl_id)[0]["settings"])["schedules"]
    assert after_s[0]["on"] is True and after_s[1]["on"] is False

    # Even if a partition fails mid-backfill, schedules are ALWAYS restored!
    failed = run(tb.run_backfill(
        U, "w-de", "lh", "gold", "orders",
        "DELETE FROM lh.gold.orders WHERE dt='{{start}}'; INSERT INTO lh.gold.orders SELECT 'FAIL_DAY2' WHERE '{{start}}'='{{start}}'",
        "2026-01-01", "2026-01-02", pause_pipeline_id=pl_id,
    ))
    assert failed["status"] == "failed" and failed["partitions_done"] == 1
    assert json.loads(db.q("select settings from pipelines where id=?", pl_id)[0]["settings"])["schedules"][0]["on"] is True
    assert len(tb.list_backfills("w-de")) == 3

    # MCP tools smoke check
    from app import mcp_server as ms
    monkeypatch.setattr(ms, "me", lambda: U)
    async def _lh(name, write=False):
        return "w-de"
    async def _ws(name):
        return {"project-id": "w-de", "project-name": name}
    monkeypatch.setattr(ms, "_lh", _lh)
    monkeypatch.setattr(ms, "_ws", _ws)
    assert len(run(ms.list_backfill_runs("DE"))["runs"]) == 3
    assert run(ms.list_table_branches("lh")) == {"branches": []}
