"""CORE-07 unit tests: Zero-Copy Iceberg Table Branching & Safe Idempotent Partition-Aware Backfill Runner."""
import asyncio
import json

import pytest

from app import audit, db, jobs, lakefiles, pipelines, services as svc, tablebranch as tb
from app.auth import User
from app.services import ApiError

U = User(sid="s1", sub="u-de", username="de", name="Data Engineer", token="")
run = asyncio.run


@pytest.fixture
def tb_env(monkeypatch):
    db.init()
    audit.init()
    jobs.init()
    pipelines.init()
    tb.init()
    for t in ("iceberg_branches", "backfill_runs", "pipelines", "audit"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w-de" if c == "lh" else None)
    ops = {"created": [], "dropped": [], "merged": []}
    monkeypatch.setattr(tb, "_create_iceberg_branch", lambda tok, c, s, t, sid, br: ops["created"].append((c, s, t, sid, br)))
    monkeypatch.setattr(tb, "_drop_iceberg_branch", lambda tok, c, s, t, br: ops["dropped"].append((c, s, t, br)))
    monkeypatch.setattr(tb, "_fast_forward_branch", lambda tok, c, s, t, br, main, head: (ops["merged"].append((br, main, head)) or head))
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
        if "$refs" in sql:
            made = len(tb_env["created"]) > len(tb_env["dropped"])
            return ["name", "snapshot_id"], [("main", 1001, "BRANCH"), *([("feat/pricing-v2", 2002, "BRANCH")] if made else [])]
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
    assert merged["merged_snapshot_id"] == "2002" and tb_env["merged"] == [("feat/pricing-v2", 1001, 2002)]

    dropped = run(tb.drop_branch(U, "lh", "gold", "orders", "feat/pricing-v2"))
    assert dropped["dropped"] == "feat/pricing-v2" and tb.list_branches("lh", "gold", "orders") == []


T = "lh.gold.t"
WINDOW = "dt >= DATE '{{start}}' AND dt < DATE '{{end}}'"


@pytest.mark.parametrize("sql, pattern", [
    ("MERGE INTO lh.gold.t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.a", "merge"),
    (f"DELETE FROM lh.gold.t WHERE {WINDOW}; INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}", "delete_then_insert"),
    (f"DELETE FROM gold.t WHERE ({WINDOW}) AND region = 'a;b'; INSERT INTO gold.t SELECT * FROM s WHERE {WINDOW} -- done; really", "delete_then_insert"),
    ("DELETE FROM lh.gold.t WHERE dt = DATE '{{start}}'; INSERT INTO lh.gold.t SELECT * FROM s WHERE DATE '{{start}}' = date(at)", "delete_then_insert"),
])
def test_what_can_be_replayed_is_accepted(sql, pattern):
    got = tb.check_idempotency(sql, T, 30)
    assert got["idempotent"] is True and got["pattern"] == pattern, got


@pytest.mark.parametrize("sql, why", [
    ("CREATE OR REPLACE TABLE lh.gold.t AS SELECT * FROM s WHERE dt = '{{start}}'", "only the last one's rows"),
    ("INSERT OVERWRITE TABLE lh.gold.t SELECT * FROM s", "no INSERT OVERWRITE"),
    ("INSERT INTO lh.gold.t SELECT * FROM s WHERE dt = '{{start}}'", "not idempotent"),
    ("MERGE INTO lh.gold.t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.a; INSERT INTO lh.gold.log SELECT 1", "writes lh.gold.log"),
    ("MERGE INTO lh.gold.t USING s ON 1 = 0 WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)", "on a key"),
    ("MERGE INTO lh.gold.t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = t.n + s.n", "counts it twice"),
    (f"DELETE FROM lh.gold.other WHERE {WINDOW}; INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}", "writes lh.gold.other"),
    (f"DELETE FROM lh.gold.t WHERE 1 = 0; INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}", "just the window"),
    (f"DELETE FROM lh.gold.t; INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}", "just the window"),
    (f"DELETE FROM lh.gold.t WHERE {WINDOW} OR true; INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}", "just the window"),
    (f"DELETE FROM lh.gold.t WHERE dt >= DATE '{{{{start}}}}'; INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}", "just the window"),
    (f"DELETE FROM lh.gold.t WHERE dt BETWEEN DATE '{{{{start}}}}' AND DATE '{{{{end}}}}'; INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}", "just the window"),
    (f"DELETE FROM lh.gold.t WHERE {WINDOW}; INSERT INTO lh.gold.t SELECT * FROM s", "read just the window"),
    (f"INSERT INTO lh.gold.t SELECT * FROM s WHERE {WINDOW}; DELETE FROM lh.gold.t WHERE {WINDOW}", "not idempotent"),
    ("TRUNCATE TABLE lh.gold.t", "Could not verify"),
])
def test_what_would_lose_or_repeat_rows_is_refused(sql, why):
    got = tb.check_idempotency(sql, T, 30)
    assert got["idempotent"] is False and why in got["reason"], got


def test_idempotency_depends_on_the_windows():
    replace = "CREATE OR REPLACE TABLE lh.gold.t AS SELECT 1 AS a"
    assert tb.check_idempotency(replace, T, 1)["idempotent"] is True
    assert tb.check_idempotency(replace, T, 2)["never"] is True               # (force=True doesn't help either)
    one_day = "DELETE FROM lh.gold.t WHERE dt = '{{start}}'; INSERT INTO lh.gold.t SELECT * FROM s WHERE dt = '{{start}}'"
    assert tb.check_idempotency(one_day, T, 5, "day")["idempotent"] is True
    assert tb.check_idempotency(one_day, T, 5, "week")["idempotent"] is False  # (only the week's first day)


def test_partition_planner():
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
    assert live["status"] == "ok" and live["partitions_done"] == 2 and live["paused_schedules"] == 1
    assert all(s is False for s in schedule_states_during_run)
    after_s = json.loads(db.q("select settings from pipelines where id=?", pl_id)[0]["settings"])["schedules"]
    assert after_s[0]["on"] is True and after_s[1]["on"] is False

    # Even if a partition fails mid-backfill, schedules are ALWAYS restored!
    failed = run(tb.run_backfill(
        U, "w-de", "lh", "gold", "orders",
        "DELETE FROM lh.gold.orders WHERE dt='{{start}}'; INSERT INTO lh.gold.orders SELECT 'FAIL_DAY2' FROM s WHERE dt='{{start}}'",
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

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(ms.nbstore, "access", access)
    assert len(run(ms.list_backfill_runs("DE"))["runs"]) == 3
    assert run(ms.list_table_branches("lh")) == {"branches": []}


def _pipeline(schedules):
    return db.x("insert into pipelines (project_id, name, steps, schedule, settings, created_by, created_at) values (?,?,?,?,?,?,?)",
                "w-de", f"P{db.now()}", "[]", schedules[0]["cron"], json.dumps({"schedules": schedules}), "de", 1.0)


def _schedules(pl_id):
    return json.loads(db.q("select settings from pipelines where id=?", pl_id)[0]["settings"])["schedules"]


REPLAY = "DELETE FROM lh.gold.orders WHERE dt='{{start}}'; INSERT INTO lh.gold.orders SELECT * FROM s WHERE dt='{{start}}'"


def test_a_long_backfill_goes_on_as_a_job_and_restores_schedules_by_what_they_say(tb_env, monkeypatch):
    jobs.init()
    pl_id = _pipeline([{"cron": "0 2 * * *"}, {"cron": "0 4 * * *", "on": False}])

    async def scenario():
        go = asyncio.Event()

        async def slow(user, sql, catalog=None, **kw):
            await go.wait()
            return [], []
        monkeypatch.setattr(svc, "run_sql", slow)
        got = await tb.run_backfill(U, "w-de", "lh", "gold", "orders", REPLAY, "2026-01-01", "2026-01-02", pause_pipeline_id=pl_id, wait_seconds=0.05)
        assert got["status"] == "running" and jobs.get(got["job"])["status"] == "running"
        assert [e.get("on", True) for e in _schedules(pl_id)] == [False, False]
        with pytest.raises(ApiError, match="still running"):
            await tb.run_backfill(U, "w-de", "lh", "gold", "orders", REPLAY, "2026-01-01", "2026-01-02")
        with pytest.raises(ApiError, match="switched off already"):
            await tb.run_backfill(U, "w-de", "lh", "gold", "t2", REPLAY.replace("orders", "t2"), "2026-01-01", "2026-01-02", pause_pipeline_id=pl_id)
        # someone adds a schedule in front meanwhile: the places shift
        db.x("update pipelines set settings=? where id=?", json.dumps({"schedules": [{"cron": "0 1 * * *", "on": False}, *_schedules(pl_id)]}), pl_id)
        go.set()
        for _ in range(100):
            if jobs.get(got["job"])["status"] != "running":
                break
            await asyncio.sleep(0.01)
        return got
    got = run(scenario())
    assert jobs.get(got["job"])["status"] == "success"
    assert tb.list_backfills("w-de")[0]["status"] == "ok"
    assert {e["cron"]: e.get("on", True) for e in _schedules(pl_id)} == {"0 1 * * *": False, "0 2 * * *": True, "0 4 * * *": False}


def test_a_restart_during_a_backfill_switches_the_schedules_on_again(tb_env):
    pl_id = _pipeline([{"cron": "0 2 * * *", "on": False}, {"cron": "0 4 * * *", "on": False}])
    db.x("insert into backfill_runs (project_id, table_ref, status, paused_schedules, pipeline_id) values (?,?,?,?,?)",
         "w-de", "lh.gold.orders", "running", json.dumps([{"cron": "0 2 * * *"}]), pl_id)
    assert tb.repair() == 1 and tb.repair() == 0
    assert [e.get("on", True) for e in _schedules(pl_id)] == [True, False]
    assert tb.list_backfills("w-de")[0]["status"] == "interrupted"


def test_a_backfill_names_a_pipeline_of_its_own_workspace(tb_env):
    with pytest.raises(ApiError, match="isn't in this workspace"):
        run(tb.run_backfill(U, "w-de", "lh", "gold", "orders", REPLAY, "2026-01-01", "2026-01-02", pause_pipeline_id=999999))
    assert tb.list_backfills("w-de") == []


# ── the merge, on a real Iceberg table ──
@pytest.fixture
def iceberg(tmp_path):
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("s")
    rows = lambda *ids: pa.table({"id": pa.array(ids, pa.int64())})                    # noqa: E731
    t = cat.create_table("s.t", schema=rows(1).schema)
    t.append(rows(1, 2))
    t.manage_snapshots().create_branch(snapshot_id=t.current_snapshot().snapshot_id, branch_name="feat").commit()
    return cat, rows


def _heads(t, branch="feat"):
    return t.metadata.refs["main"].snapshot_id, t.metadata.refs[branch].snapshot_id


def _ids(cat):
    return sorted(cat.load_table("s.t").scan().to_arrow()["id"].to_pylist())


def test_merge_moves_main_forward_and_never_discards_its_rows(iceberg):
    cat, rows = iceberg
    t = cat.load_table("s.t")
    with pytest.raises(ApiError, match="nothing to merge"):
        tb._fast_forward(t, "feat", *_heads(t))
    t.append(rows(3), branch="feat")
    t = cat.load_table("s.t")
    tb._fast_forward(t, "feat", *_heads(t))
    assert _ids(cat) == [1, 2, 3]

    # rows land in main, and others on the branch: refused, and main keeps its own
    t = cat.load_table("s.t")
    t.append(rows(4), branch="feat")
    t.append(rows(5, 6))
    t = cat.load_table("s.t")
    with pytest.raises(ApiError, match="would discard them"):
        tb._fast_forward(t, "feat", *_heads(t))
    assert _ids(cat) == [1, 2, 3, 5, 6]


def test_merge_is_refused_when_main_is_written_during_it_or_since_the_comparison(iceberg):
    cat, rows = iceberg
    cat.load_table("s.t").append(rows(3), branch="feat")
    seen = cat.load_table("s.t")                          # (loaded before the write below: its commit must fail)
    heads = _heads(seen)
    cat.load_table("s.t").append(rows(9))
    with pytest.raises(ApiError, match="changed since"):
        tb._fast_forward(seen, "feat", *heads)
    with pytest.raises(ApiError, match="changed since"):
        tb._fast_forward(cat.load_table("s.t"), "feat", *heads)
    assert _ids(cat) == [1, 2, 9]


def test_what_the_table_has_counts_not_the_note_of_a_branch(tb_env, monkeypatch):
    refs = {"main": 7}

    async def sql(user, q, catalog=None, limit=None, **kw):
        return [], [(n, s, "TAG" if n.endswith("CLOSE") else "BRANCH") for n, s in refs.items()]

    async def describe(*a):
        return []
    monkeypatch.setattr(svc, "run_sql", sql)
    monkeypatch.setattr(svc, "describe", describe)
    run(tb.create_branch(U, "lh", "gold", "orders", "x"))
    run(tb.create_branch(U, "lh", "gold", "orders", "x", note="the table was made again"))
    assert [b["note"] for b in tb.list_branches("lh")] == ["the table was made again"]
    run(tb.drop_branch(U, "lh", "gold", "orders", "x"))                        # (expired: only the note goes)
    assert tb.list_branches("lh") == [] and tb_env["dropped"] == []
    refs["y"] = 8
    with pytest.raises(ApiError, match="already exists"):                     # (made outside Studio: not moved)
        run(tb.create_branch(U, "lh", "gold", "orders", "y"))
    run(tb.drop_branch(U, "lh", "gold", "orders", "y"))                        # (but it can be removed)
    assert tb_env["dropped"] == [("lh", "gold", "orders", "y")]
    with pytest.raises(ApiError, match="not found"):
        run(tb.drop_branch(U, "lh", "gold", "orders", "z"))
    refs["2026-Q3-CLOSE"] = 9                                                   # (a period lock isn't dropped as a branch)
    for go in (tb.drop_branch, tb.create_branch):
        with pytest.raises(ApiError, match="period lock"):
            run(go(U, "lh", "gold", "orders", "2026-Q3-CLOSE"))
    assert len(tb_env["dropped"]) == 1


def test_what_is_deleted_for_good_leaves_no_branches_or_backfills(tb_env):
    for cat in ("lh", "lh2"):
        db.x("insert into iceberg_branches (catalog, schema_name, table_name, branch_name) values (?,'s','t','b')", cat)
        db.x("insert into backfill_runs (project_id, table_ref, status) values (?,?,'ok')", "w-" + cat, cat + ".s.t")
    tb.forget_lakehouse("lh")
    assert [b["catalog"] for b in tb.list_branches("lh") + tb.list_branches("lh2")] == ["lh2"]
    assert tb.list_backfills("w-lh") == [] and len(tb.list_backfills("w-lh2")) == 1
    tb.forget_table("lh2", "s", "t")
    tb.forget_workspace("w-lh2")
    assert tb.list_branches("lh2") == [] and tb.list_backfills("w-lh2") == []


def test_a_backfill_keeps_a_tables_contract(tb_env, monkeypatch):
    from app import contracts
    monkeypatch.setattr(contracts, "contract", lambda c, s, t: {"columns": [("id", "bigint")]} if (c, s, t) == ("lh", "gold", "orders") else None)
    monkeypatch.setattr(contracts, "readers", lambda *a: [])
    sql = "CREATE OR REPLACE TABLE lh.gold.orders AS SELECT * FROM lh.silver.o WHERE d >= DATE '{{start}}' AND d < DATE '{{end}}'"
    go = lambda q: run(tb.run_backfill(U, "w-de", "lh", "gold", "orders", q, "2026-01-01", "2026-01-01", dry_run=True, force=True))      # noqa: E731
    with pytest.raises(ApiError, match="breaks the contract"):
        go(sql)
    assert tb.list_backfills("w-de") == []
    assert go(contracts.CONFIRM + "\n" + sql)["status"] == "dry_run"


def test_long_sql_over_many_windows_is_read_once(tb_env, monkeypatch):
    from app import contracts
    seen = []
    monkeypatch.setattr(contracts, "check_sql", lambda q, *a: seen.append(q))
    sql = REPLAY + " -- " + "x" * 5000
    got = run(tb.run_backfill(U, "w-de", "lh", "gold", "orders", sql, "2026-01-01", "2026-12-31", dry_run=True, force=True))
    assert got["partitions_total"] == 365 and len(got["results"]) == 365 and "statements" in got["results"][0] and "statements" not in got["results"][9]
    assert 0 < len(seen) < 5
    with pytest.raises(ApiError, match="at most"):
        run(tb.run_backfill(U, "w-de", "lh", "gold", "orders", "x" * 60_000, "2026-01-01", "2026-01-02", dry_run=True, force=True))


def test_the_sql_of_backfills_is_for_who_can_write(tb_env, monkeypatch):
    from app import mcp_server as m
    db.x("insert into backfill_runs (project_id, table_ref, status, detail) values ('w-de','lh.gold.orders','dry_run','[{\"statements\": [\"secret\"]}]')")
    may = [False]

    async def ws(ref):
        return {"project-id": "w-de"}

    async def access(user, pid):
        return True, may[0]
    monkeypatch.setattr(m, "_ws", ws)
    monkeypatch.setattr(m, "me", lambda: U)
    monkeypatch.setattr(m.nbstore, "access", access)
    assert "secret" not in json.dumps(run(m.list_backfill_runs("w")))
    may[0] = True
    assert "secret" in json.dumps(run(m.list_backfill_runs("w")))
