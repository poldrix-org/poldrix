# SPDX-License-Identifier: AGPL-3.0-only
"""Zero-Copy Production-Shape Iceberg Branching & Safe Idempotent Backfill Runner (CORE-07).

1. Iceberg Zero-Copy Branches: test Spark/Trino/pipeline PRs against real production volume
   and skew with zero storage duplication, automatic row-count + schema diff before merge,
   and safe fast-forward merge guards.
2. Partition-Aware Backfill Runner: verifies idempotent MERGE/REPLACE/DELETE+INSERT semantics
   before touching historical partitions, pauses overlapping pipeline schedules during replay
   (restoring them in finally), and persists per-partition progress in SQLite.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import re
import time

import sqlglot
from sqlglot import exp

from . import config, db, lakefiles, services as svc
from .services import ApiError, _q

BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,63}$")
MAX_WINDOWS = 366

SCHEMA = """
create table if not exists iceberg_branches (
  id integer primary key autoincrement, catalog text, schema_name text, table_name text,
  branch_name text, base_snapshot_id text, base_schema text default '[]',
  note text default '', created_by text, created_at real,
  unique (catalog, schema_name, table_name, branch_name));
create table if not exists backfill_runs (
  id integer primary key autoincrement, project_id text, table_ref text,
  start_date text, end_date text, step text, status text,
  partitions_total integer, partitions_done integer, paused_schedules text default '[]',
  dry_run integer default 0, created_by text, created_at real, detail text default '[]');
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def validate_branch(name: str) -> str:
    b = str(name or "").strip()
    if not BRANCH_RE.match(b) or b.lower() == "main" or ".." in b:
        raise ApiError("Branch name: 1-64 letters, digits, '.', '_', '-' or '/' (e.g. feat/pricing-v2); cannot be 'main'.")
    return b


def _create_iceberg_branch(token: str, catalog: str, schema: str, table: str, sid: int, branch: str):
    from pyiceberg.catalog import load_catalog
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    t = cat.load_table((schema, table))
    t.manage_snapshots().create_branch(snapshot_id=sid, branch_name=branch).commit()


def _drop_iceberg_branch(token: str, catalog: str, schema: str, table: str, branch: str):
    from pyiceberg.catalog import load_catalog
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    t = cat.load_table((schema, table))
    t.manage_snapshots().remove_branch(branch_name=branch).commit()


def _fast_forward_branch(token: str, catalog: str, schema: str, table: str, branch: str) -> int:
    from pyiceberg.catalog import load_catalog
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    t = cat.load_table((schema, table))
    ref = t.metadata.refs.get(branch)
    if ref is None:
        raise ApiError(f"Iceberg branch {branch!r} not found in table metadata.")
    t.manage_snapshots().set_current_snapshot(snapshot_id=ref.snapshot_id).commit()
    return ref.snapshot_id


def list_branches(catalog: str, schema: str = "", table: str = "") -> list[dict]:
    init()
    if schema and table:
        rows = db.q("select * from iceberg_branches where catalog=? and schema_name=? and table_name=? order by created_at desc", catalog, schema, table)
    else:
        rows = db.q("select * from iceberg_branches where catalog=? order by created_at desc", catalog)
    return [{**r, "base_schema": json.loads(r.get("base_schema") or "[]")} for r in rows]


def get_branch(catalog: str, schema: str, table: str, branch: str) -> dict | None:
    init()
    r = db.q("select * from iceberg_branches where catalog=? and schema_name=? and table_name=? and branch_name=?", catalog, schema, table, branch)
    return {**r[0], "base_schema": json.loads(r[0].get("base_schema") or "[]")} if r else None


async def create_branch(user, catalog: str, schema: str, table: str, branch: str, note: str = "") -> dict:
    """Create a zero-copy Iceberg branch at the table's current main snapshot."""
    init()
    branch = validate_branch(branch)
    if get_branch(catalog, schema, table, branch):
        raise ApiError(f"Branch {branch!r} already exists on {catalog}.{schema}.{table}.")
    _, cur = await svc.run_sql(user, f"SELECT snapshot_id FROM {_q(catalog, schema, f'{table}$refs')} WHERE name = 'main'", catalog=catalog, limit=1)
    if not cur or cur[0][0] is None:
        raise ApiError("Table has no current snapshot to branch from.")
    sid = int(cur[0][0])
    try:
        cols = [{"name": c["name"], "type": c["type"]} for c in await svc.describe(user, catalog, schema, table)]
    except Exception:                                     # noqa: BLE001
        cols = []
    await asyncio.to_thread(_create_iceberg_branch, getattr(user, "token", ""), catalog, schema, table, sid, branch)
    db.x("insert into iceberg_branches (catalog, schema_name, table_name, branch_name, base_snapshot_id, base_schema, note, created_by, created_at) "
         "values (?,?,?,?,?,?,?,?,?)",
         catalog, schema, table, branch, str(sid), json.dumps(cols), str(note or "").strip()[:300], user.username, time.time())
    from . import audit
    audit.record(user.username, getattr(user, "sub", ""), "studio", "Created a zero-copy table branch",
                 pid=lakefiles.project_of(catalog) or "", target=f"{catalog}.{schema}.{table}@{branch}",
                 detail={"base_snapshot_id": str(sid), "note": str(note or "")[:200]})
    return get_branch(catalog, schema, table, branch)


async def diff_branch(user, catalog: str, schema: str, table: str, branch: str) -> dict:
    """Compute row-count and schema diff between main and a zero-copy Iceberg branch."""
    branch = validate_branch(branch)
    rec = get_branch(catalog, schema, table, branch)
    if not rec:
        raise ApiError(f"Branch {branch!r} not found on {catalog}.{schema}.{table}.")
    _, refs = await svc.run_sql(user, f"SELECT name, snapshot_id FROM {_q(catalog, schema, f'{table}$refs')} WHERE name IN ('main', '{branch.replace(chr(39), chr(39) * 2)}')",
                                catalog=catalog, limit=10)
    ref_map = {str(r[0]): int(r[1]) for r in refs if r[1] is not None}
    main_sid = ref_map.get("main") or int(rec["base_snapshot_id"])
    br_sid = ref_map.get(branch) or int(rec["base_snapshot_id"])
    ref_tbl = _q(catalog, schema, table)
    _, mc = await svc.run_sql(user, f"SELECT count(*) FROM {ref_tbl} FOR VERSION AS OF {main_sid}", catalog=catalog, limit=1)
    _, bc = await svc.run_sql(user, f"SELECT count(*) FROM {ref_tbl} FOR VERSION AS OF {br_sid}", catalog=catalog, limit=1)
    main_rows, branch_rows = int(mc[0][0] or 0), int(bc[0][0] or 0)
    try:
        cur_cols = [{"name": c["name"], "type": c["type"]} for c in await svc.describe(user, catalog, schema, table)]
    except Exception:                                     # noqa: BLE001
        cur_cols = rec["base_schema"]
    base_map = {c["name"]: c["type"] for c in rec["base_schema"]}
    cur_map = {c["name"]: c["type"] for c in cur_cols}
    schema_diff = {
        "added": sorted(set(cur_map) - set(base_map)),
        "removed": sorted(set(base_map) - set(cur_map)),
        "retyped": [{"column": k, "was": base_map[k], "now": cur_map[k]} for k in sorted(set(base_map) & set(cur_map)) if base_map[k] != cur_map[k]],
    }
    breaking = bool(schema_diff["removed"] or schema_diff["retyped"])
    delta = branch_rows - main_rows
    return {
        "table": f"{catalog}.{schema}.{table}", "branch": branch,
        "main_snapshot_id": str(main_sid), "branch_snapshot_id": str(br_sid),
        "main_rows": main_rows, "branch_rows": branch_rows, "row_delta": delta,
        "schema_diff": schema_diff, "breaking_schema_change": breaking,
        "summary": f"Branch {branch!r}: {branch_rows:,} rows vs main {main_rows:,} ({delta:+,}); "
                   + ("BREAKING schema changes detected." if breaking else "schema compatible."),
    }


async def merge_branch(user, catalog: str, schema: str, table: str, branch: str, *, allow_breaking: bool = False) -> dict:
    """Fast-forward main to branch after validating schema compatibility."""
    d = await diff_branch(user, catalog, schema, table, branch)
    if d["breaking_schema_change"] and not allow_breaking:
        raise ApiError("Refused to merge branch with breaking schema changes (removed or retyped columns); pass allow_breaking=True to override.")
    new_sid = await asyncio.to_thread(_fast_forward_branch, getattr(user, "token", ""), catalog, schema, table, branch)
    from . import audit
    audit.record(user.username, getattr(user, "sub", ""), "studio", "Merged a table branch",
                 pid=lakefiles.project_of(catalog) or "", target=f"{catalog}.{schema}.{table}@{branch}",
                 detail={"new_snapshot_id": str(new_sid), "row_delta": d["row_delta"]})
    return {**d, "merged_snapshot_id": str(new_sid)}


async def drop_branch(user, catalog: str, schema: str, table: str, branch: str) -> dict:
    branch = validate_branch(branch)
    rec = get_branch(catalog, schema, table, branch)
    if not rec:
        raise ApiError(f"Branch {branch!r} not found on {catalog}.{schema}.{table}.")
    await asyncio.to_thread(_drop_iceberg_branch, getattr(user, "token", ""), catalog, schema, table, branch)
    db.x("delete from iceberg_branches where id=?", rec["id"])
    return {"dropped": branch, "table": f"{catalog}.{schema}.{table}"}


# ── Safe Idempotent Partition-Aware Backfill Runner ───────────────────────
def check_idempotency(sql_template: str) -> dict:
    """Inspect backfill SQL statements to verify idempotent replay semantics (MERGE, CREATE OR REPLACE,
    INSERT OVERWRITE, or paired DELETE+INSERT). Rejects bare append-only INSERT INTO."""
    raw = str(sql_template or "").strip()
    if not raw:
        raise ApiError("Backfill SQL template is required.")
    sample = raw.replace("{{start}}", "2026-01-01").replace("{{end}}", "2026-01-02").replace("{{partition}}", "2026-01-01")
    stmts = [s.strip() for s in sample.split(";") if s.strip()]
    kinds: list[str] = []
    has_delete, has_insert, has_merge, has_replace, has_overwrite = False, False, False, False, False
    for s in stmts:
        low = re.sub(r"\s+", " ", s).lower()
        if low.startswith("insert overwrite"):
            has_overwrite = True
            kinds.append("insert_overwrite")
            continue
        try:
            tree = sqlglot.parse_one(s, read="trino")
        except Exception:                                 # noqa: BLE001
            kinds.append("raw")
            continue
        if isinstance(tree, exp.Merge):
            has_merge = True
            kinds.append("merge")
        elif isinstance(tree, exp.Delete):
            has_delete = True
            kinds.append("delete")
        elif isinstance(tree, exp.Insert):
            has_insert = True
            kinds.append("insert")
        elif isinstance(tree, exp.Create) and tree.args.get("replace"):
            has_replace = True
            kinds.append("create_or_replace")
        else:
            kinds.append(type(tree).__name__.lower())
    if has_merge:
        return {"idempotent": True, "pattern": "merge", "statements": kinds, "reason": "MERGE INTO is idempotent."}
    if has_overwrite:
        return {"idempotent": True, "pattern": "insert_overwrite", "statements": kinds, "reason": "INSERT OVERWRITE replaces the partition."}
    if has_replace:
        return {"idempotent": True, "pattern": "create_or_replace", "statements": kinds, "reason": "CREATE OR REPLACE is idempotent."}
    if has_delete and has_insert:
        return {"idempotent": True, "pattern": "delete_then_insert", "statements": kinds, "reason": "DELETE followed by INSERT replaces the target partition."}
    if has_insert:
        return {"idempotent": False, "pattern": "append_only_insert", "statements": kinds,
                "reason": "Bare INSERT INTO is not idempotent and risks duplicating rows on replay (use MERGE, DELETE+INSERT, or pass force=True)."}
    return {"idempotent": False, "pattern": "unknown", "statements": kinds,
            "reason": "Could not verify idempotent write semantics (pass force=True if intentional)."}


def plan_partitions(start_date: str, end_date: str, step: str = "day") -> list[dict]:
    """Generate inclusive partition date windows (day, week, month) for safe replay."""
    try:
        s = dt.date.fromisoformat(str(start_date)[:10])
        e = dt.date.fromisoformat(str(end_date)[:10])
    except ValueError:
        raise ApiError("start_date and end_date must be YYYY-MM-DD.") from None
    if e < s:
        raise ApiError("end_date must be on or after start_date.")
    step = str(step or "day").strip().lower()
    if step not in ("day", "week", "month"):
        raise ApiError("step must be 'day', 'week', or 'month'.")
    windows: list[dict] = []
    cur = s
    while cur <= e:
        if len(windows) >= MAX_WINDOWS:
            raise ApiError(f"Backfill spans more than {MAX_WINDOWS} {step} windows: narrow the date range.")
        if step == "day":
            nxt = cur + dt.timedelta(days=1)
            label = cur.isoformat()
        elif step == "week":
            nxt = cur + dt.timedelta(days=7)
            label = f"{cur.isoformat()}..{min(nxt - dt.timedelta(days=1), e).isoformat()}"
        else:
            yr, mo = (cur.year + 1, 1) if cur.month == 12 else (cur.year, cur.month + 1)
            nxt = dt.date(yr, mo, 1)
            label = cur.strftime("%Y-%m")
        win_end = min(nxt, e + dt.timedelta(days=1))
        windows.append({"partition": label, "start": cur.isoformat(), "end": win_end.isoformat()})
        cur = nxt
    return windows


def _pause_schedules(pid: str, pipeline_id: int) -> list[int]:
    """Pause enabled schedules in pipeline settings JSON, returning paused indices so finally restores them."""
    r = db.q("select settings, schedule from pipelines where project_id=? and id=?", pid, int(pipeline_id))
    if not r:
        return []
    settings = json.loads(r[0].get("settings") or "{}")
    scheds = settings.get("schedules") or ([{"cron": r[0]["schedule"], "on": True}] if r[0].get("schedule") else [])
    paused = []
    for idx, sc in enumerate(scheds):
        if isinstance(sc, dict) and sc.get("on", True):
            sc["on"] = False
            paused.append(idx)
    if paused:
        settings["schedules"] = scheds
        db.x("update pipelines set settings=? where project_id=? and id=?", json.dumps(settings), pid, int(pipeline_id))
    return paused


def _restore_schedules(pid: str, pipeline_id: int, indices: list[int]):
    if not indices:
        return
    r = db.q("select settings from pipelines where project_id=? and id=?", pid, int(pipeline_id))
    if not r:
        return
    settings = json.loads(r[0].get("settings") or "{}")
    scheds = settings.get("schedules") or []
    for idx in indices:
        if 0 <= idx < len(scheds) and isinstance(scheds[idx], dict):
            scheds[idx]["on"] = True
    settings["schedules"] = scheds
    db.x("update pipelines set settings=? where project_id=? and id=?", json.dumps(settings), pid, int(pipeline_id))


async def run_backfill(user, pid: str, catalog: str, schema: str, table: str, sql_template: str,
                       start_date: str, end_date: str, *, step: str = "day", pause_pipeline_id: int | None = None,
                       dry_run: bool = False, force: bool = False) -> dict:
    """Execute a partition-aware, idempotency-checked backfill while pausing overlapping schedules."""
    init()
    idem = check_idempotency(sql_template)
    if not idem["idempotent"] and not force:
        raise ApiError(idem["reason"])
    windows = plan_partitions(start_date, end_date, step)
    table_ref = f"{catalog}.{schema}.{table}"
    paused: list[int] = []
    results: list[dict] = []
    done, status = 0, "ok"
    if pause_pipeline_id and not dry_run:
        paused = _pause_schedules(pid, pause_pipeline_id)
    try:
        for w in windows:
            rendered = sql_template.replace("{{start}}", w["start"]).replace("{{end}}", w["end"]).replace("{{partition}}", w["partition"])
            stmts = [s.strip() for s in rendered.split(";") if s.strip()]
            if dry_run:
                results.append({**w, "status": "planned", "statements": stmts})
                done += 1
                continue
            try:
                for st in stmts:
                    await svc.run_sql(user, st, catalog=catalog)
                results.append({**w, "status": "ok"})
                done += 1
            except Exception as e:                        # noqa: BLE001
                results.append({**w, "status": "error", "error": str(e)[:300]})
                status = "failed"
                break
    finally:
        if pause_pipeline_id and paused:
            _restore_schedules(pid, pause_pipeline_id, paused)
    run_id = db.x(
        "insert into backfill_runs (project_id, table_ref, start_date, end_date, step, status, partitions_total, partitions_done, paused_schedules, dry_run, created_by, created_at, detail) "
        "values (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        pid, table_ref, start_date, end_date, step, "dry_run" if dry_run else status, len(windows), done,
        json.dumps(paused), int(bool(dry_run)), user.username, time.time(), json.dumps(results),
    )
    from . import audit
    audit.record(user.username, getattr(user, "sub", ""), "studio", "Ran a table backfill",
                 pid=pid, target=table_ref, ok=(status == "ok"),
                 detail={"run_id": run_id, "range": f"{start_date}..{end_date}", "step": step, "done": f"{done}/{len(windows)}",
                         "idempotency": idem["pattern"], "dry_run": dry_run, "paused_schedules": len(paused)})
    return {
        "id": run_id, "table": table_ref, "status": "dry_run" if dry_run else status,
        "idempotency": idem, "partitions_total": len(windows), "partitions_done": done,
        "paused_schedules": paused, "results": results,
    }


def list_backfills(pid: str, limit: int = 20) -> list[dict]:
    init()
    rows = db.q("select * from backfill_runs where project_id=? order by id desc limit ?", pid, max(1, min(int(limit), 100)))
    return [{**r, "paused_schedules": json.loads(r.get("paused_schedules") or "[]"),
             "detail": json.loads(r.get("detail") or "[]"), "dry_run": bool(r.get("dry_run"))} for r in rows]
