# SPDX-License-Identifier: AGPL-3.0-only
"""Zero-Copy Production-Shape Iceberg Branching & Safe Idempotent Backfill Runner (CORE-07).

1. Iceberg Zero-Copy Branches: test Spark/Trino/pipeline PRs against real production volume
   and skew with zero storage duplication, with a row-count and schema diff before the merge. A merge only
   moves main forward: it's refused when main has rows the branch doesn't.
2. Partition-Aware Backfill Runner: checks that replaying a window gives the same result (MERGE, or DELETE+INSERT
   of just that window, on just that table), switches a pipeline's schedules off meanwhile, and runs as a background
   job (jobs.py). What it switched off is saved before it starts, so a restart of Studio puts it back (repair()).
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
  dry_run integer default 0, created_by text, created_at real, detail text default '[]', pipeline_id integer);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "pipeline_id" not in {r[1] for r in c.execute("pragma table_info(backfill_runs)")}:
            c.execute("alter table backfill_runs add column pipeline_id integer")


def repair() -> int:
    """At Studio's start: backfills a restart cut off are marked so, and the schedules they had switched off go on again."""
    rows = db.q("select id from backfill_runs where status='running'")
    for r in rows:
        repair_one(r["id"])
    return len(rows)


def repair_one(rid: int):
    r = db.q("select * from backfill_runs where id=?", rid)[0]
    _restore_schedules(r["project_id"], r["pipeline_id"], json.loads(r["paused_schedules"] or "[]"))
    db.x("update backfill_runs set status='interrupted' where id=?", rid)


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


def _fast_forward_branch(token: str, catalog: str, schema: str, table: str, branch: str, main_sid: int, branch_sid: int) -> int:
    """Point main at the branch's head, if that loses nothing: main (still main_sid, as compared) is in the branch's history,
    or has only been compacted since the branch left it."""
    from pyiceberg.catalog import load_catalog
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    return _fast_forward(cat.load_table((schema, table)), branch, main_sid, branch_sid)


def _fast_forward(t, branch: str, main_sid: int, branch_sid: int) -> int:
    from pyiceberg.exceptions import CommitFailedException
    from pyiceberg.table.snapshots import Operation, ancestors_of
    moved = "The table changed since it was compared with the branch: compare them again (diff_table_branch), then merge."
    ref, main = t.metadata.refs.get(branch), t.metadata.refs.get("main")
    if ref is None:
        raise ApiError(f"Iceberg branch {branch!r} not found in table metadata.")
    if main is None or main.snapshot_id != main_sid or ref.snapshot_id != branch_sid:
        raise ApiError(moved)
    if ref.snapshot_id == main.snapshot_id:
        raise ApiError(f"Branch {branch!r} has nothing to merge: main is at the same state.")
    ours = {x.snapshot_id for x in ancestors_of(t.metadata.snapshot_by_id(ref.snapshot_id), t.metadata)}
    shared = False
    for x in ancestors_of(t.metadata.snapshot_by_id(main.snapshot_id), t.metadata):
        if x.snapshot_id in ours:
            shared = True
            break
        if x.summary is None or x.summary.operation != Operation.REPLACE:      # (a compaction changes files, not rows)
            break
    if not shared:
        raise ApiError(f"Main has changes that branch {branch!r} doesn't have, and merging would discard them. Make a new branch from "
                       "the table as it is now, run your change there, and merge that.")
    try:                                                  # (the commit names main's state as loaded: a write in between fails it)
        t.manage_snapshots().set_current_snapshot(snapshot_id=ref.snapshot_id).commit()
    except CommitFailedException:
        raise ApiError(moved) from None
    return ref.snapshot_id


def list_branches(catalog: str, schema: str = "", table: str = "") -> list[dict]:
    if schema and table:
        rows = db.q("select * from iceberg_branches where catalog=? and schema_name=? and table_name=? order by created_at desc", catalog, schema, table)
    else:
        rows = db.q("select * from iceberg_branches where catalog=? order by created_at desc", catalog)
    return [{**r, "base_schema": json.loads(r.get("base_schema") or "[]")} for r in rows]


def get_branch(catalog: str, schema: str, table: str, branch: str) -> dict | None:
    r = db.q("select * from iceberg_branches where catalog=? and schema_name=? and table_name=? and branch_name=?", catalog, schema, table, branch)
    return {**r[0], "base_schema": json.loads(r[0].get("base_schema") or "[]")} if r else None


async def _refs(user, catalog: str, schema: str, table: str, branch: str) -> dict[str, int]:
    """{name: snapshot} of main and the branch, as the table has them now."""
    _, refs = await svc.run_sql(user, f"SELECT name, snapshot_id, type FROM {_q(catalog, schema, f'{table}$refs')} WHERE name IN ('main', '{branch.replace(chr(39), chr(39) * 2)}')",
                                catalog=catalog, limit=10)
    if any(str(r[0]) == branch and str(r[2]).upper() != "BRANCH" for r in refs):       # (a month lock is a tag: unlock_period takes it off, with a reason)
        raise ApiError(f"{branch!r} is a tag of {catalog}.{schema}.{table} (such as a period lock), not a branch.")
    return {str(r[0]): int(r[1]) for r in refs if r[1] is not None}


def forget_table(catalog: str, schema: str, table: str):
    db.x("delete from iceberg_branches where catalog=? and schema_name=? and table_name=?", catalog, schema, table)


def forget_lakehouse(catalog: str):
    """A lakehouse is gone for good: another of its name starts without its branches and backfills."""
    db.x("delete from iceberg_branches where catalog=?", catalog)
    db.x("delete from backfill_runs where substr(table_ref, 1, ?)=?", len(catalog) + 1, catalog + ".")


def forget_workspace(pid: str):
    db.x("delete from backfill_runs where project_id=?", pid)


async def create_branch(user, catalog: str, schema: str, table: str, branch: str, note: str = "") -> dict:
    """Create a zero-copy Iceberg branch at the table's current main snapshot."""
    branch = validate_branch(branch)
    refs = await _refs(user, catalog, schema, table, branch)
    if branch in refs:
        raise ApiError(f"Branch {branch!r} already exists on {catalog}.{schema}.{table}.")
    if "main" not in refs:
        raise ApiError("Table has no current snapshot to branch from.")
    sid = refs["main"]
    try:
        cols = [{"name": c["name"], "type": c["type"]} for c in await svc.describe(user, catalog, schema, table)]
    except Exception:                                     # noqa: BLE001
        cols = []
    await asyncio.to_thread(_create_iceberg_branch, getattr(user, "token", ""), catalog, schema, table, sid, branch)
    # (a note of one the table no longer has: it expired, or the table was dropped and made again)
    db.x("delete from iceberg_branches where catalog=? and schema_name=? and table_name=? and branch_name=?", catalog, schema, table, branch)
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
    ref_map = await _refs(user, catalog, schema, table, branch)
    if "main" not in ref_map or branch not in ref_map:
        raise ApiError(f"{catalog}.{schema}.{table} has no branch {branch!r} any more (it expired, or was removed outside Studio).")
    main_sid, br_sid = ref_map["main"], ref_map[branch]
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
        "main_moved": main_sid not in (int(rec["base_snapshot_id"]), br_sid),
        "schema_diff": schema_diff, "breaking_schema_change": breaking,
        "summary": f"Branch {branch!r}: {branch_rows:,} rows vs main {main_rows:,} ({delta:+,}); "
                   + ("BREAKING schema changes detected." if breaking else "schema compatible.")
                   + (" Main has changed since the branch was made: a merge is refused if that would discard rows."
                      if main_sid not in (int(rec["base_snapshot_id"]), br_sid) else ""),
    }


async def merge_branch(user, catalog: str, schema: str, table: str, branch: str, *, allow_breaking: bool = False) -> dict:
    """Fast-forward main to the branch, as just compared; refused when main has changes the branch doesn't."""
    d = await diff_branch(user, catalog, schema, table, branch)
    if d["breaking_schema_change"] and not allow_breaking:
        raise ApiError("Refused to merge branch with breaking schema changes (removed or retyped columns); pass allow_breaking=True to override.")
    new_sid = await asyncio.to_thread(_fast_forward_branch, getattr(user, "token", ""), catalog, schema, table, branch,
                                      int(d["main_snapshot_id"]), int(d["branch_snapshot_id"]))
    db.x("update iceberg_branches set base_snapshot_id=? where catalog=? and schema_name=? and table_name=? and branch_name=?",
         str(new_sid), catalog, schema, table, branch)     # (what's done on the branch next starts from here)
    from . import audit
    audit.record(user.username, getattr(user, "sub", ""), "studio", "Merged a table branch",
                 pid=lakefiles.project_of(catalog) or "", target=f"{catalog}.{schema}.{table}@{branch}",
                 detail={"new_snapshot_id": str(new_sid), "row_delta": d["row_delta"]})
    return {**d, "merged_snapshot_id": str(new_sid)}


async def drop_branch(user, catalog: str, schema: str, table: str, branch: str) -> dict:
    branch = validate_branch(branch)
    rec = get_branch(catalog, schema, table, branch)
    there = branch in await _refs(user, catalog, schema, table, branch)
    if not there and not rec:
        raise ApiError(f"Branch {branch!r} not found on {catalog}.{schema}.{table}.")
    if there:                                             # (else only its note is left; one made outside Studio has none)
        await asyncio.to_thread(_drop_iceberg_branch, getattr(user, "token", ""), catalog, schema, table, branch)
    if rec:
        db.x("delete from iceberg_branches where id=?", rec["id"])
    return {"dropped": branch, "table": f"{catalog}.{schema}.{table}"}


# ── Safe Idempotent Partition-Aware Backfill Runner ───────────────────────
# (the window's values while a template is checked: dates nobody writes, so they're found again in the parsed SQL)
_START, _END, _PART = "1687-03-11", "1687-03-12", "1687-03-13"


def _render(sql: str, start: str, end: str, partition: str) -> str:
    return sql.replace("{{start}}", start).replace("{{end}}", end).replace("{{partition}}", partition)


def _name(t, catalog: str) -> str:
    """A table in the SQL in full, as run_sql reads it there (its lakehouse, dbo)."""
    return ".".join([t.catalog or catalog, t.db or svc.DEFAULT_SCHEMA, t.name]).lower()


def _one_window(where, step: str) -> bool:
    """A WHERE that keeps to the window: column = {{partition}}, column >= {{start}} and column < {{end}} (which is the day
    after the window), or for a step of one day column = {{start}}."""
    if where is None:
        return False
    flip = {exp.GT: exp.LT, exp.GTE: exp.LTE, exp.LT: exp.GT, exp.LTE: exp.GTE, exp.EQ: exp.EQ}
    low, high = set(), set()
    parts = [where.this]
    while parts:
        c = parts.pop().unnest()
        if isinstance(c, exp.And):
            parts += [c.this, c.expression]
        if type(c) not in flip:
            continue
        col, val, op = c.this, c.expression, type(c)
        if not col.find(exp.Column):
            col, val, op = val, col, flip[op]
        if not col.find(exp.Column) or val.find(exp.Column):
            continue
        name, text = col.sql(comments=False).lower(), val.sql(comments=False)
        if op is exp.EQ and (_PART in text or (step == "day" and _START in text)):
            return True
        if op is exp.GTE and _START in text:
            low.add(name)
        elif op is exp.LT and _END in text:
            high.add(name)
    return bool(low & high)


def check_idempotency(sql_template: str, table_ref: str, windows: int = 2, step: str = "day") -> dict:
    """Whether running the template again for a window leaves the table as running it once: every statement writes table_ref
    (catalog.schema.table) only, by MERGE on a key, or by DELETE then INSERT of just the window. "never": not even with force."""
    if not str(sql_template or "").strip():
        raise ApiError("Backfill SQL template is required.")
    catalog, target = table_ref.split(".")[0], table_ref.lower()
    kinds: list[str] = []

    def no(pattern, reason, never=False):
        return {"idempotent": False, "pattern": pattern, "statements": kinds, "reason": reason, "never": never}
    trees = []
    for q in svc.split_sql(_render(str(sql_template), _START, _END, _PART)):
        try:
            tree = sqlglot.parse_one(q, read="trino")
        except Exception:                                 # noqa: BLE001
            tree = None
        kind = "raw" if tree is None else "create_or_replace" if isinstance(tree, exp.Create) and tree.args.get("replace") else \
            "insert_overwrite" if isinstance(tree, exp.Insert) and tree.args.get("overwrite") else type(tree).__name__.lower()
        kinds.append(kind)
        trees.append((kind, tree))
    if windows > 1 and "create_or_replace" in kinds:
        return no("create_or_replace", f"CREATE OR REPLACE replaces the whole table, so {windows} windows would leave only the last one's rows. "
                  "Run it once, outside a backfill, or use DELETE + INSERT or MERGE for each window.", never=True)
    if "insert_overwrite" in kinds:
        return no("insert_overwrite", "Trino has no INSERT OVERWRITE: use DELETE + INSERT for the window, or MERGE.", never=True)
    deleted = False
    for kind, tree in trees:
        if kind not in ("merge", "delete", "insert", "create_or_replace"):
            return no("unknown", f"Could not verify that a {kind.upper()} statement can be replayed safely (pass force=True if intentional).")
        wrote = tree.this if isinstance(tree.this, exp.Table) else tree.this.find(exp.Table)
        if wrote is None or _name(wrote, catalog) != target:
            return no("other_table", f"This {kind.upper().replace('_', ' ')} writes {_name(wrote, catalog) if wrote is not None else 'another table'}, "
                      f"not {table_ref}: a backfill writes only the table it's for (pass force=True if intentional).")
        if kind == "merge":
            on, mine = tree.args.get("on"), (tree.this.alias or tree.this.name).lower()
            keyed = on is not None and any(isinstance(e.this, exp.Column) and isinstance(e.expression, exp.Column) and
                                           (e.this.table.lower() == mine) != (e.expression.table.lower() == mine) for e in on.find_all(exp.EQ))
            if not keyed:
                return no("merge", f"The MERGE doesn't match rows on a key ({mine}.<column> = <source>.<column>), so a replay could add them again "
                          "(pass force=True if intentional).")
            for up in tree.find_all(exp.Update):
                for e in up.expressions:
                    if any(c.table.lower() == mine for op in e.expression.find_all(exp.Add, exp.Sub, exp.Mul, exp.Div) for c in op.find_all(exp.Column)):
                        return no("merge", f"The MERGE calculates {e.this.sql()} from its own earlier value, so a replay counts it twice "
                                  "(pass force=True if intentional).")
        elif kind == "delete":
            if not _one_window(tree.args.get("where"), step):
                return no("delete_then_insert", "The DELETE must remove just the window: WHERE <column> >= {{start}} AND <column> < {{end}} "
                          "({{end}} is the day after the window), or for a daily step <column> = {{start}} (pass force=True if intentional).")
            deleted = True
        elif kind == "insert":
            if not deleted:
                return no("append_only_insert", "Bare INSERT INTO is not idempotent and risks duplicating rows on replay "
                          "(use MERGE, DELETE+INSERT, or pass force=True).")
            if not any(_one_window(w, step) for w in tree.find_all(exp.Where)):
                return no("delete_then_insert", "The INSERT must read just the window: WHERE <column> >= {{start}} AND <column> < {{end}}, or for a "
                          "daily step <column> = {{start}} (pass force=True if intentional).")
    if "insert" in kinds:
        return {"idempotent": True, "pattern": "delete_then_insert", "statements": kinds, "reason": "DELETE then INSERT replaces just the window."}
    if "merge" in kinds:
        return {"idempotent": True, "pattern": "merge", "statements": kinds, "reason": "MERGE matches rows on a key."}
    if "create_or_replace" in kinds:
        return {"idempotent": True, "pattern": "create_or_replace", "statements": kinds, "reason": "CREATE OR REPLACE, for one window."}
    return no("unknown", "The template only deletes: a backfill writes the window again (pass force=True if intentional)." if kinds
              else "The template has no statement.")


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


def _to_pause(pid: str, pipeline_id: int) -> tuple[dict, list[dict], list[dict]]:
    """A pipeline's (settings, schedules, the ones that are on)."""
    from . import pipelines, schedules
    r = db.q("select settings, schedule from pipelines where project_id=? and id=?", pid, int(pipeline_id))
    if not r:
        raise ApiError(f"Pipeline {pipeline_id} isn't in this workspace.")
    settings = json.loads(r[0]["settings"] or "{}")
    lst = pipelines.schedules_of({"settings": settings, "schedule": r[0]["schedule"]})
    return settings, lst, [e for e in lst if schedules.is_on(e)]


def _restore_schedules(pid: str, pipeline_id: int | None, paused: list[dict]):
    """Switch the paused schedules on again: each one by what it says, not its place (they may have been edited meanwhile;
    one that was changed or removed is left as its editor left it)."""
    r = db.q("select settings from pipelines where project_id=? and id=?", pid, pipeline_id) if pipeline_id and paused else []
    if not r:
        return
    settings = json.loads(r[0]["settings"] or "{}")
    bare = lambda e: {k: v for k, v in e.items() if k != "on"}                         # noqa: E731
    scheds = settings.get("schedules") or []
    for e in paused:
        if isinstance(e, dict):                           # (runs before 2027.1 kept their places: those can't be told apart)
            k = next((k for k, x in enumerate(scheds) if x.get("on") is False and bare(x) == bare(e)), None)
            if k is not None:
                scheds[k] = e
    db.x("update pipelines set settings=? where project_id=? and id=?", json.dumps({**settings, "schedules": scheds}), pid, pipeline_id)


MAX_TEMPLATE = 50_000


async def run_backfill(user, pid: str, catalog: str, schema: str, table: str, sql_template: str,
                       start_date: str, end_date: str, *, step: str = "day", pause_pipeline_id: int | None = None,
                       dry_run: bool = False, force: bool = False, wait_seconds: float = 30) -> dict:
    """Replay a table window by window, as a background job; what's done within wait_seconds comes back finished, else its
    status is "running" (get_job, list_backfill_runs)."""
    from . import audit, jobs
    if len(str(sql_template or "")) > MAX_TEMPLATE:
        raise ApiError(f"The SQL is at most {MAX_TEMPLATE:,} characters: put the long part in a view or a table.")
    windows = plan_partitions(start_date, end_date, step)
    step = str(step or "day").strip().lower()
    table_ref = f"{catalog}.{schema}.{table}"
    idem = check_idempotency(sql_template, table_ref, len(windows), step)
    if not idem["idempotent"] and (idem["never"] or not force):
        raise ApiError(idem["reason"])
    filled = lambda w: svc.split_sql(_render(sql_template, w["start"], w["end"], w["partition"]))     # noqa: E731 — (a window's, when its turn comes)
    from . import contracts
    if contracts.CONFIRM not in str(sql_template).lower():         # (as the SQL editor: a promised column isn't dropped without a word)
        for q in filled(windows[0]):                                 # (the others differ in their dates only)
            contracts.check_sql(q, catalog, svc.DEFAULT_SCHEMA)
    values = (pid, table_ref, start_date, end_date, step, len(windows), user.username, time.time())
    cols = "project_id, table_ref, start_date, end_date, step, partitions_total, created_by, created_at"

    def noted(rid, status, done, paused):
        audit.record(user.username, getattr(user, "sub", ""), "studio", "Ran a table backfill", pid=pid, target=table_ref, ok=status in ("ok", "dry_run"),
                     detail={"run_id": rid, "range": f"{start_date}..{end_date}", "step": step, "done": f"{done}/{len(windows)}", "status": status,
                             "idempotency": idem["pattern"], "forced": not idem["idempotent"], "dry_run": dry_run, "paused_schedules": paused})
    if dry_run:
        show = len(windows) if len(windows) * len(sql_template) <= 200_000 else 1          # (long SQL: the first window's only)
        results = [{**w, "status": "planned", **({"statements": filled(w)} if i < show else {})} for i, w in enumerate(windows)]
        rid = db.x(f"insert into backfill_runs ({cols}, status, partitions_done, dry_run, detail) values (?,?,?,?,?,?,?,?,'dry_run',?,1,?)",
                   *values, len(windows), json.dumps(results))
        noted(rid, "dry_run", len(windows), 0)
        return {**_run(rid), "idempotency": idem}
    for r in db.q("select id, table_ref, pipeline_id from backfill_runs where status='running'"):
        if r["table_ref"] == table_ref:
            raise ApiError(f"Backfill {r['id']} of {table_ref} is still running: wait for it.")
        if pause_pipeline_id and r["pipeline_id"] == int(pause_pipeline_id):
            raise ApiError(f"Backfill {r['id']} has that pipeline's schedules switched off already: wait for it.")
    settings, lst, on = _to_pause(pid, pause_pipeline_id) if pause_pipeline_id else ({}, [], [])
    with db.conn() as c:                                  # (what's paused and that it is, together: repair() reads the one to undo the other)
        rid = c.execute(f"insert into backfill_runs ({cols}, status, partitions_done, dry_run, paused_schedules, pipeline_id) "
                        "values (?,?,?,?,?,?,?,?,'running',0,0,?,?)", (*values, json.dumps(on), pause_pipeline_id or None)).lastrowid
        if on:
            c.execute("update pipelines set settings=? where project_id=? and id=?",
                      (json.dumps({**settings, "schedules": [{**e, "on": False} if e in on else e for e in lst]}), pid, int(pause_pipeline_id)))
    results: list[dict] = []
    ended = asyncio.Event()
    job = 0

    async def work():
        done, status = 0, "interrupted"                   # (what it stays when Studio stops meanwhile)
        try:
            for w in windows:
                try:
                    for q in filled(w):
                        await svc.run_sql(user, q, catalog=catalog)
                except Exception as e:                    # noqa: BLE001 — the window's error, kept with the run
                    results.append({**w, "status": "error", "error": str(e)[:300]})
                    status = "failed"
                    break
                results.append({**w, "status": "ok"})
                done += 1
                db.x("update backfill_runs set partitions_done=?, detail=? where id=?", done, json.dumps(results), rid)
                jobs.progress(job, f"{done} of {len(windows)} windows")
            else:
                status = "ok"
        finally:
            _restore_schedules(pid, pause_pipeline_id, on)
            db.x("update backfill_runs set status=?, partitions_done=?, detail=? where id=?", status, done, json.dumps(results), rid)
            noted(rid, status, done, len(on))
            ended.set()
        if status == "failed":
            raise ApiError(f"Stopped at {results[-1]['partition']} ({done} of {len(windows)} windows done): list_backfill_runs says why")     # (everyone reads a job)
        return f"{done} of {len(windows)} windows"
    try:
        job = jobs.start(pid, "backfill", f"Backfill {table_ref} ({start_date} to {end_date})"[:200], "", user.username, work)
    except BaseException:
        repair_one(rid)
        raise
    try:
        await asyncio.wait_for(ended.wait(), max(0.0, min(float(wait_seconds), 50)))
    except asyncio.TimeoutError:
        pass
    return {**_run(rid), "idempotency": idem, "job": job}


def _run(rid: int) -> dict:
    r = db.q("select * from backfill_runs where id=?", rid)[0]
    return {"id": rid, "table": r["table_ref"], "status": r["status"], "partitions_total": r["partitions_total"], "partitions_done": r["partitions_done"],
            "paused_schedules": len(json.loads(r["paused_schedules"] or "[]")), "results": json.loads(r["detail"] or "[]")}


def list_backfills(pid: str, limit: int = 20) -> list[dict]:
    rows = db.q("select * from backfill_runs where project_id=? order by id desc limit ?", pid, max(1, min(int(limit), 100)))
    return [{**r, "paused_schedules": json.loads(r.get("paused_schedules") or "[]"),
             "detail": json.loads(r.get("detail") or "[]"), "dry_run": bool(r.get("dry_run"))} for r in rows]
