"""A table's history (Fabric: restore points / Delta history): its earlier states, looking at one,
putting one back, or copying one into a new table. Everything happens as the person.

Restoring only moves the table's current state to an earlier snapshot (nothing is copied, nothing is
deleted), so it's quick, and the state before it stays in the list until it expires: a restore can
itself be undone. It is refused when someone wrote to the table since the page was opened. Columns
keep today's definition. How far back it goes is the lakehouse's retention (maintenance.py).
"""
import asyncio
import json
import logging
import re
import time

from . import config, db, lakefiles, services as svc
from .services import ApiError, _q

log = logging.getLogger("studio.history")
MAX = 200
WORDS = {"append": "Rows added", "overwrite": "Rows changed", "delete": "Rows deleted", "replace": "Compacted"}
TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

SCHEMA = """
create table if not exists table_restores (id integer primary key autoincrement, catalog text, schema_name text, table_name text,
  from_id text, to_id text, who text, at real);
create table if not exists period_locks (id integer primary key autoincrement, catalog text, schema_name text, table_name text,
  tag text, snapshot_id text, note text, locked_by text, locked_at real, retention_days integer default 3650, schema_sig text default '[]',
  unique (catalog, schema_name, table_name, tag));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def forget_lakehouse(catalog: str):
    db.x("delete from table_restores where catalog=?", catalog)
    db.x("delete from period_locks where catalog=?", catalog)


def snapshot_id(value) -> int:
    try:
        n = int(str(value))
    except ValueError:
        raise ApiError("Not a snapshot.")
    if not 0 < n < 2 ** 63:
        raise ApiError("Not a snapshot.")
    return n


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


async def listing(user, catalog: str, schema: str, table: str) -> dict:
    """{"current": id, "states": [newest first], "restores": [newest first]}."""
    part = lambda suffix: _q(catalog, schema, f"{table}${suffix}")                     # noqa: E731
    _, cur = await svc.run_sql(user, f"SELECT snapshot_id FROM {part('refs')} WHERE name = 'main'")
    current = str(cur[0][0]) if cur else ""
    el = lambda k: f"element_at(summary, '{k}')"                                       # noqa: E731
    _, rows = await svc.run_sql(user, f"SELECT snapshot_id, to_unixtime(committed_at), operation, {el('added-records')}, {el('deleted-records')}, "
                                      f"{el('total-records')}, {el('added-position-deletes')}, {el('total-position-deletes')}, {el('total-equality-deletes')} FROM {part('snapshots')} ORDER BY committed_at DESC", limit=MAX)
    restores = db.q("select * from table_restores where catalog=? and schema_name=? and table_name=? order by id desc limit 5", catalog, schema, table)
    states = []
    for sid, at, op, added, deleted, total, pos, all_pos, all_eq in rows:
        # deleted rows stay in their files, listed in delete files, until the table is compacted
        added, deleted, total = _int(added), (_int(deleted) or 0) + (_int(pos) or 0), _int(total)
        total = None if total is None or _int(all_eq) else total - (_int(all_pos) or 0)     # (by value: unknown how many rows)
        states.append({"id": str(sid), "at": at, "what": WORDS.get(op, op or "Changed"), "added": added, "deleted": deleted or None,
                       "total": total, "current": str(sid) == current})
    _rebuilt(states, lake_view=bool(warnings(catalog, schema, table)))
    have = {s["id"] for s in states}
    for r in restores:
        r["undo"] = r["from_id"] in have and r["from_id"] != current
    locks = list_period_locks(catalog, schema, table)
    tags_by_sid: dict[str, list[str]] = {}
    for lk in locks:
        tags_by_sid.setdefault(lk["snapshot_id"], []).append(lk["tag"])
    for s in states:
        s["tags"] = tags_by_sid.get(s["id"], [])
    return {"current": current, "states": states, "restores": restores, "locks": locks}


def _rebuilt(states: list[dict], lake_view: bool = False):
    """A write that put every row there anew (a lake view's refresh, an overwrite) says so, and how the number of rows
    changed: "Rows added" with a table's worth of rows reads as if it doubled. states: newest first."""
    for i, s in enumerate(states):
        if s["what"] not in (WORDS["append"], WORDS["overwrite"]) or not s["total"] or s["added"] != s["total"]:
            continue
        before = states[i + 1]["total"] if i + 1 < len(states) else None
        if before:
            n = s["total"] - before
            s["what"] = "Rebuilt, same number of rows" if not n else f"Rebuilt, {abs(n):,} {'more' if n > 0 else 'fewer'} row{'' if abs(n) == 1 else 's'}"
        elif lake_view and i + 1 == len(states):             # (what it was before isn't kept)
            s["what"] = "Rebuilt"
        else:                                                # (into an empty table, or not known: rows were added)
            continue
        s["rebuilt"] = True


async def preview(user, catalog: str, schema: str, table: str, sid, limit: int = 100):
    return await svc.run_sql(user, f"SELECT * FROM {_q(catalog, schema, table)} FOR VERSION AS OF {snapshot_id(sid)} LIMIT {limit}")


def _set_current(token: str, catalog: str, schema: str, table: str, sid: int, expected: int):
    from pyiceberg.catalog import load_catalog
    from pyiceberg.exceptions import CommitFailedException
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    t = cat.load_table((schema, table))
    now = t.metadata.refs["main"].snapshot_id if "main" in t.metadata.refs else None
    if now != expected:
        raise ApiError("The table changed since you opened its history: look again before restoring.")
    if t.metadata.snapshot_by_id(sid) is None:
        raise ApiError("That state is gone (it expired).")
    if sid == now:
        raise ApiError("That is the table's current state.")
    try:
        t.manage_snapshots().set_current_snapshot(snapshot_id=sid).commit()
    except CommitFailedException:
        raise ApiError("The table changed while restoring: look again before restoring.")


async def restore(user, catalog: str, schema: str, table: str, sid, expected) -> dict:
    sid, expected = snapshot_id(sid), snapshot_id(expected)
    try:
        await asyncio.to_thread(_set_current, user.token, catalog, schema, table, sid, expected)
    except ApiError:
        raise
    except Exception as e:                           # noqa: BLE001 — PyIceberg / catalog errors -> readable message
        raise ApiError(f"Couldn't restore: {str(e)[:300]}") from e
    db.x("insert into table_restores (catalog, schema_name, table_name, from_id, to_id, who, at) values (?,?,?,?,?,?,?)",
         catalog, schema, table, str(expected), str(sid), user.username, time.time())
    return {"from": str(expected), "to": str(sid)}


async def copy(user, catalog: str, schema: str, table: str, sid, new: str) -> str:
    """An earlier state as a new table (schema.name) of the same lakehouse."""
    parts = new.strip().lower().split(".")
    if len(parts) == 1:
        parts = [schema, *parts]
    if len(parts) != 2 or not all(lakefiles.IDENT.match(x) for x in parts):
        raise ApiError("The new table as <name> or <schema>.<name> (lowercase letters, digits and _).")
    await svc.run_sql(user, f"CREATE TABLE {_q(catalog, *parts)} AS SELECT * FROM {_q(catalog, schema, table)} FOR VERSION AS OF {snapshot_id(sid)}")
    return ".".join(parts)


def warnings(catalog: str, schema: str, table: str) -> str:
    """Tables something else writes: a restore doesn't last."""
    from . import lakeviews
    if lakeviews.get(catalog, schema, table):
        return "This is a materialized lake view: its next refresh replaces whatever you restore."
    return ""


# ── Period-Locked Financial Snapshots & "Why Did History Move?" Variance Diff (CORE-06) ──
def validate_tag(tag: str) -> str:
    t = str(tag or "").strip()
    if not TAG_RE.match(t) or t.lower() == "main":
        raise ApiError("Period lock tag: 1-64 letters, digits, '.', '_' or '-' (e.g. 2026-Q3-CLOSE); cannot be 'main'.")
    return t


def _create_iceberg_tag(token: str, catalog: str, schema: str, table: str, sid: int, tag: str, retention_days: int):
    from pyiceberg.catalog import load_catalog
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    t = cat.load_table((schema, table))
    if t.metadata.snapshot_by_id(sid) is None:
        raise ApiError("That snapshot is gone (it expired).")
    t.manage_snapshots().create_tag(snapshot_id=sid, tag_name=tag, max_ref_age_ms=int(retention_days) * 86400 * 1000).commit()


def _remove_iceberg_tag(token: str, catalog: str, schema: str, table: str, tag: str):
    from pyiceberg.catalog import load_catalog
    cat = load_catalog(catalog, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(catalog), token=token,
                       **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
    t = cat.load_table((schema, table))
    if tag in t.metadata.refs:                            # (else it's gone already)
        t.manage_snapshots().remove_tag(tag_name=tag).commit()


def list_period_locks(catalog: str, schema: str = "", table: str = "") -> list[dict]:
    if schema and table:
        rows = db.q("select * from period_locks where catalog=? and schema_name=? and table_name=? order by locked_at desc", catalog, schema, table)
    else:
        rows = db.q("select * from period_locks where catalog=? order by locked_at desc", catalog)
    return [{**r, "schema_sig": json.loads(r.get("schema_sig") or "[]")} for r in rows]


def get_period_lock(catalog: str, schema: str, table: str, tag: str) -> dict | None:
    r = db.q("select * from period_locks where catalog=? and schema_name=? and table_name=? and tag=?", catalog, schema, table, tag)
    return {**r[0], "schema_sig": json.loads(r[0].get("schema_sig") or "[]")} if r else None


async def lock_period(user, catalog: str, schema: str, table: str, tag: str, snapshot=None, note: str = "",
                      retention_days: int = 3650) -> dict:
    """Create an immutable Iceberg named snapshot tag (Period Lock) for financial close / audit reproducibility."""
    tag = validate_tag(tag)
    if get_period_lock(catalog, schema, table, tag):
        raise ApiError(f"Period lock {tag!r} already exists on {catalog}.{schema}.{table} (locks are immutable; unlock with a reason first).")
    days = max(1, min(int(retention_days or 3650), 36500))
    if snapshot is None or str(snapshot).strip() == "":
        _, cur = await svc.run_sql(user, f"SELECT snapshot_id FROM {_q(catalog, schema, f'{table}$refs')} WHERE name = 'main'")
        if not cur or cur[0][0] is None:
            raise ApiError("Table has no current snapshot to lock.")
        sid = snapshot_id(cur[0][0])
    else:
        sid = snapshot_id(snapshot)
    try:
        cols = await svc.describe(user, catalog, schema, table)
        schema_sig = [{"name": c["name"], "type": c["type"]} for c in cols]
    except Exception:                                     # noqa: BLE001
        schema_sig = []
    try:
        await asyncio.to_thread(_create_iceberg_tag, getattr(user, "token", ""), catalog, schema, table, sid, tag, days)
    except ApiError:
        raise
    except Exception as e:                                # noqa: BLE001
        raise ApiError(f"Couldn't create Iceberg tag {tag!r}: {str(e)[:300]}") from e
    now = time.time()
    db.x("insert into period_locks (catalog, schema_name, table_name, tag, snapshot_id, note, locked_by, locked_at, retention_days, schema_sig) "
         "values (?,?,?,?,?,?,?,?,?,?)",
         catalog, schema, table, tag, str(sid), str(note or "").strip()[:500], user.username, now, days, json.dumps(schema_sig))
    from . import audit
    audit.record(user.username, getattr(user, "sub", ""), "studio", "Locked a period snapshot",
                 pid=lakefiles.project_of(catalog) or "", target=f"{catalog}.{schema}.{table}@{tag}",
                 detail={"snapshot_id": str(sid), "note": str(note or "")[:200], "retention_days": days})
    return get_period_lock(catalog, schema, table, tag)


async def unlock_period(user, catalog: str, schema: str, table: str, tag: str, reason: str) -> dict:
    """Explicitly unlock a period tag with an audited reason."""
    tag = validate_tag(tag)
    if not str(reason or "").strip():
        raise ApiError("Unlocking a closed period requires a reason.")
    lk = get_period_lock(catalog, schema, table, tag)
    if not lk:
        raise ApiError(f"No period lock {tag!r} on {catalog}.{schema}.{table}.")
    try:
        await asyncio.to_thread(_remove_iceberg_tag, getattr(user, "token", ""), catalog, schema, table, tag)
    except Exception as e:                                # noqa: BLE001 — PyIceberg / catalog errors -> readable message
        raise ApiError(f"Couldn't remove the Iceberg tag {tag!r}, so the period stays locked: {str(e)[:300]}") from e
    db.x("delete from period_locks where id=?", lk["id"])
    from . import audit
    audit.record(user.username, getattr(user, "sub", ""), "studio", "Unlocked a period snapshot",
                 pid=lakefiles.project_of(catalog) or "", target=f"{catalog}.{schema}.{table}@{tag}",
                 detail={"snapshot_id": lk["snapshot_id"], "reason": str(reason).strip()[:300]})
    return {"unlocked": tag, "snapshot_id": lk["snapshot_id"]}


def _col_ident(name: str) -> str:
    n = str(name or "").strip()
    if not n or len(n) > 128 or any(ch in n for ch in '";\n\r'):
        raise ApiError(f"Invalid column name: {n!r}")
    return '"' + n.replace('"', '""') + '"'


EXAMPLES = 10


def _sides(catalog: str, schema: str, table: str, lock_sid: int, compare_sid: int | None) -> tuple[str, str]:
    ref = _q(catalog, schema, table)
    return f"{ref} FOR VERSION AS OF {snapshot_id(lock_sid)}", f"{ref} FOR VERSION AS OF {snapshot_id(compare_sid)}" if compare_sid is not None else ref


def build_keys_sql(catalog: str, schema: str, table: str, lock_sid: int, key_columns: list[str], *, compare_sid: int | None = None) -> str:
    """How many keys are there more than once: locked, compared with."""
    ks = ", ".join(_col_ident(k) for k in key_columns)
    return "SELECT " + ", ".join(f"(SELECT count(*) FROM (SELECT 1 AS x FROM {src} GROUP BY {ks} HAVING count(*) > 1) AS d)"
                                 for src in _sides(catalog, schema, table, lock_sid, compare_sid))


def build_variance_sql(catalog: str, schema: str, table: str, lock_sid: int, key_columns: list[str],
                       measure_column: str, *, group_by: str = "", compare_sid: int | None = None, limit: int = EXAMPLES) -> str:
    """Build a Trino FULL OUTER JOIN SQL query comparing a locked snapshot against current (or compare_sid)
    to decompose variance into added/backdated rows, deleted rows, attribute remaps, and value restatements: the largest
    `limit` differences of each, every one with how many its category has in all and what they add up to."""
    if not key_columns:
        raise ApiError("At least one key column is required to compute a variance diff.")
    left_src, right_src = _sides(catalog, schema, table, lock_sid, compare_sid)
    ks = [_col_ident(k) for k in key_columns]
    m = _col_ident(measure_column)
    g = f"cast({_col_ident(group_by)} AS varchar)" if group_by else "''"
    key_expr = " || '|' || ".join(f"coalesce(cast({k} AS varchar), '')" for k in ks)
    side = lambda src: f"(SELECT {', '.join(f'{k} AS __k{i}' for i, k in enumerate(ks))}, {key_expr} AS __k, cast({m} AS double) AS __m, {g} AS __g FROM {src})"   # noqa: E731
    join_on = " AND ".join(f"l.__k{i} IS NOT DISTINCT FROM r.__k{i}" for i in range(len(ks)))
    moved, changed = "l.__g IS DISTINCT FROM r.__g", "coalesce(l.__m, 0.0) <> coalesce(r.__m, 0.0)"
    return (
        f"WITH locked AS {side(left_src)}, cur AS {side(right_src)}, "
        f"diff AS (SELECT coalesce(r.__k, l.__k) AS key_id, "
        f"CASE WHEN l.__k IS NULL THEN 'added' "
        f"WHEN r.__k IS NULL THEN 'deleted' "
        f"WHEN {changed} AND {moved} THEN 'remapped_and_changed' "
        f"WHEN {moved} THEN 'remapped' "
        f"ELSE 'value_changed' END AS category, "
        f"l.__m AS locked_val, r.__m AS current_val, coalesce(r.__m, 0.0) - coalesce(l.__m, 0.0) AS delta, "
        f"l.__g AS locked_group, r.__g AS current_group "
        f"FROM locked l FULL OUTER JOIN cur r ON {join_on} "
        f"WHERE l.__k IS NULL OR r.__k IS NULL OR {moved} OR {changed}), "
        f"ranked AS (SELECT diff.*, count(*) OVER (PARTITION BY category) AS n, sum(delta) OVER (PARTITION BY category) AS total, "
        f"row_number() OVER (PARTITION BY category ORDER BY abs(delta) DESC, key_id) AS place FROM diff) "
        f"SELECT key_id, category, locked_val, current_val, delta, locked_group, current_group, n, total FROM ranked "
        f"WHERE place <= {max(1, min(int(limit), 100))} ORDER BY category, place"
    )


def classify_variance(diff_rows: list[tuple], locked_total: float, current_total: float,
                      locked_schema: list[dict] | None = None, current_schema: list[dict] | None = None) -> dict:
    """Aggregate variance rows into FP&A categories: added/backdated, deleted, attribute remaps, value restatements, schema diff."""
    buckets = {k: {"count": 0, "delta": 0.0, "samples": []}
               for k in ("added", "deleted", "remapped", "value_changed", "remapped_and_changed")}
    for r in diff_rows:
        key_id, cat, lv, cv, delta, lg, cg = r[0], str(r[1]), r[2], r[3], float(r[4] or 0.0), r[5], r[6]
        if cat not in buckets:
            continue
        b = buckets[cat]
        b["count"], b["delta"] = int(r[7]), round(float(r[8] or 0.0), 4)      # (of the whole category, not of these examples)
        b["samples"].append({"key": str(key_id), "locked": lv, "current": cv, "delta": round(delta, 4),
                             **({"from_group": lg, "to_group": cg} if lg != cg else {})})
    l_cols = {c["name"]: c["type"] for c in (locked_schema or [])}
    c_cols = {c["name"]: c["type"] for c in (current_schema or [])}
    schema_diff = {
        "added": sorted(set(c_cols) - set(l_cols)),
        "removed": sorted(set(l_cols) - set(c_cols)),
        "retyped": [{"column": k, "was": l_cols[k], "now": c_cols[k]} for k in sorted(set(l_cols) & set(c_cols)) if l_cols[k] != c_cols[k]],
    }
    net = round(float(current_total) - float(locked_total), 4)
    pct = round((net / locked_total) * 100.0, 2) if locked_total else None
    parts = []
    if buckets["added"]["count"]:
        parts.append(f"{buckets['added']['delta']:+,.2f} from {buckets['added']['count']} added/backdated row{'s' if buckets['added']['count'] != 1 else ''}")
    if buckets["deleted"]["count"]:
        parts.append(f"{buckets['deleted']['delta']:+,.2f} from {buckets['deleted']['count']} deleted row{'s' if buckets['deleted']['count'] != 1 else ''}")
    chg_n = buckets["value_changed"]["count"] + buckets["remapped_and_changed"]["count"]
    chg_d = round(buckets["value_changed"]["delta"] + buckets["remapped_and_changed"]["delta"], 4)
    if chg_n:
        parts.append(f"{chg_d:+,.2f} from {chg_n} value restatement{'s' if chg_n != 1 else ''}")
    if buckets["remapped"]["count"]:
        parts.append(f"{buckets['remapped']['count']} attribute remap{'s' if buckets['remapped']['count'] != 1 else ''} (zero net total impact)")
    if any(schema_diff.values()):
        parts.append("schema changed since lock")
    summary = (f"Net movement {net:+,.2f}" + (f" ({pct:+.2f}%)" if pct is not None else "") +
               (": " + ", ".join(parts) + "." if parts else ": no differences detected."))
    return {
        "locked_total": round(float(locked_total), 4),
        "current_total": round(float(current_total), 4),
        "net_delta": net,
        "pct_change": pct,
        "categories": buckets,
        "schema_diff": schema_diff,
        "summary": summary,
    }


async def variance_diff(user, catalog: str, schema: str, table: str, tag: str, key_columns: list[str],
                        measure_column: str, *, group_by: str = "", compare_to: str | None = None, limit: int = EXAMPLES) -> dict:
    """Compare a Period Lock snapshot against current main (or another tag/snapshot) and explain why history moved."""
    lk = get_period_lock(catalog, schema, table, validate_tag(tag))
    if not lk:
        raise ApiError(f"Period lock {tag!r} not found on {catalog}.{schema}.{table}.")
    compare_sid = None
    if compare_to:
        other_lk = get_period_lock(catalog, schema, table, compare_to)
        compare_sid = int(other_lk["snapshot_id"]) if other_lk else snapshot_id(compare_to)
    m = _col_ident(measure_column)
    lock_sid = int(lk["snapshot_id"])
    left_src, right_src = _sides(catalog, schema, table, lock_sid, compare_sid)
    sql = build_variance_sql(catalog, schema, table, lock_sid, key_columns, measure_column, group_by=group_by, compare_sid=compare_sid, limit=limit)
    _, dup = await svc.run_sql(user, build_keys_sql(catalog, schema, table, lock_sid, key_columns, compare_sid=compare_sid), catalog=catalog, limit=1)
    if dup and any(dup[0]):                               # (each such row would be compared with every other: made-up differences)
        raise ApiError(f"{', '.join(key_columns)} doesn't name one row: {int(dup[0][0]):,} of its values are there more than once at the lock, "
                       f"{int(dup[0][1]):,} in what it's compared with. Add the columns that make a row unique.")
    _, tot_l = await svc.run_sql(user, f"SELECT coalesce(sum(cast({m} AS double)), 0.0) FROM {left_src}", catalog=catalog, limit=1)
    _, tot_r = await svc.run_sql(user, f"SELECT coalesce(sum(cast({m} AS double)), 0.0) FROM {right_src}", catalog=catalog, limit=1)
    _, diff_rows = await svc.run_sql(user, sql, catalog=catalog, limit=500)
    try:
        cur_schema = [{"name": c["name"], "type": c["type"]} for c in await svc.describe(user, catalog, schema, table)]
    except Exception:                                     # noqa: BLE001
        cur_schema = []
    res = classify_variance(diff_rows, float(tot_l[0][0] or 0.0), float(tot_r[0][0] or 0.0), lk.get("schema_sig"), cur_schema)
    return {"table": f"{catalog}.{schema}.{table}", "lock_tag": lk["tag"], "lock_snapshot_id": lk["snapshot_id"],
            "compare_to": compare_to or "main", "measure": measure_column, "keys": key_columns, "group_by": group_by, **res}
