"""Materialized lake views (Fabric: `CREATE MATERIALIZED LAKE VIEW`), on Trino + Iceberg.

Fabric's medallion layers are declared as views over other tables, with data quality
constraints, and refreshed in lineage order on a schedule. Trino can't create materialized
views on an Iceberg REST catalog, so Studio keeps the definition and materializes it as an
ordinary Iceberg table (CREATE OR REPLACE TABLE ... AS SELECT), as the person (or workspace
identity) asking. Statements accepted wherever SQL runs (SQL editor, saved queries, notebooks'
%%sql and spark.sql, pipeline SQL steps, MCP run_sql):

    CREATE [OR REPLACE] MATERIALIZED LAKE VIEW [IF NOT EXISTS] [lakehouse.]schema.name
      [( CONSTRAINT c CHECK (expr) [ON MISMATCH DROP | FAIL], ... )]
      [PARTITIONED BY (...)] [COMMENT '...'] [TBLPROPERTIES (...)]
    AS <select, Spark SQL or Trino SQL>

The select is read in the dialect of where the statement came from: Trino for the SQL editor, saved
queries, pipeline SQL steps and MCP run_sql; Spark for notebooks (%%sql, spark.sql). It matters: Spark's
TIMESTAMP is zoned and its date_diff differs, so reading Trino SQL as Spark changed what it meant. Each
view keeps its dialect, so a deployment replays its source the way it was written.
    REFRESH MATERIALIZED LAKE VIEW [lakehouse.]schema.name [FULL]
    REFRESH MATERIALIZED LAKE VIEWS              -- Poldrix: all of them, in lineage order
    DROP MATERIALIZED LAKE VIEW [IF EXISTS] [lakehouse.]schema.name

A row passes a constraint only when the condition is TRUE (NULL counts as a mismatch):
DROP leaves it out, FAIL (the default, as in Fabric) stops the refresh and keeps the
previous contents. Every refresh is recorded with its row counts per constraint, which is
the data quality report.
"""
import asyncio
import json
import os
import re
import time

import sqlglot
from sqlglot import exp

from . import db
from .services import ApiError, Forbidden

SCHEMA = """
create table if not exists lake_views (
  catalog text, schema_name text, name text, source text, select_sql text, constraints text,
  deps text, comment text, created_by text, created_at real, refreshed_at real, status text,
  message text, row_count integer, dropped text, primary key (catalog, schema_name, name));
create table if not exists lake_view_watch (
  catalog text primary key, on_change integer default 0, by text, at real, seen text, last real);
create table if not exists lake_view_runs (
  id integer primary key autoincrement, catalog text, started real, finished real, status text,
  who text, trigger text, detail text);
"""

STMT = re.compile(r"^\s*(create\s+(or\s+replace\s+)?|refresh\s+|drop\s+)materialized\s+lake\s+views?\b", re.I | re.S)
NAME = r"((?:`[^`]+`|\"[^\"]+\"|[A-Za-z_][\w$]*)(?:\s*\.\s*(?:`[^`]+`|\"[^\"]+\"|[A-Za-z_][\w$]*)){0,2})"
CREATE = re.compile(r"^\s*create\s+(?P<replace>or\s+replace\s+)?materialized\s+lake\s+view\s+"
                    r"(?P<ine>if\s+not\s+exists\s+)?" + NAME.replace("(", "(?P<name>", 1) + r"\s*(?P<rest>.*)$",
                    re.I | re.S)
REFRESH = re.compile(r"^\s*refresh\s+materialized\s+lake\s+view\s+" + NAME + r"(\s+full)?\s*(?:;\s*)?$", re.I | re.S)
REFRESH_ALL = re.compile(r"^\s*refresh\s+materialized\s+lake\s+views\s*(?:;\s*)?$", re.I)
DROP = re.compile(r"^\s*drop\s+materialized\s+lake\s+view\s+(if\s+exists\s+)?" + NAME + r"\s*(?:;\s*)?$", re.I | re.S)
CONSTRAINT = re.compile(r"^\s*constraint\s+(?P<name>[A-Za-z_]\w*)\s+check\s*(?P<expr>\(.*\))\s*"
                        r"(?:on\s+mismatch\s+(?P<action>drop|fail))?\s*$", re.I | re.S)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "inc" not in {r[1] for r in c.execute("pragma table_info(lake_views)")}:
            c.execute("alter table lake_views add column inc text")       # (what the last refresh read: incremental refresh)
        if "dialect" not in {r[1] for r in c.execute("pragma table_info(lake_views)")}:
            c.execute("alter table lake_views add column dialect text")   # spark (notebooks; older views) or trino


def is_statement(sql: str) -> bool:
    return bool(STMT.match(_strip_comments(sql)))


def _strip_comments(sql: str) -> str:
    return re.sub(r"^(\s*--[^\n]*\n)+", "", sql.strip() + "\n").strip()


def _ident(part: str) -> str:
    part = part.strip()
    if part[:1] in "`\"":
        return part[1:-1]
    return part.lower()


def resolve(name: str, catalog: str) -> tuple[str, str, str]:
    """[lakehouse.]schema.name -> (catalog, schema, name); one part means schema dbo.
    A lakehouse prefix that differs only in case (Fabric's SalesLakehouse) is this lakehouse."""
    parts = [_ident(p) for p in re.findall(r"`[^`]+`|\"[^\"]+\"|[^.\s]+", name)]
    if len(parts) == 1:
        return catalog, "dbo", parts[0].lower()
    if len(parts) == 2:
        return catalog, parts[0].lower(), parts[1].lower()
    return parts[0].lower(), parts[1].lower(), parts[2].lower()


def _balanced(text: str, start: int) -> int:
    """Index just past the parenthesis group opening at text[start]."""
    depth, i, quote = 0, start, None
    while i < len(text):
        ch = text[i]
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"`":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    raise ApiError("unbalanced parentheses in the lake view definition")


def _split_top(text: str) -> list[str]:
    out, depth, cur, quote = [], 0, "", None
    for ch in text:
        if quote:
            quote = None if ch == quote else quote
        elif ch in "'\"`":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            out.append(cur)
            cur = ""
            continue
        cur += ch
    if cur.strip():
        out.append(cur)
    return out


DIALECTS = ("spark", "trino")


def _dialect(dialect: str | None) -> str:
    d = (dialect or "spark").lower()
    if d not in DIALECTS:
        raise ApiError(f"Lake view SQL is Spark or Trino SQL, not {dialect!r}.")
    return d


def _to_trino(select: str, dialect: str = "spark") -> exp.Expression:
    """Spark SQL (Fabric notebooks) or Trino SQL (SQL editor, pipelines, MCP) -> a parsed query, read in
    the dialect it was written in (written out as Trino by the caller)."""
    try:
        tree = sqlglot.parse_one(select, read=_dialect(dialect))
    except sqlglot.errors.ParseError as e:
        raise ApiError(f"Can't read the lake view's query: {str(e).splitlines()[0][:300]}") from e
    if not isinstance(tree, (exp.Select, exp.Union, exp.Subquery, exp.With)) and not tree.find(exp.Select):
        raise ApiError("A lake view is defined by a SELECT query.")
    return tree


def _cond_to_trino(expr: str, dialect: str = "spark") -> str:
    try:
        tree = sqlglot.parse_one(f"SELECT 1 WHERE {expr}", read=_dialect(dialect))
    except sqlglot.errors.ParseError as e:
        raise ApiError(f"Can't read the constraint {expr!r}: {str(e).splitlines()[0][:200]}") from e
    return tree.args["where"].this.sql(dialect="trino")


MOST = 500_000                        # characters


def parse_create(sql: str, catalog: str, dialect: str = "spark") -> dict:
    if len(sql) > MOST:
        raise ApiError(f"A lake view's definition is at most {MOST:,} characters.")
    m = CREATE.match(_strip_comments(sql).rstrip().rstrip(";"))
    if not m:
        raise ApiError("Expected CREATE MATERIALIZED LAKE VIEW <name> [(CONSTRAINT ...)] AS SELECT ...")
    cat, schema, name = resolve(m.group("name"), catalog)
    rest = m.group("rest")
    constraints, comment = [], ""
    if rest.startswith("("):
        end = _balanced(rest, 0)
        for part in _split_top(rest[1:end - 1]):
            c = CONSTRAINT.match(part)
            if not c:
                raise ApiError(f"Expected CONSTRAINT <name> CHECK (<condition>) [ON MISMATCH DROP|FAIL], got {part.strip()!r}")
            constraints.append({"name": c.group("name").lower(), "check": c.group("expr").strip()[1:-1].strip(),
                                "action": (c.group("action") or "fail").lower()})
        rest = rest[end:].lstrip()
    while True:                       # PARTITIONED BY (...), COMMENT '...', TBLPROPERTIES (...): before AS
        mm = re.match(r"(?is)^(partitioned\s+by|tblproperties)\s*\(", rest)
        if mm:
            end = _balanced(rest, mm.end() - 1)
            rest = rest[end:].lstrip()
            continue
        mm = re.match(r"(?is)^comment\s+'((?:[^']|'')*)'\s*", rest)
        if mm:
            comment = mm.group(1).replace("''", "'")
            rest = rest[mm.end():]
            continue
        break
    mm = re.match(r"(?is)^as\s+(.*)$", rest)
    if not mm:
        raise ApiError("Expected AS <select> after the lake view's name and constraints.")
    tree = _to_trino(mm.group(1), dialect)
    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    deps = {}
    for t in tree.find_all(exp.Table):
        if not t.name or (not t.db and t.name.lower() in ctes):
            continue
        ref = ".".join(p for p in (t.catalog, t.db, t.name) if p)
        dep = resolve(ref if t.db else f"dbo.{t.name}", cat)
        if t.catalog and t.catalog.lower() == cat.lower():
            dep = (cat, dep[1], dep[2])
        # this lakehouse in another letter case (SalesLakehouse.bronze.x): name it as Trino will
        t.set("catalog", exp.to_identifier(dep[0]) if t.catalog else None)
        deps[dep] = True
    for c in constraints:
        c["trino"] = _cond_to_trino(c["check"], dialect)
    return {"catalog": cat, "schema": schema, "name": name, "replace": bool(m.group("replace")),
            "if_not_exists": bool(m.group("ine")), "select": tree.sql(dialect="trino"),
            "constraints": constraints, "deps": list(deps), "comment": comment, "source": sql.strip(), "dialect": _dialect(dialect)}


def _q(*parts):
    return ".".join('"' + p.replace('"', '""') + '"' for p in parts)


def get(catalog, schema, name) -> dict | None:
    rows = db.q("select * from lake_views where catalog=? and schema_name=? and name=?", catalog, schema, name)
    return _row(rows[0]) if rows else None


def _row(r: dict) -> dict:
    r = dict(r)
    r["constraints"] = json.loads(r["constraints"] or "[]")
    r["deps"] = [tuple(d) for d in json.loads(r["deps"] or "[]")]
    r["dropped"] = json.loads(r["dropped"] or "{}")
    r["schema"] = r["schema_name"]
    return r


def list_for(catalog: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from lake_views where catalog=? order by schema_name, name", catalog)]


def runs_for(catalog: str, limit=20) -> list[dict]:
    out = []
    for r in db.q("select * from lake_view_runs where catalog=? order by id desc limit ?", catalog, limit):
        r["detail"] = json.loads(r["detail"] or "[]")
        out.append(r)
    return out


def lineage(catalog: str) -> list[dict]:
    """Layers for the lineage picture: sources (tables the views read) first, then each view in
    the column after its last input."""
    views = list_for(catalog)
    key = lambda v: (v["catalog"], v["schema"], v["name"])  # noqa: E731
    by_key = {key(v): v for v in views}
    level: dict = {}

    def lvl(k, seen=()):
        if k in level:
            return level[k]
        v = by_key.get(k)
        if v is None or k in seen:
            return 0
        level[k] = 1 + max((lvl(tuple(d), seen + (k,)) for d in v["deps"]), default=0)
        return level[k]
    nodes = {}
    for v in views:
        nodes[key(v)] = {"key": key(v), "view": v, "level": lvl(key(v))}
        for d in v["deps"]:
            d = tuple(d)
            if d not in by_key:
                nodes.setdefault(d, {"key": d, "view": None, "level": 0})
    cols = {}
    for n in nodes.values():
        cols.setdefault(n["level"], []).append(n)
    return [sorted(cols[i], key=lambda n: n["key"]) for i in sorted(cols)]


def order(views: list[dict]) -> list[dict]:
    """Dependencies first (views that read other views refresh after them)."""
    key = lambda v: (v["catalog"], v["schema"], v["name"])  # noqa: E731
    by_key = {key(v): v for v in views}
    done, out = set(), []

    def visit(v, path=()):
        k = key(v)
        if k in done:
            return
        if k in path:
            raise ApiError(f"lake views depend on each other in a cycle: {'.'.join(k)}")
        for d in v["deps"]:
            if tuple(d) in by_key:
                visit(by_key[tuple(d)], path + (k,))
        done.add(k)
        out.append(v)
    for v in views:
        visit(v)
    return out


async def _sql(user, query, catalog):
    from . import services as svc
    return await svc.run_sql(user, query, catalog=catalog, limit=0)


# ── optimal refresh (Fabric): nothing when nothing changed, only the new rows when that's exact, else all of it ──
def _definition(v: dict) -> str:
    import hashlib
    return hashlib.sha256(json.dumps([v.get("select_sql") or v.get("select"), v["constraints"]]).encode()).hexdigest()[:16]


def appendable(select_sql: str) -> exp.Table | None:
    """The one table a view reads when its rows depend on that table's rows one by one (a projection and a filter: no
    aggregates, joins, DISTINCT, windows, LIMIT, ORDER, set operations or subqueries): then new source rows only add rows."""
    try:
        tree = sqlglot.parse_one(select_sql, read="trino")
    except Exception:                                      # noqa: BLE001
        return None
    if not isinstance(tree, exp.Select):
        return None
    tables = list(tree.find_all(exp.Table))
    bad = (exp.AggFunc, exp.Join, exp.Distinct, exp.Window, exp.Limit, exp.Fetch, exp.Offset, exp.Order, exp.Group, exp.Having, exp.Union, exp.Except,
           exp.Intersect, exp.Subquery, exp.Lateral, exp.Unnest, exp.With)
    if len(tables) != 1 or any(tree.find(k) for k in bad) or any(n is not tree for n in tree.find_all(exp.Select)):
        return None
    return tables[0]


def _with_source(select_sql: str, table: exp.Table, inner: str) -> str:
    """The view's SELECT with its one table read through `inner` (a SELECT * of it, pinned or limited), keeping its alias."""
    tree = sqlglot.parse_one(select_sql, read="trino")
    t = next(tree.find_all(exp.Table))
    alias = t.alias or t.name
    t.replace(exp.Subquery(this=sqlglot.parse_one(inner, read="trino"), alias=exp.TableAlias(this=exp.to_identifier(alias))))
    return tree.sql(dialect="trino")


async def _plan(user, v: dict, full: bool) -> dict:
    """How to refresh: {"mode": "unchanged" | "incremental" | "full", "why", "snaps" (the sources' snapshots now), …}."""
    cat, schema, name = v["catalog"], v["schema"], v["name"]
    deps = [tuple(d) for d in v["deps"]]
    snaps = await _snapshots(deps + [(cat, schema, name)])
    me = snaps.pop(f"{cat}.{schema}.{name}", None)
    try:
        was = json.loads(v.get("inc") or "{}")
    except ValueError:
        was = {}
    plan = {"mode": "full", "why": "first refresh" if not was else "asked for (FULL)" if full else "", "snaps": snaps, "view_snap": me}
    if full or not was:
        return plan
    if was.get("def") != _definition(v) or me is None or was.get("view_snap") != me:
        return {**plan, "why": "its definition or its table changed"}
    if any(x is None for x in snaps.values()):
        return {**plan, "why": "a source's snapshot can't be read"}
    if snaps == was.get("snaps"):
        return {**plan, "mode": "unchanged", "why": "nothing it reads changed"}
    src = appendable(v.get("select_sql") or v.get("select"))
    if src is None or len(deps) != 1:
        return {**plan, "why": "it isn't a plain projection and filter of one table"}
    dep = deps[0]
    key = ".".join(dep)
    old, new = was.get("snaps", {}).get(key), snaps[key]
    _, rows = await _sql(user, f'SELECT snapshot_id, parent_id, operation FROM {_q(dep[0], dep[1], dep[2] + "$snapshots")}', cat)
    parent = {r[0]: (r[1], r[2]) for r in rows}
    ids, at = [], new
    while at is not None and at != old:                 # (from now back to where the last refresh was)
        if at not in parent:
            return {**plan, "why": "the source's history doesn't reach the last refresh (expired snapshots)"}
        pid, op = parent[at]
        if op != "append":
            return {**plan, "why": f"the source had a {op} since the last refresh, not only new rows"}
        ids.append(at)
        at = pid
    if at != old:
        return {**plan, "why": "the source was made again since the last refresh"}
    return {**plan, "mode": "incremental", "why": f"{len(ids)} append{'s' if len(ids) != 1 else ''} to {dep[1]}.{dep[2]}", "dep": dep, "ids": ids, "table": src, "new": new}


class _Stale(Exception):
    """The view changed between the plan and the write."""


_locks: dict[tuple, asyncio.Lock] = {}


async def _materialize(user, v: dict, full: bool = False) -> dict:
    """One refresh at a time per view (a schedule and a click at once would both add the same new rows), from its state
    read afresh."""
    k = (v["catalog"], v["schema"], v["name"])
    async with _locks.setdefault(k, asyncio.Lock()):
        fresh = next((x for x in list_for(v["catalog"]) if (x["catalog"], x["schema"], x["name"]) == k), v)
        return await _materialize_one(user, fresh, full)


async def _materialize_one(user, v: dict, full: bool = False) -> dict:
    """One refresh: check constraints, then replace the table (or add the new rows). Returns the run detail."""
    t0 = time.time()
    cat, schema, name = v["catalog"], v["schema"], v["name"]
    cons = v["constraints"]
    sel = v["select_sql"] if "select_sql" in v else v["select"]
    detail = {"view": f"{schema}.{name}", "constraints": {}, "rows": None, "status": "success", "message": ""}
    try:
        plan = await _plan(user, v, full)
    except Exception as e:                                 # noqa: BLE001 — (the plan is an optimisation: when it can't be made, all of it)
        plan = {"mode": "full", "why": f"couldn't tell what changed ({e})", "snaps": {}, "view_snap": None}
    detail.update(mode=plan["mode"], why=plan["why"])
    if plan["mode"] == "unchanged":
        detail.update(rows=v.get("row_count"), seconds=round(time.time() - t0, 1))
        db.x("update lake_views set refreshed_at=?, status='success', message=? where catalog=? and schema_name=? and name=?",
             time.time(), "unchanged: nothing it reads changed", cat, schema, name)
        return detail
    one = appendable(sel) if len(v["deps"]) == 1 else None
    if plan["mode"] == "incremental":
        dep, ids = plan["dep"], ",".join(str(i) for i in plan["ids"])
        src = _q(*dep)
        sel = _with_source(sel, plan["table"], f'SELECT * FROM {src} FOR VERSION AS OF {plan["new"]} WHERE "$path" IN '
                           f'(SELECT data_file.file_path FROM {_q(dep[0], dep[1], dep[2] + "$entries")} WHERE status <> 2 AND snapshot_id IN ({ids}))')
    elif one is not None and plan["snaps"].get(".".join(v["deps"][0])) is not None:
        # (pinned to the snapshot noted, so the next incremental refresh starts exactly where this one read)
        sel = _with_source(sel, one, f'SELECT * FROM {_q(*v["deps"][0])} FOR VERSION AS OF {plan["snaps"][".".join(v["deps"][0])]}')
    try:
        await _sql(user, f"CREATE SCHEMA IF NOT EXISTS {_q(cat, schema)}", cat)
        counts = ", ".join(f"count_if(NOT coalesce(({c['trino']}), false))" for c in cons)
        _, rows = await _sql(user, f"SELECT count(*){', ' + counts if counts else ''} FROM ({sel}) AS src", cat)
        total, bad = rows[0][0], list(rows[0][1:])
        failing = []
        for c, n in zip(cons, bad):
            detail["constraints"][c["name"]] = {"action": c["action"], "mismatches": n, "check": c["check"]}
            if c["action"] == "fail" and n:
                failing.append(f"{c['name']} ({n} row{'s' if n != 1 else ''})")
        if failing:
            raise ApiError(f"constraint {', '.join(failing)} failed (ON MISMATCH FAIL): the view keeps its previous contents")
        where = " AND ".join(f"coalesce(({c['trino']}), false)" for c in cons if c["action"] == "drop")
        dropped = sum(detail["constraints"][c["name"]]["mismatches"] for c in cons if c["action"] == "drop")
        if plan["mode"] == "incremental":
            # (still the view the plan saw? A refresh elsewhere in between already added these rows: then all of it)
            now = (await _snapshots([(cat, schema, name)])).get(f"{cat}.{schema}.{name}")
            if now != plan.get("view_snap"):
                raise _Stale()
            if total:
                await _sql(user, f"INSERT INTO {_q(cat, schema, name)} SELECT * FROM ({sel}) AS src" + (f" WHERE {where}" if where else ""), cat)
            detail["added"] = total - dropped
            detail["rows"] = (await _sql(user, f"SELECT count(*) FROM {_q(cat, schema, name)}", cat))[1][0][0]
        else:
            await _sql(user, f"CREATE OR REPLACE TABLE {_q(cat, schema, name)} AS SELECT * FROM ({sel}) AS src"
                             + (f" WHERE {where}" if where else ""), cat)
            detail["rows"] = total - dropped if not where else (await _sql(
                user, f"SELECT count(*) FROM {_q(cat, schema, name)}", cat))[1][0][0]
        try:
            after = (await _snapshots([(cat, schema, name)])).get(f"{cat}.{schema}.{name}")
        except Exception:                                  # noqa: BLE001 — (then the next refresh is a full one)
            after = None
        inc = {"def": _definition(v), "snaps": plan["snaps"], "view_snap": after} if plan["snaps"] and after is not None else None
        if inc and one is None and any(x is None for x in plan["snaps"].values()):
            inc = None
    except _Stale:
        return await _materialize_one(user, v, full=True)
    except ApiError as e:
        detail.update(status="failed", message=str(e))
        inc = None
    detail["seconds"] = round(time.time() - t0, 1)
    msg = detail["message"] or (f"{detail['mode']}: {detail['why']}" if detail.get("why") else "")
    db.x("update lake_views set refreshed_at=?, status=?, message=?, row_count=coalesce(?, row_count), dropped=?, inc=? "
         "where catalog=? and schema_name=? and name=?", time.time(), detail["status"], msg,
         detail["rows"], json.dumps(detail["constraints"]), json.dumps(inc) if inc else None, cat, schema, name)
    return detail


def _record(catalog, started, details, who, trigger):
    status = "failed" if any(d["status"] == "failed" for d in details) else "success"
    if any(d["status"] == "skipped" for d in details) and status == "success":
        status = "failed"
    db.x("insert into lake_view_runs (catalog, started, finished, status, who, trigger, detail) values (?,?,?,?,?,?,?)",
         catalog, started, time.time(), status, who, trigger, json.dumps(details))
    return status


async def refresh(user, catalog: str, names: list[tuple] | None = None, trigger="manual", full: bool = False) -> dict:
    """Refresh lake views in lineage order (all of the lakehouse's, or `names` and what they
    read). A failed view skips the views that read it."""
    views = list_for(catalog)
    if names is not None:
        want = {tuple(n) for n in names}
        key = lambda v: (v["catalog"], v["schema"], v["name"])  # noqa: E731
        by_key = {key(v): v for v in views}
        unknown = want - set(by_key)
        if unknown:
            raise ApiError("not a materialized lake view: " + ", ".join(".".join(k[1:]) for k in sorted(unknown)))
        views = [by_key[k] for k in want]
    started, details, failed = time.time(), [], set()
    for v in order(views):
        k = (v["catalog"], v["schema"], v["name"])
        if any(tuple(d) in failed for d in v["deps"]):
            failed.add(k)
            details.append({"view": f"{v['schema']}.{v['name']}", "status": "skipped", "rows": None,
                            "message": "skipped: a view it reads failed", "constraints": {}})
            db.x("update lake_views set status='skipped', message=? where catalog=? and schema_name=? and name=?",
                 "skipped: a view it reads failed", *k)
            continue
        d = await _materialize(user, v, full)
        if d["status"] == "failed":
            failed.add(k)
        details.append(d)
    status = _record(catalog, started, details, user.username, trigger)
    return {"status": status, "views": details}


async def as_owner(catalog: str, user):
    """Who re-makes a lake view of `catalog` on someone's behalf (a hand-over, a switch to a product, a version move): the
    workspace's identity, which refreshes it from then on, so what it stores is what that workspace may see. A person
    making it would store what *they* see: masks that hold for them (and not for the workspace) would be kept in it.
    Without an identity, the person. An identity that can't be used now is an error, not the person: they may see more
    than the workspace, and what they see would be stored."""
    from . import lakefiles, pipelines as pl
    pid = lakefiles.project_of(catalog)
    if pid and pl.identity(pid) is not None:
        try:
            return await pl.identity_user(pid)
        except Exception as e:                                # noqa: BLE001
            raise ApiError(f"The lake view can't be made as {catalog}'s workspace identity right now ({str(e)[:120]}): try again in a minute.") from None
    return user


async def execute(user, sql: str, catalog: str | None, dialect: str = "spark") -> tuple[list, list]:
    """dialect: what the CREATE's select is written in ("trino" from the SQL editor, pipelines and MCP;
    "spark" from notebooks)."""
    from . import governance
    try:
        return await _execute(user, sql, catalog, _dialect(dialect))
    finally:
        governance.poke()                    # its lineage, into the governance catalog


async def _require_writer(user, catalog: str):
    """Lake view statements change the lakehouse (its definitions here, its tables in Trino): only
    for contributors and up in the lakehouse's own workspace. Checked before anything is stored,
    since Trino only sees the statement afterwards (and a stored definition is what a later
    refresh, by a member or the scheduled workspace identity, runs)."""
    from . import lakefiles, nbstore
    pid = lakefiles.project_of(catalog)
    if pid is None:
        raise ApiError(f"No lakehouse {catalog!r}.")
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden(f"Changing {catalog}'s lake views needs contributor access in its workspace.")


async def _execute(user, sql: str, catalog: str | None, dialect: str = "spark") -> tuple[list, list]:
    """Run one lake view statement; returns (columns, rows) like a query."""
    s = _strip_comments(sql)
    if REFRESH_ALL.match(s):
        if not catalog:
            raise ApiError("REFRESH MATERIALIZED LAKE VIEWS runs on a lakehouse: pick one.")
        await _require_writer(user, catalog)
        r = await refresh(user, catalog, trigger="sql")
        return _result(r)
    m = REFRESH.match(s)
    if m:
        k = resolve(m.group(1), catalog or "")
        if not k[0]:
            raise ApiError("Name the lakehouse: lakehouse.schema.view, or run it on a lakehouse.")
        await _require_writer(user, k[0])
        if not get(*k):
            raise ApiError(f"{'.'.join(k)} is not a materialized lake view.")
        r = await refresh(user, k[0], [k], trigger="sql", full=bool(m.group(2)))
        return _result(r)
    m = DROP.match(s)
    if m:
        k = resolve(m.group(2), catalog or "")
        if k[0]:
            await _require_writer(user, k[0])
        if not get(*k):
            if m.group(1):
                return ["result"], [["nothing to drop"]]
            raise ApiError(f"{'.'.join(k)} is not a materialized lake view.")
        await _sql(user, f"DROP TABLE IF EXISTS {_q(*k)}", k[0])
        db.x("delete from lake_views where catalog=? and schema_name=? and name=?", *k)
        return ["result"], [[f"dropped {'.'.join(k[1:])}"]]
    if not catalog:                        # a three-part name says the lakehouse itself
        m = CREATE.match(_strip_comments(s).rstrip().rstrip(";"))
        catalog = resolve(m.group("name"), "")[0] if m else ""
    if not catalog:
        raise ApiError("Create lake views on a lakehouse (pick one, or name it: lakehouse.schema.view).")
    if (m := CREATE.match(_strip_comments(s).rstrip().rstrip(";"))):   # (before its SQL is read)
        await _require_writer(user, resolve(m.group("name"), catalog)[0])
    v = await asyncio.to_thread(parse_create, s, catalog, dialect)
    k = (v["catalog"], v["schema"], v["name"])
    await _require_writer(user, k[0])
    old = get(*k)
    old_row = (db.q("select * from lake_views where catalog=? and schema_name=? and name=?", *k) or [None])[0]
    if old and v["if_not_exists"]:
        return ["result"], [[f"{v['schema']}.{v['name']} exists (IF NOT EXISTS): unchanged"]]
    if old and not v["replace"]:
        raise ApiError(f"Materialized lake view {v['schema']}.{v['name']} exists: use CREATE OR REPLACE, or DROP it first.")
    if not old:
        try:
            _, rows = await _sql(user, f"SELECT count(*) FROM {_q(*k)} WHERE false", k[0])
            exists = True
        except ApiError:
            exists = False
        if exists:
            raise ApiError(f"{v['schema']}.{v['name']} is already a table: pick another name or drop the table.")
    now = time.time()
    db.x("insert or replace into lake_views (catalog, schema_name, name, source, select_sql, constraints, deps, "
         "comment, created_by, created_at, refreshed_at, status, message, row_count, dropped, dialect) "
         "values (?,?,?,?,?,?,?,?,?,?,null,'new','',null,'{}',?)", *k, v["source"], v["select"],
         json.dumps(v["constraints"]), json.dumps(v["deps"]), v["comment"], user.username,
         old["created_at"] if old else now, v["dialect"])
    r = await refresh(user, k[0], [k], trigger="create")
    if r["status"] == "success" and v["comment"]:
        comment_as_description(k, v["comment"], (old_row["comment"] if old_row else "") or "", user.username)
    if r["status"] != "success":                 # a definition that didn't run isn't kept: the old one comes back
        db.x("delete from lake_views where catalog=? and schema_name=? and name=?", *k)
        if old_row:
            cols = list(old_row)
            db.x(f"insert into lake_views ({', '.join(cols)}) values ({', '.join('?' * len(cols))})",
                 *[old_row[c] for c in cols])
    return _result(r)


def _result(r: dict) -> tuple[list, list]:
    if r["status"] != "success":
        bad = next((d for d in r["views"] if d["status"] == "failed"), r["views"][-1] if r["views"] else {})
        raise ApiError(f"Lake view {bad.get('view')}: {bad.get('message') or 'failed'}")
    rows = []
    for d in r["views"]:
        dropped = sum(c["mismatches"] for c in d["constraints"].values() if c["action"] == "drop")
        rows.append([d["view"], d["status"], d["rows"], dropped, d.get("seconds"), d.get("mode") or ""])
    return ["view", "status", "rows", "dropped_rows", "seconds", "refresh"], rows


# ── refreshed when what they read changes ─────────────────────────
WATCH_EVERY, MIN_GAP = int(os.environ.get("LAKEVIEW_WATCH_SECONDS", "120")), 120


def watching(catalog: str) -> dict:
    r = db.q("select * from lake_view_watch where catalog=?", catalog)
    return r[0] if r else {"catalog": catalog, "on_change": 0, "by": None, "at": None, "seen": None, "last": None}


def set_on_change(catalog: str, on: bool, who: str):
    db.x("insert into lake_view_watch (catalog, on_change, by, at) values (?,?,?,?) on conflict(catalog) do update set on_change=excluded.on_change, "
         "by=excluded.by, at=excluded.at, seen=case when excluded.on_change then seen else null end", catalog, int(on), who, time.time())


async def _snapshots(tables: list[tuple]) -> dict[str, int | None]:
    """The current snapshot of each table (catalog, schema, name), as the platform; None when it can't be read."""
    import urllib.parse
    from . import services as svc
    ops = await svc._ops()
    out = {}
    for cat, sch, name in tables:
        wh = db.q("select warehouse_id from lakehouses where catalog=?", cat)
        if not wh:
            out[f"{cat}.{sch}.{name}"] = None
            continue
        try:
            t = await svc._rest(ops, "GET", f"/{wh[0]['warehouse_id']}/namespaces/{urllib.parse.quote(sch, safe='')}/tables/{urllib.parse.quote(name, safe='')}")
            out[f"{cat}.{sch}.{name}"] = ((t or {}).get("metadata") or {}).get("current-snapshot-id")
        except Exception:                            # noqa: BLE001
            out[f"{cat}.{sch}.{name}"] = None
    return out


def _downstream(views: list[dict], changed: set[str]) -> list[tuple]:
    """Views that read a changed table, and the views that read those."""
    key = lambda v: (v["catalog"], v["schema"], v["name"])  # noqa: E731
    hit, grew = set(), True
    while grew:
        grew = False
        for v in views:
            k = key(v)
            if k in hit:
                continue
            if any(".".join(d) in changed or tuple(d) in hit for d in v["deps"]):
                hit.add(k)
                grew = True
    return sorted(hit)


async def watch_once() -> int:
    """Each lakehouse refreshed on change: if a table its views read has a new snapshot since last look (and the last such
    refresh was MIN_GAP ago), the views that read it, and theirs, refresh as the workspace identity. Refreshes started."""
    from . import lakefiles, pipelines as pl
    n = 0
    for w in db.q("select * from lake_view_watch where on_change=1"):
        cat = w["catalog"]
        views = list_for(cat)
        own = {(v["catalog"], v["schema"], v["name"]) for v in views}
        sources = sorted({tuple(d) for v in views for d in v["deps"] if tuple(d) not in own})
        if not sources:
            continue
        now = await _snapshots(sources)
        seen = json.loads(w["seen"]) if w["seen"] else None
        changed = {k for k, s in now.items() if seen is not None and s is not None and seen.get(k) != s}
        if seen is None or not changed or time.time() - float(w["last"] or 0) < MIN_GAP:
            if seen is None:
                db.x("update lake_view_watch set seen=? where catalog=?", json.dumps(now), cat)
            continue
        pid = lakefiles.project_of(cat)
        names = _downstream(views, changed)
        db.x("update lake_view_watch set seen=?, last=? where catalog=?", json.dumps(now), time.time(), cat)   # (first: a failure doesn't loop)
        if not pid or not names or pl.identity(pid) is None:
            continue
        try:
            await refresh(await pl.identity_user(pid), cat, names, trigger="change")
            n += 1
        except Exception as e:                        # noqa: BLE001 — recorded as the next look's business; logged
            print(f"studio: lake views of {cat} on change: {e!r}"[:300], flush=True)
    return n


def comment_as_description(k: tuple, comment: str, old_comment: str = "", who: str = "") -> bool:
    """A lake view's COMMENT is its table's description in governance (catalog, governance to-do, data agents), unless
    someone described the table otherwise: a description that is empty or still the view's previous comment is
    replaced, one written by hand stays."""
    from . import datagov, lakefiles
    pid = lakefiles.project_of(k[0])
    if not pid or not comment.strip():
        return False
    ref = datagov.table_ref(*k)
    current = datagov.info(pid, ref)["description"] or ""
    if current and current not in (old_comment, comment):
        return False
    if current != comment:
        datagov.save_info(pid, ref, who or "lake view", description=comment)
    return True


def describe_from_comments() -> int:
    """Once at start: lake views made before their comments counted as descriptions get them now."""
    n = 0
    for v in db.q("select catalog, schema_name, name, comment, created_by from lake_views where coalesce(comment, '') != ''"):
        from . import datagov, lakefiles
        pid = lakefiles.project_of(v["catalog"])
        if pid and not datagov.info(pid, datagov.table_ref(v["catalog"], v["schema_name"], v["name"]))["description"]:
            n += comment_as_description((v["catalog"], v["schema_name"], v["name"]), v["comment"], "", v["created_by"] or "")
    return n


async def watch_loop():
    import asyncio
    try:
        describe_from_comments()
    except Exception as e:                            # noqa: BLE001
        print(f"studio: lake view comments as descriptions: {e!r}"[:300], flush=True)
    while True:
        await asyncio.sleep(WATCH_EVERY)
        try:
            await watch_once()
        except Exception as e:                        # noqa: BLE001
            print(f"studio: lake views on change: {e!r}"[:300], flush=True)


def forget_lakehouse(catalog: str):
    db.x("delete from lake_views where catalog=?", catalog)
    db.x("delete from lake_view_runs where catalog=?", catalog)
