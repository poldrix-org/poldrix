"""Dataflows as items of a workspace (dataflow.py compiles them): kept here, previewed, saved as the pipeline that runs
them, and suggested by the AI from a sentence."""
import datetime as dt
import hashlib
import json
import re
import sqlite3
import time

import sqlglot

from . import dataflow as df, db, services as svc
from .services import ApiError

SCHEMA = """create table if not exists dataflows (id integer primary key autoincrement, project_id text, name text, spec text,
  pipeline_id integer, updated_by text, updated_at real, unique (project_id, name));"""
PREVIEW_ROWS = 100
SAMPLE_ROWS = 2000


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _row(r):
    return {**r, "spec": json.loads(r["spec"] or "{}")} if r else None


def get(pid: str, df_id: int) -> dict:
    r = db.q("select * from dataflows where project_id=? and id=?", pid, df_id)
    if not r:
        raise ApiError("No such dataflow.")
    return _row(r[0])


def list_for(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from dataflows where project_id=? order by name collate nocase", pid)]


def _staged(lh: str, df_id: int | None, table: str = "") -> bool:
    if not df_id:
        return False
    rows = db.q("select 1 from table_maintenance where catalog=? and schema_name=? and table_name=?", lh, df.STAGING_SCHEMA, table or f"df_{df_id}")
    return bool(rows)


def step_stage(spec: dict, st: dict, df_id: int | None) -> tuple[str, str]:
    """(lakehouse, table in the staging schema) a joined or appended file or connection is copied into by the run: named
    after what it reads, so moving the step keeps it."""
    key = hashlib.sha1(json.dumps([st.get("lakehouse") if df.step_source(st) == "file" else "", st.get("path"), st.get("connection"),
                                   st.get("sql")], sort_keys=True).encode()).hexdigest()[:10]
    lh = st.get("lakehouse") if df.step_source(st) == "file" else (spec.get("destination") or {}).get("lakehouse")
    return lh or "", f"df_{int(df_id or 0)}_{key}"


def _guess_types(columns: list, rows: list) -> list[tuple[str, str]]:
    """A connection's columns, typed from its first rows."""
    def kind(i):
        vals = [r[i] for r in rows if r[i] is not None]
        if vals and all(isinstance(v, bool) for v in vals):
            return "boolean"
        if vals and all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
            return "bigint"
        if vals and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
            return "double"
        return "varchar"
    return [(c, kind(i)) for i, c in enumerate(columns)]


async def source_columns(user, pid: str, spec: dict, df_id: int | None = None) -> tuple[list[tuple[str, str]], str, str, list | None]:
    """(columns, the source in SQL, the engine "trino" | "duckdb" | "sqlite", rows for sqlite) of the dataflow's source as
    the person may read it. A file or connection that a run has staged already is read from its staging table (Trino)."""
    from . import connections, filesql, lakefiles
    if df_id is not None:
        get(pid, df_id)                                      # (this workspace's dataflow, or not found)
    dst = (spec.get("destination") or {}).get("lakehouse")
    if dst and lakefiles.project_of(dst) != pid:
        raise ApiError(f"Lakehouse {dst} isn't part of this workspace: a dataflow writes into its own workspace.")
    src = spec["source"]
    if src["kind"] == "table":
        lh, (sch, t) = src["lakehouse"], src["table"].lower().split(".")
        if lakefiles.project_of(lh) is None:
            raise ApiError(f"No lakehouse {lh}.")
        cols = [(c["name"], c["type"]) for c in await svc.describe(user, lh, sch, t)]
        return cols, f"{df.q(lh)}.{df.q(sch)}.{df.q(t)}", "trino", None
    if src["kind"] == "sql":                               # (SQL on a lakehouse of this workspace, as written)
        if lakefiles.project_of(src["lakehouse"]) != pid:
            raise ApiError(f"Lakehouse {src['lakehouse']} isn't part of this workspace.")
        text = df.source_query(src["sql"])
        try:
            cols = await svc.query_columns(user, text, src["lakehouse"])
        except ApiError as e:
            raise ApiError(f"Source: {e}") from None
        return cols, f"({text})", "trino", None
    lh = src.get("lakehouse") or spec["destination"]["lakehouse"]
    if lakefiles.project_of(lh) != pid:
        raise ApiError(f"Lakehouse {lh} isn't part of this workspace.")
    if df_id and _staged(lh, df_id):
        cols = [(c["name"], c["type"]) for c in await svc.describe(user, lh, df.STAGING_SCHEMA, f"df_{df_id}")]
        return cols, f"{df.q(lh)}.{df.q(df.STAGING_SCHEMA)}.{df.q(f'df_{df_id}')}", "trino", None
    if src["kind"] == "file":
        if lakefiles.project_of(lh) != pid:
            raise ApiError(f"Lakehouse {lh} isn't part of this workspace.")
        _, rows = await filesql.run(user, pid, lh, f"DESCRIBE SELECT * FROM {df.lit(src['path'])}", 500)
        return [(r[0], str(r[1])) for r in rows], '"__file__"', "duckdb", None
    out = await connections.query(user, pid, src["connection"], src["sql"], max_rows=SAMPLE_ROWS, via="studio")
    return _guess_types(out["columns"], out["rows"]), '"__source__"', "sqlite", [out["columns"], out["rows"]]


async def other_columns_fn(user):
    cache = {}

    async def load(lh, table):
        s, t = table.split(".")
        cache[(lh, table)] = [(c["name"], c["type"]) for c in await svc.describe(user, lh, s, t)]
    return cache, load


async def _step_columns(user, pid: str, spec: dict, st: dict, df_id: int | None) -> tuple[list, str]:
    """(columns, its staging table in SQL) of a joined or appended file or connection: the staged table's once a run has
    made it, before that the file's (DuckDB) or the query's first rows."""
    from . import connections, filesql, lakefiles
    lh, table = step_stage(spec, st, df_id)
    if lakefiles.project_of(lh) != pid:
        raise ApiError(f"Lakehouse {lh} isn't part of this workspace.")
    ref = f"{df.q(lh)}.{df.q(df.STAGING_SCHEMA)}.{df.q(table)}"
    if _staged(lh, df_id, table):
        return [(c["name"], c["type"]) for c in await svc.describe(user, lh, df.STAGING_SCHEMA, table)], ref
    if df.step_source(st) == "file":
        _, rows = await filesql.run(user, pid, lh, f"DESCRIBE SELECT * FROM {df.lit(df.check_file(st.get('path'), 'Join'))}", 500)
        return [(r[0], str(r[1])) for r in rows], ref
    out = await connections.query(user, pid, st["connection"], st["sql"], max_rows=SAMPLE_ROWS, via="studio")
    return _guess_types(out["columns"], out["rows"]), ref


def _is_other(st) -> bool:
    """A join or append of a file or connection (not a lakehouse table)."""
    return isinstance(st, dict) and st.get("op") in ("join", "append") and (bool(st.get("path") or st.get("connection")) or st.get("source") in ("file", "connection"))


def _other_steps(spec, upto=None) -> list[dict]:
    """The joins and appends of a file or connection (up to step `upto`)."""
    return [st for st in (spec.get("steps") or [])[: upto if upto is not None else None] if _is_other(st)]


def _lakehouse_of(spec) -> str:
    src = spec.get("source") or {}
    return src.get("lakehouse") or (spec.get("destination") or {}).get("lakehouse") or ""


async def _compile(user, spec, src_cols, src_sql, upto=None, pid: str = "", df_id: int | None = None, memo: dict | None = None,
                   stats: dict | None = None):
    """compile() with the joined / appended tables' (files', connections') columns looked up first (as the person), a
    SQL step's columns asked of the engine, and semantic model measures as their expressions. memo: kept between calls
    (columns_after compiles once per step). stats: compile()'s, per step."""
    cache, load = await other_columns_fn(user)
    staged = memo if memo is not None else {}
    sql_seen = staged.setdefault("__sql__", {}) if memo is not None else {}
    spec = await with_measures(user, pid, spec)
    for st in (spec.get("steps") or [])[: upto if upto is not None else None]:
        if not isinstance(st, dict) or st.get("op") not in ("join", "append"):
            continue
        if _is_other(st):
            if not pid:
                continue
            key = step_stage(spec, st, df_id)
            if key not in staged:
                try:
                    staged[key] = await _step_columns(user, pid, spec, st, df_id)
                except (ApiError, KeyError) as e:
                    raise ApiError(f"{st.get('path') or st.get('connection')}: {e}") from None
        elif st.get("lakehouse") and st.get("table") and (st["lakehouse"], st["table"].lower()) not in cache:
            try:
                await load(st["lakehouse"], st["table"].lower())
            except ApiError as e:
                k = (spec.get("steps") or []).index(st) + 1
                raise ApiError(f"Step {k} ({st.get('op')}): {st['lakehouse']}.{st['table']}: {e}") from e
    for _ in range(df.MAX_STEPS + 1):
        try:
            return df.compile(spec, src_cols, src_sql, lambda lh, t: cache.get((lh, t.lower())) or [], upto,
                              (lambda st: staged[step_stage(spec, st, df_id)]) if pid else None, sql_seen.get, stats)
        except df.NeedColumns as e:
            if not src_sql.startswith(('"', "(")) or src_sql in ('"__file__"', '"__source__"'):
                raise ApiError("A SQL step shows its rows once the source is staged (after the dataflow's first run).") from None
            try:
                sql_seen[e.key] = await svc.query_columns(user, e.query, _lakehouse_of(spec) or None)
            except ApiError as err:
                raise ApiError(f"Step {e.step} (sql): {err}") from None
    raise ApiError("Too many SQL steps.")


async def with_measures(user, pid: str, spec: dict) -> dict:
    """The spec with each semantic model measure of a group step ({"fn": "measure", "model": id or name, "measure": name})
    given its SQL expression (a calculated measure's references written out). Measures over time (@ytd …) can't be a step."""
    from . import semantic
    steps = spec.get("steps") or []
    if not any(isinstance(st, dict) and st.get("op") == "group" and any(isinstance(m, dict) and m.get("fn") == "measure" for m in st.get("measures") or [])
               for st in steps):
        return spec
    models = {}
    out = []
    for st in steps:
        if isinstance(st, dict) and st.get("op") == "group":
            ms = []
            for m in st.get("measures") or []:
                if isinstance(m, dict) and m.get("fn") == "measure":
                    key = str(m.get("model") or "")
                    if key not in models:
                        found = [x for x in semantic.list_for(pid, shared=True) if str(x["id"]) == key or x["name"] == key]
                        if not found:
                            raise ApiError(f"No semantic model {key} here.")
                        models[key] = semantic.readable(pid, found[0]["id"])
                    m = {**m, "expression": measure_expression(models[key]["definition"], str(m.get("measure") or ""))}
                ms.append(m)
            st = {**st, "measures": ms}
        out.append(st)
    return {**spec, "steps": out}


def measure_expression(d: dict, name: str, depth: int = 0) -> str:
    """A measure's aggregate expression on its table's columns, references to other measures written out."""
    import re as _re
    ms = {m["name"]: m for m in (d.get("measures") or [])}
    m = ms.get(name)
    if m is None:
        raise ApiError(f"No measure {name} in this model.")
    if depth > 8:
        raise ApiError(f"Measure {name}: its references go round in circles.")
    e = str(m.get("expression") or "")
    if "@" in e:
        raise ApiError(f"Measure {name} works over time (@): ask it in the semantic model instead.")
    if m.get("use"):
        raise ApiError(f"Measure {name} uses an inactive relationship: ask it in the semantic model instead.")
    out = ""                                               # (piece by piece: one that names another many times, and so on, stops when it's too long)
    for i, piece in enumerate(_re.split(r"\[([a-z][a-z0-9_]*)\]", e)):
        out += f"({measure_expression(d, piece, depth + 1)})" if i % 2 else piece
        if len(out) > 100_000:
            raise ApiError(f"Measure {name} is too long with the measures it's made of written out.")
    return out


def _split_part(text, delim, n):
    """Trino's split_part for the SQLite preview: the n-th piece (from 1), or nothing."""
    if text is None or not delim:
        return None
    parts = str(text).split(delim)
    return parts[n - 1] if 1 <= n <= len(parts) else None


def _sqlite(query: str, columns: list, rows: list, limit: int) -> tuple[list, list]:
    con = sqlite3.connect(":memory:")
    con.create_function("split_part", 3, _split_part, deterministic=True)
    con.execute(f"create table __source__ ({', '.join(df.q(c) for c in columns)})")
    con.executemany(f"insert into __source__ values ({', '.join('?' * len(columns))})",
                    [[v.isoformat() if isinstance(v, (dt.date, dt.datetime)) else v for v in r] for r in rows])
    try:
        sql = sqlglot.transpile(f"SELECT * FROM ({query}) AS p LIMIT {limit}", read="trino", write="sqlite")[0]
        cur = con.execute(sql)
    except (sqlite3.Error, sqlglot.errors.SqlglotError) as e:
        raise ApiError(f"The preview couldn't run this step on the sample ({e}); a run does it in full.") from None
    return [d[0] for d in cur.description], cur.fetchall()


async def preview(user, pid: str, spec: dict, upto: int | None = None, df_id: int | None = None, leaving=None) -> dict:
    """The rows after step `upto` (all: None), the columns, and the query. leaving (async (sql)): before rows that leave the platform are read."""
    from . import filesql
    df.validate(spec)
    src_cols, src_sql, engine, sample = await source_columns(user, pid, spec, df_id)
    if engine != "trino" and any(st.get("op") in ("join", "append") for st in (spec.get("steps") or [])[: upto if upto is not None else None]):
        raise ApiError("Joins and appends with a file or connection source are previewed after the first run (it stages the source).")
    for st in _other_steps(spec, upto):
        lh, table = step_stage(spec, st, df_id)
        if not _staged(lh, df_id, table):
            raise ApiError(f"A join or append of {st.get('path') or st.get('connection')} is previewed after the dataflow's first run "
                           "(it stages it); the steps before it preview now.")
    query, cols = await _compile(user, spec, src_cols, src_sql, upto, pid, df_id)
    if engine == "trino":
        if leaving:
            await leaving(query)
        names, rows = await svc.run_sql(user, f"SELECT * FROM ({query}) AS p LIMIT {PREVIEW_ROWS}", limit=PREVIEW_ROWS)
    elif engine == "duckdb":
        lh = spec["source"]["lakehouse"]
        ddb = sqlglot.transpile(f"SELECT * FROM ({query}) AS p LIMIT {PREVIEW_ROWS}", read="trino", write="duckdb")[0]
        ddb = ddb.replace('"__file__"', df.lit(spec["source"]["path"]))     # (DuckDB reads a file named as a table: 'Files/…')
        names, rows = await filesql.run(user, pid, lh, ddb, PREVIEW_ROWS)
    else:
        names, rows = _sqlite(query, sample[0], sample[1], PREVIEW_ROWS)
    return {"columns": names, "types": dict(cols), "rows": [list(r) for r in rows], "sql": query, "engine": engine}


async def columns_after(user, pid, spec, df_id=None) -> list[list[tuple[str, str]]]:
    """The columns each step gets (one list per step, and one more: the result)."""
    src_cols, src_sql, _, _ = await source_columns(user, pid, spec, df_id)
    out, memo = [], {}
    for i in range(len(spec.get("steps") or []) + 1):
        try:
            out.append((await _compile(user, spec, src_cols, src_sql, i, pid, df_id, memo))[1])
        except ApiError:
            out.append(out[-1] if out else src_cols)
    return out


def _pipeline_steps(spec: dict, df_id: int, query: str) -> list[dict]:
    src, dst = spec["source"], spec["destination"]
    steps = []
    if src["kind"] == "file":
        steps.append({"kind": "copy", "name": "stage", "lakehouse": src["lakehouse"], "source_url": src["path"],
                      "target": df.staging(df_id), "mode": "overwrite"})
    elif src["kind"] == "connection":
        steps.append({"kind": "copy", "name": "stage", "connection": src["connection"], "lakehouse": dst["lakehouse"],
                      "sql": src["sql"], "target": df.staging(df_id), "mode": "overwrite"})
    for st in _other_steps(spec):
        lh, table = step_stage(spec, st, df_id)
        target = f"{df.STAGING_SCHEMA}.{table}"
        if any(s.get("target") == target for s in steps):
            continue
        if df.step_source(st) == "file":
            steps.append({"kind": "copy", "name": f"stage {table}", "lakehouse": lh, "source_url": st["path"], "target": target, "mode": "overwrite"})
        else:
            steps.append({"kind": "copy", "name": f"stage {table}", "connection": st["connection"], "lakehouse": lh, "sql": st["sql"],
                          "target": target, "mode": "overwrite"})
    steps.append({"kind": "sql", "name": "dataflow", "lakehouse": dst["lakehouse"], "sql": df.write_sql(spec, query)})
    return steps


async def save(user, pid: str, name: str, spec: dict, schedule: str = "", df_id: int | None = None) -> int:
    """Check it all (columns too) and keep it, with the pipeline that runs it (made or brought up to date)."""
    from . import pipelines as pl
    name = (name or "").strip()
    if not name or len(name) > 120:
        raise ApiError("Give the dataflow a name (up to 120 characters).")
    df.validate(spec)
    if pl.identity(pid) is None:
        raise ApiError("Dataflows run as the workspace identity: turn pipelines on first (Settings).")
    now = time.time()
    if df_id is None:
        if db.q("select 1 from dataflows where project_id=? and name=?", pid, name):
            raise ApiError(f"There's a dataflow called {name} already.")
        with db.conn() as c:
            df_id = c.execute("insert into dataflows (project_id, name, spec, updated_by, updated_at) values (?,?,?,?,?)",
                              (pid, name, df.to_json(spec), user.username, now)).lastrowid
        new = True
    else:
        get(pid, df_id)
        new = False
    try:
        src = spec["source"]
        if src["kind"] in ("table", "sql"):
            src_cols, src_sql, _, _ = await source_columns(user, pid, spec)
        else:                                                # (it runs on the staging table the run makes first)
            src_cols, _, _, _ = await source_columns(user, pid, spec)
            lh = src.get("lakehouse") if src["kind"] == "file" else spec["destination"]["lakehouse"]
            src_sql = f"{df.q(lh)}.{df.q(df.STAGING_SCHEMA)}.{df.q(f'df_{df_id}')}"
        query, _ = await _compile(user, spec, src_cols, src_sql, None, pid, df_id)
        steps = _pipeline_steps(spec, df_id, query)
        r = db.q("select pipeline_id from dataflows where id=?", df_id)[0]
        pname = f"Dataflow: {name}"
        if r["pipeline_id"]:
            p = pl.get(pid, r["pipeline_id"])
            pl.update(pid, r["pipeline_id"], pname, steps, schedule, {**p["settings"], "dataflow": df_id}, user=user)
            pipeline_id = r["pipeline_id"]
        else:
            pipeline_id = pl.create(pid, pname, steps, schedule, user, {"dataflow": df_id})
    except Exception:
        if new:
            db.x("delete from dataflows where id=?", df_id)
        raise
    db.x("update dataflows set name=?, spec=?, pipeline_id=?, updated_by=?, updated_at=? where id=?",
         name, df.to_json(spec), pipeline_id, user.username, now, df_id)
    return df_id


async def delete(pid: str, df_id: int, user):
    from . import recycle
    d = get(pid, df_id)
    if d["pipeline_id"]:
        try:
            await recycle.pipeline(pid, d["pipeline_id"], user)
        except ApiError:
            pass
    db.x("delete from dataflows where id=?", df_id)


SYSTEM = """You turn a request about shaping a table into the steps of a dataflow. Answer with one JSON object only:
{"steps": [ ... ]}. The steps, each one of:
{"op": "filter", "conditions": [{"column": C, "compare": "="|"!="|">"|">="|"<"|"<="|"contains"|"starts with"|"ends with"|"is empty"|"is not empty"|"in", "value": V}], "match": "all"|"any"}
{"op": "select", "columns": [C, ...]}   {"op": "remove", "columns": [C, ...]}   {"op": "rename", "columns": {"old": "new_name"}}
{"op": "type", "column": C, "to": "text"|"integer"|"decimal"|"double"|"date"|"timestamp"|"boolean"}
{"op": "add", "name": "new_name", "expression": "a Trino SQL expression on the columns (no queries)"}
{"op": "fill", "column": C, "value": V}   {"op": "replace", "column": C, "find": V, "with": V}
{"op": "sort", "columns": [{"column": C, "desc": true|false}]}   {"op": "top", "n": N}   {"op": "distinct", "columns": [C, ...]}
{"op": "group", "by": [C, ...], "measures": [{"fn": "count"|"count distinct"|"sum"|"avg"|"min"|"max", "column": C, "as": "name"}]}
{"op": "pivot", "column": C (its values become columns), "values": [V, ...], "fn": "sum"|"count"|..., "value": C (what's summed)}
{"op": "unpivot", "columns": [C, ...] (they become rows), "name": "attribute", "value_name": "value"}  (or "keep": [C, ...]: all the others become rows)
{"op": "split", "column": C, "delimiter": ",", "into": "columns"|"rows", "n": 2, "names": ["a", "b"], "trim": true}
Use only the columns given (and the ones earlier steps make). New names: lowercase letters, digits, _. Values as strings."""


async def suggest(user, pid: str, spec: dict, ask: str, df_id: int | None = None) -> list[dict]:
    """Steps for what's asked, after the steps there are; checked by compiling them (what doesn't compile is said)."""
    from . import aiconfig, aifunctions as af
    conn = aiconfig.model_for("dataflow", with_key=True)
    if conn is None or not aiconfig.allowed(user):
        raise ApiError("AI isn't available to you (a platform admin sets that up in Configuration › AI).")
    src_cols, src_sql, _, _ = await source_columns(user, pid, spec, df_id)
    _, cols = await _compile(user, spec, src_cols, src_sql, None, pid, df_id)
    text = (f"Columns now: {', '.join(f'{c} ({t or 'unknown'})' for c, t in cols)}\n"
            f"Request: {str(ask or '').strip()[:1000]}")
    af._count(user.sub, 1)
    last = ""
    for _ in range(3):
        async with af._one:
            out, err = await af._one_text(aiconfig.quick(conn), SYSTEM, text)
        if err:
            raise ApiError(f"The AI model didn't answer: {err[:200]}")
        try:
            m = re.search(r"\{.*\}", out or "", re.S)
            steps = json.loads(m.group(0))["steps"]
            if not isinstance(steps, list) or not steps:
                raise ValueError("no steps")
            await _compile(user, {**spec, "steps": list(spec.get("steps") or []) + steps}, src_cols, src_sql, None, pid, df_id)
            return steps
        except (ValueError, TypeError, KeyError, AttributeError, ApiError) as e:
            last = str(e)
            text += f"\nYour answer didn't work ({last[:300]}). Answer again, one JSON object as asked."
    raise ApiError(f"No usable steps came of it ({last[:200]}).")
