"""Copy jobs (Fabric: Copy job): many tables of one database into a lakehouse, each in its own way.

A copy job names a connection (Postgres, MySQL/MariaDB, SQL Server), a lakehouse and a schema there, and
its tables. Each table is copied whole every time, or only what's new (rows whose watermark column is
above the target's highest), or new and changed rows merged on key columns (optionally deleting or marking
rows gone from the source). A table is read whole (SELECT *), or only some of its columns and rows (a
filter), or with a query of its own. It is kept as a pipeline (pipelines.py) whose settings hold the job
(settings["copy_job"]) and whose steps are made from it: one Copy step per table, none waiting for another,
so tables are copied side by side (the pipeline's "at the same time", 1 to 4) and one that fails doesn't
stop the others. Schedules, triggers, runs, Monitor, retries, lineage and the recycle bin are the
pipeline's. The copy job's page shows each table's last result.

A job can check its tables (job["checks"]: {table: its source's key columns}): each of them gets a quality step after its
copy, in warn mode, and its first checks are made once it's there (make_checks): rows arrive as usual, keys are filled and
unique, as warnings. From then on they're the table's own checks, changed on its Quality tab like any other.
"""
import asyncio
import json
import logging
import re
import time

from . import connections as cn, db
from .services import ApiError

log = logging.getLogger("studio.copyjobs")
KINDS = ("postgres", "mysql", "mssql")
MODES = {"overwrite": "Everything, each time", "append": "Only new rows", "upsert": "New and changed rows"}
DELETED = {"": "Keep them", "delete": "Delete them too", "mark": "Keep them, set deleted_at"}
MAX_TABLES = 100                                     # in one copy job
MAX_LISTED = 500                                     # of a source, to choose from
SRC = re.compile(r"^[A-Za-z_][\w$]{0,127}$")        # a source schema, table or column name
TGT = re.compile(r"^[a-z][a-z0-9_]{0,59}$")          # (its step is t_<target>: within 63)
# Columns a copy can go by: numbers and times, by each database's own type names (SQL Server's timestamp is a row version: binary)
WATERMARK_TYPES = {
    "postgres": {"smallint", "integer", "bigint", "numeric", "date", "timestamp without time zone", "timestamp with time zone"},
    "mysql": {"tinyint", "smallint", "mediumint", "int", "bigint", "decimal", "date", "datetime", "timestamp"},
    "mssql": {"tinyint", "smallint", "int", "bigint", "decimal", "numeric", "date", "datetime", "datetime2", "smalldatetime", "datetimeoffset"},
}


def is_copy_job(p: dict) -> bool:
    return bool((p.get("settings") or {}).get("copy_job"))


def target_name(source_table: str) -> str:
    t = re.sub(r"[^a-z0-9_]+", "_", source_table.lower()).strip("_") or "t"
    return ("t_" + t if not t[0].isalpha() else t)[:60]


def source_name(connection: str) -> str:
    """A connection's name as a source's in names: "Shop ERP" -> shop_erp."""
    return re.sub(r"[^a-z0-9]+", "_", connection.lower()).strip("_")[:50] or "source"


def named(pid: str, connection: str) -> dict:
    """What a new copy job from this connection is called and where it lands (docs/best-practices.md: pl_bronze_<source>,
    bronze_<source>), with a number when there's a pipeline of that name."""
    from . import pipelines as pl
    src = source_name(connection)
    taken = {p["name"].strip().lower() for p in pl.list_for(pid)}
    name = next(n for i in range(1, len(taken) + 2) if (n := f"pl_bronze_{src}" + (f"_{i}" if i > 1 else "")) not in taken)
    return {"name": name, "schema": f"bronze_{src}"}


def _q(kind: str, name: str) -> str:
    return {"mysql": f"`{name}`", "mssql": f"[{name}]"}.get(kind, f'"{name}"')


def clean(pid: str, raw: dict) -> dict:
    """The job as saved: checked, with only what it may hold."""
    connection = str(raw.get("connection") or "").strip()
    c = cn.get_usable(pid, connection)                # (this workspace's, or one shared with it)
    if c["kind"] not in KINDS:
        raise ApiError("A copy job reads a database: a Postgres, MySQL/MariaDB or SQL Server connection.")
    lakehouse, schema = str(raw.get("lakehouse") or "").strip(), str(raw.get("schema") or "").strip().lower()
    if not lakehouse:
        raise ApiError("Choose the lakehouse to copy into.")
    if not TGT.match(schema):
        raise ApiError("Schema in the lakehouse: lowercase letters, digits and _, starting with a letter.")
    tables, targets = [], set()
    for t in raw.get("tables") or []:
        src = str(t.get("source") or "").strip()
        parts = src.split(".")
        if len(parts) != 2 or not all(SRC.match(x) for x in parts):
            raise ApiError(f"Source table {src[:80]!r}: schema.table (letters, digits, _ and $).")
        target = str(t.get("target") or target_name(parts[1])).strip().lower()
        if not TGT.match(target):
            raise ApiError(f"{src}: the table in the lakehouse is lowercase letters, digits and _, starting with a letter (at most 60).")
        if target in targets:
            raise ApiError(f"Two tables would be copied into {schema}.{target}.")
        targets.add(target)
        mode = str(t.get("mode") or "overwrite")
        if mode not in MODES:
            raise ApiError(f"{src}: copy everything, only new rows, or new and changed rows.")
        watermark = str(t.get("watermark") or "").strip()
        keys = [k.strip() for k in str(t.get("keys") or "").split(",") if k.strip()]
        if watermark and not SRC.match(watermark):
            raise ApiError(f"{src}: the watermark column's name looks wrong.")
        if any(not SRC.match(k) for k in keys):
            raise ApiError(f"{src}: a key column's name looks wrong.")
        if mode == "append" and not watermark:
            raise ApiError(f"{src}: only new rows needs a column that grows (a time it was added, or an increasing id).")
        if mode == "upsert" and not keys:
            raise ApiError(f"{src}: new and changed rows needs the key columns that identify a row.")
        deleted = str(t.get("deleted") or "") if mode == "upsert" else ""
        if deleted not in DELETED:
            raise ApiError(f"{src}: rows gone from the source are left, deleted or marked.")
        one = {"source": src, "target": target, "mode": mode, "watermark": watermark if mode != "overwrite" else "",
               "keys": ",".join(keys) if mode == "upsert" else "", "deleted": deleted}
        one.update(_what(src, t, [watermark] if mode != "overwrite" and watermark else [], keys if mode == "upsert" else []))
        tables.append(one)
    if not tables:
        raise ApiError("Choose at least one table.")
    if len(tables) > MAX_TABLES:
        raise ApiError(f"At most {MAX_TABLES} tables in one copy job.")
    out = {"connection": connection, "lakehouse": lakehouse, "schema": schema, "tables": tables}
    if isinstance(raw.get("checks"), dict):           # (kept only when set, so jobs saved before it existed stay as they were)
        checks = {}
        for t in tables:
            if t["target"] in raw["checks"]:
                keys = [k.strip() for k in str(raw["checks"][t["target"]] or "").split(",") if k.strip()]
                if any(not SRC.match(k) for k in keys) or len(keys) > 10:
                    raise ApiError(f"{t['source']}: a key column's name looks wrong.")
                checks[t["target"]] = ",".join(keys)
        if checks:
            out["checks"] = checks
    return out


def _what(src: str, t: dict, watermark: list[str], keys: list[str]) -> dict:
    """What of a table is copied, beyond everything: chosen columns and a filter, or a query of its own. Kept only when
    set, so jobs saved before these existed stay as they were."""
    cols = [c.strip() for c in (",".join(t["columns"]) if isinstance(t.get("columns"), list) else str(t.get("columns") or "")).split(",") if c.strip()]
    where, sql = str(t.get("where") or "").strip(), str(t.get("sql") or "").strip().rstrip(";").strip()
    if sql and (cols or where):
        raise ApiError(f"{src}: either a query of its own, or columns and a filter (put them in the query).")
    out = {}
    if cols:
        if any(not SRC.match(c) for c in cols):
            raise ApiError(f"{src}: a column's name looks wrong (letters, digits, _ and $).")
        if len(set(c.lower() for c in cols)) != len(cols):
            raise ApiError(f"{src}: a column is named twice.")
        lower = {c.lower() for c in cols}
        if missing := [c for c in watermark + keys if c.lower() not in lower]:
            raise ApiError(f"{src}: the columns copied must include {', '.join(missing)} (the column that grows and the keys).")
        out["columns"] = ",".join(cols)
    if where:
        _one_select(src, f"SELECT 1 FROM x WHERE {where}", "the filter")
        if re.search(r"\b(order\s+by|group\s+by|union)\b", _plain(where), re.I):
            raise ApiError(f"{src}: the filter is a condition on the rows, e.g. region = 'EU' AND amount > 0.")
        out["where"] = where
    if sql:
        _one_select(src, sql, "its query")
        if len(sql) > 20_000:
            raise ApiError(f"{src}: its query is at most 20,000 characters.")
        out["sql"] = sql
    return out


def _plain(sql: str) -> str:
    """The text without comments and with strings and quoted names blanked, to judge its words."""
    from .udf import _QUOTED
    return _QUOTED.sub(lambda m: " " if m[0][0] in "-/" else "''" if m[0][0] == "'" else '"x"', sql)


def _one_select(src: str, sql: str, what: str):
    """One SELECT (the copy reads it as a subquery: no WITH, no ;), its brackets matching."""
    from .services import split_sql
    plain = _plain(sql)
    if len(split_sql(sql)) != 1 or ";" in plain:
        raise ApiError(f"{src}: {what} is one statement.")
    if not re.match(r"\s*select\b", plain, re.I):
        raise ApiError(f"{src}: {what} is a SELECT (no WITH: it is read as a subquery).")
    depth = 0
    for ch in plain:
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if depth < 0:
            break
    if depth:
        raise ApiError(f"{src}: the brackets in {what} don't match.")


def select_of(t: dict, kind: str) -> str:
    """The query a table is copied with."""
    if t.get("sql"):
        return t["sql"]
    s, tb = t["source"].split(".")
    cols = ", ".join(_q(kind, c) for c in t["columns"].split(",")) if t.get("columns") else "*"
    return f"SELECT {cols} FROM {_q(kind, s)}.{_q(kind, tb)}" + (f" WHERE {t['where']}" if t.get("where") else "")


def steps_of(job: dict, kind: str, retries: int = 1) -> list[dict]:
    """The pipeline's steps: one Copy step per table, each starting at once (after: none), and a quality step after each
    table that's checked (warn: it never fails the run)."""
    out = []
    for t in job["tables"]:
        step = {"kind": "copy", "name": ("t_" + t["target"])[:63], "connection": job["connection"], "lakehouse": job["lakehouse"],
                "sql": select_of(t, kind), "target": f"{job['schema']}.{t['target']}",
                "mode": t["mode"], "after": "[]", "retries": retries, "retry_wait": 60}
        for k in ("watermark", "keys", "deleted"):
            if t.get(k):
                step[k] = t[k]
        out.append(step)
    for t in job["tables"]:
        if t["target"] in (job.get("checks") or {}):
            out.append({"kind": "quality", "name": ("c_" + t["target"])[:63], "lakehouse": job["lakehouse"], "target": f"{job['schema']}.{t['target']}", "mode": "warn",
                        "after": json.dumps([{"step": ("t_" + t["target"])[:63], "on": "success"}]), "retries": 0, "retry_wait": 60})
    return out


# ── its tables' checks ────────────────────────────────────────────────────

async def there(user, lakehouse: str, schema: str) -> set[str]:
    """The tables and views a schema of the lakehouse has now (none: no such schema)."""
    from . import services as svc
    _, rows = await svc.run_sql(user, f"SELECT table_name FROM {svc._q(lakehouse)}.information_schema.tables WHERE table_schema = '{schema}'", catalog=lakehouse, limit=100_000)     # (schema: TGT)
    return {r[0] for r in rows}


def to_check(job: dict, old: dict | None, there: set[str], keys: dict[str, str]) -> dict[str, str]:
    """Which of a job's tables are checked when its box is ticked: {table: key columns}. A table that was in the lakehouse
    before the job is left as it is; ticking the box on a job that had none takes the tables it copies already.
    keys: {source table: its primary key}."""
    same = old and (old["lakehouse"], old["schema"]) == (job["lakehouse"], job["schema"])
    had = (old.get("checks") or {}) if same else {}
    own = {t["target"] for t in old["tables"]} if same and not had else set()
    return {t["target"]: t["keys"] or keys.get(t["source"]) or had.get(t["target"], "") for t in job["tables"]
            if t["target"] in had or t["target"] in own or t["target"] not in there}


def first_checks(t: dict, keys: list[str], columns: dict[str, str]) -> list[dict]:
    """A copied table's first checks, all warnings: rows arrive as usual (learned from its own runs), its keys are filled and
    unique. columns: the table's own, {lowercase: name}; a key that wasn't copied can't be checked."""
    keys = [columns[k.lower()] for k in keys] if keys and all(k.lower() in columns for k in keys) else []
    out = [{"kind": "volume", "params": {"what": "rows" if t["mode"] == "overwrite" else "added", "learned": True}}]
    out += [{"kind": "not_null", "columns": [k]} for k in keys]
    if keys:
        out.append({"kind": "unique", "columns": keys})
    return [{**c, "severity": "warn"} for c in out]


async def make_checks(user, pid: str, catalog: str, target: str) -> str:
    """The first checks of a table a copy job just copied, when the job checks its tables: once (whoever removes them doesn't get
    them back), and never beside checks the table has. What went wrong as a sentence, or "": a copy that worked doesn't fail on it."""
    from . import pipelines as pl, quality, services as svc
    schema, _, table = target.partition(".")
    for p in pl.list_for(pid):
        job = (p.get("settings") or {}).get("copy_job") or {}
        if job.get("lakehouse") != catalog or job.get("schema") != schema or table not in (job.get("checks") or {}):
            continue
        if db.q("select 1 from copy_checks where pipeline_id=? and target=?", p["id"], target):
            return ""
        try:
            if not quality.find(pid, catalog, schema, table):
                t = next(x for x in job["tables"] if x["target"] == table)
                columns = {c["name"].lower(): c["name"] for c in await svc.describe(user, catalog, schema, table)}
                await quality.save(user, pid, catalog, schema, table, first_checks(t, [k for k in job["checks"][table].split(",") if k], columns))
        except ApiError as e:
            log.warning("checks of %s.%s: %s", catalog, target, e)
            return f"The checks of {target} couldn't be made: {str(e)[:300]}"
        db.x("insert or ignore into copy_checks values (?,?,?)", p["id"], target, time.time())
        return ""
    return ""


FIELDS = ("kind", "name", "connection", "lakehouse", "sql", "target", "mode", "watermark", "keys", "deleted", "after")


def matches(pid: str, job, steps: list[dict]) -> bool:
    """Are these steps the job's (as steps_of makes them)? A pipeline keeps its copy job only then: steps saved any
    other way (the canvas, MCP update_pipeline, a deployment) make it a plain pipeline, never a job whose page lies."""
    if not isinstance(job, dict):
        return False
    try:
        clean_ = clean(pid, job)
        made = steps_of(clean_, cn.get_usable(pid, clean_["connection"])["kind"])
    except Exception:                                 # noqa: BLE001 — anything that isn't a valid job
        return False
    pick = lambda s: {k: s.get(k) or "" for k in FIELDS}          # noqa: E731
    return clean_ == job and [pick(x) for x in made] == [pick(x) for x in steps]


# ── the source's tables ───────────────────────────────────────────────────

def _tables_sync(c: dict) -> list[dict]:
    """[{schema, table, view, columns: [(name, type)], keys: [names]}], at most 500 tables."""
    addr = cn.check_host(c["host"], c["port"])
    kind = c["kind"]
    skip = {"postgres": ("pg_catalog", "information_schema"), "mssql": ("sys", "INFORMATION_SCHEMA"), "mysql": ()}[kind]
    # (upper case: SQL Server databases with a case-sensitive collation know INFORMATION_SCHEMA only so; the others don't mind)
    where = "TABLE_SCHEMA = DATABASE()" if kind == "mysql" else \
        "TABLE_SCHEMA NOT IN (" + ", ".join(f"'{s}'" for s in skip) + ")"
    tq = f"SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE {where} ORDER BY 1, 2"
    cq = f"SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE {where} ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
    kq = ("SELECT k.TABLE_SCHEMA, k.TABLE_NAME, k.COLUMN_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS t "
          "JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k ON k.CONSTRAINT_NAME = t.CONSTRAINT_NAME AND k.TABLE_SCHEMA = t.TABLE_SCHEMA "
          "AND k.TABLE_NAME = t.TABLE_NAME WHERE t.CONSTRAINT_TYPE = 'PRIMARY KEY' AND "
          + where.replace("TABLE_SCHEMA", "t.TABLE_SCHEMA") + " ORDER BY k.TABLE_SCHEMA, k.TABLE_NAME, k.ORDINAL_POSITION")
    if kind == "postgres":                            # (information_schema shows constraints only to a table's owner, not to a reader)
        kq = ("SELECT n.nspname, c.relname, a.attname FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid "
              "JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) "
              "WHERE i.indisprimary AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') "
              "ORDER BY 1, 2, array_position(i.indkey::int2[], a.attnum)")
    from . import sourceguard                         # (says who asks; a list of tables is no load to limit)
    tq, cq, kq = (sourceguard.tagged(q, sourceguard.label("", "list-tables", c.get("project_id"))) for q in (tq, cq, kq))
    if kind == "postgres":
        import psycopg
        with psycopg.connect(host=c["host"], hostaddr=addr, port=c["port"], dbname=c["database"], user=c["username"],
                             password=c["password"], connect_timeout=8, options="-c statement_timeout=30000", **cn.pg_tls(c)) as d:
            rows = [d.execute(q).fetchall() for q in (tq, cq, kq)]
    elif kind == "mysql":
        d = cn.mysql_connect(c, host=addr or c["host"], port=c["port"], database=c["database"], user=c["username"],
                             password=c["password"], connect_timeout=8, read_timeout=30)
        try:
            rows = []
            for q in (tq, cq, kq):
                cur = d.cursor()
                cur.execute(q)
                rows.append(cur.fetchall())
        finally:
            d.close()
    else:
        import pymssql
        try:
            d = pymssql.connect(server=addr or c["host"], port=str(c["port"]), database=c["database"], user=c["username"], password=c["password"],
                                login_timeout=8, timeout=30, encryption="require")
        except pymssql.Error as e:
            raise ApiError(cn.mssql_error(e)) from e
        try:
            rows = []
            for q in (tq, cq, kq):
                cur = d.cursor()
                cur.execute(q)
                rows.append(cur.fetchall())
        finally:
            d.close()
    tabs, cols, keys = rows
    out = {}
    for s, t, typ in tabs[:MAX_LISTED]:
        out[(s, t)] = {"schema": s, "table": t, "source": f"{s}.{t}", "view": "VIEW" in str(typ).upper(), "columns": [], "keys": []}
    for s, t, col, typ in cols:
        if (s, t) in out:
            out[(s, t)]["columns"].append((col, str(typ).lower()))
    for s, t, col in keys:
        if (s, t) in out:
            out[(s, t)]["keys"].append(col)
    types = WATERMARK_TYPES[kind]
    for x in out.values():
        x["usable"] = all(SRC.match(p) for p in (x["schema"], x["table"]))
        x["watermark_cols"] = [n for n, typ in x["columns"] if typ in types and SRC.match(n)]
        x["guess"] = guess(x)
    return {"tables": list(out.values()), "more": len(tabs) > MAX_LISTED, "total": len(tabs)}


def guess(t: dict) -> dict:
    """A first suggestion per table: new and changed rows on its primary key when it has a column that tells when a row
    changed; only new rows when it only has one that grows; otherwise everything."""
    names = t["watermark_cols"]                       # (only columns a copy can go by)
    changed = next((n for n in names if re.fullmatch(r"(updated|modified|changed|last_?modified|last_?updated)(_?(at|on|time|date|ts))?", n.lower())), "")
    grows = next((n for n in names if re.fullmatch(r"(created|inserted|added)(_?(at|on|time|date|ts))?", n.lower())), "")
    if t["keys"] and changed:
        return {"mode": "upsert", "watermark": changed, "keys": ",".join(t["keys"])}
    if grows or (len(t["keys"]) == 1 and t["keys"][0] in t["watermark_cols"]):
        return {"mode": "append", "watermark": grows or t["keys"][0], "keys": ""}
    return {"mode": "overwrite", "watermark": "", "keys": ""}


async def tables(pid: str, connection: str) -> dict:
    """{"tables": [...], "more": more than MAX_LISTED, "total": how many}."""
    c = cn.get_usable(pid, connection, with_secret=True)     # (the tables' names only come back: never the secret)
    if c["kind"] not in KINDS:
        raise ApiError("A copy job reads a database: a Postgres, MySQL/MariaDB or SQL Server connection.")
    try:
        return await asyncio.wait_for(asyncio.to_thread(_tables_sync, c), 40)
    except ApiError:
        raise
    except asyncio.TimeoutError:
        raise ApiError(f"{connection} didn't answer within 40 seconds.")
    except Exception as e:                            # noqa: BLE001 — the source's own words, shortened
        raise ApiError(f"Couldn't list the tables of {connection}: {str(e).strip()[:300]}")


# ── how each table did ────────────────────────────────────────────────────

ROWS = re.compile(r":\s*(\d+) rows? -> ")


def table_states(job: dict, steps: list[dict], states: list[dict] | None) -> list[dict]:
    """Per table of the job: its settings and, from the last run's step states (pipelines.step_states over the steps that
    run had: tables added or removed since don't shift the others), how it went. Matched by step name (t_<target>)."""
    by_name = {s.get("name"): i for i, s in enumerate(steps)}
    out = []
    for t in job["tables"]:
        i = by_name.get(("t_" + t["target"])[:63])
        st = states[i] if states is not None and i is not None and i < len(states) else None
        rows = None
        for ln in (st or {}).get("lines", []):
            if m := ROWS.search(ln.get("message", "")):
                rows = int(m.group(1))
        out.append({**t, "state": (st or {}).get("state"), "error": (st or {}).get("error"), "rows": rows, "step": i + 1 if i is not None else None})
    return out
