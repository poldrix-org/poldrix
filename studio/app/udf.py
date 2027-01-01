"""User data functions: a Python file of functions (Fabric's `@udf.function()`), called from Studio,
pipelines, notebooks and MCP by the workspace's members.

The code runs in the functions container (images/functions/runner.py), which has no network, no token and
nothing to reach: it asks for queries over the socket this module holds, and they run here as the person who
called it, on the lakehouses of the function's own workspace only. So a function can do what its caller
may do to this workspace's tables, and neither its author nor its code ever gets the caller's sign-in."""
import ast
import asyncio
import datetime as dt
import decimal
import json
import re
import time
import uuid

from . import db, services as svc
from .services import ApiError

SCHEMA = """
create table if not exists udfs (id integer primary key autoincrement, project_id text, name text, source text, functions text default '[]',
  updated_by text, updated_at real);
create unique index if not exists ux_udfs on udfs(project_id, name);
create table if not exists udf_runs (id integer primary key autoincrement, project_id text, udf_id integer, function text, who text, sub text, via text,
  ok integer, ms integer, error text, at real);
create index if not exists ix_udf_runs on udf_runs(udf_id, at);
"""
SOCKET = "/run/poldrix-fn/runner.sock"
NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
TARGET = re.compile(r"^([a-z][a-z0-9_]{0,62})\.([A-Za-z][A-Za-z0-9_]{0,99})$")
MAX_SOURCE, MAX_ARGS, MAX_ROWS, MAX_ANSWER, MAX_QUERIES, TIMEOUT = 200_000, 1_000_000, 10_000, 8_000_000, 100, 120
KEEP_DAYS, KEEP_RUNS = 30, 500
EXAMPLE = '''import fabric.functions as fn

udf = fn.UserDataFunctions()


@udf.function()
def discount(amount: float, percent: float = 10) -> float:
    """The amount after a discount."""
    if not 0 <= percent <= 100:
        raise fn.UserThrownError("percent is 0 to 100")
    return round(amount * (1 - percent / 100), 2)
'''
# at the same time: on the platform, and one person (so that nobody keeps the others waiting)
_all, _mine = asyncio.Semaphore(3), {}


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── items ─────────────────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    return {**r, "functions": json.loads(r["functions"] or "[]")}


def list_for(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from udfs where project_id=? order by name", pid)]


def get(pid: str, uid: int) -> dict:
    r = db.q("select * from udfs where project_id=? and id=?", pid, uid)
    if not r:
        raise ApiError("Function not found.")
    return _row(r[0])


def find(pid: str, name: str) -> dict:
    r = db.q("select * from udfs where project_id=? and name=?", pid, str(name).strip().lower())
    if not r:
        raise ApiError(f"There are no functions called {str(name)[:80]} in this workspace.")
    return _row(r[0])


def read(source: str) -> list[dict]:
    """The functions of a file, without running it: [{name, params: [{name, type, required, default}], returns, doc}]."""
    if len(source.encode("utf-8", "replace")) > MAX_SOURCE:
        raise ApiError("The file is too large (200 KB at most).")
    try:
        tree = ast.parse(source, "function.py")
    except SyntaxError as e:
        raise ApiError(f"Line {e.lineno or 1}: {e.msg}.") from None
    except (ValueError, RecursionError, MemoryError):
        raise ApiError("The file can't be read as Python.") from None
    out = []
    for f in tree.body:
        if not isinstance(f, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        calls = [d for d in f.decorator_list if isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute)]
        if not any(d.func.attr == "function" for d in calls):
            continue
        if f.name.startswith("_") or len(f.name) > 100 or not f.name.isascii():
            raise ApiError(f"Line {f.lineno}: a function's name starts with a letter (letters, digits and _, 100 at most).")
        if f.name in {x["name"] for x in out}:
            raise ApiError(f"Line {f.lineno}: there are two functions called {f.name}.")
        if f.args.vararg or f.args.kwarg or f.args.posonlyargs:
            raise ApiError(f"Line {f.lineno}: {f.name} needs named parameters (no *args, ** or /).")
        given = set()
        for d in calls:
            if d.func.attr in ("connection", "context"):
                k = {x.arg: x.value for x in d.keywords}
                if d.func.attr == "context" and d.args:
                    k.setdefault("argName", d.args[0])
                v = k.get("argName")
                if isinstance(v, ast.Constant):
                    given.add(v.value)
        pos = f.args.args
        dflt = [None] * (len(pos) - len(f.args.defaults)) + list(f.args.defaults)
        params = []
        for a, d in list(zip(pos, dflt)) + list(zip(f.args.kwonlyargs, f.args.kw_defaults)):
            if a.arg in given:
                continue
            try:
                default = None if d is None else json.loads(json.dumps(ast.literal_eval(d)))
            except (ValueError, TypeError):
                default = None
            params.append({"name": a.arg, "type": ast.unparse(a.annotation)[:60] if a.annotation else "", "required": d is None, "default": default})
        out.append({"name": f.name, "params": params, "returns": ast.unparse(f.returns)[:60] if f.returns else "", "doc": (ast.get_docstring(f) or "")[:1000]})
    if not out:
        raise ApiError("There's no function in it: put @udf.function() above one (udf = fn.UserDataFunctions()).")
    return out


def problems(source: str) -> list[str]:
    """Imports of what the functions service doesn't have (its image, the approved packages: apppackages.py), as
    warnings: [] when nothing, or when it isn't known yet. A call would fail on them."""
    from . import apppackages
    have = apppackages.modules("functions")
    if have is None:
        return []
    try:
        tree = ast.parse(source or "", "function.py")
    except (SyntaxError, ValueError, RecursionError, MemoryError):
        return []
    out = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            tops = [a.name.split(".")[0] for a in n.names]
        elif isinstance(n, ast.ImportFrom) and not n.level:
            tops = [(n.module or "").split(".")[0]]
        else:
            continue
        for top in tops:
            if top and top not in have:
                out.append(f"line {n.lineno}: imports {top}, which isn't installed for functions (a platform admin approves packages in "
                           "Configuration > AI & Runtime > Apps & packages)")
    return out[:20]


def save(pid: str, uid: int | None, name: str, source: str, user) -> int:
    name, source = (name or "").strip().lower(), (source or "").replace("\r\n", "\n")
    if not NAME.match(name):
        raise ApiError("Name: lowercase letters, digits and _, starting with a letter (it's how pipelines and notebooks call it).")
    fns = read(source)
    if [1 for x in list_for(pid) if x["name"] == name and x["id"] != uid]:
        raise ApiError(f"There are functions called {name} already.")
    if uid:
        old = get(pid, uid)
        left = {x["name"] for x in fns} if old["name"] == name else set()
        used = [f"{p} ({t})" for t, p in used_by(pid, old["name"]) if t.split(".")[1] not in left]
        if used:
            raise ApiError(f"Pipeline(s) {', '.join(used)} call what this would rename or remove: change them first.")
    vals = (name, source, json.dumps(fns), user.username, time.time())
    if uid:
        from . import audit
        audit.renamed(old["name"], name)
        db.x("update udfs set name=?, source=?, functions=?, updated_by=?, updated_at=? where project_id=? and id=?", *vals, pid, uid)
        return uid
    return db.x("insert into udfs (name, source, functions, updated_by, updated_at, project_id) values (?,?,?,?,?,?)", *vals, pid)


def used_by(pid: str, name: str) -> list[tuple[str, str]]:
    """[(item.function, pipeline)] of the pipelines that call it."""
    from . import pipelines as pl
    return [(s["target"], p["name"]) for p in pl.list_for(pid) for s in pl.all_steps(p["steps"])
            if s.get("kind") == "function" and str(s.get("target", "")).startswith(name + ".")]


def runs(uid: int, limit: int = 30) -> list[dict]:
    return db.q("select * from udf_runs where udf_id=? order by id desc limit ?", uid, limit)


def forget_workspace(pid: str):
    db.x("delete from udf_runs where project_id=?", pid)
    db.x("delete from udfs where project_id=?", pid)


# ── queries: as the caller, on this workspace's lakehouses ────────────────
_QUOTED = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?(?:\*/|\Z)", re.S)


def lakehouses(pid: str) -> list[str]:
    from . import config, lakefiles
    out = [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=? order by catalog", pid)]
    return out + ([c for c in config.STATIC_CATALOGS if c not in out] if pid == lakefiles.DEFAULT_PROJECT else [])


_ID = r'(?:"(?:[^"]|"")*"|[A-Za-z_][A-Za-z0-9_$]*)'
_WRITES = re.compile(rf"\s*(?:insert\s+into|delete\s+from|update|merge\s+into)\s+({_ID}(?:\s*\.\s*{_ID})*)", re.I)


def _names(text: str) -> list[str]:
    return [x[1:-1].replace('""', '"').lower() if x[0] == '"' else x.lower() for x in re.findall(_ID, text)]


def named(sql: str, mine: list[str]) -> set[str]:
    """Other lakehouses the text itself names. The plan isn't enough: Trino deletes a whole table (and leaves out what a
    false condition reads) without a scan in it."""
    code = _QUOTED.sub(lambda m: " " if m[0][0] in "-/" else "''" if m[0][0] == "'" else m[0], sql)
    out = set()
    if not re.match(r"[\s(]*(select|with)\b", code, re.I):
        m = _WRITES.match(code)
        if not m:
            raise ApiError("The query's table can't be read: write it as lakehouse.schema.table.")
        n = _names(m[1])
        if len(n) == 3 and n[0] not in mine:
            out.add(n[0])
    every = {r["catalog"] for r in db.q("select catalog from lakehouses")} | {"system", "jmx"}
    for m in re.finditer(rf"{_ID}(?:\s*\.\s*{_ID})*", code):     # (every name, short ones too: so a quote that opens is never taken for one that closes)
        n = _names(m[0])
        if len(n) > 2 and n[0] in every and n[0] not in mine:
            out.add(n[0])
    return out


def touched_tables(plan: str) -> set[tuple[str, str, str]]:
    """The tables a statement reads, as (lakehouse, schema, table), from EXPLAIN (TYPE IO, FORMAT JSON): behind a
    shortcut (a view), the tables it reads."""
    d = json.loads(plan)
    return {(x["table"]["catalog"], x["table"]["schemaTable"]["schema"], x["table"]["schemaTable"]["table"])
            for x in d.get("inputTableColumnInfos") or []}


def touched(plan: str) -> set[str]:
    """The lakehouses a statement reads or writes, from EXPLAIN (TYPE IO, FORMAT JSON)."""
    d = json.loads(plan)
    out = {x["table"]["catalog"] for x in d.get("inputTableColumnInfos") or []}
    if d.get("outputTable"):
        out.add(d["outputTable"]["catalog"])
    return out


def definer_tables(pid: str) -> set[tuple[str, str, str]]:
    """Producer tables behind this workspace's active SECURITY DEFINER data product subscriptions (including chained
    upstream products and views in the producer's lakehouse).

    A definer subscription shares producer views (view_shares) rather than raw tables (table_shares), so Trino's
    EXPLAIN (TYPE IO) sees the producer's underlying tables when a function or app queries its own workspace's
    subscribed view. Direct naming of the producer lakehouse in the SQL text is still refused by named(sql, mine),
    and writes never consult this."""
    import sqlite3
    from . import productviews
    out: set[tuple[str, str, str]] = set()
    try:
        queue = [
            (r["product_id"], r["major"], r["minor"])
            for r in db.q(
                "select product_id, major, minor from product_subs "
                "where to_pid=? and status='active' and runs_as='definer'",
                pid,
            )
        ]
    except sqlite3.OperationalError:
        queue = []
    seen: set[tuple[int, int, int]] = set()
    while queue:
        prod_id, major, minor = queue.pop(0)
        key = (prod_id, major, minor)
        if key in seen:
            continue
        seen.add(key)
        try:
            rows = db.q(
                "select p.catalog, v.tables, v.upstream from products p "
                "join product_versions v on v.product_id = p.id "
                "where p.id=? and v.major=? and v.minor=?",
                prod_id,
                major,
                minor,
            )
        except sqlite3.OperationalError:
            rows = []
        for r in rows:
            cat = str(r["catalog"] or "").lower()
            for t in json.loads(r["tables"] or "[]"):
                if cat and t.get("schema") and t.get("table"):
                    out.add((cat, str(t["schema"]).lower(), str(t["table"]).lower()))
            for up in json.loads(r["upstream"] or "[]"):
                ver = str(up.get("version") or "").split(".")
                if up.get("product_id") and len(ver) >= 2 and ver[0].isdigit() and ver[1].isdigit():
                    queue.append((int(up["product_id"]), int(ver[0]), int(ver[1])))
    try:
        vrows = db.q(
            "select distinct vs.catalog, vs.schema_name, vs.view_name from view_shares vs "
            "join product_subs s on s.id = vs.sub_id "
            "where vs.to_pid=? and s.status='active' and s.runs_as='definer'",
            pid,
        )
    except sqlite3.OperationalError:
        vrows = []
    for r in vrows:
        cat = str(r["catalog"] or "").lower()
        if not cat or not productviews.get(cat, r["schema_name"], r["view_name"]):
            continue
        for s, t in productviews.chain(cat, r["schema_name"], r["view_name"]).get("tables") or []:
            out.add((cat, str(s).lower(), str(t).lower()))
    return out


async def check(user, pid: str, sql: str, lakehouse: str) -> str | None:
    """May the function send this? Returns the lakehouse it runs on. It writes its own workspace's lakehouses only, and
    reads them, or tables another workspace shared with this one through a view or shortcut in them (as apps, SQL and
    agents may): a data product's views it subscribes to read the producer's tables, shared with it for the subscription."""
    mine = lakehouses(pid)
    if lakehouse and lakehouse not in mine:
        raise ApiError(f"{lakehouse[:80]} isn't a lakehouse of this workspace.")
    plain = _QUOTED.sub(lambda m: " " if m[0][0] in "-/" else "''" if m[0][0] == "'" else '"x"', sql)
    first = re.match(r"[\s(]*([a-zA-Z]+)", plain)
    if not first or first[1].lower() not in ("select", "with", "insert", "update", "delete", "merge"):
        raise ApiError("A function's query is one SELECT, INSERT, UPDATE, DELETE or MERGE.")
    if re.search(r"\btable\s*\(", plain, re.I):
        raise ApiError("Table functions can't be used in a function's query.")
    if not mine:
        raise ApiError("This workspace has no lakehouse.")
    lh = lakehouse or mine[0]
    from . import sharing
    _, rows = await svc.run_sql(user, "EXPLAIN (TYPE IO, FORMAT JSON) " + sql, catalog=lh)
    plan = json.loads(rows[0][0])
    shared = {tuple(x.split(".")) for x in sharing.refs_shared_with(pid)} | definer_tables(pid)
    reads = {t[0] for t in touched_tables(rows[0][0]) if t not in shared}
    writes = {plan["outputTable"]["catalog"]} if plan.get("outputTable") else set()
    other = sorted((reads | writes | named(sql, mine)) - set(mine))
    if other:
        raise ApiError(f"A function reads and writes its own workspace's lakehouses only, not {', '.join(other)[:200]}.")
    return lh


def _cell(v):
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if v == v and abs(v) != float("inf") else None
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, (dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, (list, tuple, set)):
        return [_cell(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _cell(x) for k, x in v.items()}
    return v.hex() if isinstance(v, (bytes, bytearray)) else str(v)


def _kind(col: list) -> str:
    v = next((x for x in col if x is not None), None)
    return "timestamp" if isinstance(v, dt.datetime) else "date" if isinstance(v, dt.date) else "decimal" if isinstance(v, decimal.Decimal) else ""


def placeholders(sql: str) -> str:
    """A function's ?s (outside quotes and comments) as the database drivers' %s; a % of its own doubled."""
    out = []
    for m in re.finditer(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?(?:\*/|\Z)|\?|[^'\"?/-]+|.", sql, re.S):
        t = m[0].replace("%", "%%")
        out.append("%s" if t == "?" else t)
    return "".join(out)


async def on_connection(user, pid: str, m: dict, function: str = "") -> dict:
    """A function's statement on a database connection of its workspace (@udf.connection(argName, alias=<connection>)): only
    one a workspace admin let functions use (connections.for_functions); run with the connection's login, for whoever called
    the function; its values as parameters, never pasted into the SQL. Audited, whatever the outcome."""
    from . import audit, connections as cn
    name = str(m.get("connection") or "")
    if user is None:
        return {"error": "No queries here."}
    if name not in cn.for_functions(pid):
        return {"error": f"{name[:80]} isn't a connection this workspace's functions may use: a workspace admin switches that on (Connections)."}
    sql, params = str(m.get("sql") or ""), m.get("params")
    if params is not None and (not isinstance(params, list) or not all(v is None or isinstance(v, (str, int, float, bool)) for v in params)):
        return {"error": "A statement's values are a list of plain values (text, numbers, true/false, None)."}
    outcome, out = "error", None
    try:
        from . import sourceguard
        c = await sourceguard.marked(cn.get(pid, name, with_secret=True), user, pid, f"function:{function}")
        out = await asyncio.wait_for(asyncio.to_thread(cn.query_sync, c, placeholders(sql) if params else sql, params or None, MAX_ROWS + 1),
                                     cn.QUERY_SECONDS + 20)
        outcome = "ok"
    except ApiError as e:
        return {"error": str(e)[:2000]}
    except asyncio.TimeoutError:
        outcome = "timeout"
        return {"error": f"{name} didn't answer within {cn.QUERY_SECONDS} seconds."}
    finally:
        audit.record(user.username, user.sub, "function", "A function used a connection", pid, name,
                     detail={"function": function[:100], "sql": sql[:300], "outcome": outcome, "rows": out["rowcount"] if out else 0})
    if len(out["rows"]) > MAX_ROWS or out.get("truncated"):
        cap = min(MAX_ROWS, sourceguard.of(c).get("rows") or MAX_ROWS)
        return {"error": f"More than {cap:,} rows{', the most this connection gives' if cap < MAX_ROWS else ''}: aggregate in SQL, or add LIMIT."}
    return {"columns": list(out["columns"]), "types": [""] * len(out["columns"]), "rows": out["rows"], "rowcount": out["rowcount"]}


async def answer(user, pid: str, m: dict, function: str = "") -> dict:
    if m.get("connection"):
        return await on_connection(user, pid, m, function)
    sql = str(m.get("sql") or "")
    if user is None:                                     # (a trial: nobody's data)
        return {"error": "No queries here."}
    try:
        if len(sql) > 1_000_000:
            raise ApiError("The query is too long.")
        lh = await check(user, pid, sql, str(m.get("lakehouse") or ""))
        cols, rows = await svc.run_sql(user, sql, catalog=lh, limit=MAX_ROWS + 1)
    except ApiError as e:
        return {"error": str(e)[:2000]}
    except (ValueError, KeyError, IndexError, TypeError):
        return {"error": "The query couldn't be checked."}
    if len(rows) > MAX_ROWS:
        return {"error": f"More than {MAX_ROWS:,} rows: aggregate in SQL, or add LIMIT."}
    out = {"columns": list(cols), "types": [_kind([r[i] for r in rows]) for i in range(len(cols))], "rows": [[_cell(v) for v in r] for r in rows]}
    if len(json.dumps(out)) > MAX_ANSWER:
        return {"error": "The result is too large (8 MB at most): fewer rows or columns."}
    return out


# ── calls ─────────────────────────────────────────────────────────────────
async def run(user, pid: str, item: dict, function: str, args, via: str = "studio", source: str | None = None) -> dict:
    """One call, as the person: {"result", "log", "ms"} or {"error", "log", "ms"}. `source`: instead of what's saved (a
    writer trying a change); the caller has checked that this person may see the workspace."""
    args = {} if args is None else args
    if not isinstance(args, dict) or len(json.dumps(args, default=str)) > MAX_ARGS:
        raise ApiError("Arguments are a JSON object (1 MB at most): {\"name\": value}.")
    fns = read(source) if source is not None else item["functions"]
    if function not in {f["name"] for f in fns}:
        raise ApiError(f"There's no function {str(function)[:100]} in {item['name']} (there are: {', '.join(f['name'] for f in fns)}).")
    mine = _mine.setdefault(user.sub, asyncio.Semaphore(2))
    try:
        async with asyncio.timeout(60):
            await mine.acquire()
            try:
                await _all.acquire()
            except BaseException:
                mine.release()
                raise
    except TimeoutError:
        raise ApiError("Too many functions are running: try again in a moment.") from None
    try:
        out = await _call(user, pid, {"source": item["source"] if source is None else source, "function": function, "args": args, "timeout": TIMEOUT,
                                      "context": {"id": str(uuid.uuid4()), "user": {"PreferredUsername": user.username, "Oid": user.sub}, "workspace": pid},
                                      "connections": _connections(pid)})
    finally:
        _all.release()
        mine.release()
        if mine._value == 2 and not mine._waiters:
            _mine.pop(user.sub, None)
    if source is None:
        _ran(pid, item["id"], function, user, via, out)
    return out


def _connections(pid: str) -> list[str]:
    from . import connections as cn
    return cn.for_functions(pid)


async def trial(modules: list[str]) -> dict:
    """A function that imports the modules, run once in the functions sandbox as nobody (it can't query): do they import
    there? For trying an approved package (apppackages.py). {"result"} or {"error"}."""
    source = ("import fabric.functions as fn\n" + "".join(f"import {m}\n" for m in modules if re.match(r"^[A-Za-z_]\w*$", m))
              + "\nudf = fn.UserDataFunctions()\n\n\n@udf.function()\ndef check() -> str:\n    return 'ok'\n")
    try:
        return await _call(None, "", {"source": source, "function": "check", "args": {}, "timeout": 60,
                                      "context": {"id": str(uuid.uuid4()), "user": {}, "workspace": ""}})
    except ApiError as e:
        return {"error": str(e)}


async def _call(user, pid: str, call: dict) -> dict:
    t0, n = time.monotonic(), 0
    try:
        reader, writer = await asyncio.open_unix_connection(SOCKET, limit=16 * 1024 * 1024)
    except OSError:
        raise ApiError("The functions service isn't answering right now: try again in a minute.") from None
    try:
        async with asyncio.timeout(TIMEOUT + 40):
            writer.write(json.dumps(call, default=str).encode() + b"\n")
            await writer.drain()
            while True:
                line = await reader.readline()
                if not line:
                    raise ApiError("The functions service stopped during the call: try again.")
                m = json.loads(line)
                if "sql" not in m:
                    out = {k: m[k] for k in ("result", "error", "properties") if k in m}
                    if "result" not in out:
                        out["error"] = str(out.get("error") or "failed")[:2100]
                    return {**out, "log": str(m.get("log") or "")[:60_000], "ms": int((time.monotonic() - t0) * 1000)}
                n += 1
                if n > MAX_QUERIES:
                    a = {"error": f"More than {MAX_QUERIES} queries in one call."}
                else:
                    asking, end = asyncio.ensure_future(answer(user, pid, m, str(call.get("function") or ""))), asyncio.ensure_future(reader.readline())
                    try:                                 # (the runner may end the call meanwhile: its time is up)
                        await asyncio.wait({asking, end}, return_when=asyncio.FIRST_COMPLETED)
                        if end.done():
                            return {"error": str(json.loads(end.result() or b"{}").get("error") or "The functions service stopped during the call.")[:2000]
                                    + " A query was still running: it may have finished.", "log": "", "ms": int((time.monotonic() - t0) * 1000)}
                        a = asking.result()
                    finally:
                        asking.cancel()
                        end.cancel()
                        await asyncio.gather(asking, end, return_exceptions=True)
                writer.write(json.dumps(a).encode() + b"\n")
                await writer.drain()
    except TimeoutError:
        return {"error": f"It took longer than {TIMEOUT} seconds.", "log": "", "ms": int((time.monotonic() - t0) * 1000)}
    except (ValueError, OSError):
        raise ApiError("The functions service stopped during the call: try again.") from None
    finally:
        writer.close()


def _ran(pid, uid, function, user, via, out):
    with db.conn() as c:
        c.execute("insert into udf_runs (project_id, udf_id, function, who, sub, via, ok, ms, error, at) values (?,?,?,?,?,?,?,?,?,?)",
                  (pid, uid, function, user.username, user.sub, via, int("error" not in out), out["ms"], str(out.get("error") or "")[:300], time.time()))
        c.execute("delete from udf_runs where at<?", (time.time() - KEEP_DAYS * 86400,))
        c.execute("delete from udf_runs where udf_id=? and id not in (select id from udf_runs where udf_id=? order by id desc limit ?)", (uid, uid, KEEP_RUNS))
