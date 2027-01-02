"""Fabric's Script activity on an external database: a SQL step with a connection (Postgres, MySQL/MariaDB, SQL Server).

The statements (and an optional stored procedure, its parameters bound by the driver, never pasted into the SQL) run on
one connection, in one transaction: committed when all succeed, rolled back when one fails. What the last statement
that returned rows returned comes back (up to MAX_ROWS), as with a Lookup, and how many rows the others changed.
The connection's login stays in the run (poldrix_pipelines._connection); the step's templates are filled in before, so a
value goes into the SQL quoted with `{{ x | sql }}` (MySQL: the session is set to NO_BACKSLASH_ESCAPES first, so the
doubled-quote literal that filter makes means the same there). Kept free of heavy imports so the Studio unit tests can load it."""
import datetime
import decimal
import re

MAX_ROWS = 1000
PROC = re.compile(r"^[A-Za-z_][\w$]{0,127}(\.[A-Za-z_][\w$]{0,127}){0,2}$")
PARAM = re.compile(r"^[A-Za-z_]\w{0,127}$")
MYSQL_SAFE = "SET SESSION sql_mode = CONCAT_WS(',', NULLIF(@@SESSION.sql_mode, ''), 'NO_BACKSLASH_ESCAPES')"


class ScriptError(Exception):
    pass


def procedure_call(kind: str, name: str, params: dict) -> tuple[str, list]:
    """The statement that calls a stored procedure, with placeholders for its parameters (by name; MySQL: in order)."""
    if not PROC.match(name or ""):
        raise ScriptError(f"procedure name {name!r}: schema.name, letters, digits and _")
    bad = [k for k in params if not PARAM.match(str(k))]
    if bad:
        raise ScriptError(f"parameter name {bad[0]!r}: letters, digits and _")
    values = list(params.values())
    if kind == "mssql":
        return f"EXEC {name}" + (" " + ", ".join(f"@{k} = %s" for k in params) if params else ""), values
    if kind == "postgres":
        return f"CALL {name}(" + ", ".join(f"{k} => %s" for k in params) + ")", values
    if kind == "mysql":
        return f"CALL {name}(" + ", ".join("%s" for _ in params) + ")", values
    raise ScriptError(f"a {kind} connection can't run SQL")


def plain(v):
    if isinstance(v, (datetime.date, datetime.datetime, datetime.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    if isinstance(v, (bytes, bytearray, memoryview)):
        return bytes(v).hex()
    if v is not None and not isinstance(v, (str, int, float, bool)):
        return str(v)                                      # (uuid, intervals, …)
    return v


def _results(cur, cap: int):
    """Every result of what was just executed: (the last one with columns as (columns, rows, more), rows changed)."""
    last, changed = None, 0
    while True:
        if cur.description:
            rows = cur.fetchmany(cap + 1)
            last = ([d[0] for d in cur.description], rows[:cap], len(rows) > cap)
        elif isinstance(cur.rowcount, int) and cur.rowcount > 0:
            changed += cur.rowcount
        try:
            more = cur.nextset()                           # (a batch's later statements tell of their errors here)
        except Exception as e:                             # noqa: BLE001
            if not isinstance(e, (AttributeError, NotImplementedError)) and type(e).__name__ != "NotSupportedError":
                raise
            more = None                                    # (a driver without more results to give)
        if not more:
            return last, changed


def run(kind: str, connect, statements: list[str], procedure: str = "", params: dict | None = None,
        log=lambda msg: None, error_text=str, cap: int = MAX_ROWS, passthrough: tuple = (), tag=lambda q: q, stopped=None) -> dict:
    """Run the statements, then the procedure, on a new connection (connect()), in one transaction.
    Returns rows (the last result with columns, as dicts), row, value, count, columns, changed, statements, more.
    tag: what each statement is sent as (a comment saying who asks). passthrough: exceptions that go up as they are (the step's time limit), not as a statement's error.
    stopped(connection, error): what to say of a statement that ran into the connection's limit (None: another error)."""
    calls = [(s, None) for s in statements]
    if procedure:
        calls.append(procedure_call(kind, procedure, params or {}))
    if not calls:
        raise ScriptError("nothing to run: a statement or a procedure")
    c = connect()
    last, changed = None, 0
    try:
        cur = c.cursor()
        if kind == "mysql":
            cur.execute(MYSQL_SAFE)
        for k, (stmt, args) in enumerate(calls, start=1):
            log(f"[{k}/{len(calls)}] {stmt[:200]}" if len(calls) > 1 else stmt[:200])
            try:
                if args is None:
                    cur.execute(tag(stmt))
                else:
                    cur.execute(tag(stmt), tuple(args))
                got, n = _results(cur, cap)
            except passthrough:
                raise
            except Exception as e:                         # noqa: BLE001 — named, then the whole step rolls back
                raise ScriptError((f"statement {k} of {len(calls)}: " if len(calls) > 1 else "")
                                  + ((stopped and stopped(c, e)) or error_text(e))) from e
            changed += n
            if got is not None:
                last = got
        c.commit()
    except BaseException:
        try:
            c.rollback()
        except Exception:                                  # noqa: BLE001 — (the connection is gone: nothing was committed)
            pass
        raise
    finally:
        try:
            c.close()
        except Exception:                                  # noqa: BLE001
            pass
    cols, rows, more = last or ([], [], False)
    dicts = [dict(zip(cols, [plain(v) for v in r])) for r in rows]
    first = dicts[0] if dicts else {}
    return {"rows": dicts, "row": first, "value": next(iter(first.values()), None) if first else None, "count": len(dicts),
            "columns": cols, "changed": changed, "statements": len(calls), "more": more}
