"""Fabric's `fabric.functions`, on Poldrix: what a user data function file imports.

    import fabric.functions as fn
    udf = fn.UserDataFunctions()

    @udf.function()
    def add_order(customer: str, amount: float) -> str:
        udf.sql("INSERT INTO sales_lh.gold.orders VALUES (?, ?)", [customer, amount])
        return f"added for {customer}"

`udf.sql(query, params=None, lakehouse=None)` runs one SELECT, INSERT, UPDATE, DELETE or MERGE as the person
who called the function, on the lakehouses of the function's workspace: a list of dicts.
`@udf.connection(argName="lh", alias="<lakehouse>")` gives the function that lakehouse as an argument, and
`@udf.context(argName="ctx")` who called it. raise fn.UserThrownError("…") to fail with a message.

`@udf.connection(argName="db", alias="<a database connection of the workspace>")` gives it that database (Postgres,
MySQL/MariaDB, SQL Server), once a workspace admin let functions use the connection: `db.sql("UPDATE … WHERE id = ?", [id])`
or Fabric's `conn = db.connect(); cur = conn.cursor(); cur.execute(…, (…)); conn.commit()`. Studio runs each statement with
the connection's login (the function never gets it, nor the network); ? are the values, passed as parameters."""
import datetime as _dt
import decimal as _dec
import re as _re

_ask = None                                              # (set by child.py)
_context: dict = {}
_connections: list = []                                   # (the database connections this function may use, by name)


class UserThrownError(Exception):
    def __init__(self, message="", properties=None):
        super().__init__(message)
        self.message, self.properties = str(message), dict(properties or {})


class SqlError(Exception):
    pass


def _literal(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return "nan()" if v != v else ("infinity()" if v > 0 else "-infinity()") if v in (float("inf"), float("-inf")) else f"{v!r}" if "e" in repr(v) else f"{v!r}E0"
    if isinstance(v, _dec.Decimal):
        return f"DECIMAL '{v:f}'"
    if isinstance(v, _dt.datetime):
        return f"TIMESTAMP '{v.isoformat(sep=' ')}'" if v.tzinfo is None else "TIMESTAMP '" + v.strftime("%Y-%m-%d %H:%M:%S.%f ") + (v.strftime("%z")[:3] + ":" + v.strftime("%z")[3:5]) + "'"
    if isinstance(v, _dt.date):
        return f"DATE '{v.isoformat()}'"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    if hasattr(v, "item"):                               # a numpy value
        return _literal(v.item())
    raise TypeError(f"a {type(v).__name__} can't be a query's value")


def bind(query: str, params) -> str:
    """The query with its ?s (outside quotes and comments) replaced by values."""
    vals, out = list(params or []), []
    for m in _re.finditer(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?(?:\*/|\Z)|\?|[^'\"?/-]+|.", query, _re.S):
        if m[0] == "?" and params is not None:
            if not vals:
                raise ValueError("the query has more ? than values")
            v = _literal(vals.pop(0))
            out.append(f" {v}" if v.startswith("-") else v)      # (a - before it would make it a comment)
        else:
            out.append(m[0])
    if vals:
        raise ValueError("there are more values than ? in the query")
    return "".join(out)


def _value(v, typ: str):
    if v is None:
        return None
    try:
        if typ == "date":
            return _dt.date.fromisoformat(v)
        if typ.startswith("timestamp"):
            return _dt.datetime.fromisoformat(v)
        if typ.startswith("decimal"):
            return _dec.Decimal(v)
    except (ValueError, TypeError, _dec.InvalidOperation):
        pass
    return v


def _run(query: str, params=None, lakehouse=None):
    r = _ask({"sql": bind(str(query), params), "lakehouse": lakehouse or ""})
    if r.get("error"):
        raise SqlError(r["error"])
    types = r.get("types") or [""] * len(r["columns"])
    return r["columns"], [[_value(v, t) for v, t in zip(row, types)] for row in r["rows"]]


class Cursor:
    """The little of a DB-API cursor that Fabric's examples use."""
    def __init__(self, lakehouse):
        self._lh, self._rows, self.description, self.rowcount = lakehouse, [], None, -1

    def execute(self, query, *params):
        if len(params) == 1 and isinstance(params[0], (list, tuple)):
            params = tuple(params[0])
        cols, self._rows = _run(query, list(params) if params else None, self._lh)
        self.description, self.rowcount = [(c,) + (None,) * 6 for c in cols], len(self._rows)
        return self

    def fetchall(self):
        out, self._rows = [tuple(r) for r in self._rows], []
        return out

    def fetchone(self):
        return tuple(self._rows.pop(0)) if self._rows else None

    def fetchmany(self, size=1):
        out, self._rows = [tuple(r) for r in self._rows[:size]], self._rows[size:]
        return out

    def __iter__(self):
        return iter(self.fetchall())

    def close(self):
        pass


class Lakehouse:
    def __init__(self, name):
        self.name = name

    def sql(self, query, params=None):
        cols, rows = _run(query, params, self.name)
        return [dict(zip(cols, r)) for r in rows]

    def df(self, query, params=None):
        import pandas
        cols, rows = _run(query, params, self.name)
        return pandas.DataFrame(rows, columns=cols)

    def connect(self):
        return self

    def cursor(self):
        return Cursor(self.name)

    connectToSql = connectToSqlEndpoint = connect        # noqa: N815  (Fabric's names)

    def commit(self):                                    # (every statement is committed)
        pass

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _plain(v):
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v
    if isinstance(v, (_dt.date, _dt.datetime, _dt.time, _dec.Decimal)):
        return v.isoformat() if hasattr(v, "isoformat") else str(v)
    if hasattr(v, "item"):                               # a numpy value
        return _plain(v.item())
    raise TypeError(f"a {type(v).__name__} can't be a statement's value")


def _on(connection: str, query: str, params=None):
    vals = None if params is None else [_plain(v) for v in (params if isinstance(params, (list, tuple)) else [params])]
    r = _ask({"connection": connection, "sql": str(query), "params": vals})
    if r.get("error"):
        raise SqlError(r["error"])
    return r["columns"], r["rows"], r.get("rowcount", len(r["rows"]))


class DatabaseCursor:
    """A cursor on a database connection (Fabric's SQL database pattern)."""
    def __init__(self, name):
        self._name, self._rows, self.description, self.rowcount = name, [], None, -1

    def execute(self, query, *params):
        if len(params) == 1 and isinstance(params[0], (list, tuple)):
            params = tuple(params[0])
        cols, self._rows, self.rowcount = _on(self._name, query, list(params) if params else None)
        self.description = [(c,) + (None,) * 6 for c in cols] if cols else None
        return self

    fetchall, fetchone, fetchmany, __iter__ = Cursor.fetchall, Cursor.fetchone, Cursor.fetchmany, Cursor.__iter__

    def close(self):
        pass


class Database:
    """A database connection of the workspace (each statement is committed on its own: commit() is there for Fabric's code)."""
    def __init__(self, name):
        self.name = name

    def sql(self, query, params=None):
        cols, rows, _ = _on(self.name, query, params)
        return [dict(zip(cols, r)) for r in rows]

    def execute(self, query, params=None) -> int:
        """A statement that changes rows: how many it changed."""
        return _on(self.name, query, params)[2]

    def df(self, query, params=None):
        import pandas
        cols, rows, _ = _on(self.name, query, params)
        return pandas.DataFrame(rows, columns=cols)

    def connect(self):
        return self

    def cursor(self):
        return DatabaseCursor(self.name)

    def commit(self):
        pass

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


FabricLakehouseClient = FabricSqlConnection = FabricItem = Lakehouse


class UserDataFunctionContext:
    def __init__(self, d=None):
        d = d or {}
        self.invocation_id, self.executing_user = d.get("id", ""), dict(d.get("user") or {})
        self.workspace = d.get("workspace", "")


class UserDataFunctions:
    def __init__(self):
        self.functions = {}

    def function(self, name=None, **_):
        def mark(f):
            self.functions[f.__name__] = f
            return f
        return mark

    def connection(self, alias=None, argName=None, **_):                  # noqa: N803
        # (a database connection the workspace lets functions use, by its name; otherwise a lakehouse)
        return self._give(argName or "", lambda: Database(alias) if alias in _connections else Lakehouse(alias or ""))

    def context(self, argName="", **_):                                   # noqa: N803
        return self._give(argName, lambda: UserDataFunctionContext(_context))

    def _give(self, arg, make):
        def mark(f):
            f.__dict__.setdefault("_poldrix_given", {})[arg] = make
            return f
        return mark

    def sql(self, query, params=None, lakehouse=None):
        cols, rows = _run(query, params, lakehouse)
        return [dict(zip(cols, r)) for r in rows]

    def df(self, query, params=None, lakehouse=None):
        return Lakehouse(lakehouse).df(query, params)
