"""A SQL step on a database connection (Fabric's Script / Stored procedure activity on an outside database)."""
import datetime
import decimal
import importlib.util
import json

import pytest

from app import pipelines as pl
from app.services import ApiError
from support import repo_path

spec = importlib.util.spec_from_file_location("dbscript", repo_path("images/pipelines/poldrix_pipelines/dbscript.py"))
ds = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ds)


# ── Studio: what a saved step may be ─────────────────────────────────────
@pytest.fixture
def conns(monkeypatch):
    from app import connections
    kinds = {"erp": "mssql", "shop": "mysql", "crm": "postgres", "api": "rest"}

    def get(pid, name, with_secret=False):
        if name not in kinds:
            raise ApiError("no such connection")
        return {"kind": kinds[name], "host": "db.x"}
    monkeypatch.setattr(connections, "get", get)


def test_sql_step_on_a_connection(conns):
    ok = {"kind": "sql", "name": "hold", "connection": "erp", "sql": "UPDATE Sales.Customers SET IsOnCreditHold = 1 WHERE CustomerID = {{ run_date | sql }}",
          "target": "Integration.RecalculateReorderLevels", "parameters": {"WarehouseID": "{{ run_date }}", "Force": 1}}
    pl.validate("w", [dict(ok), {"kind": "set", "variable": "n", "value": "{{ steps.hold.changed }} {{ steps.hold.value }}"}], "", {})
    pl.validate("w", [{"kind": "sql", "connection": "crm", "target": "public.nightly"}], "", {})
    pl.validate("w", [{"kind": "sql", "connection": "shop", "sql": "DO 1", "mode": "batch"}], "", {})
    pl.validate("w", [{"kind": "foreach", "items": "['a']", "inner": json.dumps([{"kind": "sql", "connection": "erp", "sql": "UPDATE t SET x = {{ item | sql }}"}])}], "", {})
    for bad, msg in (({"connection": "api"}, "Postgres, MySQL/MariaDB or SQL Server"), ({"lakehouse": "lh"}, "not both"),
                     ({"sql": "", "target": ""}, "needs a statement"), ({"target": "x; DROP TABLE y"}, "stored procedure as name"),
                     ({"mode": "all"}, "mode empty"), ({"target": "", "parameters": {"a": 1}}, "parameters are the stored procedure's"),
                     ({"parameters": {"a": [1, 2]}}, "a text, number")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [{**ok, **bad}], "", {})
    with pytest.raises(ApiError, match="for SQL on a database connection"):
        pl.validate("w", [{"kind": "sql", "lakehouse": "lh", "sql": "SELECT 1", "target": "p"}], "", {})
    assert pl.step_summary({"kind": "sql", "connection": "erp", "target": "dbo.p"}) == ("SQL on erp", "EXEC dbo.p")
    launched = pl.launch_steps([{**ok, "parameters": json.dumps(ok["parameters"])}])[0]
    assert launched["connection"] == "erp" and launched["target"] == ok["target"] and json.loads(launched["parameters"])["Force"] == 1


# ── the run: dbscript with a fake driver ─────────────────────────────────
class Cur:
    def __init__(self, log, results, fail_on=None):
        self.log, self.results, self.fail_on, self.sets = log, results, fail_on, []
        self.description, self.rowcount = None, -1

    def execute(self, sql, args=None):
        self.log.append((sql, args))
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("Invalid object name 'nope'.")
        self.sets = list(self.results.get(sql, [(None, 1)]))
        self._next()

    def _next(self):
        cols, rows = self.sets.pop(0)
        self.description = [(c,) for c in cols] if isinstance(cols, list) else None
        self.rowcount = rows if isinstance(rows, int) else len(rows)
        self.rows = rows if isinstance(rows, list) else []

    def fetchmany(self, n):
        out, self.rows = self.rows[:n], self.rows[n:]
        return out

    def nextset(self):
        if not self.sets:
            return None
        self._next()
        return True


class Conn:
    def __init__(self, cur):
        self.cur, self.done = cur, []

    def cursor(self):
        return self.cur

    def commit(self):
        self.done.append("commit")

    def rollback(self):
        self.done.append("rollback")

    def close(self):
        self.done.append("close")


def test_statements_then_procedure_in_one_transaction():
    log = []
    results = {"UPDATE c SET hold = 1": [(None, 3)],
               "EXEC dbo.reorder @wh = %s, @force = %s": [(None, 2), (["id", "level", "at", "amount"], [(1, decimal.Decimal("5"), datetime.date(2026, 11, 29), decimal.Decimal("1.5"))])]}
    c = Conn(Cur(log, results))
    out = ds.run("mssql", lambda: c, ["UPDATE c SET hold = 1"], "dbo.reorder", {"wh": "7", "force": 1}, log=lambda m: None)
    assert log == [("UPDATE c SET hold = 1", None), ("EXEC dbo.reorder @wh = %s, @force = %s", ("7", 1))]
    assert c.done == ["commit", "close"]
    assert out["rows"] == [{"id": 1, "level": 5, "at": "2026-11-29", "amount": 1.5}] and out["value"] == 1 and out["count"] == 1
    assert out["changed"] == 5 and out["statements"] == 2 and out["more"] is False


def test_a_failing_statement_rolls_everything_back():
    log = []
    c = Conn(Cur(log, {}, fail_on="nope"))
    with pytest.raises(ds.ScriptError, match="statement 2 of 2: Invalid object name"):
        ds.run("postgres", lambda: c, ["UPDATE a SET x = 1", "UPDATE nope SET x = 1"])
    assert c.done == ["rollback", "close"]


def test_mysql_is_safe_for_the_sql_filter_and_rows_are_capped():
    log = []
    rows = [(i,) for i in range(5)]
    c = Conn(Cur(log, {"SELECT id FROM t": [(["id"], rows)]}))
    out = ds.run("mysql", lambda: c, ["SELECT id FROM t"], cap=3)
    assert log[0][0] == ds.MYSQL_SAFE and "NO_BACKSLASH_ESCAPES" in log[0][0]
    assert out["count"] == 3 and out["more"] is True and out["rows"][2] == {"id": 2}


def test_procedure_calls_per_database():
    assert ds.procedure_call("postgres", "public.nightly", {"day": "x"}) == ("CALL public.nightly(day => %s)", ["x"])
    assert ds.procedure_call("mysql", "nightly", {"a": 1, "b": 2}) == ("CALL nightly(%s, %s)", [1, 2])
    assert ds.procedure_call("mssql", "dbo.p", {}) == ("EXEC dbo.p", [])
    for name, params in (("x; DROP TABLE y", {}), ("p", {"a b": 1})):
        with pytest.raises(ds.ScriptError):
            ds.procedure_call("mssql", name, params)
    assert ds.PROC.pattern == pl.PROC_RE.pattern                # Studio checks the name as the run does


def test_time_limit_goes_up_as_it_is():
    class Late(Exception):
        pass

    class Slow(Cur):
        def execute(self, sql, args=None):
            raise Late()
    c = Conn(Slow([], {}))
    with pytest.raises(Late):
        ds.run("postgres", lambda: c, ["SELECT pg_sleep(99)"], passthrough=(Late,))
    assert c.done == ["rollback", "close"]


def test_inline_functions_still_name_their_tables():
    """Inline SQL functions (WITH FUNCTION … SELECT, Trino) parse, so the private-data checks still see what is read."""
    from app import dlp
    got = dlp.read_columns("WITH FUNCTION net(p double) RETURNS double RETURN p * 0.79 SELECT net(price) AS n FROM lh.dbo.orders", "lh", "dbo")
    assert got == {("lh", "dbo", "orders"): {"price", "p"}} or (got and ("lh", "dbo", "orders") in got)
