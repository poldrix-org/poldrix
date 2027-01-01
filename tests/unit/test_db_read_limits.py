"""The limits of a database connection in a pipeline (images/pipelines): what counts as reading, and a MySQL statement that
takes too long. The runner's libraries aren't in this image: its functions are taken from the source."""
import contextlib
import importlib.util
import re
import time
import types

import pytest
from support import repo_path

DIR = repo_path("images/pipelines/poldrix_pipelines")


class Failure(Exception):
    pass


def runner(*names, **around):
    s = (DIR / "__init__.py").read_text()
    ns = {"contextlib": contextlib, "time": time, "Failure": Failure, **around}
    for n in ("_seconds", *names):
        exec(re.search(rf"^def {n}\(.*?(?=^\S)", s, re.S | re.M).group(0), ns)         # noqa: S102
    return ns


def reads(clock, batches, each, waited=0):
    """_db_batches over `batches` batches that take `each` seconds to read, after `waited` seconds for its turn."""
    @contextlib.contextmanager
    def turn(conn):
        clock[0] += waited
        yield

    def db_read(*a):
        for _ in range(batches):
            clock[0] += each
            yield types.SimpleNamespace(num_rows=10)
    return runner("_db_batches", _turn=turn, _db_read=db_read, time=types.SimpleNamespace(monotonic=lambda: clock[0]))["_db_batches"]


def test_waiting_and_writing_arent_reading():
    clock, n = [0.0], 0
    for _ in reads(clock, 3, 10, waited=5000)({"limits": {"seconds": 60}}, "select 1"):
        clock[0] += 1000                                      # (the table is written meanwhile)
        n += 1
    assert n == 3


def test_reading_too_long_still_fails():
    with pytest.raises(Failure, match="reading took longer than 60 seconds"):
        list(reads([0.0], 5, 25)({"limits": {"seconds": 60}}, "select 1"))
    with pytest.raises(Failure, match="more than 25 rows"):
        list(reads([0.0], 5, 1)({"limits": {"rows": 25}}, "select 1"))


class Conn:
    def __init__(self, fail=None):
        self.sent, self.fail, self.closed = [], fail, False

    def cursor(self):
        return self

    __enter__ = lambda self: self                              # noqa: E731
    __exit__ = lambda self, *a: None                           # noqa: E731
    description, rowcount = None, 0
    nextset = commit = rollback = lambda self: None            # noqa: E731

    def execute(self, q, args=None):
        self.sent.append(q)
        if self.fail and q.startswith("UPDATE"):
            raise self.fail

    def thread_id(self):
        return 42

    def close(self):
        self.closed = True


def connected(monkeypatch, conns):
    import sys
    asked = []
    tls = types.SimpleNamespace(mysql_connect=lambda conn, **kw: asked.append(kw) or conns.pop(0))
    monkeypatch.setitem(sys.modules, "poldrix_pipelines", types.SimpleNamespace(dbtls=tls))
    monkeypatch.setitem(sys.modules, "pymysql", types.ModuleType("pymysql"))
    monkeypatch.setitem(sys.modules, "pymysql.constants", types.SimpleNamespace(CLIENT=types.SimpleNamespace(MULTI_STATEMENTS=1)))
    return runner("_db_connect", "_mysql_limits", "_mysql_stop"), asked


MY = {"kind": "mysql", "host": "h", "port": 3306, "database": "d", "username": "u", "password": "p"}


def test_a_mysql_script_has_the_connections_time_limit(monkeypatch):
    a, b = Conn(), Conn()
    ns, asked = connected(monkeypatch, [a, b])
    ns["_db_connect"]({**MY, "limits": {"seconds": 300}})
    assert a.sent == ["SET SESSION max_statement_time = 300"] and asked[0]["read_timeout"] == 305
    ns["_db_connect"](MY)
    assert b.sent == [] and "read_timeout" not in asked[1]


def test_a_mysql_statement_over_the_limit_is_ended_on_the_server(monkeypatch):
    lost = Exception(2013, "Lost connection to MySQL server during query (timed out)")
    first, second = Conn(lost), Conn()
    ns, _ = connected(monkeypatch, [first, second])
    spec = importlib.util.spec_from_file_location("dbscript_limits", DIR / "dbscript.py")
    dbscript = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(dbscript)
    conn = {**MY, "limits": {"seconds": 300}}
    with pytest.raises(dbscript.ScriptError, match="^it took longer than 300 seconds, the limit of this connection$"):
        dbscript.run("mysql", lambda: ns["_db_connect"](conn), ["UPDATE t SET a = 1"], stopped=lambda c, e: ns["_mysql_stop"](conn, c, e))
    assert second.sent[-1] == "KILL 42" and second.closed and first.closed
    assert ns["_mysql_stop"](conn, first, Exception(1064, "syntax")) is None
