"""User data functions on a workspace's database connection (@udf.connection(argName, alias=<connection>)): only once a
workspace admin allowed it, with the connection's login, values as parameters, audited."""
import asyncio
import importlib.util

import pytest

from app import audit, connections as cn, crypto, db, services as svc, udf
from app.auth import User
from app.services import ApiError
from support import repo_path

IMG = repo_path("images/functions")
U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


@pytest.fixture
def w(monkeypatch):
    db.init()
    cn.init()
    audit.init()
    db.x("delete from connections where project_id='w'")
    for name, kind in (("shop", "postgres"), ("feed", "kafka")):
        db.x("insert into connections values (?,?,?,?,?,?,?,?,?,?,?)", "w", name, kind, "db.local", 5432, "shop", "shop",
             crypto.seal("pw"), "", "ann", 0.0)
    st = {"admin": True, "ran": [], "audit": []}
    monkeypatch.setattr(audit, "record", lambda who, sub, via, action, pid="", target="", ok=True, detail=None, **k:
                        st["audit"].append((who, via, action, pid, target, detail or {})))

    async def require(user, pid, act, what):
        if not st["admin"]:
            raise ApiError(f"Only the workspace's admins {what}.")
    monkeypatch.setattr(svc, "require", require)

    def query_sync(c, sql, params=None, max_rows=10_000):
        st["ran"].append((c["name"], c["password"], sql, params, max_rows))
        if "boom" in sql:
            raise ApiError("relation \"boom\" does not exist")
        return {"columns": ["po_id"], "rows": [[7]], "truncated": False, "rowcount": 1}
    monkeypatch.setattr(cn, "query_sync", query_sync)
    yield st
    db.x("delete from connections where project_id='w'")


def test_placeholders_are_the_drivers():
    assert udf.placeholders("INSERT INTO t VALUES (?, ?)") == "INSERT INTO t VALUES (%s, %s)"
    assert udf.placeholders("SELECT '?', \"a?\", x FROM t WHERE y = ? -- why?\n AND z LIKE '10%'") == \
        "SELECT '?', \"a?\", x FROM t WHERE y = %s -- why?\n AND z LIKE '10%%'"


def test_only_once_an_admin_allows_it(w):
    assert cn.for_functions("w") == []
    w["admin"] = False
    with pytest.raises(ApiError, match="admins"):
        run(cn.set_functions(U, "w", "shop", True))
    w["admin"] = True
    with pytest.raises(ApiError, match="Only database"):
        run(cn.set_functions(U, "w", "feed", True))
    with pytest.raises(ApiError, match="No connection"):
        run(cn.set_functions(U, "w", "nope", True))
    assert run(cn.set_functions(U, "w", "shop", True)) == {"connection": "shop", "functions": True}
    assert cn.for_functions("w") == ["shop"] and udf._connections("w") == ["shop"]
    run(cn.set_functions(U, "w", "shop", False))
    assert cn.for_functions("w") == []


def test_a_functions_statement_on_the_connection(w):
    m = {"connection": "shop", "sql": "INSERT INTO po (item, qty) VALUES (?, ?) RETURNING po_id", "params": [12, 40]}
    assert "isn't a connection this workspace's functions may use" in run(udf.answer(U, "w", m, "approve"))["error"]
    run(cn.set_functions(U, "w", "shop", True))
    out = run(udf.answer(U, "w", m, "approve"))
    assert out == {"columns": ["po_id"], "types": [""], "rows": [[7]], "rowcount": 1}
    assert w["ran"][-1][:4] == ("shop", "pw", "INSERT INTO po (item, qty) VALUES (%s, %s) RETURNING po_id", [12, 40])   # (values as parameters)
    assert run(udf.answer(U, "w", {"connection": "shop", "sql": "SELECT 1"}, "f"))["rows"] == [[7]] and w["ran"][-1][3] is None
    assert "plain values" in run(udf.answer(U, "w", {**m, "params": [{"x": 1}]}, "f"))["error"]
    assert "does not exist" in run(udf.answer(U, "w", {"connection": "shop", "sql": "SELECT * FROM boom"}, "f"))["error"]
    assert run(udf.answer(None, "w", m, "f")) == {"error": "No queries here."}                                     # (a trial)
    used = [a for a in w["audit"] if a[2] == "A function used a connection"]
    assert [(a[0], a[1], a[3], a[4], a[5]["function"], a[5]["outcome"]) for a in used] == [
        ("ann", "function", "w", "shop", "approve", "ok"), ("ann", "function", "w", "shop", "f", "ok"), ("ann", "function", "w", "shop", "f", "error")]


def test_saved_again_it_keeps_the_switch(w, monkeypatch):
    run(cn.set_functions(U, "w", "shop", True))
    monkeypatch.setattr(cn, "check_host", lambda host, port=0: None)
    run(cn.save("w", "postgres", "shop", "db.local", 5432, "shop", "shop", "new", U, test=False))
    assert cn.for_functions("w") == ["shop"]


def test_the_function_side():
    fn = load("fabric_functions_c", IMG / "lib/fabric/functions.py")
    asked = []
    fn._ask = lambda d: asked.append(d) or ({"columns": ["n"], "rows": [[3]], "rowcount": 3} if d.get("connection") else {"columns": [], "rows": []})
    fn._connections = ["shop"]
    udf_ = fn.UserDataFunctions()

    @udf_.connection(argName="db", alias="shop")
    @udf_.connection(argName="lh", alias="sales_lh")
    def f(db, lh):
        return db, lh
    db_, lh = f.__dict__["_poldrix_given"]["db"](), f.__dict__["_poldrix_given"]["lh"]()
    assert isinstance(db_, fn.Database) and isinstance(lh, fn.Lakehouse)
    import datetime as dt
    from decimal import Decimal
    assert db_.sql("SELECT ?", [dt.date(2026, 12, 3)]) == [{"n": 3}] and asked[-1] == {"connection": "shop", "sql": "SELECT ?", "params": ["2026-12-03"]}
    assert db_.execute("UPDATE t SET a = ?", [Decimal("1.50")]) == 3 and asked[-1]["params"] == ["1.50"]
    cur = db_.connect().cursor()
    cur.execute("SELECT ? , ?", 1, "x")
    assert cur.fetchall() == [(3,)] and asked[-1]["params"] == [1, "x"] and cur.rowcount == 3
    fn._ask = lambda d: {"error": "no such table"}
    with pytest.raises(fn.SqlError, match="no such table"):
        db_.sql("SELECT 1")
    with pytest.raises(TypeError):
        fn._plain(object())


def test_the_runner_passes_the_connection_on():
    """(Found by the first real use: the runner rebuilt a function's ask from sql and lakehouse only, so a statement on a
    connection reached Studio as a lakehouse query.)"""
    runner = load("fn_runner_c", IMG / "runner.py")
    assert runner.relayed({"sql": "SELECT 1", "lakehouse": "lh"}) == {"sql": "SELECT 1", "lakehouse": "lh"}
    assert runner.relayed({"sql": "INSERT INTO po VALUES (?)", "connection": "shop", "params": [3], "extra": "x"}) == \
        {"sql": "INSERT INTO po VALUES (?)", "lakehouse": "", "connection": "shop", "params": [3]}
    assert "params" not in runner.relayed({"sql": "SELECT 1", "connection": "shop", "params": "1; DROP"})


def test_too_many_rows_names_the_limit_that_counted(w, monkeypatch):
    from app import sourceguard
    run(cn.set_functions(U, "w", "shop", True))
    monkeypatch.setattr(cn, "query_sync", lambda *a, **k: {"columns": ["n"], "rows": [[1]] * 500, "truncated": True, "rowcount": 500})
    ask = lambda: run(udf.answer(U, "w", {"connection": "shop", "sql": "SELECT 1"}, "f"))["error"]              # noqa: E731
    assert ask().startswith("More than 10,000 rows:")
    monkeypatch.setattr(sourceguard, "of", lambda c: {"rows": 500})
    assert ask().startswith("More than 500 rows, the most this connection gives:")
