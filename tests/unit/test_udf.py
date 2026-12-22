"""User data functions: what a file has, what its code may send, and how a call goes."""
import asyncio
import datetime as dt
import importlib.util
import json
import tempfile
from decimal import Decimal

import pytest

from app import db, definitions, folders, lakefiles, marks, pipelines as pl, recycle, services as svc, udf
from app.auth import User
from app.services import ApiError
from support import repo_path

IMG = repo_path("images/functions")
U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run
HEAD = "import fabric.functions as fn\nudf = fn.UserDataFunctions()\n"


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


fn = load("fabric_functions", IMG / "lib/fabric/functions.py")
child = load("fn_child", IMG / "child.py")


@pytest.fixture
def w(monkeypatch):
    db.init()
    for m in (udf, pl, folders, marks, recycle):
        m.init()
    for t in ("udfs", "udf_runs", "pipelines", "recycle"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(udf, "lakehouses", lambda pid: ["lh"])
    yield
    for t in ("udfs", "udf_runs", "pipelines", "recycle"):
        db.x(f"delete from {t}")


def test_the_functions_of_a_file():
    f = udf.read(HEAD + '''
@udf.connection(argName="lh", alias="lh")
@udf.context("ctx")
@udf.function()
def add(lh, ctx, a: int, *, b: list[str] = ["x"], c=None) -> str:
    """Adds."""

def helper(): pass
''')
    assert f == [{"name": "add", "params": [{"name": "a", "type": "int", "required": True, "default": None}, {"name": "b", "type": "list[str]", "required": False, "default": ["x"]},
                                            {"name": "c", "type": "", "required": False, "default": None}], "returns": "str", "doc": "Adds."}]
    assert udf.read(udf.EXAMPLE)[0]["name"] == "discount"
    for bad, msg in (("def x(:", "Line 1"), ("x = 1", "no function"), (HEAD + "@udf.function()\ndef f(*a): pass", "named parameters"), (HEAD + "@udf.function()\ndef _f(): pass", "starts with a letter"),
                     (HEAD + "@udf.function()\ndef f(): pass\n" * 1 + "@udf.function()\ndef f(): pass", "two functions"), ("#" * 300_000, "too large")):
        with pytest.raises(ApiError, match=msg):
            udf.read(bad)


def test_saved_and_kept_while_a_pipeline_calls_it(w):
    i = udf.save("w", None, "Pricing", udf.EXAMPLE, U)
    with pytest.raises(ApiError, match="already"):
        udf.save("w", None, "pricing", udf.EXAMPLE, U)
    step = {"kind": "function", "target": "pricing.discount", "parameters": '{"amount": "{{ run_date }}"}'}
    pl.validate("w", [dict(step)], "", {})
    for t, msg in (("pricing", "item"), ("pricing.nope", "no function nope"), ("gone.f", "no functions called gone")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [{**step, "target": t}], "", {})
    pl.create("w", "P", [step], "", U)
    other = udf.EXAMPLE.replace("def discount", "def other")
    for a in (lambda: udf.save("w", i, "pricing", other, U), lambda: udf.save("w", i, "renamed", udf.EXAMPLE, U), lambda: recycle.function("w", i, U)):
        with pytest.raises(ApiError, match="Pipeline"):
            a()
    udf.save("w", i, "pricing", udf.EXAMPLE + other.split("\n\n", 2)[2], U)
    assert [f["name"] for f in udf.get("w", i)["functions"]] == ["discount", "other"]
    db.x("delete from pipelines")
    recycle.function("w", i, U)
    assert not udf.list_for("w")
    with pytest.raises(ApiError):
        udf.get("other", i)


def test_applied_from_text(w):
    assert run(definitions._one(U, "w", "functions", "pricing", udf.EXAMPLE.encode())) == "added"
    assert run(definitions._one(U, "w", "functions", "pricing", udf.EXAMPLE.encode())) == "replaced"
    assert definitions.split("functions/pricing.py") == ("functions", "pricing")
    assert b"new_lh1.gold.t" in definitions.renamed({"functions/x.py": b'udf.sql("SELECT * FROM old_lh1.gold.t")'}, {"old_lh1": "new_lh1"})["functions/x.py"]


def plan(*reads, out=None):
    t = lambda c: {"catalog": c, "schemaTable": {"schema": "s", "table": "t"}}
    return json.dumps({"inputTableColumnInfos": [{"table": t(c)} for c in reads], **({"outputTable": t(out)} if out else {})})


def test_only_its_own_lakehouses(w, monkeypatch):
    p = {"v": plan("lh")}

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        assert sql.startswith("EXPLAIN (TYPE IO") and user is U
        return [], [(p["v"],)]
    monkeypatch.setattr(svc, "run_sql", run_sql)
    ok = lambda q, lh="": run(udf.check(U, "w", q, lh))
    assert ok("SELECT 1") == "lh" and ok("-- x\n(WITH a AS (SELECT 1) SELECT * FROM a)", "lh") == "lh" and ok("SELECT 'drop table (' , \"table (\"") == "lh"
    for q in ("DROP TABLE t", "CALL lh.system.x()", "CREATE TABLE a AS SELECT 1", "SET SESSION x=1", "/* select */ GRANT x", "", "SHOW TABLES", "EXPLAIN ANALYZE SELECT 1",
              "SELECT * FROM TABLE (other.system.table_changes())", "SELECT * FROM TABLE/*x*/(a.b())", "SELECT * FROM table --\n (x())"):
        with pytest.raises(ApiError):
            ok(q)
    with pytest.raises(ApiError, match="isn't a lakehouse"):
        ok("SELECT 1", "other")
    for v in (plan("lh", "other"), plan("lh", out="other"), plan("system")):
        p["v"] = v
        with pytest.raises(ApiError, match="own workspace"):
            ok("SELECT 1")
    p["v"] = plan()                                       # (a whole-table delete: nothing in its plan)
    for q in ("DELETE FROM other.s.t", 'delete /* x */ from "other" . s.t', "UPDATE other.s.t SET a = 1", "MERGE INTO other.s.t USING (VALUES 1) s(a) ON true WHEN MATCHED THEN DELETE",
              "INSERT INTO other.s.t VALUES 1", "SELECT * FROM system.runtime.nodes WHERE false", "SELECT 1 FROM lh.a.b, System . a . b LIMIT 0"):
        with pytest.raises(ApiError, match="own workspace"):
            ok(q)
    for q in ("DELETE FROM lh.s.t", "DELETE FROM s.t", "UPDATE t SET a = 'other.s.t'", 'INSERT INTO "lh".s.t VALUES 1'):
        assert ok(q) == "lh"
    out = run(udf.answer(U, "w", {"sql": "DELETE FROM other.s.t"}))
    assert "own workspace" in out["error"]
    # a table shared with the workspace (a data product's, under the subscription's view in lh): read, never written
    from app import sharing
    monkeypatch.setattr(sharing, "refs_shared_with", lambda pid: {"other.s.t"})
    p["v"] = plan("lh", "other")
    assert ok("SELECT * FROM lh.product_x.t__v1_0") == "lh"
    p["v"] = plan("lh", out="other")
    with pytest.raises(ApiError, match="own workspace"):
        ok("INSERT INTO lh.s.t SELECT 1")


def test_definer_product_subscription_read_allowed_but_direct_and_writes_refused(w, monkeypatch):
    """A UDF querying its own workspace's subscribed SECURITY DEFINER data product view may read the
    producer's underlying tables, but still cannot name the producer lakehouse directly, read unsubscribed
    producer tables, write to the producer lakehouse, or read after the subscription ends."""
    from app import db, productdefiner, products, productsubs, productviews, sharing

    products.init()
    productsubs.init()
    productviews.init()
    productdefiner.init()
    monkeypatch.setattr(sharing, "refs_shared_with", lambda pid: set())

    with db.conn() as c:
        c.execute(
            "insert into products (id, slug, name, project_id, catalog, status) values (33, 'wwi_sales_orders', 'WWI Sales & orders', 'producer', 'wwi_sales', 'published')"
        )
        c.execute(
            "insert into product_versions (product_id, version, major, minor, patch, tables) values (33, '1.3.0', 1, 3, 0, ?)",
            (json.dumps([{"schema": "gold_core", "table": "dim_customer", "view": "dim_customer__v1_3"}]),),
        )
        c.execute(
            "insert into product_subs (id, product_id, to_pid, lakehouse, major, minor, status, runs_as) values (47, 33, 'w', 'lh', 1, 3, 'active', 'definer')"
        )
        c.execute(
            "insert or ignore into lakehouses (catalog, project_id, warehouse_id) values ('wwi_sales', 'producer', 'wh-sales')"
        )

    plan_json = {
        "v": json.dumps(
            {
                "inputTableColumnInfos": [
                    {"table": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "dim_customer"}}}
                ]
            }
        )
    }

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        assert sql.startswith("EXPLAIN (TYPE IO") and user is U
        return [], [(plan_json["v"],)]

    monkeypatch.setattr(svc, "run_sql", run_sql)
    ok = lambda q: run(udf.check(U, "w", q, "lh"))

    # Reading via the workspace's own subscribed product view succeeds
    assert ok("SELECT customer_name FROM lh.product_wwi_sales_orders.dim_customer__v1_3 WHERE customer_id = 930") == "lh"

    # Direct naming of the producer lakehouse in SQL text is still blocked
    with pytest.raises(ApiError, match="own workspace"):
        ok("SELECT customer_name FROM wwi_sales.gold_core.dim_customer")

    # Unsubscribed table in the same producer lakehouse is still blocked
    plan_json["v"] = json.dumps(
        {
            "inputTableColumnInfos": [
                {"table": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "secret_margins"}}}
            ]
        }
    )
    with pytest.raises(ApiError, match="own workspace"):
        ok("SELECT * FROM lh.product_wwi_sales_orders.dim_customer__v1_3")

    # Writing to the producer lakehouse is still blocked
    plan_json["v"] = json.dumps(
        {
            "inputTableColumnInfos": [
                {"table": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "dim_customer"}}}
            ],
            "outputTable": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "dim_customer"}},
        }
    )
    with pytest.raises(ApiError, match="own workspace"):
        ok("INSERT INTO lh.product_wwi_sales_orders.dim_customer__v1_3 SELECT 1")

    # Ending the subscription immediately revokes UDF read access
    plan_json["v"] = json.dumps(
        {
            "inputTableColumnInfos": [
                {"table": {"catalog": "wwi_sales", "schemaTable": {"schema": "gold_core", "table": "dim_customer"}}}
            ]
        }
    )
    with db.conn() as c:
        c.execute("update product_subs set status='ended' where id=47")
    with pytest.raises(ApiError, match="own workspace"):
        ok("SELECT customer_name FROM lh.product_wwi_sales_orders.dim_customer__v1_3")


def test_values_in_queries():
    assert fn.bind("a = ? AND b = '?' -- ?\nAND c = ?", ["it's", 1]) == "a = 'it''s' AND b = '?' -- ?\nAND c = 1"
    assert fn.bind("? ? ? ? ?", [None, True, 1.5, dt.date(2026, 1, 2), Decimal("1.10")]) == "NULL true 1.5E0 DATE '2026-01-02' DECIMAL '1.10'"
    assert fn.bind("SELECT '?'", None) == "SELECT '?'" and fn.bind("x ? /* ? */ 5 / 2 - 1", [1]) == "x 1 /* ? */ 5 / 2 - 1"
    assert fn.bind("a-? -?", [-1, Decimal("-2")]) == "a- -1 -DECIMAL '-2'"
    for q, v in (("?", []), ("x", [1]), ("?", [object()])):
        with pytest.raises((ValueError, TypeError)):
            fn.bind(q, v)


def test_arguments_and_results():
    def f(a: int, b: float = 2.0, on: dt.date | None = None, names: list[str] = None):
        pass
    assert child.arguments(f, {"a": "3", "on": "2026-01-02", "names": '["x"]'}) == {"a": 3, "on": dt.date(2026, 1, 2), "names": ["x"]}
    assert child.arguments(f, {"a": 3.0, "on": None})["on"] is None
    for bad in ({}, {"a": 1, "z": 2}, {"a": "x"}, {"a": True}, {"a": 1.5}, {"a": 1, "on": "soon"}, {"a": 1, "names": "x"}):
        with pytest.raises(child.BadArgument):
            child.arguments(f, bad)
    f._poldrix_given = {"a": lambda: "given"}
    assert child.arguments(f, {}) == {"a": "given"}
    with pytest.raises(child.BadArgument):                # (not to be passed from outside)
        child.arguments(f, {"a": 1})
    assert child.plain({1: (Decimal("1.5"), dt.date(2026, 1, 2), float("nan"), {2})}) == {"1": ["1.5", "2026-01-02", None, [2]]}
    with pytest.raises(child.BadArgument):
        child.plain(object())


@pytest.fixture
def service(w, monkeypatch):
    """A stand-in for the runner: says what it's told to, and keeps what it was sent."""
    got = {"lines": [], "say": []}
    path = tempfile.mkdtemp() + "/s"
    monkeypatch.setattr(udf, "SOCKET", path)

    async def serve(coro):
        async def h(r, wr):
            got["lines"].append(json.loads(await r.readline()))
            for m in got["say"]:
                wr.write(json.dumps(m).encode() + b"\n")
                if got.get("late"):
                    wr.write(json.dumps(got["late"]).encode() + b"\n")
                elif "sql" in m:
                    got["lines"].append(json.loads(await r.readline()))
            wr.close()
        async with await asyncio.start_unix_server(h, path):
            return await coro
    return got, lambda c: run(serve(c))


def test_a_call(service, monkeypatch):
    got, go = service
    monkeypatch.setattr(udf, "_all", asyncio.Semaphore(3))

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        return ([], [(plan("lh"),)]) if sql.startswith("EXPLAIN") else (["d", "n"], [[dt.date(2026, 1, 2), Decimal("1.5")]])
    monkeypatch.setattr(svc, "run_sql", run_sql)
    x = udf.get("w", udf.save("w", None, "pricing", udf.EXAMPLE, U))
    got["say"] = [{"sql": "SELECT 1", "lakehouse": ""}, {"sql": "DROP TABLE x"}, {"result": 90, "log": "hi", "token": "x"}]
    out = go(udf.run(U, "w", x, "discount", {"amount": 100}))
    assert out["result"] == 90 and out["log"] == "hi" and "token" not in out
    call, a, b = got["lines"]
    assert set(call) == {"source", "function", "args", "timeout", "context", "connections"} and call["connections"] == [] and set(call["context"]) == {"id", "user", "workspace"}      # (no token)
    assert a == {"columns": ["d", "n"], "types": ["date", "decimal"], "rows": [["2026-01-02", "1.5"]]} and "one SELECT" in b["error"]
    assert [(r["who"], r["ok"], r["via"]) for r in udf.runs(x["id"])] == [("ann", 1, "studio")]
    got["say"] = [{"error": "boom", "log": ""}]
    assert go(udf.run(U, "w", x, "discount", {}))["error"] == "boom" and udf.runs(x["id"])[0]["ok"] == 0
    async def slow(user, sql, **k):                       # the runner ends the call while a query runs
        await asyncio.sleep(5)
    monkeypatch.setattr(svc, "run_sql", slow)
    got["say"], got["late"] = [{"sql": "SELECT 1"}], {"error": "It took longer than 120 seconds.", "log": ""}
    out = go(udf.run(U, "w", x, "discount", {}))
    assert "longer than 120" in out["error"] and "may have finished" in out["error"] and "longer" in udf.runs(x["id"])[0]["error"]
    got["say"], got["late"] = [], None
    with pytest.raises(ApiError, match="stopped"):
        go(udf.run(U, "w", x, "discount", {}))
    for f, a in (("nope", {}), ("discount", []), ("discount", {"x": "y" * 2_000_000})):
        with pytest.raises(ApiError):
            run(udf.run(U, "w", x, f, a))
    assert not udf._mine and udf._all._value == 3
