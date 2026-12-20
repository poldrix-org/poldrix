import json

import pytest

from app import alerts, bundle, db, mailer, pipelines as pl, triggers
from app.auth import User
from app.services import ApiError
from support import repo_path

U = User(sid="", sub="u", username="u", name="", token="")


@pytest.fixture
def ws():
    pl.init(); triggers.init(); alerts.init(); mailer.init()
    from app import subs
    subs.init()
    db.x("delete from pipelines")
    return lambda name, steps, params=(): pl.create("w", name, steps, "", U, {"parameters": [{"name": p, "default": ""} for p in params]})


SET = {"kind": "set", "variable": "x", "value": "1"}
call = lambda i, **p: {"kind": "pipeline", "target": str(i), **({"parameters": json.dumps(p)} if p else {})}


def test_run_pipeline_rules(ws):
    a = ws("a", [SET], ["region"])
    b = ws("b", [call(a, region="{{ run_date }}")])
    ws("loop", [{"kind": "foreach", "items": "['x']", "inner": json.dumps([call(a, region="{{ item }}")])}])
    for bad, msg in (([call(999)], "pick a pipeline"), ([call("x")], "pick a pipeline"), ([call(a, nope="1")], "Unknown parameter")):
        with pytest.raises(ApiError, match=msg):
            ws("bad", bad)
    with pytest.raises(ApiError, match="circle"):
        pl.update("w", a, "a", [call(b)], "")
    with pytest.raises(ApiError, match="circle"):
        pl.update("w", a, "a", [call(a)], "")
    assert pl.callers("w", a) == ["b", "loop"] and set(pl.reachable("w", [call(b)])) == {a, b}
    al = ws("alert", [{"kind": "alert", "lakehouse": "l", "sql": "SELECT 1", "source_url": "https://x/"}])
    with pytest.raises(ApiError, match="can't be run as a step"):
        ws("bad", [call(al)])
    last = a
    for k in range(5):
        last = ws(f"d{k}", [call(last)])
    with pytest.raises(ApiError, match="deep"):
        ws("too deep", [call(last)])
    assert pl.step_summary(call(a))[0] == "Run a" and pl.step_summary(call(987))[0] == "Run a deleted pipeline"


def test_what_a_run_gets_for_a_child(ws, monkeypatch):
    a = ws("a", [SET, {"kind": "wait", "value": "1"}], ["region"])
    b = ws("b", [call(a)])
    other = ws("other", [SET])
    got = pl.child_for_run("w", pl.launch_steps(pl.get("w", b)["steps"]), a, {"region": "EU"})
    assert got["name"] == "a" and got["params"] == {"region": "EU"} and [s["kind"] for s in got["steps"]] == ["set", "wait"]
    for i in (other, 999, b):
        with pytest.raises(ApiError, match="no step that runs"):
            pl.child_for_run("w", pl.launch_steps(pl.get("w", b)["steps"]), i, {})
    with pytest.raises(ApiError, match="no step that runs"):
        pl.child_for_run("v", pl.launch_steps(pl.get("w", b)["steps"]), a, {})


def test_until(ws):
    inner = json.dumps([{"kind": "web", "name": "check", "method": "GET", "source_url": "https://x/{{ index }}"}])
    ok = {"kind": "until", "name": "u", "inner": inner, "condition": "steps.check.status == 200 and index > 1", "tries": "3", "value": "5"}
    pl.validate("w", [dict(ok), {"kind": "set", "variable": "v", "value": "{{ steps.u.tries }}"}], "", {})
    for bad, msg in (({"condition": ""}, "need a condition"), ({"tries": "0"}, "tries 1 to 100"), ({"tries": "x"}, "tries"), ({"value": "9999"}, "seconds"),
                     ({"inner": "[]"}, "at least one"), ({"condition": "steps.nope.value"}, "isn't a step before"),
                     ({"inner": json.dumps([{"kind": "web", "name": "check", "source_url": "https://x/{{ item }}"}])}, "item and index"),
                     ({"inner": json.dumps([dict(ok)])}, "can't be used inside")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [{**ok, **bad}], "", {})
    with pytest.raises(ApiError, match="isn't a step before"):
        pl.validate("w", [dict(ok), {"kind": "set", "variable": "v", "value": "{{ steps.check.status }}"}], "", {})
    assert len(list(pl.all_steps([ok]))) == 2


def test_switch(ws):
    sw = {"kind": "switch", "name": "s", "condition": "run_date", "cases": "EU, US"}
    after = lambda on: {**SET, "after": json.dumps([{"step": "s", "on": on}])}
    steps = [dict(sw), {**after("case:EU"), "name": "a"}, {**after("default"), "name": "b"}]
    pl.validate("w", steps, "", {})
    assert steps[0]["cases"] == '["EU", "US"]' and pl.layout(steps) == [[1], [2, 3]]
    for on in ("case:NL", "true", "case:", "whatever"):
        with pytest.raises(ApiError):
            pl.validate("w", [dict(sw), after(on)], "", {})
    with pytest.raises(ApiError):
        pl.validate("w", [{**SET, "name": "s"}, after("default")], "", {})
    for cases in ("", "a,a", "default", "a:b", ",".join(map(str, range(21)))):
        with pytest.raises(ApiError, match="Switch"):
            pl.validate("w", [{**sw, "cases": cases}], "", {})


def test_bundles_name_the_pipelines_they_run(ws):
    a = ws("a", [SET])
    b = ws("b", [call(a), {"kind": "foreach", "items": "['x']", "inner": json.dumps([call(a)])}])
    steps = bundle._named_actions("w", pl.get("w", b)["steps"])
    assert bundle._called(steps) == ["a", "a"]
    ps = [{"name": "b", "steps": steps}, {"name": "a", "steps": [SET]}, {"name": "c", "steps": [{"kind": "pipeline", "target": "name:b"}]}]
    assert [p["name"] for p in bundle._callees_first(ps)] == ["a", "b", "c"]


def test_views_render(ws):
    from app.main import tpl
    a = ws("a", [SET])
    inner = json.dumps([{"kind": "wait", "name": "w", "value": "1"}])
    html = "".join(tpl.env.from_string('{% from "_canvas.html" import step_view with context %}{{ step_view(s, "w") }}').render(s=s) for s in (
        call(a), {"kind": "until", "inner": inner, "condition": "index > 1"}, {"kind": "switch", "condition": "x", "cases": '["EU"]'}))
    assert "inside this run" in html and "Until" in html and "<code>EU</code>" in html and "Up to 10 times" in html


def test_for_each_side_by_side(monkeypatch):
    web = [{"kind": "wait", "name": "w", "value": "1"}]
    each = lambda inner=web, **k: {"kind": "foreach", "name": "e", "items": "[1, 2]", "inner": json.dumps(inner), **k}
    for v in ("", "1", "2", "4"):
        pl.validate("w", [each(at_once=v)], "", {})
    for v in ("0", "5", "x", "22"):
        with pytest.raises(ApiError, match="1 to 4"):
            pl.validate("w", [each(at_once=v)], "", {})
    sets = [{"kind": "set", "name": "s", "variable": "v", "value": "1"}]
    pl.validate("w", [each(sets)], "", {})
    with pytest.raises(ApiError, match="not with Set variable"):
        pl.validate("w", [each(sets, at_once="2")], "", {})
    assert pl.launch_steps([each(at_once="3")])[0]["at_once"] == "3"


def test_incremental_copy(monkeypatch):
    c = lambda **k: {"kind": "copy", "lakehouse": "lh", "connection": "crm", "sql": "SELECT * FROM t", "target": "b.t", "mode": "append", "watermark": "updated_at", **k}
    from app import connections
    monkeypatch.setattr(connections, "get", lambda *a, **k: {"kind": "postgres", "name": "crm"})
    pl._validate_rendered("w", [c()], None)
    pl._validate_rendered("w", [c(mode="upsert", keys="id")], None)
    for bad, msg in ((c(mode="overwrite"), "not replace"), (c(watermark="a; drop"), "one column"), (c(connection="", source_url="https://x/a.csv"), "from a database")):
        with pytest.raises(ApiError, match=msg):
            pl._validate_rendered("w", [bad], None)
    import ast
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()
    fn = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name in ("_since_sql", "_quoted", "_mssql_since")]
    ns = {}
    exec(compile(ast.Module(body=fn, type_ignores=[]), "m", "exec"), ns)
    assert ns["_since_sql"]("postgres", "SELECT * FROM t WHERE a LIKE 'x%';", 'up"d', False) == \
        """SELECT * FROM (SELECT * FROM t WHERE a LIKE 'x%%'\n) AS _src WHERE _src."up""d" > %s"""
    assert ns["_since_sql"]("mssql", "SELECT 1", "a]b", False).endswith("_src.[a]]b] > %s") and ns["_quoted"]("mssql", "dbo", "t") == "[dbo].[t]"
    from app.connections import mssql_error
    noise = "DB-Lib error message 20018, severity 14:\nGeneral SQL Server error: Check messages from the SQL Server\n"
    assert mssql_error(Exception(18456, ("Login failed for user 'x'." + noise).encode())) == "Login failed for user 'x'." and mssql_error(Exception(18456, noise.encode())).startswith("Login failed")
    assert mssql_error(Exception((18456, noise.encode()))).startswith("Login failed:")
    assert mssql_error(Exception(207, b"Invalid column name 'nope'.DB-Lib error message 20018, severity 16:\n")) == "Invalid column name 'nope'." and mssql_error(Exception(999, b"")) == "SQL Server error 999."
    import datetime as dt
    at, since = dt.datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=dt.timezone.utc), ns["_mssql_since"]
    assert since(at, "datetime2(7)", False) == ("CONVERT(datetime2(7), %s, 126)", "2026-01-02T03:04:05.1234569") and since(at, "datetime2(7)", True)[1] == "2026-01-02T03:04:05.123456"
    assert since(at, "datetime", False) == ("CONVERT(datetime, %s, 126)", "2026-01-02T03:04:05.123") and since(at, "datetimeoffset(7)", False)[1] == "2026-01-02T03:04:05.1234569+00:00"
    assert since(at, "datetime2(3)", False)[1].endswith(".123456") and since(dt.date(2026, 1, 2), "date", False) == ("CONVERT(date, %s, 126)", "2026-01-02") and since(5, "int", False) == ("%s", 5)
    assert ns["_since_sql"]("mysql", "SELECT 1", "u", True).endswith("_src.`u` >= %s")


def test_deleted_rows(monkeypatch):
    c = lambda **k: {"kind": "copy", "lakehouse": "lh", "connection": "crm", "sql": "SELECT * FROM t", "target": "b.t", "mode": "upsert", "keys": "id", "deleted": "delete", **k}
    from app import connections
    monkeypatch.setattr(connections, "get", lambda *a, **k: {"kind": "postgres", "name": "crm"})
    for ok in (c(), c(deleted="mark", watermark="at"), c(deleted="")):
        pl._validate_rendered("w", [ok], None)
    for bad, msg in ((c(deleted="x"), "delete, mark"), (c(mode="append"), "upsert"), (c(connection="", source_url="https://x/a.csv"), "from a database")):
        with pytest.raises(ApiError, match=msg):
            pl._validate_rendered("w", [bad], None)
    assert pl.launch_steps([c()])[0]["deleted"] == "delete"
    import ast
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()
    fns = [n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name in ("_sql_q", "_gone_sql")]
    ns = {}
    exec(compile(ast.Module(body=fns, type_ignores=[]), "m", "exec"), ns)
    g = ns["_gone_sql"]
    assert g("t1", "k1", [("id", "bigint", "integer"), ("x", "varchar", "varchar")], "delete") == [
        'MERGE INTO t1 t USING (SELECT DISTINCT o."id", o."x" FROM t1 o LEFT JOIN k1 k ON o."id" = CAST(k."id" AS bigint) AND o."x" = k."x" WHERE k."id" IS NULL) s '
        'ON t."id" = s."id" AND t."x" = s."x" WHEN MATCHED THEN DELETE']
    mark, back = g("t1", "k1", [("id", "bigint", "bigint")], "mark")
    assert "o.deleted_at IS NULL" in mark and mark.endswith("SET deleted_at = current_timestamp") and back.endswith("SET deleted_at = NULL") and "IS NOT NULL" in back


def test_a_copy_in_a_loop_keeps_its_settings():
    import json
    from app import pipelines as p
    x = p._inner_clean({"inner": json.dumps([{"kind": "copy", "mode": "upsert", "deleted": "delete", "watermark": "updated_at"}])}, 1, "step 1")[0]
    assert x["deleted"] == "delete" and x["watermark"] == "updated_at"


def test_delete_and_eventhouse_steps(ws):
    d = lambda what, **k: {"kind": "delete", "lakehouse": "l", "source_url": what, **k}      # noqa: E731
    for ok in ("Files/a/", "Files/a/b.csv", "Files/in/*.csv", "Files/a b/2026-*.json", "dbo.orders", "Files/{{ run_date }}/", "Files/in/{{ steps.x.value }}.csv"):
        ws("ok " + ok, [{"kind": "set", "variable": "x", "value": "v", "name": "x"}, d(ok)])
    for bad in ("", "Files/", "Files", "Files//", "Files/a//", "Files/a//b", "Files/../x", "Files/a/../", "Files/./", "Files/*", "Files/**", "Files/a/*", "Files/a/?", "/etc", "a.b.c", "system.x", "information_schema.tables", "Files/a*/b/", "dbo.*", "Files/a\x00b"):
        with pytest.raises(ApiError):
            ws("bad", [d(bad)])
    ws("days", [d("Files/a/", value="30")])
    for bad in ("x", "-1", "99999"):
        with pytest.raises(ApiError, match="days"):
            ws("bad", [d("Files/a/", value=bad)])
    with pytest.raises(ApiError, match="Files only"):
        ws("bad", [d("dbo.orders", value="3")])
    with pytest.raises(ApiError, match="lakehouse"):
        ws("bad", [{"kind": "delete", "source_url": "Files/a/"}])
    ws("eh", [{"kind": "eventhouse", "sql": "SELECT 1"}])
    with pytest.raises(ApiError, match="statement"):
        ws("bad", [{"kind": "eventhouse", "sql": " "}])
    ws("inner", [{"kind": "foreach", "items": "['x']", "inner": json.dumps([d("Files/{{ item }}/a.csv"), {"kind": "eventhouse", "sql": "SELECT 1"}])}])
    assert pl.step_summary(d("Files/a/"))[0] == "Delete Files/a/" and pl.step_summary(d("dbo.o"))[0] == "Empty dbo.o"


def test_deleting_files(monkeypatch):
    import asyncio
    import datetime as dt
    from app import lakefiles as lf, objstore, shortcuts, services as svc
    now, old = dt.datetime.now(dt.timezone.utc), dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=40)
    have = {"k/Files/in/a.csv": old, "k/Files/in/b.csv": now, "k/Files/in/c.json": now, "k/Files/in/sub/d.csv": now, "k/Files/inbox/e.csv": now}
    gone = []

    async def each(prefix, delimiter="", bucket=None):
        for k, t in sorted(have.items()):
            if k.startswith(prefix) and not (delimiter and delimiter in k[len(prefix):]):
                yield {"key": k, "size": 1, "modified": t}

    async def delete(key, bucket=None):
        gone.append(key)
    sc = []
    monkeypatch.setattr(lf, "_files_key", lambda pid, cat, path="": f"k/Files/{path}")
    monkeypatch.setattr(objstore, "each", each)
    monkeypatch.setattr(objstore, "delete", delete)
    monkeypatch.setattr(shortcuts, "list_for", lambda c, kind=None: [{"path": p} for p in sc])

    def go(what, days=0):
        gone.clear()
        n = asyncio.run(lf.delete_step(U, "p", "l", what, days))
        assert n == len(gone)
        return sorted(k[8:] for k in gone)
    assert go("Files/in/*.csv") == ["in/a.csv", "in/b.csv"] and go("Files/in/a.csv") == ["in/a.csv"] and go("Files/in/nope.csv") == []
    assert go("Files/in/") == ["in/a.csv", "in/b.csv", "in/c.json", "in/sub/d.csv"] and go("Files/in/", 30) == ["in/a.csv"]
    for s in ("in", "in/sub", "in/a.csv"):
        sc[:] = [s]
        with pytest.raises(ApiError, match="shortcut"):
            go("Files/in/")
    sc.clear()
    have["k/Files/in/a.csv.bak"] = old
    have["k/Files/in/z[1].csv"] = now
    assert go("Files/in/a.csv") == ["in/a.csv"] and go("Files/in/z[1].*") == ["in/z[1].csv"] and go("Files/in/a.csv", 30) == ["in/a.csv"] and go("Files/in/b.csv", 30) == []
    for i in range(50):
        have[f"k/Files/in/0{i:03}.txt"] = now                              # (many before it in the listing)
    monkeypatch.setattr(lf, "MAX_DELETE", 2)
    assert go("Files/in/z[1].csv") == ["in/z[1].csv"] and go("Files/in/", 30) == ["in/a.csv", "in/a.csv.bak"]
    with pytest.raises(ApiError, match="Files only"):
        go("dbo.orders", 30)
    with pytest.raises(ApiError, match="Nothing is deleted"):
        go("Files/in/")
    assert gone == []

    async def sql(user, q, catalog=None):
        assert q == 'DELETE FROM "dbo"."orders"' and catalog == "l"
        return ["rows"], [[7]]
    monkeypatch.setattr(svc, "run_sql", sql)
    assert asyncio.run(lf.delete_step(U, "p", "l", "dbo.orders")) == 7
