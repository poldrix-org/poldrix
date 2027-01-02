"""The private data policy follows what a result is made of: a view (SECURITY INVOKER or not), a table shortcut or a data
product's view over a private column is checked as reading that column of its table, with that table's masks; and the tools
that hand out rows (describe_table's first rows, quality_failing_rows, query_semantic_model) are checked like downloads."""
import asyncio
import json

import pytest

from app import audit, datagov, db, dlp, lakefiles, mcp_server as m, nbstore, privatedata, productviews, quality, semantic, services as svc
from app.auth import User
from app.services import ApiError

run = asyncio.run


def view(catalog, schema, name, sql, cols, default_schema=""):
    db.x("insert or replace into view_defs values (?,?,?,?,?,?,?,?,?)", catalog, schema, name, "uuid", sql, "", default_schema or schema,
         json.dumps([[c, "varchar"] for c in cols]), 0)


@pytest.fixture
def setup(monkeypatch):
    db.init(); dlp.init(); privatedata.init(); datagov.init(); productviews.init(); quality.init()
    from app import shortcuts, tablesecurity
    tablesecurity.init(); shortcuts.init()
    for t in ("dlp_policy", "private_columns", "table_security", "view_defs", "shortcuts"):
        db.x(f"delete from {t}")
    for col, kind in (("email", "email"), ("phone", "phone")):
        db.x("insert into private_columns values (?,?,?,?,?,?,?,?)", "lh", "crm", "people", col, kind, 0.9, "", 0)
    monkeypatch.setattr(datagov, "table_domain", lambda pid, ref: None)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh": "p", "lh2": "q", "sub": "s"}.get(c))
    monkeypatch.setattr(privatedata, "tables_with", lambda pid: {"lh.crm.people": ["email", "phone"]} if pid == "p" else {})
    # crm.v: a view (Studio makes them SECURITY INVOKER) renaming the email; gold.vv a view of it; crm.vs: SELECT *
    view("lh", "crm", "v", "SELECT id, name, email AS contact, 'nl' AS country FROM crm.people", ["id", "name", "contact", "country"])
    view("lh", "gold", "vv", "SELECT c.contact AS mail, c.id FROM lh.crm.v c", ["mail", "id"])
    view("lh", "crm", "vs", "SELECT * FROM crm.people WHERE id > 0", ["id", "name", "email", "phone"])
    # a table shortcut in another workspace's lakehouse, reading crm.people
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "lh2", "table", "sales.people", json.dumps({"table": "lh.crm.people"}), "x", 0)
    yield


def blocked(sql, catalog="lh", **k):
    with pytest.raises(ApiError, match="private data policy") as e:
        dlp.check_download(lakefiles.project_of(catalog), sql, catalog, "dbo", **k)
    return str(e.value)


def test_views_and_shortcuts_are_checked_as_the_table_underneath(setup):
    dlp.set_level("platform", "block", "x")
    assert "crm.people: email" in blocked("SELECT email FROM crm.people")                     # (by name, as before)
    said = blocked("SELECT contact FROM crm.v")
    assert "crm.people: email" in said and "read through crm.v" in said
    blocked("SELECT * FROM crm.v")
    blocked("SELECT x.id FROM crm.v x WHERE x.contact LIKE '%@x.example.net'")                         # (a filter tells about it too)
    blocked("SELECT mail FROM gold.vv")                                                       # (a view of a view)
    blocked("SELECT email FROM crm.vs")                                                       # (through a *: the same name)
    blocked("SELECT * FROM crm.vs")
    assert "read through sales.people" in blocked("SELECT * FROM sales.people", "lh2")        # (a table shortcut)
    blocked("SELECT phone FROM lh2.sales.people", "")
    for sql in ("SELECT id, name, country FROM crm.v", "SELECT id FROM gold.vv", "SELECT name FROM crm.vs", "SELECT count(*) FROM crm.v"):
        assert dlp.check_download("p", sql, "lh") == "", sql
    assert dlp.check_download("q", "SELECT name FROM sales.people", "lh2") == ""
    dlp.set_level("platform", "warn", "x")
    assert "read through crm.v" in dlp.check_download("p", "SELECT contact FROM crm.v", "lh")


def test_a_data_products_view_is_checked_with_the_products_masks(setup, monkeypatch):
    from app import products, productsubs
    p = {"id": 1, "slug": "c360", "catalog": "lh", "name": "C360"}
    monkeypatch.setattr(products, "all_products", lambda: [p])
    monkeypatch.setattr(productsubs, "version_of", lambda p, major, minor: {"tables": [{"schema": "crm", "table": "people", "columns": [["id"], ["email"]]}]})
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, resolved) values (?,?,?,?,?,?)", "p", "lh", "crm", "people",
         json.dumps({"rows": [], "columns": [], "model": {"product": "C360", "columns": [{"column": "email", "mask": "email", "except": [], "rule": "r"}]}}),
         json.dumps({"exempt": ["writer"], "users": {"bob": {"rows": [], "masks": {"email": "x"}}}, "default": {"rows": [], "masks": {}}}))
    dlp.set_level("platform", "block", "x")
    said = blocked("SELECT * FROM product_c360.people__v1_0", "sub", sub="oidc~writer")       # (somebody who sees it raw)
    assert "crm.people: email" in said and "product_c360.people__v1_0" in said and "phone" not in said   # (the version leaves the phone out)
    assert dlp.check_download("s", "SELECT * FROM product_c360.people__v1_0", "sub", sub="bob") == ""     # (the product's mask holds for bob)
    assert dlp.check_download("s", "SELECT id FROM product_c360.people__v1_0", "sub", sub="oidc~writer") == ""
    blocked("SELECT email FROM crm.people", sub="bob")                                        # (the table itself: the product's masks don't count)
    # a subscription's view Studio noted (remember_views) but whose version it can't find: still its product's table
    monkeypatch.setattr(products, "all_products", lambda: [])
    view("sub", "product_c360", "people__v1_0", 'SELECT "id", "email" FROM "lh"."crm"."people"', ["id", "email"])
    blocked("SELECT email FROM product_c360.people__v1_0", "sub", sub="oidc~writer")
    assert dlp.check_download("s", "SELECT email FROM product_c360.people__v1_0", "sub", sub="bob") == ""


def test_a_mask_that_holds_for_the_caller_lets_the_view_through(setup):
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, resolved) values (?,?,?,?,?,?)", "p", "lh", "crm", "people",
         json.dumps({"rows": [], "columns": [{"column": "email", "mask": "redact", "except": ["oidc~ann"]}, {"column": "phone", "mask": "last4", "except": []}]}),
         json.dumps({"exempt": ["writer"], "users": {"ann": {"rows": [], "masks": {"phone": "x"}}, "bob": {"rows": [], "masks": {"email": "x", "phone": "x"}}},
                     "default": {"rows": [], "masks": {"email": "x", "phone": "x"}}}))
    dlp.set_level("platform", "block", "x")
    for sql, cat in (("SELECT * FROM crm.vs", "lh"), ("SELECT mail FROM gold.vv", "lh"), ("SELECT * FROM sales.people", "lh2")):
        assert dlp.check_download(lakefiles.project_of(cat), sql, cat, sub="bob") == "", sql   # (masked for bob)
        blocked(sql, cat, sub="ann")                                                          # (ann sees the email raw)
        blocked(sql, cat, sub="oidc~writer")                                                  # (a writer sees all of it raw)
    assert dlp.check_download("p", "SELECT phone FROM crm.vs", "lh", sub="ann") == ""


def test_the_stricter_policy_of_the_view_or_its_table_holds(setup, monkeypatch):
    monkeypatch.setattr(datagov, "table_domain", lambda pid, ref: {"id": 9} if ref == "table:lh.gold.vv" else None)
    dlp.set_level("domain:9", "block", "x")
    blocked("SELECT mail FROM gold.vv")                                                       # (the view's domain blocks)
    assert dlp.check_download("p", "SELECT email FROM crm.people", "lh") == ""               # (the table's doesn't)


def test_a_view_that_cant_be_followed_counts_as_its_workspaces_private_tables(setup):
    view("lh", "crm", "odd", "SELECT * FROM TABLE(exclude_columns(input => TABLE(crm.people), columns => DESCRIPTOR(name)))", ["id"])
    view("lh", "crm", "broken", "SELECT FROM WHERE ((", ["id"])
    dlp.set_level("platform", "block", "x")
    for sql in ("SELECT id FROM crm.odd", "SELECT id FROM crm.broken"):
        blocked(sql)
    view("lh", "crm", "loop", "SELECT id FROM crm.loop", ["id"])                              # (a loop: followed so deep, then can't be told)
    blocked("SELECT id FROM crm.loop")
    db.x("delete from private_columns")
    assert dlp.check_download("p", "SELECT id FROM crm.odd", "lh") == ""                     # (no private data: nothing to stop)


def test_views_are_looked_up_in_the_catalog_before_a_download(setup, monkeypatch):
    # a view made a moment ago in SQL isn't in Studio's records yet: check_download_now asks the catalog first
    loaded = []

    async def load(catalog, schema, name, ops=None):
        loaded.append((catalog, schema, name))
        if (catalog, schema, name) == ("lh", "crm", "fresh"):
            view("lh", "crm", "fresh", "SELECT email AS e FROM crm.people", ["e"])
            return True
        return False

    async def ops():
        return "ops"
    monkeypatch.setattr(productviews, "load", load)
    monkeypatch.setattr(productviews, "_wh", lambda c: "wh" if c in ("lh", "lh2") else None)
    monkeypatch.setattr(svc, "_ops", ops)
    assert run(dlp.check_download_now("p", "SELECT e FROM crm.fresh", "lh")) == "" and loaded == []    # (no policy on: nothing asked)
    dlp.set_level("platform", "block", "x")
    with pytest.raises(ApiError, match="read through crm.fresh"):
        run(dlp.check_download_now("p", "SELECT e FROM crm.fresh", "lh"))
    assert ("lh", "crm", "fresh") in loaded and ("lh", "crm", "people") in loaded
    loaded.clear()
    assert run(dlp.check_download_now("q", "SELECT name FROM sales.people", "lh2")) == "" and loaded == [("lh", "crm", "people")]  # (a shortcut: its source)

    async def down(*a, **k):
        raise ApiError("GET /wh/namespaces: 503")
    monkeypatch.setattr(productviews, "load", down)                     # (the catalog can't say: as if it couldn't be told)
    with pytest.raises(ApiError, match="private data policy"):
        run(dlp.check_download_now("p", "SELECT id FROM crm.anything", "lh"))


# ── the tools that hand out rows ─────────────────────────────────────────
U = User(sid="", sub="oidc~writer", username="ann", name="", token="t")


@pytest.fixture
def tools(setup, monkeypatch):
    from app import tenant
    tenant.init(); db.x("delete from tenant_settings")
    async def access(user, pid):
        return True, True

    async def describe(user, *a):
        return [{"name": "id", "type": "bigint"}, {"name": "email", "type": "varchar"}]
    ran = []

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        ran.append(sql)
        return ["id", "email"], [(1, "a@b.example.net")]

    async def learn(sql, catalog, schema="dbo"):
        return True
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "describe", describe)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(dlp, "learn", learn)
    monkeypatch.setattr(m, "me", lambda: U)
    seen = []
    monkeypatch.setattr(audit, "record", lambda *a, **k: seen.append(a[3]))
    yield ran, seen


def test_describe_table_withholds_its_first_rows(tools):
    ran, seen = tools
    assert run(m.describe_table("lh", "crm", "people"))["preview"]["rows"] == [[1, "a@b.example.net"]]
    dlp.set_level("platform", "block", "x")
    ran.clear()
    for schema, table in (("crm", "people"), ("crm", "v")):
        r = run(m.describe_table("lh", schema, table))
        assert r["columns"] and "preview" not in r and "private data policy" in r["preview_withheld"] and "crm.people: email" in r["preview_withheld"]
    assert ran == []                                                                          # (not even read)
    dlp.set_level("platform", "warn", "x")
    r = run(m.describe_table("lh", "crm", "v"))
    assert r["preview"]["rows"] and "read through crm.v" in r["warning"] and seen[-1] == "Read unmasked private data"


def test_quality_failing_rows_are_withheld(tools):
    ran, seen = tools
    t = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values (?,?,?,?)", "p", "lh", "crm", "people")
    cid = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,?,?,?,?)", t, "not_null", json.dumps(["email"]), "{}", "warn")
    try:
        assert run(m.quality_failing_rows("lh", cid))["rows"] == [["1", "a@b.example.net"]]
        dlp.set_level("platform", "block", "x")
        ran.clear()
        r = run(m.quality_failing_rows("lh", cid))
        assert r["rows"] == [] and "private data policy" in r["rows_withheld"] and r["check"] and ran == []
        dlp.set_level("platform", "warn", "x")
        r = run(m.quality_failing_rows("lh", cid))
        assert r["rows"] and "aren't masked" in r["warning"] and seen[-1] == "Read unmasked private data"
        assert run(quality.failing_rows(U, "p", cid))["rows"]                                  # (on screen, in Studio: not a download)
    finally:
        db.x("delete from quality_checks where id=?", cid); db.x("delete from quality_tables where id=?", t)


def test_query_semantic_model_follows_the_policy(tools, monkeypatch):
    ran, seen = tools
    x = {"id": 1, "name": "sm_people", "definition": {"tables": [{"name": "people", "table": "lh.crm.v"}], "measures": []}}

    async def ws(ref):
        return {"project-id": "p"}

    async def compile(user, x, measures, by, *a):
        return f"SELECT {', '.join(by)}, count(*) AS n FROM lh.crm.v GROUP BY {', '.join(by)}"
    monkeypatch.setattr(m, "_ws", ws)
    monkeypatch.setattr(m, "_model", lambda pid, model, shared=False: x)
    monkeypatch.setattr(semantic, "compile", compile)
    assert run(m.query_semantic_model("Sales", "sm_people", ["n"], ["contact"]))["rows"]
    dlp.set_level("platform", "block", "x")
    ran.clear()
    with pytest.raises(ApiError, match="private data policy"):                             # (MCP and REST say it as the tool's error)
        run(m.query_semantic_model("Sales", "sm_people", ["n"], ["contact"]))
    assert ran == []
    assert run(m.query_semantic_model("Sales", "sm_people", ["n"], ["name"]))["rows"]
    dlp.set_level("platform", "warn", "x")
    assert "aren't masked" in run(m.query_semantic_model("Sales", "sm_people", ["n"], ["contact"]))["warning"] and seen[-1] == "Read unmasked private data"


def test_preview_quality_check_withholds_its_failing_rows(tools, monkeypatch):
    ran, seen = tools

    async def validate(user, pid, catalog, schema, table, checks):
        return {"id": "bigint", "email": "varchar"}

    async def measure_one(user, pid, t, c, types, last=None):
        return {"ok": False, "pct": 90.0, "text": "9 of 10", "in_scope": 10, "passed": 9}
    monkeypatch.setattr(quality, "validate", validate)
    monkeypatch.setattr(quality, "measure_one", measure_one)
    check = {"kind": "not_null", "columns": ["email"]}
    assert run(m.preview_quality_check("lh", "crm", "people", check))["failing_rows"]["rows"]
    dlp.set_level("platform", "block", "x")
    ran.clear()
    r = run(m.preview_quality_check("lh", "crm", "people", check))
    assert r["failing_rows"]["rows"] == [] and "private data policy" in r["failing_rows"]["withheld"] and r["pct"] == 90.0 and ran == []
    assert run(quality.preview(U, "p", "lh", "crm", "people", check))["failing_rows"]["rows"]      # (on screen, in Studio)


def test_a_views_columns_are_followed_as_sqlglot_does_one_by_one():
    import time

    import sqlglot
    from sqlglot import exp
    from sqlglot.lineage import lineage
    from app import dlp
    views = ["select a.x as p, b.y + a.z as q, 1 as r, upper(s) s from lh.s.a a join lh.s.b b on a.id = b.id",
             "with c as (select x, y * 2 as y2 from lh.s.a), d as (select * from c) select d.x p, c.y2 q, (select max(z) from lh.s.b) as r, d.y2 as s from c, d",
             "select x as p, y as q, 'a' as r, z as s from lh.s.a union all select u, v, w, 'b' from lh.s.b",
             "select * from (select x p, y q, z r from lh.s.a) t", "select t.*, x + 1 as q from lh.s.a t", "select row_number() over (partition by x order by y) p, count(*) q from lh.s.a group by z"]
    for sql in views:
        for col in ("p", "q", "r", "s"):
            try:
                n = lineage(col, sql, None, dialect="trino")
                leaves = [x for x in n.walk() if not x.downstream]
                want = {x.name.rsplit(".", 1)[-1].strip('"').lower() for x in leaves} if all(isinstance(x.expression, exp.Table) for x in leaves) else None
            except sqlglot.errors.SqlglotError:
                want = None
            got = dlp._view_reads({"sql": sql, "catalog": "lh", "schema_name": "s", "columns": []}, {col})
            if want is not None:
                assert got and all(v == want for _, v in got), (sql, col, want, got)
    many = "select " + ", ".join(f"t.c{i} as x{i}" for i in range(600)) + " from lh.s.t t"
    t = time.process_time()
    got = dlp._view_reads({"sql": many, "catalog": "lh", "schema_name": "s", "columns": [[f"x{i}", "int"] for i in range(600)]}, {f"x{i}" for i in range(600)})
    assert got[0][1] == {f"c{i}" for i in range(600)} and time.process_time() - t < 5


def test_the_values_a_check_is_sliced_by_follow_the_policy(tools, monkeypatch):
    from app import qualityexplain

    async def validate(user, pid, catalog, schema, table, checks):
        return {"id": "integer", "email": "varchar"}

    async def measure(*a):
        return {"ok": True, "pct": 100.0, "text": "all", "slices": [{"slice": "a@b.example.net", "in_scope": 1, "pct": 100.0}]}

    async def segments(user, c, types):
        return [{"column": "email", "value": "a@b.example.net", "share_bad": 90.0, "share_all": 1.0, "pct": 5.0}]
    monkeypatch.setattr(quality, "validate", validate)
    monkeypatch.setattr(quality, "measure_one", measure)
    check = {"kind": "not_null", "columns": ["id"], "slice": "email"}
    assert run(m.preview_quality_check("lh", "crm", "people", check))["slices"]
    t = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values (?,?,?,?)", "p", "lh", "crm", "people")
    cid = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,?,?,?,?)", t, "not_null", json.dumps(["id"]), "{}", "warn")
    monkeypatch.setattr(qualityexplain, "segments", segments)

    async def none(*a):
        return []
    monkeypatch.setattr(svc, "my_workspaces", none)
    monkeypatch.setattr(qualityexplain, "_downstream", none)
    try:
        assert "a@b" in json.dumps(run(m.explain_quality_failure("lh", cid)), default=str)
        dlp.set_level("platform", "block", "x")
        r = run(m.preview_quality_check("lh", "crm", "people", check))
        assert r["slices"] == [] and "private data policy" in r["slices_withheld"] and r["found"] == "all"
        ratio = {"kind": "ratio", "sql": "SELECT email AS slice, count(*) AS total, count(id) AS passed FROM lh.crm.people GROUP BY email"}
        assert run(m.preview_quality_check("lh", "crm", "people", ratio))["slices"] == []
        r = run(m.explain_quality_failure("lh", cid))
        assert r["segments"] == [] and "a@b" not in json.dumps(r, default=str) and "private data policy" in str(r["lines"])
    finally:
        db.x("delete from quality_checks where id=?", cid); db.x("delete from quality_tables where id=?", t)


def test_dataflow_previews_and_anomalies_follow_the_policy(tools, monkeypatch):
    from app import anomalies, dataflows

    async def writer(ref):
        return {"project-id": "p"}

    async def source(*a):
        return [("id", "integer"), ("email", "varchar")], "SELECT id, email FROM lh.crm.people", "trino", None

    async def compile(*a):
        return "SELECT id, email FROM lh.crm.people", [("id", "integer"), ("email", "varchar")]

    async def look(*a):
        ran.append("look")
        return {"bad": [], "moments": 0}
    ran, seen = tools
    monkeypatch.setattr(m, "_writer", writer)
    monkeypatch.setattr(dataflows, "source_columns", source)
    monkeypatch.setattr(dataflows, "_compile", compile)
    monkeypatch.setattr(dataflows.df, "validate", lambda spec: None)
    monkeypatch.setattr(anomalies, "clean", lambda d, cols: {**d, "type": "date", "gaps": True})
    monkeypatch.setattr(anomalies, "look", look)
    spec = {"source": {"kind": "table", "lakehouse": "lh", "table": "crm.people"}, "steps": []}
    odd = lambda: run(m.find_anomalies("lh", "crm.people", time="day", group="email"))     # noqa: E731
    assert "rows" in run(m.preview_dataflow("Sales", spec)) and "unusual" in odd()
    dlp.set_level("platform", "block", "x")
    ran.clear()
    for f in (lambda: run(m.preview_dataflow("Sales", spec)), odd):
        with pytest.raises(Exception, match="private data policy"):
            f()
    assert ran == []
    dlp.set_level("platform", "warn", "x")
    assert "aren't masked" in run(m.preview_dataflow("Sales", spec))["warning"] and "aren't masked" in odd()["warning"]
    assert seen[-1] == "Read unmasked private data"


def test_a_charts_first_rows_and_a_period_comparison_follow_the_policy(tools, monkeypatch):
    from app import history
    ran, seen = tools
    sql = "SELECT email FROM lh.crm.people"
    fresh = lambda: {"rows": 1, "sample": [{"email": "a@b.example.net"}], "error": None, "query": sql}     # noqa: E731

    async def diff(*a, **k):
        ran.append("diff")
        return {"examples": []}
    monkeypatch.setattr(history, "variance_diff", diff)
    move = lambda: run(m.compare_period_variance("lh", "crm", "people", "q1", ["email"], "id"))             # noqa: E731
    assert move() == {"examples": []}
    dlp.set_level("platform", "block", "x")
    for query in (sql, None):                                       # (None: the whole table counts)
        c = {**fresh(), "query": query}
        run(m._sample_leaves("p", c, "lh.crm.people", False))
        assert c["sample"] == [] and c["rows"] == 1 and "private data policy" in c["sample_withheld"] and "query" not in c
    c = fresh()
    run(m._sample_leaves("p", c, "~eventhouse.public.x", True))
    assert c["sample"] and "query" not in c
    ran.clear()
    with pytest.raises(Exception, match="private data policy"):
        move()
    assert ran == []
    dlp.set_level("platform", "warn", "x")
    c = fresh()
    run(m._sample_leaves("p", c, "lh.crm.people", False))
    assert c["sample"] and "aren't masked" in c["warning"] and "aren't masked" in move()["warning"]


def test_why_a_chart_failed_follows_the_policy(tools):
    check = lambda: {"error": "Cannot cast 'a@b.example.net' to DOUBLE", "query": "SELECT sum(cast(email AS double)) FROM lh.crm.people"}   # noqa: E731
    assert "a@b" in run(m._why_not("p", check(), "lh.crm.people", False))
    dlp.set_level("platform", "block", "x")
    assert "private data policy" in run(m._why_not("p", check(), "lh.crm.people", False))
    assert "a@b" not in run(m._why_not("p", {**check(), "query": None}, "lh.crm.people", False))
    assert "nope" in run(m._why_not("p", {"error": "Column 'nope' cannot be resolved", "query": "SELECT id FROM lh.crm.people"}, "lh.crm.people", False))


def test_a_value_is_left_out_whatever_letters_come_before():
    from app.quality import without_values
    assert "value-x" not in without_values("İ" * 30 + " Cannot cast 'sec' to value-x' to INT").split(" to INT")[0]
    assert without_values("line 1: cannot cast 'a@b' to DOUBLE (x)") == "line 1: Cannot cast a value to DOUBLE (x)"
