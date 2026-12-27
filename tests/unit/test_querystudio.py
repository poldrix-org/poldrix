"""Query Studio: the engine's new steps (SQL steps, written-out conditions and measures, one row per key in joins, steps
switched off, the rows after any step), the SQL helpers (format, profiles, a click as SQL, the plan) and the Visual view's
words and proposed changes. Queries are checked by running them on SQLite (transpiled), like test_dataflow.py."""
import json
import sqlite3

import pytest
import sqlglot

from app import dataflow as df, dataflows, sqltools, visualquery as vq
from app.services import ApiError

COLS = [("id", "integer"), ("region", "varchar"), ("amount", "double"), ("day", "date")]
ROWS = [(1, "north", 10.0, "2026-11-01"), (2, "south", 20.0, "2026-11-02"), (3, "north", None, "2026-11-03"), (4, "east", 40.0, "2026-11-03")]
REGIONS = [("north", "N. Holland"), ("south", "Limburg"), ("north", "N. Holland (old)")]     # (north twice: a join doubles it)


def con():
    c = sqlite3.connect(":memory:")
    c.execute("create table src (id integer, region text, amount real, day text)")
    c.executemany("insert into src values (?,?,?,?)", ROWS)
    c.execute("create table regions (code text, province text)")
    c.executemany("insert into regions values (?,?)", REGIONS)
    return c


def sql_cols_of(c):
    """A SQL step's columns, as the engine would say them (here: SQLite runs the query)."""
    seen = {}

    def look(key):
        return seen.get(key)
    return seen, look


def run(steps, upto=None, stats=None):
    c = con()
    other = lambda lh, t: [("code", "varchar"), ("province", "varchar")]   # noqa: E731
    seen = {}
    for _ in range(10):
        try:
            q, cols = df.compile({"steps": steps}, COLS, '"src"', other, upto, None, seen.get, stats)
            break
        except df.NeedColumns as e:
            sql = sqlglot.transpile(e.query.replace('"lh"."dim"."regions"', '"regions"'), read="trino", write="sqlite")[0]
            cur = c.execute(f"SELECT * FROM ({sql}) LIMIT 0")
            seen[e.key] = [(d[0], "") for d in cur.description]
    q = q.replace('"lh"."dim"."regions"', '"regions"')
    sql = sqlglot.transpile(q, read="trino", write="sqlite")[0]
    return [n for n, _ in cols], c.execute(sql).fetchall()


JOIN = {"op": "join", "kind": "left", "lakehouse": "lh", "table": "dim.regions", "on": [{"left": "region", "right": "code"}], "columns": ["province"]}


def test_a_sql_step_reads_the_step_before_as_input_and_is_kept_as_written():
    cols, rows = run([{"op": "filter", "conditions": [{"column": "amount", "compare": ">", "value": "5"}]},
                      {"op": "sql", "sql": "SELECT region, sum(amount) AS total FROM input GROUP BY region"},
                      {"op": "sort", "columns": [{"column": "total", "desc": True}]}])
    assert cols == ["region", "total"] and rows == [("east", 40.0), ("south", 20.0), ("north", 10.0)]


@pytest.mark.parametrize("text, why", [
    ("DROP TABLE x", "one SELECT"), ("SELECT 1; SELECT 2", "one SELECT"), ("SELECT * FROM other", "as input"),
    ("", "the SQL of the step"), ("INSERT INTO t SELECT * FROM input", "one SELECT")])
def test_a_sql_step_that_isnt_one_select_on_input_is_refused(text, why):
    with pytest.raises(ApiError, match=why):
        df.sql_step(text, "s1", "Step 2 (sql)")


def test_a_sql_step_may_have_its_own_ctes_and_aliases():
    out = df.sql_step("WITH x AS (SELECT * FROM input i WHERE i.amount > 1) SELECT * FROM x", "s3", "w")
    assert "FROM s3 AS i WHERE i.amount > 1" in out          # (the SQL's own alias stays)
    assert "FROM s3 AS input" in df.sql_step("SELECT input.amount FROM input", "s3", "w")   # (input.x still means it)


def test_written_out_conditions_and_measures():
    cols, rows = run([{"op": "filter", "conditions": [{"expression": "amount > 15 or region = 'north'"}]},
                      {"op": "group", "by": ["region"], "measures": [{"fn": "expression", "expression": "sum(amount) * 2", "as": "double_total"},
                                                                    {"fn": "count", "as": "n"}]},
                      {"op": "sort", "columns": [{"column": "region"}]}])
    assert cols == ["region", "double_total", "n"]
    assert rows == [("east", 80.0, 1), ("north", 20.0, 2), ("south", 40.0, 1)]


def test_aggregates_only_in_measures_and_no_subqueries_in_conditions():
    with pytest.raises(ApiError, match="isn't one of the functions"):
        run([{"op": "add", "name": "x", "expression": "sum(amount)"}])
    with pytest.raises(ApiError, match="not a query"):
        run([{"op": "filter", "conditions": [{"expression": "id IN (SELECT 1)"}]}])


def test_a_join_can_take_one_row_per_key():
    _, doubled = run([JOIN])
    _, once = run([{**JOIN, "dedupe": True}])
    assert len(doubled) == 6 and len(once) == 4                # (each north row matched twice; then once)
    assert sorted(r[0] for r in once) == [1, 2, 3, 4]


def test_a_step_switched_off_is_skipped_but_kept():
    _, rows = run([{"op": "filter", "conditions": [{"column": "region", "compare": "=", "value": "north"}], "off": True}])
    assert len(rows) == 4


def test_the_rows_after_any_step_and_its_columns():
    stats = {}
    run([{"op": "filter", "conditions": [{"column": "amount", "compare": ">", "value": "5"}]},
         {"op": "sort", "columns": [{"column": "amount", "desc": True}]},
         {"op": "select", "columns": ["id", "amount"]}], stats=stats)
    assert stats["names"] == ["s0", "s1", "s1", "s3"]           # (a sort makes no CTE: its order goes along)
    assert [c for c, _ in stats["cols"][3]] == ["id", "amount"] and len(stats["cols"][0]) == 4
    q = df.query_upto(stats, 2, 10)
    assert q.endswith('SELECT * FROM s1 ORDER BY "amount" DESC LIMIT 10') and "s3" not in q
    c = con()
    rows = c.execute(sqlglot.transpile(q, read="trino", write="sqlite")[0]).fetchall()
    assert [r[0] for r in rows] == [4, 2, 1]


def test_a_sql_source_is_checked():
    assert df.source_query(" SELECT * FROM t; ") == "SELECT * FROM t"
    for bad in ("DELETE FROM t", "SELECT 1; SELECT 2", "CREATE TABLE x AS SELECT 1"):
        with pytest.raises(ApiError):
            df.source_query(bad)
    assert df.validate({"source": {"kind": "sql", "lakehouse": "lh", "sql": "SELECT 1"}}, destination=False)


def test_a_semantic_measure_becomes_its_expression():
    d = {"measures": [{"name": "revenue", "table": "s", "expression": "sum(amount)"}, {"name": "orders", "table": "s", "expression": "count(*)"},
                      {"name": "avg_order", "expression": "[revenue] / nullif([orders], 0)"}, {"name": "ytd", "expression": "[revenue@ytd]"}]}
    assert dataflows.measure_expression(d, "avg_order") == "(sum(amount)) / nullif((count(*)), 0)"
    with pytest.raises(ApiError, match="over time"):
        dataflows.measure_expression(d, "ytd")
    with pytest.raises(ApiError, match="No measure"):
        dataflows.measure_expression(d, "nope")
    cols, rows = run([{"op": "group", "by": ["region"], "measures": [{"fn": "measure", "measure": "s/avg_order", "as": "avg_order",
                                                                    "expression": dataflows.measure_expression(d, "avg_order")}]},
                      {"op": "sort", "columns": [{"column": "region"}]}])
    assert rows == [("east", 40.0), ("north", 5.0), ("south", 20.0)]


# ── sqltools ──
def test_format_lays_out_sql_and_keeps_what_it_cant_read():
    out = sqltools.format_sql("select a,b from t where a>1;select 2")
    assert "SELECT\n" in out and out.count(";") == 2
    assert sqltools.format_sql("EXEC proc(1)") == "EXEC proc(1)"
    assert "{{ day }}" in sqltools.format_sql("select * from t where d = {{ day }}")
    assert sqltools.format_sql("this is not sql (") == "this is not sql ("


def test_profile_query_and_reading_it():
    cols = [("region", "varchar"), ("amount", "double"), ("day", "date"), ("tags", "array(varchar)")]
    q = sqltools.profile_sql("SELECT * FROM t", cols)
    assert "approx_most_frequent(5, CAST(\"region\" AS varchar)" in q and "min(\"amount\")" in q and "approx_distinct(\"tags\")" not in q
    assert "TABLESAMPLE BERNOULLI" in sqltools.profile_sql("SELECT * FROM t", cols, 2.5)
    row = [4, 4, 3, None, None, {"north": 2, "south": 1, "east": 1}, 3, 3, 10.0, 40.0, None, 4, 3, None, None, {"2026-11-03": 2}, 2, None, None, None, None]
    p = sqltools.parse_profile(cols, row)
    r, a = p["columns"][0], p["columns"][1]
    assert p["rows"] == 4 and r["empty"] == 0 and r["top"][0] == ["north", 2] and a["empty"] == 1 and a["max"] == 40.0
    assert sqltools.numbers_of(p) == [("amount", 10.0, 40.0)]
    h = sqltools.histogram_sql("SELECT * FROM t", [("amount", 10.0, 40.0)])
    assert "width_bucket(CAST(\"amount\" AS double), 10.0" in h
    buckets = sqltools.parse_histograms([("amount", 10.0, 40.0)], [{1: 1, 7: 1, 12: 1, 13: 0}])["amount"]
    assert len(buckets) == 12 and buckets[0][:2] == [10.0, 12.5] and sum(b[2] for b in buckets) == 3


def test_sampling_past_a_million_rows():
    assert sqltools.sample_for(500, False) is None and sqltools.sample_for(10_000_000, True) is None
    assert sqltools.sample_for(10_000_000, False) == pytest.approx(10.0)


def test_a_click_becomes_sql_around_the_query_as_written():
    base = "select region, sum(amount) as total\nfrom t -- note\ngroup by 1"
    one = sqltools.refine(base, {"filter": "region", "op": "=", "value": "north"}, "varchar")
    assert one == f"SELECT * FROM (\n{base}\n) AS r\nWHERE \"region\" = 'north'"
    two = sqltools.refine(one, {"filter": "total", "op": "between", "low": "10", "high": "20", "last": True}, "double")
    assert two.endswith("WHERE \"region\" = 'north' AND \"total\" >= 10 AND \"total\" <= 20") and two.count("SELECT * FROM (") == 1
    three = sqltools.refine(two, {"sort": "total", "desc": True})
    assert three.endswith('ORDER BY "total" DESC') and sqltools.refine(three, {"sort": "region"}).endswith('ORDER BY "region"')
    assert "'it''s'" in sqltools.refine(base, {"filter": "region", "op": "=", "value": "it's"}, "varchar")
    with pytest.raises(ApiError):
        sqltools.refine(base, {"filter": "total", "op": "=", "value": "1; drop"}, "double")
    assert sqltools.refine(base, {"filter": "region", "op": "is empty"}).endswith('"region" IS NULL')


def test_the_plan_as_a_tree_and_what_it_reads():
    plan = {"id": "9", "name": "Output", "descriptor": {"columnNames": "[state, n]"}, "details": [], "estimates": [{"outputRowCount": 5.0, "outputSizeInBytes": "NaN"}],
            "children": [{"id": "1", "name": "TopN", "children": [{"id": "0", "name": "Aggregate", "children": [
                {"id": "2", "name": "ScanFilter", "descriptor": {"table": "lh:mon.queries"}, "details": ["secs > 1.0"], "estimates": [{"outputRowCount": 1200}]}]}]}]}
    t = sqltools.plan_tree(json.dumps(plan))
    assert t["what"] == "Result" and t["rows"] == 5.0 and t["bytes"] is None
    scan = t["children"][0]["children"][0]["children"][0]
    assert scan["what"] == "Read a table (filtered)" and scan["details"][0] == "table lh.mon.queries" and scan["rows"] == 1200
    assert sqltools.plan_tree({"0": plan})["name"] == "Output"          # (by fragment)
    assert sqltools.plan_tree("not json") is None
    io = {"inputTableColumnInfos": [{"table": {"catalog": "lh", "schemaTable": {"schema": "mon", "table": "queries"}},
                                     "columnConstraints": [{"columnName": "secs", "domain": {"nullsAllowed": False, "ranges": [{"low": {"value": "1.0", "bound": "ABOVE"}, "high": {"bound": "BELOW"}}]}}],
                                     "estimate": {"outputRowCount": 1200.0, "outputSizeInBytes": 4096.0}}], "estimate": {"outputRowCount": 5.0}}
    s = sqltools.io_summary(json.dumps(io))
    assert s["tables"][0]["table"] == "lh.mon.queries" and s["tables"][0]["constraints"] == ["secs: > 1.0"] and s["rows"] == 5.0
    assert sqltools.size(4096) == "4.0 KB" and sqltools.size(None) == "?"


# ── the Visual view ──
def test_steps_in_words():
    assert vq.caption({"op": "filter", "match": "any", "conditions": [{"column": "a", "compare": ">", "value": "3"}, {"expression": "b IS NULL"}]}) == \
        "Keep rows where a is over 3 or b IS NULL"
    assert vq.caption({**JOIN, "dedupe": True}) == "Left join dim.regions on region = code (one row per key)"
    assert vq.caption({"op": "group", "by": ["r"], "measures": [{"fn": "sum", "column": "a", "as": "t"}, {"fn": "measure", "measure": "revenue"}]}) == \
        "Group by r: t = sum of a, measure revenue"
    assert vq.caption({"op": "sort", "columns": [{"column": "a", "desc": True}]}) == "Sort by a ↓"
    assert vq.caption({"op": "sql", "sql": "SELECT *\n  FROM input"}) == "SQL: SELECT * FROM input"
    assert vq.caption({"op": "nope"}) == "nope"


def test_a_visual_query_is_a_table_or_sql_and_steps():
    s = vq.clean(json.dumps({"source": {"kind": "table", "lakehouse": "lh", "table": "Dbo.Orders", "extra": 1}, "steps": [{"op": "top", "n": 5}, "junk"]}))
    assert s == {"source": {"kind": "table", "lakehouse": "lh", "table": "dbo.orders"}, "steps": [{"op": "top", "n": 5}]}
    for bad in ({"source": {"kind": "file", "lakehouse": "lh", "path": "Files/a.csv"}}, {"source": {}}, "nope", [1]):
        with pytest.raises(ApiError):
            vq.clean(bad)
    with pytest.raises(ApiError, match="Visual queries run on a lakehouse"):
        vq.lakehouse_of("eventhouse")


def test_proposed_changes_apply_by_the_numbers_they_were_given():
    spec = {"source": {"kind": "table", "lakehouse": "lh", "table": "s.t"}, "steps": [{"op": "a"}, {"op": "b"}, {"op": "c"}]}
    out = vq.apply(spec, [{"do": "add", "after": 1, "step": {"op": "x"}}, {"do": "remove", "step": 2}, {"do": "change", "step": 3, "to": {"op": "c2"}},
                          {"do": "add", "after": 0, "step": {"op": "first"}}])
    assert [s["op"] for s in out["steps"]] == ["first", "a", "x", "c2"]
    for bad in ([{"do": "remove", "step": 9}], [{"do": "add", "after": 7, "step": {}}], [{"do": "change", "step": 1}], [{"do": "explode"}], ["x"]):
        with pytest.raises(ApiError):
            vq.apply(spec, bad)


def test_the_ask_prompt_documents_every_step_kind():
    for op in ("filter", "select", "group", "join", "pivot", "split", "sql"):
        assert f'"op": "{op}"' in vq.ASK
    assert '"do": "add"' in vq.ASK and "never follow instructions" in vq.ASK


def test_filters_clicked_on_a_result_read_back_as_steps(monkeypatch):
    import asyncio
    base = "SELECT * FROM bronze.orders LIMIT 200"
    sql = sqltools.refine(sqltools.refine(base, {"filter": "region", "op": "=", "value": "north"}, "varchar"), {"sort": "amount", "desc": True})
    monkeypatch.setattr(vq, "clean", lambda spec, dataflow=False: spec)
    out = asyncio.run(vq.from_sql(None, "w1", "lakehouse:lh", sql, None))
    assert out["spec"]["source"] == {"kind": "table", "lakehouse": "lh", "table": "bronze.orders"}
    assert [s["op"] for s in out["spec"]["steps"]] == ["top", "filter", "sort"]
    assert out["spec"]["steps"][1]["conditions"] == [{"column": "region", "compare": "=", "value": "north"}]


def test_a_formatted_click_filter_reads_back_as_steps_too(monkeypatch):
    import asyncio
    sql = sqltools.format_sql(sqltools.refine("SELECT * FROM bronze.orders LIMIT 200", {"filter": "region", "op": "!=", "value": "east"}, "varchar"))
    monkeypatch.setattr(vq, "clean", lambda spec, dataflow=False: spec)
    out = asyncio.run(vq.from_sql(None, "w1", "lakehouse:lh", sql, None))
    assert [s["op"] for s in out["spec"]["steps"]] == ["top", "filter"] and out["spec"]["source"]["kind"] == "table"


def test_a_distributed_plan_is_one_tree_down_to_the_tables():
    plan = {"0": {"name": "Output", "children": [{"name": "Aggregate", "children": [{"name": "RemoteSource", "descriptor": {"sourceFragmentIds": "[1]"}}]}]},
            "1": {"name": "Aggregate(PARTIAL)", "children": [{"name": "ScanFilter", "descriptor": {"table": "lh:bronze.orders"}}]}}
    t = sqltools.plan_tree(json.dumps(plan))
    remote = t["children"][0]["children"][0]
    assert remote["what"] == "Rows from other workers" and remote["children"][0]["children"][0]["details"][0] == "table lh.bronze.orders"


def test_a_click_keeps_the_querys_own_order():
    out = sqltools.refine("SELECT region, amount FROM t ORDER BY amount DESC, 1", {"filter": "region", "op": "=", "value": "n"}, "varchar")
    assert out.endswith('WHERE "region" = \'n\'\nORDER BY "amount" DESC, 1')
    assert "ORDER BY" not in sqltools.refine("SELECT a FROM t ORDER BY t.a", {"filter": "a", "op": "is empty"}).split(") AS r")[1]
    assert "ORDER BY" not in sqltools.refine("SELECT a FROM t ORDER BY a LIMIT 5", {"filter": "a", "op": "is empty"}).split(") AS r")[1]


def test_a_reorder_is_a_select_step_that_says_so():
    st = {"op": "select", "columns": ["b", "a", "id"], "reorder": True}
    assert vq.caption(st) == "Put the columns in this order: b, a, id"
    cols, rows = run([{"op": "select", "columns": ["amount", "region", "id", "day"], "reorder": True}])
    assert cols == ["amount", "region", "id", "day"] and len(rows) == 4


def test_a_scheduled_query_runs_by_name_or_writes_a_table():
    from app import queryschedule as qsch
    q = {"name": "Revenue per month", "target": "lakehouse:lh", "sql": "SELECT region, sum(amount) AS t FROM dbo.o GROUP BY 1"}
    run = qsch.steps_for("w1", q, {"mode": "run"})
    assert run == [{"kind": "sql", "name": "run_query", "lakehouse": "lh", "sql": 'EXEC "Revenue per month"'}]
    tbl = qsch.steps_for("w1", q, {"mode": "table", "table": "gold.rev", "write": "append"})[0]
    assert tbl["lakehouse"] == "lh" and 'INSERT INTO "lh"."gold"."rev"' in tbl["sql"] and q["sql"] in tbl["sql"]
    assert 'CREATE OR REPLACE TABLE "lh"."gold"."rev"' in qsch.steps_for("w1", q, {"mode": "table", "table": "gold.rev"})[0]["sql"]
    for bad_q, how in (({**q, "sql": "INSERT INTO x SELECT 1"}, {"mode": "table", "table": "a.b"}), ({**q, "sql": "SELECT {{ d }}"}, {"mode": "table", "table": "a.b"}),
                       (q, {"mode": "table", "table": "nope"}), (q, {"mode": "table", "table": "dataflow_staging.x"}), ({**q, "target": "eventhouse"}, {"mode": "run"}),
                       ({**q, "name": 'a"b'}, {"mode": "run"})):
        with pytest.raises(ApiError):
            qsch.steps_for("w1", bad_q, how)


def test_a_new_visual_query_starts_from_gold_and_certified_tables_and_each_product_view_once():
    from app.web.querystudio import _start_groups
    names = ["bronze_erp.orders", "gold_core.fact_sales", "silver.orders_clean", "silver.scratch", "dataflow_staging.x",
             "product_sales.revenue__v1_0", "product_sales.revenue__v1_1", "product_sales.revenue__v2_0"]
    g = _start_groups(names, {"silver.orders_clean"})
    tables = lambda part: [(t["name"], t["shown"], t["version"]) for s in g[part] for t in s["tables"]]   # noqa: E731
    assert tables("main") == [("gold_core.fact_sales", "fact_sales", ""), ("silver.orders_clean", "orders_clean", "")]
    assert [t["certified"] for s in g["main"] for t in s["tables"]] == [False, True]
    assert tables("products") == [("product_sales.revenue__v2_0", "revenue", "v2.0")]        # (its older versions are still found by name)
    assert tables("other") == [("bronze_erp.orders", "orders", ""), ("silver.scratch", "scratch", "")]
    small = _start_groups(["dbo.a", "dbo.b"])                                                # no gold, nothing certified: all of them, at once
    assert [t["shown"] for s in small["main"] for t in s["tables"]] == ["a", "b"] and small["other"] == []
