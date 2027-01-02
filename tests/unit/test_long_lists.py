"""Long lists in what people send: each is refused, or read in a time that grows with its length."""
import time

import pytest

from app import bundle, dataflow, lakeviews, nativereports as nr, ossie, semantic, triggers, variables
from app.services import ApiError


@pytest.fixture(autouse=True)
def _quick():
    t = time.process_time()
    yield
    assert time.process_time() - t < 5


def test_lists_are_refused_before_they_are_looked_through():
    with pytest.raises(ApiError, match="At most"):
        variables.clean({"sets": [f"s{i}" for i in range(100_000)]})
    with pytest.raises(ApiError, match="At most 10"):
        triggers.clean("p", None, [{"kind": "stream", "stream": f"s{i}"} for i in range(50_000)])
    many = [f"c{i}" for i in range(50_000)]
    for p in ({"groupbyRows": many, "groupby": many[::-1]}, {"metrics": many}):
        with pytest.raises(ApiError, match="at most"):
            nr.compile_chart_sql("lh.s.t", "pivot_table_v2", p, known_cols={"a": "bigint"})
    with pytest.raises(ApiError, match="at most"):
        nr.compile_chart_sql("lh.s.t", "table", {}, extra_filters=[{"column": c, "value": 1} for c in many], known_cols={"a": "bigint"})
    with pytest.raises(ApiError, match="at most"):
        dataflow.compile({"steps": [{"op": "sort", "by": [{"column": "b"}] * 50_000}]}, [("a", "bigint"), ("b", "bigint")], "t")
    with pytest.raises(ApiError, match="at most"):
        lakeviews.parse_create("create materialized lake view s.v " + "partitioned by () " * 60_000 + "as select 1", "lh")


def test_called_pipelines_come_first():
    def p(name, *runs):
        return {"name": name, "steps": [{"kind": "pipeline", "target": f"name:{r}"} for r in runs]}
    names = lambda ps: [x["name"] for x in bundle._callees_first(ps)]      # noqa: E731
    assert names([p("a", "b"), p("b", "c"), p("c"), p("d")]) == ["c", "d", "b", "a"]
    assert names([p("a", "b"), p("b", "a"), p("c", "c", "gone"), p("d", "a")]) == ["c", "a", "b", "d"]
    assert names([p("a", "x"), p("x"), p("x")]) == ["x", "x", "a"]
    assert names([p(f"p{i}", f"p{i + 1}") for i in range(5000)]) == [f"p{i}" for i in reversed(range(5000))]


def test_a_models_names_and_formulas():
    taken = ossie.Taken()
    got = [ossie.poldrix_name("Total sales", taken) for _ in range(30_000)]
    assert got[:3] == ["total_sales", "total_sales_2", "total_sales_3"] and len(set(got)) == 30_000
    assert ossie.poldrix_name("x", {"x", "x_2"}) == "x_3"
    e, t = ossie._sql_measure('sum( sales . amount ) / nullif(Total Orders, 0) + "sales".x', "sales", {"sales": "sales"}, {}, {"total": "total", "orders": "orders"})
    assert t == "sales" and "amount" in e and "[total]" in e and "[orders]" in e
    assert len(ossie._sql_measure("a+" * 100_000 + "a", "t", {}, {}, {})[0]) == 200_001
    assert semantic.around(["a", " ", ".", "b"]) == [("a", "", "."), (" ", "a", "."), (".", "a", "b"), ("b", ".", "")]


def test_a_pipeline_has_a_most_of_steps():
    from app import pipelines
    with pytest.raises(ApiError, match="at most 1,000 steps"):
        pipelines.validate("p", [{"kind": "wait"}] * 1001, "")


def test_tables_in_order_are_looked_up():
    from app import definitions
    old = ["lh.s.base", "lh.s.mid", "lh.s.top", "other.s.base", "lh.s.we ird", "lh.s.basement"]
    text = {"lh.s.base": "", "lh.s.mid": "select * from s.base join OTHER.s.base x", "lh.s.top": "select a.b from lh.s.mid.c, s.mids, \"s.we ird\"",
            "other.s.base": "-- xs.base .s.mid", "lh.s.we ird": "select 1 from s.basement", "lh.s.basement": "s.top_2"}
    got = [n for _, n, _ in definitions.tables_in_order([("p", n, text[n].encode()) for n in reversed(old)])]
    at = {n: i for i, n in enumerate(got)}
    assert sorted(got) == sorted(old) and at["lh.s.base"] < at["lh.s.mid"] < at["lh.s.top"] and at["other.s.base"] < at["lh.s.mid"]
    assert at["lh.s.basement"] < at["lh.s.we ird"] < at["lh.s.top"]
    many = [("p", f"lh.s.t{i}", f"select * from s.t{i - 1} where x = 1 ".encode() * 50) for i in range(1, 600)]
    assert [n for _, n, _ in definitions.tables_in_order(many[::-1])] == [n for _, n, _ in many]


def test_a_parameters_cell_has_a_longest():
    from app.web.notebooks import notebook_parameters
    def nb(src):                                                     # noqa: E306
        return {"cells": [{"cell_type": "code", "metadata": {"tags": ["parameters"]}, "source": src}]}
    assert [p["name"] for p in notebook_parameters(nb("a = 1\nb = 'x'\nc = -[]\nd = f()"))] == ["a", "b"]
    assert notebook_parameters(nb("a=1\n" * 500_000)) == [] and notebook_parameters(nb("a\0")) == [] and notebook_parameters(nb("a=" + "(" * 9000)) == []


DEEP = "+".join(["a"] * 20_000)


async def _as_a_request(f):
    return f()


def test_a_deep_sum_in_the_demand_map():
    import asyncio
    from app import demand
    got = asyncio.run(_as_a_request(lambda: demand.analyse(f"select {DEEP} as x from lh.s.t", lambda p: "lh.s.t")))
    assert got["tables"] == {"lh.s.t"}


def test_a_deep_sum_in_a_products_move():
    import asyncio
    from app import productmigrate as pm
    moves = pm.Moves({("lh", "s", "v_1"): {"view": "v_2", "columns": ["a"], "changes": {"a": {"to": "b"}}}})
    r = asyncio.run(_as_a_request(lambda: pm.rewrite(f"select {DEEP} from lh.s.v_1", moves)))
    assert r["problems"]
    assert pm.rewrite("select a + a from lh.s.v_1", moves)["sql"] == "select b + b from lh.s.v_2"


def test_charts_gone_from_a_layout():
    from app import reports
    pos = {"GRID_ID": {"type": "GRID", "children": ["R"]}, "R": {"type": "ROW", "children": [f"C{i}" for i in range(20_000)]},
           **{f"C{i}": {"type": "CHART", "meta": {"chartId": i}} for i in range(20_000)}}
    got = reports.layout_with(pos, {7: "kept"}, "t")
    assert got["R"]["children"] == ["C7"] and "C8" not in got and reports.layout_with(got, {7: "kept"}, "t") is None


def test_a_lake_view_over_many_tables(monkeypatch):
    import asyncio
    v = lakeviews.parse_create("create materialized lake view s.v as select 1 from b, a, b" + "".join(f", a{i}" for i in range(8000)), "lh")
    assert v["deps"][:2] == [("lh", "dbo", "b"), ("lh", "dbo", "a")] and len(v["deps"]) == 8002

    async def no(user, catalog):
        raise ApiError("not yours")
    monkeypatch.setattr(lakeviews, "_require_writer", no)
    monkeypatch.setattr(lakeviews, "parse_create", lambda *a: pytest.fail("read before it's allowed"))
    with pytest.raises(ApiError, match="not yours"):
        asyncio.run(lakeviews._execute(None, "create materialized lake view s.v as select 1", "lh"))


def test_what_a_columns_are_made_of_in_time():
    from app import columnlineage as cl
    got = cl.sql_column_edges("select coalesce(" + ", ".join(f"c{i}" for i in range(1000)) + ") as x from lh.s.t", "lh.s.v", "lh")
    assert len(got) == 1000 and {e["kind"] for e in got} == {"derived"} and got[0]["expression"].startswith("COALESCE(")
    wide = ", ".join(f"x y{i}" for i in range(1500))
    assert cl._edges("with c as (select coalesce(" + ", ".join(f"c{i}" for i in range(1500)) + f") x from lh.s.t) select {wide} from c", "lh.s.v", "lh") is None
    sql = "select a, (select max(b) from lh.s.u where u.k = t.k) m from lh.s.t where c > 1 order by d"
    edges = {(e["src_table"], e["src_col"], e["dst_col"], e["kind"]) for e in cl.sql_column_edges(sql, "lh.s.v", "lh")}
    assert ("lh.s.t", "a", "a", "direct") in edges and ("lh.s.u", "b", "m", "derived") in edges
    assert {(t, c) for t, c, _, k in edges if k == "filter"} >= {("lh.s.t", "c"), ("lh.s.t", "d")}


def test_a_query_that_names_a_column_often():
    from app import demand
    cols = {f"c{i}" for i in range(2000)}
    got = demand.analyse("select " + ", ".join(["c1"] * 15_000) + " from lh.s.t, lh.s.u", lambda p: ".".join(p), lambda f: cols if f.endswith("t") else {"z"})
    assert got["columns"] == {"lh.s.t": {"c1"}}
