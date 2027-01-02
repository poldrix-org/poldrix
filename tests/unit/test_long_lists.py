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
