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
