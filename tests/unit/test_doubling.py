"""Names that lead to the same thing twice at every level (measures of measures, CTEs of CTEs, views of views): worked out once, or
not at every level again. Each of these took minutes or all of Studio's memory for a kilobyte of input."""
import time

import pytest

from app import productdefiner as pd, semantic as sm
from app.services import ApiError

N = 60


@pytest.fixture(autouse=True)
def soon():
    t = time.process_time()
    yield
    assert time.process_time() - t < 10


def test_a_products_view_with_ctes_read_twice():
    sql = "WITH c0 AS (SELECT id AS x FROM lh.gold.t)" + "".join(
        f", c{i} AS (SELECT a.x + b.x AS x FROM c{i - 1} AS a CROSS JOIN c{i - 1} AS b)" for i in range(1, 30)) + " SELECT x FROM c29"
    got = pd.lineage(f'SELECT "x" FROM ({sql}) AS "v"', {"lh.gold.t": [["id", "bigint"]]}, ["x"])
    assert got["unknown"] is None and "id" in got["occ"][0]["used"]


def test_publishing_measures_of_measures():
    twice = lambda n: f"[{n}] + [{n}]"                                                # noqa: E731
    d = {"tables": [{"name": "orders", "table": "lh.gold.orders"}], "dimensions": [], "measures": [
        {"name": "a", "table": "orders", "expression": "1"}, *({"name": f"b{i}", "expression": twice("a" if i == 1 else f"b{i - 1}")} for i in range(1, 9)),
        *({"name": f"c{i}", "expression": "[b8]"} for i in range(190))]}
    d["measures"] = [{"description": "", "format": "", **m} for m in d["measures"]]
    x = {"name": "m", "definition": d, "types": {}}
    assert len(sm._metrics(x, "m_orders", {"orders": {"id": "bigint"}}, {("orders", "id"): "id"})) == 199


def test_a_wide_products_view():
    def read(n, levels=20):
        sql = "with a0 as (select * from lh.gold.t)" + "".join(f", a{i} as (select * from a{i - 1})" for i in range(1, levels)) + f" select * from a{levels - 1}"
        return pd.lineage(sql, {"lh.gold.t": [[f"c{i}", "bigint"] for i in range(n)]}, [f"c{i}" for i in range(n)])
    got = read(600)
    assert got["unknown"] is None and got["occ"][0]["pass"]["c599"] == ["c599"]
    assert read(2000, 4)["unknown"] is None


def test_a_contract_that_unfolds():                                               # (references as such go: our own exports have them)
    from app import qualityodcs
    with pytest.raises(ApiError, match="itself"):
        qualityodcs.parse("schema: &a [*a]", "lh", "gold", "t")
    with pytest.raises(ApiError, match="deeply"):
        qualityodcs.parse("schema: " + "[" * 5000 + "]" * 5000, "lh", "gold", "t")


def test_a_formula_of_many_divisions():
    from app import madefrom
    with pytest.raises(ApiError, match="30 divisions"):
        madefrom.calc_sql("a" + "/a" * 900, {"a": "double"}, "double")
    with pytest.raises(ApiError):
        madefrom.calc_sql("(" * 990 + "a" + ")" * 990, {"a": "double"}, "double")
    assert madefrom.calc_sql("a / 2", {"a": "double"}, "double")
