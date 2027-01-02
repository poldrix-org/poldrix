"""Names that lead to the same thing twice at every level (measures of measures, CTEs of CTEs, views of views): worked out once, or
refused when what comes out is too long. Each of these took minutes or all of Studio's memory for a kilobyte of input."""
import time

import pytest
import sqlglot

from app import dataflows, dax, productdefiner as pd, semantic as sm, sqlguard
from app.services import ApiError

N = 60


@pytest.fixture(autouse=True)
def soon():
    t = time.process_time()
    yield
    assert time.process_time() - t < 10


def chain(ref="[m{}] + [m{}]", n=N, **more):
    first = {"name": "m0", "table": "orders", "expression": "sum(orders.amount)"}
    return {"tables": [{"name": "orders", "table": "lh.gold.orders"}], "measures": [first, *(
        {"name": f"m{i}", "expression": ref.format(i - 1, i - 1)} for i in range(1, n))], **more}


def test_measures_made_of_others_twice_are_refused_when_long():
    with pytest.raises(ApiError, match="too long"):
        sm.clean(chain())
    with pytest.raises(ApiError, match="too long"):
        sm.clean(chain("[m{}@yoy]", time={"date": "orders.day"}))
    assert sm.clean(chain(n=8))["measures"]                                           # (a few levels go)
    straight = sm.clean(chain("[m{}] + 1", n=150))                                    # (and a long chain, each naming one)
    m = sm.Model(straight)
    assert m._base("m149") == ["m0"] and len(m._calc("m149")) < 100_000


def test_a_model_kept_from_before_is_refused_when_its_asked():
    m = sm.Model(chain())
    assert m._base(f"m{N - 1}") == ["m0"] and not m.over_time(f"m{N - 1}") and m._bases(f"m{N - 1}") == [("m0", "")]
    with pytest.raises(ApiError, match="too long"):
        m._calc(f"m{N - 1}")
    with pytest.raises(ApiError, match="too long"):
        sm._expand_view_expr(m, "orders", f"m{N - 1}")


def test_a_dataflows_measure():
    many = {"measures": [{"name": "m0", "expression": "sum(a)"}, *({"name": f"m{i}", "expression": " + ".join([f"[m{i - 1}]"] * 30)} for i in range(1, 8))]}
    with pytest.raises(ApiError, match="too long"):
        dataflows.measure_expression(many, "m7")
    assert dataflows.measure_expression(chain(n=4), "m2") == "((sum(orders.amount)) + (sum(orders.amount))) + ((sum(orders.amount)) + (sum(orders.amount)))"


def test_imported_dax():
    names = dax.Names(tables={"sales": "sales"}, columns={("sales", "amount"): ("sales", "amount")}, measures={f"m{i}": f"m{i}" for i in range(N)})
    dax.translate("SUM(Sales[Amount])", names, "m0")
    with pytest.raises(dax.NoRule):
        for i in range(1, N):
            dax.translate(f"[m{i - 1}] + [m{i - 1}] + SUM(Sales[Amount])", names, f"m{i}")


def test_a_products_view_with_ctes_read_twice():
    sql = "WITH c0 AS (SELECT id AS x FROM lh.gold.t)" + "".join(
        f", c{i} AS (SELECT a.x + b.x AS x FROM c{i - 1} AS a CROSS JOIN c{i - 1} AS b)" for i in range(1, 30)) + " SELECT x FROM c29"
    got = pd.lineage(f'SELECT "x" FROM ({sql}) AS "v"', {"lh.gold.t": [["id", "bigint"]]}, ["x"])
    assert got["unknown"] is None and "id" in got["occ"][0]["used"]


def test_one_workspaces_sql_doesnt_use_up_anothers_share(monkeypatch):
    import asyncio
    monkeypatch.setattr(sqlguard, "MAX_CPU", 0.05)
    bad = "cardinality(" + "array[" * 30 + "x" + "]" * 30 + ") > 0"

    async def loop():
        shares = {}
        for i in range(30):
            with sqlguard.account(shares, "a"):
                assert pd.filter_columns(f"{bad} and {i} = {i}") is None
        with sqlguard.account(shares, "a"):
            assert sqlguard.tired()
        with sqlguard.account(shares, "b"):
            assert pd.filter_columns("region = 'EU'") == {"region"} and not sqlguard.tired()
        assert sqlglot.parse_one("select 1", read="trino")
    asyncio.run(loop())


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
    assert "too many columns" in read(2000)["unknown"]


def test_a_contract_that_unfolds():                                               # (references as such go: our own exports have them)
    from app import qualityodcs
    text = "x0: &x0 [a, a]\n" + "".join(f"x{i}: &x{i} [*x{i - 1}, *x{i - 1}]\n" for i in range(1, 30)) + "schema: [{name: t, quality: [{metric: nope, name: *x29}]}]\n"
    with pytest.raises(ApiError, match="too long"):
        qualityodcs.parse(text, "lh", "gold", "t")
    with pytest.raises(ApiError, match="itself"):
        qualityodcs.parse("schema: &a [*a]", "lh", "gold", "t")
    with pytest.raises(ApiError, match="deeply"):
        qualityodcs.parse("schema: " + "[" * 5000 + "]" * 5000, "lh", "gold", "t")


def test_procedures_with_long_values_or_many_execs(monkeypatch):
    from app import procedures as pr
    q = {"name": "p", "sql": "select " + "||".join(["{{ a }}"] * 40_000), "params": "[]", "target": "lakehouse:lh"}
    with pytest.raises(ApiError, match="Too long"):
        pr.render(q, {"a": "x" * 400_000})
    assert pr.render({**q, "sql": "select {{ a }}"}, {"a": "it's"}) == "select 'it''s'"
    monkeypatch.setattr(pr, "find", lambda pid, name: {**q, "sql": "select '" + "x" * 100_000 + "'"})
    with pytest.raises(ApiError, match="Too long"):
        pr.expand("w", "exec p;\n" * 400, "lh")
    with pytest.raises(ApiError, match="Too long"):                                   # (a pipeline's steps together)
        pr.in_steps("w", [{"kind": "sql", "lakehouse": "lh", "sql": "exec p;"}] * 30)
    monkeypatch.setattr(pr, "find", lambda pid, name: {**q, "sql": "select 1"})
    with pytest.raises(ApiError, match="EXECs"):
        pr.expand("w", "exec p;\n" * 5000, "lh")
    assert pr.expand("w", "exec p;\nexec p", "lh") == "select 1;\nselect 1"


def test_long_yaml_isnt_read():
    from app import ossie, qualityodcs
    with pytest.raises(ApiError, match="too long"):
        qualityodcs.parse("a: 1\n" * 100_000, "lh", "gold", "t")
    with pytest.raises(ApiError, match="at most"):
        ossie.loads("a: 1\n" * 200_000)


def test_a_products_view_of_very_many_levels():
    sql = "with a0 as (select * from lh.gold.t)" + "".join(f", a{i} as (select * from a{i - 1})" for i in range(1, 990)) + " select * from a989"
    assert "too many levels" in pd.lineage(sql, {"lh.gold.t": [["id", "bigint"]]}, ["id"])["unknown"]


def test_a_formula_of_many_divisions():
    from app import madefrom
    with pytest.raises(ApiError, match="30 divisions"):
        madefrom.calc_sql("a" + "/a" * 900, {"a": "double"}, "double")
    with pytest.raises(ApiError):
        madefrom.calc_sql("(" * 990 + "a" + ")" * 990, {"a": "double"}, "double")
    assert madefrom.calc_sql("a / 2", {"a": "double"}, "double")
