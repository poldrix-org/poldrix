"""An alert from a chart: its query, whose lakehouse it's on, and the condition."""
import asyncio
import decimal
import json

import pytest

from app import chartalerts as ca, lakefiles, reports as rpt, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run


def test_the_condition():
    assert ca.condition("SELECT 1", 'a"b', ">", " 10.5 ") == 'SELECT *\nFROM (\nSELECT 1\n) AS chart\nWHERE "a""b" > 10.5'
    for a in (("x", "or", "1"), ("x", ">", "1 or 1=1"), ("x", ">", "abc"), ("", ">", "1"), ("x", ">", "1e9")):
        with pytest.raises(ApiError):
            ca.condition("SELECT 1", *a)


@pytest.fixture
def sc(monkeypatch):
    st = {"params": {"datasource": "7__table", "viz_type": "pie", "metric": "x"}, "context": {"datasource": {"id": 7}, "queries": [{}]}, "db": 1, "cat": "lh", "sql": "SELECT a, sum(b) AS s FROM t;\n"}

    class SC:
        def __init__(self, user):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            pass

        async def charts(self, d):
            return [{"id": 3, "name": "Sales", "viz_type": "pie"}]

        async def database_id(self):
            return 1

        async def call(self, method, path, **kw):
            if path.startswith("/api/v1/chart/data"):
                st["asked"] = kw["json"]
                return {"result": [{"query": st["sql"]}]}
            if path.startswith("/api/v1/chart/"):
                return {"result": {"params": json.dumps(st["params"]), "query_context": json.dumps(st["context"])}}
            return {"result": {"database": {"id": st["db"]}, "catalog": st["cat"], "table_name": "lh.s.t"}}
    monkeypatch.setattr(rpt, "Superset", SC)
    monkeypatch.setattr(rpt, "linked", lambda pid: [{"dashboard_id": 5, "title": "R"}])
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh": "p", "other": "q"}.get(c))

    async def run_sql(user, sql, **k):
        return ["a", "s", "flag"], [["x", decimal.Decimal("1.5"), True]]
    monkeypatch.setattr(svc, "run_sql", run_sql)
    return st


def test_a_charts_query(sc):
    a = run(ca.prefill(U, "p", 5, 3, "s", ">=", "100"))
    assert a["lakehouse"] == "lh" and a["sql"].endswith('WHERE "s" >= 100') and ";" not in a["sql"] and a["name_hint"] == "Sales: s is at least 100" and not a["note"]
    assert sc["asked"]["result_type"] == "query"
    assert run(ca.columns(U, {"sql": "x", "lakehouse": "lh"})) == [{"name": "a", "number": False}, {"name": "s", "number": True}, {"name": "flag", "number": False}]
    sc["context"] = None
    assert run(ca.query(U, "p", 5, 3))["sql"] and sc["asked"]["queries"]
    sc["params"]["adhoc_filters"] = [{"operator": "TEMPORAL_RANGE", "comparator": "Last week"}]
    assert "fixed dates" in run(ca.query(U, "p", 5, 3))["note"]
    for change, msg in (({"db": 2}, "live"), ({"cat": "other"}, "another workspace"), ({"cat": "gone"}, "any more"), ({"sql": ""}, "no single query"), ({"sql": "a; b"}, "no single query")):
        old = dict(sc)
        sc.update(change)
        with pytest.raises(ApiError, match=msg):
            run(ca.query(U, "p", 5, 3))
        sc.update(old)
    for args, msg in ((("p", 6, 3), "isn't part"), (("p", 5, 4), "isn't on this")):
        with pytest.raises(ApiError, match=msg):
            run(ca.query(U, *args))
    with pytest.raises(ApiError, match="no column"):
        run(ca.prefill(U, "p", 5, 3, "zz", ">", "1"))
