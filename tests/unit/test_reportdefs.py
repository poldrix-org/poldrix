"""Reports as text: the same report gives the same text in every workspace."""
import asyncio
import json

import pytest

from app import db, definitions as df, reportdefs as rd, reports as rpt
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="")
run = asyncio.run


def dash(base, ds, lh="sales_dev"):
    return {"css": "", "position": json.dumps({
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]}, "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["CHART-a", "CHART-gone"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "T"}},
        "CHART-a": {"type": "CHART", "id": "CHART-a", "children": [], "meta": {"chartId": base, "uuid": "u-%d" % base, "sliceName": "Rev", "width": 4}},
        "CHART-gone": {"type": "CHART", "id": "CHART-gone", "children": [], "meta": {"chartId": 999999}}}),
        "metadata": json.dumps({"refresh_frequency": 30, "chart_configuration": {str(base): {}}, "native_filter_configuration": [
            {"id": "F1", "name": "Region", "targets": [{"datasetId": ds, "column": {"name": "region"}}], "chartsInScope": [base], "scope": {"rootPath": ["ROOT_ID"], "excluded": [base + 1]}}]}),
        "charts": [{"id": base + i, "name": "Rev", "type": "pie", "dataset": ds, "params": json.dumps({"datasource": f"{ds}__table", "slice_id": base, "groupby": ["region"], "metric": "m"}),
                    "query_context": json.dumps({"datasource": {"id": ds}, "queries": [{"columns": ["region"]}]})} for i in (0, 1)],
        "datasets": [{"id": ds, "name": f"{lh}.gold.orders", "sql": f'SELECT * FROM "{lh}"."gold"."orders"', "database": "Lakehouses", "columns": {"region": "varchar", "unused": "bigint"}}]}


def test_the_same_text_everywhere():
    a, b = rd.text_of(dash(10, 3)), rd.text_of(dash(770, 41, "sales_prod"))
    assert list(a["charts"]) == ["Rev", "Rev (2)"] and a["charts"]["Rev"]["table"] == "sales_dev.gold.orders"
    assert a["layout"]["CHART-a"]["meta"] == {"width": 4, "chart": "Rev"} and a["layout"]["GRID_ID"]["children"] == ["CHART-a"]
    f = a["settings"]["filters"][0]
    assert f["targets"] == [{"table": "sales_dev.gold.orders", "column": {"name": "region"}}] and f["scope"]["excluded"] == ["Rev (2)"] and "chartsInScope" not in f
    assert a["columns"] == {"sales_dev.gold.orders": {"region": "varchar"}}
    ren = df.renamed({"reports/T.json": df.dump(a)}, {"sales_dev": "sales_prod"})
    assert ren["reports/T.json"] == df.dump(b)
    assert df.split("reports/Sales 2026.json") == ("reports", "Sales 2026")


def test_a_dataset_of_ones_own_is_left_out():
    d = dash(1, 2)
    d["datasets"][0]["sql"] = "SELECT * FROM a JOIN b"
    with pytest.raises(ApiError, match="isn't a table"):
        rd.text_of(d)
    assert rd.table_of({"name": "eventhouse.mv", "sql": 'SELECT * FROM "public"."mv"', "database": "Eventhouse x"}) == "~eventhouse.public.mv"
    d["datasets"] = []
    with pytest.raises(ApiError):
        rd.text_of(d)


def test_in(monkeypatch):
    db.init()
    db.x("delete from reports"); db.x("delete from datasets")
    sent, made = [], []

    class S:
        def __init__(self, u):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            pass

        async def ensure_dataset(self, lh, s, t, need=()):
            made.append((lh, s, t))
            return 41

        async def create_dashboard(self, title):
            return 5 if title == "T" else 6

    async def answer(p):
        sent.append(p)
        return {"applied": 5, "reports": {"5": dash(10, 3)}}
    monkeypatch.setattr(rpt, "Superset", S)
    monkeypatch.setattr(rpt, "_sync_answer", answer)
    from app import config
    monkeypatch.setattr(config, "REPORTS_ENGINE", "superset")
    monkeypatch.setattr(rd.lakefiles, "project_of", lambda c: "w" if c.startswith("sales") else None)
    from app import semantic
    semantic.init()
    d = rd.text_of(dash(10, 3))
    assert run(rd.apply(U, "w", "T", d)) == "added" and [r["title"] for r in rpt.linked("w")] == ["T"]
    p = next(x["report_apply"] for x in sent if "report_apply" in x)
    assert p["dashboard"] == 5 and made == [("sales_dev", "gold", "orders")] and {c["dataset"] for c in p["charts"]} == {41}
    assert json.loads(p["charts"][0]["params"])["datasource"] == "41__table" and json.loads(p["charts"][0]["query_context"])["queries"] == [{"columns": ["region"]}]
    assert p["columns"] == {"41": {"region": "varchar"}}
    assert p["metadata"]["native_filter_configuration"][0]["targets"] == [{"datasetId": 41, "column": {"name": "region"}}]
    assert run(rd.apply(U, "w", "T", d)) == "replaced" and len(rpt.linked("w")) == 1
    out, notes = run(rd.export("w"))
    assert df.dump(out["T"]) == df.dump(d) and notes == []
    for bad in ({}, {"charts": {"a": {"type": "pie", "table": "x"}}}, {"charts": {"a": {"type": "pie", "table": "nope.a.b"}}}):
        with pytest.raises(ApiError):
            run(rd.apply(U, "w", "T2", bad))

    async def down(p):
        return None
    monkeypatch.setattr(rpt, "_sync_answer", down)
    with pytest.raises(ApiError, match="didn't answer"):          # (not: all reports deleted)
        run(rd.export("w"))
    with pytest.raises(ApiError, match="didn't take it"):
        run(rd.apply(U, "w", "New", d))
    assert [r["title"] for r in rpt.linked("w")] == ["T"]
    assert run(rd.export("empty")) == ({}, [])
    db.x("delete from reports"); db.x("delete from datasets")
