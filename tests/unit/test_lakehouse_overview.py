"""How tables stand: the lakehouse's first page, a table's heading and its checks, worst first."""
import pytest

from app import db, quality
from app.web import lakehouse


@pytest.fixture
def checked():
    for t in ("quality_tables", "quality_checks", "quality_results", "table_maintenance", "item_marks", "asset_info"):
        db.x(f"delete from {t}")
    for tid, name, results in ((1, "bad", [("fail", 0), ("fail", 1), ("warn", 0)]), (2, "good", [("fail", 1), ("fail", 1)]), (3, "new", [("fail", None)])):
        db.x("insert into quality_tables (id, project_id, catalog, schema_name, table_name) values (?,'p','lh','gold',?)", tid, name)
        for k, (sev, ok) in enumerate(results):
            cid = tid * 10 + k
            db.x("insert into quality_checks (id, table_id, kind, columns, params, severity) values (?,?,?,?,?,?)", cid, tid, "fresh" if k == 0 else "unique", '["day"]', "{}", sev)
            if ok is not None:
                db.x("insert into quality_results (table_id, check_id, at, ok, value) values (?,?,1,?,5)", tid, cid, 1 - ok)      # (an older one)
                db.x("insert into quality_results (table_id, check_id, at, ok, value) values (?,?,2,?,7)", tid, cid, ok)


def test_the_last_results_in_words(checked):
    b = quality.briefs("p", "lh")
    assert b["gold", "bad"]["text"] == "1 of 3 checks fails" and b["gold", "bad"]["state"] == "failing" and b["gold", "bad"]["data_to"] == 7
    assert (b["gold", "good"]["text"], b["gold", "new"]["text"]) == ("All 2 checks pass", "Not checked yet")
    assert list(quality.briefs("p", "lh", "gold", "good")) == [("gold", "good")] and quality.briefs("other", "lh") == {}


def test_the_overview_lists_failing_tables_first_then_certified(checked):
    db.x("insert into item_marks (project_id, ref, state, who, at) values ('p', 'table:lh.gold.zed', 'certified', 'Ann', 1)")
    db.x("insert into table_maintenance (catalog, schema_name, table_name, at, rows, changed) values ('lh', 'gold', 'bad', 9, 1234, 8)")
    tree = [{"schema": "gold", "tables": [{"name": n, "kind": "table"} for n in ("bad", "good", "new", "zed")]},
            {"schema": "product_x", "tables": [{"name": "v__v1_0", "kind": "view"}]}]
    o = lakehouse._overview("p", "lh", tree)
    assert [r["name"] for r in o["rows"]] == ["bad", "zed", "good", "new"] and (o["failing"], o["views"], o["measured"]) == (1, 1, 9)
    assert o["rows"][0]["rows"] == 1234 and o["rows"][1]["rows"] is None                        # (not measured: not made up)
    html = lakehouse.tpl.env.get_template("_lh_overview.html").render(P="p", catalog="lh", o=o)
    assert "4 tables" in html and "1 of 3 checks fails" in html and "1 product view" in html


def test_checks_worst_first():
    c = lambda i, sev, last: {"id": i, "severity": sev, "last": last}                                         # noqa: E731
    bad, cant = {"ok": 0, "pct": 50.0}, {"ok": 0, "pct": None, "in_scope": None, "value": None}
    rows = [c(1, "fail", {"ok": 1}), c(2, "fail", None), c(3, "fail", cant), c(4, "warn", bad), c(5, "fail", bad)]
    assert [x["id"] for x in quality.worst_first(rows)] == [5, 4, 3, 1, 2]


def test_who_reads_it_now():
    ctx = dict(pid="p", catalog="lh", roles=[], manage=True, editing=0, schemas=[], readers=[], robots=[{"name": "Workspace identity", "role": "contributor"}],
               reads=[{"name": "Ann", "role": "admin", "writer": True, "roles": []}, {"name": "Bo", "role": "viewer", "writer": False, "roles": []},
                      {"name": "Cas", "role": "reader", "writer": False, "roles": ["Sales readers"]}, {"name": "Di", "role": "reader", "writer": False, "roles": []}])
    html = lakehouse.tpl.env.get_template("_lh_access.html").render(limited=2, **ctx)
    assert "every table, unmasked" in html and "every table, within row rules and masks" in html and "what Sales readers gives, within" in html
    assert "nothing: no role above has them" in html and "Also with access: Workspace identity (contributor)" in html
    assert "within row rules" not in lakehouse.tpl.env.get_template("_lh_access.html").render(limited=0, **ctx)
    assert "Who reads it now" not in lakehouse.tpl.env.get_template("_lh_access.html").render(limited=0, **{**ctx, "manage": False})
