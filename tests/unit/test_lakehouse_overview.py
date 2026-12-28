"""How tables stand: the lakehouse's first page, a table's heading and its checks, worst first."""
import pytest

from app import db, quality
from app.auth import User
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


def test_the_day_of_the_data_is_the_day_the_check_read(checked):
    """Not the end of that day in another zone, which is the next day."""
    db.x("update quality_results set upto='2026-12-24' where at=2 and check_id % 10 = 0")
    assert quality.briefs("p", "lh")["gold", "bad"]["data_day"] == "2026-12-24"


def test_the_last_results_in_words(checked):
    b = quality.briefs("p", "lh")
    assert b["gold", "bad"]["text"] == "1 of 3 checks fail" and b["gold", "bad"]["state"] == "failing" and b["gold", "bad"]["data_day"] is None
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
    assert "4 tables" in html and "1 of 3 checks fail" in html and "1 product view" in html


def test_the_overview_groups_by_layer_and_folds_the_plumbing(checked):
    db.x("insert into asset_info (project_id, ref, owner_sub, owner_name) values ('p', 'table:lh.gold.good', 'ann', 'Ann')")
    T = lambda *names: [{"name": n, "kind": "table"} for n in names]                                         # noqa: E731
    tree = [{"schema": "bronze_erp", "tables": T("raw")}, {"schema": "gold", "tables": T("bad", "good")}, {"schema": "goldfish", "tables": T("x")}]
    o = lakehouse._overview("p", "lh", tree)
    assert [(g["name"], [r["name"] for r in g["rows"]], g["folded"]) for g in o["groups"]] == \
        [("Needs a look", ["bad"], False), ("Gold", ["good"], False), ("Other schemas", ["x"], False), ("Bronze", ["raw"], True)]
    assert [(k, n) for k, _, n, _ in o["chips"]] == [("failing", 1), ("noowner", 3), ("nochecks", 2)]
    only = lakehouse._overview("p", "lh", tree[:1])                                                          # (nothing else: nothing to fold it for)
    assert [g["folded"] for g in only["groups"]] == [False]


def test_the_tree_puts_gold_first(monkeypatch, checked):
    import asyncio

    async def explore(user, catalog):
        return [{"schema": s, "tables": [{"name": "t", "kind": "table"}] if s != "dbo" else []} for s in ("bronze_erp", "dbo", "gold_core", "monitoring", "silver", "stage")]

    async def none(*a):
        return []
    monkeypatch.setattr(lakehouse.svc, "explore", explore)
    monkeypatch.setattr(lakehouse, "_lh_dropped", none)
    tree, _, _ = asyncio.run(lakehouse._lh_tree(User(sid="", sub="u", username="u", name="U", token=""), "lh"))
    assert [(s["schema"], s["folded"]) for s in tree] == [("gold_core", False), ("silver", False), ("stage", False), ("dbo", False), ("bronze_erp", True), ("monitoring", True)]


def test_checks_worst_first():
    c = lambda i, sev, last: {"id": i, "severity": sev, "last": last}                                         # noqa: E731
    bad, cant = {"ok": 0, "pct": 50.0}, {"ok": 0, "pct": None, "broken": 1}
    rows = [c(1, "fail", {"ok": 1}), c(2, "fail", None), c(3, "fail", cant), c(4, "warn", bad), c(5, "fail", bad)]
    assert [x["id"] for x in quality.worst_first(rows)] == [5, 4, 3, 1, 2]


def test_who_reads_it_now():
    ctx = dict(pid="p", catalog="lh", roles=[], manage=True, editing=0, schemas=[], readers=[], robots=[{"name": "Workspace identity", "role": "contributor"}],
               reads=[{"name": "Ann", "role": "admin", "writer": True, "roles": []}, {"name": "Bo", "role": "viewer", "writer": False, "roles": []},
                      {"name": "Cas", "role": "reader", "writer": False, "roles": ["Sales readers"]}, {"name": "Di", "role": "reader", "writer": False, "roles": []}])
    import re
    show = lambda **k: " ".join(re.sub(r"<[^>]+>", " ", lakehouse.tpl.env.get_template("_lh_access.html").render(**{**ctx, **k})).split())     # noqa: E731
    text = show(limited=[("gold", "pay"), ("gold", "people")])
    assert "Everything, unmasked (1) Ann admin Everything, within row rules and masks (1) Bo viewer Nothing or only parts (2) Cas reader what Sales readers gives, within" in text
    assert "Di reader no role below has them" in text and "Also with access: Workspace identity (contributor)" in text and "2 tables have row rules or masks here gold.pay gold.people" in text
    assert "None yet, so readers of this workspace read nothing here." in text
    text = show(limited=[])
    assert "Everything (2) Ann admin Bo viewer Nothing or only parts (2)" in text and "within row rules" not in text
    assert "Who reads it now" not in show(limited=[], manage=False)
