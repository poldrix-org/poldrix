"""A table shortcut shows its source's governance where it has none of its own (descriptions, contact, column descriptions and terms):
department workspaces read gold through shortcuts, and their models, exports and governance pages were blank."""
from app import datagov, db, lakefiles, shortcuts


def test_a_shortcut_shows_its_sources_descriptions(monkeypatch):
    db.init(); shortcuts.init(); datagov.init()
    db.x("delete from shortcuts"); db.x("delete from asset_info"); db.x("delete from column_info")
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: {"gold": "pg", "dept": "pd"}.get(lh))
    shortcuts._record("dept", "table", "core.sales", {"table": "gold.core.sales"}, "ann")
    gold = datagov.table_ref("gold", "core", "sales")
    datagov.save_info("pg", gold, "ann", description="Invoiced sales.", contact="Data & IT")
    datagov.save_column("pg", gold, "revenue", "Revenue ex tax.", None, "ann")
    datagov.save_column("pg", gold, "cost", "Cost of goods.", None, "ann")
    dept = datagov.table_ref("dept", "core", "sales")
    datagov.save_column("pd", dept, "cost", "Our own words.", None, "bob")
    i, cols, src = datagov.with_source("pd", ["dept", "core", "sales"])
    assert src == "gold.core.sales" and i["description"] == "Invoiced sales." and i["contact"] == "Data & IT"
    assert cols["revenue"]["description"] == "Revenue ex tax." and cols["cost"]["description"] == "Our own words."   # (its own first)
    i, cols, src = datagov.with_source("pg", ["gold", "core", "sales"])
    assert src is None and i["description"] == "Invoiced sales."                                                    # (not a shortcut)


def test_a_shortcut_isnt_in_its_workspaces_governance_list(monkeypatch):
    db.init(); shortcuts.init(); datagov.init()
    db.x("delete from shortcuts"); db.x("delete from lakehouses where catalog='dept'")
    db.x("insert into lakehouses (project_id, catalog) values ('pd', 'dept')")
    db.x("delete from table_columns where catalog='dept'")
    for t in ("sales", "own"):
        db.x("insert into table_columns (catalog, schema_name, table_name, columns, at) values ('dept', 'core', ?, '[]', 0)", t)
    shortcuts._record("dept", "table", "core.sales", {"table": "gold.core.sales"}, "ann")
    assert datagov.inventory("pd") == [("dept", "core", "own")]
