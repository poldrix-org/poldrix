"""Best practices, checked (bestpractice.py): MCP answers warn, never block; the guide as a page; the score."""
import asyncio
import json

import pytest

from app import bestpractice as bp, db, lakefiles

run = asyncio.run


def test_item_names_and_layout_are_warned():
    assert bp.name_ok("pipeline", "pl_bronze_erp_sales") and not bp.name_ok("pipeline", "Load sales")
    assert bp.schema_ok("silver_sales") and bp.schema_ok("monitoring") and not bp.schema_ok("erp")   # (monitoring: Studio's own)
    assert bp.name_ok("notebook", "shared/nb_silver_orders.ipynb") and bp.name_ok("connection", "anything")
    # what people open: named for people, in Title Case words
    assert bp.name_ok("report", "Customer Health") and bp.name_ok("app", "Credit Review for the Far West") and bp.name_ok("agent", "Q4 Sales Assistant")
    assert not bp.name_ok("report", "rpt_customer_health") and not bp.name_ok("app", "credit review") and not bp.name_ok("agent", "Sales_Assistant")
    assert not bp.name_ok("app", "App_call_list") and not bp.name_ok("report", "Customer health")
    assert bp.friendly("rpt_gold_customer_book") == "Customer Book" and bp.friendly("app_credit_review_for_the_far_west") == "Credit Review for the Far West"
    assert bp.friendly("ag_sales_assistant") == "Sales Assistant" and bp.friendly("executive cockpit") == "Executive Cockpit" and bp.friendly("ERP KPIs") == "ERP KPIs"
    w = bp.advise("create_report", {"title": "rpt_gold_customer_book"}, {})
    assert len(w) == 1 and "'Customer Book'" in w[0] and "Title Case" in w[0]
    assert bp.advise("save_app", {"name": "Call List"}, {}) == []
    w = bp.advise("create_pipeline", {"name": "Load sales"}, {})
    assert len(w) == 1 and "pl_silver_load_sales" in w[0]
    assert bp.advise("save_query", {"name": "Revenue", "query_id": 7}, {}) == []          # (changing an existing one: not again)
    assert "Layers are schemas" in bp.advise("create_lakehouse", {"name": "sales_bronze"}, {})[0]
    assert bp.advise("create_lakehouse", {"name": "sales"}, {}) == []
    assert "carry their layer" in bp.advise("create_table", {"schema": "dbo"}, {})[0]
    assert bp.advise("create_table", {"schema": "silver_sales"}, {}) == []
    assert bp.advise("run_sql", {"sql": "CREATE SCHEMA sales.misc"}, {}) and not bp.advise("run_sql", {"sql": "create schema if not exists sales.gold_core"}, {})


def test_a_copy_of_another_teams_data_is_warned(monkeypatch):
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales": "p-sales", "fin": "p-fin"}.get(c))
    w = bp.advise("run_sql", {"sql": "CREATE TABLE fin.silver_x.orders AS SELECT * FROM sales.gold_core.orders"}, {})
    assert len(w) == 1 and "reference, don't copy" in w[0] and "sales.gold_core.orders" in w[0]
    assert bp.advise("run_sql", {"sql": "INSERT INTO fin.gold_x.t SELECT * FROM fin.product_sales_orders.orders__v1_0"}, {})
    assert bp.advise("run_sql", {"sql": "CREATE TABLE fin.gold_x.t AS SELECT * FROM fin.silver_x.orders"}, {}) == []   # (its own)
    assert bp.advise("run_sql", {"sql": "SELECT * FROM sales.gold_core.orders"}, {}) == []
    assert bp.advise("run_sql", {"sql": "CREATE TABLE gold_x.t AS SELECT * FROM sales.gold_core.orders", "lakehouse": "fin"}, {})


def test_advice_never_breaks_a_call(monkeypatch):
    monkeypatch.setattr(bp, "_copy_warning", lambda *a: 1 / 0)
    assert bp.advise("run_sql", {"sql": "x"}, {}) == []


def test_the_guide_as_a_page():
    body, toc = bp.guide_html()
    assert toc[0] == ("principles", "Principles") and ("item-names", "Item names") in toc
    assert '<h2 id="sharing-and-data-products">' in body and "<table" in body and "<code>bronze_erp</code>" in body
    assert "<script" not in body and body.count("<ul>") >= 10
    assert "One lakehouse per team per stage" in body


def test_the_score_counts_layout_and_names(monkeypatch):
    from app import contracts, copyflags, datagov, forwarding, marks, pipelines as pl, products as pr, readiness
    monkeypatch.setattr(datagov, "inventory", lambda pid: [("sales", "dbo", "a"), ("sales", "silver_x", "b"), ("sales", "gold_core", "c")])
    monkeypatch.setattr(marks, "relied_on", lambda pid: {"table:sales.gold_core.c"})
    monkeypatch.setattr(readiness, "of_tables", lambda pid, t: [{"table": "sales.gold_core.c", "missing": ["a data steward"]}])
    monkeypatch.setattr(copyflags, "open_for", lambda pid: {})
    monkeypatch.setattr(pr, "all_products", lambda: [])
    monkeypatch.setattr(forwarding, "names", lambda c, switched=True: [])
    monkeypatch.setattr(pl, "list_for", lambda pid: [{"name": "pl_bronze_erp", "steps": [{"kind": "copy"}, {"kind": "quality"}]},
                                                      {"name": "load", "steps": [{"kind": "copy"}]}])
    db.init()
    db.x("delete from lakehouses where project_id='p-bp'")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('sales_bronze', 'p-bp', 'w1')")
    items = [{"type": "pipeline", "name": "pl_bronze_erp"}, {"type": "pipeline", "name": "load"}, {"type": "notebook", "name": "nb_silver_x"},
             {"type": "connection", "name": "erp"}, {"type": "report", "name": "Customer Book"}, {"type": "app", "name": "app_call_list"}]
    got = run(bp.score("p-bp", items))
    c = {x["check"]: x for x in got["checks"]}
    assert (c["readiness"]["passed"], c["readiness"]["total"]) == (0, 1)
    assert (c["schemas"]["passed"], c["schemas"]["total"]) == (2, 3) and c["schemas"]["findings"] == ["sales.dbo: rename to bronze_/silver_/gold_<…>"]
    assert (c["landing_quality"]["passed"], c["landing_quality"]["total"]) == (1, 2)
    assert (c["lakehouses"]["passed"], c["lakehouses"]["total"]) == (0, 1)
    assert (c["item_names"]["passed"], c["item_names"]["total"]) == (3, 5) and "app app_call_list" in c["item_names"]["findings"]
    assert c["certified"]["pct"] is None and got["score"] == round(sum(x["pct"] for x in got["checks"] if x["pct"] is not None)
                                                                  / len([x for x in got["checks"] if x["pct"] is not None]))
    db.x("delete from lakehouses where project_id='p-bp'")
    from app import productlife                                           # (a retired product: nothing left to certify)
    monkeypatch.setattr(pr, "all_products", lambda: [{"id": 1, "name": "Orders", "project_id": "p-bp"}, {"id": 2, "name": "Old", "project_id": "p-bp"}])
    monkeypatch.setattr(pr, "latest", lambda i: {"id": i, "tables": []})
    monkeypatch.setattr(pr, "certified", lambda p: False)
    monkeypatch.setattr(pr, "versions", lambda i: [])
    monkeypatch.setattr(productlife, "lines", lambda i: [{"state": "retired" if i == 2 else ""}])
    c = {x["check"]: x for x in run(bp.score("p-bp", items))["checks"]}
    assert (c["certified"]["passed"], c["certified"]["total"], c["certified"]["findings"]) == (0, 1, ["Orders isn't certified"])


def test_what_counts_as_a_landing_pipeline():
    step = lambda kind, **k: {"kind": kind, **k}                       # noqa: E731
    lands = lambda name, *steps: bp._lands({"name": name, "steps": list(steps)})     # noqa: E731
    assert lands("load", step("copy", target="bronze_erp.orders"))
    assert lands("pl_bronze_web", step("notebook", notebook="land")) and lands("PL_Bronze_web", step("script", script="land.py"))
    assert not lands("raw files", step("copy", target="Files/raw")) and not lands("pl_bronze_raw", step("copy", target="Files/raw"))
    assert lands("pl_bronze_raw", step("copy", target="Files/raw"), step("notebook", notebook="land"))
    assert not lands("pl_silver_orders", step("notebook", notebook="build"))
    import json
    assert lands("each", step("foreach", inner=json.dumps([step("copy", target="bronze_erp.x")])))
