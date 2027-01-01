"""CORE-05 unit tests: End-to-End Column-Level Lineage, Upstream Blast-Radius Analysis,
MCP column_impact/column_lineage tools, and `poldrix impact` CLI."""
import asyncio
import json

import pytest

from app import agents, columnlineage as cl, db, lakeviews, marks, openlineage, products, quality, semantic, services as svc
from app.auth import User
from app.clients import poldrix as cli
from app.services import ApiError

U = User(sid="s1", sub="u-eng", username="eng", name="Software Eng", token="")
run = asyncio.run


def test_parse_target_and_sql_column_edges():
    assert cl.parse_target("Sales.Bronze.Orders.Amount") == ("sales.bronze.orders", "amount")
    assert cl.parse_target("sales.bronze.orders") == ("sales.bronze.orders", None)
    with pytest.raises(ApiError):
        cl.parse_target("sales.only_two")

    # Multi-table CTE + JOIN + derived expression + subquery
    sql = """
    WITH cleaned AS (
        SELECT o.id, o.cust_id, (o.amount - o.discount) AS net_amount, c.region
        FROM sales.bronze.orders o
        JOIN sales.bronze.customers c ON o.cust_id = c.id
    )
    SELECT region, SUM(net_amount) AS net_rev FROM cleaned GROUP BY region
    """
    edges = cl.sql_column_edges(sql, "sales.gold.rev_summary", "sales", "gold")
    pairs = {(e["src_table"], e["src_col"], e["dst_col"], e["kind"]) for e in edges}
    assert ("sales.bronze.orders", "amount", "net_rev", "derived") in pairs
    assert ("sales.bronze.orders", "discount", "net_rev", "derived") in pairs
    assert ("sales.bronze.customers", "region", "region", "direct") in pairs

    # Wildcard SELECT * and table.* and UNION and CTAS
    wc = cl.sql_column_edges("SELECT * FROM sales.bronze.orders", "sales.silver.copy", "sales", "silver")
    assert wc[0]["src_col"] == "*" and wc[0]["dst_col"] == "*" and wc[0]["kind"] == "wildcard"

    sub_wc = cl.sql_column_edges(
        "SELECT s.* FROM (SELECT id, amount FROM sales.bronze.orders) s",
        "sales.silver.subcopy", "sales", "silver",
    )
    assert {e["src_col"] for e in sub_wc} == {"id", "amount"}

    union_edges = cl.sql_column_edges(
        "CREATE TABLE sales.gold.all_amt AS SELECT amount AS total FROM sales.bronze.a UNION ALL SELECT fee AS total FROM sales.bronze.b",
        "sales.gold.all_amt", "sales", "gold",
    )
    assert {(e["src_table"], e["src_col"], e["dst_col"]) for e in union_edges} == {
        ("sales.bronze.a", "amount", "total"),
        ("sales.bronze.b", "fee", "total"),
    }

    # Empty or invalid SQL never crashes
    assert cl.sql_column_edges("", "sales.gold.x") == []
    assert cl.sql_column_edges("NOT VALID SQL (((", "sales.gold.x") == []


@pytest.fixture
def lineage_graph(monkeypatch):
    monkeypatch.setenv("STUDIO_LINEAGE_SIGNING_KEY", "k" * 40)
    db.init()
    marks.init()
    lakeviews.init()
    openlineage.init()
    semantic.init()
    products.init()
    quality.init()
    agents.init()
    for tbl in ("lake_views", "lineage_writes", "semantic_models", "products", "product_versions",
                "quality_checks", "quality_tables", "agents", "item_marks"):
        db.x(f"delete from {tbl}")

    # 1. Two-hop materialized lake views: bronze.orders -> silver.orders_clean -> gold.rev_summary
    db.x(
        "insert into lake_views (catalog, schema_name, name, select_sql, dialect) values (?,?,?,?,?)",
        "sales", "silver", "orders_clean",
        "SELECT o.id, o.cust_id, o.region, (o.amount - o.discount) AS net_amount FROM sales.bronze.orders o",
        "trino",
    )
    db.x(
        "insert into lake_views (catalog, schema_name, name, select_sql, dialect) values (?,?,?,?,?)",
        "sales", "gold", "rev_summary",
        "SELECT region, SUM(net_amount) AS net_rev FROM sales.silver.orders_clean GROUP BY region",
        "trino",
    )

    # 2. OpenLineage table-level consumer written by a PyIceberg notebook
    db.x(
        "insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen, runs) "
        "values (?,?,?,?,?,?,?,?,?,?,?)",
        "sales", "ml", "rev_features", "table", "sales.gold.rev_summary", "notebook", "shared/train.ipynb", "ml", "pyiceberg", 1.0, 1,
    )

    # 3. Certified Semantic Model referencing gold.rev_summary.net_rev + relationship on silver.orders_clean.cust_id
    defn = {
        "tables": [
            {"name": "rev", "table": "sales.gold.rev_summary"},
            {"name": "ord", "table": "sales.silver.orders_clean"},
            {"name": "cust", "table": "sales.bronze.customers"},
        ],
        "measures": [{"name": "total_rev", "table": "rev", "expression": "SUM(rev.net_rev)"}],
        "dimensions": [{"name": "region", "table": "rev", "column": "region"}],
        "relationships": [{"from": "ord.cust_id", "to": "cust.id"}],
    }
    mid = db.x(
        "insert into semantic_models (project_id, name, definition, updated_by, updated_at) values (?,?,?,?,?)",
        "w-sales", "Executive Revenue Model", json.dumps(defn), "admin", 1.0,
    )
    marks.save("w-sales", f"semantic:{mid}", "certified", [], "admin", True, reason="Board KPIs", until="2099-12-31")

    # 4. Certified Published Data Product exposing sales.gold.rev_summary
    prod_id = db.x(
        "insert into products (slug, name, project_id, catalog, description, owner_sub, owner_name, tables, status, created_at, updated_at) "
        "values (?,?,?,?,?,?,?,?,?,?,?)",
        "exec_rev", "Executive Revenue", "w-sales", "sales", "Official revenue", "u1", "Sam",
        json.dumps([{"schema": "gold", "table": "rev_summary"}]), "published", 1.0, 1.0,
    )
    marks.save("w-sales", f"product:{prod_id}", "certified", [], "admin", True, reason="Published", until="2099-12-31", product_ok=True)

    # 5. Data Quality Check on sales.gold.rev_summary.net_rev
    tid = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values (?,?,?,?)",
               "w-sales", "sales", "gold", "rev_summary")
    db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,?,?,?,?)",
         tid, "range", json.dumps(["net_rev"]), json.dumps({"min": "0"}), "fail")

    # 6. Certified-only Data Agent backed by the semantic model
    db.x("insert into agents (project_id, name, tables, instructions, examples, created_by, updated_at, model_id, certified_only) "
         "values (?,?,?,?,?,?,?,?,?)",
         "w-sales", "CFO Agent", "[]", "", "[]", "admin", 1.0, mid, 1)
    return {"pid": "w-sales", "model_id": mid, "product_id": prod_id}


def test_end_to_end_column_impact_and_upstream_lineage(lineage_graph):
    rep = cl.impact("sales.bronze.orders.amount")
    assert rep["severity"] == "breaking"
    assert "BREAKING:" in rep["summary"]

    # Two downstream column hops: bronze.amount -> silver.net_amount -> gold.net_rev
    cols = {(d["table"], d["column"], d["hop"]) for d in rep["downstream_columns"]}
    assert ("sales.silver.orders_clean", "net_amount", 1) in cols
    assert ("sales.gold.rev_summary", "net_rev", 2) in cols

    # OpenLineage notebook table consumer captured
    assert rep["downstream_tables_unparsed"][0]["table"] == "sales.ml.rev_features"

    # Semantic measure, published Data Product, quality check & Data Agent all caught!
    assert any(s["item_kind"] == "measure" and s["item_name"] == "total_rev" and s["certified"] for s in rep["semantic_models"])
    assert any(p["name"] == "Executive Revenue" and p["certified"] for p in rep["data_products"])
    assert any(q["table"] == "sales.gold.rev_summary" and q["kind"] == "range" for q in rep["quality_checks"])
    assert any(a["name"] == "CFO Agent" and a["via"] == "semantic_model" for a in rep["data_agents"])

    # PR-ready Markdown report includes all sections
    md = rep["markdown"]
    assert "🔴 **BREAKING**" in md and "Executive Revenue" in md and "CFO Agent" in md and "total_rev" in md

    # Unrelated column has zero blast radius (SAFE)
    safe = cl.impact("sales.bronze.orders.unused_note")
    assert safe["severity"] == "none" and "🟢 **SAFE**" in safe["markdown"]

    # Relationship & dimension impact checks
    cust_rep = cl.impact("sales.bronze.orders.cust_id")
    assert any(s["item_kind"] == "relationship" for s in cust_rep["semantic_models"])
    reg_rep = cl.impact("sales.bronze.orders.region")
    assert any(s["item_kind"] == "dimension" and s["item_name"] == "region" for s in reg_rep["semantic_models"])

    # Upstream lineage from gold.rev_summary.net_rev traces back to BOTH amount and discount in bronze.orders
    lin = cl.lineage_of("sales.gold.rev_summary.net_rev")
    up_pairs = {(u["table"], u["column"], u["hop"]) for u in lin["upstream_columns"]}
    assert ("sales.silver.orders_clean", "net_amount", 1) in up_pairs
    assert ("sales.bronze.orders", "amount", 2) in up_pairs
    assert ("sales.bronze.orders", "discount", 2) in up_pairs

    # Workspace access scoping filters out unauthorized projects
    scoped = cl.impact("sales.bronze.orders.amount", allowed_projects={"other-ws"})
    assert scoped["semantic_models"] == [] and scoped["data_products"] == [] and scoped["data_agents"] == []
    # ... from the names, not from how bad it is
    assert scoped["severity"] == "breaking" and scoped["hidden"] > 5 and "can't open" in scoped["summary"]


def test_nothing_of_another_workspace_is_named(lineage_graph, monkeypatch):
    from app import lakefiles
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"sales": "w-sales", "secret_hr": "w-hr", "mart": "w-mart"}.get(c))
    view = lambda cat, name, sql: db.x("insert into lake_views (catalog, schema_name, name, select_sql, dialect) values (?,?,?,?,?)", cat, "s", name, sql, "trino")   # noqa: E731
    view("secret_hr", "layoffs", "SELECT amount * 0.9 AS severance FROM sales.bronze.orders WHERE region = 'x'")
    view("mart", "costs", "SELECT severance AS cost FROM secret_hr.s.layoffs")
    db.x("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen, runs) values (?,?,?,?,?,?,?,?,?,?,?)",
         "secret_hr", "s", "export", "table", "sales.bronze.orders", "notebook", "secret_plan.ipynb", "x", "spark", 1.0, 1)
    down = cl.impact("sales.bronze.orders.amount", allowed_projects={"w-sales", "w-mart"})
    up = cl.lineage_of("mart.s.costs.cost", allowed_projects={"w-sales", "w-mart"})
    for got in (down, up):
        text = json.dumps(got)
        assert "secret" not in text and "layoffs" not in text and "severance" not in text and "0.9" not in text
    assert down["hidden"] >= 2 and any(d["table"] == "mart.s.costs" for d in down["downstream_columns"])
    assert [u["table"] for u in up["upstream_columns"]] == ["sales.bronze.orders"] * len(up["upstream_columns"]) and up["upstream_hidden"] == 1


@pytest.mark.parametrize("sql, column", [
    ("SELECT id FROM sales.b.t WHERE status = 'x'", "status"),
    ("SELECT t.id FROM sales.b.t JOIN sales.b.u ON t.status = u.k", "status"),
    ("SELECT t.id FROM sales.b.t JOIN sales.b.u USING (status)", "status"),
    ("SELECT count(*) AS n FROM sales.b.t GROUP BY status", "status"),
    ("SELECT id FROM sales.b.t GROUP BY id HAVING max(status) > 1", "status"),
    ("SELECT id FROM sales.b.t ORDER BY status LIMIT 5", "status"),
    ("WITH a AS (SELECT id FROM sales.b.t WHERE status = 1) SELECT id FROM a", "status"),
    ("WITH a AS (SELECT id, status AS st FROM sales.b.t) SELECT id FROM a WHERE st = 1", "status"),
    ("SELECT id FROM sales.b.u WHERE EXISTS (SELECT 1 FROM sales.b.t WHERE t.status = u.id)", "status"),
    ("SELECT id FROM sales.b.u WHERE id IN (SELECT status FROM sales.b.t)", "status"),
    ("SELECT id FROM (SELECT id FROM sales.b.t WHERE Status = 1) x UNION SELECT 1", "status"),
])
def test_columns_a_view_only_needs_are_dependencies(lineage_graph, sql, column):
    db.x("insert into lake_views (catalog, schema_name, name, select_sql, dialect) values (?,?,?,?,?)", "sales", "g", "v", sql, "trino")
    got = cl.impact(f"sales.b.t.{column}")
    assert got["severity"] != "none" and any(d["table"] == "sales.g.v" for d in got["downstream_columns"]), got["summary"]
    assert cl.impact("sales.b.t.never_used")["severity"] == "none"


def test_unions_in_ctes_go_by_place_and_unread_sql_still_counts(lineage_graph):
    edges = cl.sql_column_edges("WITH a AS (SELECT x AS k, y FROM s.b.t UNION ALL SELECT p, q FROM s.b.u) SELECT y FROM a", "s.g.v")
    assert {(e["src_table"], e["src_col"]) for e in edges if e["dst_col"] == "y"} == {("s.b.t", "y"), ("s.b.u", "q")}
    db.x("insert into lake_views (catalog, schema_name, name, select_sql, dialect) values (?,?,?,?,?)",
         "sales", "g", "odd", "SELECT FROM WHERE ((( sales.b.gadgets", "trino")
    got = cl.impact("sales.b.gadgets.id")
    assert got["severity"] == "warning" and got["downstream_tables_unparsed"][0]["table"] == "sales.g.odd"
    assert cl.impact("sales.b.other.id")["severity"] == "none"


def test_mcp_and_cli_impact_commands(lineage_graph, monkeypatch, capsys):
    from app import mcp_server as ms
    monkeypatch.setattr(ms, "me", lambda: U)
    async def _lh(lh):
        return "w-sales"
    mine = ["w-sales"]
    async def _workspaces(u):
        return [{"project-id": x} for x in mine]
    from app import lakefiles
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "w-sales" if c == "sales" else None)
    monkeypatch.setattr(ms, "_lh", _lh)
    monkeypatch.setattr(svc, "my_workspaces", _workspaces)

    mcp_imp = run(ms.column_impact("sales.bronze.orders.amount"))
    assert mcp_imp["severity"] == "breaking" and len(mcp_imp["data_products"]) == 1
    mcp_lin = run(ms.column_lineage("sales.gold.rev_summary.net_rev"))
    assert len(mcp_lin["upstream_columns"]) >= 3

    # CLI: poldrix impact <target> [--fail-on-breaking | --markdown | --json | --fail-on-any]
    monkeypatch.setattr(cli, "call", lambda ep, **kw: cl.impact(kw["target"], max_depth=kw.get("max_depth", 10)))

    assert cli.main(["impact", "sales.bronze.orders.amount", "--fail-on-breaking"]) == 2
    out_plain = capsys.readouterr().out
    assert "BREAKING:" in out_plain and "Executive Revenue" in out_plain and "CFO Agent" in out_plain

    assert cli.main(["impact", "sales.bronze.orders.amount", "--markdown"]) == 0
    assert "### Poldrix Schema Impact: `sales.bronze.orders.amount`" in capsys.readouterr().out

    assert cli.main(["impact", "sales.bronze.orders.amount", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["severity"] == "breaking"

    assert cli.main(["impact", "sales.bronze.orders.unused_note", "--fail-on-any"]) == 0
    assert "No downstream consumers" in capsys.readouterr().out


def test_impact_goes_on_through_the_views_of_a_table_a_notebook_wrote(lineage_graph):
    """staging.orders -(notebook)-> bronze.orders -(lake views)-> gold.rev_summary, which a certified model reads."""
    db.x("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen, runs) "
         "values (?,?,?,?,?,?,?,?,?,?,?)", "sales", "bronze", "orders", "table", "sales.staging.orders", "notebook", "shared/load.ipynb", "ml", "pyiceberg", 1.0, 1)
    rep = cl.impact("sales.staging.orders.amount")
    hops = {d["table"]: d["hop"] for d in rep["downstream_tables_unparsed"]}
    assert hops["sales.bronze.orders"] == 1 and hops["sales.silver.orders_clean"] == 2 and hops["sales.gold.rev_summary"] == 3
    assert rep["severity"] == "breaking" and any(s["certified"] for s in rep["semantic_models"]) and rep["data_products"]
