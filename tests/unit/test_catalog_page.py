"""The catalog page's order and lines: what's trusted first, a data product's views as one line that links to it."""
from app import db, products
from app.web import status


def _t(schema, name, lakehouse="lh", state="", kind="table", ws="W", **mark):
    return {"workspace": ws, "pid": ws, "lakehouse": lakehouse, "endpoint": lakehouse, "schema": schema, "name": name, "kind": kind, "open": True,
            "mark": {"state": state, "tags": [], **mark} if state else None}


def test_trusted_first_then_gold_before_bronze():
    rows = [_t("bronze_erp", "raw"), _t("misc", "plain"), _t("core", "in_gold_lakehouse", "team_gold"), _t("silver_x", "s"), _t("gold_a", "promoted", state="promoted"),
            _t("bronze_erp", "certified", state="certified"), _t("gold_a", "ran_out", state="certified", expired=True)]
    assert [t["name"] for t in sorted(rows, key=status._trust)] == ["certified", "promoted", "in_gold_lakehouse", "ran_out", "s", "plain", "raw"]


def test_a_products_views_are_one_line():
    db.x("insert into products (slug, name, project_id, catalog, tables, status, owner_name, description) values ('orders','Orders','p','lh','[]','published','Ann','All orders')")
    rows = [_t("product_orders", "sales__v1_0", "a", kind="view"), _t("gold", "x"), _t("product_orders", "sales__v1_1", "a", kind="view"), _t("product_orders", "sales__v1_1", "b", kind="view"),
            _t("product_gone", "y__v1_0", kind="view"), _t("product_orders", "a_table")]
    got = status._product_lines(rows)
    assert [(t.get("product") or {}).get("name") or t["name"] for t in got] == ["Orders", "x", "y__v1_0", "a_table"]
    assert [(v["lakehouse"], v["name"]) for v in got[0]["views"]] == [("a", "sales__v1_0"), ("a", "sales__v1_1"), ("b", "sales__v1_1")]
    assert got[0]["info"]["owner_name"] == "Ann" and products.view_schema(got[0]["product"]) == "product_orders"
