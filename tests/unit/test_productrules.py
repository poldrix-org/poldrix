"""Rules on a data product's model: compiled through the model's relationships onto every table, ANDed with the
tables' own rules, and explained to whoever they limit."""
import json

import pytest

from app import db, productrules as prl, tablesecurity as ts
from app.services import ApiError

MODEL = {"tables": [{"name": "customers", "table": "sales.core.dim_customer"}, {"name": "sales", "table": "sales.core.fact_sales"},
                    {"name": "orders", "table": "sales.core.fact_orders"}, {"name": "lines", "table": "sales.core.order_lines"},
                    {"name": "dates", "table": "sales.core.dim_date"}],
         "relationships": [{"from": "sales.customer_id", "to": "customers.customer_id"}, {"from": "orders.customer_id", "to": "customers.customer_id"},
                           {"from": "lines.order_id", "to": "orders.order_id"}, {"from": "sales.invoice_date", "to": "dates.date"},
                           {"from": "customers.first_order_date", "to": "dates.date", "inactive": True}]}
P = {"id": 1, "name": "Sales & orders", "catalog": "sales", "project_id": "s", "owner_name": "Ann",
     "tables": [{"schema": "core", "table": t} for t in ("dim_customer", "fact_sales", "fact_orders", "order_lines", "dim_date")]}


def test_a_rule_reaches_related_tables_through_the_model():
    d = {"rows": [{"name": "Territory", "on": "customers", "people": ["group:g1"], "filter": "sales_territory = 'Southeast'"}], "columns": []}
    c = prl.compile(P, d, MODEL)
    t = c["tables"]
    assert t["sales.core.dim_customer"]["rows"][0]["filter"] == "sales_territory = 'Southeast'"
    assert t["sales.core.fact_sales"]["rows"][0]["filter"] == \
        'customer_id IN (SELECT customer_id FROM "sales"."core"."dim_customer" WHERE (sales_territory = \'Southeast\'))'
    assert t["sales.core.order_lines"]["rows"][0]["filter"] == ('order_id IN (SELECT order_id FROM "sales"."core"."fact_orders" WHERE '
                                                               '(customer_id IN (SELECT customer_id FROM "sales"."core"."dim_customer" WHERE (sales_territory = \'Southeast\'))))')
    assert "sales.core.dim_date" not in t                       # (the calendar doesn't lead to customers: not limited)
    assert ("Territory", "dates") in c["unreached"]
    assert all(r["rule"] == "Territory" for x in t.values() for r in x["rows"])


def test_inactive_relationships_dont_carry_rules():
    d = {"rows": [{"name": "Recent", "on": "dates", "people": ["*"], "filter": "year >= 2026"}], "columns": []}
    t = prl.compile(P, d, MODEL)["tables"]
    assert set(t) == {"sales.core.dim_date", "sales.core.fact_sales"}


def test_masks_hold_on_their_table():
    d = {"rows": [], "columns": [{"name": "No names", "on": "customers", "column": "customer_name", "mask": "redact", "except": ["group:g2"]}]}
    t = prl.compile(P, d, MODEL)["tables"]
    assert list(t) == ["sales.core.dim_customer"] and t["sales.core.dim_customer"]["columns"][0]["rule"] == "No names"


def test_people_are_groups_or_everyone():
    assert prl._people(["group:Southeast sales"], {"group:g1": "Southeast sales"}) == ["group:g1"]
    assert prl._people("*", {}) == ["*"]
    with pytest.raises(ApiError):
        prl._people(["oidc~ann"], {"group:g1": "x"})



def test_a_workspace_means_its_own_identity(monkeypatch):
    """Groups hold people only: "workspace:<name>" is that workspace's identity (its pipelines, the lake views it refreshes
    on change), so a lake view Finance keeps can store what Finance's people may see, and nobody else's identity gains."""
    ws = {"p-fin": "Shop Finance", "p-ops": "Shop Ops"}
    assert prl._people(["group:g1", "workspace:shop finance", "workspace:p-ops"], {"group:g1": "x"}, ws) == ["group:g1", "workspace:p-fin", "workspace:p-ops"]
    with pytest.raises(ApiError, match="no workspace"):
        prl._people(["workspace:Nope"], {}, ws)
    monkeypatch.setattr(db, "q", lambda sql, *a: [{"project_id": "p-fin", "sa_user_id": "id-fin"}, {"project_id": "p-ops", "sa_user_id": "id-ops"}]
                        if "from identities" in sql else [])
    import app.groups as grp
    monkeypatch.setattr(grp, "membership", lambda: {"oidc~grace": {"group:g1"}})
    m = ts.member_of()
    assert m == {"oidc~grace": {"group:g1"}, "oidc~id-fin": {"workspace:p-fin"}, "oidc~id-ops": {"workspace:p-ops"}}
    d = {"rows": [], "columns": [], "model": {"product": "Sales", "owner": "Ann", "rows": [],
                                              "columns": [{"column": "customer_name", "mask": "redact", "except": ["group:g1", "workspace:p-fin"], "rule": "Names"}]}}
    roles = {"oidc~grace": "viewer", "oidc~id-fin": "viewer", "oidc~id-ops": "viewer", "oidc~jamal": "viewer"}
    r = ts.resolve(d, {"customer_name": "varchar"}, roles, {}, [], m)
    assert r["users"]["grace"]["masks"] == {} and r["users"]["id-fin"]["masks"] == {}
    assert set(r["users"]["id-ops"]["masks"]) == {"customer_name"} and set(r["users"]["jamal"]["masks"]) == {"customer_name"}

def test_model_rules_are_anded_with_the_tables_own():
    d = {"rows": [{"people": ["*"], "filter": "region = 'north'"}], "columns": [{"column": "cost", "mask": "null", "except": []}],
         "model": {"product": "Sales & orders", "owner": "Ann",
                   "rows": [{"people": ["group:g1"], "filter": "customer_id IN (SELECT 1)", "rule": "Territory"}],
                   "columns": [{"column": "customer_name", "mask": "redact", "except": ["group:g2"], "rule": "No names"}]}}
    types = {"region": "varchar", "cost": "double", "customer_name": "varchar", "customer_id": "integer"}
    roles = {"oidc~a": "viewer", "oidc~b": "viewer", "oidc~w": "contributor"}
    r = ts.resolve(d, types, roles, {}, [], {"oidc~a": {"group:g1"}, "oidc~b": {"group:g2"}})
    assert r["users"]["a"]["rows"] == ["(region = 'north')", "(customer_id IN (SELECT 1))"]
    assert r["users"]["b"]["rows"] == ["(region = 'north')", "false"]              # (in no product rule's people: none of it)
    assert set(r["users"]["a"]["masks"]) == {"cost", "customer_name"} and set(r["users"]["b"]["masks"]) == {"cost"}
    assert r["default"]["rows"] == ["false"] and "w" in r["exempt"]


def test_limits_are_explained():
    db.init()
    ts.init()
    db.x("delete from table_security")
    d = {"rows": [], "columns": [], "model": {"product": "Sales & orders", "owner": "Ann",
                                              "rows": [{"people": ["group:g1"], "filter": "x = 1", "rule": "Territory"}],
                                              "columns": [{"column": "customer_name", "mask": "redact", "except": [], "rule": "No names"}]}}
    res = ts.resolve(d, {"x": "integer", "customer_name": "varchar"}, {"oidc~a": "viewer"}, {}, [], {"oidc~a": {"group:g1"}})
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved) values (?,?,?,?,?,?,?)",
         "s", "sales", "core", "dim_customer", json.dumps(d), "{}", json.dumps(res))
    lim = ts.for_person("a", "sales.core.dim_customer")
    assert lim["rows"] and "customer_name" in lim["masked"]
    assert "rows: rule Territory of the data product Sales & orders (owner: Ann)" in lim["why"]
    assert "customer_name: masked by rule No names of the data product Sales & orders (owner: Ann)" in lim["why"]
    db.x("delete from table_security")


def test_limits_are_explained_through_shortcuts_and_product_views(monkeypatch):
    """People query a shortcut or a product's view, not the table the rules are on: both answer for the table under them,
    and the owner named is the product's owner now (handed over after its rules were saved: the new one)."""
    from app import products as pr, productsubs
    db.init()
    ts.init()
    db.x("delete from table_security")
    db.x("delete from shortcuts where catalog in ('fin_s', 'fin_v')")
    d = {"rows": [], "columns": [], "model": {"product": "Financial position", "product_id": 7, "owner": "Old owner", "rows": [],
                                              "columns": [{"column": "customer_name", "mask": "redact", "except": [], "rule": "No names"}]}}
    res = ts.resolve(d, {"customer_name": "varchar"}, {"oidc~a": "viewer"}, {}, [], {})
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, resolved) values (?,?,?,?,?,?,?)",
         "f", "fin", "finance", "ar_ageing", json.dumps(d), "{}", json.dumps(res))
    p = {"id": 7, "slug": "fin_pos", "catalog": "fin", "name": "Financial position"}
    monkeypatch.setattr(pr, "all_products", lambda: [p])
    monkeypatch.setattr(productsubs, "version_of", lambda p, a, b: {"tables": [{"schema": "finance", "table": "ar_ageing"}]} if (a, b) == (1, 0) else 1 / 0)
    db.x("insert into shortcuts (catalog, path, kind, source) values (?,?,?,?)", "fin_s", "finance.ar_ageing", "table",
         json.dumps({"table": "fin_v.product_fin_pos.ar_ageing__v1_0"}))
    assert ts.underlying("fin_s.finance.ar_ageing") == ["fin_s.finance.ar_ageing", "fin_v.product_fin_pos.ar_ageing__v1_0", "fin.finance.ar_ageing"]
    assert ts.underlying("fin_v.product_fin_pos.ar_ageing__v2_0") == ["fin_v.product_fin_pos.ar_ageing__v2_0"]   # (no such version)
    real = db.q
    monkeypatch.setattr(db, "q", lambda sql, *a: [{"owner_name": "Elena"}] if "from products" in sql else real(sql, *a))
    for name in ("fin_s.finance.ar_ageing", "fin_v.product_fin_pos.ar_ageing__v1_0", "fin.finance.ar_ageing"):
        lim = ts.for_person("a", name)
        assert lim["masked"] == {"customer_name": ts.MASKS["redact"]}
        assert lim["why"] == ["customer_name: masked by rule No names of the data product Financial position (owner: Elena)"]
    assert ts.for_person("a", "fin_s.other.table") is None
    db.x("delete from shortcuts where catalog in ('fin_s', 'fin_v')")
    db.x("delete from table_security")
