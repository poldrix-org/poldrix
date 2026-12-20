"""Copies of another team's data, flagged (copyflags.py, docs/sharing.md): a table written from another domain's
table, a shortcut to one or a product's views is a governance to-do until dismissed with a reason; within a domain, or
from data of no domain, nothing is flagged."""
import asyncio
from types import SimpleNamespace as U

import pytest

from app import copyflags as cf, datagov as g, db, folders, lakefiles, maintenance, marks, openlineage, privatedata, products as pr, quality, shortcuts, tablesecurity
from app.services import ApiError

run = asyncio.run
LAKES = {"sales_lh": "p-sales", "fin_lh": "p-fin", "fin2_lh": "p-fin2", "misc_lh": "p-misc"}


@pytest.fixture
def w(monkeypatch):
    db.init(); folders.init(); marks.init(); g.init(); openlineage.init(); shortcuts.init(); maintenance.init(); pr.init(); tablesecurity.init()
    db.x("delete from table_security where catalog in ('sales_lh', 'fin_lh', 'fin2_lh', 'misc_lh')")
    for t in ("domains", "domain_people", "workspace_domains", "asset_info", "lineage_writes", "copy_flags", "products", "table_maintenance"):
        db.x(f"delete from {t}")
    db.x("delete from shortcuts where catalog in ('sales_lh', 'fin_lh', 'fin2_lh', 'misc_lh')")
    db.x("delete from lakehouses where catalog in ('sales_lh', 'fin_lh', 'fin2_lh', 'misc_lh')")
    for c, pid in LAKES.items():
        db.x("insert into lakehouses (catalog, project_id, warehouse_id, warehouse_name) values (?, ?, ?, ?)", c, pid, f"wh-{c}", c)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: LAKES.get(c))
    sales, fin = g.save_domain(None, "Sales", "", "root"), g.save_domain(None, "Finance", "", "root")
    g.set_person(fin, {"sub": "f", "name": "Fran"}, "steward", True, "root")
    for pid, did in (("p-sales", sales), ("p-fin", fin), ("p-fin2", fin)):
        g.set_workspace_domain(pid, did, "root")
    roles = {"p-fin": {"a": "admin"}}

    async def _roles(pid):
        return roles.get(pid, {})

    async def refresh(pid, force=False):
        pass
    monkeypatch.setattr(g, "_roles", _roles)
    monkeypatch.setattr(g, "refresh", refresh)
    monkeypatch.setattr(privatedata, "tables_with", lambda pid: {})
    monkeypatch.setattr(quality, "list_for", lambda pid, catalog="": [])
    monkeypatch.setattr(tablesecurity, "list_for", lambda pid: [])
    db.x("insert into table_maintenance (catalog, schema_name, table_name) values ('fin_lh', 'dbo', 'revenue'), ('fin_lh', 'dbo', 'budget')")
    return {"sales": sales, "fin": fin}


def wrote(out: str, src: str, via=("pipeline", "7")):
    c, s, t = out.split(".")
    db.x("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine, last_seen) "
         "values (?,?,?,?,?,?,?,?,?,0)", c, s, t, "table", src, via[0], via[1], "ann", "trino")


def test_copies_across_domains_are_flagged_not_within(w):
    wrote("fin_lh.dbo.revenue", "sales_lh.dbo.orders")                   # Sales' table, shared with Finance
    wrote("fin_lh.dbo.revenue", "sales_lh.dbo.orders", ("notebook", "shared/n.ipynb"))
    wrote("fin_lh.dbo.budget", "fin2_lh.dbo.plan")                        # another Finance workspace: one domain
    wrote("fin_lh.dbo.budget", "misc_lh.dbo.rates")                       # a workspace in no domain: can't be told
    wrote("fin_lh.dbo.budget", "fin_lh.dbo.revenue")                      # its own
    f = cf.found()
    assert [(x["table"], x["source"], x["source_domain"], x["domain"]) for x in f] == [("revenue", "sales_lh.dbo.orders", "Sales", "Finance")]
    assert sorted(f[0]["via"]) == ["notebook shared/n.ipynb", "pipeline 7"]
    assert "copied from sales_lh.dbo.orders, Sales's data" in cf.text(f[0]) and "use a view" in cf.text(f[0])
    g.set_table_domain("p-fin", "table:fin_lh.dbo.revenue", w["sales"], "root")        # (given to Sales: one domain with orders, but
    assert [(x["table"], x["source"]) for x in cf.found()] == [("budget", "fin_lh.dbo.revenue")]     # another than budget's now)


def test_shortcuts_and_product_views_name_their_owner(w):
    db.x("insert into shortcuts values ('fin_lh', 'table', 'dbo.orders_sc', '{\"table\": \"sales_lh.dbo.orders\"}', 'ann', 0)")
    db.x("insert into products (slug, name, project_id, catalog, status, tables) values ('sales_orders', 'Sales orders', 'p-sales', 'sales_lh', 'published', '[]')")
    wrote("fin_lh.dbo.revenue", "fin_lh.dbo.orders_sc")
    wrote("fin_lh.dbo.budget", "fin_lh.product_sales_orders.orders__v1_0")
    got = {x["table"]: x["what"] for x in cf.found(["p-fin"])}
    assert got == {"revenue": "fin_lh.dbo.orders_sc, a shortcut to sales_lh.dbo.orders",
                   "budget": "the data product Sales orders (fin_lh.product_sales_orders.orders__v1_0)"}
    assert cf.found(["p-sales"]) == []


def test_in_the_todo_until_dismissed_with_a_reason(w):
    wrote("fin_lh.dbo.revenue", "sales_lh.dbo.orders")
    h = run(g.health("p-fin"))
    rev = next(p for p in h["problems"] if p["table"] == "revenue")
    assert "copied" in rev["kinds"] and any(i.startswith("copied from sales_lh.dbo.orders") for i in rev["issues"])
    names = {"p-fin": "Finance", "p-sales": "Sales"}
    fran = run(g.todo(U(sub="f", kind="creator"), names))                 # Finance's steward
    assert any(r["table"] == "revenue" and "copied" in r["kinds"] for r in fran)
    ann = run(g.todo(U(sub="a", kind="creator"), names))                  # the workspace's admin, in no domain: the copy only
    assert [(r["table"], r["kinds"]) for r in ann] == [("revenue", ["copied"])]
    assert run(g.todo(U(sub="z", kind="creator"), names)) == []
    with pytest.raises(ApiError, match="Say why"):
        cf.dismiss(U(username="ann", name="Ann"), "fin_lh", "dbo", "revenue", "sales_lh.dbo.orders", " ")
    with pytest.raises(ApiError, match="isn't flagged"):
        cf.dismiss(U(username="ann", name="Ann"), "fin_lh", "dbo", "revenue", "sales_lh.dbo.other", "fine")
    cf.dismiss(U(username="ann", name="Ann"), "fin_lh", "dbo", "revenue", "sales_lh.dbo.orders", "Monthly totals, above every row rule")
    assert cf.open_for("p-fin") == {} and run(g.todo(U(sub="a", kind="creator"), names)) == []
    f = cf.of_table("fin_lh", "dbo", "revenue")
    assert f[0]["dismissed"]["by"] == "Ann" and f[0]["dismissed"]["reason"] == "Monthly totals, above every row rule"
    assert cf.may_dismiss({"admin": False, "domain_roles": set()}, {"owner_sub": "o"}, "o")
    assert not cf.may_dismiss({"admin": False, "domain_roles": set()}, {"owner_sub": "o"}, "x")


def _rules(pid, name, rows=False, masks=()):
    import json
    c, s_, t = name.split(".")
    d = {"rows": [{"people": ["*"], "filter": "region = 'EU'"}] if rows else [], "columns": [{"column": m, "mask": "hash", "except": []} for m in masks]}
    db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition, types, changed_by, changed) values (?,?,?,?,?,?,?,0)",
         pid, c, s_, t, json.dumps(d), "{}", "t")


def test_copies_that_lose_rules_are_flagged_in_a_domain_and_a_workspace(w):
    """Within a domain (and in one workspace: silver to gold) a copy is flagged only when it lost rules its source has:
    row rules it doesn't have, or a masked column copied unmasked (what an exempt builder writes)."""
    g.remember_columns("fin_lh", "dbo", "budget", [("id", "bigint"), ("email", "varchar"), ("amount", "double")])
    g.remember_columns("fin_lh", "dbo", "revenue", [("id", "bigint"), ("amount", "double")])
    wrote("fin_lh.dbo.budget", "fin2_lh.dbo.plan")                        # one domain, rules kept: free
    assert cf.found() == []
    _rules("p-fin2", "fin2_lh.dbo.plan", rows=True, masks=("email", "phone"))
    f = cf.found()
    assert len(f) == 1 and not f[0]["across"] and f[0]["lost"] == {"rows": True, "masks": ["email"]}   # (phone isn't in the copy)
    assert "without its row rules and the mask on email" in cf.text(f[0])
    _rules("p-fin", "fin_lh.dbo.budget", rows=True, masks=("email",))
    assert cf.found() == []                                                # (the copy carries them)
    db.x("delete from table_security where catalog='fin_lh'")
    wrote("fin_lh.dbo.revenue", "fin_lh.dbo.budget")                       # in one workspace: budget's mask, no email in revenue
    _rules("p-fin", "fin_lh.dbo.budget", masks=("email",))
    assert [x["table"] for x in cf.found()] == ["budget"]
    g.remember_columns("fin_lh", "dbo", "revenue", [("id", "bigint"), ("email", "varchar")])
    got = {x["table"]: x["lost"] for x in cf.found()}
    assert got["revenue"] == {"masks": ["email"]}
    wrote("misc_lh.dbo.x", "misc_lh.dbo.y")                                # (no domain, no rules: nothing)
    assert "x" not in {x["table"] for x in cf.found()}
