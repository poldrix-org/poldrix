"""The demand map (demand.py, docs/demand-map.md): what other workspaces read of a lakehouse's tables, which columns, how
they join them, the measures they rebuild, and the products that suggests."""
import asyncio
import json
import re
import time
from types import SimpleNamespace as U

import pytest

from app import (agents, apps, datagov, db, demand, insights, items, lakefiles, maintenance, nbstore, openlineage, productsubs, semantic, services as svc,
                 sharing, shortcuts)
from app.services import ApiError

ADMIN = U(sub="s-admin", username="admin", name="Admin", kind="admin")
DANA = U(sub="s-dana", username="dana", name="Dana", kind="user")         # owner of the IT domain
EVE = U(sub="s-eve", username="eve", name="Eve", kind="user")             # nobody in particular
NAMES = {"p-it": "Data & IT", "p-sales": "Sales", "p-fin": "Finance", "p-ops": "Operations"}
LAKES = {"gold": "p-it", "sales_lh": "p-sales", "fin_lh": "p-fin", "ops_lh": "p-ops"}
SALES = "gold.core.fact_sales"
CUST = "gold.core.dim_customer"
DATE = "gold.core.dim_date"


@pytest.fixture(autouse=True)
def setup(monkeypatch):
    db.init(); items.init(); agents.init(); apps.init(); semantic.init(); insights.init(); openlineage.init(); sharing.init()
    shortcuts.init(); productsubs.init(); datagov.init(); maintenance.init(); demand.forget()
    for t in ("queries", "agents", "apps", "semantic_models", "trino_queries", "lineage_writes", "table_shares", "shortcuts", "product_subs",
              "products", "product_versions", "table_columns", "domains", "domain_people", "workspace_domains", "identities"):
        db.x(f"delete from {t}")
    db.x("delete from pipelines where project_id in ('p-it', 'p-sales', 'p-fin', 'p-ops')")
    db.x(f"delete from table_maintenance where catalog in ({','.join('?' * len(LAKES))})", *LAKES)
    db.x(f"delete from lakehouses where catalog in ({','.join('?' * len(LAKES))})", *LAKES)
    for c, p in LAKES.items():
        db.x("insert into lakehouses (catalog, project_id, warehouse_id) values (?,?,?)", c, p, "wh-" + c)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: LAKES.get(c))

    async def names(pid=None):
        return dict(NAMES)
    monkeypatch.setattr(datagov, "workspace_names", names)

    async def no_files(pid):
        return []
    monkeypatch.setattr(nbstore, "list_files", no_files)

    async def allowed(user, pid):
        return set()
    monkeypatch.setattr(svc, "allowed", allowed)
    datagov.remember_columns("gold", "core", "fact_sales", [("order_id", "bigint"), ("customer_id", "bigint"), ("date_key", "date"),
                                                           ("revenue", "decimal(12,2)"), ("cost", "decimal(12,2)"), ("qty", "integer")])
    datagov.remember_columns("gold", "core", "dim_customer", [("customer_id", "bigint"), ("name", "varchar"), ("region", "varchar"),
                                                             ("email", "varchar")])
    datagov.remember_columns("gold", "core", "dim_date", [("date_key", "date"), ("year", "integer")])
    datagov.remember_columns("gold", "core", "only_ours", [("x", "integer")])
    for t in ("fact_sales", "dim_customer", "dim_date"):                  # shared with Sales and Finance; Sales reads through shortcuts
        for to in ("p-sales", "p-fin"):
            db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, table_id) values (?,?,?,?,?,?,?,?)",
                 "p-it", "gold", "core", t, to, "admin", 0, "tid-" + t)
    shortcuts._record("sales_lh", "table", "dbo.sales", {"table": SALES}, "s")
    shortcuts._record("sales_lh", "table", "dbo.customers", {"table": CUST}, "s")
    # Sales: through its shortcuts, names without their tables where they're clear
    db.x("insert into queries (project_id, name, target, sql) values (?,?,?,?)", "p-sales", "Margin by region", "lakehouse:sales_lh",
         "select c.region, sum(s.revenue - s.cost) as margin\nfrom dbo.sales s join customers c on s.customer_id = c.customer_id\ngroup by c.region")
    # Finance: the full names, the other way round, its own spelling
    db.x("insert into queries (project_id, name, target, sql) values (?,?,?,?)", "p-fin", "Customer margin", "lakehouse:fin_lh",
         "SELECT name, SUM(revenue - cost) AS m FROM gold.core.dim_customer d JOIN gold.core.fact_sales f ON d.customer_id = f.customer_id "
         "GROUP BY name")
    db.x("insert into queries (project_id, name, target, sql) values (?,?,?,?)", "p-fin", "By year", "lakehouse:fin_lh",
         "select y.year, sum(f.qty) from gold.core.fact_sales f, gold.core.dim_date y where f.date_key = y.date_key group by 1")
    yield


def _map(user=ADMIN, scope="lakehouse:gold"):
    return asyncio.run(demand.demand_map(user, scope))


def _table(m, fqn):
    return next(t for t in m["tables"] if t["table"] == fqn)


def test_columns_each_workspace_uses():
    m = _map()
    s = _table(m, SALES)
    assert s["workspace"] == "Data & IT" and s["readers"] == 2
    by = {c["workspace"]: c for c in s["consumers"]}
    assert by["Sales"]["columns"] == ["cost", "customer_id", "revenue"] and by["Sales"]["items"] == {"query": ["Margin by region"]}
    assert by["Finance"]["columns"] == ["cost", "customer_id", "date_key", "qty", "revenue"]
    assert s["columns_unused"] == ["order_id"]                         # (nobody reads it: the product can leave it out)
    c = _table(m, CUST)
    assert {x["workspace"]: x["columns"] for x in c["consumers"]} == {"Finance": ["customer_id", "name"], "Sales": ["customer_id", "region"]}
    assert c["reach"] == {"share": ["Finance", "Sales"], "shortcut": ["Sales"]}
    assert "gold.core.only_ours" not in {t["table"] for t in m["tables"]}  # (not shared, not read by others)


def test_joins_counted_per_workspace():
    m = _map()
    j = _table(m, SALES)["joins"]
    assert j[0] == {"with": CUST, "on": "core.fact_sales.customer_id = core.dim_customer.customer_id", "workspaces": ["Finance", "Sales"], "uses": 2}
    assert {"with": DATE, "on": "core.fact_sales.date_key = core.dim_date.date_key", "workspaces": ["Finance"], "uses": 1} in j


def test_measures_rebuilt_in_two_workspaces():
    m = _map()
    assert m["measures"] == [{"expression": "sum(fact_sales.revenue - fact_sales.cost)", "tables": [SALES], "workspaces": ["Finance", "Sales"]}]
    assert "sum(fact_sales.qty)" in {x["expression"] for x in _table(m, SALES)["measures"]}   # (one workspace's: listed with its table)


def test_one_candidate_product():
    m = _map()
    assert len(m["candidates"]) == 1
    c = m["candidates"][0]
    assert c["tables"] == [CUST, SALES] and c["lakehouses"] == ["gold"] and c["owners"] == ["Data & IT"]
    assert c["consumers"] == ["Finance", "Sales"]
    assert c["relationships"] == [{"from": f"{CUST}.customer_id", "to": f"{SALES}.customer_id", "workspaces": ["Finance", "Sales"]}]
    assert c["measures"] == [{"expression": "sum(fact_sales.revenue - fact_sales.cost)", "workspaces": ["Finance", "Sales"]}]
    assert c["columns"][CUST] == ["customer_id", "name", "region"]     # (dim_date: one workspace joins it, so it's not in the group)


def test_query_history_counts_people_and_runs():
    now = time.time()
    for i, sub in enumerate(("s-ann", "s-ann", "s-bob")):
        db.x("insert into trino_queries (query_id, at, sub, source, type, state, catalog, projects, tables, sql, shape, wall, cpu, queued, bytes, rows, memory, error) "
             "values (?,?,?,?,?,?,?,?,?,?,?,0,0,0,0,0,0,'')", f"q{i}", now - 3600 * i, sub, "Apache Superset", "SELECT", "FINISHED", "fin_lh",
             ",p-fin,p-it,", SALES, "select sum(qty * 2) from gold.core.fact_sales", "shape-a" if sub == "s-ann" else "shape-b")
    db.x("insert into trino_queries (query_id, at, sub, catalog, projects, tables, sql, shape, error) values ('old', ?, 's-cid', 'fin_lh', ',p-fin,p-it,', ?, 'select 1', 'x', '')",
         now - 100 * 86400, SALES)                                         # (older than 90 days: not counted)
    s = _table(_map(), SALES)
    fin = next(c for c in s["consumers"] if c["workspace"] == "Finance")
    assert (fin["people"], fin["queries"], fin["runs"]) == (2, 2, 3)
    assert any(x["expression"] == "sum(fact_sales.qty * 2)" for x in s["measures"])     # (the history's SQL is read too)


def test_lineage_items_by_kind():
    openlineage.record("ops_lh", "dbo", "daily_sales", "table", SALES, "pipeline", "77", "ops-bot", "trino")
    db.x("insert into pipelines (id, project_id, name, steps) values (77, 'p-ops', 'Daily copy', '[]')")
    s = _table(_map(), SALES)
    ops = next(c for c in s["consumers"] if c["workspace"] == "Operations")
    assert ops["items"] == {"pipeline": ["Daily copy → dbo.daily_sales"]}


def test_semantic_model_and_notebook(monkeypatch):
    semantic.init()
    d = {"tables": [{"name": "sales", "table": "sales_lh.dbo.sales"}, {"name": "customers", "table": "sales_lh.dbo.customers"}],
         "relationships": [{"from": "sales.customer_id", "to": "customers.customer_id"}],
         "measures": [{"name": "margin", "table": "sales", "expression": "sum(cost - revenue)"}]}
    db.x("insert into semantic_models (project_id, name, definition) values ('p-sales', 'sales_model', ?)", json.dumps(d))
    nb = {"cells": [{"cell_type": "code", "source": ['import poldrix; spark = poldrix.lakehouse("fin_lh").spark()']},
                    {"cell_type": "code", "source": ["df = spark.sql(\"select email from gold.core.dim_customer\")"]},
                    {"cell_type": "code", "source": ["%%sql\nselect region, count(*) from gold.core.dim_customer group by region"]}]}

    async def files(pid):
        return [{"name": "Churn.ipynb"}] if pid == "p-fin" else []

    async def read(pid, name):
        return json.dumps(nb).encode(), "e"
    monkeypatch.setattr(nbstore, "list_files", files)
    monkeypatch.setattr(nbstore, "read", read)
    m = _map()
    sales = next(c for c in _table(m, SALES)["consumers"] if c["workspace"] == "Sales")
    assert sales["items"] == {"query": ["Margin by region"], "semantic model": ["sales_model"]}
    fin = next(c for c in _table(m, CUST)["consumers"] if c["workspace"] == "Finance")
    assert fin["items"]["notebook"] == ["Churn"] and "email" in fin["columns"] and "region" in fin["columns"]
    # cost - revenue is not revenue - cost: not the same measure; but revenue + cost would be cost + revenue
    assert len(m["measures"]) == 1


def test_who_may_see_it():
    with pytest.raises(ApiError):
        _map(EVE)
    did = datagov.save_domain(None, "IT", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    db.x("insert into workspace_domains values ('p-it', ?, 'admin', 0)", did)
    assert _map(DANA)["candidates"] and _map(DANA, f"domain:{did}")["scope"]["name"] == "IT"
    with pytest.raises(ApiError):
        _map(EVE, f"domain:{did}")
    assert _map(ADMIN, "workspace:p-it")["scope"]["lakehouses"] == ["gold"]


def test_the_mcp_tool():
    from mcp.server.mcpserver.exceptions import ToolError
    from app import mcp_server
    from app.auth import User
    did = datagov.save_domain(None, "IT", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    db.x("insert into workspace_domains values ('p-it', ?, 'admin', 0)", did)
    dana, eve = (User(sid="", sub=x.sub, username=x.username, name="", token="t") for x in (DANA, EVE))
    with mcp_server.acting_as(dana):
        m = asyncio.run(mcp_server.demand_map(workspace="Data & IT"))
        assert m["scope"]["lakehouses"] == ["gold"] and len(m["candidates"]) == 1 and m["limits"]
        assert asyncio.run(mcp_server.demand_map(domain="it"))["scope"]["name"] == "IT"
        with pytest.raises(ToolError):
            asyncio.run(mcp_server.demand_map(lakehouse="gold", domain="IT"))
    with mcp_server.acting_as(eve), pytest.raises(ToolError, match="admins"):
        asyncio.run(mcp_server.demand_map(lakehouse="gold"))


def test_parsing_on_its_own():
    known = {SALES: {"revenue", "cost", "customer_id"}, CUST: {"customer_id", "region"}}
    res = lambda parts: {("gold", "core", "fact_sales"): SALES, ("x", "dbo", "c"): CUST}.get(tuple(parts))   # noqa: E731
    r = demand.analyse("select region, revenue * 1.2 from gold.core.fact_sales join x.dbo.c using (customer_id)", res, lambda f: known.get(f, set()))
    assert r["joins"] == {(CUST, "customer_id", SALES, "customer_id")}
    assert r["columns"] == {CUST: {"region", "customer_id"}, SALES: {"revenue", "customer_id"}}
    assert [m["text"] for m in r["measures"].values()] == ["fact_sales.revenue * 1.2"]
    again = demand.analyse("select 1.2 * f.REVENUE as gross from gold.core.fact_sales f", res, lambda f: known.get(f, set()))
    assert set(again["measures"]) == set(r["measures"])               # (the same measure, however it's written)
    assert demand.analyse("select * from gold.core.fact_sales", res)["columns"] == {SALES: {"*"}}
    assert demand.analyse("select broken from from gold.core.fact_sales ((", res)["tables"] == {SALES}
    p = demand.analyse_python('t = spark.table("gold.core.fact_sales")\nq = f"select cost from gold.core.fact_sales where d = \'{d}\'"', res,
                              lambda f: known.get(f, set()))
    assert p["tables"] == {SALES} and p["columns"] == {SALES: {"cost"}}    # (d: not a column it has)


def test_a_shared_dimension_doesnt_make_one_big_product():
    """Two stars sharing a date table: two candidates, the date table in each (a group above MOST_IN_GROUP is split at its hub)."""
    facts = {"f_sales": ["d_cust", "d_item", "d_store", "d_rep"], "f_stock": ["d_item2", "d_wh", "d_bin", "d_sup"]}
    tabs = [f"lh.s.{t}" for t in [*facts, *[d for ds in facts.values() for d in ds], "d_date"]]
    m = demand.Map({t: {"pid": "p", "catalog": "lh", "schema": "s", "table": t.rsplit(".", 1)[1], "columns": []} for t in tabs})
    for f, ds in facts.items():
        for ws in ("a", "b"):
            r = demand.empty()
            r["tables"] = {f"lh.s.{f}", "lh.s.d_date", *(f"lh.s.{d}" for d in ds)}
            r["joins"] = {demand.join_key(f"lh.s.{f}", "k", f"lh.s.{d}", "k") for d in [*ds, "d_date"]}
            m.add(ws, r, "query", f)
    got = [c["tables"] for c in demand.candidates(m)]
    assert len(got) == 2 and all("lh.s.d_date" in g and len(g) == 6 for g in got)


def test_the_page_and_a_draft_from_a_candidate(monkeypatch):
    """Governance › Demand map for a domain's owner: the tables, the candidate's card, and its button filling in the draft page."""
    import urllib.parse
    from fastapi.testclient import TestClient
    from app import main, tenant
    from app.auth import User, current_user
    from app.web import governance as web_gov, products as web_products
    dana = User(sid="s9", sub=DANA.sub, username="dana", name="Dana", token="t")
    did = datagov.save_domain(None, "IT", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    db.x("insert into workspace_domains values ('p-it', ?, 'admin', 0)", did)

    async def names():
        return dict(NAMES)

    async def wss(user):
        return [{"project-id": "p-it", "project-name": "Data & IT"}]

    async def access(user, pid):
        return (True, True)

    async def member(user, pid):
        return True
    for mod in (main, web_gov, web_products):
        monkeypatch.setattr(mod, "_all_workspaces", names, raising=False)
    monkeypatch.setattr(svc, "workspaces", wss)
    monkeypatch.setattr(svc, "is_member", member)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    monkeypatch.setattr(tenant, "require", lambda *a: None)
    main.app.dependency_overrides[current_user] = lambda: dana
    try:
        with TestClient(main.app) as c:
            r = c.get("/governance/demand")
            assert r.status_code == 200 and 'value="domain:' in r.text and 'value="lakehouse:gold"' in r.text
            r = c.get("/governance/demand?scope=lakehouse:gold")
            assert r.status_code == 200 and "Candidate products" in r.text and "core.fact_sales.customer_id = core.dim_customer.customer_id" in r.text
            assert "How it works" in r.text and '<th>Joins</th>' in r.text and "2 workspaces</b>" in r.text.split('dm-cands')[1]
            link = re.search(r'href="(/products/new\?[^"]+)"', r.text).group(1).replace("&amp;", "&")
            q = urllib.parse.parse_qs(urllib.parse.urlparse(link).query)
            assert q["ws"] == ["p-it"] and q["lakehouse"] == ["gold"]
            assert q["t"] == ["core.dim_customer:customer_id,name,region", "core.fact_sales:cost,customer_id,date_key,qty,revenue"]
            assert "sum(fact_sales.revenue - fact_sales.cost)" in q["description"][0]
            r = c.get(link)
            assert r.status_code == 200
            assert re.search(r'name="c:core.dim_customer" value="region" checked', r.text)
            assert not re.search(r'name="c:core.dim_customer" value="email" checked', r.text)
            assert 'name="t" value="core.only_ours" checked' not in r.text and "Read by Finance, Sales." in r.text
    finally:
        main.app.dependency_overrides.clear()


def test_a_workspace_made_a_moment_ago_is_read(monkeypatch):
    """The names are a list kept for a minute: a reader not on it yet (made since) gets it read again, not left out."""
    asked = []

    async def names(pid=None):
        asked.append(pid)
        return {k: v for k, v in NAMES.items() if k != "p-fin" or pid}
    monkeypatch.setattr(datagov, "workspace_names", names)
    j = _table(_map(), SALES)["joins"]
    assert j[0]["workspaces"] == ["Finance", "Sales"] and "p-fin" in asked


# ── who reads a table, for its own workspace's people (a product's draft, the hand-over form) ───────────────────────
def test_readers_per_table_name_only_workspaces_the_person_sees(monkeypatch):
    async def writes(user, pid):
        return (user is EVE, user is EVE and pid == "p-it")

    async def mine(user):
        return [{"project-id": p, "project-name": NAMES[p]} for p in ("p-it", "p-fin")]
    monkeypatch.setattr(nbstore, "access", writes)
    monkeypatch.setattr(svc, "my_workspaces", mine)
    got = asyncio.run(demand.readers(EVE, "gold"))
    t = got["tables"]["core.fact_sales"]
    assert not got["see"] and t["workspaces"] == 2 and t["hidden"] == 1 and t["of"] == 6
    assert [x["name"] for x in t["by"]] == ["Finance", ""] and "Sales" not in json.dumps(got) and "revenue" in t["by"][0]["columns"]
    assert [x["name"] for x in asyncio.run(demand.readers(ADMIN, "gold"))["tables"]["core.fact_sales"]["by"]] == ["Finance", "Sales"]
    async def before(pid=None):                                                     # (Finance was made a moment ago)
        return {k: v for k, v in NAMES.items() if k != "p-fin"}
    with monkeypatch.context() as mp:
        mp.setattr(datagov, "workspace_names", before)
        assert asyncio.run(demand.readers(EVE, "gold"))["tables"]["core.fact_sales"]["hidden"] == 1
    monkeypatch.setattr(nbstore, "access", lambda user, pid: asyncio.sleep(0, (True, False)))
    with pytest.raises(ApiError, match="write"):
        asyncio.run(demand.readers(EVE, "gold"))


def test_a_candidate_that_is_a_product_already_isnt_made_again(monkeypatch):
    before = _map()
    assert before["candidates"] and before["in_products"] == []
    demand.forget()
    monkeypatch.setattr(demand, "in_products", lambda cats: {SALES, CUST, DATE})
    after = _map()
    assert after["candidates"] == [] and set(after["in_products"]) <= {SALES, CUST, DATE} and after["in_products"]
