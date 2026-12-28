"""Building: tables to rely on come first, and no page promises a run that won't happen."""
import json
import re

import pytest

from app import agents, db, items, marks, pipelines as pl, productviews

from tablepages import SALES, lake_view, web  # noqa: F401
from test_table_pages import said


def test_certified_schemas_then_gold_then_the_rest_and_bronze_last():
    names = ["s.bronze_erp.a", "s.silver.b", "s.gold_core.z", "s.gold_core.a", "s.other.o", "s.gold.g", "s.silver_ok.x", "s.silver_ok.a"]
    sure = {t: {"certified": True} for t in ("s.gold_core.z", "s.silver_ok.x")}
    assert agents.by_trust(names, sure) == ["s.gold_core.z", "s.gold_core.a", "s.silver_ok.x", "s.silver_ok.a", "s.gold.g", "s.other.o", "s.silver.b", "s.bronze_erp.a"]


def test_of_a_products_views_only_the_newest_version_is_offered():
    old, new, other = "s.product_ref.codes__v1_9", "s.product_ref.codes__v1_10", "s.product_ref.geo__v1_2"
    assert agents.newest_versions([old, new, other, "s.gold.t__v1_0"]) == [new, other, "s.gold.t__v1_0"]
    assert agents.newest_versions([old, new], keep=[old]) == [old, new]


@pytest.fixture
def lake(web, monkeypatch):  # noqa: F811
    async def catalog(user, **_):
        return [{"lakehouse": "sales", "endpoint": "", "schema": s, "name": n, "pid": SALES, "kind": "table"} for s, n in
                (("bronze_erp", "sales"), ("silver", "orders"), ("gold", "fact_sales"), ("gold", "draft"))]
    monkeypatch.setattr(items, "catalog", catalog)
    monkeypatch.setattr("app.aiconfig.allowed", lambda u: True)
    return web


def offered(page):
    return [(m[1], " hidden" in m[0]) for m in re.finditer(r'<label class="agent-trow"[^>]*>\s*<input type="checkbox" name="tables" value="([^"]+)"', page)]


def test_a_new_agent_is_offered_certified_tables(lake):
    marks.save(SALES, "table:sales.gold.fact_sales", "certified", [], "ann", True, reason="ok", until="2099-12-31")
    page = lake.get(f"/w/{SALES}/agents/new").text
    assert offered(page) == [("sales.gold.fact_sales", False), ("sales.gold.draft", True), ("sales.silver.orders", True), ("sales.bronze_erp.sales", True)]
    assert "(1 of 2 certified)" in said(page) and page.index('id="agent-tbl-sure"') < page.index('id="agent-tbl-q"') and page.count('name="certified_only"') == 1
    data = json.loads(re.search(r'id="mb-data">(.*?)</script>', lake.get(f"/w/{SALES}/models/new").text, re.S)[1])
    assert data["certified"] == ["sales.gold.fact_sales"] and data["tables"][0] == "sales.gold.fact_sales" and data["tables"][-1] == "sales.bronze_erp.sales"


def test_a_new_model_knows_which_versions_are_older(lake, monkeypatch):
    """All are in the page (one can still be picked); the builder folds the older ones."""
    async def catalog(user, **_):
        return [{"lakehouse": "sales", "endpoint": "", "schema": "product_ref", "name": n, "pid": SALES, "kind": "table"} for n in ("codes__v1_9", "codes__v1_10", "geo__v1_2")]
    monkeypatch.setattr(items, "catalog", catalog)
    data = json.loads(re.search(r'id="mb-data">(.*?)</script>', lake.get(f"/w/{SALES}/models/new").text, re.S)[1])
    assert data["older"] == ["sales.product_ref.codes__v1_9"] and len(data["tables"]) == 3


def test_without_certified_tables_all_are_offered(lake):
    assert not any(hidden for _, hidden in offered(lake.get(f"/w/{SALES}/agents/new").text))


def test_an_agents_own_table_shows_though_it_isnt_certified(lake):
    aid = agents.save(SALES, None, "Helper", ["sales.silver.orders"], "", "", lake.me, certified_only=True)
    assert dict(offered(lake.get(f"/w/{SALES}/agents/{aid}").text))["sales.silver.orders"] is False


VIEWS = f"/w/{SALES}/lh/sales/lakeviews"


@pytest.fixture
def views(web):  # noqa: F811
    lake_view("sales.silver.orders", ["sales.bronze_erp.sales"], "select 1 as a", 1)
    db.x("insert into lake_view_runs (catalog, trigger, who, status, started, finished, detail) values ('sales','sql','bob','success',1798000000,1798000001,'[]')")
    return web


def test_lake_views_say_there_is_no_schedule_and_open_the_form_on_request(views):
    page = views.get(VIEWS).text
    assert re.search(r"1 of 1 fine Last refreshed 20\S+ \S+\. No schedule : only when somebody or a pipeline does it\.", said(page))
    assert '<details class="lv-new" id="lv-schedule-new"><summary role="button" class="btn small secondary">Schedule refresh…' in page
    assert "Schedule refresh" not in views.as_("cleo").get(VIEWS).text


def test_lake_view_runs_name_people_and_a_failed_view_shows_in_the_head_and_on_the_tab(views):
    db.x("insert into sessions (id, sub, username, name, created_at) values ('s9', 'bob-sub', 'bob', 'Bob Lind', 1)")
    from app import shownames
    shownames.forget()
    db.x("update lake_views set status='failed'")
    db.x("insert into lake_view_runs (catalog, trigger, who, status, started, finished, detail) values ('sales','sql','bob','failed',1798000100,1798000101,'[]')")
    page = views.get(VIEWS).text
    assert '<span class="status failure">0 of 1 fine</span>' in page and "Recent runs last failed" in said(page) and "<small>Bob Lind</small>" in page


@pytest.mark.parametrize("on", [True, False])
def test_a_schedule_that_is_off_promises_nothing(views, on):
    entry = {"cron": "30 3 * * *", **({} if on else {"on": False})}
    db.x("insert into pipelines (project_id, name, steps, settings, created_by, created_at, schedule) values (?,?,?,?,'bob',1,'30 3 * * *')", SALES, "Refresh",
         json.dumps([{"kind": "sql", "name": "r", "lakehouse": "sales", "sql": "REFRESH MATERIALIZED LAKE VIEWS"}]), json.dumps({"schedules": [entry]}))
    assert pl.list_for(SALES)
    page = views.get(VIEWS).text
    assert ("Next: 20" in said(page)) is on and ("It won't run until somebody switches it on." in said(page)) is not on
    assert ("No schedule is on : only" in said(page)) is not on and (page.count("data-off") == 1) is not on


# ── a product's versions ──
def test_the_newest_version_of_each_view_by_number_not_by_name():
    names = ["orders__v1_9", "orders__v1_10", "orders__v2_0", "left__v1_0", "plain", "x__v1"]
    assert productviews.newest("product_sales", names) == ({"orders__v2_0": ("orders", "v2.0"), "left__v1_0": ("left", "v1.0")}, ["orders__v1_10", "orders__v1_9"])
    assert productviews.newest("gold", names) == ({}, []) and productviews.newest("product_x", ["plain"]) == ({}, [])


def test_the_lists_fold_older_versions_and_keep_them_reachable(web, monkeypatch):  # noqa: F811
    names = ["orders__v1_0", "orders__v1_1", "orders__v2_0", "customers__v2_0"]

    async def explore(user, catalog):
        return [{"schema": "gold", "tables": [{"name": "orders__v1_0", "kind": "table"}]}, {"schema": "product_sales", "tables": [{"name": n, "kind": "view"} for n in sorted(names)]}]

    async def tables_of(user, pid, target):
        return {f"product_sales.{n}": ["id bigint"] for n in names} | {"gold.fact": ["id bigint"]}
    monkeypatch.setattr("app.services.explore", explore)
    monkeypatch.setattr("app.sqlai.tables_of", tables_of)
    for url in (f"/w/{SALES}/lh/sales/tree", f"/w/{SALES}/sql-explorer?target=lakehouse:sales"):
        page = web.get(url).text
        now, _, older = page.partition("2 older versions")
        assert older and "orders__v2_0" in now and "orders__v1_1" in older and "orders__v1_0" in older and "orders v2.0" in said(now)
        assert all(n in page for n in names)
    now = web.get(f"/w/{SALES}/lh/sales?schema=product_sales&table=orders__v1_0").text
    assert 'data-k="old:product_sales" open' in now
