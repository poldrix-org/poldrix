"""Building: tables to rely on come first, and no page promises a run that won't happen."""
import json
import re

import pytest

from app import agents, db, items, marks, pipelines as pl

from tablepages import SALES, lake_view, web  # noqa: F401
from test_table_pages import said


def test_certified_schemas_then_gold_then_the_rest_and_bronze_last():
    names = ["s.bronze_erp.a", "s.silver.b", "s.gold_core.z", "s.gold_core.a", "s.other.o", "s.gold.g", "s.silver_ok.x", "s.silver_ok.a"]
    sure = {t: {"certified": True} for t in ("s.gold_core.z", "s.silver_ok.x")}
    assert agents.by_trust(names, sure) == ["s.gold_core.z", "s.gold_core.a", "s.silver_ok.x", "s.silver_ok.a", "s.gold.g", "s.other.o", "s.silver.b", "s.bronze_erp.a"]


@pytest.fixture
def lake(web, monkeypatch):  # noqa: F811
    async def catalog(user):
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
    assert "No schedule. These views are refreshed only when somebody or a pipeline does it. Last refresh: 20" in said(page)
    assert "<details><summary role=\"button\" class=\"btn small secondary\">Schedule refresh…" in page
    assert "Schedule refresh" not in views.as_("cleo").get(VIEWS).text


@pytest.mark.parametrize("on", [True, False])
def test_a_schedule_that_is_off_promises_nothing(views, on):
    entry = {"cron": "30 3 * * *", **({} if on else {"on": False})}
    db.x("insert into pipelines (project_id, name, steps, settings, created_by, created_at, schedule) values (?,?,?,?,'bob',1,'30 3 * * *')", SALES, "Refresh",
         json.dumps([{"kind": "sql", "name": "r", "lakehouse": "sales", "sql": "REFRESH MATERIALIZED LAKE VIEWS"}]), json.dumps({"schedules": [entry]}))
    assert pl.list_for(SALES)
    page = views.get(VIEWS).text
    assert ("Next: 20" in said(page)) is on and ("It won't run until somebody switches it on." in said(page)) is not on
    assert ("No schedule is on." in said(page)) is not on and (page.count("data-off") == 1) is not on
