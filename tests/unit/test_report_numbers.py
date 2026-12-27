"""About these numbers, and the warning above a report: what is said, to whom, and that nothing is made up."""
import json
import time

import pytest

from app import datagov, db, reports

from tablepages import FINANCE, SALES, table_checks, web  # noqa: F401
from test_table_pages import said

FACT = "sales.gold.fact_sales"
SUM = {"expressionType": "SIMPLE", "aggregate": "SUM", "column": {"column_name": "amount"}, "label": "SUM(amount)"}
AVG = {"expressionType": "SQL", "sqlExpression": "avg(margin_pct)", "label": "Average margin", "hasCustomLabel": True}


@pytest.fixture
def report(web, monkeypatch):  # noqa: F811
    web.charts = [{"id": 1, "name": "Revenue", "form": {"datasource": "5__table", "metric": SUM}},
                  {"id": 2, "name": "Orders by day", "form": {"datasource": "5__table", "metrics": ["count"], "groupby": ["day"]}},
                  {"id": 3, "name": "Margin", "form": {"datasource": "5__table", "metrics": [AVG]}}]
    web.datasets = {5: FACT}

    class Superset:
        def __init__(self, user): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def dashboard(self, i): return {"dashboard_title": "Sales Today", "json_metadata": "{}"}
        async def forms(self, i): return web.charts
        async def datasets(self, i): return web.datasets

    async def tables_of(user, i):
        return sorted(web.datasets.values())

    async def nothing(*a, **k):
        return None
    monkeypatch.setattr(reports, "Superset", Superset)
    monkeypatch.setattr(reports, "linked", lambda pid: [{"dashboard_id": 7, "title": "Sales Today"}] if pid == SALES else [])
    monkeypatch.setattr(reports, "tables_of", tables_of)
    monkeypatch.setattr("app.web.report_page._no_reader", nothing)
    monkeypatch.setattr("app.web.report_page._share_box", nothing)
    datagov.save_info(SALES, f"table:{FACT}", "x", description="Sales", owner={"sub": "ann", "name": "Ann Bell"})
    return web


def numbers(web):  # noqa: F811
    return said(web.get(f"/w/{SALES}/report/7/numbers").text)


def test_words_come_from_the_model_the_glossary_and_the_column(report):
    model = {"tables": [{"name": "f", "table": FACT}], "measures": [{"name": "revenue", "table": "f", "expression": "sum(amount)", "description": "What we invoiced, without tax."}],
             "dimensions": [], "relationships": []}
    db.x("insert into semantic_models (project_id, name, definition) values (?,?,?)", SALES, "sales", json.dumps(model))
    datagov.save_term(None, "Average margin", "Margin as a share of revenue.", "", None, "approved", "x")
    got = numbers(report)
    assert "Amount What we invoiced, without tax. fact_sales" in got and "Average margin Margin as a share of revenue. fact_sales" in got
    assert "Orders by day not described yet fact_sales" in got and "Ann Bell answers for this data." in got
    got = numbers(report.as_("cleo"))                                             # (who can't describe it sees only what's known)
    assert "What we invoiced" in got and "Orders by day" not in got and "not described" not in got


def test_a_columns_own_description_is_the_last_word(report):
    datagov.save_column(SALES, f"table:{FACT}", "amount", "The line's amount.", None, "x", label="Line amount")
    assert "Line amount The line's amount. fact_sales" in numbers(report)


def test_a_draft_term_is_not_a_definition(report):
    datagov.save_term(None, "Average margin", "A first try.", "", None, "draft", "x")
    assert "A first try" not in numbers(report) and "Average margin not described yet" in numbers(report)


def test_tables_the_person_cant_see_stay_unnamed(report):
    report.datasets = {5: "finance.core.ledger"}
    datagov.save_info(FINANCE, "table:finance.core.ledger", "x", description="Secret", owner={"sub": "dan", "name": "Dan Vos"})
    datagov.save_column(FINANCE, "table:finance.core.ledger", "amount", "Secret amounts.", None, "x")
    got = numbers(report)
    assert "a table of another workspace" in got and not any(x in got for x in ("ledger", "Secret", "Dan Vos"))
    assert numbers(report.as_("cleo")) == "About these numbers Close Nobody has described this report's numbers yet. Each person sees only the data they may read, so two people can see different numbers here."


def test_nothing_from_a_lakehouse_and_superset_away(report, monkeypatch):
    report.datasets = {}
    assert "No chart of this report shows a number from a lakehouse table." in numbers(report)

    async def away(self, i):
        raise RuntimeError("connection refused at 10.0.0.1")
    monkeypatch.setattr(reports.Superset, "forms", away)
    assert "couldn't be read just now" in numbers(report) and "10.0.0.1" not in numbers(report)
    assert report.get(f"/w/{SALES}/report/8/numbers").status_code >= 400


def test_the_warning_is_closed_for_this_person_only_and_the_badge_stays(report):
    now = time.time()
    table_checks(FACT, ("range", ["margin_pct"], {"min": 0}, 0, "fail", {"in_scope": 270552, "passed": 269917, "pct": 99.77}),
                 ("fresh", ["day"], {"hours": 72}, 1, "fail", {"upto": "2025-12-26", "value": now}))
    page = report.get(f"/w/{SALES}/report/7").text
    line = said(page[page.index('id="data-line"'):].split("</p>")[0].split(">", 1)[1])
    assert line == "Data is in up to 26 Dec 2025. Margin pct looks wrong in 635 of 270,552 rows. See the details Details"             # (Details: on a phone, instead of the rest)
    assert "Data to 26 Dec 2025" in page and 'role="status" hidden' not in page
    from app import dataline
    problems = json.dumps(dataline.of(SALES, [FACT], {SALES})["problems"])
    assert report.post("/data-line", {"item": f"report:{SALES}:7", "problems": problems}).status_code == 204
    page = report.get(f"/w/{SALES}/report/7").text
    assert 'role="status" hidden' in page and "Data to 26 Dec 2025" in page
    assert 'role="status" hidden' not in report.as_("cleo").get(f"/w/{SALES}/report/7").text
    report.as_("bob").post("/data-line", {"item": f"report:{SALES}:7", "open": "1"})
    assert 'role="status" hidden' not in report.get(f"/w/{SALES}/report/7").text


def test_readers_are_offered_subscriptions_once_there_is_email(report, monkeypatch):
    from app import mailer
    db.x("insert into apps (id, project_id, name, code) values (4, ?, 'My Day', 'import streamlit')", SALES)
    pages = [f"/w/{SALES}/report/7", f"/w/{SALES}/apps/4"]
    offered = lambda sub: ["/subscriptions" in report.as_(sub).get(u).text for u in pages]                        # noqa: E731
    assert offered("cleo") == [False, False] and offered("bob") == [True, True]
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    assert offered("cleo") == [True, True]
