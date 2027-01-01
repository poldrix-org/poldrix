"""Data pages: failing rows with the failing column first, who reads a table through a data product and when it was looked at for
private data, the contract's line, the choices of Train a model and New table, and what Use in Excel says about private columns."""
import datetime as dt
import json
import re
import time
from types import SimpleNamespace as NS

import pytest
from tablepages import FINANCE, SALES, lake_view, web  # noqa: F401

from app import automl, columnlineage, db, quality
from app.services import ApiError

LH, FACT = f"/w/{SALES}/lh/sales", "schema=gold&table=fact_sales"
SQL = "select sale_id, day, revenue - cost as profit, revenue, cost, (revenue - cost) / revenue as margin_pct, day_name(day) as weekday from sales.silver.sales"


def text(html):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html)).strip()


def test_what_a_column_is_worked_out_from(fresh_db):
    lake_view("sales.gold.fact_sales", ["sales.silver.sales"], SQL)
    assert columnlineage.beside("sales", "gold", "fact_sales", "margin_pct") == ["revenue", "cost", "profit"]
    assert columnlineage.beside("sales", "gold", "fact_sales", "sale_id") == []              # (as it is in its source)
    assert columnlineage.beside("sales", "gold", "elsewhere", "margin_pct") == []            # (no SQL known)


def test_failing_rows_start_with_the_key_and_the_failing_column(fresh_db):
    lake_view("sales.gold.fact_sales", ["sales.silver.sales"], SQL)
    c = {"kind": "range", "columns": ["margin_pct"], "params": {"min": -1}, "catalog": "sales", "schema_name": "gold", "table_name": "fact_sales"}
    found = {"columns": ["day", "sale_id", "weekday", "revenue", "cost", "profit", "margin_pct"],
             "rows": [["2026-12-26", 7, "Sat", "10.00", "37.5", "-27.5", "-2.7500000000000000"]], "note": "x"}
    unique = {"kind": "unique", "columns": ["sale_id"], "params": {}}
    got = quality.failing_first(c, found, [c, unique])
    assert got["columns"][:2] == ["sale_id", "margin_pct"] and got["columns"][2:5] == ["revenue", "cost", "profit"] and got["columns"][5:] == ["day", "weekday"]
    assert got["own"] == [1] and got["rows"][0][:2] == [7, "-2.7500"] and "10.00" in got["rows"][0] and got["note"] == "x"
    assert found["columns"][0] == "day"                                                       # (what the tool answers stays as it was)
    # a rule's own columns are those of its condition; without a unique check, a first column that is an id is the key
    rule = {**c, "kind": "rule", "columns": [], "params": {"condition": "cost <= revenue"}}
    assert quality.failing_first(rule, {"columns": ["sale_id", "day", "revenue", "cost"], "rows": [[1, "d", "1", "2"]]}, [])["columns"] == ["sale_id", "revenue", "cost", "day"]
    # a check that shows rows of its own making keeps them
    groups = {"columns": ["sale_id", "rows"], "rows": [[1, 2]]}
    assert quality.failing_first({**unique, "catalog": "sales", "schema_name": "gold", "table_name": "fact_sales"}, groups, [])["columns"] == ["sale_id", "rows"]


def test_decimals_lose_zeros_not_digits(fresh_db):
    c = {"kind": "not_null", "columns": ["a"], "params": {}, "catalog": "s", "schema_name": "g", "table_name": "t"}
    vals = ["1.23456789", "-0.50000000", "100.00", "2026-12-26", "1.2.3", None, 3.25]
    assert quality.failing_first(c, {"columns": list("abcdefg"), "rows": [vals]}, [])["rows"] == [["1.23456789", "-0.5000", *vals[2:]]]


# ── who can read it ──
def security(web, monkeypatch, through=()):  # noqa: F811
    from app import sharing
    monkeypatch.setattr(sharing, "through_products", lambda *a: list(through))
    page = web.as_("ann").get(f"{LH}/table/security?{FACT}")
    assert page.status_code == 200, page.text[:300]
    return page.text.split('id="sec-who"')[1].split("</div>")[0]


def test_reading_through_products_is_said_with_the_products(web, monkeypatch):  # noqa: F811
    one = {"id": 3, "name": "Sales & orders", "workspaces": [FINANCE, "x"]}
    html = security(web, monkeypatch, [one])
    assert "2 other workspaces read it through the data product Sales &amp; orders ; none reads it directly." in text(html) and 'href="/products/3"' in html
    both = text(security(web, monkeypatch, [one, {"id": 4, "name": "Margins", "workspaces": [FINANCE]}]))
    assert "2 other workspaces read it through the data products Sales &amp; orders (2) and Margins (1); none" in both      # (a workspace counts once)


def test_when_it_was_looked_at_for_private_data(web, monkeypatch):  # noqa: F811
    scan = "insert or replace into private_scans (catalog, schema_name, table_name, at, error) values ('sales','gold','fact_sales',?,?)"
    db.x(scan, time.time() - 5 * 86400, "")
    assert "No private data found , looked at 5 days ago" in text(security(web, monkeypatch))
    db.x(scan, time.time(), "Trino is down")
    got = text(security(web, monkeypatch))
    assert "The last look for private data failed" in got and "No private data found" not in got


def test_last_night():
    from app.web import tables as wt
    midnight = dt.datetime.now(wt.ZoneInfo(wt.schedules.TZ)).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    assert wt._last_night(midnight + 3600 * 2) and wt._last_night(midnight - 3600) and not wt._last_night(midnight - 86400) and not wt._last_night(None)


def test_products_that_show_the_table_count_each_workspace_once(fresh_db, monkeypatch):
    from app import products, productsubs, productviews, sharing
    monkeypatch.setattr(sharing.db, "q", lambda sql, *a: [{"id": 1}, {"id": 2}])
    monkeypatch.setattr(products, "get", lambda i: {"id": i, "name": f"P{i}"})
    sub = lambda pid, major: {"to_pid": pid, "major": major, "minor": 0, "version": f"{major}.0"}                # noqa: E731
    subs = {1: [sub("a", 1), sub("a", 1), sub("b", 1), sub("c", 2)], 2: [sub("a", 3)]}
    monkeypatch.setattr(productsubs, "of_product", lambda i, states: subs[i])
    monkeypatch.setattr(productsubs, "version_of", lambda p, major, minor: {"tables": major})
    # version 1 shows it through a view, version 2 doesn't, version 3 can't be read
    def reach(p, tables):
        if tables == 3:
            raise ApiError("gone")
        return {"tables": [("gold", "fact_sales")] if tables == 1 else [("gold", "other")], "views": []}
    monkeypatch.setattr(productviews, "reach", reach)
    assert sharing.through_products("sales", "gold", "FACT_SALES") == [{"id": 1, "name": "P1", "workspaces": ["a", "b"]}]


# ── the contract ──
def test_a_contract_is_one_line_with_who_set_it(web, monkeypatch):  # noqa: F811
    from app import contracts
    state = {"contract": {"columns": [["sale_id", "bigint"], ["day", "date"], ["amount", "decimal(12,2)"]], "by": "ann@example.org", "at": time.time() - 3 * 86400, "note": ""}, "broken": [], "off": {}}
    monkeypatch.setattr(contracts, "state", lambda *a, **k: state)
    page = web.as_("ann").get(f"/governance/t/{SALES}/sales/gold/fact_sales").text
    part = page.split('id="gov-contract"')[1].split("</section>")[0]
    assert "3 of 4 columns with their types, not margin_pct" in text(part) and "set by Ann Bell 3 days ago" in text(part)
    assert 'id="gov-promise" hidden' in part and re.search(r'<form id="gov-contract-form"[^>]* hidden>', part)


# ── Train a model ──
@pytest.mark.parametrize("name,kind,off", [("id", "bigint", 1), ("customer_id", "varchar", 1), ("orderID", "bigint", 1), ("ref", "uuid", 1), ("tags", "array(varchar)", 1),
                                           ("Unit price", "double", 1), ("paid", "boolean", 0), ("valid", "varchar", 0), ("day", "date", 0), ("amount", "decimal(12,2)", 0)])
def test_what_starts_unticked(name, kind, off):
    assert bool(automl.left_out(name, kind)) == bool(off)


def test_the_ticked_columns_are_what_it_learns_from(web, monkeypatch):  # noqa: F811
    from app import mcp_server
    wrote = []

    async def write(pid, name, cells, **k):
        wrote.append("\n".join(c["source"] for c in cells))

    async def free(*a):
        return "nb"
    monkeypatch.setattr(mcp_server, "write_notebook", write)
    monkeypatch.setattr(automl, "free_name", free)
    url, form = f"{LH}/automl", {"target": "amount", "picked": "1", "schema": "gold", "table": "fact_sales"}
    r = web.as_("bob").post(url, {**form, "feature": ["day", "margin_pct"], "offered": "1"}, follow_redirects=False)
    assert r.status_code < 400 and "FEATURES = ['day', 'margin_pct']" in wrote[0].replace('"', "'") and "SKIP_UNIQUE = True" in wrote[0]
    web.post(url, {**form, "feature": ["sale_id"]}, follow_redirects=False)
    assert "SKIP_UNIQUE = False" in wrote[1]                                    # (picked by hand: kept, whatever its values)
    web.post(url, form, follow_redirects=False)
    assert len(wrote) == 2                                                      # (none ticked: nothing written)


# ── a new table, a description's first sentence, Excel ──
def test_a_new_table_goes_in_a_schema_that_is_there(web, monkeypatch):  # noqa: F811
    from app import services as svc
    made = []

    async def create(user, catalog, schema, table, columns):
        made.append(schema)
        raise ApiError("stop here")
    monkeypatch.setattr(svc, "create_table", create)
    page = web.as_("bob").get(f"{LH}/new-table").text
    assert re.findall(r"<option[^>]*>([^<]+)<", page) == ["gold", "silver", "bronze_erp", "A new schema…"] and 'value="dbo"' not in page
    for form in ({"schema": "gold"}, {"schema": "", "new_schema": "silver_x"}):
        again = web.post(f"{LH}/new-table", {**form, "table": "t", "columns": "a bigint"}).text
    assert made == ["gold", "silver_x"] and 'value="silver_x"' in again


def test_the_first_sentence():
    from app.web.common import _first_sentence as first
    assert first("Sales of 3.5 kg and more, e.g. boxes. One row per line.") == "Sales of 3.5 kg and more, e.g. boxes."
    assert first("") == "" and first("\nNo full stop\nmore") == "No full stop"


def test_excel_names_only_what_is_unmasked_for_the_person(web, monkeypatch):  # noqa: F811
    from app import dlp, tablesecurity
    monkeypatch.setattr(dlp, "unmasked", lambda c, s, t, product=False, sub=None: ["email", "phone"] if t == "fact_sales" else [])
    monkeypatch.setattr(dlp, "for_table", lambda *a: "warn")
    masks = {}
    monkeypatch.setattr(tablesecurity, "for_person", lambda sub, name: {"masked": masks})
    url = f"{LH}/excel?schema=gold"
    assert "email, phone" in web.as_("ann").get(url).text
    masks["Email"] = "null"
    assert "phone" in (now := web.get(url).text) and "email" not in now
    masks["phone"] = "null"
    assert "xl-private" not in web.get(url).text


def test_a_link_to_visualize_makes_no_report(web):  # noqa: F811
    made = lambda: db.q("select count(*) as n from reports where project_id=?", SALES)[0]["n"]               # noqa: E731
    n, url = made(), f"{LH}/visualize?{FACT}"
    r = web.get(url, follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"] == f"{LH}?{FACT}" and made() == n
    r = web.post(url, follow_redirects=False)                                                     # (the button)
    assert r.status_code == 303 and "/report/" in r.headers["location"] and made() == n + 1
    assert web.get(url, follow_redirects=False).headers["location"] == r.headers["location"] and made() == n + 1
