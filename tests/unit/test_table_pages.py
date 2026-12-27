"""A table's page: the pipeline that fills it, how the tables it's built from stand and where its newest data comes from, and what
a column is made of and used by, each only as far as it's known and as the person may see it."""
import html
import json
import re
import time

import pytest

from app import datagov, db, openlineage, tablestate

from tablepages import FINANCE, SALES, lake_view, pipeline, run, table_checks, web  # noqa: F401

LH = f"/w/{SALES}/lh/sales"
FACT = "schema=gold&table=fact_sales"
FRESH = ("fresh", ["day"], {"hours": 72}, 1, "fail", {"upto": "2026-12-26", "value": time.time() - 3600})
COPY = {"kind": "copy", "name": "t_sales", "connection": "shop_erp", "lakehouse": "sales", "target": "bronze_erp.sales"}


def said(text):
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", text.replace("<wbr>", ""))).split())


@pytest.fixture
def lake(web):  # noqa: F811
    """gold.fact_sales <- silver.sales <- bronze_erp.sales <- the connection shop_erp; and silver.customers beside it."""
    now = time.time()
    lake_view("sales.silver.sales", ["sales.bronze_erp.sales"], "select id as sale_id, saleday as day, amt as amount from sales.bronze_erp.sales", now)
    lake_view("sales.silver.customers", ["sales.bronze_erp.customers"], "select id, name from sales.bronze_erp.customers", now)
    lake_view("sales.gold.fact_sales", ["sales.silver.sales", "sales.silver.customers"],
              "select s.sale_id, s.day, s.amount, s.amount / 2 as margin_pct from sales.silver.sales s join sales.silver.customers c on c.id = s.sale_id", now)
    lake_view("sales.gold.monthly", ["sales.gold.fact_sales"], "select month(day) as month, sum(amount) as total from sales.gold.fact_sales group by 1", now)
    db.x("insert into connections (project_id, name, kind, host, port) values (?,'shop_erp','mssql','erp.example.org',1433)", SALES)
    web.changed.update({"sales.gold.fact_sales": now - 420, "sales.silver.sales": now - 430, "sales.silver.customers": now - 18 * 86400, "sales.bronze_erp.sales": now - 440})
    web.pipe = pipeline("pl_bronze_erp_sales", [COPY, {"kind": "refresh", "name": "r", "lakehouse": "sales"}], [{"cron": "30 3 * * *"}])
    return web


MOVED = {"step": 1, "lakehouse": "sales", "into": "bronze_erp.sales", "rows": 12, "changed": 12, "connection": "shop_erp"}


def filled(web):  # noqa: F811
    got = re.search(r'<span class="table-fill">(.*?)</span>(?=</div>|<span>)', web.get(f"{LH}/table?{FACT}").text, re.S)
    return said(got[1]) if got else None


def test_the_header_names_the_pipeline_its_last_run_and_the_next(lake):
    assert re.fullmatch(r"Filled by pl_bronze_erp_sales , hasn't run yet, next (today|tomorrow) 03:30", filled(lake))
    run("r1", lake.pipe, moved=[MOVED])
    page = lake.get(f"{LH}/table?{FACT}").text
    assert f'href="/w/{SALES}/pipelines/{lake.pipe}"' in page and f'href="/w/{SALES}/pipelines/{lake.pipe}/runs/r1"' in page
    assert re.match(r"Filled by pl_bronze_erp_sales succeeded 6 min ago , next ", filled(lake)) and "It brought in new rows." in page


def test_new_rows_are_only_said_when_the_run_recorded_them(lake):
    for rid, ended, status, moved, words in (("a", 400, "SUCCESS", None, ""), ("b", 300, "SUCCESS", [{**MOVED, "changed": 0}], ""), ("c", 200, "SUCCESS", [{**MOVED, "changed": None}], ""),
                                             ("d", 100, "FAILURE", [MOVED], "")):
        run(rid, lake.pipe, status, time.time() - ended, moved)
        assert tablestate.brought(rid, "sales", "gold", "fact_sales") == words and "It brought" not in lake.get(f"{LH}/table?{FACT}").text
    assert "failed" in filled(lake)
    assert tablestate.brought("b", "sales", "bronze_erp", "sales") == "found nothing new"


def test_the_head_counts_the_rows_of_the_current_state(lake):
    db.x("insert into table_maintenance (catalog, schema_name, table_name, rows, bytes, changed, at) values ('sales','gold','fact_sales',267813,6000000,?,?)", *[time.time() - 50000] * 2)
    head = lambda: said(re.search(r'<div class="table-facts">(.*?)</div>', lake.get(f"{LH}/table?{FACT}").text, re.S)[1])      # noqa: E731
    lake.counts["sales.gold.fact_sales"] = (270560, 8, 0)
    assert "4 columns 270,552 rows 6.0 MB" in head() and "changed 7 min ago" in head() and "267,813" not in head()
    lake.counts["sales.gold.fact_sales"] = (270560, 8, 3)                           # (rows deleted by value: the last count, and when that was)
    assert "267,813 rows 13 h ago" in head()
    del lake.counts["sales.gold.fact_sales"]
    assert "267,813 rows 13 h ago" in head()


def test_no_pipeline_no_line(lake):
    db.x("delete from pipelines")
    assert filled(lake) is None


def test_lineage_shows_the_failing_table_first_and_when_each_changed(lake):
    table_checks("sales.silver.sales", ("not_null", ["sale_id"], {}, 0, "fail", {"in_scope": 10, "passed": 9}), ("unique", ["sale_id"], {}, 1, "fail", {}))
    table_checks("sales.gold.fact_sales", FRESH)
    tab = lake.get(f"{LH}/table/lineage?{FACT}").text
    rows = re.findall(r'<div class="lineage-row">(.*?)</div>', tab, re.S)
    assert "silver.sales" in said(rows[0]) and "1 of 2 checks fail" in said(rows[0]) and "silver.customers" in said(rows[1])
    late = lake.get(f"{LH}/table/lineage/when?{FACT}&" + "&".join(f"n={n}" for n in re.findall(r'name="n" value="([^"]+)"', tab))).text
    assert "changed 7 min ago" in said(re.search(r'id="ln-w-0".*', late)[0]) and "changed 18 days ago" in said(re.search(r'id="ln-w-1".*', late)[0])
    way = [said(x) for x in re.findall(r"<li>(.*?)</li>", late, re.S)]
    assert way == ["shop_erp SQL Server, read by pl_bronze_erp_sales", "bronze_erp.sales changed 7 min ago", "silver.sales changed 7 min ago", "gold.fact_sales changed 7 min ago"]


def test_lineage_names_a_product_views_product_and_leaves_out_its_own_lakehouse(lake):
    db.x("insert into products (slug, name, project_id, catalog, status, tables) values ('codes', 'Reference codes', ?, 'finance', 'published', '[]')", FINANCE)
    db.x("update lake_views set deps=? where schema_name='gold' and name='fact_sales'", json.dumps([["sales", "product_codes", "units__v1_2"], ["sales", "silver", "sales"], ["finance", "core", "ledger"]]))
    tab = lake.get(f"{LH}/table/lineage?{FACT}").text
    text = said(tab)
    assert "Built from (3)" in text and "units__v1_2 from Reference codes" in text and "silver.sales" in text and "sales.silver.sales" not in text
    assert "finance.core.ledger" in text and "Used by (1) gold.monthly lake view" in text


def test_maintenance_says_how_the_night_went_with_what_failed_and_small_files_first(lake):
    from app import maintenance
    maintenance.init()
    day = 1798000000
    db.x("delete from table_maintenance")
    for name, at, status, message, small in (("a", day, "success", "", 1), ("b", day, "success", "1 snapshot expired; statistics refreshed", 7), ("c", day, "failed", "compact: no", 0),
                                             ("d", day, "success", "statistics refreshed", 3), ("old", day - 200000, "success", "", 0)):
        db.x("insert into table_maintenance (catalog, schema_name, table_name, at, status, message, files, bytes, small, deletes, snapshots) values ('sales','gold',?,?,?,?,9,10,?,0,1)",
             name, at, status, message, small)
    text = said(lake.get(f"{LH}/maintenance").text)
    assert re.search(r"1 failed 4 tables maintained on 20\d\d-\d\d-\d\d , 1 cleaned up\. 1 last maintained before that\. Earlier states are kept", text)
    at = [text.index(f"gold.{n} ") for n in ("c", "b", "d", "a", "old")]
    assert at == sorted(at)


def test_the_way_back_follows_the_freshness_column_else_the_newest_input(lake):
    lake.changed["sales.silver.customers"] = time.time()                          # (changed last, but the dates don't come from it)
    table_checks("sales.gold.fact_sales", FRESH)
    ask = f"{LH}/table/lineage/when?{FACT}"
    assert "silver.sales" in said(lake.get(ask).text)
    db.x("delete from quality_checks")
    assert "Where its newest data" not in lake.get(ask).text                      # (customers' own source isn't known: no strip)
    lake.changed["sales.silver.customers"] = time.time() - 86400
    assert "silver.sales" in said(lake.get(ask).text)


def test_no_way_back_through_what_the_person_may_not_see(lake):
    db.x("update lake_views set deps=? where name='sales'", json.dumps([["finance", "core", "ledger"]]))
    page = lake.get(f"{LH}/table/lineage/when?{FACT}&n=0:finance.core.ledger").text
    assert "Where its newest data" not in page and "ledger" not in page and "ln-w-0" not in page


def uses(web, column="amount"):  # noqa: F811
    return said(web.get(f"{LH}/table/column-uses?{FACT}&column={column}").text)


def test_a_columns_origin_and_uses(lake):
    datagov.save_info(SALES, "table:sales.gold.fact_sales", "x", description="Sales")
    table_checks("sales.gold.fact_sales", ("range", ["amount"], {"min": 0}, 1, "fail", {}), FRESH)
    model = {"tables": [{"name": "f", "table": "sales.gold.fact_sales"}], "measures": [{"name": "revenue", "table": "f", "expression": "sum(amount)"}],
             "dimensions": [{"name": "month", "table": "f", "expression": "date_trunc('month', day)"}], "relationships": []}
    for pid, name in ((SALES, "sales_model"), (FINANCE, "secret_model")):
        db.x("insert into semantic_models (project_id, name, definition) values (?,?,?)", pid, name, json.dumps(model))
    got = uses(lake)
    assert "Made from silver.sales.amount lake view bronze_erp.sales.amt landed from shop_erp Used by gold.monthly lake view" in got
    assert "sales_model semantic model: revenue" in got and "amount" in got.split("semantic model: revenue")[1]
    assert "secret_model" not in got and "1 more in a workspace you aren't in" in got
    day = uses(lake, "day")
    assert "semantic model: month" in day and "at most 72 hours old check" in day
    assert "customers" not in got                                                 # (only joined on: not what the column is made of)
    page = lake.get(f"{LH}/table/about?{FACT}").text
    assert page.count("data-col-uses=") == 4


def test_nothing_known_is_said_and_only_members_ask(lake):
    openlineage.forget_table("sales", "gold", "fact_sales")
    db.x("delete from lake_views")
    assert uses(lake) == "Made from No column that Poldrix knows of. Used by Nothing that Poldrix knows of."
    assert lake.as_("dan").get(f"{LH}/table/column-uses?{FACT}&column=amount").status_code in (403, 404)


# ── who can read it (the Security tab) ──
SECURITY = f"{LH}/table/security?{FACT}"


def who(web):  # noqa: F811
    page = web.get(SECURITY)
    assert page.status_code == 200, page.text[:400]
    return said(page.text.split('id="sec-who"')[1].split("</div>")[0].split(">", 1)[1])


def test_an_admin_reads_the_names_and_opens_the_forms_on_request(web):  # noqa: F811
    web.roles["dan"] = "reader"
    assert who(web.as_("ann")) == ("3 people in this workspace can read all of it Cleo Diaz as a viewer. Ann Bell and Bob Lind can also change it. "
                                   "Not looked at for private data yet : that happens at night, for tables that changed. "
                                   "No rows are limited and no columns are masked. No other workspace reads it directly. Who can read the lakehouse")
    page = web.get(SECURITY).text
    assert all(re.search(rf'<form[^>]*id="{i}" hidden>', page) and f'data-opens="#{i}"' in page for i in ("security-row", "security-column"))


def test_others_get_a_count_without_names(web):  # noqa: F811
    for sub in ("bob", "cleo"):
        got = who(web.as_(sub))
        assert got.startswith("3 people in this workspace can read all of it Not looked at for private data yet") and not any(n in got for n in ("Ann", "Cleo", "Bob"))
    assert "data-opens" not in web.get(SECURITY).text and "Look for private data" not in web.get(SECURITY).text


def test_a_reader_counts_where_a_role_gives_them_the_table():
    from app import tablestate as ts
    roles, names = {"a": "admin", "r": "reader", "s": "reader"}, {"a": "Ann", "r": "Ria", "s": "Sam"}
    for tables, got in ((["gold"], ["Ria"]), (["gold.fact_sales"], ["Ria"]), (["silver"], [])):
        db.x("delete from data_roles")
        db.x("insert into data_roles (project_id, catalog, name, tables, folders, members) values (?,?,?,?,?,?)", SALES, "sales", "R", json.dumps(tables), "[]", json.dumps(["r"]))
        assert ts.readers(roles, "sales", "gold", "fact_sales", False, names) == {"all": 1 + len(got), "part": 0, "read": got, "change": ["Ann"]}
    assert ts.readers({"a": "admin", "v": "viewer"}, "sales", "gold", "fact_sales", True) == {"all": 1, "part": 1, "read": [], "change": []}


def test_rules_and_shares_are_in_the_answer(web, monkeypatch):  # noqa: F811
    from app import sharing, tablesecurity
    monkeypatch.setattr(tablesecurity, "get", lambda *a: {"definition": {"rows": [{"people": ["*"], "filter": "amount > 0"}], "columns": [{"column": "margin_pct", "mask": "null", "except": []}]}})
    monkeypatch.setattr(sharing, "of_table", lambda *a: [{"id": 1, "project_id": SALES, "to_pid": FINANCE, "table_id": "t", "by": "Ann", "at": 1, "until": "", "reason": "", "policy": "within"}])
    got = who(web.as_("ann"))
    assert got.startswith("2 people in this workspace can read all of it, 1 within its rules Cleo Diaz as a viewer, within its rules. Ann Bell and Bob Lind can also change it.")
    assert "limited by 1 rule. 1 column is masked for viewers. 1 other workspace reads it directly." in got
    assert "Finance" not in web.get(SECURITY).text                                # (a workspace they aren't in: not named)


def test_the_quality_tabs_forms_open_on_request_once_there_are_checks(web):  # noqa: F811
    url = f"{LH}/table/quality?{FACT}"
    assert '<div id="quality-new">' in web.get(url).text                               # (nothing yet: the form is what the tab is for)
    table_checks("sales.gold.fact_sales", ("not_null", ["sale_id"], {}, 1, "fail", {}))
    page = web.get(url).text
    assert '<div id="quality-new" hidden>' in page and 'id="quality-settings" hidden>' in page and "No schedule: checked when somebody or a pipeline does it" in said(page)


def test_the_quality_tab_opens_what_fails_and_folds_the_rest(web):  # noqa: F811
    fine = [("not_null", [c], {}, 1, "fail", {"pct": 100.0}) for c in ("sale_id", "day", "amount", "margin_pct")]
    tid, ids = table_checks("sales.gold.fact_sales", FRESH[:5] + ({"pct": 44.0, "text": "newest value 3 hours ago"},), *fine, ("unique", ["sale_id"], {}, 0, "fail", {"pct": 90.0, "in_scope": 10, "passed": 9}))
    db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,'unique','[\"day\"]','{}','fail')", tid)
    page = web.get(f"{LH}/table/quality?{FACT}").text
    assert "1 fails 5 pass 1 not run yet score" in said(page)
    assert re.findall(r'data-check="(\d+)" data-g="(\w+)"( hidden)?', page)[:2] == [(str(ids[-1]), "bad", ""), (str(ids[0]), "good", " hidden")]
    assert re.findall(r'id="dq-under-(\d+)" hx-get', page) == [str(ids[-1])]                      # (only the failing one is looked up by itself)
    assert "5 checks pass" in said(page) and "and 2 more" in said(page)
    assert 'dq-bad" title="Timeliness' in page                   # (coloured by its height, as on Data quality)
    assert 'dq-bad" title="Uniqueness' in page


# ── its governance information: read first, one fact saved at a time ──
GOV = f"/governance/t/{SALES}/sales/gold/fact_sales"
REF = "table:sales.gold.fact_sales"


def test_saving_one_fact_leaves_the_others(web, monkeypatch):  # noqa: F811
    async def none(*a, **k):
        return ""
    monkeypatch.setattr(datagov, "write_comments", none)
    web.as_("ann")
    for part, form in (("about", {"description": "Sales, one row per line"}), ("about", {"contact": "#sales"}), ("people", {"owner": "bob"}), ("people", {"steward": "cleo"})):
        assert "Saved" in web.post(f"{GOV}/{part}", form).text
    i = datagov.info(SALES, REF)
    assert (i["description"], i["contact"], i["owner_name"], i["steward_name"]) == ("Sales, one row per line", "#sales", "Bob Lind", "Cleo Diaz")
    web.post(f"{GOV}/about", {"contact": ""}), web.post(f"{GOV}/people", {"steward": ""})          # (emptied: gone, and only that)
    i = datagov.info(SALES, REF)
    assert (i["description"], i["contact"], i["owner_name"], i["steward_name"] or "") == ("Sales, one row per line", "", "Bob Lind", "")


def test_columns_are_read_first_and_the_undescribed_come_first_to_edit(web):  # noqa: F811
    datagov.save_column(SALES, REF, "sale_id", "One line", "", "bob", None, None)
    page = web.get(GOV).text
    assert 'name="d:amount"' not in page and "4, 1 described" in said(page)
    fields = re.findall(r'name="d:(\w+)"', web.get(f"{GOV}?edit=columns").text)
    assert fields == ["day", "amount", "margin_pct", "sale_id"]
    assert "name=\"d:" not in web.as_("cleo").get(f"{GOV}?edit=columns").text                     # (who only reads gets no fields)


def test_what_is_missing_comes_before_the_description(web):  # noqa: F811
    order = lambda: [web.get(GOV).text.index(f'id="gov-{x}"') for x in ("people", "about")]      # noqa: E731
    assert order() == sorted(order(), reverse=True)                                              # (no description either: that first)
    datagov.save_info(SALES, REF, "x", description="Sales")
    assert order() == sorted(order())
    datagov.save_info(SALES, REF, "x", owner={"sub": "ann", "name": "Ann Bell"}, steward={"sub": "bob", "name": "Bob Lind"})
    assert order() == sorted(order(), reverse=True)


def test_the_next_table_of_the_to_do(web, monkeypatch):  # noqa: F811
    rows = [{"pid": SALES, "catalog": "sales", "schema": "gold", "table": t} for t in ("a", "b")]

    async def todo(user, names, known=None):
        return rows
    monkeypatch.setattr(datagov, "todo", todo)
    ask = lambda t: re.findall(r'href="([^"]+)"', web.get(f"/governance/next?after={SALES}/sales/gold/{t}").text)       # noqa: E731
    assert [ask(t) for t in ("a", "b", "x")] == [[f"/governance/t/{SALES}/sales/gold/{t}"] for t in ("b", "a", "a")]
    rows.pop()
    assert ask("a") == []


def test_who_only_reads_starts_with_the_tables_folded(web):  # noqa: F811
    folded = lambda sub: 'class="explorer folded"' in web.as_(sub).get(LH).text                 # noqa: E731
    assert [folded(s) for s in ("ann", "bob", "cleo")] == [False, False, True]
