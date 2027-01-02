"""The line above reports, apps, data agents and scorecards (dataline.py): the day the data runs to, what fails, for whom."""
import json
import time

import pytest

from app import dataline, db, quality, sharing


@pytest.fixture
def lake(monkeypatch):
    monkeypatch.setattr(sharing, "refs_shared_with", lambda pid: {"other.gold.lent"} if pid == "p1" else set())
    for t in ("quality_results", "quality_checks", "quality_tables"):
        db.x(f"delete from {t}")

    def table(pid, name, *checks):
        c, s, t = name.split(".")
        tid = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule, checked) values (?,?,?,?,'',?)", pid, c, s, t, time.time() - 60)
        for kind, cols, params, ok, more in checks:
            cid = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,?,?,?,'fail')", tid, kind, json.dumps(cols), json.dumps(params))
            r = {"ok": ok, "text": "x", "at": time.time(), "run": "r", "broken": 0, **more}
            db.x(f"insert into quality_results (table_id, check_id, {','.join(r)}) values (?,?{',?' * len(r)})", tid, cid, *r.values())
    return table


FRESH = ("fresh", ["day"], {"hours": 72})
EMPTY = ("not_null", ["id"], {})


def test_the_day_what_fails_and_where_to_look(lake):
    lake("p1", "lh.gold.sales", (*FRESH, 0, {"upto": "2026-12-15", "value": time.time() - 11 * 86400}), (*EMPTY, 0, {"in_scope": 100, "passed": 90}), (*EMPTY, 1, {}))
    got = dataline.of("p1", ["lh.gold.sales", "lh.gold.unchecked"], {"p1"})
    assert (got["day"], got["behind"], got["fail"], got["ran"], got["unchecked"]) == ("15 Dec 2026", "", 2, 3, 1)
    assert got["bad"] == [{"name": "sales", "url": "/w/p1/lh/lh?schema=gold&table=sales#quality"}] and any("id is empty on 10 of 100 rows" in x for x in got["lines"])


def test_of_several_tables_the_one_furthest_behind_is_named(lake):
    lake("p1", "lh.gold.sales", (*FRESH, 1, {"upto": "2026-12-26"}))
    lake("p1", "lh.gold.budget", (*FRESH, 1, {"upto": "2026-12-01"}))
    got = dataline.of("p1", ["lh.gold.sales", "lh.gold.budget"], {"p1"})
    assert (got["day"], got["behind"], got["bad"], got["ran"]) == ("1 Dec 2026", "budget", [], 2)


def test_only_tables_the_person_may_see(lake):
    lake("p2", "other.gold.secret", (*EMPTY, 0, {}))
    lake("p2", "other.gold.lent", (*EMPTY, 0, {}))
    assert dataline.of("p1", ["other.gold.secret"], {"p1"}) is None
    assert dataline.of("p1", ["other.gold.lent"], {"p1"})["bad"] == [{"name": "lent", "url": ""}]        # (shared with this workspace: said, its page isn't theirs)
    assert dataline.of("p1", ["other.gold.secret"], {"p1", "p2"})["bad"][0]["url"]
    assert dataline.of("p1", [], {"p1"}) is None and dataline.of("p1", ["lh.gold.none"], {"p1"}) is None


def test_a_check_that_cant_run_isnt_counted_as_failing(lake):
    lake("p1", "lh.gold.sales", (*EMPTY, 0, {"broken": 1, "text": "Column 'id' cannot be resolved"}), (*EMPTY, 1, {}))
    got = dataline.of("p1", ["lh.gold.sales"], {"p1"})
    assert (got["fail"], got["cant"], got["day"]) == (0, 1, "") and "can't run" in got["lines"][0]


def test_what_fails_in_a_readers_words(lake):
    rows = {"in_scope": 270552, "passed": 269917}
    for (kind, cols, params, more), words in {
        ("range", ("margin_pct",), "{}", 1): "Margin pct looks wrong in 635 of 270,552 rows", ("not_null", ("id",), "{}", 1): "Id is missing in 635 of 270,552 rows",
        ("unique", ("id", "day"), "{}", 1): "Id and day are there more than once in 635 of 270,552 rows", ("rule", (), '{"condition": "a > b"}', 1): "A rule the data should keep to is broken for 635 of 270,552",
        ("volume", (), '{"what": "rows"}', 0): "The number of rows isn't what it should be", ("sql", (), '{"sql": "select secret"}', 0): "A rule the data should keep to is broken",
        ("reconcile", ("id",), "{}", 0): "The numbers don't match those they are compared with", ("drift", ("state",), "{}", 0): "State has values that are new, or much rarer than they were",
    }.items():
        assert dataline.in_words({"kind": kind, "columns": list(cols), "params": json.loads(params)}, rows if more else {}, {}) == words
    assert dataline.in_words({"kind": "range", "columns": ["m"], "params": {}}, rows, {"m": {"label": "Gross margin"}}).startswith("Gross margin looks")
    assert dataline.in_words({"kind": "range", "columns": ["m"], "params": {}, "name": "Margins make sense"}, rows, {}) == "“Margins make sense” doesn't hold for 635 of 270,552"
    old = {"kind": "fresh", "columns": ["day"], "params": {"hours": 24}}
    assert dataline.in_words(old, {"at": 11 * 86400, "value": 0}, {}) == "The newest data is 11.0 days old; it should be at most a day"
    assert "can't run" in dataline.in_words({"kind": "sql", "columns": [], "params": {"sql": "x"}}, {"broken": 1, "text": "?"}, {})


ME, OTHER, REPORT = "ann", "bob", "report:p1:7"


def seen(sub=ME, item=REPORT):
    return dataline.for_person(dataline.of("p1", ["lh.gold.sales"], {"p1"}), sub, item)


def result(cid, ok, **more):
    r = {"ok": ok, "text": "x", "at": time.time(), "run": "r", "broken": 0, **more}
    db.x(f"insert into quality_results (table_id, check_id, {','.join(r)}) values ((select table_id from quality_checks where id=?),?{',?' * len(r)})", cid, cid, *r.values())


@pytest.fixture
def closed(lake):
    db.x("delete from data_line_closed")
    db.x("delete from quality_incidents")
    lake("p1", "lh.gold.sales", (*EMPTY, 0, {"in_scope": 1000, "passed": 990, "pct": 99.0}))
    dataline.close(ME, REPORT, json.dumps(seen()["problems"]))
    return db.q("select id from quality_checks")[0]["id"]


def test_closing_is_per_person_and_per_report(closed):
    assert seen()["closed"] and not seen(OTHER)["closed"] and not seen(item="report:p1:8")["closed"]
    dataline.reopen(ME, REPORT)
    assert not seen()["closed"]


def test_the_same_problem_stays_closed(closed):
    result(closed, 0, in_scope=1010, passed=998, pct=98.8)
    assert seen()["closed"]


@pytest.mark.parametrize("change", ["worse", "passed between", "can't run", "another check", "another incident"])
def test_another_problem_opens_it_again(closed, lake, change):
    if change == "worse":
        result(closed, 0, in_scope=1000, passed=900, pct=90.0)
    elif change == "passed between":
        result(closed, 1, pct=100.0)
        assert seen()["bad"] == []
        result(closed, 0, in_scope=1000, passed=990, pct=99.0)
    elif change == "can't run":
        result(closed, 0, broken=1)
    elif change == "another check":
        tid = db.q("select id from quality_tables")[0]["id"]
        db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,'unique','[\"id\"]','{}','fail')", tid)
        result(db.q("select max(id) as id from quality_checks")[0]["id"], 0)
    else:
        db.x("insert into quality_incidents (project_id, table_id, catalog, schema_name, table_name, state, opened_at, owner_sub, owner_name) "
             "select project_id, id, catalog, schema_name, table_name, 'open', 1, 'ann', 'Ann Bell' from quality_tables")
        assert seen()["with"] == "Ann Bell is on it."
    assert not seen()["closed"]


def test_late_data_that_came_in_and_is_late_again_is_news(lake):
    db.x("delete from data_line_closed")
    now = time.time()
    lake("p1", "lh.gold.sales", (*FRESH, 0, {"upto": "2026-12-15", "value": now - 11 * 86400, "at": now}))
    cid = db.q("select id from quality_checks")[0]["id"]
    dataline.close(ME, REPORT, json.dumps(seen()["problems"]))
    result(cid, 0, upto="2026-12-15", value=now - 12 * 86400, at=now)
    assert seen()["closed"]                                                              # (a day later, still the same)
    result(cid, 0, upto="2026-12-15", value=now - 20 * 86400, at=now)
    assert not seen()["closed"]                                                          # (clearly later)
    dataline.close(ME, REPORT, json.dumps(seen()["problems"]))
    result(cid, 1, upto="2026-12-26", value=now, at=now)
    result(cid, 0, upto="2026-12-26", value=now - 4 * 86400, at=now)
    assert not seen()["closed"]


def test_only_a_real_items_warning_is_kept(closed):
    for item, problems in (("report:p1:9", "nonsense"), ("elsewhere", '{"1": {}}'), ("report:p1:9", "[]"), ("report:p1:9", "{}")):
        dataline.close(ME, item, problems)
    assert len(db.q("select * from data_line_closed")) == 1


def test_the_tables_an_apps_code_names():
    code = '''import poldrix_app
# from lh.gold.old_one
df = poldrix_app.sql(f"select * from lh.gold.sales s join \\"lh\\".gold.items i on s.id = i.id where day > {since}")
'''
    assert dataline.in_code(code) == ["lh.gold.items", "lh.gold.sales"] and dataline.in_code("def (") == []


def test_the_day_a_freshness_column_runs_to():
    midnight = 1797292800                                                                 # (2026-12-15 00:00 UTC)
    assert quality._day(midnight + 86400, "date") == "2026-12-15"                          # (a date counts till its end)
    assert quality._day(midnight, "timestamp(6)") == "2026-12-15"


# ── a table read through a product or a shortcut ──────────────────────────
@pytest.fixture
def product(lake, monkeypatch):
    """Product Sales (p2's other.gold.margins, version 1.0 publishes id and margin_pct); p1 has it in its lakehouse lh."""
    from app import datagov, lakefiles, products, productsubs
    p = {"id": 5, "slug": "sales", "name": "Sales & orders", "catalog": "other"}
    monkeypatch.setattr(products, "all_products", lambda: [p])
    monkeypatch.setattr(datagov, "_subscribes", lambda i, catalog: catalog == "lh")
    monkeypatch.setattr(datagov, "column_display", lambda *a: {})
    monkeypatch.setattr(lakefiles, "project_of", lambda c: {"lh": "p1", "other": "p2", "third": "p3"}.get(c))
    monkeypatch.setattr(productsubs, "version_of", lambda p, a, b: {"tables": [{"schema": "gold", "table": "margins", "columns": [["id", "int"], ["margin_pct", "double"]]}]})
    return lake


ROWS = {"in_scope": 100, "passed": 90}
VIEW = "lh.product_sales.margins__v1_0"


def test_a_product_is_followed_to_the_table_behind_it(product):
    product("p2", "other.gold.margins", ("range", ["margin_pct"], {"min": 0, "max": 60}, 0, ROWS))
    got = dataline.of("p1", [VIEW, "lh.gold.plain"], {"p1", "p2"})
    assert got["plain"] == ["Margin pct looks wrong in 10 of 100 rows of Sales & orders"] and got["unchecked"] == 1
    assert got["bad"] == [{"name": "margins", "url": "/w/p2/lh/other?schema=gold&table=margins#quality"}]
    assert dataline.of("p1", [VIEW, "other.gold.margins"], {"p1", "p2"})["fail"] == 1                      # (read both ways: told once)


def test_who_may_not_open_the_table_hears_only_what_the_product_publishes(product):
    product("p2", "other.gold.margins", ("range", ["margin_pct"], {"min": 0, "max": 60}, 0, ROWS), ("range", ["secret_cost"], {"min": 0, "max": 60}, 0, ROWS), ("rule", [], {"condition": "secret_cost > 0"}, 0, {}))
    db.x("update quality_checks set name='Secret cost is right' where kind='rule'")
    got = dataline.of("p1", [VIEW], {"p1"})
    assert got["plain"][0] == "Margin pct looks wrong in 10 of 100 rows of Sales & orders" and got["bad"] == [{"name": "Sales & orders", "url": ""}] and got["fail"] == 3
    said = json.dumps({k: v for k, v in got.items() if k != "problems"}).lower()
    assert "secret" not in said and "gold.margins" not in said and "margins" not in said


def test_a_product_none_of_their_workspaces_has_isnt_told_about(product):
    product("p2", "other.gold.margins", ("range", ["margin_pct"], {"min": 0, "max": 60}, 0, ROWS))
    assert dataline.of("p1", [VIEW], {"p9"}) is None
    assert dataline.of("p3", ["third.product_sales.margins__v1_0"], {"p3"}) is None                         # (it doesn't subscribe)


def test_checks_on_the_view_itself_come_first(product):
    product("p2", "other.gold.margins", ("range", ["margin_pct"], {"min": 0, "max": 60}, 0, ROWS))
    product("p1", VIEW, (*EMPTY, 1, {}))
    assert dataline.of("p1", [VIEW], {"p1", "p2"})["bad"] == []


NO_COUNT = {"in_scope": None, "passed": None, "text": "3 rows"}


@pytest.mark.parametrize("kind,cols,params", [("sql", [], {"sql": "select secret_cost"}), ("rule", ["secret_cost"], {"condition": "secret_cost > 5"}),
                                              ("drift", ["secret_cost"], {"share": 5})])
def test_a_products_reader_gets_the_page_when_a_check_without_row_counts_fails(product, kind, cols, params):
    """It was described as a rule with its own params: KeyError, and a server error on the report."""
    product("p2", "other.gold.margins", (kind, cols, params, 0, NO_COUNT))
    got = dataline.of("p1", [VIEW], {"p1"})
    assert got["fail"] == 1 and got["lines"] == ["a rule is broken"] and got["plain"] == ["A rule the data should keep to is broken (Sales & orders)"]
    assert "secret" not in json.dumps({k: v for k, v in got.items() if k != "problems"}).lower()
