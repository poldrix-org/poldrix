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
