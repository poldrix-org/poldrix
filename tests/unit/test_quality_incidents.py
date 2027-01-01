"""Data quality incidents that can't pile up: one per table, failing checks join it, it closes itself after two passing
runs, can be accepted until a date (and comes back when worse), joins an upstream table's incident, reopens within a week;
and "why it fails": where failures concentrate, since when."""
import asyncio
import datetime as dt
import json
import time

import pytest

from app import db, openlineage, qualityexplain as qe, qualityincidents as qi
from app.services import ApiError

from test_quality import w, U, save, run  # noqa: F401
from test_quality_scores import ADMIN


@pytest.fixture
def inc(w):
    qi.init()
    openlineage.init()
    __import__("app.products", fromlist=["x"]).init()
    for t in ("quality_incidents", "quality_incident_checks", "lineage_writes"):
        db.x(f"delete from {t}")
    return w


def _setup(table="t", checks=None):
    t = run(__import__("app.quality", fromlist=["x"]).save(U, "p", "lh", "s", table, checks or [{"kind": "not_null", "columns": ["id"]},
                                                                                                 {"kind": "unique", "columns": ["id"]},
                                                                                                 {"kind": "not_null", "columns": ["name"], "severity": "warn"}]))
    return {**t, "catalog": "lh", "schema_name": "s", "table_name": table}, t["checks"]


def _run(t, checks, oks, pcts=None, now=None):
    found = [{"ok": ok, "pct": (pcts or {}).get(i, 100.0 if ok else 90.0), "text": "x"} for i, ok in enumerate(oks)]
    return qi.after_run("p", t, checks, found, now or time.time())


def test_one_incident_per_table_and_warnings_open_none(inc):
    t, cs = _setup()
    assert _run(t, cs, [True, True, False]) == []                       # (a warning)
    assert [e for e, _ in _run(t, cs, [False, True, True])] == ["opened"]
    assert _run(t, cs, [False, False, True]) == []                       # (joins it)
    i = qi.open_for_table(t["id"])[0]
    assert [c["runs_failing"] for c in i["checks"]] == [2, 1]
    assert i["title"] == "t: 2 checks fail"
    assert i["owner_name"] == "the workspace admins"


def test_it_closes_itself_after_two_passing_runs_and_reopens_within_a_week(inc):
    t, cs = _setup()
    _run(t, cs, [False, True, True])
    _run(t, cs, [True, True, True])
    assert qi.open_for_table(t["id"])                                    # (one passing run isn't enough)
    _run(t, cs, [True, True, True])
    assert not qi.open_for_table(t["id"])
    closed = db.q("select * from quality_incidents")[0]
    assert (closed["state"], closed["closed_how"]) == ("closed", "recovered")
    assert [e for e, _ in _run(t, cs, [False, True, True])] == ["reopened"]
    assert db.q("select count(*) n from quality_incidents")[0]["n"] == 1


def test_accepted_until_a_date_and_back_when_worse(inc):
    t, cs = _setup()
    _, iid = _run(t, cs, [False, True, True], {0: 95.0})[0]
    with pytest.raises(ApiError, match="note"):
        qi.accept(ADMIN, iid, (dt.date.today() + dt.timedelta(days=7)).isoformat(), "")
    qi.accept(ADMIN, iid, (dt.date.today() + dt.timedelta(days=7)).isoformat(), "supplier fixes it next week")
    assert qi.get(iid)["state"] == "accepted"
    assert qi.failing_tables_open("p") == set() and qi.accepted_tables("p") == {"lh.s.t"}
    _run(t, cs, [False, True, True], {0: 95.0})
    assert qi.get(iid)["state"] == "accepted"                             # (as bad as accepted: stays)
    assert [e for e, _ in _run(t, cs, [False, True, True], {0: 80.0})] == ["back"]
    assert qi.get(iid)["state"] == "open"


def test_an_accepted_one_whose_date_passed_comes_back(inc):
    t, cs = _setup()
    _, iid = _run(t, cs, [False, True, True])[0]
    qi.accept(ADMIN, iid, (dt.date.today() + dt.timedelta(days=1)).isoformat(), "known")
    db.x("update quality_incidents set accepted_until=? where id=?", (dt.date.today() - dt.timedelta(days=1)).isoformat(), iid)
    qi._settle()
    assert qi.get(iid)["state"] == "open"


def test_downstream_failures_join_the_upstream_incident(inc):
    up, ucs = _setup("orders")
    down, dcs = _setup("daily_sales")
    openlineage.record("lh", "s", "daily_sales", "table", "lh.s.orders", "pipeline", "nightly", "u", "studio")
    _, iid = _run(up, ucs, [False, True, True])[0]
    assert _run(down, dcs, [False, True, True]) == []
    i = qi.get(iid)
    assert i["affected"] == ["lh.s.daily_sales"]
    assert [x["id"] for x in qi.open_for_table(down["id"])] == [iid]
    # both recover: it closes
    for _ in range(2):
        _run(up, ucs, [True, True, True])
        _run(down, dcs, [True, True, True])
    assert qi.get(iid)["state"] == "closed"


def test_removing_a_tables_checks_closes_its_incident(inc):
    t, cs = _setup()
    _, iid = _run(t, cs, [False, True, True])[0]
    qi.forget_table(t["id"])
    assert qi.get(iid)["state"] == "closed"


def test_where_the_failures_are(inc, monkeypatch):
    t, cs = _setup("c", [{"kind": "not_null", "columns": ["amount"]}])
    cid = cs[0]["id"]
    db.x("update quality_checks set kind='rule', columns='[]', params=? where id=?", json.dumps({"condition": "amount > 0", "target": 100}), cid)
    inc["answers"]["approx_distinct"] = [[3, 500, 2, 3, 3, 1, 3, 3, 3, 3, 3, 3]]
    # status, region (3 values each): failures sit in region = 'south'
    rows = [["open", None, 0, 1, 50, 5], ["paid", None, 0, 1, 50, 5],
            [None, "north", 1, 0, 40, 1], [None, "south", 1, 0, 20, 8], [None, "west", 1, 0, 40, 1]]
    inc["answers"]["GROUPING SETS"] = rows
    import app.services as svc

    async def describe(user, *a):
        return [{"name": "amount", "type": "decimal(10,2)"}, {"name": "status", "type": "varchar"}, {"name": "region", "type": "varchar"}]
    monkeypatch.setattr(svc, "describe", describe)

    async def no_workspaces(user):
        return []
    monkeypatch.setattr(svc, "my_workspaces", no_workspaces)
    inc["answers"]["approx_distinct"] = [[3, 3]]
    db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text, pct) values (?,?,?,?,?,?,?,?)", t["id"], cid, "r", time.time() - 7200, 1, 0, "", 100)
    db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text, pct) values (?,?,?,?,?,?,?,?)", t["id"], cid, "r", time.time(), 0, 10, "", 90)
    got = run(qe.explain(U, "p", cid))
    s = got["segments"][0]
    assert (s["column"], s["value"], round(s["share_bad"]), round(s["share_all"])) == ("region", "south", 80, 20)
    assert any("80% of the failures are where region = south" in x for x in got["lines"])
    assert any("fails since the run of" in x and "1 run in a row" in x for x in got["lines"])
    assert qe.cached(U, cid) == got


def test_quarantine_moves_the_failing_rows_of_row_checks_aside(inc):
    from app import quality as q
    t, cs = _setup("orders", [{"kind": "not_null", "columns": ["customer_id"]}, {"kind": "unique", "columns": ["id"]}])
    for c in cs:
        db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text, pct) values (?,?,?,?,?,?,?,?)", t["id"], c["id"], "r", time.time(), 0, 3, "", 97)
    inc["answers"]["INSERT INTO"] = [[3]]
    got = run(q.quarantine(U, "p", "lh", "s.orders"))
    assert got == {"moved": {"customer_id has no empty values": 3}, "table": "lh.s.orders_quarantine"}      # (unique can't single out rows)
    sql = [s for _, s in inc["sql"]]
    assert any('CREATE TABLE IF NOT EXISTS "lh"."s"."orders_quarantine"' in s and "WITH NO DATA" in s for s in sql)
    assert any(s.startswith('DELETE FROM "lh"."s"."orders" WHERE (TRUE) AND NOT coalesce(("customer_id" IS NOT NULL)') for s in sql)



def test_an_explanation_is_shown_again_only_to_who_asked_under_the_same_rules(monkeypatch):
    from types import SimpleNamespace
    from app import quality, services as svc
    db.init()
    quality.init()
    ann, bob = SimpleNamespace(sub="ann"), SimpleNamespace(sub="bob")
    cid = 987654
    db.x("delete from quality_results where check_id=?", cid)
    first = db.x("insert into quality_results (check_id, at, ok) values (?,1,1)", cid)
    monkeypatch.setattr(quality, "check", lambda c: {"project_id": "w", "catalog": "lh", "schema_name": "s", "table_name": "t", "kind": "sql", "columns": []})
    async def nothing(*a):
        return []
    monkeypatch.setattr(qe.svc, "my_workspaces", nothing)
    monkeypatch.setattr(qe, "_upstream", lambda *a: [])
    monkeypatch.setattr(qe, "_downstream", nothing)
    monkeypatch.setitem(svc.OPA_PUBLISHED, "sha", "rules-1")

    async def describe(*a):
        return []
    monkeypatch.setattr(svc, "describe", describe)
    got = asyncio.run(qe.explain(ann, "w", cid))
    assert qe.cached(ann, cid) is got and qe.cached(bob, cid) is None
    svc.OPA_PUBLISHED["sha"] = "rules-2"                                       # (a column taken away from somebody)
    assert qe.cached(ann, cid) is None
    asyncio.run(qe.explain(ann, "w", cid))
    assert qe.cached(ann, cid)
    assert db.x("insert into quality_results (check_id, at, ok) values (?,2,1)", cid) != first and qe.cached(ann, cid) is None


def test_an_explanation_names_nothing_of_workspaces_the_person_isnt_in(monkeypatch):
    import asyncio
    from app import products
    monkeypatch.setattr(qe.lakefiles, "project_of", lambda c: {"sales": "w1", "gone": None}.get(c, "w2"))
    row = {"src_kind": "table", "via_kind": "notebook", "via": "shared/Sales/nb.ipynb", "last_seen": time.time(), "out_schema": "gold", "out_table": "t"}
    monkeypatch.setattr(openlineage, "into", lambda *n: [{**row, "src": "sales.silver.a"}, {**row, "src": "secret.silver.b", "via": "shared/HR secret/nb.ipynb"},
                                                   {**row, "src_kind": "files", "src": "secret/Files/layoffs.csv"}, {**row, "src": "gone.a.b"}])
    monkeypatch.setattr(openlineage, "out_of", lambda *n: [{**row, "out_catalog": "sales"}, {**row, "out_catalog": "secret"}])
    monkeypatch.setattr(products, "all_products", lambda: [{"name": n, "catalog": "sales", "tables": [{"schema": "gold", "table": "x"}]} for n in ("Seen", "Draft")])

    async def powers(user, p):
        return {"see": p["name"] == "Seen"}
    monkeypatch.setattr(products, "powers", powers)
    up = qe._upstream(("sales", "gold", "x"), {"w1"}, {"Sales"})
    theirs = db.x("insert into pipelines (project_id, name, steps) values ('w2', 'pl_secret', '[]')")
    with monkeypatch.context() as m:
        m.setattr(openlineage, "into", lambda *n: [{**row, "src": "sales.silver.a", "via_kind": "pipeline", "via": f"{theirs}:nb_secret.ipynb"}])
        assert "nb_secret" not in qe._upstream(("sales", "gold", "x"), {"w1"}, set())[0]
    db.x("delete from pipelines where id=?", theirs)
    down = asyncio.run(qe._downstream(None, ("sales", "gold", "x"), {"w1"}))
    assert "sales.silver.a" in up[0] and "nb.ipynb" in up[0] and "secret" not in " ".join(up) and "layoffs" not in " ".join(up) and "that's gone" in up[3]
    assert down == ["table sales.gold.t", "1 table in workspaces you're not in", "data product Seen"]
