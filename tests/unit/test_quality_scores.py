"""Data quality above one table: workspace, domain and data product scores, their trend, a warranty's minimum score, and
rule templates applied to a glossary term's columns, a domain's tables and columns by hand."""
import json
import time

import pytest

from app import datagov, db, productwarranty as pw, quality as q, qualityscores as qs, qualitytemplates as qt
from app.auth import User
from app.services import ApiError

from test_quality import w, U, save, run  # noqa: F401 — the shared fixture



class _Admin(User):
    @property
    def kind(self):
        return "admin"


ADMIN = _Admin(sid="", sub="a", username="admin", name="", token="t")
NOBODY = User(sid="", sub="n", username="n", name="", token="t")


def _table(pid, cat, sch, tab, checks):
    """A table with checks whose last results are given: [(pct, weight, dimension)]."""
    db.x("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule, emails, webhook, changed_by, changed) values (?,?,?,?,?,?,?,?,?)",
         pid, cat, sch, tab, "", "", "", "t", time.time())
    tid = db.q("select id from quality_tables where catalog=? and schema_name=? and table_name=?", cat, sch, tab)[0]["id"]
    for pct, weight, dim, *at in checks:
        db.x("insert into quality_checks (table_id, kind, columns, params, severity, dimension, weight) values (?,?,?,?,?,?,?)",
             tid, "not_null", '["id"]', json.dumps({"target": 100}), "fail", dim, weight)
        cid = db.q("select max(id) m from quality_checks")[0]["m"]
        db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text, in_scope, passed, pct) values (?,?,?,?,?,?,?,?,?,?)",
             tid, cid, "r", at[0] if at else time.time() - 60, 1 if pct >= 100 else 0, 0, "", 100, pct, pct)
    return tid


@pytest.fixture
def gov(w):
    datagov.init()
    qt.init()
    for t in ("domains", "workspace_domains", "asset_info", "glossary", "column_info", "table_columns", "quality_templates", "quality_template_uses"):
        db.x(f"delete from {t}")
    did = datagov.save_domain(None, "Sales", "", "root")
    db.x("insert into workspace_domains values (?,?,?,?)", "p", did, "root", time.time())
    return {"did": did, **w}


def test_a_workspace_averages_its_tables_never_their_rows(gov):
    _table("p", "lh", "s", "big", [(90, 2, "completeness"), (100, 2, "validity")])
    _table("p", "lh", "s", "small", [(100, 3, "completeness")])
    r = qs.workspace("p")
    assert (r["tables"], r["tables_passing"], r["checks"], r["passing"]) == (2, 1, 3, 2)
    assert r["score"] == 97.5                                    # (95 and 100, each table once)
    assert r["dimensions"] == {"completeness": 95.0, "validity": 100.0}
    assert r["worst"][0]["name"] == "lh.s.big"


def test_the_trend_is_the_score_at_the_end_of_each_day(gov):
    now = time.time()
    tid = _table("p", "lh", "s", "t", [(80, 2, "completeness", now - 3 * 86400)])
    cid = db.q("select id from quality_checks where table_id=?", tid)[0]["id"]
    db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text, in_scope, passed, pct) values (?,?,?,?,?,?,?,?,?,?)",
         tid, cid, "r", now - 86400 - 60, 1, 0, "", 100, 100, 100)
    t = qs.trend([tid], days=4, now=now)
    assert [x["score"] for x in t] == [80, 80, 100, 100]


def test_a_domain_is_its_workspaces_tables_unless_given_away(gov):
    _table("p", "lh", "s", "ours", [(100, 2, "completeness")])
    _table("p", "lh", "s", "theirs", [(50, 2, "completeness")])
    other = datagov.save_domain(None, "Finance", "", "root")
    datagov.save_info("p", datagov.table_ref("lh", "s", "theirs"), "root", domain_id=other)
    assert qs.domain(gov["did"])["score"] == 100
    assert qs.domain(other)["score"] == 50


def test_a_warranty_can_promise_a_minimum_score(gov):
    v = {"warranty": {"min_score": 99}, "tables": [], "major": 1, "minor": 0}
    assert pw.promise(v["warranty"])["min_score"] == 99
    j = pw.judge({}, [v], {}, {}, time.time(), "UTC", score=97.5)
    assert j["problems"][0]["text"] == "quality score 97.5% is below the promised 99%"
    assert not pw.judge({}, [v], {}, {}, time.time(), "UTC", score=99.5)["problems"]
    from app import products
    assert products._warranty({"min_score": "99.5"})["min_score"] == 99.5
    with pytest.raises(ApiError):
        products._warranty({"min_score": "120"})


def _known(cat, sch, tab, cols):
    db.x("insert or replace into table_columns values (?,?,?,?,?)", cat, sch, tab, json.dumps(cols), time.time())


def test_a_template_follows_a_glossary_term(gov):
    _known("lh", "s", "customers", [["vat", "varchar"], ["id", "bigint"]])
    _known("lh", "s", "invoices", [["vat_no", "varchar"], ["amount", "decimal(10,2)"]])
    term = datagov.save_term(None, "EU VAT number", "", "", gov["did"], "approved", "root")
    datagov.save_column("p", datagov.table_ref("lh", "s", "customers"), "vat", "", term, "root")
    t = qt.save(ADMIN, "EU VAT number", {"kind": "pattern", "pattern": "^[A-Z]{2}[0-9A-Z]{8,12}$", "target": 99})
    got = run(qt.use(ADMIN, t["id"], "term", term=term))
    assert got["applied"]["added"] == 1
    c = db.q("select c.*, t.table_name from quality_checks c join quality_tables t on t.id=c.table_id where template_id=?", t["id"])
    assert [(r["table_name"], json.loads(r["columns"])) for r in c] == [("customers", ["vat"])]
    assert json.loads(c[0]["params"])["target"] == 99
    # a column linked later gets it at the next round; unlinked, it goes
    datagov.save_column("p", datagov.table_ref("lh", "s", "invoices"), "vat_no", "", term, "root")
    assert qt.apply_all()["added"] == 1
    datagov.save_column("p", datagov.table_ref("lh", "s", "customers"), "vat", "", None, "root")
    assert qt.apply_all()["removed"] == 1
    # a change to the template changes its checks
    qt.save(ADMIN, "EU VAT number", {"kind": "pattern", "pattern": "^[A-Z]{2}", "target": 98}, tid=t["id"])
    assert json.loads(db.q("select params from quality_checks where template_id=?", t["id"])[0]["params"])["target"] == 98
    # its checks aren't removed one by one
    r = db.q("select t.* from quality_tables t join quality_checks c on c.table_id=t.id where c.template_id=?", t["id"])[0]
    cid = db.q("select id from quality_checks where template_id=?", t["id"])[0]["id"]
    with pytest.raises(ApiError, match="template"):
        q.remove("p", r["catalog"], r["schema_name"], r["table_name"], cid)
    qt.delete(ADMIN, t["id"])
    assert not db.q("select 1 from quality_checks where template_id=?", t["id"])
    assert not db.q("select 1 from quality_tables where table_name='invoices'")


def test_a_terms_page_shows_its_rules_and_their_last_results(gov):
    _known("lh", "s", "customers", [["vat", "varchar"], ["id", "bigint"]])
    _known("lh", "s", "invoices", [["vat_no", "varchar"]])
    term = datagov.save_term(None, "EU VAT number", "", "", gov["did"], "approved", "root")
    for tab, col in (("customers", "vat"), ("invoices", "vat_no")):
        datagov.save_column("p", datagov.table_ref("lh", "s", tab), col, "", term, "root")
    t = qt.save(ADMIN, "EU VAT number", {"kind": "pattern", "pattern": "^[A-Z]{2}", "target": 99})
    run(qt.use(ADMIN, t["id"], "term", term=term))
    c = db.q("select c.id, c.table_id from quality_checks c join quality_tables t on t.id=c.table_id where c.template_id=? and t.table_name='customers'", t["id"])[0]
    db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text) values (?,?,?,?,?,?,?)", c["table_id"], c["id"], "r", time.time(), 0, 0, "97% match")
    cols = [u for u in datagov.term_uses(term)]
    got = qt.for_term(term, cols)
    assert [(r["name"], r["severity"]) for r in got] == [("EU VAT number", "fail")]
    by = {x["table"]: x for x in got[0]["columns"]}
    assert by["customers"]["last"]["ok"] == 0 and by["customers"]["last"]["text"] == "97% match"
    assert by["invoices"]["check_id"] and by["invoices"]["last"] is None                     # (made, not run yet)
    assert qt.for_term(term, [x for x in cols if x["table"] == "invoices"])[0]["columns"][0]["table"] == "invoices"   # (only what they may see)


def test_a_template_on_a_domain_with_a_column_and_a_rule_naming_it(gov):
    _known("lh", "s", "orders", [["updated_at", "timestamp(6)"], ["amount", "decimal(10,2)"]])
    _known("lh", "s", "lines", [["qty", "integer"]])
    fresh = qt.save(ADMIN, "Fresh daily", {"kind": "fresh", "hours": 24})
    assert run(qt.use(ADMIN, fresh["id"], "domain", domain=gov["did"], column="updated_at"))["applied"]["added"] == 1
    pos = qt.save(ADMIN, "Not negative", {"kind": "rule", "condition": "{column} >= 0"})
    run(qt.use(ADMIN, pos["id"], "columns", table="lh.s.orders", columns="amount"))
    c = db.q("select * from quality_checks where template_id=?", pos["id"])[0]
    assert json.loads(c["params"])["condition"] == '"amount" >= 0'
    assert c["name"] == "Not negative: amount"
    assert qt.apply_all() == {"added": 0, "changed": 0, "removed": 0, "skipped": 0}       # (stable)
    # a range on text doesn't fit: skipped and said
    rng = qt.save(ADMIN, "Percent", {"kind": "range", "min": 0, "max": 100})
    run(qt.use(ADMIN, rng["id"], "columns", table="lh.s.lines", columns="qty"))
    run(qt.use(ADMIN, rng["id"], "domain", domain=gov["did"], column="updated_at"))
    assert any("don't fit" in s for s in qt.all_templates()[[x["name"] for x in qt.all_templates()].index("Percent")]["skipped"])


def test_who_makes_and_applies_templates(gov):
    with pytest.raises(ApiError, match="Platform admins"):
        qt.save(NOBODY, "x", {"kind": "fresh", "hours": 1})
    t = qt.save(ADMIN, "x", {"kind": "fresh", "hours": 1})
    with pytest.raises(ApiError, match="owners and stewards"):
        run(qt.use(NOBODY, t["id"], "domain", domain=gov["did"]))
    with pytest.raises(ApiError, match="column"):
        run(qt.use(ADMIN, qt.save(ADMIN, "y", {"kind": "not_null"})["id"], "domain", domain=gov["did"]))


def test_a_domains_people_make_value_checks_only(gov, monkeypatch):
    # (templates run on other teams' tables as their workspace identity: no SQL of a steward's own there)
    monkeypatch.setattr(datagov, "roles_of", lambda sub: {gov["did"]: {"steward"}} if sub == "n" else {})
    ok = qt.save(NOBODY, "Fresh", {"kind": "fresh", "hours": 24}, domain=gov["did"])
    assert ok["domain_id"] == gov["did"]
    for check in ({"kind": "rule", "condition": "CAST((SELECT max(ssn) FROM lh.hr.people) AS integer) > 0"},
                  {"kind": "sql", "sql": "SELECT * FROM lh.hr.people"},
                  {"kind": "not_null", "expression": "(SELECT 1)"},
                  {"kind": "fresh", "hours": 1, "where": "1=(SELECT 1)"}):
        with pytest.raises(ApiError, match="platform admin makes those"):
            qt.save(NOBODY, "Bad", check, domain=gov["did"])
    assert qt.save(ADMIN, "Not negative", {"kind": "rule", "condition": "{column} >= 0"})["name"] == "Not negative"
