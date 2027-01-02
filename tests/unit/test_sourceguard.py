"""Source guardrails (app/sourceguard.py, poldrix_pipelines/sourceturn.py): every query says who asks; limits per connection;
connections made before keep working as they did."""
import asyncio
import datetime as dt
import importlib.util
import json
import re

import pytest
from fastapi import HTTPException

from app import api, audit, connections as cn, crypto, datagov, db, pipelines as pl, services as svc, sourceguard as sg
from app.auth import User
from app.services import ApiError
from support import repo_path

run = asyncio.run
U = User(sid="", sub="u", username="ann@example.com", name="", token="t")
P = "ws-1"


@pytest.fixture
def st(monkeypatch):
    db.init()
    cn.init()
    pl.init()
    for t in ("connections", "connection_slots"):
        db.x(f"delete from {t}")
    s = {"admin": True, "audit": [], "sent": []}

    async def require(user, pid, act, what):
        if not s["admin"]:
            raise ApiError(f"Only workspace admins can {what}.")

    async def names(pid=None):
        return {P: "Sales */ DROP"}
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(datagov, "workspace_names", names)
    monkeypatch.setattr(audit, "record", lambda *a, **k: s["audit"].append((a, k)))
    monkeypatch.setattr(cn, "check_host", lambda h, p, **k: "192.0.2.1")
    monkeypatch.setattr(cn, "_test", lambda *a, **k: None)
    monkeypatch.setattr(cn, "_query", lambda c, sql, params, rows, seconds: s["sent"].append((sql, rows, seconds)) or {"columns": [], "rows": []})
    return s


def conn(name="crm", limits=None, kind="postgres"):
    db.x("insert or replace into connections values (?,?,?,?,?,?,?,?,?,?,?)", P, name, kind, "db.example.com", 5432, "crm", "r",
         crypto.seal("pw"), json.dumps({"limits": limits}) if limits else "", "ann", 0.0)


# ── the label ──
def test_nothing_in_a_name_ends_the_comment_or_breaks_the_driver():
    t = sg.tagged("select 1", sg.label("a*/; drop table x --", "pipeline:50% off\n*/", "/* Sales */", "abc"))
    assert t.endswith(" */ select 1") and t.count("*/") == 1 and t.count("/*") == 1 and "%" not in t and "\n" not in t
    assert sg.label("", "", "") == "poldrix user=- item=- ws=-"
    assert len(sg.label("u" * 999, "i" * 999, "w" * 999)) < 300


def test_a_persons_query_is_labelled(st):
    conn()
    c = run(sg.marked(cn.get(P, "crm", with_secret=True), U, P, "query:notebook"))
    cn.query_sync(c, "select 1")
    assert st["sent"][0][0] == "/* poldrix user=ann@example.com item=query:notebook ws=Sales_DROP */ select 1"


# ── limits ──
def test_a_connection_from_before_works_as_it_did(st):
    conn()
    cn.query_sync(cn.get(P, "crm", with_secret=True), "select 1", None, 5000)
    assert st["sent"][0][1:] == (5000, cn.QUERY_SECONDS) and not db.q("select 1 from connection_slots")


def test_a_new_connection_starts_with_limits_and_keeps_its_own_when_saved_again(st, monkeypatch):
    async def ok(*a, **k):
        return None
    monkeypatch.setattr(cn, "_may_repoint", ok)
    save = lambda n: run(cn.save(P, "postgres", n, "db.example.com", 5432, "crm", "r", "pw", U))     # noqa: E731
    save("new")
    assert sg.of(cn.get(P, "new")) == sg.NEW
    run(sg.save(U, P, "new", {"at_once": 2}))
    save("new")
    assert sg.of(cn.get(P, "new")) == {"at_once": 2}
    conn("old")
    save("old")                                              # (an old one, its password changed: still none)
    assert sg.of(cn.get(P, "old")) == {}


def test_limits_cap_what_code_reads(st):
    conn(limits={"rows": 10, "seconds": 5})
    cn.query_sync(cn.get(P, "crm", with_secret=True), "select 1", None, 5000)
    assert st["sent"][0][1:] == (10, 5)


@pytest.mark.parametrize("bad", [{"at_once": 0.5}, {"at_once": -1}, {"at_once": 101}, {"rows": "many"}, {"other": 1}, {"closed": {"from": "8:00", "to": "18:00"}},
                                 {"closed": {"from": "08:00"}}, {"closed": {"from": "08:00", "to": "08:00"}}, {"closed": {"from": "08:00", "to": "09:00", "days": "sundays"}}, "x"])
def test_what_isnt_a_limit_is_refused(bad):
    with pytest.raises(ApiError):
        sg.check(bad)


def test_empty_means_no_limit():
    assert sg.check({"at_once": "", "seconds": 0, "rows": None, "closed": {"from": "", "to": "", "days": "every"}}) == {}
    assert sg.said(sg.check({"at_once": "2", "closed": {"from": "08:00", "to": "18:00"}})) == "2 at once · closed 08:00–18:00 on weekdays"


def test_closed_hours():
    day = {"closed": {"from": "08:00", "to": "18:00", "days": "weekdays"}}
    night = {"closed": {"from": "22:00", "to": "06:00", "days": "weekdays"}}
    fri, sat, mon = dt.datetime(2027, 1, 8), dt.datetime(2027, 1, 9), dt.datetime(2027, 1, 11)
    at = lambda d, h, m=0: d.replace(hour=h, minute=m)       # noqa: E731
    assert sg.closed(day, at(fri, 8)) == "18:00" and not sg.closed(day, at(fri, 18)) and not sg.closed(day, at(fri, 7, 59)) and not sg.closed(day, at(sat, 12))
    assert sg.closed(night, at(fri, 23)) == "06:00" and sg.closed(night, at(sat, 5, 59)) == "06:00"      # (Friday's night runs into Saturday)
    assert not sg.closed(night, at(sat, 23)) and not sg.closed(night, at(mon, 5)) and not sg.closed({}, at(fri, 12))


def test_closed_refuses_a_query(st, monkeypatch):
    conn(limits={"closed": {"from": "08:00", "to": "18:00", "days": "every"}})
    monkeypatch.setattr(sg, "closed", lambda limits, now=None: "18:00")
    with pytest.raises(ApiError, match="closed to queries until 18:00"):
        cn.query_sync(cn.get(P, "crm", with_secret=True), "select 1")
    assert not st["sent"]


def test_no_more_at_once_than_allowed(st, monkeypatch):
    conn(limits={"at_once": 2})
    a, b = sg.take(P, "crm", 2, "run:1"), sg.take(P, "crm", 2, "run:2")
    assert a and b and sg.take(P, "crm", 2, "run:3") is None and sg.take(P, "other", 2, "run:3")
    monkeypatch.setattr(sg, "WAIT", 0)
    with pytest.raises(ApiError, match="2 queries at once"):
        cn.query_sync(cn.get(P, "crm", with_secret=True), "select 1")
    sg.free(a, "run:2")                                      # (another run can't give it back)
    assert sg.take(P, "crm", 2, "x") is None
    sg.free(a, "run:1")
    cn.query_sync(cn.get(P, "crm", with_secret=True), "select 1")
    assert len(st["sent"]) == 1 and sg.take(P, "crm", 2, "x")     # (given back after)


def test_a_dead_runs_slot_lapses(st):
    s = sg.take(P, "crm", 1, "run:1", ttl=-1)
    assert s and not sg.keep(s, "run:1") and sg.take(P, "crm", 1, "run:2")


def test_only_admins_set_limits_and_only_on_databases(st):
    conn()
    conn("key", kind="secret")
    conn("sqldb-x")
    st["admin"] = False
    with pytest.raises(ApiError, match="Only workspace admins"):
        run(sg.save(U, P, "crm", {"at_once": 1}))
    st["admin"] = True
    for n in ("key", "sqldb-x", "nope"):
        with pytest.raises(ApiError):
            run(sg.save(U, P, n, {"at_once": 1}))
    assert run(sg.save(U, P, "crm", {"at_once": 1}))["limits"] == {"at_once": 1} and len(st["audit"]) == 1
    run(sg.save(U, P, "crm", {}))
    assert sg.of(cn.get(P, "crm")) == {}


# ── a run ──
class _Req:
    def __init__(self, key="k"):
        self.headers = {"x-poldrix-connection-key": key}


@pytest.fixture
def going(st, monkeypatch):
    monkeypatch.setattr(api, "_verify", lambda r: ("", {"azp": "ws"}))
    monkeypatch.setattr(api, "_going", lambda run_id, grace=0: None)
    monkeypatch.setattr(pl, "run_owner", lambda run_id: {"project_id": P, "pipeline_id": 1, "client_id": "ws"})
    monkeypatch.setattr(pl, "run_people", lambda run_id: ("ann", "bob"))
    monkeypatch.setattr(pl, "connection_key_ok", lambda run_id, key: key == "k")
    monkeypatch.setattr(pl, "get", lambda pid, i: {"name": "pl_bronze", "steps": [{"kind": "copy", "connection": "crm"}]})
    monkeypatch.setattr(pl, "reachable", lambda pid, s: {})
    from app import sqldb
    monkeypatch.setattr(sqldb, "by_connection", lambda pid, name: None)


def test_a_run_gets_its_label_limits_and_turn(going):
    conn(limits={"at_once": 1})
    c = run(api.connection_for_run("crm", _Req(), "run-1234567"))
    assert c["label"] == "poldrix user=ann item=pipeline:pl_bronze ws=Sales_DROP run=run-1234" and c["limits"] == {"at_once": 1}
    turn = lambda op, body, rid="r1", key="k": run(api.connection_turn("crm", op, body, _Req(key), rid))     # noqa: E731
    s = turn("take", {})["slot"]
    assert s and turn("take", {}, "r2") == {"wait": True}
    assert turn("keep", {"slot": s}) == {"kept": True} and turn("keep", {"slot": s}, "r2") == {"kept": False}
    turn("free", {"slot": s}, "r2")
    assert turn("take", {}, "r2") == {"wait": True}
    turn("free", {"slot": s})
    assert turn("take", {}, "r2")["slot"]
    for op in ("take", "keep", "free"):
        with pytest.raises(HTTPException):
            turn(op, {"slot": s}, key="wrong")
    with pytest.raises(HTTPException):
        turn("steal", {})


def test_a_run_is_told_when_its_closed_and_a_free_one_needs_no_slot(going, monkeypatch):
    conn()
    assert run(api.connection_turn("crm", "take", {}, _Req(), "r1")) == {"slot": ""}
    monkeypatch.setattr(sg, "closed", lambda limits, now=None: "18:00")
    assert run(api.connection_turn("crm", "take", {}, _Req(), "r1")) == {"closed": "18:00"}


def _load(name):
    spec = importlib.util.spec_from_file_location(f"sg_{name}", repo_path("images/pipelines/poldrix_pipelines") / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class Fail(Exception):
    pass


def test_the_runs_side_waits_gives_back_and_shares_its_turn():
    calls, answers = [], [{"wait": True}, {"wait": True}, {"slot": "s1"}]

    def ask(op, body):
        calls.append(op)
        return answers.pop(0) if op == "take" else {}
    t = _load("sourceturn").Turn("crm", {"at_once": 1}, ask, lambda m: None, Fail, sleep=lambda s: None)
    with pytest.raises(ZeroDivisionError):
        with t.take():
            with t.take():                                   # (a query within a query)
                1 / 0
    assert calls == ["take", "take", "take", "free"]


def test_the_runs_side_without_limits_asks_nothing_and_fails_clearly():
    T = _load("sourceturn").Turn
    with T("crm", {}, None, None, Fail).take():
        pass
    with pytest.raises(Fail, match="closed to queries until 18:00"):
        with T("crm", {"closed": {}, "at_once": 1}, lambda op, b: {"closed": "18:00"}, None, Fail).take():
            pass
    with pytest.raises(Fail, match="no turn came free"):
        with T("crm", {"at_once": 1}, lambda op, b: {"wait": True}, lambda m: None, Fail, wait=0).take():
            pass


def test_the_runs_side_keeps_a_long_one():
    import threading
    kept = threading.Event()
    t = _load("sourceturn").Turn("crm", {"at_once": 1}, lambda op, b: kept.set() if op == "keep" else {"slot": "s"}, lambda m: None, Fail, keep=0.01)
    with t.take():
        assert kept.wait(5)


def test_a_scripts_statements_are_labelled():
    sent = []

    class Cur:
        description, rowcount = None, 1

        def execute(self, q, args=None):
            sent.append(q)

        def nextset(self):
            return None

    class C:
        cursor = lambda self: Cur()                          # noqa: E731
        commit = rollback = close = lambda self: None
    _load("dbscript").run("postgres", C, ["update t set a = 1"], tag=lambda q: f"/* x */ {q}")
    assert sent == ["/* x */ update t set a = 1"]


def test_every_statement_of_a_run_goes_out_labelled_and_limited():
    """The runner's own source (its libraries aren't in this image): reads go through the turn, the label and the limits."""
    s = (repo_path("images/pipelines/poldrix_pipelines") / "__init__.py").read_text()
    body = lambda n: re.search(rf"^def {n}\(.*?(?=^def )", s, re.S | re.M).group(0)      # noqa: E731
    assert "with _turn(conn)" in body("_db_batches") and 'limits["rows"]' in body("_db_batches")
    assert "sql = _tagged(conn, sql)" in body("_db_read") and "_pg_limits(conn)" in body("_db_read") and "_mysql_clock(conn, c, used)" in body("_db_read")
    assert "with _turn(conn)" in body("_run_sql_on_db") and "tag=lambda" in body("_run_sql_on_db")
    assert "_db_read(" not in s.replace(body("_db_batches"), "").replace(body("_db_read"), "")
