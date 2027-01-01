"""The share policy (sharing.py, docs/sharing.md): across domains a reason and an end date, renewal, ending,
both sides' to-do, and "make this a data product"."""
import asyncio
import datetime as dt
import sqlite3
import time

import pytest

from app import audit, datagov, dataroles, db, dlp, lakefiles, localgit, privatedata, services as svc, sharing, tablesecurity
from app.auth import User
from app.services import ApiError

U = User(sid="s", sub="u", username="ann", name="Ann", token="t")
TODAY = dt.date.today()
WS = {"A": "Sales", "B": "Finance", "C": "Ops", "D": "Logistics"}


def run(c):
    return asyncio.run(c)


def _clean():
    for t in ("table_shares", "table_grants", "table_shares_ended"):
        db.x(f"delete from {t}")
    db.x("delete from workspace_domains where project_id in ('A', 'B', 'C', 'D')")
    db.x("delete from asset_info where project_id='A' and ref like 'table:lha.%'")
    db.x("delete from domains where name like 'SP %'")


@pytest.fixture
def lk(monkeypatch):
    db.init(); audit.init(); datagov.init(); sharing.init(); privatedata.init(); dlp.init(); dataroles.init(); tablesecurity.init(); localgit.init()  # noqa: E702
    _clean()
    db.x("delete from lakehouses where catalog='lha'")
    db.x("insert into lakehouses values (?,?,?,?,?,?)", "lha", "A", "wh-a", "lha", "u", 0.0)
    state = {"people": {p: {f"oidc~{p.lower()}1": "viewer"} for p in "BCD"}, "calls": [], "allowed": {"read_grants"}, "held": set()}
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "A" if c == "lha" else None)

    async def ops():
        return U

    async def rest(user, method, path, **kw):
        return {"metadata": {"table-uuid": "tid-" + path.rsplit("/", 1)[-1]}}

    async def roles(user, pid):
        return dict(state["people"].get(pid, {}))

    async def call(user, method, path, project=None, **kw):
        if method == "GET":
            return {"assignments": [{"type": "select", "user": u} for u in state["held"]]}
        body = kw.get("json") or {}
        state["calls"].append((path, body))
        state["held"] |= {x["user"] for x in body.get("writes", [])}
        state["held"] -= {x["user"] for x in body.get("deletes", [])}

    async def allowed(user, pid):
        return state["allowed"]

    async def workspaces(user):
        return [{"project-id": k, "project-name": v} for k, v in WS.items()]

    async def in_workspace(user, pid):
        return pid in WS
    for k, f in (("_ops", ops), ("_rest", rest), ("roles", roles), ("lk", call), ("allowed", allowed), ("workspaces", workspaces), ("in_workspace", in_workspace)):
        monkeypatch.setattr(svc, k, f)
    from app import nbstore
    monkeypatch.setattr(nbstore, "workspaces", workspaces, raising=False)
    db.x("delete from identities where project_id in ('B', 'C', 'D')")
    state["domain"] = lambda pid, name: db.x("insert or replace into workspace_domains values (?,?,?,?)", pid, _domain(name), "t", 0.0)
    yield state
    _clean()


def _domain(name: str) -> int:
    r = db.q("select id from domains where name=?", f"SP {name}")
    return r[0]["id"] if r else datagov.save_domain(None, f"SP {name}", "", "t")


def test_within_a_domain_and_without_domains_as_before(lk):
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B"))                          # (neither in a domain: within, as before)
    assert s["policy"] == "within" and s["until"] is None and not sharing.crosses("A", "lha", "dbo", "t", "C")
    lk["domain"]("A", "sales")
    lk["domain"]("C", "sales")
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "C"))
    assert s["policy"] == "within" and not s["reason"]
    s = run(sharing.share(U, "A", "lha", "dbo", "t2", "C", reason="a month's look", until=(TODAY + dt.timedelta(days=30)).isoformat()))
    assert s["policy"] == "within" and s["until"] == (TODAY + dt.timedelta(days=30)).isoformat()      # (an end date within a domain too, when given)


def test_across_domains_needs_a_reason_and_ends(lk):
    lk["domain"]("A", "sales")                                                       # (a domain and none are two)
    with pytest.raises(ApiError, match="needs a reason"):
        run(sharing.share(U, "A", "lha", "dbo", "t", "B"))
    assert not sharing.of_table("lha", "dbo", "t") and not lk["calls"]                 # (nothing shared, nothing granted)
    for until, why in ((TODAY.isoformat(), "after today"), ((TODAY + dt.timedelta(days=400)).isoformat(), "at most a year"), ("soon", "isn't a date")):
        with pytest.raises(ApiError, match=why):
            run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="reports", until=until))
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="  their month-end   reports "))
    assert (s["policy"], s["reason"], s["until"]) == ("across", "their month-end reports", (TODAY + dt.timedelta(days=90)).isoformat())
    assert s["not_ready"][0]["table"] == "lha.dbo.t" and "Not ready to share yet" in s["warning"]      # (readiness: warned, shared)
    lk["domain"]("B", "finance")
    assert sharing.crosses("A", "lha", "dbo", "t", "B")
    lk["domain"]("B", "sales")
    datagov.save_info("A", "table:lha.dbo.t", "t", domain_id=_domain("finance"))   # (a table given to another domain: its domain counts)
    assert sharing.crosses("A", "lha", "dbo", "t", "B") and not sharing.crosses("A", "lha", "dbo", "other", "B")


def test_outside_the_policy(lk):
    lk["domain"]("A", "sales")
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B", policy=False))
    assert s["policy"] == "exempt" and s["until"] is None
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "C", by="hand-over of lha.dbo.t"))
    assert s["policy"] == "exempt" and s["by"] == "hand-over of lha.dbo.t"
    assert sharing.exempt("data product") and not sharing.exempt("ann")
    with pytest.raises(ApiError, match="no end date to renew"):
        run(sharing.renew(U, "A", s["id"]))
    assert sharing.flags("lha", "dbo", "t") is None                                   # (they keep their own reach: no hint)


def test_renew_by_the_sharing_admins_audited(lk):
    lk["domain"]("A", "sales")
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="reports", until=(TODAY + dt.timedelta(days=5)).isoformat()))
    r = run(sharing.renew(U, "A", s["id"], until=(TODAY + dt.timedelta(days=60)).isoformat()))
    assert r["until"] == (TODAY + dt.timedelta(days=60)).isoformat() and r["reason"] == "reports"
    r = run(sharing.renew(U, "A", s["id"], reason="budgeting too"))
    assert r["until"] == (TODAY + dt.timedelta(days=90)).isoformat() and sharing.of_table("lha", "dbo", "t")[0]["reason"] == "budgeting too"
    a = db.q("select * from audit where action='Renewed a table share' and project_id='A' order by id desc")
    assert a and "budgeting too" in a[0]["detail"]
    with pytest.raises(ApiError, match="at most a year"):
        run(sharing.renew(U, "A", s["id"], until=(TODAY + dt.timedelta(days=366)).isoformat()))
    lk["allowed"] = set()
    with pytest.raises(ApiError, match="Only workspace admins"):
        run(sharing.renew(U, "A", s["id"]))
    with pytest.raises(ApiError, match="isn't shared"):
        run(sharing.renew(U, "B", s["id"]))                                           # (the receiving side doesn't renew)


def test_ending_takes_back_and_keeps_it_listed_a_while(lk):
    lk["domain"]("A", "sales")
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="reports", until=(TODAY + dt.timedelta(days=3)).isoformat()))
    run(sharing.share(U, "A", "lha", "dbo", "t", "C", reason="ops", until=(TODAY + dt.timedelta(days=200)).isoformat()))
    assert lk["calls"][-1][1] == {"writes": [{"type": "select", "user": "oidc~c1"}]}
    assert sharing.end_due(TODAY) == []                                               # (its end date is the last day it holds)
    db.x("update table_shares set until=? where id=?", (TODAY - dt.timedelta(days=1)).isoformat(), s["id"])
    assert run(sharing.end_due_now()) == 1               # (every minute: the grant goes at once, not at the 10-minute reconcile)
    assert [x["to_pid"] for x in sharing.of_table("lha", "dbo", "t")] == ["C"] and not sharing.shared_with("B")
    assert ("/permissions/warehouse/wh-a/table/tid-t/assignments", {"deletes": [{"type": "select", "user": "oidc~b1"}]}) in lk["calls"]
    ended = sharing.ended_of_table("lha", "dbo", "t")
    assert [(e["to_pid"], e["reason"]) for e in ended] == [("B", "reports")] and sharing.ended_for("B") == sharing.ended_for("A")[:1]
    assert db.q("select 1 from audit where action='A table share ended' and project_id='A'")
    run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="again", until=(TODAY + dt.timedelta(days=10)).isoformat()))
    assert not sharing.ended_of_table("lha", "dbo", "t")                              # (shared again: no longer "ended")
    db.x("update table_shares set until=? where to_pid='B'", (TODAY - dt.timedelta(days=1)).isoformat())
    sharing.end_due(TODAY)
    db.x("update table_shares_ended set ended_at=?", time.time() - 31 * 86400)
    sharing.end_due(TODAY)
    assert not sharing.ended_of_table("lha", "dbo", "t")                              # (after 30 days, gone)


def test_a_subscription_keeps_a_share_it_needs(lk):
    lk["domain"]("A", "sales")
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="reports", until=(TODAY + dt.timedelta(days=3)).isoformat()))
    db.x("insert into product_shares (sub_id, catalog, schema_name, table_name, to_pid) values (99, 'lha', 'dbo', 't', 'B')")
    try:
        db.x("update table_shares set until=? where id=?", (TODAY - dt.timedelta(days=1)).isoformat(), s["id"])
        assert sharing.end_due(TODAY) == []
        x = sharing.of_table("lha", "dbo", "t")[0]
        assert (x["policy"], x["by"], x["until"]) == ("exempt", "data product", None)
    finally:
        db.x("delete from product_shares where sub_id=99")


def test_shares_from_before_the_policy_are_never_asked(lk):
    db.x("delete from table_shares")
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id, policy) values "
         "('A', 'lha', 'dbo', 't', 'B', 'ann', 1, 'wh-a', 'tid-t', 'before'), ('A', 'lha', 'dbo', 'u', 'B', 'data product', 1, 'wh-a', 'tid-u', 'exempt')")
    lk["domain"]("A", "sales")
    assert sharing.end_due(TODAY) == [] and len(sharing.of_table("lha", "dbo", "t")) == 1
    x = sharing.listed(sharing.of_table("lha", "dbo", "t")[0], WS)
    assert x["policy"] == "before" and x["across"] and not x["ending_soon"] and x["policy_label"] == "from before the policy"
    r = run(sharing.renew(U, "A", x["id"], reason="reports"))                         # (renewing gives it the policy)
    assert r["policy"] == "across" and r["until"]


def test_both_sides_see_it_coming_and_the_product_hint(lk):
    lk["domain"]("A", "sales")
    run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="reports", until=(TODAY + dt.timedelta(days=10)).isoformat()))
    run(sharing.share(U, "A", "lha", "dbo", "far", "B", reason="reports", until=(TODAY + dt.timedelta(days=100)).isoformat()))
    roles = {"A": {"u": "admin"}, "B": {"v": "admin"}, "C": {}}

    async def roles_of(pid):
        return roles.get(pid, {})
    owner = run(sharing.todo(U, WS, roles_of))
    assert [(s["table_name"], s["side"], s["days_left"]) for s in owner["shares"]] == [("t", "owner", 10)]
    assert {h["table"] for h in owner["products"]} == {"t", "far"} and owner["products"][0]["why"] == ["1 share across domains"]
    reader = run(sharing.todo(User(sid="", sub="v", username="vic", name="", token=""), WS, roles_of))
    assert [(s["table_name"], s["side"]) for s in reader["shares"]] == [("t", "reader")] and reader["products"] == []
    nobody = run(sharing.todo(User(sid="", sub="z", username="zed", name="", token=""), WS, roles_of))
    assert nobody == {"shares": [], "products": []}


def test_a_workspace_made_a_moment_ago_is_in_the_to_do(lk, monkeypatch):
    """The names are kept for a minute: one that isn't in them is asked for, instead of its shares being left out."""
    lk["domain"]("A", "sales")
    run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="reports", until=(TODAY + dt.timedelta(days=10)).isoformat()))

    async def roles_of(pid):
        return {"u": "admin"} if pid == "A" else {}

    async def names(pid=None):
        return WS
    monkeypatch.setattr(datagov, "_roles", roles_of)
    monkeypatch.setattr(datagov, "workspace_names", names)
    assert [s["workspace"] for s in run(sharing.todo(U, {}))["shares"]] == [WS["A"]]


def test_three_readers_make_a_product_hint(lk):
    for p in "BCD":
        run(sharing.share(U, "A", "lha", "dbo", "t", p))                              # (no domains: within, but three readers)
    f = sharing.flags("lha", "dbo", "t")
    assert f["why"] == ["shared with 3 workspaces"] and f["across"] == 0 and f["product"] is None
    try:
        db.x("insert into products (name, slug, project_id, catalog, tables, status) values ('SP orders', 'sp-orders', 'A', 'lha', ?, 'draft')",
             '[{"schema": "dbo", "table": "t", "columns": null}]')
    except sqlite3.OperationalError:
        return                                                                        # (products not set up in this run)
    try:
        assert sharing.flags("lha", "dbo", "t")["product"]["name"] == "SP orders"
    finally:
        db.x("delete from products where name='SP orders'")


def test_mcp_tools(lk):
    from app import mcp_server as m
    lk["domain"]("A", "sales")
    with m.acting_as(U):
        with pytest.raises(Exception, match="needs a reason"):
            run(m.share_table("Sales", "lha", "dbo", "t", "Finance"))
        out = run(m.share_table("Sales", "lha", "dbo", "t", "Finance", reason="reports", until=(TODAY + dt.timedelta(days=7)).isoformat()))
        assert out["policy"] == "across" and out["until"] == (TODAY + dt.timedelta(days=7)).isoformat()
        out = run(m.share_tables("Sales", "lha", "Ops", tables=["dbo.t", "dbo.u"], reason="ops"))
        assert out["shared"] == ["dbo.t", "dbo.u"] and out["failed"] == []
        listed = run(m.list_shared_tables("Sales"))
        t = next(x for x in listed["shares"] if x["table"] == "lha.dbo.t" and x["with"] == "Finance")
        assert t["policy"] == "across" and t["ending_soon"] and t["reason"] == "reports" and t["days_left"] == 7
        assert any(x["table"] == "lha.dbo.t" for x in listed["make_a_product"])
        r = run(m.renew_share("Sales", "lha", "dbo", "t", "Finance", until=(TODAY + dt.timedelta(days=30)).isoformat()))
        assert r["until"] == (TODAY + dt.timedelta(days=30)).isoformat() and r["reason"] == "reports"
        theirs = run(m.list_shared_tables("Finance"))["shared_with_this_workspace"]
        assert theirs[0]["until"] == r["until"] and theirs[0]["from"] == "Sales"


def test_the_security_tab_and_governance_show_it(lk):
    from starlette.requests import Request
    from app.main import tpl
    lk["domain"]("A", "sales")
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B", reason="month-end", until=(TODAY + dt.timedelta(days=4)).isoformat()))
    req = Request({"type": "http", "path": "/x", "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})
    rows = sharing.of_table("lha", "dbo", "t")
    h = tpl.get_template("_table_security.html").render(
        request=req, pid="A", catalog="lha", schema="dbo", table="t", x=None, admin=True, limited=False, columns=[], people=[], groups=[], private=[],
        can_write=True, shares=[sharing.listed(r, WS) for r in rows], ended=[], flags=sharing.flags("lha", "dbo", "t", rows),
        terms={"default": "2027-03-01", "first": "2026-12-07", "last": "2027-12-06", "days": 90}, masks={}, names={}, message="", error="",
        share_to=[("C", "Ops", True), ("D", "Logistics", False)])
    assert "across domains" in h and "month-end" in h and "ends in 4 days" in h and f'name="renew" value="{s["id"]}"' in h
    assert 'value="C" data-across="1">Ops (another domain)' in h and 'value="D">Logistics<' in h and "data-share-terms" in h
    assert "Draft a data product from it" in h and "/products/new?ws=A&lakehouse=lha&table=dbo.t" in h
    g = tpl.get_template("governance.html").render(
        request=req, user=User(sid="", sub="u", username="ann", name="Ann", token=""), nav_workspaces=[], domains=[], health={}, mine={}, todo_all=[], issue="",
        todo=[], counts=[], glossary={"terms": [], "domains": [], "q": "", "dom_filter": "", "editable": [], "shared_ok": False, "uses": {}, "count": 0}, om="", visible=set(), owns_any=False, dlp_p={"level": "off"},
        share_todo=[{**rows[0], "state": "ending", "days_left": 4, "side": "owner", "workspace": "Sales", "with": "Finance"}],
        product_hints=[{"pid": "A", "catalog": "lha", "schema": "dbo", "table": "t", "why": ["1 share across domains"], "product": None, "workspace": "Sales"}])
    assert "Table shares ending" in g and "in 4 days" in g and "Renew" in g and "/w/A/lh/lha?schema=dbo&table=t#security" in g
    assert "Make these a data product" in g and "Draft a data product" in g
