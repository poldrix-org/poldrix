"""A data product's warranty, measured (productwarranty.py): freshness by a deadline or a maximum age, promised quality
checks, versions' columns; one mail per break and recovery; the owner leaving."""
import asyncio
import datetime as dt
import json
import time
from types import SimpleNamespace as U
from zoneinfo import ZoneInfo

import pytest

from app import datagov, db, lakefiles, mailer, people, products as pr, productsubs as ps, productwarranty as pw, quality, shortcuts
from app.services import ApiError

PRIYA = U(sub="s-priya", username="priya", name="Priya", kind="user")
DANA = U(sub="s-dana", username="dana", name="Dana", kind="user")
MARCO = U(sub="s-marco", username="marco", name="Marco", kind="user")
TZ = "Europe/Amsterdam"
run = asyncio.run


def at(day, hh, mm=0):                          # a time in the platform's zone; day 2 = Mon 2 Nov 2026
    return dt.datetime(2026, 11, day, hh, mm, tzinfo=ZoneInfo(TZ)).timestamp()


def _clock(monkeypatch, t):
    """pipelines' own clock says t; time.time itself stays as it is for everything else."""
    from app import pipelines
    monkeypatch.setattr(pipelines, "time", U(**{**vars(time), "time": lambda: t}))


@pytest.fixture
def env(monkeypatch):
    db.init(); datagov.init(); shortcuts.init(); ps.init(); pr.init(); quality.init()
    for t in ("products", "product_versions", "product_subs", "product_status", "product_watchers", "domains", "domain_people",
              "workspace_domains", "quality_tables", "quality_checks", "quality_results"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='sales_lh'")
    db.x("insert into lakehouses (catalog, project_id, warehouse_id) values ('sales_lh', 'p-sales', 'whS')")
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p-sales" if c == "sales_lh" else None)
    datagov.remember_columns("sales_lh", "dbo", "orders", [("id", "bigint"), ("amount", "double")])
    did = datagov.save_domain(None, "Sales", "", "admin")
    datagov.set_person(did, {"sub": DANA.sub, "name": "Dana"}, "owner", True, "admin")
    db.x("insert into workspace_domains values ('p-sales', ?, 'admin', 0)", did)
    tid = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values ('p-sales', 'sales_lh', 'dbo', 'orders')")
    cid = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?, 'not_null', ?, '{}', 'fail')", tid, json.dumps(["id"]))

    async def nothing(*a, **k):
        return None
    monkeypatch.setattr(pr, "_run", nothing)
    monkeypatch.setattr(datagov, "reload_columns", nothing)
    p = pr.create(PRIYA, "p-sales", "sales_lh", "Sales orders", description="d", terms="t", tables=["dbo.orders"],
                  warranty={"fresh_mode": "deadline", "fresh_at": "7:00", "weekdays": True, "checks": [str(cid)]})
    run(pr.publish(DANA, pr.send(PRIYA, p)))
    state = {"tables": {"orders": {"columns": [["id", "bigint"], ["amount", "double"]], "changed": at(3, 6)}}, "roles": {"oidc~s-priya": "admin"}, "mail": []}

    async def table_now(c, s, t):
        return state["tables"].get(t)

    async def roles(pid):
        return state["roles"]

    async def everyone():
        return [{"sub": x.sub, "email": f"{x.username}@x.example.net"} for x in (PRIYA, DANA, MARCO)]

    async def send(pid, to, subject, text, **kw):
        state["mail"].append((sorted(to), subject))
        return {"sent": len(to)}
    from app import dataroles, schedules
    monkeypatch.setattr(pw, "table_now", table_now)
    monkeypatch.setattr(dataroles, "workspace_roles", roles)
    monkeypatch.setattr(people, "people", everyone)
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    monkeypatch.setattr(mailer, "send", send)
    monkeypatch.setattr(schedules, "TZ", TZ)
    return pr.get(p["id"]), cid, state


def test_the_stated_warranty_is_structured_and_checked():
    db.init(); pr.init()
    assert pw.describe({"fresh_mode": "deadline", "fresh_at": "07:00", "weekdays": True}) == "every weekday by 07:00"
    assert pw.describe({"fresh_mode": "age", "fresh_hours": 26}) == "never older than 26 hours"
    assert pr._warranty({"fresh_mode": "deadline", "fresh_at": "7:5"})["fresh_at"] == "07:05"
    for bad, msg in (({"fresh_mode": "deadline", "fresh_at": "25:00"}, "time of day"), ({"fresh_mode": "age", "fresh_hours": "0"}, "hours"),
                     ({"checks": ["99999"]}, "No quality check")):
        with pytest.raises(ApiError, match=msg):
            pr._warranty(bad)
    assert pr._warranty({"fresh_by": "daily by 07:00", "checks": "fresh"}) == {**pr._warranty({}), "fresh_by": "daily by 07:00", "checks": ["fresh"]}


def test_deadlines_skip_weekends():
    assert pw.deadlines(at(3, 8), "07:00", False, TZ) == (at(3, 7), at(2, 7))           # Tue 08:00: Tue 07:00, Mon 07:00
    assert pw.deadlines(at(3, 6), "07:00", False, TZ) == (at(2, 7), at(1, 7))           # before today's: yesterday's
    assert pw.deadlines(at(2, 8), "07:00", True, TZ) == (at(2, 7), dt.datetime(2026, 10, 30, 7, tzinfo=ZoneInfo(TZ)).timestamp())   # Mon: Mon, Fri before


def test_fresh_by_a_deadline(env):
    p, cid, state = env
    vs = pr.versions(p["id"])
    j = pw.judge(p, vs, state["tables"], {cid: {"name": "x", "ok": True, "at": 0, "text": ""}}, at(3, 8), TZ)
    assert j["state"] == "kept"                                                         # (new data Tue 06:00, after Mon 07:00)
    state["tables"]["orders"]["changed"] = at(2, 6)                                     # (Mon 06:00: before Mon's deadline)
    j = pw.judge(p, vs, state["tables"], {cid: {"name": "x", "ok": True, "at": 0, "text": ""}}, at(3, 8), TZ)
    assert j["state"] == "degraded" and j["problems"][0]["kind"] == "late" and j["problems"][0]["since"] == at(3, 7)


def test_fresh_by_age_checks_and_interface(env):
    p, cid, state = env
    p = pr.update(PRIYA, p, warranty={"fresh_mode": "age", "fresh_hours": 26})
    run(pr.publish(DANA, pr.send(PRIYA, p)))                                            # 1.0.1 (a patch)
    vs = pr.versions(p["id"])
    tables = {"orders": {"columns": [["id", "varchar"]], "changed": at(3, 8) - 30 * 3600}}
    j = pw.judge(p, vs, tables, {cid: {"name": "orders: no empty id", "ok": False, "at": at(3, 5), "text": "3 rows"}}, at(3, 8), TZ)
    assert [x["kind"] for x in j["problems"]] == ["late", "check", "interface", "interface"]
    assert "30 hours ago" in j["problems"][0]["text"] and "within 26 hours" in j["problems"][0]["text"] and "3 rows" in j["problems"][1]["text"]
    assert {x["text"] for x in j["problems"][2:]} == {"orders.amount is gone (versions 1.0)", "orders.id is varchar, was bigint (versions 1.0)"}
    assert pw.judge(p, vs, {"orders": None}, {cid: None}, at(3, 8), TZ)["problems"][0]["text"].startswith("a promised quality check")


def test_one_mail_per_break_and_recovery_to_owner_and_watchers(env):
    p, cid, state = env
    db.x("insert into quality_results (table_id, check_id, run, at, ok, text) values (1, ?, 'r', ?, 1, '')", cid, at(3, 5))
    sid = db.x("insert into product_subs (product_id, to_pid, lakehouse, major, minor, status) values (?, 'p-fin', 'fin_lh', 1, 0, 'active')", p["id"])
    pw.watch({"id": sid}, MARCO, True)
    assert run(pw.measure(p, at(3, 8)))["state"] == "kept" and state["mail"] == []
    state["tables"]["orders"]["changed"] = at(2, 6)
    assert run(pw.measure(p, at(3, 8)))["state"] == "degraded"
    run(pw.measure(p, at(3, 8, 10)))                                                    # (still degraded: no second mail)
    assert len(state["mail"]) == 1 and state["mail"][0][0] == ["marco@x.example.net", "priya@x.example.net"] and "degraded" in state["mail"][0][1]
    state["tables"]["orders"]["changed"] = at(3, 7, 30)
    assert run(pw.measure(p, at(3, 8, 20)))["state"] == "kept" and "again" in state["mail"][-1][1] and len(state["mail"]) == 2
    pw.watch({"id": sid}, MARCO, False)
    assert not pw.watching(sid, MARCO.sub)


def test_when_the_owner_left_the_domain_owners_act(env):
    p, cid, state = env
    state["roles"] = {"oidc~s-someone": "admin"}
    state["tables"]["orders"]["changed"] = at(2, 6)
    s = run(pw.measure(p, at(3, 8)))
    assert s["owner_left"] and state["mail"][-1][0] == ["dana@x.example.net"]
    todo = pw.to_do(DANA)
    assert {x["kind"] for x in todo} == {"owner", "degraded"}
    (mine,) = pw.to_do(PRIYA)                                     # (they still own it: join its workspace, or have it handed over)
    assert mine["kind"] == "owner" and "aren't in its workspace" in mine["why"]
    assert pw.may_hand_over(DANA, p) and not pw.may_hand_over(MARCO, p)
    p = pw.set_owner(p, {"sub": MARCO.sub, "name": "Marco"})
    assert p["owner_name"] == "Marco" and not pw.status(p["id"])["owner_left"] and [x["kind"] for x in pw.to_do(MARCO)] == ["degraded"]


def test_checks_to_pick_and_what_the_page_shows(env):
    p, cid, state = env
    assert [c["id"] for c in pw.checks_for(p)] == [cid]
    o = pr.out(p, see_draft=True)
    assert o["checks_available"][0]["id"] == cid and o["warranty_status"]["state"] == "Stated, not yet measured"
    db.x("insert into quality_results (table_id, check_id, run, at, ok, text) values (1, ?, 'r', ?, 1, '')", cid, at(3, 5))
    run(pw.measure(p, at(3, 8)))
    assert pr.out(pr.get(p["id"]))["warranty_status"]["state"] == "Warranty kept"


def test_hours_in_words():
    assert pw._hours(1) == "1 hour" and pw._hours(26) == "26 hours" and pw._hours(17.4, 0) == "17 hours" and pw._hours(0.5) == "0.5 hours"


def test_current_since_counts_loads_and_unchanged_refreshes(monkeypatch):
    """A table is current as of its last write, or of a later load that found nothing new; a lake view whose refresh found
    nothing it reads changed is current as of that refresh, but only as far as what it reads in its lakehouse was: a load that
    failed upstream still shows. Another team's product, and a table no pipeline loads, aren't counted."""
    from app import lakeviews, pipelines
    db.init(); lakeviews.init(); pipelines.init()
    for t in ("lake_views", "table_loads", "run_nonces", "run_records"):
        db.x(f"delete from {t}")
    written = {("lh", "bronze", "customers"): at(2, 3), ("lh", "bronze", "codes"): at(1, 3),
               ("lh", "silver", "customers"): at(2, 3), ("lh", "gold", "contacts"): at(2, 3), ("lh", "gold", "snapshot"): at(1, 9)}

    async def _written(c, s, t):
        return written.get((c, s, t))
    monkeypatch.setattr(pw, "_written", _written)

    def view(schema, name, deps, refreshed, message="unchanged: nothing it reads changed", status="success"):
        db.x("insert or replace into lake_views (catalog, schema_name, name, deps, constraints, dropped, refreshed_at, status, message) "
             "values ('lh', ?, ?, ?, '[]', '{}', ?, ?, ?)", schema, name, json.dumps(deps), refreshed, status, message)
    view("silver", "customers", [["lh", "bronze", "customers"], ["lh", "bronze", "codes"], ["lh", "product_ref", "geo__v1_0"]], at(3, 3, 31))
    view("gold", "contacts", [["lh", "silver", "customers"]], at(3, 3, 32))

    # the nightly load ran (Copy into bronze.customers, nothing new) and the refresh found nothing changed
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, run_id, steps) values ('n1', 1, 0, 'r1', ?)", json.dumps([
        {"kind": "copy", "name": "t_customers", "lakehouse": "lh", "target": "bronze.customers", "mode": "upsert"},
        {"kind": "copy", "name": "t_files", "lakehouse": "lh", "target": "Files/raw"},
        {"kind": "refresh", "name": "silver", "lakehouse": "lh"}]))
    _clock(monkeypatch, at(3, 3, 30))
    pipelines.save_record("r1", {"t_customers": {"state": "success"}, "t_files": {"state": "success"}, "silver": {"state": "running"}})
    assert pipelines.last_load("lh", "bronze", "customers") == at(3, 3, 30) and pipelines.last_load("lh", "Files", "raw") is None
    _clock(monkeypatch, at(3, 3, 40))
    pipelines.save_record("r1", {"t_customers": {"state": "success"}, "silver": {"state": "success"}})
    assert pipelines.last_load("lh", "bronze", "customers") == at(3, 3, 30)               # (once per run)

    since = lambda s, t: run(pw.current_since("lh", s, t, written.get(("lh", s, t))))
    assert since("bronze", "customers") == at(3, 3, 30)                                   # loaded, nothing new
    assert since("silver", "customers") == at(3, 3, 30)                                   # (codes: no pipeline loads it; product_ref: another team's)
    assert since("gold", "contacts") == at(3, 3, 30)                                       # through the view it reads
    assert since("gold", "snapshot") == at(1, 9)                                           # a table nothing loads: its last write

    # the next night's load fails: the refresh still finds nothing changed, and the views stay as current as yesterday's load
    view("silver", "customers", [["lh", "bronze", "customers"]], at(4, 3, 31))
    view("gold", "contacts", [["lh", "silver", "customers"]], at(4, 3, 32))
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, run_id, steps) values ('n2', 1, 0, 'r2', ?)", json.dumps([
        {"kind": "copy", "name": "t_customers", "lakehouse": "lh", "target": "bronze.customers"}]))
    pipelines.save_record("r2", {"t_customers": {"state": "failed"}})
    assert since("gold", "contacts") == at(3, 3, 30)

    # a mirror step stands for its whole schema; a refresh that failed confirms nothing
    db.x("insert into run_nonces (nonce, pipeline_id, created_at, run_id, steps) values ('n3', 2, 0, 'r3', ?)", json.dumps([
        {"kind": "mirror", "name": "m", "lakehouse": "lh", "target": "bronze", "mode": "cdc"}]))
    _clock(monkeypatch, at(4, 3, 30))
    pipelines.save_record("r3", {"m": {"state": "success"}})
    assert since("gold", "contacts") == at(4, 3, 30)
    view("gold", "contacts", [["lh", "silver", "customers"]], at(4, 3, 33), message="it failed", status="failed")
    assert since("gold", "contacts") == at(2, 3)


def test_real_freshness_shows_without_a_promise(env):
    p, cid, state = env
    state["tables"]["orders"]["changed"] = at(2, 6)
    run(pw.measure(p, at(3, 8)))
    assert pw.status(p["id"])["changed"] == at(2, 6)
    state["tables"]["orders"]["changed"] = None                                         # (never written: no time to show)
    run(pw.measure(p, at(3, 8)))
    assert pw.status(p["id"])["changed"] is None
    assert not pw.shown(p)["columns_only"]
    p = pr.update(PRIYA, p, warranty={"fresh_mode": "", "checks": [], "support": "us"})
    run(pr.publish(DANA, pr.send(PRIYA, p)))
    s = pw.shown(p)
    assert s["columns_only"] and "Warranty kept" not in s["label"]


def test_the_lists_numbers_kept_and_used_by(env):
    from app import productscore as ps
    p, cid, state = env
    db.x("delete from product_status_log")
    db.x("delete from product_subs")
    now = at(3, 8)
    for days, st in ((1, "kept"), (2, "degraded"), (40, "degraded")):
        db.x("insert into product_status_log values (?,?,?,'')", p["id"], now - days * 86400, st)
    for to, st in (("a", "active"), ("a", "active"), ("b", "active"), ("c", "requested")):
        db.x("insert into product_subs (product_id, to_pid, status) values (?,?,?)", p["id"], to, st)
    db.x("insert into product_subs (product_id, to_pid, status) values (999, 'a', 'active')")
    got = ps.in_list(now)
    assert got[p["id"]] == {"kept_pct": 50.0, "measurements": 2, "used_by": 2} and got[999]["kept_pct"] is None
