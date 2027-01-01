"""The platform admin's pages (Status, Runs, Capacity, Query insights, Audit, People, Groups, Workspaces, Gateway, AI, private data)
with a small platform behind them: what they say, for whom, and what they leave out."""
import asyncio
import datetime as dt
import json
import re
import time
from zoneinfo import ZoneInfo

import pytest

from app import db
from app.auth import User

NAMES = {"w-sales": "Sales", "w-log": "Logistics", "w-fin": "Finance"}
MINE = {"w-sales"}
NIGHT = 86400


@pytest.fixture
def web(monkeypatch):
    from fastapi.testclient import TestClient
    from app import (datagov, dlp, gateway, groups, main, needs, people, pipelines as pl, platformalerts as pa, realtime as rt, recycle,
                     runs as rq, services as svc, status as st, tablesecurity, testtraces)
    from app.auth import current_user
    db.init()
    me = User(sid="s", sub="adm", username="ada", name="Ada Admin", token="t")
    monkeypatch.setattr(User, "kind", property(lambda u: "admin" if u.sub.startswith("adm") else "creator"), raising=False)
    monkeypatch.setattr(st, "require_admin", lambda u: None if u.kind == "admin" else (_ for _ in ()).throw(svc.Forbidden("Platform admins only.")))
    for m in ("web.common", "web.admin", "web.admin_ai", "web.platform", "web.governance"):
        mod = __import__(f"app.{m}", fromlist=["x"])
        if hasattr(mod, "_admin"):
            monkeypatch.setattr(mod, "_admin", lambda u: st.require_admin(u))
    projects = [{"project-id": k, "project-name": v} for k, v in NAMES.items()]

    async def lk(user, method, path, project=None, **k):
        if path == "/project-list":
            return {"projects": projects}
        if path == "/user":
            return {"users": [{"id": "oidc~u1", "name": "Mia Berg", "email": "mia@example.org", "user-type": "human"},
                              {"id": "oidc~bot", "name": "service-account-loader", "user-type": "application"}]}
        if path == "/permissions/project/assignments":
            who = {"w-sales": ["oidc~u1"], "w-log": ["oidc~bot"], "w-fin": []}[project]
            return {"assignments": [{"user": u, "type": t} for u in who for t in ("project_admin", "data_admin")]}
        return {}

    async def ops():
        return me

    async def mine(user, *a, **k):
        return [p for p in projects if p["project-id"] in MINE]

    async def none(*a, **k):
        return []

    async def host(path):
        if path == "/v1/host":
            return web_host
        if path == "/v1/containers":
            return {"containers": []}
        return {}
    web_host = {"t": 1, "hostname": "host01", "uptime": 90000, "load": [0.5, 0.4, 0.3], "cpu": {"pct": 12.5, "iowait": 1.0, "cores": [10.0, 15.0], "n": 2},
                "mem": {"total": 16 << 30, "available": 6 << 30, "used": 10 << 30, "cached": 0, "swap_total": 0, "swap_used": 0}, "disks": [], "net": [],
                "fs": [{"paths": ["/"], "total": 193 << 30, "used": 150 << 30, "free": 43 << 30, "pct": 78.0, "inodes_pct": 4.0}], "backup": None,
                "history": {k: [1.0, 2.0, 3.0] for k in ("t", "cpu", "iowait", "mem", "load", "read", "write", "rx", "tx")}}
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "workspaces", mine)
    monkeypatch.setattr(svc, "my_workspaces", mine)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    monkeypatch.setattr(people, "people", none)
    monkeypatch.setattr(groups, "sync", none)
    monkeypatch.setattr(st, "collector", host)
    monkeypatch.setattr(st, "groups", lambda *a, **k: [])        # (no services here: test_status.py)
    monkeypatch.setitem(datagov._ws_names, "at", 0)
    from app import aiconfig, audit, capacity, dataroles, insights, itemshares, jobs, maintenance, privatedata, sharing, approvals, connections, streamjobs, wslimits, mailer, tenant
    for m in (pl, rq, rt, connections, approvals, jobs, recycle, maintenance, datagov, gateway, audit, dlp, privatedata, sharing, tablesecurity, insights, capacity, testtraces,
              groups, pa, needs, people, streamjobs, wslimits, mailer, tenant, aiconfig, dataroles, itemshares):
        if hasattr(m, "init"):
            m.init()
    dataroles._roles_cache.clear()
    st._cache.clear()
    tables = ("runs", "pipelines", "jobs", "platform_alerts", "platform_admins", "needs_hidden", "lakehouses", "lake_maintenance", "trino_queries", "cap_runs", "cap_samples",
              "cap_storage", "gateway", "connections", "connection_shares", "private_columns", "table_security", "table_shares", "dlp_policy", "audit", "schedule_ticks",
              "recycle", "test_people", "test_workspaces", "people_groups", "people_group_members", "workspace_owners")

    def clean():
        for t in tables:
            db.x(f"delete from {t}")
    clean()
    main.app.dependency_overrides[current_user] = lambda: web_user["u"]
    web_user = {"u": me}

    async def signed_in(request):
        return web_user["u"]
    monkeypatch.setattr(main.auth, "current_user", signed_in)
    c = TestClient(main.app)                                    # (without its lifespan: no background work)
    c.as_ = lambda sub: web_user.update(u=User(sid="s", sub=sub, username=sub, name=sub, token="t"))
    c.host = web_host
    c.projects = projects
    yield c
    main.app.dependency_overrides.clear()
    clean()
    st._cache.clear()


def lakehouse(name, pid):
    db.x("insert or replace into lakehouses values (?,?,?,?,?,?)", name, pid, "w", name, "x", 0)


def run(rid, pipeline, pid, status, ended):
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended) values (?,?,?,?,?,?,?,?)", rid, pipeline, pid, status, "{}", ended - 60, ended - 50, ended)


def pipeline(name, pid, schedule=""):
    return db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at) values (?,?,?,?,?,?)", pid, name, "[]", schedule, "me", 1.0)


def alert(key, level, since, notified=None):
    db.x("insert or replace into platform_alerts (key, level, text, first_seen, last_seen, notified_at) values (?,?,?,?,?,?)", key, level, key, since, time.time(), notified)


def needs_box(html):
    return html[html.index('id="status-needs"'):html.index("</section>", html.index('id="status-needs"'))]


def keys(html):
    return re.findall(r'name="key" value="([^"]+)"', needs_box(html))


# ── Status: Needs you ───────────────────────────────────────────────────────────────────────────────────────────────
def bad_night(catalog, pid, days_ago, status="failed"):
    from app import schedules
    tz = ZoneInfo(schedules.TZ)
    at = dt.datetime.combine(dt.datetime.now(tz).date() - dt.timedelta(days=days_ago), dt.time(2, 30), tz)
    db.x("insert into jobs (project_id, kind, title, url, status, message, who, started, finished) values (?,?,?,?,?,?,?,?,?)", pid, "maintenance", f"Nightly maintenance ({catalog})",
         f"/w/{pid}/lh/{catalog}?pane=maintenance", status, "events.readings: a file is missing", "schedule", at.timestamp(), at.timestamp() + 60)
    return at.date().isoformat()


def test_needs_you_puts_everything_that_waits_for_someone_first(web):
    now = time.time()
    alert("backup", "warn", now - 21 * NIGHT - 60)
    lakehouse("log_bronze", "w-log")
    bad_night("log_bronze", "w-log", 2)
    db.x("insert into lake_maintenance (catalog, last_night) values ('log_bronze', ?)", bad_night("log_bronze", "w-log", 1))
    p = pipeline("pl_bronze_erp", "w-sales")
    run("aaaaaaaa-1", p, "w-sales", "FAILURE", now - 18 * 3600)
    html = web.get("/admin/status").text
    box = needs_box(html)
    assert "Needs you (4)" in box and html.index('id="status-needs"') < html.index('id="status-live"')
    assert "No backup recorded for 21" in box and "Nothing could be restored: everything since the start would be lost." in box and "backup.md#setting-them-up" in box
    assert "bad:backup" in keys(html)                                            # (a day without one: a problem, no longer a check)
    assert "Alerts reach nobody" in box and "SMTP_HOST" in box
    assert "Maintenance of log_bronze failed 2 nights in a row" in box and "/w/w-log/lh" not in box     # (they aren't in that workspace: no link into it)
    assert "1 pipeline run failed in the last 24 hours" in box and "pl_bronze_erp in Sales" in box and f"/w/w-sales/pipelines/{p}/runs/aaaaaaaa-1" in box
    live = web.get("/admin/status/live").text
    assert 'hx-swap-oob="true"' in needs_box(live) and "st-problems" not in live and 'hx-swap-oob' not in box


def test_needs_you_is_closed_by_a_person_for_themselves_and_returns_with_news(web):
    from app import needs
    now = time.time()
    alert("backup", "warn", now - 3600)
    html = web.get("/admin/status").text
    shown = keys(html)
    assert set(shown) == {"warn:backup", "bad:mail"}
    closed = web.post("/admin/status/needs/hide", data={"key": shown}).text
    assert "Needs you" not in closed.split(">", 1)[1] and "2 problems hidden," in closed and ">show</button>" in closed
    assert "all good" not in closed                                                             # (closed isn't solved)
    assert "2 problems hidden," in web.get("/admin/status/live").text
    web.as_("adm-2")
    assert "Needs you (2)" in web.get("/admin/status").text                                     # (only for who closed it)
    web.as_("adm")
    p = pipeline("nightly", "w-sales")
    run("bbbbbbbb-1", p, "w-sales", "FAILURE", now - 60)                                         # a new problem: shown by itself
    from app import status as st
    st._cache.clear()
    html = web.get("/admin/status").text
    assert "Needs you (1)" in html and keys(html) == [f"warn:run:{p}"] and "2 problems hidden," in html
    alert("backup", "warn", now - 2 * NIGHT)                                                    # worse: a check became a problem
    assert "bad:backup" in keys(web.get("/admin/status").text)
    needs.hide("adm", ["bad:backup"], now - 7200)
    alert("backup", "bad", now - 90000)
    assert "bad:backup" not in keys(web.get("/admin/status").text)
    db.x("update platform_alerts set first_seen=? where key='backup'", now - 100)                # went away and came back since
    assert "warn:backup" in keys(web.get("/admin/status").text)
    back = web.post("/admin/status/needs/show").text
    assert "Needs you (3)" in back and "hidden," not in back


def test_a_problem_that_came_back_isnt_hidden():
    from app import needs
    i = needs.item("svc:query:trino", "bad", "x", since=10_000)
    row = lambda level, at: {i["key"]: {"key": i["key"], "level": level, "at": at}}              # noqa: E731
    assert needs.hidden(i, row("bad", 10_100)) and needs.hidden(i, row("bad", 9_900))            # (the watch dated it just after)
    assert not needs.hidden(i, row("bad", 5_000)) and not needs.hidden(i, row("warn", 10_100)) and not needs.hidden(i, {})
    assert needs.hidden({**i, "level": "warn"}, row("bad", 10_100))                               # (it got better)


def test_needs_you_leaves_out_what_righted_itself(web):
    from app import needs
    now = time.time()
    p, q, gone = pipeline("ok again", "w-sales"), pipeline("still broken", "w-log"), 987654
    run("r1", p, "w-sales", "FAILURE", now - 7200); run("r2", p, "w-sales", "SUCCESS", now - 3600)
    run("r0", q, "w-log", "FAILURE", now - 40 * 3600); run("r3", q, "w-log", "FAILURE", now - 7200); run("r4", q, "w-log", "FAILURE", now - 600)
    run("r5", gone, "w-log", "FAILURE", now - 600)
    got = needs.failed_runs(now, NAMES, {"w-sales"})
    assert [(x["title"], x["n"], x["link"]) for x in got] == [("still broken", 2, "/admin/runs")]
    assert abs(got[0]["since"] - (now - 40 * 3600)) < 1                                            # (since it began to fail, not since a day ago)
    lakehouse("lh_a", "w-sales"); lakehouse("lh_b", "w-sales")
    d = bad_night("lh_a", "w-sales", 3)
    db.x("insert into lake_maintenance (catalog, last_night) values ('lh_a', ?)", (dt.date.fromisoformat(d) + dt.timedelta(days=2)).isoformat())   # (quiet nights since)
    bad_night("lh_b", "w-sales", 2)
    db.x("insert into lake_maintenance (catalog, last_night) values ('lh_b', ?)", bad_night("lh_b", "w-sales", 1, "success"))
    noon = dt.datetime.now(ZoneInfo("UTC")).replace(hour=12).timestamp()
    assert needs.maintenance(noon, {"w-sales"}) == []


def test_needs_you_is_for_platform_admins(web):
    web.as_("someone")
    for path in ("/admin/status/needs/hide", "/admin/status/needs/show"):
        assert web.post(path, data={"key": "bad:backup"}).status_code == 403
    assert db.q("select * from needs_hidden") == []


def test_all_good_when_nothing_waits(web, monkeypatch):
    from app import mailer
    web.host["backup"] = time.time() - 600
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    db.x("insert into platform_admins (sub, email, name, seen) values ('adm', 'ada@corp.example.org', 'Ada', ?)", time.time())
    box = needs_box(web.get("/admin/status").text)
    assert "all good" in box and "Needs you (" not in box


def test_the_alerts_card_leaves_what_is_open_to_needs_you_and_folds_the_names(web):
    now = time.time()
    alert("backup", "warn", now - 3600)
    for i in range(3):
        db.x("insert into platform_admins (sub, email, name, seen) values (?,?,?,?)", f"a{i}", f"a{i}@corp.example.org", f"Admin {i}", now)
    html = web.get("/admin/status/alerts").text
    assert "<b>check</b>" not in html and "Email isn't set up" not in html and "Would go to 3 platform admins" in html and "st-alert-test" in html
    assert "Admin 1" in html[html.index("<details>"):]


# ── Runs ────────────────────────────────────────────────────────────────────────────────────────────────────────────
def test_schedules_show_how_their_last_run_went_failures_first(web):
    from app import pipelines as pl, runs as rq
    now = time.time()
    ids = {}
    for name, status in (("a_fine", "SUCCESS"), ("b_broken", "FAILURE"), ("c_refused", None), ("d_off", None)):
        ids[name] = pipeline(name, "w-sales", "0 6 * * *")
    pl.switch_schedule("w-sales", ids["d_off"], 1, False)
    for spec in pl.all_specs():
        name = spec["name"]
        if name == "d_off":
            continue
        note = {"a_fine": "2026-01-01 06:00: started run aaaa1111", "b_broken": "2026-01-01 06:00: started run bbbb2222", "c_refused": "2026-01-01 06:00: not started: no identity"}[name]
        rq._note(spec["id"], rq.schedule_key(spec["schedules"][0]), now, note)
    run("aaaa1111-x", ids["a_fine"], "w-sales", "SUCCESS", now - 60)
    run("bbbb2222-x", ids["b_broken"], "w-sales", "FAILURE", now - 60)
    run("bbbb2222-y", ids["a_fine"], "w-sales", "FAILURE", now - 120)                                 # (an older run: the latest one counts)
    html = web.get("/admin/runs").text
    assert "2 failed · 3 on · 1 off" in html and "1 schedule switched off" in html
    assert html.index("b_broken") < html.index("a_fine") and html.index("c_refused") < html.index("a_fine") < html.index("d_off")
    assert f"/w/w-sales/pipelines/{ids['b_broken']}/runs/bbbb2222-x" in html and "started run" not in html and "not started: no identity" in html
    assert html.index("<h2>Running and waiting") < html.index("<h2>Schedules") < html.index("<h2>Limits")
    assert f"0 of {rq.LIMITS['runs']} slots in use" in html and f"all runs 0 of {rq.LIMITS['runs']}" in html      # (folded, but it says how much is used)


# ── Capacity ────────────────────────────────────────────────────────────────────────────────────────────────────────
def test_capacity_names_every_live_workspace_and_only_deleted_ones_are_deleted(web, monkeypatch):
    from app import datagov, services as svc
    now = time.time()
    for i, (pid, failed) in enumerate((("w-sales", 2), ("w-log", 3), ("w-gone", 1))):
        for k in range(failed):
            db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended) values (?,?,?,'FAILURE','{}',?,?,?)", f"{i}-{k}", i, pid, now - 100, now - 100, now - 95)
    html = web.get("/admin/capacity?range=7d").text
    assert '<a href="/w/w-sales">Sales</a>' in html and "Logistics" in html and 'href="/w/w-log"' not in html and "1 deleted workspace" in html
    assert 'href="/monitor?view=runs&status=failed&range=7d&ws=w-sales">2 failed</a>' in html and "3 failed" in html and "ws=w-log" not in html
    # the platform's list can't be read: nobody is called deleted
    monkeypatch.setitem(datagov._ws_names, "at", 0); monkeypatch.setitem(datagov._ws_names, "v", {})

    async def away(*a, **k):
        raise svc.ApiError("away")
    monkeypatch.setattr(svc, "lk", away)
    html = web.get("/admin/capacity?range=7d").text
    assert "can't be read right now" in html and "deleted workspace" not in html and "Workspace …w-log" in html


def test_the_disk_says_whats_free_and_how_fast_it_fills(web):
    from app import capacity as cap
    g = 1 << 30
    rows = [{"at": 0, "mem": 102 * g}, {"at": 7 * NIGHT, "mem": 150 * g}]
    r = cap.growth(rows, 193 * g, 43 * g)
    assert (r["free"], r["grew"], r["over"], r["short"]) == (43 * g, 48 * g, "7 days", True)
    assert cap.growth(rows, 193 * g)["free"] == 43 * g and not cap.growth(rows, 400 * g)["short"]
    assert cap.growth([rows[1], {"at": 7 * NIGHT + 7200, "mem": 140 * g}], 193 * g)["over"] == "2 hours"
    assert cap.growth([], 1) is None and cap.growth(rows, None) is None and cap.growth(rows[:1], 193 * g)["grew"] is None
    now = time.time()
    cap.note("disk", None, 102 * g, now - 6 * NIGHT); cap.note("disk", None, 150 * g, now)
    html = web.get("/admin/capacity?range=7d").text
    assert "43.0 GiB free" in html and "Grew 48.0 GiB" in html and "more than is free" in html


# ── Workspaces ──────────────────────────────────────────────────────────────────────────────────────────────────────
def test_workspaces_say_whom_to_call(web, monkeypatch):
    from app import monitor as mon

    def per_workspace(names, *a, **k):
        last = {"w-log": {"status": "failed", "start": time.time() - 60}, "w-fin": {"status": "success", "start": time.time()}}
        return {pid: {"last": last.get(pid), "failed": int(pid == "w-log")} for pid in names}
    monkeypatch.setattr(mon, "per_workspace", per_workspace)
    db.x("insert into workspace_owners values ('w-sales', 'someone-gone', 1)")
    html = web.get("/admin/workspaces").text
    assert "Made by" not in html and "Mia Berg" in html and "only a service account" in html and ">no admin</span>" in html
    assert html.index("Logistics</a>") < html.index("Finance</a>") < html.index("Sales</a>")          # (the most failures first, then by name)


def test_items_are_counted_also_in_a_workspace_the_admin_is_not_in(web, monkeypatch):
    from app import items as itm
    asked = []

    async def workspace_items(user, pid, name=""):
        asked.append((user.sub, pid))
        return [{"type": "report", "name": "Secret plan", "url": "/x", "ref": "report:1", "detail": "", "modified": None}] * 2 if user.sub == "ops" else []

    async def ops():
        return User(sid="", sub="ops", username="ops", name="", token="o")
    monkeypatch.setattr(itm, "workspace_items", workspace_items)
    monkeypatch.setattr("app.services._ops", ops)
    html = web.get("/admin/workspaces").text
    assert {("ops", p) for p in ("w-sales", "w-log", "w-fin")} <= set(asked) and html.count("2 reports") >= 3 and "Secret plan" not in html


# ── Gateway ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def test_the_gateway_says_which_connections_use_a_server(web, monkeypatch):
    from app import gateway as g
    monkeypatch.setattr(g, "_resolve", lambda h: [__import__("ipaddress").ip_address("10.0.0.7")] if h == "alias.home" else [])
    now = time.time()
    for host, port, addrs in (("db.home", 5432, ["10.0.0.7"]), ("10.0.9.0/28", 1433, ["10.0.9.0/28"]), ("node.home", 8332, ["10.0.0.9"]), ("old.home", 22, ["10.0.0.4"])):
        db.x("insert into gateway (host, port, note, addrs, added_by, added_at) values (?,?,?,?,?,?)", host, port, "", json.dumps(addrs), "ada", now)
    for pid, name, host, port in (("w-sales", "erp", "DB.home", 5432), ("w-log", "by_address", "10.0.0.7", 5432), ("w-log", "by_alias", "alias.home", 5432), ("w-fin", "in_range", "10.0.9.3", 1433),
                                  ("w-fin", "other_port", "node.home", 80), ("w-bin", "gone", "old.home", 22)):
        db.x("insert into connections (project_id, name, kind, host, port) values (?,?,?,?,?)", pid, name, "postgres", host, port)
    db.x("insert into recycle (project_id, kind, ref, name, payload, at) values ('w-bin', 'workspace', 'w-bin', 'Old', '{}', ?)", now)
    for to in ("w-log", "w-bin"):
        db.x("insert into connection_shares values ('w-sales', 'erp', ?, 'x', 1)", to)
    u = g.used_by(g.entries())
    assert {c["name"] for c in u[("db.home", 5432)]} == {"erp", "by_address", "by_alias"} and [c["name"] for c in u[("10.0.9.0/28", 1433)]] == ["in_range"]
    assert u[("node.home", 8332)] == [] and u[("old.home", 22)][0]["gone"] and next(c for c in u[("db.home", 5432)] if c["name"] == "erp")["shared"] == ["w-log"]
    assert {c["name"] for c in g.used_by(g.entries(), resolve=False)[("db.home", 5432)]} == {"erp", "by_address"}
    html = web.get("/admin/gateway").text
    assert html.count(">no connection</span>") == 2 and "only in a deleted workspace" in html and '<a href="/w/w-sales/connections">erp</a>' in html
    assert "/w/w-fin/connections" not in html and "in_range" in html and "unused" not in html


# ── Private data ────────────────────────────────────────────────────────────────────────────────────────────────────
def test_the_private_data_policy_says_what_each_choice_would_do(web):
    from app import dlp
    html = web.get("/admin/governance").text
    assert "No table holds private data that isn't masked" in html and "the 0 tables" not in html
    lakehouse("sales_lh", "w-sales"); lakehouse("old_lh", "w-bin")
    db.x("insert into recycle (project_id, kind, ref, name, payload, at) values ('w-bin', 'workspace', 'w-bin', 'Old', '{}', 1)")
    for c, t, col, dis in (("sales_lh", "people", "email", ""), ("sales_lh", "people", "phone", ""), ("sales_lh", "masked", "email", ""), ("sales_lh", "fine", "email", "ann"), ("old_lh", "people", "email", ""), ("sales_lh", "calls", "phone", "")):
        db.x("insert into private_columns values (?,?,?,?,?,?,?,?)", c, "crm", t, col, col, 0.9, dis, 0)
    for t in ("masked", "people"):
        db.x("insert into table_security (project_id, catalog, schema_name, table_name, definition) values (?,?,?,?,?)", "w-sales", "sales_lh", "crm", t, json.dumps({"columns": [{"column": "Email", "mask": "redact"}]}))
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid) values ('w-sales', 'sales_lh', 'crm', 'people', 'w-fin')")
    x = {e["table"]: e for e in dlp.exposed()}
    assert set(x) == {"people", "calls"} and x["people"]["shared"] == 1 and len(x["people"]["kinds"]) == 1
    assert {t for t in x} == {t for t in ("people", "masked", "fine", "calls") if dlp.unmasked("sales_lh", "crm", t)}
    html = web.get("/admin/governance").text
    assert "2 tables hold private data that isn't masked." in html and "With Off, nobody is told" in html and "/governance/t/w-sales/sales_lh/crm/people" in html
    assert "can't be shared, downloaded or read by AI agents until they're masked; 1 is shared already, which stays" in html.replace("&#39;", "'")
    dlp.set_level("platform", "warn", "ada")
    assert "nobody is told" not in web.get("/admin/governance").text


# ── AI ──────────────────────────────────────────────────────────────────────────────────────────────────────────────
def test_the_ai_page_says_where_a_choice_differs_from_the_advice(web, monkeypatch):
    from app import aiconfig as ai
    good = ai.RECOMMENDED["sql"]["model"]
    models = {"1": {"id": 1, "provider": "ollama", "model": good, "enabled": True}, "2": {"id": 2, "provider": "anthropic", "model": "big", "enabled": True}}
    monkeypatch.setattr(ai, "default_model", lambda with_key=False: models["1"])
    monkeypatch.setattr(ai, "model", lambda i, k=False: models.get(str(i)))
    picked = {"apps": {"conn": 2, "model": ""}}
    monkeypatch.setattr(ai, "choice", lambda f: picked.get(f, {}))
    assert ai.recommendation("sql")["as_is"] and ai.recommendation("search")["as_is"]
    r = ai.recommendation("apps")
    assert not r["as_is"] and r["gets"] == "big" and ai.recommendation("nonsense") is None
    monkeypatch.setattr(ai, "default_model", lambda with_key=False: None)
    assert ai.recommendation("sql")["gets"] == "" and not ai.recommendation("sql")["as_is"]


def test_ai_has_one_row_of_parts(web):
    for path, on, panels in (("/admin/ai", "models", {"models", "evals", "access"}), ("/admin/ai-apps", "guides", {"guides", "packages"})):
        html = web.get(path).text
        row = html[html.index('aria-label="AI and runtime"'):]
        row = row[:row.index("</div>")]
        assert re.findall(r'data-part="(\w+)"', row) == ["models", "evals", "access", "guides", "packages"] and re.findall(r'aria-current="page">([^<]+)', row)
        assert re.search(r'data-part="(\w+)" href="[^"]+" aria-current', row)[1] == on
        assert set(re.findall(r'data-part-panel="(\w+)"', html)) == panels


# ── People and groups ───────────────────────────────────────────────────────────────────────────────────────────────
def test_the_directory_is_one_line_until_it_needs_someone(web, monkeypatch):
    from app import directory
    from app.directory import manage
    state = {"source": "sim", "name": "the test directory", "last_ok": time.time(), "error": None, "counts": {"people": 8, "enabled": 7, "groups": 3, "admins": 1, "creators": 2},
             "clashes": [], "todos": [], "groups": [], "scim": {"endpoint": "https://t/scim/v2", "tokens": [], "last_request": None}}
    monkeypatch.setattr(directory, "CONNECTED", True)
    monkeypatch.setattr(manage, "status", lambda: state)
    card = lambda: (h := web.get("/admin/people").text)[h.index('id="directory"'):h.index("<table")]                # noqa: E731
    assert "8 people, 3 groups" in card() and "Apply now" in card() and "<details>" in card()
    state["todos"] = [{"key": "k", "text": "Remove an account", "at": 1}]
    assert "<details open>" in card()
    state.update(todos=[], error="no answer")
    assert "the last round failed: no answer" in card() and "<details open>" in card()


def test_groups_are_one_line_each(web):
    db.x("insert into people_groups (id, name) values ('g1', 'Care')")
    for i in range(5):
        db.x("insert into people_group_members (group_id, sub, email, name) values ('g1', ?, ?, ?)", f"m{i}", f"m{i}@x.example.org", f"Person {i}")
    html = web.get("/admin/groups").text
    line = html[html.index('<tr id="g-g1">'):html.index('<tr class="group-more"')]
    assert "Care" in line and "Person 2" in line and "Person 3" not in line and "and 2 more" in line and "no rule" in line
    more = html[html.index('id="g-g1-more" hidden'):]
    assert "/admin/groups/g1/rename" in more and "/admin/groups/g1/delete" in more and "Person 4" in more


# ── Audit ───────────────────────────────────────────────────────────────────────────────────────────────────────────
def test_every_audited_route_has_a_plain_name():
    from app import audit, main

    def routes(rs, before=""):
        for r in rs:
            if getattr(r, "methods", None):
                yield from ((m, before + r.path) for m in r.methods if m not in ("GET", "HEAD", "OPTIONS"))
            elif hasattr(r, "original_router"):
                yield from routes(r.original_router.routes, before + getattr(r, "prefix", ""))
            elif hasattr(r, "routes"):
                yield from routes(r.routes, before + getattr(r, "path", ""))
    found = [x for x in routes(main.app.routes) if not audit.SKIP.search(" ".join(x))]
    missing = [x for x in found if audit.name_of(*x).startswith(x[0] + " ")]
    assert len(found) > 300 and not missing, missing


def test_older_entries_get_their_name_and_a_refusal_its_reason_under_it(web):
    from app import audit
    now = time.time()
    db.x("insert into audit (at, who, sub, via, action, project_id, target, ok, detail) values (?,?,?,?,?,?,?,?,?)", now, "ann", "u1", "studio", "POST /governance/t/{pid}/{catalog}/{schema}/{table}/contract",
         "w-sales", "orders", 0, json.dumps({"error": "a reason <here>"}))
    html = web.get("/admin/audit").text
    row = html[html.index("Changed a table's contract".replace("'", "&#39;")):]
    assert "POST /governance" not in html and row.index("refused") < row.index("a reason &lt;here&gt;") < row.index("</td>")
    assert "<th></th>" not in html
    assert len(audit.entries(q="table's contract")) == 1


# ── The audit log as a story; whose pipelines ───────────────────────────────────────────────────────────────────────
def _read(at, sub="u1", who="mia@example.org", app="81", sql='SELECT 1 FROM "sales"."gold_core"."fact_sales"', ok=1, pid="w-sales", n=1, **detail):
    return db.x("insert into audit (at, who, sub, via, action, project_id, target, ok, detail, n) values (?,?,?,?,?,?,?,?,?,?)", at, who, sub, "app", "Read data in an app",
                pid, app, ok, json.dumps({"sql": sql, "rows": "3", **detail}), n)


@pytest.fixture
def story(web, monkeypatch):
    from app import apps, people, services, shownames

    async def allowed(*a, **k):
        return None

    async def acts(*a, **k):
        return {"read_grants"}
    monkeypatch.setattr(services, "require", allowed)
    monkeypatch.setattr(services, "allowed", acts)
    if hasattr(apps, "init"):
        apps.init()

    async def everyone():
        return [{"sub": "u1", "username": "mia@example.org", "email": "mia@example.org", "name": "Mia Berg"},
                {"sub": "u2", "username": "noor@example.org", "email": "noor@example.org", "name": "Noor Haddad"}]
    monkeypatch.setattr(people, "people", everyone)
    db.x("delete from apps"); db.x("delete from identities")
    db.x("insert into apps (id, project_id, name) values (81, 'w-sales', 'Sales Performance')")
    shownames.forget()
    yield web
    db.x("delete from apps"); db.x("delete from identities")
    shownames.forget()


def _rows(html):
    return re.findall(r"<tr><td>.*?</tr>", html, re.S)


def test_a_visit_to_an_app_is_one_line_with_its_queries(story):
    now = time.time() - 9000
    for i in range(4):
        _read(now + i * 60)
    _read(now + 200, sql='WITH x AS (SELECT * FROM "sales"."gold_sales"."rhythm") SELECT * FROM x WHERE a = \'<b>\'')
    _read(now + 250, sub="u2", who="noor@example.org")                       # (someone else)
    _read(now + 260, ok=0, error="no access <now>")                          # (refused: never folded away)
    _read(now + 7200)                                                        # (two hours later: another visit)
    for path in ("/admin/audit", "/w/w-sales/audit"):
        r = story.get(path)
        rows = _rows(r.text)
        assert r.status_code == 200 and len(rows) == 4, (path, len(rows))
        assert "1 query" in rows[0] and "Mia Berg" in rows[0] and 'title="mia@example.org"' in rows[0]
        assert "refused" in rows[1] and "no access &lt;now&gt;" in rows[1] and "Sales Performance" in rows[1]
        assert "Noor Haddad" in rows[2]
        assert "5 queries" in rows[3] and "Sales Performance" in rows[3] and "Read gold_core.fact_sales, gold_sales.rhythm" in rows[3] and "&lt;b&gt;" in rows[3]
        assert "Opened an app" in rows[3] and " x" not in re.search(r"Read [^<]*", rows[3])[0]
    csv = story.get("/admin/audit.csv").text.strip().splitlines()
    assert len(csv) == 9 and "Opened an app" not in "".join(csv)             # (the log itself: every entry, as it was)


def test_the_filters_find_what_the_page_shows(story):
    now = time.time() - 600
    _read(now); _read(now, sub="u2", who="noor@example.org", pid="w-log", app="5")
    for who in ("Mia", "mia@ex", "berg"):
        rows = _rows(story.get("/admin/audit", params={"who": who}).text)
        assert len(rows) == 1 and "Mia Berg" in rows[0], who
    assert len(_rows(story.get("/admin/audit", params={"q": "performance"}).text)) == 1
    assert len(_rows(story.get("/admin/audit", params={"q": "opened an app"}).text)) == 2
    rows = _rows(story.get("/admin/audit", params={"who": "noor"}).text)
    assert "App 5 (deleted)" in rows[0]
    assert "Nothing matches" in story.get("/admin/audit", params={"who": "nobody here"}).text


def test_a_visit_cut_by_the_page_says_so(story, monkeypatch):
    from app import audit
    monkeypatch.setattr(audit, "PAGE", 3)
    now = time.time() - 3000
    for i in range(5):
        _read(now + i * 10)
    first, second = story.get("/admin/audit").text, story.get("/admin/audit?page=1").text
    assert "3 queries" in first and "more on the older page" in first and "Older</a>" in first
    assert "2 queries" in second and "more on the newer page" in second
    _read(now + 9000)
    assert "more on" in story.get("/admin/audit").text and "more on the older page" not in _rows(story.get("/admin/audit").text)[0]


def test_tables_of_a_query():
    from app import audit
    assert audit.tables_in('select * from a.b.c join "a"."b"."d" on 1=1') == ("a.b.c", "a.b.d")
    assert audit.tables_in("select 'from x.y.z' from a.b.c") == ("a.b.c",)
    long = 'select ' + "c, " * 100 + 'd from a.b.c'
    assert audit.tables_in(long[:300]) == ()                                 # (cut before it: not guessed)
    assert audit.tables_in(('select 1 from a.b.c join a.b.dimension on ' + "x = 1 and " * 40)[:300]) == ("a.b.c", "a.b.dimension")
    assert audit.tables_in(("select " + "'x', " * 57 + "1 from a.b.c")[:300]) in ((), ("a.b.c",))


def test_pipelines_are_named_by_their_workspace(story):
    cols = [r["name"] for r in db.q("pragma table_info(identities)")]
    for pid, sa in (("w-sales", "sa-1"), ("w-log", "sa-2")):
        row = {"project_id": pid, "client_id": f"poldrix-ws-{pid}", "sa_user_id": sa}
        db.x(f"insert into identities ({','.join(k for k in row if k in cols)}) values ({','.join('?' for k in row if k in cols)})", *[v for k, v in row.items() if k in cols])
    for i, (sub, projects) in enumerate((("sa-1", ",w-sales,"), ("sa-2", ",w-sales,"), ("u2", ",w-sales,"), ("u1", ",w-sales,"), ("0123456789abcdef", ",w-sales,"))):
        db.x("insert into trino_queries (query_id, at, sub, source, type, state, catalog, projects, tables, sql, shape, wall, cpu, queued, bytes, rows, memory, error, own) "
             "values (?,?,?,'','SELECT','FINISHED','sales',?,'','select 1','s',1,?,0,1,1,1,'',0)", f"q{i}", time.time() - 60, sub, projects, i)
    names = lambda html: [re.sub(r"<[^>]+>", "", x).strip() for x in re.findall(r"<tbody>(.*)</tbody>", html, re.S)[0].split("</tr>") for x in re.findall(r"<td[^>]*>.*?</td>", x, re.S)[:1]]   # noqa: E731
    admin = names(story.get("/admin/queries?view=people&sort=person").text)
    assert admin[1:] == ["Mia Berg", "Noor Haddad", "Pipelines of Logistics", "Pipelines of Sales"] and admin[0] == "0123456789ab"
    mine = names(story.get("/w/w-sales/insights?view=people&sort=person").text)
    assert "Pipelines of Sales" in mine and "Pipelines of another workspace" in mine and not any("Logistics" in x for x in mine)
    assert names(story.get("/admin/queries?view=people&sort=person&dir=desc").text)[0] == "Pipelines of Sales"
    assert "Mia Berg" in story.get("/admin/queries?view=recent&sort=person").text and story.get("/admin/queries?view=failed&sort=person").status_code == 200


def _query(i, sub, shape, cpu, wall=1.0, error=""):
    db.x("insert into trino_queries (query_id, at, sub, source, type, state, catalog, projects, tables, sql, shape, wall, cpu, queued, bytes, rows, memory, error, own) "
         "values (?,?,?,'','SELECT','FINISHED','sales',',w-sales,',?,?,?,?,?,0,1,1,1,?,0)", f"h{i}", time.time() - 60, sub, f"sales.gold.{shape}", f"select * from {shape}", shape, wall, cpu, error)


def test_a_contributor_sees_their_own_queries_and_a_viewer_none(story, monkeypatch):
    from app import nbstore, services as svc
    db.x("delete from trino_queries")
    _query(1, "adm", "mine", 1, error="MINE: broke")
    for i in (2, 3, 4):
        _query(i, "u2", "secret", 90, error="SECRET: broke")
    writes = [True]

    async def none(*a, **k):
        return set()

    async def access(*a, **k):
        return True, writes[0]
    monkeypatch.setattr(svc, "allowed", none)
    monkeypatch.setattr(nbstore, "access", access)
    for ask in ("", "?view=heaviest", "?view=recent", "?view=failed&own=1", "?view=recent&person=u2", "?view=people", "?view=people&sort=person", "?view=recent&q=secret", "?sort=people"):
        html = story.get("/w/w-sales/insights" + ask).text
        assert "Your own queries on" in html and "SECRET" not in html and "gold.secret" not in html and "Noor" not in html and "By person" not in html, ask
    assert "sales.gold.mine" in story.get("/w/w-sales/insights").text and "4 quer" not in story.get("/w/w-sales/insights").text
    writes[0] = False
    r = story.get("/w/w-sales/insights")
    assert r.status_code == 403 and "ask an admin to see its queries" in r.text and "gold.mine" not in r.text


def test_the_checks_of_a_table_are_one_line_that_opens_to_each(story):
    db.x("delete from trino_queries")
    for i, shape in enumerate(("c1", "c2", "c2")):
        _query(i, "u1", shape, 2)
    db.x("update trino_queries set checks='sales.gold.orders'")
    _query(9, "u1", "report", 1)
    html = story.get("/admin/queries").text
    assert html.count('<details class="q iq">') == 2 and "2 queries, opens to each" in html and html.count('class="iq-each"') == 2
    assert re.search(r"Checks</span> sales\.gold\.orders", html)


def test_query_insights_opens_on_what_uses_the_most_and_leaves_out_people_when_each_has_one(story, monkeypatch):
    from app import services as svc
    db.x("delete from trino_queries")
    for i in range(5):
        _query(i, "u1", "often", 0.1)
    _query(9, "u1", "heavy", 90)
    html = story.get("/admin/queries").text
    assert html.index("sales.gold.heavy") < html.index("sales.gold.often") and ">People</a>" not in html
    assert '<span class="here">Query insights</span>' in html and "view=frequent" not in html
    often = story.get("/admin/queries?view=frequent").text                       # (an older link still opens; sorted by runs)
    assert often.index("sales.gold.often") < often.index("sales.gold.heavy")
    _query(10, "u2", "often", 0.1)
    assert ">People</a>" in story.get("/admin/queries").text
    grants = {"read_grants"}

    async def allowed(user, pid):
        return grants
    monkeypatch.setattr(svc, "allowed", allowed)
    from app.web import common
    monkeypatch.setattr(common, "WS_TAB", re.compile(r"^/w/([^/]+)/(insights|storage)$"))        # (these tests' workspaces have no real ids)
    page = story.get("/w/w-sales/insights").text                                 # (in a workspace: under Usage, beside Storage)
    assert page.index("sales.gold.heavy") < page.index("sales.gold.often") and re.search(r'class="chip active" href="/w/w-sales/insights">Queries', page)
    assert re.search(r'/storage" class="active" *aria-current="page">Usage', page)


# ── Whom to call; who uses a feature ────────────────────────────────────────────────────────────────────────────────
def test_a_workspace_only_the_platforms_account_administers_names_its_domains_owner(web, monkeypatch):
    from app import config, dataroles, monitor as mon, people
    monkeypatch.setattr(mon, "per_workspace", lambda names, *a, **k: {pid: {"last": None, "failed": int(pid == "w-log")} for pid in names})
    monkeypatch.setattr(config, "ADMIN_USER", "ada")                     # (whoever is signed in here is the platform's first account)

    async def roles(pid):
        return {"w-sales": {"oidc~adm": "admin", "oidc~u1": "member"}, "w-log": {"oidc~adm": "admin", "oidc~u1": "admin"}, "w-fin": {}}[pid]
    monkeypatch.setattr(dataroles, "workspace_roles", roles)

    async def everyone():
        return [{"sub": "own-gone", "name": "Old Owner", "enabled": False}]
    db.x("insert into domains (id, name) values (901, 'Trade')")
    db.x("insert into workspace_domains (project_id, domain_id) values ('w-sales', 901)")
    for sub, name in (("own-1", "Elena <Varga>"), ("own-gone", "Old Owner"), ("adm", "Ada Admin")):
        db.x("insert into domain_people (domain_id, sub, name, role) values (901, ?, ?, 'owner')", sub, name)
    real = people.people
    monkeypatch.setattr(people, "people", everyone)
    try:
        html = web.get("/admin/workspaces").text
        row = lambda name: html[html.index(f"{name}</a>"):html.index("</tr>", html.index(f"{name}</a>"))]   # noqa: E731
        assert "no admin of its own" in row("Sales") and "Call Elena &lt;Varga&gt;" in row("Sales") and "Old Owner" not in row("Sales")
        assert "no admin of its own" not in row("Logistics") and "Mia Berg" in row("Logistics") and "Call " not in row("Logistics") and ">1 failed</a>" in row("Logistics")
        assert "In no domain: nobody to call" in row("Finance")
        db.x("delete from domain_people where domain_id=901 and sub='own-1'")
        html = web.get("/admin/workspaces").text
        assert "Trade has no owner to call" in row("Sales")
    finally:
        monkeypatch.setattr(people, "people", real)
        for t, c in (("domains", "id"), ("workspace_domains", "domain_id"), ("domain_people", "domain_id")):
            db.x(f"delete from {t} where {c}=901")


def test_tenant_settings_say_who_uses_a_feature(web):
    from app import aiconfig, apps, tenant
    now = time.time()

    def did(action, sub="u1", via="studio", n=1, ok=1, at=now - 60, pid="w-sales"):
        db.x("insert into audit (at, who, sub, via, action, project_id, target, ok, detail, n) values (?,?,?,?,?,?,'',?,'{}',?)", at, sub, sub, via, action, pid, ok, n)
    apps.init()
    for t in ("app_opens", "item_shares", "report_subs", "git_links", "ai_models", "ai_settings"):
        db.x(f"delete from {t}")
    assert not any(tenant.used().values())
    did("Downloaded query results", n=3); did("Downloaded unmasked private data")                    # (one download, said twice)
    did("Downloaded unmasked private data", "u2", "mcp"); did("Downloaded query results", "u3", ok=0); did("Downloaded query results", "u4", at=now - 40 * 86400)
    did("Read through the OData feed", via="odata", n=7)
    db.x("insert into test_people values ('robot')"); did("Downloaded query results", "robot")
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid) values ('w-sales', 'sales', 'gold', 'a', 'w-log')")
    db.x("insert into item_shares (project_id, kind, ref, to_pid) values ('w-sales', 'report', '1', 'w-log')")
    for sub, aid in (("u1", 1), ("u1", 2), ("u2", 1)):
        db.x("insert into app_opens (app_id, project_id, sub, day, n, last) values (?, 'w-sales', ?, '2026-01-01', 1, ?)", aid, sub, now)
    mid = db.x("insert into ai_models (name, provider, model, enabled) values ('Outside model', 'anthropic', 'm-1', 1)")
    aiconfig.set_choice("apps", str(mid))
    u = tenant.used()
    assert u["downloads"] == ["2 people, 4 downloads", "1 person read through the Excel feed, 7 times"]
    assert u["sharing"] == ["1 workspace shares something"] and u["apps"] == ["2 people opened 2 apps"] and u["git"] == [] and u["subscriptions"] == []
    assert u["external_ai"] == ["App builder uses Outside model"]
    tenant.set_("git", False, "ada")
    html = web.get("/admin/tenant").text
    assert "2 people, 4 downloads" in html and "nobody" in html and '<span class="badge">off</span>' in html and "isn&#39;t logged" in html.replace("isn't", "isn&#39;t")
    db.x("delete from tenant_settings")
    assert "ix_audit_action" in str(db.q("explain query plan select count(*) from audit where action in ('a') and at >= 1"))
    for t in ("app_opens", "item_shares", "ai_models", "ai_settings"):
        db.x(f"delete from {t}")


# ── What a person looks after, and handing it over ──────────────────────────────────────────────────────────────────
LEFT, NEW = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
GONE = "33333333-3333-4333-8333-333333333333"


@pytest.fixture
def leaver(web, monkeypatch):
    """Someone who left: two tables they own (one also as steward) in Sales, one in Logistics, a product; Ada may change Sales only."""
    from app import datagov, dataroles, people, products, productsubs, services
    products.init(); productsubs.init()

    async def everyone():
        return [{"sub": NEW, "username": "noor", "email": "noor@example.org", "name": "Noor Haddad", "kind": "guest", "enabled": True, "pending": False, "directory": True, "created": 0, "quota": None},
                {"sub": LEFT, "username": "sam", "email": "sam@example.org", "name": "Sam Old", "kind": "creator", "enabled": False, "pending": False, "directory": False, "created": 0, "quota": None}]

    async def found(user, email):
        return {"id": f"oidc~{NEW}", "name": "Noor Haddad", "email": email} if email == "noor@example.org" else {"id": f"oidc~{LEFT}", "name": "Sam Old", "email": email} if email.startswith("sam") else None

    async def powers(user, pid, ref=None):
        return {"admin": pid == "w-sales", "domain_roles": set()}

    async def kc(method, path, **k):
        return type("R", (), {"status_code": 404 if path.endswith(GONE) else 200, "json": lambda self: {}})()

    async def roles(*a):
        return {}
    monkeypatch.setattr(people, "people", everyone)
    monkeypatch.setattr(people, "_kc", kc)
    monkeypatch.setattr(services, "find_person", found)
    monkeypatch.setattr(datagov, "powers", powers)
    monkeypatch.setattr(datagov, "_roles", roles)
    tables = ("asset_info", "products", "domains", "domain_people", "workspace_domains")
    for t in tables:
        db.x(f"delete from {t}")
    for pid, ref, owner, steward in (("w-sales", "table:sales.gold.orders", LEFT, LEFT), ("w-sales", "table:sales.gold.customers", LEFT, "x-other"), ("w-log", "table:log.gold.trips", LEFT, None),
                                     ("w-bin", "table:old.gold.gone", LEFT, None), ("w-sales", "table:sales.gold.lost", GONE, None)):
        db.x("insert into asset_info (project_id, ref, owner_sub, owner_name, steward_sub, steward_name) values (?,?,?,?,?,?)", pid, ref, owner, "Sam Old" if owner == LEFT else "Lee <Gone>", steward, steward or "")
    db.x("insert into recycle (project_id, kind, ref, name, payload, at) values ('w-bin', 'workspace', 'w-bin', 'Old', '{}', 1)")
    db.x("insert into products (id, slug, name, project_id, owner_sub, owner_name, tables) values (71, 'orders', 'Orders', 'w-log', ?, 'Sam Old', '[]')", LEFT)
    db.x("insert into domains (id, name) values (902, 'Trade')")
    db.x("insert into domain_people (domain_id, sub, name, role) values (902, ?, 'Sam Old', 'steward')", LEFT)
    yield web
    for t in tables:
        db.x(f"delete from {t}")


def test_people_say_what_they_look_after_and_who_left_comes_first(leaver):
    html = leaver.get("/admin/people").text
    rows = re.findall(r"<tr data-name.*?</tr>", html, re.S)
    assert [("Sam Old" in r, "Lee &lt;Gone&gt;" in r, "Noor Haddad" in r) for r in rows] == [(True, False, False), (False, True, False), (False, False, True)]
    assert "3 tables, 1 product still theirs" in rows[0] and "also steward of 1 table, 1 domain role" in rows[0] and "Hand over…" in rows[0] and "Enable" in rows[0]
    assert "0 of " in rows[0] and "/quota" in rows[0] and "Workspaces they may create" in rows[0] and "/kind" not in rows[2] and "/enabled" not in rows[2] and "Reset 2FA" in rows[2]   # (noor: the directory's)
    assert "their account is gone" in rows[1] and "1 table still theirs" in rows[1] and "nothing" in rows[2] and "Hand over" not in rows[2]
    assert html.count("are disabled and enabled there.") == 1


def test_handing_over_shows_first_changes_what_it_may_and_says_what_not(leaver):
    from app import audit
    url = f"/admin/people/{LEFT}/hand-over"
    page_ = leaver.get(url).text
    assert "sales.gold.orders" in page_ and "owner and steward" in page_ and "old.gold.gone" not in page_ and page_.count("not by you") == 2
    assert "steward" in page_ and "the domain&#39;s page" in page_.replace("the domain's page", "the domain&#39;s page") and 'method="post" action="/admin/people' not in page_
    ask = leaver.get(url, params={"to": "noor@example.org"}).text
    assert "Hand 2 things to Noor Haddad?" in ask and "1 table and 1 product of Logistics" in ask
    mark = re.search(r'name="mark" value="(\w+)"', ask)[1]
    owners = lambda: {r["ref"].split(".")[-1]: (r["owner_sub"], r["steward_sub"]) for r in db.q("select * from asset_info")}   # noqa: E731
    before = owners()
    assert "same person" in leaver.get(url, params={"to": "sam@example.org"}).text and "Nobody uses" in leaver.get(url, params={"to": "who@example.org"}).text
    r = leaver.post(url, data={"to": "noor@example.org", "mark": "0" * 24}, follow_redirects=False)
    assert r.status_code == 303 and owners() == before                       # (another list than the one shown: nothing changes)
    after = leaver.post(url, data={"to": "noor@example.org", "mark": mark}).text
    assert "Noor Haddad has 2 tables now." in after and "Not log.gold.trips:" in after and "Not Orders:" in after
    now = owners()
    assert now["orders"] == (NEW, NEW) and now["customers"] == (NEW, "x-other") and now["trips"] == (LEFT, None) and now["gone"] == (LEFT, None)
    assert db.q("select owner_sub from products where id=71")[0]["owner_sub"] == LEFT
    log = [(e["action"], e["ok"]) for e in audit.entries() if e["action"] != "Handed over what a person looked after"]
    assert sorted(log) == sorted([("Named a table's owner and steward", 1)] * 2 + [("Named a table's owner and steward", 0), ("Handed a data product to someone", 0)])


def _account(monkeypatch, enabled):
    from app import people

    async def kc(method, path, **k):
        if enabled is None:
            raise OSError("no answer")
        return type("R", (), {"status_code": 404 if path.endswith(GONE) else 200, "json": lambda self: {"enabled": enabled}})()
    monkeypatch.setattr(people, "_kc", kc)


@pytest.mark.parametrize("enabled", [True, None])
def test_who_can_still_sign_in_isnt_handed_over_by_being_platform_admin(leaver, monkeypatch, enabled):
    _account(monkeypatch, enabled)                                           # (nor when Keycloak doesn't answer)
    html = leaver.get(f"/admin/people/{LEFT}/hand-over").text
    assert html.count("not by you") == 2 and "as platform admin" not in html


def test_a_platform_admin_hands_over_everything_of_someone_who_left(leaver, monkeypatch):
    from app import audit, datagov, productsubs, products
    _account(monkeypatch, False)
    url = f"/admin/people/{LEFT}/hand-over"
    ask = leaver.get(url, params={"to": "noor@example.org"}).text
    assert "not by you" not in ask and "You can't hand over" not in ask and "Hand everything to Noor Haddad?" in ask and "2 of this is outside" in ask
    mark = re.search(r'name="mark" value="(\w+)"', ask)[1]
    _account(monkeypatch, True)                                              # (enabled again since the page was opened: their own again)
    assert "Not log.gold.trips:" in leaver.post(url, data={"to": "noor@example.org", "mark": mark}).text
    assert db.q("select owner_sub from products where id=71")[0]["owner_sub"] == LEFT
    _account(monkeypatch, False)
    mark = re.search(r'name="mark" value="(\w+)"', leaver.get(url, params={"to": "noor@example.org"}).text)[1]
    assert "Noor Haddad has 1 table and 1 product now." in leaver.post(url, data={"to": "noor@example.org", "mark": mark}).text
    assert {r["owner_sub"] for r in db.q("select owner_sub from asset_info where ref in ('table:log.gold.trips', 'table:sales.gold.orders')")} == {NEW}
    assert db.q("select owner_sub from products where id=71")[0]["owner_sub"] == NEW
    as_admin = [e for e in audit.entries() if e["ok"] and "platform admin" in str(e["detail"])]
    assert len(as_admin) == 2                                                # (the ones in Sales were Ada's to give anyway)
    # it gives no other right: the table's own page, certifying and the product's subscribers are as they were
    import asyncio
    ada = type("U", (), {"sub": "adm", "username": "ada", "kind": "admin"})()
    assert not datagov.may_assign(asyncio.run(datagov.powers(ada, "w-log"))) and not asyncio.run(productsubs.decides(ada, products.get(71)))


def test_a_platform_admin_hands_over_what_an_account_that_is_gone_left(leaver, monkeypatch):
    _account(monkeypatch, True)
    db.x("update asset_info set project_id='w-log' where owner_sub=?", GONE)
    assert "not by you" not in leaver.get(f"/admin/people/{GONE}/hand-over").text


def test_an_account_keycloak_wont_speak_of_is_handed_over_once_someone_says_it_was_deleted(leaver, monkeypatch):
    from app import audit, people
    answer = {"status": 403}

    async def kc(method, path, **k):                                        # (what it answers for deleted accounts and for platform admins alike)
        return type("R", (), {"status_code": answer["status"] if path.endswith(GONE) else 200, "json": lambda self: {"enabled": True}})()
    monkeypatch.setattr(people, "_kc", kc)
    db.x("update asset_info set project_id='w-log' where owner_sub=?", GONE)
    url = f"/admin/people/{GONE}/hand-over"
    rows = re.findall(r"<tr data-name.*?</tr>", leaver.get("/admin/people").text, re.S)
    assert ["No account found" in r for r in rows if "Lee &lt;Gone&gt;" in r] == [True]
    ask = leaver.get(url, params={"to": "noor@example.org"}).text
    assert 'name="deleted"' in ask and "no account found" in ask and "not by you" not in ask
    mark = re.search(r'name="mark" value="(\w+)"', ask)[1]
    owner = lambda: db.q("select owner_sub from asset_info where ref='table:sales.gold.lost'")[0]["owner_sub"]     # noqa: E731
    r = leaver.post(url, data={"to": "noor@example.org", "mark": mark}, follow_redirects=False)
    assert r.status_code == 303 and "notice=" not in r.headers["location"] and owner() == GONE            # (said why, changed nothing)
    # a platform admin seen lately, a workspace's identity, and an answer that isn't about this account: they left nothing
    for add, drop in (("insert into platform_admins (sub, email, name, seen) values (?, '', 'Lee', 1)", "delete from platform_admins where sub=?"),
                      ("insert into identities (project_id, client_id, client_uuid, secret, sa_user_id) values ('w-x', 'c', 'u', '', ?)", "delete from identities where sa_user_id=?")):
        db.x(add, GONE)
        assert "No account found" not in leaver.get("/admin/people").text
        assert "Not sales.gold.lost:" in leaver.post(url, data={"to": "noor@example.org", "mark": mark, "deleted": "1"}).text and owner() == GONE
        db.x(drop, GONE)
    answer["status"] = 500
    assert "No account found" not in leaver.get("/admin/people").text and "not by you" in leaver.get(url).text
    answer["status"] = 403
    assert "Noor Haddad has 1 table now." in leaver.post(url, data={"to": "noor@example.org", "mark": mark, "deleted": "1"}).text and owner() == NEW
    assert any("says who handed it over" in str(e["detail"]) for e in audit.entries() if e["ok"])


def test_only_platform_admins_hand_over(leaver, monkeypatch):
    leaver.as_("u1")
    assert leaver.get(f"/admin/people/{LEFT}/hand-over").status_code == 403 and leaver.post(f"/admin/people/{LEFT}/hand-over", data={"to": "x", "mark": "x"}).status_code == 403


# ── Services that are fine fold; can it be restored ─────────────────────────────────────────────────────────────────
def test_groups_that_are_fine_are_a_line_and_the_others_come_first(web, monkeypatch):
    from app import status as st
    row = {"name": "x", "label": "svc", "state": "running", "level": "ok", "note": "healthy", "image": "", "up_since": time.time() - 60, "finished_at": None, "restarts": 0, "startup": False,
           "cpu": 1.0, "mem": 1, "mem_pct": 1, "mem_limit": 2, "net_rx_bps": None, "net_tx_bps": None, "blk_read_bps": None, "blk_write_bps": None}
    g = lambda key, level, n: {"key": key, "title": key.title(), "level": level, "rows": [{**row, "level": level}] * n, "running": n, "count": n, "cpu": 1, "mem": 1}   # noqa: E731
    monkeypatch.setattr(st, "groups", lambda *a, **k: [g("edge", "ok", 3), g("query", "bad", 1), g("studio", "info", 1)])
    for path in ("/admin/status", "/admin/status/live"):
        html = web.get(path).text
        assert html.index('<section class="st-group lvl-bad" id="st-query">') < html.index('<details class="st-fold" id="st-edge">') < html.index('<details class="st-fold" id="st-studio">')
        assert 'id="st-services"' not in html                                   # (one line for all: only when all are fine)
        assert "Show 3 services" in html and "Show 1 service<" in html and html.count("<table class=\"items panel st-ctr\"") == 3


def test_services_that_are_all_fine_are_one_line_and_what_ran_once_says_so(web, monkeypatch):
    from app import status as st
    row = {**dict.fromkeys(st.ROW_KEYS), "name": "x", "label": "svc", "state": "running", "level": "ok", "note": "healthy", "up_since": None, "startup": False, "mem_pct": None}
    g = lambda key, rows: {"key": key, "title": key.title(), "level": "ok", "rows": rows, "running": sum(r["state"] == "running" for r in rows), "count": len(rows), "cpu": 0, "mem": 0}  # noqa: E731
    monkeypatch.setattr(st, "groups", lambda *a, **k: [g("edge", [row, row]), g("studio", [row, {**row, "state": "exited", "note": "done"}])])
    html = web.get("/admin/status").text
    assert "4 in 2 groups · all fine" in html and html.index('id="st-services"') < html.index('id="st-edge"')
    assert "2 of 2 running" in html and "1 running, 1 runs only once and is done" in html


def test_a_clash_of_two_writers_is_said_in_words():
    from app import plainwhy
    clash = "Failed to commit: CatalogCommitConflicts, context: { expected: 7 }"
    assert plainwhy.plain(f"events.readings: compact: {clash}") == "events.readings: two jobs wrote to this table at the same time"
    assert plainwhy.plain(f"events.readings: compact: {clash}; expire: no room; dbo.t: rewrite: {clash}") == \
        "events.readings: two jobs wrote to this table at the same time; expire: no room; dbo.t: two jobs wrote to this table at the same time"
    assert plainwhy.plain(clash) == "Two jobs wrote to the same table at the same time"
    assert plainwhy.plain("events.readings: compact: out of memory") == "events.readings: compact: out of memory"


def test_a_message_is_cut_between_words_and_says_so():
    from app import plainwhy
    assert plainwhy.cut("one two three", 9) == "one two…" and plainwhy.cut("one two", 7) == "one two" and plainwhy.cut("x" * 20, 5) == "xxxxx…"
    old = "events.readings: compact: " + ("ab " * 100)[:200]                 # (as it was kept before: cut inside a word, without a word of it)
    assert plainwhy.whole(old) == old + "…" and plainwhy.whole("events.readings: compact: no room") == "events.readings: compact: no room"


def test_can_it_be_restored_is_yes_only_after_a_recent_test(web):
    from app import status as st
    now = time.time()
    test = {"at": now - 86400, "of": now - 90000, "status": "PASS", "passed": 5, "total": 5, "open": []}
    good = {"backup": now - 7200, "backup_kept": {"where": "s3:https://store.example.com/b", "disk": ""}, "restore_test": test}
    word = lambda **k: st.restorable({**good, **k}, now)["word"]                 # noqa: E731
    assert word() == "yes"
    assert word(restore_test=None) == "not tested" and word(restore_test={**test, "at": now - 100 * 86400}) == "not tested lately" == word(restore_test={**test, "of": now - 200 * 86400})
    assert word(restore_test={**test, "status": "FAIL"}) == "no" == word(backup=None) and word(restore_test={**test, "status": "PARTIAL"}) == "partly tested"
    assert word(backup_kept={"where": "/x", "disk": "same"}) == "not if the disk dies" and word(restore_test={**test, "status": "", "at": None}) == "not known"
    assert st.restorable(None)["word"] == "not known" and st.restorable({"backup": now})["word"] == "not known"        # (an older sysmon doesn't say)
    part = lambda h: h[h.index('id="status-restore"'):h.index("</section>", h.index('id="status-restore"'))]           # noqa: E731
    page = web.get("/admin/status").text
    assert 'hidden' in part(page).split(">")[0] and page.count("How to test a restore") == 2        # (the backup's problem says it: once is enough)
    shown = re.findall(r'name="key" value="([^"]+)"', page)
    web.post("/admin/status/needs/hide", data={"key": shown})
    html = part(web.get("/admin/status").text)                                    # (closed there: said here)
    assert 'hidden' not in html.split(">")[0] and ">no<" in html and "none recorded" in html and "everything since the start" in html and "nothing stored yet" in html
    web.host.update(good)
    html = part(web.get("/admin/status/live").text)
    assert 'hx-swap-oob="true"' in html and ">yes<" in html and "s3:https://store.example.com/b" in html and "5 of 5 checks" in html and "what changed in the last 2 h" in html
    del web.host["backup_kept"]
    assert "not known" in part(web.get("/admin/status").text)


# ── What fills the disk ─────────────────────────────────────────────────────────────────────────────────────────────
def test_what_fills_the_disk_is_measured_once_and_kept(web, monkeypatch):
    from app import capacity as cap, status as st
    G = 1 << 30
    host = {"fs": [{"paths": ["/", "/var/lib/docker", "/var/backups/poldrix"], "used": 150 * G, "total": 193 * G, "free": 43 * G}], "backup_size": 5 * G}
    df = {"images": {"count": 9, "size": 90 * G, "unused": 80 * G, "unused_own": 60 * G}, "build_cache": 0, "volumes_other": 1 * G,
          "volumes": [{"name": "poldrix_poldrix-db", "size": 10 * G}, {"name": "poldrix_kafka-data", "size": 2 * G}, {"name": "poldrix_seaweed-volume", "size": 20 * G}, {"name": "poldrix-nb-ann", "size": 3 * G}]}
    k = cap.disk_kinds(host, df)
    assert {x: v // G for x, v in k.items()} == {"images": 90, "cache": 0, "objects": 20, "databases": 12, "volumes": 4, "backups": 5, "other": 19, "images_unused": 60}
    assert "backups" not in cap.disk_kinds({**host, "fs": [{**host["fs"][0], "paths": ["/var/lib/docker"]}]}, df) and cap.disk_kinds({"fs": []}, df) == {}
    db.x("delete from cap_disk")
    assert "Not measured yet" in web.get("/admin/capacity").text
    asked = []

    async def collector(path, timeout=None):
        asked.append((path, timeout))
        return host if path == "/v1/host" else df
    with monkeypatch.context() as m:
        m.setattr(st, "collector", collector)
        day = lambda n: dt.date.fromtimestamp(time.time() - n * 86400).isoformat()        # noqa: E731
        asyncio.run(cap.disk(day(0)))
        assert ("/v1/docker-df", cap.DF_WAIT) in asked
    html = web.get("/admin/capacity?range=7d").text
    assert "Container images" in html and "90.0 GiB" in html and "At least 60.0 GiB belongs to images no container uses." in html and "shows after the second day" in html and "cap-most" not in html
    db.x("insert into cap_disk values (?, 'images', ?)", day(5), 50 * G); db.x("insert into cap_disk values (?, 'databases', ?)", day(5), 13 * G)
    html = web.get("/admin/capacity?range=7d").text
    assert "In 5 days" in html and re.search(r'class="cap-most"[^>]*>\+40.0 GiB', html) and "−1.0 GiB" in html
    f = cap.fills(1)
    assert f["over"] is None and f["rows"][-1]["kind"] == "other" and [r["kind"] for r in f["rows"]][:2] == ["images", "objects"]
    db.x("insert into cap_disk values ('2020-01-01', 'images', 1)"); cap.prune()
    assert not db.q("select 1 from cap_disk where day='2020-01-01'")
    db.x("delete from cap_disk")


def test_a_refusal_keeps_its_whole_reason(web):
    from app import audit
    db.x("delete from audit")
    why = "Trino said no: " + "x" * 500
    audit.record("ann", "u1", "studio", "Did it", ok=False, detail={"error": why, "note": "y" * 500})
    d = json.loads(db.q("select detail from audit")[0]["detail"])
    assert d["error"] == why and len(d["note"]) == 200
    html = web.get("/admin/audit").text
    assert re.search(r'<details class="audit-why"><summary title="[^"]*">' + re.escape(why) + "</summary>", html)


def test_help_links_are_set_on_the_tenant_page(web):
    from app import helplinks
    helplinks.init()
    html = web.get("/admin/tenant").text
    assert 'action="/admin/tenant/help"' in html and '<option value="admins" selected>' in html
    assert "Ask a question" in html                                          # (the menu: an admin sees the links)
    web.post("/admin/tenant/help", data={"who": "everyone", "support_url": "https://help.example.com"}, follow_redirects=False)
    assert helplinks.settings()["who"] == "everyone"
    html = web.get("/admin/tenant").text
    assert 'value="https://help.example.com"' in html and "Get help" in html and "Ask a question" not in html
    web.post("/admin/tenant/help", data={"who": "everyone", "support_url": "javascript:alert(1)"}, follow_redirects=False)
    assert helplinks.settings()["support_url"] == "https://help.example.com"
