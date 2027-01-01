"""Pages about runs, as people read them: why a pipeline's last run failed and where each run stopped, what still fails (home,
Monitor), repeated good runs on one line, and tables that are late together on one line of the alerts."""
import asyncio
import html as h
import json
import re
import time

import pytest

from app import db, monitor as mon, nbstore, overview as ov, pipelines as pl, runs as rq, services as svc, shownames
from app.auth import User

W = {"w1": "Sales", "w2": "Ops"}
DAY = 86400


@pytest.fixture
def web(fresh_db, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, people
    from app.auth import current_user
    who = {"write": True}

    async def workspaces(user, *a, **k):
        return [{"project-id": p, "project-name": n} for p, n in W.items()] + [{"project-id": "w3", "project-name": "Shared only"}]

    async def mine(user, *a, **k):
        return [{"project-id": p, "project-name": n} for p, n in W.items()]

    async def access(user, pid):
        return pid in W, who["write"]

    async def inside(user, pid):
        return pid in W

    async def known():
        return [{"sub": "s1", "username": "noor@example.com", "email": "noor@example.com", "name": "Noor Bakker"}]

    async def nothing(*a, **k):
        return []

    async def no(*a, **k):
        raise svc.Forbidden("no")
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "my_workspaces", mine)
    monkeypatch.setattr(svc, "in_workspace", inside)
    monkeypatch.setattr(svc, "require", no)
    monkeypatch.setattr(svc, "prewarm_soon", lambda u: None)
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(nbstore, "workspaces", mine)
    monkeypatch.setattr(nbstore, "list_files", nothing)
    monkeypatch.setattr(pl, "outputs", nothing)
    monkeypatch.setattr(people, "people", known)
    shownames.forget()
    mon._badge.clear()
    me = User(sid="", sub="s1", username="noor@example.com", name="Noor Bakker", token="")
    main.app.dependency_overrides[current_user] = lambda: me
    c = TestClient(main.app)
    c.who, c.me = who, me
    yield c
    main.app.dependency_overrides.clear()
    shownames.forget()


def pipeline(name, steps, pid="w1", **settings):
    return db.x("insert into pipelines (project_id, name, steps, settings, created_by, created_at) values (?,?,?,?,'x',1)", pid, name, json.dumps(steps), json.dumps(settings))


def add(rid, pipe, status, ago, took=60, pid="w1", trigger="schedule", by="schedule", record=None, steps=None, log=(), error=""):
    at = time.time() - ago
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended, error) values (?,?,?,?,?,?,?,?,?)", rid, pipe, pid, status,
         json.dumps({"poldrix/workspace": pid, "poldrix/pipeline": str(pipe), "poldrix/trigger": trigger, "poldrix/by": by}), at, at, None if status == "STARTED" else at + took, error)
    if record is not None:
        db.x("insert into run_nonces (nonce, pipeline_id, created_at, steps, params, run_id) values (?,?,?,?,'{}',?)", "n" + rid, pipe, at, json.dumps(pl.launch_steps(steps)), rid)
        db.x("insert into run_records values (?,?,?)", rid, json.dumps(record), at)
    if log:
        rq.add_log(rid, [{"level": lv, "message": m} for lv, m in log])


def text(page):
    return re.sub(r"\s+", " ", h.unescape(re.sub(r"<[^>]+>", " ", page.replace("<wbr>", ""))))


STEPS = [{"kind": "notebook", "name": "land", "notebook": "nb_land.ipynb"},
         {"kind": "notebook", "name": "bench", "notebook": "nb_bench.ipynb", "retries": 1},
         {"kind": "if", "name": "news", "condition": "true", "after": json.dumps([{"step": "land", "on": "success"}])},
         {"kind": "notebook", "name": "silver", "notebook": "nb_silver.ipynb", "after": json.dumps([{"step": "news", "on": "true"}])},
         {"kind": "notebook", "name": "report", "notebook": "nb_report.ipynb", "after": json.dumps([{"step": "bench", "on": "success"}])}]
OUT = {"land": {"state": "success", "out": {}}, "bench": {"state": "failed"}, "news": {"state": "success", "out": {}}}
WHY = "HTTPError: 503 <b>away</b> (cell 2, line 8: r.raise_for_status())"
LOG = [("INFO", "step 1/5 (notebook): state success"), ("WARNING", f"step 2/5 (notebook): try 1 of 2 failed ({WHY}); trying again in 30 s"), ("ERROR", f"step 2/5 (notebook): {WHY}"),
       ("INFO", "step 2/5 (notebook): state failed"), ("INFO", "step 3/5 (if): state success"), ("INFO", "step 4/5 (notebook): state skipped (runs after news on true; it was success, false)"),
       ("INFO", "step 5/5 (notebook): state skipped (runs after bench on success; it was failed)")]


# ── a pipeline's page ───────────────────────────────────────────────────────────────────────────────────────────────
def test_a_failing_pipeline_says_where_and_why_and_offers_the_rerun(web):
    p = pipeline("pl_load", STEPS)
    add("ok1", p, "SUCCESS", 3 * DAY, trigger="manual", by="noor@example.com", steps=STEPS, record={s["name"]: {"state": "success"} for s in STEPS})
    add("bad1", p, "FAILURE", DAY, took=600, steps=STEPS, record=OUT, log=LOG, error="failed: bench\nbench: x")
    page = web.get(f"/w/w1/pipelines/{p}").text
    t = text(page)
    assert "Step 2, nb_bench: HTTPError: 503 <b>away</b> Cell 2, line 8. The same on both tries." in t and "<b>away</b>" not in page
    assert "The other steps: 2 succeeded, 1 was skipped because of it, 1 was skipped, as its conditions weren't met." in t
    assert f'action="/w/w1/pipelines/{p}/runs/bad1/resume"' in page and "Rerun from the failed step" in t
    assert re.search(r'class="pl-node failed" data-step="2"', page) and page.count('class="pl-node failed"') == 1
    runs = text(page[page.index('id="pipeline-runs"'):])
    assert "failed" in runs and "10 min" in runs and "2 · nb_bench" in runs and "Noor Bakker" in runs and "noor@example.com" not in runs


def test_a_viewer_learns_which_step_but_not_what_the_log_says(web):
    p = pipeline("pl_load", STEPS)
    add("bad1", p, "FAILURE", DAY, steps=STEPS, record=OUT, log=LOG, error=f"failed: bench\nbench: {WHY}")
    web.who["write"] = False
    page = web.get(f"/w/w1/pipelines/{p}").text
    assert "Step 2, nb_bench failed." in text(page) and "HTTPError" not in page and "/resume" not in page


def test_the_failed_step_is_found_by_name_after_an_edit_and_a_handled_failure_isnt_it(web):
    steps = [{"kind": "notebook", "name": "a", "notebook": "nb_a.ipynb"}, {"kind": "notebook", "name": "b", "notebook": "nb_b.ipynb", "after": json.dumps([{"step": "a", "on": "completion"}])}]
    p = pipeline("pl_x", [{"kind": "wait", "name": "new", "value": "1"}, *steps])
    add("r", p, "FAILURE", 60, steps=steps, record={"a": {"state": "failed"}, "b": {"state": "failed"}})
    assert pl.stopped_at(["r"]) == {"r": {"n": 2, "name": "b", "title": "nb_b", "more": 0}}
    assert re.search(r'class="pl-node failed" data-step="3"', web.get(f"/w/w1/pipelines/{p}").text)


def test_a_pipeline_that_goes_well_says_nothing_of_failures(web):
    p = pipeline("pl_ok", STEPS)
    add("r", p, "SUCCESS", 60)
    page = web.get(f"/w/w1/pipelines/{p}").text
    assert "last-why" not in page and "Stopped at" not in page and "pl-node failed" not in page and "Took" in page


def test_five_runs_first_and_a_steps_settings_wait_for_a_click(web):
    p = pipeline("pl_ok", STEPS, schedules=[{"cron": "0 6 * * *"}, {"cron": "0 12 * * *", "on": False}])
    for i in range(7):
        add(f"r{i}", p, "SUCCESS", 60 + i * 60)
    page = web.get(f"/w/w1/pipelines/{p}").text
    assert page.count("<tr hidden ") == 2 and "Show all 7 runs" in page and 'aria-label="Selected step" hidden' in page
    assert page.index('class="page-head"') < page.index('id="schedules"') < page.index("pl-graph") < page.index('id="pipeline-runs"') < page.index('id="pipe-uses"')
    assert "2 schedules" in text(page) and "no next run: switched off" in page and page.count('/switch"') == 2


def test_a_failure_says_how_many_tables_may_be_late(web, monkeypatch):
    p = pipeline("pl_load", [{"kind": "copy", "name": f"c{i}", "connection": "erp", "lakehouse": "sales", "target": f"bronze.t{i}", "sql": "select 1", "mode": "append"} for i in range(4)])
    add("bad1", p, "FAILURE", DAY, error="x")
    page = web.get(f"/w/w1/pipelines/{p}").text
    assert f'/pipelines/{p}/uses?late=1"' in page and 'id="last-late" hidden' in page
    got = web.get(f"/w/w1/pipelines/{p}/uses?late=1").text
    assert "4 tables may be out of date" in text(got) and 'hx-swap-oob="true"' in got and "last-late" not in web.get(f"/w/w1/pipelines/{p}/uses").text


def test_a_runs_steps_are_a_list_by_table_with_what_each_brought(web):
    steps = [{"kind": "copy", "name": "a", "connection": "erp", "lakehouse": "sales", "target": "bronze.orders", "sql": "select 1", "mode": "upsert", "keys": "id"},
             {"kind": "foreach", "name": "each", "items": "[1, 2]", "steps": json.dumps([{"kind": "copy", "name": "c", "connection": "erp", "lakehouse": "sales", "target": "bronze.x", "sql": "select 1"}])},
             {"kind": "pipeline", "name": "child", "target": "99"}]
    p = pipeline("pl_erp", steps)
    add("run1", p, "STARTED", 60, steps=steps, log=[("INFO", "step 1/3 (copy): 1200 rows -> sales.bronze.orders (upsert on id: 3 changed or new, 1197 already up to date)"), ("INFO", "step 1/3 (copy): state success"),
                                                    ("INFO", "step 2/3 (foreach) item 1/2: 5 rows -> sales.bronze.x (append)"), ("INFO", "step 2/3 (foreach) item 2/2: 7 rows -> sales.bronze.y (overwrite)")])
    page = web.get(f"/w/w1/pipelines/{p}/runs/run1").text
    rows = text(page[page.index('class="pl-rows"'):page.index("</ol>")])
    assert "1 bronze.orders 1,200 read, 3 new or changed succeeded" in rows and "2 tables: 12 read, 5 new or changed, 1 copied whole running" in rows and "3 Run a deleted pipeline Run pipeline waiting" in rows
    assert 'hx-trigger="every 4s"' in page and "/runs/run1/cancel" in page and 'data-view="diagram"' in page and "bronze.y" in page
    web.who["write"] = False
    assert "1,200" not in web.get(f"/w/w1/pipelines/{p}/runs/run1").text


# ── what still fails ────────────────────────────────────────────────────────────────────────────────────────────────
def job(title, status, ago, pid="w1"):
    at = time.time() - ago
    db.x("insert into jobs (project_id, kind, title, url, status, message, who, started, finished) values (?,'maintenance',?,'/x',?,'no room','schedule',?,?)", pid, title, status, at, at + 5)


def test_only_what_still_fails_is_counted_and_the_link_shows_exactly_those(web):
    p, q, gone = pipeline("pl_flaky", STEPS), pipeline("pl_broken", STEPS, "w2"), 98765
    for i in range(6):
        add(f"f{i}", p, "SUCCESS" if i % 2 == 0 else "FAILURE", 100 + i * 100)          # (its last run went well)
    add("b0", q, "STARTED", 10, pid="w2")                                                 # (runs now: says nothing yet)
    add("b1", q, "FAILURE", 3600, pid="w2"), add("b2", q, "FAILURE", 7200, pid="w2"), add("b3", q, "SUCCESS", 9000, pid="w2"), add("b4", q, "FAILURE", 9900, pid="w2")
    add("g", gone, "FAILURE", 50)                                                         # (deleted: nobody can mend it)
    add("s", pipeline("Theirs", STEPS, "w3"), "FAILURE", 50, pid="w3")
    for n in range(3):
        job("Nightly maintenance (sales)", "failed", 100 + n * DAY)
    got = mon.still_failing(W)
    assert [(r["name"], r["times"]) for r in got["failing"]] == [("Nightly maintenance (sales)", 3), ("pl_broken", 2)] and got["recovered"] == {"w1": 3, "w2": 1}
    card = ov._still_failing(got, mon.STILL)
    assert (card["n"], card["what"], card["about"]) == (2, "jobs still failing", "4 other failures in 7 days, all fine since")
    assert card["lines"] == ["Nightly maintenance (sales), 3 nights in a row", "pl_broken, 2 times in a row, for 2 h"]
    page = web.get(card["url"]).text
    rows = text(page[page.index("<tbody>"):page.index("</tbody>")])
    assert "pl_broken" in rows and "Nightly maintenance (sales)" in rows and "pl_flaky" not in rows and "Theirs" not in rows and "Still failing 2" in text(page)
    assert mon.runs(web.me, W, status="still")["total"] == 2 and mon.runs(web.me, W, status="still", ws="w2")["total"] == 1
    assert mon.per_workspace(W)["w1"]["still"] == 1


def test_one_broken_pipeline_links_to_its_page_and_none_makes_no_card():
    r = {"kind": "pipeline", "pid": "w1", "pipeline_id": 7, "name": "pl_x", "times": 1, "since": time.time() - 3 * DAY}
    card = ov._still_failing({"failing": [r], "recovered": {}}, "still")
    assert (card["what"], card["url"], card["lines"], card["about"]) == ("pipeline still failing", "/w/w1/pipelines/7", ["pl_x, since 3 days ago"], "")


# ── a pipeline's good runs of a day share a line ────────────────────────────────────────────────────────────────────
def noon(days):
    """How long ago it was noon `days` days back, in the platform's time zone (so a test's runs stay on one day)."""
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    from app import schedules
    now = datetime.now(ZoneInfo(schedules.TZ))
    return (now - (now - timedelta(days=days)).replace(hour=12, minute=0, second=0, microsecond=0)).total_seconds()


def test_a_days_good_runs_share_a_line_and_everything_else_keeps_its_own(web):
    p, q = pipeline("pl_often", STEPS), pipeline("pl_night", STEPS)
    for i, st in enumerate(["STARTED", *["SUCCESS"] * 4, "FAILURE", "FAILURE", "FAILURE", "SUCCESS", *["SUCCESS"] * 3]):
        add(f"o{i:02}", p if i != 8 else q, st, noon(1) + i * 300, took=10 + i, by="noor@example.com" if i == 2 else "schedule", trigger="manual" if i == 2 else "schedule")
    add("old1", p, "SUCCESS", noon(2)), add("old2", p, "SUCCESS", noon(2) + 60)                    # (the day before: its own line)
    got = mon.runs(web.me, W, fold=True)
    assert [(r["run_id"], r["fold"] and r["fold"]["n"]) for r in got["rows"]] == [("o00", None), ("o01", 7), ("o05", None), ("o06", None), ("o07", None), ("o08", None), ("old1", 2)]
    fold = got["rows"][1]["fold"]
    assert {b["by"] for b in fold["bys"]} == {"noor@example.com", "schedule"} and round(fold["took"]) == 14 and round(fold["last"] - fold["first"]) == 3000
    assert got["total"] == 14 and got["counts"] == {"failed": 3, "running": 1, "success": 10, "canceled": 0} and (got["from"], got["to"]) == (1, 14)
    page = web.get("/monitor").text
    t = text(page)
    assert "7 succeeded" in t and "about 14 s" in t and "Show all" in t and "Succeeded 10" in t and "Noor Bakker" in t and "noor@example.com" not in page.split('id="monitor-body"')[1]
    opened = web.get(h.unescape(re.search(r'hx-get="(/monitor/fold[^"]+)"', page)[1])).text
    assert re.findall(r"/runs/(o\d+)\"", opened) == ["o01", "o02", "o03", "o04", "o09", "o10", "o11"] and "fold-toggle" not in opened
    only = mon.runs(web.me, W, status="success", by="mine", fold=True)
    assert [(r["run_id"], r["fold"]) for r in only["rows"]] == [("o02", None)] and only["total"] == 1      # (filters first, then lines)


def test_folded_pages_count_lines_and_name_runs(web):
    for i in range(60):                                                                   # 20 pipelines, three runs a day each
        add(f"r{i:02}", (i % 20) + 1000, "SUCCESS", noon(1) + i * 60)
    for i in range(20):
        db.x("insert into pipelines (id, project_id, name, steps, settings, created_by, created_at) values (?,'w1',?,?,'{}','x',1)", 1000 + i, f"pl_{i}", json.dumps(STEPS))
    seen, page, spans = [], 0, []
    while True:
        got = mon.runs(web.me, W, page=page, size=6, fold=True)
        seen += [r["fold"]["n"] if r["fold"] else 1 for r in got["rows"]]
        spans.append((got["from"], got["to"]))
        page += 1
        if page == got["pages"]:
            break
    assert seen == [3] * 20 and spans == [(1, 18), (19, 36), (37, 54), (55, 60)] and mon.runs(web.me, W, page=99, size=6, fold=True)["page"] == 3
    f = got["rows"][0]["fold"]
    inside = mon.runs(web.me, W, q="pl_1", page=1, size=2, one={"kind": "pipeline", "pid": "w1", "item": f["item"], "name": "", "first": f["first"], "last": f["last"]})
    assert (inside["total"], len(inside["rows"]), inside["pages"]) == (3, 1, 2)


def test_what_still_fails_stands_on_top_with_why(web):
    p = pipeline("pl_load", STEPS)
    add("ok", p, "SUCCESS", 3 * DAY), add("bad", p, "FAILURE", 7200, took=62, error="failed: bench\nbench: <b>away</b>")
    job("Nightly maintenance (sales)", "failed", 3600)
    page = web.get("/monitor").text
    top = page[page.index('id="monitor-top"'):page.index('id="monitor-body"')]
    t = text(top)
    assert "Still failing" in t and "after 1 min 2 s" in t and "failed: bench" in t and "no room" in t and "<b>away" not in top
    assert "/monitor/rerun" in top and "Rerun pl_load" in top and "Failed 2" in t
    web.who["write"] = False
    top = web.get("/monitor").text.split('id="monitor-top"')[1].split('id="monitor-body"')[0]
    assert "/monitor/rerun" not in top and "Open pl_load" in top
    assert "Still failing" not in text(web.get("/monitor?ws=w2").text.split('id="monitor-top"')[1])
    assert 'class="items panel monitor-still"' not in web.get("/monitor?status=still").text


def test_a_failed_maintenance_can_be_run_again_from_the_top(web, monkeypatch):
    from app import config, maintenance
    db.x("insert into lakehouses (catalog, warehouse_id, project_id, warehouse_name) values ('sales', 'w', 'w1', 'sales')")
    job("Nightly maintenance (sales)", "failed", 3600)
    started = []
    monkeypatch.setattr(maintenance, "start", lambda *a: started.append(a))
    assert "Run maintenance again" in web.get("/monitor").text
    web.post("/monitor/maintain", data={"pid": "w1", "catalog": "sales"}, headers={"origin": config.PUBLIC_URL})
    web.post("/monitor/maintain", data={"pid": "w1", "catalog": "elsewhere"}, headers={"origin": config.PUBLIC_URL})
    assert [a[:2] for a in started] == [("w1", "sales")]
    web.who["write"] = False
    assert "Run maintenance again" not in web.get("/monitor").text


def test_the_runs_of_a_fold_only_for_who_may_see_the_workspace(web):
    p = pipeline("Theirs", STEPS, "w3")
    add("t", p, "SUCCESS", 50, pid="w3")
    r = web.get(f"/monitor/fold?key=t&kind=pipeline&pid=w3&item={p}&first=0&last=9999999999")
    assert "Workspace not found" in r.text and "Theirs" not in r.text


# ── alerts ──────────────────────────────────────────────────────────────────────────────────────────────────────────
def late(table, days, hours=1, owner="", other=False, catalog="sales", schema="bronze_shop"):
    now = time.time()
    t = db.x("insert into quality_tables (project_id, catalog, schema_name, table_name, schedule, checked) values ('w1',?,?,?,'0 * * * *',?)", catalog, schema, table, now)
    c = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,'fresh','[]',?,'fail')", t, json.dumps({"hours": hours}))
    db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text, broken) values (?,?,'r',?,0,?,'old',0)", t, c, now, now - days * DAY)
    if other:
        c = db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?,'not_null','[\"id\"]','{}','fail')", t)
        db.x("insert into quality_results (table_id, check_id, run, at, ok, text, broken) values (?,?,'r',?,0,'2 rows',0)", t, c, now)
    return db.x("insert into quality_incidents (project_id, table_id, catalog, schema_name, table_name, state, opened_at, updated_at, owner_name) values "
                "('w1',?,?,?,?,'open',?,?,?)", t, catalog, schema, table, now - days * DAY, now, owner)


@pytest.fixture
def shop(web, monkeypatch):
    db.x("insert into lakehouses (catalog, warehouse_id, project_id, warehouse_name) values ('sales', 'w', 'w1', 'sales')")
    copy = lambda t: {"kind": "copy", "name": t, "lakehouse": "sales", "target": f"bronze_shop.{t}"}      # noqa: E731
    p = pipeline("pl_shop", [copy("orders"), copy("lines"), copy("both")], schedules=[{"cron": "*/5 * * * *"}])
    add("r1", p, "SUCCESS", 60)
    db.x("update runs set moved=? where id='r1'", json.dumps([{"step": i, "lakehouse": "sales", "into": f"bronze_shop.{t}", "rows": 0, "changed": 0, "connection": ""} for i, t in enumerate(("orders", "lines", "both"), 1)]))
    return web


def test_tables_late_together_share_a_line_only_when_one_pipeline_fills_them(shop):
    late("orders", 21), late("lines", 5, owner="Kim")
    late("both", 9, other=True)                                                          # (more is wrong with it)
    late("manual", 7)                                                                     # (no pipeline known)
    pipeline("pl_else", [{"kind": "copy", "name": "c", "lakehouse": "sales", "target": "bronze_shop.other"}])
    late("other", 6)                                                                      # (another pipeline's)
    every = asyncio.run(ov.all_alerts(shop.me))
    got = {a["name"]: a for a in ov.grouped(every)}
    assert len(every) == 5 and set(got) == {"sales.bronze_shop", "sales.bronze_shop.both", "sales.bronze_shop.manual", "sales.bronze_shop.other"}
    g = got["sales.bronze_shop"]
    assert g["lines"] == ["Nothing new for 5 to 21 days; they should change every hour"] and g["pipe"]["name"] == "pl_shop" and g["pipe"]["nothing"] and g["incidents"] == 2
    assert {t["late"]["table"] for t in g["tables"]} == {"orders", "lines"} and g["with"] == "Kim; nobody yet for 1"
    page = shop.get("/alerts").text
    t = text(page)
    assert "Firing 4" in t and "2 tables late · data quality" in t and "All filled by pl_shop : every 5 minutes" in t and "but brought in nothing new" in t
    assert f'/w/w1/pipelines/{g["pipe"]["id"]}"' in page and all(f"/w/w1/quality/incidents/{x['incident']['id']}" in page for x in g["tables"])
    ov._needs.clear()
    assert asyncio.run(ov.needs(shop.me))[0]["n"] == 4                                    # (as many as the page has lines)


def test_since_and_who_has_it_are_one_column(shop):
    late("orders", 5, owner="Kim <i>")
    late("manual", 7)
    page = shop.get("/alerts").text
    t = text(page)
    assert "5 days , with Kim <i> incident #" in t and "<i>" not in page.split('id="alerts"')[1].split("</table>")[0]
    assert '<b class="nobody">nobody yet</b>' in page and "<th>With</th>" not in page and '<a href="/w/w1">Sales</a>' in page


# ── what a streaming alert did, a stream's latest events ────────────────────────────────────────────────────────────
def streamrule(event, results, key="K-7", **d):
    from app import streamrules as sr
    d = sr.clean({"webhook": "https://hooks.example.com/x", "kind": "event", "key": "unit", "conditions": [{"field": "max_c", "op": ">", "value": "8"}, {"field": "kind", "op": "=", "value": "cold"}], **d})
    rid = db.x("insert into stream_rules (project_id, stream, name, definition) values ('w1','cold','Breach',?)", json.dumps(d))
    db.x("insert into stream_rule_events (rule_id, key, ident, at, event, what, status, results) values (?,?,?,?,?,?,?,?)", rid, key, "i1", time.time() - 60, json.dumps(event), "met", "done", json.dumps(results))
    return rid


def test_a_streaming_alerts_events_read_as_text_with_the_run_they_started(web):
    p, other = pipeline("pl_route", STEPS), pipeline("pl_far", STEPS, pid="w2")
    add("abcdef12-1", p, "FAILURE", 50)
    add("99999999-1", other, "SUCCESS", 50, pid="w2")
    event = {"unit": "K-7", "max_c": 9.4, "kind": "cold", "note": "<img src=x>", "deep": {"a": [1]}}
    rid = streamrule(event, [{"action": "pipeline", "ok": True, "text": "pl_route: run abcdef12"}, {"action": "pipeline", "ok": True, "text": "pl_far in Ops: run 99999999"},
                             {"action": "email", "ok": False, "text": "<b>refused</b>"}])
    page = web.get(f"/w/w1/rules/{rid}/events").text
    t = text(page)
    assert "unit K-7 · max_c 9.4" in t and "kind cold" not in t and "<img" not in page and "<b>refused" not in page
    assert f'href="/w/w1/pipelines/{p}/runs/abcdef12-1"' in page and "pl_route failed" in t
    assert "1 time in the last day, 1 failed" in t and 'class=st-failed' in page and " met" not in t
    assert "/w/w2/" not in page and "pl_far in Ops: run 99999999" in t               # (another workspace's run: as it was said, no link)
    assert "The whole event" in t and '"deep": {' in t
    web.who["write"] = False                                                         # viewers see which one, not what the event held
    t = text(web.get(f"/w/w1/rules/{rid}/events").text)
    assert "K-7" in t and "9.4" not in t and "whole event" not in t


def test_how_often_an_alert_fired_counts_all_that_is_kept(web):
    rid = streamrule({"unit": "K-7", "max_c": 9.4}, [{"action": "email", "ok": True, "text": "sent"}])
    for i in range(34):
        db.x("insert into stream_rule_events (rule_id, key, ident, at, event, what, status, results) values (?,?,?,?,?,?,?,?)", rid, "K", f"o{i}", time.time() - 86400 * 3.5, "null",
             "nothing for 10 s", "done", json.dumps([{"action": "email", "ok": i != 33, "text": "x"}]))
    t = text(web.get(f"/w/w1/rules/{rid}/events").text)
    assert "35 times in 4 days, 1 of the last 30 failed" in t and "K · nothing for 10 s" in t      # (the list has 30: failures are only known of those)
    db.x("delete from stream_rule_events")
    t = text(web.get(f"/w/w1/rules/{rid}/events").text)
    assert "times" not in t and "It hasn't fired yet." in t


def test_an_environments_line_holds_what_it_adds():
    from app.web.settings import _entries
    assert _entries("# ours\nscikit-learn==1.7.2  # pinned\n\n--extra-index-url https://x\npandas>=2.2\n") == ["scikit-learn==1.7.2", "pandas>=2.2"]
    assert _entries("") == []


def test_a_functions_calls_are_by_time_and_the_failed_ones_counted(web):
    from app import udf
    fid = udf.save("w1", None, "prices", udf.EXAMPLE, User(sid="", sub="s1", username="ann@example.com", name="Ann", token=""))
    for i in range(33):
        db.x("insert into udf_runs (project_id, udf_id, function, who, sub, via, ok, ms, error, at) values ('w1',?,?,'ann','s','app',?,200,?,?)", fid, f"f{i}", int(i not in (0, 10, 20)), "" if i not in (0, 10, 20) else "<b>boom", 1000.0 + i)
    page = web.get(f"/w/w1/functions/{fid}").text
    order = re.findall(r"<code>(f\d+)</code>", page)
    assert order[:4] == ["f32", "f31", "f30", "f29"] and len(order) == 30 and "f0" not in order      # (the last 30, newest first)
    assert "Show the last 30 calls" in page and "<b>boom" not in page and len(re.findall("<tr hidden", page)) == 25
    assert "2 of the last 30 failed" in page and page.count(" data-failed") == 2


def test_a_streams_latest_events_are_a_table_whatever_they_hold():
    from app import realtime as rt
    code = "3f0c2a1e-9b7d-4c55-8a51-0d7f1a2b3c4d"
    msgs = [(json.dumps({"id": code, "at": "2026-12-26T08:00:00Z", "unit": f"K-{i}", "c": i, "place": {"lat": 1}, "rare": 1 if not i else None, "ok": False}), 100.0 + i) for i in range(4)]
    t = rt.event_table(msgs + [("not json <b>", 200.0), ("[1, 2]", None), ("", 201.0)], ["place.lat", "nowhere"])
    assert t["cols"] == ["place.lat", "unit", "c", "ok"]                              # what alerts test first, codes and moments last, what's rare not at all
    assert [r["text"] for r in t["rows"][:3]] == ["", "[1, 2]", "not json <b>"] and t["rows"][3]["cells"] == ["1", "K-3", "3", "false"]
    assert json.loads(t["rows"][3]["full"])["id"] == code and rt.event_table([]) == {"cols": [], "rows": []}
    # a field with sentences gets the last column, however many come before it, cut to a line's length; the whole event keeps all of it
    long = "Breach 7 is over. 8 chiller lines worth $29,199 at cost stay quarantined until " + "somebody checks them " * 4
    t = rt.event_table([(json.dumps({"a": "x", "b": "y", "subject": "Cold room 1 is back below 5 degrees again", "message": long, "c": "z", "d": "w", "e": "v"}), 1.0)])
    assert t["cols"] == ["a", "b", "subject", "message"] and t["rows"][0]["cells"][-1].endswith("…") and len(t["rows"][0]["cells"][-1]) <= 110
    assert json.loads(t["rows"][0]["full"])["message"] == long


def test_the_peek_shows_them_escaped(web, monkeypatch):
    from app import realtime as rt

    async def peek(pid, topic, n=10):
        return [('{"unit": "<script>x</script>", "<i>f</i>": 2}', 5.0)]
    monkeypatch.setattr(rt, "peek_at", peek)
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "ws.x."})
    page = web.get("/w/w1/realtime/peek?topic=ws.x.cold").text
    assert "<script>x" not in page and "<i>f" not in page and "<script>x</script>" in h.unescape(page)


def test_a_reason_is_in_plain_words_with_the_whole_message_at_hand(web):
    raw = "events.readings: compact: Failed to commit: CatalogCommitConflicts, context: { expected: 7 } <b>x</b>"
    job("Nightly maintenance (sales)", "failed", 3600)
    db.x("update jobs set message=?", raw)
    [r] = mon.failing_now(W)
    assert r["why"] == "events.readings: two jobs wrote to this table at the same time" and r["full"] == raw
    page = web.get("/monitor").text
    top = page[page.index('id="monitor-top"'):page.index('id="monitor-body"')]
    assert "two jobs wrote to this table at the same time" in top and re.search(r'<button[^>]*aria-expanded="false"[^>]*>Full message', top)
    assert "expected: 7" in top and "<b>x" not in top
    db.x("update jobs set message='no room'")
    assert mon.failing_now(W)[0]["full"] == "" and 'class="as-link still-full"' not in web.get("/monitor").text


def test_a_viewer_reads_the_summary_of_a_failed_run_not_its_whole_error(monkeypatch):
    row = {"kind": "pipeline", "pid": "w1", "run_id": "r1", "name": "pl", "message": ""}
    monkeypatch.setattr(mon, "still_failing", lambda w, d: {"failing": [dict(row)]})
    monkeypatch.setattr(mon, "_named", lambda sql, **k: [{"id": "r1", "error": "failed: write\nValueError: bad value 'Ann, 54000'"}])
    monkeypatch.setattr(mon.pl, "error_summary", lambda rid: "failed: write")
    [r] = mon.failing_now(W, writable=set())
    assert r["why"] == "failed: write" and r["full"] == ""
    assert "54000" in mon.failing_now(W, writable={"w1"})[0]["full"]
