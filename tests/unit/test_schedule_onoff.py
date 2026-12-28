"""A schedule's On/Off switch: an entry keeps "on": false through saves and copies, the scheduler skips it and, switched
on again, runs it from then on (no catching up); the pages say so; the switch is audited."""
import asyncio
import datetime as dt
import json
from zoneinfo import ZoneInfo

import pytest

from app import audit, db, pipelines as pl, runs, schedules, status
from app.auth import User
from app.services import ApiError

USER = User(sid="s", sub="u1", username="alice", name="Alice", token="tok")
AMS = ZoneInfo("Europe/Amsterdam")
STEPS = [{"kind": "sql", "lakehouse": "lh", "sql": "select 1"}]


def at(*a) -> float:
    return dt.datetime(*a, tzinfo=AMS).timestamp()


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    from app import approvals, recycle
    recycle.init()
    runs.init()
    approvals.init()
    audit.init()
    for t in ("runs", "run_logs", "schedule_ticks", "pipelines"):
        db.x(f"delete from {t}")
    db.x("delete from audit where via='upgrade'")
    monkeypatch.setattr(runs, "PAUSED", False)
    monkeypatch.setattr(pl, "validate", lambda *a, **k: None)
    monkeypatch.setattr(pl, "check_calls", lambda *a, **k: None)
    yield
    for t in ("runs", "run_logs", "schedule_ticks", "pipelines"):
        db.x(f"delete from {t}")


def make(schedules_list, pid="w1", name="nightly") -> int:
    return pl.create(pid, name, STEPS, schedules_list[0]["cron"] if schedules_list else "", USER, {"schedules": schedules_list})


# ── the entry ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def test_an_entry_says_off_only_when_off():
    assert "on" not in schedules.entry({"cron": "0 6 * * *"})
    assert "on" not in schedules.entry({"cron": "0 6 * * *", "on": True})
    for off in (False, "false", "off", "0"):
        assert schedules.entry({"cron": "0 6 * * *", "on": off})["on"] is False
    e = schedules.entry({"cron": "0 6 * * *", "on": False})
    assert schedules.next_of(e, 3) == [] and not schedules.is_on(e)
    assert schedules.describe_entry(e) == "Every day at 06:00 Europe/Amsterdam (schedule off)"
    assert schedules.is_on({"cron": "0 6 * * *"}) and schedules.is_on({"cron": "0 6 * * *", "on": None})


def test_off_is_kept_through_saves():
    p = make([{"cron": "0 6 * * *", "on": False}, {"cron": "0 18 * * *"}])
    assert pl.schedules_of(pl.get("w1", p))[0] == {"cron": "0 6 * * *", "tz": "", "start": "", "end": "", "on": False}
    old = pl.get("w1", p)
    pl.update("w1", p, "nightly", STEPS, "0 7 * * *", {"parameters": [], "notify": {}})    # (an editor of one schedule)
    lst = pl.schedules_of(pl.get("w1", p))
    assert lst[0]["cron"] == "0 7 * * *" and lst[0]["on"] is False and "on" not in lst[1]
    pl.update("w1", p, "nightly", STEPS, "0 7 * * *", None)                               # (settings left alone)
    assert pl.schedules_of(pl.get("w1", p))[0]["on"] is False
    assert old["settings"]["schedules"][0]["on"] is False


def test_off_travels_with_git_and_bundles(monkeypatch):
    from app import definitions
    p = make([{"cron": "0 6 * * *", "on": False}])
    d = json.loads(definitions.dump({"schedules": pl.schedules_of(pl.get("w1", p))}))
    assert d["schedules"][0]["on"] is False
    q = pl.create("w2", "copy", STEPS, "0 6 * * *", USER, {"schedules": d["schedules"]})      # (what an import does)
    assert pl.schedules_of(pl.get("w2", q))[0]["on"] is False


# ── the scheduler ─────────────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def launched(monkeypatch):
    out = []

    async def launch(p, user, trigger="manual", by="", tags=None, **kw):
        out.append(tags["poldrix/schedule"])
        return f"run-{len(out)}-0000"
    monkeypatch.setattr(pl, "launch", launch)
    return out


def tick(t):
    return asyncio.run(runs.tick(t))


def test_an_off_schedule_runs_nothing_and_starts_from_then_on_when_switched_on(launched):
    p = make([{"cron": "*/5 * * * *"}, {"cron": "0 6 * * *"}])
    tick(at(2026, 6, 1, 5, 58))
    pl.switch_schedule("w1", p, 1, False)
    tick(at(2026, 6, 1, 6, 1))
    assert launched == ["2"]                                    # (the other schedule fires)
    assert [r["schedule"] for r in db.q("select schedule from schedule_ticks where pipeline_id=?", p)] == \
        [runs.schedule_key({"cron": "0 6 * * *"})]               # (the off one has no record: nothing to catch up)
    tick(at(2026, 6, 1, 9, 2))
    assert launched == ["2"] and not any("missed" in n["outcome"] for n in runs.schedule_notes(p))
    pl.switch_schedule("w1", p, 1, True)
    tick(at(2026, 6, 1, 9, 3))                                  # (seen again: from now on)
    assert launched == ["2"]
    tick(at(2026, 6, 1, 9, 5, 5))
    assert launched == ["2", "1"]


def test_switch_schedule_checks_the_number():
    p = make([{"cron": "0 6 * * *"}])
    with pytest.raises(ApiError):
        pl.switch_schedule("w1", p, 2, False)
    with pytest.raises(ApiError):
        pl.switch_schedule("w1", p, 0, False)
    with pytest.raises(ApiError):
        pl.switch_schedule("other", p, 1, False)
    assert pl.switch_schedule("w1", p, 1, False) == {"cron": "0 6 * * *", "tz": "", "start": "", "end": "", "on": False}


def test_a_save_that_switches_is_noted_in_the_audit_entry():
    p = make([{"cron": "0 6 * * *"}, {"cron": "0 18 * * *"}])
    audit.renaming()
    pl.update("w1", p, "nightly", STEPS, "0 6 * * *", {"schedules": [{"cron": "0 6 * * *"}, {"cron": "0 18 * * *", "on": False}]})
    f = audit.with_renames({"name": "nightly"})
    assert f["schedules"] == "schedule 2 (Every day at 18:00 Europe/Amsterdam) switched off"
    audit.renaming()
    pl.update("w1", p, "nightly", STEPS, "0 6 * * *", {"schedules": [{"cron": "0 6 * * *"}, {"cron": "0 18 * * *"}]})
    assert audit.with_renames({})["schedules"] == "schedule 2 (Every day at 18:00 Europe/Amsterdam) switched on"


def test_admin_runs_lists_off_schedules_as_off():
    make([{"cron": "0 6 * * *", "on": False}], name="off one")
    make([{"cron": "0 6 * * *"}], name="on one")
    q = status.run_queue({})
    rows = {s["pipeline"]: s for s in q["schedules"]}
    assert rows["off one"]["on"] is False and rows["off one"]["next"] is None and rows["off one"]["when"] == "Every day at 06:00 Europe/Amsterdam"
    assert rows["on one"]["on"] and rows["on one"]["next"]
    assert [s["pipeline"] for s in q["schedules"]] == ["on one", "off one"]


def test_admin_runs_shows_the_latest_run_however_it_started():
    p = make([{"cron": "0 6 * * *"}], name="nightly one")
    key = runs.schedule_key({"cron": "0 6 * * *"})

    def run(rid, status_, at, trigger):
        db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, started, ended) values (?,?,?,?,?,?,?,?)",
             rid, p, "w1", status_, json.dumps({"poldrix/trigger": trigger}), at, at, at + 5)

    def note(at, outcome):
        db.x("insert or replace into schedule_ticks (pipeline_id, schedule, tick, at, outcome) values (?,?,?,?,?)", p, key, at, at, outcome)

    def row():
        return next(s for s in status.run_queue({})["schedules"] if s["pipeline"] == "nightly one")
    assert row()["last"] is None and not row()["failed"]
    run("aaaaaaaa-1", "FAILURE", 1000.0, "schedule")
    note(999.0, "started run aaaaaaaa")
    assert row()["failed"] and row()["last"]["id"] == "aaaaaaaa-1"
    run("bbbbbbbb-1", "SUCCESS", 2000.0, "manual")                       # (rerun by hand: that's the last run)
    assert not row()["failed"] and row()["last"]["id"] == "bbbbbbbb-1" and row()["last"]["trigger"] == "manual"
    run("cccccccc-1", "STARTED", 2500.0, "manual")                       # (still running: in the list above it)
    assert row()["last"]["id"] == "bbbbbbbb-1"
    note(3000.0, "not started: the queue is full")                       # (a later due time that started nothing)
    assert row()["failed"] and row()["last"] is None
    run("dddddddd-1", "SUCCESS", 4000.0, "pipeline")
    assert not row()["failed"] and row()["last"]["id"] == "dddddddd-1"


# ── the pages ─────────────────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def client(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, services as svc
    from app.auth import current_user
    from app.web import pipelines as web_pipelines
    who = {"write": True}

    async def writer(user, pid):
        if not who["write"]:
            raise svc.Forbidden("You can't change this workspace.")
        return {"project-id": pid, "project-name": "W"}

    async def reader(user, pid):
        return {"project-id": pid, "project-name": "W"}

    async def nothing(*a, **k):
        return None

    def signed_in():
        audit.seen(USER)                                        # (as the sign-in check does: the audit log's who)
        return USER
    main.app.dependency_overrides[current_user] = signed_in
    monkeypatch.setattr(web_pipelines, "_writer", writer)
    monkeypatch.setattr(web_pipelines, "_workspace", reader)
    monkeypatch.setattr(web_pipelines, "_grant_box", nothing)

    async def access(user, pid):
        return True, who["write"]

    async def as_is(pid, p):
        return p
    monkeypatch.setattr(web_pipelines.nbstore, "access", access)
    monkeypatch.setattr(pl, "mark_missing", as_is)
    monkeypatch.setattr(main.svc, "workspaces", nothing)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    try:
        with TestClient(main.app) as c:
            yield c, who
    finally:
        main.app.dependency_overrides.clear()


def test_the_switch_route(client):
    c, who = client
    p = make([{"cron": "0 6 * * *"}])
    r = c.post(f"/w/w1/pipelines/{p}/schedules/1/switch", data={"state": "off", "schedule": "Every day at 06:00",
                                                               "back": "/w/w1/queries/3"}, follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"].startswith("/w/w1/queries/3"), r.headers
    assert pl.schedules_of(pl.get("w1", p))[0]["on"] is False
    e = db.q("select * from audit where action=? order by id desc limit 1", "Switched a pipeline's schedule on or off")[0]
    assert json.loads(e["detail"]) == {"state": "off", "schedule": "Every day at 06:00",
                                       "schedules": "schedule 1 (Every day at 06:00 Europe/Amsterdam) switched off"} and e["project_id"] == "w1"
    r = c.post(f"/w/w1/pipelines/{p}/schedules/1/switch", data={"state": "on", "back": "https://evil.example/"}, follow_redirects=False)
    assert r.headers["location"].startswith(f"/w/w1/pipelines/{p}") and "on" not in pl.schedules_of(pl.get("w1", p))[0]
    r = c.post(f"/w/w1/pipelines/{p}/schedules/4/switch", data={"state": "off"}, follow_redirects=False)
    assert r.status_code == 303 and "on" not in pl.schedules_of(pl.get("w1", p))[0]
    pl.switch_schedule("w1", p, 1, False)
    html = c.get(f"/w/w1/pipelines/{p}").text
    assert "Schedule off: its schedule is switched off" in html and "no next run: switched off" in html and ">Switch on</button>" in html
    assert "Every day at 06:00 Europe/Amsterdam (schedule off)" in html                       # (the head's line of what starts it)
    pl.switch_schedule("w1", p, 1, True)
    who["write"] = False
    html = c.get(f"/w/w1/pipelines/{p}").text
    assert "Schedule off" not in html and 'id="schedules"' in html and "Switch off" not in html
    r = c.post(f"/w/w1/pipelines/{p}/schedules/1/switch", data={"state": "off"}, follow_redirects=False)
    assert r.status_code == 403 and "on" not in pl.schedules_of(pl.get("w1", p))[0]


def test_the_switch_renders():
    from app.web.common import tpl
    t = tpl.env.from_string('{% from "_macros.html" import schedule_switch, schedule_switch_form %}'
                            '{{ schedule_switch("w1", 5, 1, e, back="/w/w1/x") }}|{{ schedule_switch("w1", 5, 1, e, form_id="sw") }}'
                            '{{ schedule_switch_form("w1", 5, 1, "sw") }}|{{ schedule_switch("w1", 5, 1, e, can_write=false) }}')
    html = t.render(e={"cron": "0 6 * * *", "on": False})
    plain, inside, ro = html.split("|")
    assert 'action="/w/w1/pipelines/5/schedules/1/switch"' in plain and ">Off</span>" in plain and 'value="on"' in plain
    assert "<form" not in inside.split('<form method="post"')[0] and 'form="sw"' in inside and 'id="sw"' in inside
    assert ">Off</span>" in ro and "<button" not in ro
    assert 'value="off"' in t.render(e={"cron": "0 6 * * *"}).split("|")[0]


def test_the_item_list_says_schedule_off():
    from app import items
    p = pl.get("w1", make([{"cron": "0 6 * * *", "on": False}]))
    assert items._when(p) == "schedule off: every day at 06:00 Europe/Amsterdam"
    p = pl.get("w1", make([{"cron": "0 6 * * *", "on": False}, {"cron": "0 18 * * *"}], name="two"))
    assert items._when(p) == "every day at 18:00 Europe/Amsterdam and 1 more"
