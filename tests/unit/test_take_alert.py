"""Who has a firing alert ("Take it" on the Alerts page): written down, by whom may, and over when the alert stops firing; and
home's cards that say it, and what somebody who only reads finds there."""
import asyncio
import json
import time

import pytest

from app import alerts, db, overview as ov, streamrules as sr
from app.auth import User

from tablepages import _origin
from test_runs_pages import late, pipeline, shop, text, web  # noqa: F401

run = asyncio.run
SQL = [{"kind": "alert", "name": "low", "lakehouse": "sales", "sql": "SELECT 1", "source_url": "https://x.example/y"}]


def fires(p, r="r1", n=2):
    return alerts._fires(p, {"name": "low"}, r, n)


def rows(c, state="firing"):
    return {a["name"]: a for a in run(ov.all_alerts(c.me, state=state))}


def take(c, *targets, pid="w1"):
    return text(c.post(f"/w/{pid}/alerts/take", data={"target": list(targets)}, headers={"origin": _origin()}).text)


@pytest.fixture
def low(shop):
    p = pipeline("Low stock", SQL, schedules=[{"cron": "0 * * * *"}])
    fires(p)
    return p


def test_a_taken_alert_says_who_has_it_until_it_stops_firing(shop, low):
    assert rows(shop)["Low stock"]["with"] == "nobody yet"
    page = shop.get("/alerts").text
    assert f'name="target" value="alert:{low}"' in page and "Take it" in page
    take(shop, f"alert:{low}")
    assert rows(shop)["Low stock"]["with"] == "Noor Bakker"
    page = shop.get("/alerts").text
    assert "with Noor Bakker" in text(page) and 'value="alert:' not in page and "Open it" in page
    fires(low, "r2", 1)                                                    # (still firing: still theirs)
    assert rows(shop)["Low stock"]["with"] == "Noor Bakker"
    fires(low, "r3", 0)
    assert not db.q("select * from alert_claims")
    fires(low, "r4", 1)                                                    # (it comes back: nobody has it)
    assert rows(shop)["Low stock"]["with"] == "nobody yet"


def test_who_may_not_or_comes_second_doesnt_take_it(shop, low):
    shop.who["write"] = False
    assert "Take it" not in shop.get("/alerts").text
    take(shop, f"alert:{low}")
    assert not db.q("select * from alert_claims")
    shop.who["write"] = True
    alerts.take("alert", low, "firing", User(sid="", sub="k", username="kim", name="Kim", token=""))
    take(shop, f"alert:{low}")
    take(shop, "alert:987", "stream:1", "x", "quality:abc")
    assert [(r["name"], r["ref"]) for r in db.q("select * from alert_claims")] == [("Kim", low)]


def test_a_streaming_alert_that_was_quiet_starts_without_an_owner(shop):
    sr.init()
    rid = db.x("insert into stream_rules (project_id, name, stream, definition, enabled, updated_at) values ('w1','Hot','s',?,1,1)",
               json.dumps(sr.clean({"kind": "event", "conditions": [{"field": "t", "op": ">", "value": 1}], "webhook": "https://x.example/y"})))
    f = sr.Follower.__new__(sr.Follower)
    event = lambda at: f.record([{"rule": rid, "key": "", "ident": str(at), "at": at, "event": {"t": 2}, "what": ""}])      # noqa: E731
    now = time.time()
    event(now - 600)
    take(shop, f"stream:{rid}")
    event(now - 60)                                                        # (the same firing)
    assert rows(shop)["Hot"]["with"] == "Noor Bakker"
    db.x("update stream_rule_events set at=at-?", sr.FIRING + 60)
    assert "Hot" not in rows(shop)
    event(now)
    assert rows(shop)["Hot"]["with"] == "nobody yet"
    take(shop, f"stream:{rid}")
    sr.switch("w1", rid, False)
    assert not db.q("select * from alert_claims")


def test_tables_late_together_are_taken_together(shop, monkeypatch):
    async def allowed(user, pid):
        return {"read_grants"}
    monkeypatch.setattr("app.services.allowed", allowed)
    late("orders", 21), late("lines", 5)
    page = shop.get("/alerts").text
    ids = [r["id"] for r in db.q("select id from quality_incidents")]
    assert all(f'value="incident:{i}"' in page for i in ids)
    take(shop, *[f"incident:{i}" for i in ids])
    assert {r["owner_name"] for r in db.q("select owner_name from quality_incidents")} == {"Noor Bakker"}


def test_what_needs_nobody_is_one_line_and_counts_follow_the_filters(shop, low):
    for i in range(5):
        pipeline(f"Calm {i}", SQL, schedules=[{"cron": "0 * * * *"}])
        alerts._fires(low + i + 1, {"name": "low"}, "q", 0)
    page = shop.get("/alerts").text
    t = text(page)
    assert "5 watching, nothing wrong" in t and "and 2 more" in t and page.count('data-in="watching" hidden') == 5
    only = shop.get("/alerts?state=watching").text
    assert only.count('class="name"') == 5 and "hidden><td" not in only
    assert "All 6" in t and "All 0" in text(shop.get("/alerts?kind=stream").text)


def test_homes_lines_name_what_fires_and_who_has_it(shop, low):
    ov._needs.clear()
    card = next(x for x in run(ov.needs(shop.me)) if "firing" in x["what"])
    assert card["lines"] == [{"text": "Low stock", "nobody": True}]
    page = shop.get("/").text
    assert 'Low stock, <b class="nobody">nobody yet</b>' in page


# ── home for people who only read ───────────────────────────────────────────────────────────────────────────────────
def test_readers_find_only_what_they_may_open(shop, monkeypatch):
    from app import apps, dataroles, finder, recycle, reports, sharing
    for m in (apps, finder, recycle, reports, sharing):
        getattr(m, "init", lambda: None)()
    roles = {"w1": "viewer", "w2": "reader"}

    async def role_of(user, pid):
        return roles[pid]
    monkeypatch.setattr(dataroles, "role_of", role_of)
    for pid, i, name in (("w1", 1, "Mine"), ("w2", 2, "Reader's only"), ("w3", 3, "Shared with us"), ("w3", 4, "Not shared")):
        db.x("insert into reports (project_id, dashboard_id, title) values (?,?,?)", pid, i, name)
    db.x("insert into item_shares (project_id, kind, ref, to_pid) values ('w3','report','3','w1')")
    db.x("insert into apps (project_id, name, code) values ('w1','Call List','x'), ('w1','Empty draft',''), ('w2','Not theirs','x')")
    wss = {"w1": "Sales", "w2": "Ops"}
    got = run(ov.to_open(shop.me, wss))
    assert [x["name"] for x in got] == ["Call List", "Mine", "Shared with us"]
    assert next(x for x in got if x["name"] == "Shared with us")["url"] == "/w/w1/report/3"
    roles["w2"] = "contributor"
    assert run(ov.to_open(shop.me, wss)) is None                          # (they make things: home shows what they worked on)
    roles.update(w1="reader", w2="reader")
    assert run(ov.to_open(shop.me, wss)) == []
