"""Platform alerts: mailed once a problem lasts, reminded while it does, resolved when it's gone; no noise from restarts."""
import asyncio

import pytest

from app import db, platformalerts as pa

REAL_MAIL = pa.mail                                                         # (the fixture stubs it; one test needs the real one)


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    db.init(); pa.init()
    db.x("delete from platform_alerts"); db.x("delete from platform_alert_mail")
    sent = []

    async def mail(subject, text, kind="alert"):
        sent.append((subject, text))
        db.x("insert into platform_alert_mail (at, to_n, subject, body, kind) values (?,?,?,?,?)", NOW[0], 1, subject, text, kind)
        return 1
    monkeypatch.setattr(pa, "mail", mail)
    return sent


NOW = [1_000_000.0]


def run(monkeypatch, problems, at, whole=True):
    async def current():
        return problems, whole
    monkeypatch.setattr(pa, "current", current)
    NOW[0] = at
    return asyncio.run(pa.check_once(at))


def test_the_same_problem_keeps_its_key():
    assert pa.key_of("Disk / is 86% full") == pa.key_of("Disk / is 93% full") == "disk:/"
    assert pa.key_of("Memory 91% used") == "memory" and pa.key_of("Last backup stored 3 h ago") == "backup"
    assert pa.key_of("Query: trino unhealthy (3 failed checks)") == pa.key_of("Query: trino restarting (2 restarts)") == "svc:Query:trino"


def test_mailed_once_it_lasts_reminded_then_resolved(monkeypatch, fresh):
    t0 = 1_000_000.0
    bad = [("svc:query:trino", "bad", "Query: trino unhealthy (3 failed checks)")]
    assert run(monkeypatch, bad, t0)["mailed"] == 0                         # (just seen: a restart passes without mail)
    assert run(monkeypatch, bad, t0 + 240)["mailed"] == 0
    r = run(monkeypatch, bad, t0 + 310)
    assert r["new"] == 1 and r["mailed"] == 1 and "trino unhealthy" in fresh[-1][1] and "(bad)" in fresh[-1][0]
    assert run(monkeypatch, bad, t0 + 1000)["mailed"] == 0                  # (told already)
    assert run(monkeypatch, bad, t0 + 310 + 6 * 3600 + 1)["remind"] == 1   # (still going after 6 h: a reminder)
    later = t0 + 310 + 6 * 3600 + 2000
    for k in range(2):
        assert run(monkeypatch, [], later + k * 60)["resolved"] == 0        # (gone once or twice: maybe a blip)
    r = run(monkeypatch, [], later + 180)
    assert r["resolved"] == 1 and r["mailed"] == 1 and "Resolved" in fresh[-1][1]
    assert run(monkeypatch, [], later + 1000)["resolved"] == 0                # (said once)


def test_a_blip_is_never_mailed(monkeypatch, fresh):
    t0 = 2_000_000.0
    w = [("memory", "warn", "Memory 91% used")]
    for k in range(10):                                                       # (a warning needs 15 minutes)
        run(monkeypatch, w, t0 + k * 60)
    for k in range(3):
        run(monkeypatch, [], t0 + 700 + k * 60)
    assert fresh == [] and db.q("select resolved_at from platform_alerts where key='memory'")[0]["resolved_at"]


def test_at_most_one_email_every_ten_minutes(monkeypatch, fresh):
    t0 = 3_000_000.0
    a = [("disk:/", "bad", "Disk / is 96% full")]
    run(monkeypatch, a, t0); run(monkeypatch, a, t0 + 301)
    b = a + [("svc:storage:seaweed-filer", "bad", "Storage: seaweed-filer unhealthy (2 failed checks)")]
    run(monkeypatch, b, t0 + 320); r = run(monkeypatch, b, t0 + 630)
    assert len(fresh) == 1 and r["mailed"] == 0                             # (the filer waits for the next window)
    r = run(monkeypatch, b, t0 + 920)
    assert r["mailed"] == 1 and "seaweed-filer" in fresh[-1][1]


def test_admins_are_who_signed_in_as_one(monkeypatch):
    from app import people
    monkeypatch.setattr(people, "mailable", lambda e: True)                # (no mail service in tests)
    db.x("delete from platform_admins")
    pa.saw("a1", "Jim@Acme.example.com", "Jim", {"poldrix-admins"})
    pa.saw("c1", "carla@acme.example.com", "Carla", {"poldrix-creators"})
    pa.saw("t1", "tester@example.com", "Tester", {"poldrix-admins"})        # (a test address: never mailed)
    assert asyncio.run(pa.admins()) == ["jim@acme.example.com"]
    pa.saw("a1", "jim@acme.example.com", "Jim", {"poldrix-creators"})            # (not an admin any more: dropped)
    assert asyncio.run(pa.admins()) == []



def test_collector_away_resolves_nothing(monkeypatch, fresh):
    t0 = 4_000_000.0
    d = [("disk:/", "bad", "Disk / is 96% full")]
    run(monkeypatch, d, t0); run(monkeypatch, d, t0 + 301)                  # (mailed)
    away = [("collector", "bad", "The status collector (sysmon) doesn't answer: x")]
    for k in range(5):
        r = run(monkeypatch, away, t0 + 400 + k * 60, whole=False)
        assert r["resolved"] == 0                                            # (not seen isn't fine)
    assert db.q("select resolved_at from platform_alerts where key='disk:/'")[0]["resolved_at"] is None


def test_a_warning_that_turns_bad_is_mailed_again(monkeypatch, fresh):
    t0 = 5_000_000.0
    w = [("disk:/", "warn", "Disk / is 86% full")]
    for k in range(16):
        run(monkeypatch, w, t0 + k * 60)                                     # (warned at 15 min)
    assert len(fresh) == 1
    b = [("disk:/", "bad", "Disk / is 97% full")]
    run(monkeypatch, b, t0 + 1000)
    r = run(monkeypatch, b, t0 + 1000 + 610)
    assert r["new"] == 1 and len(fresh) == 2 and "worse now" in fresh[-1][1]


def test_a_resolution_waits_for_the_gap_and_isnt_lost(monkeypatch, fresh):
    t0 = 6_000_000.0
    a = [("svc:query:trino", "bad", "Query: trino unhealthy (3 failed checks)")]
    run(monkeypatch, a, t0); run(monkeypatch, a, t0 + 301)                  # (mailed at 301)
    for k in range(3):
        run(monkeypatch, [], t0 + 360 + k * 60)                              # (resolved at 480: inside the 10 minutes)
    assert len(fresh) == 1
    r = run(monkeypatch, [], t0 + 920)
    assert r["mailed"] == 1 and "Resolved" in fresh[-1][1]


def test_a_partly_failed_mail_isnt_resent_every_minute(monkeypatch):
    import httpx
    from app import mailer
    calls = []

    async def deliver(h, to, subject, text, *a):
        calls.append(to)
        if to.startswith("b"):
            raise RuntimeError("refused")
    monkeypatch.setattr(mailer, "_deliver", deliver)
    monkeypatch.setattr(mailer, "enabled", lambda: True)

    async def admins():
        return ["a@acme.example.com", "b@acme.example.com"]
    monkeypatch.setattr(pa, "admins", admins)
    assert asyncio.run(REAL_MAIL("s", "t")) == 1
    assert db.q("select failed from platform_alert_mail order by id desc limit 1")[0]["failed"] == 1   # (recorded: the gap starts)


def test_a_test_mail_doesnt_hold_back_alerts(monkeypatch, fresh):
    t0 = 7_000_000.0
    NOW[0] = t0
    asyncio.run(pa.mail("test", "x", kind="test"))
    a = [("disk:/", "bad", "Disk / is 96% full")]
    run(monkeypatch, a, t0 + 1); r = run(monkeypatch, a, t0 + 302)
    assert r["mailed"] == 1
