import asyncio
import json

import pytest

from app import alerts, db, eventkeys as ek, items, mailer, pipelines as pl
from app.auth import User
from app.services import ApiError
from support import repo_path

U = User(sid="", sub="u", username="u", name="", token="")


@pytest.fixture
def ws(monkeypatch):
    from app import triggers
    pl.init(); triggers.init(); mailer.init(); alerts.init(); ek.init()
    for t in ("pipelines", "alert_state", "alert_events", "event_keys"):
        db.x(f"delete from {t}")
    ek._bucket.clear(); ek._bytes.clear()
    return lambda name, steps, settings=None: pl.create("w", name, steps, "", U, settings)


def alert(**kw):
    return {"kind": "alert", "lakehouse": "lh", "sql": "SELECT 1", **kw}


def test_alert_rules(ws):
    pl.validate("w", [alert(source_url="https://ntfy.example.com/x")], "", {})
    pl.validate("w", [alert(actions=json.dumps([{"kind": "email", "to": "a@b.example.com"}]), mode="change")], "", {})
    for bad, msg in (({}, "something to do"), ({"source_url": "ftp://x"}, "http"), ({"source_url": "https://x", "mode": "x"}, "on change"),
                     ({"actions": "nope"}, "as a list"), ({"actions": '[{"kind":"x"}]'}, "email, pipeline or notebook"),
                     ({"actions": '[{"kind":"email","to":""}]'}, "needs an address"),
                     ({"actions": '[{"kind":"notebook","notebook":"x.py"}]'}, "Pick the notebook"),
                     ({"actions": '[{"kind":"email","to":"a@b.example.com"},{"kind":"email","to":"c@b.example.com"}]'}, "One email")):
        with pytest.raises(ApiError, match=msg):
            pl.validate("w", [alert(**bad)], "", {})
    assert alerts.parameters("item = {{ row.item }}\n\nn=5") == {"item": "{{ row.item }}", "n": "5"}
    for bad in ("nothing", "1x = 2", "x = {{ steps.a }}", "x = {{ broken"):
        with pytest.raises(ApiError):
            alerts.parameters(bad)
    assert pl.step_summary(alert(source_url="https://x/y?t=K", actions='[{"kind":"email","to":"a@b.example.com"}]'))[1] == "→ https://x/y + 1 action"


def test_fires_always_or_on_change_and_once_per_run(ws):
    s = {"name": "a"}
    f = lambda run, n, step=s: alerts._fires(1, step, run, n)[0]
    assert f("r1", 2) and not f("r1", 2) and f("r2", 1) and not f("r3", 0)
    c = {"name": "b", "mode": "change"}
    assert [f(r, n, c) for r, n in (("1", 1), ("2", 1), ("3", 0), ("4", 3), ("5", 3))] == [True, False, False, True, False]


def test_outcome_acts_as_the_alert_says(ws, monkeypatch):
    t = ws("target", [{"kind": "wait", "value": "1"}], {"parameters": [{"name": "product", "default": ""}]})
    acts = [{"kind": "email", "to": "a@real.example.org"}, {"kind": "pipeline", "pipeline": t, "parameters": {"product": "{{ row.item }}/{{ count }}"}},
            {"kind": "notebook", "notebook": "n.ipynb", "parameters": {"who": "{{ alert }}"}}]
    i = ws("Low", [alert(actions=json.dumps(acts))])
    got = []

    async def launch(p, user, values=None, **kw):
        got.append((p["name"], values, kw["trigger"], kw["by"], kw["tags"]["poldrix/chain"]))
        return "0123456789"

    async def notebook(pid, nb, params, **kw):
        got.append((nb, params))
        return {"name": "Run: n"}, "abcdefgh99"

    async def send(pid, to, subject, text, run):
        raise ApiError("mail is down")

    async def tags(run):
        return {"poldrix/chain": "2"}
    monkeypatch.setattr(pl, "launch", launch); monkeypatch.setattr(pl, "run_notebook", notebook)
    monkeypatch.setattr(mailer, "send", send); monkeypatch.setattr(alerts, "_tags", tags)
    step = pl._launch_step(pl.get("w", i)["steps"][0], "step1")
    out = asyncio.run(alerts.outcome("w", i, "run1", step, {"count": 2, "rows": [{"item": "apple"}, {"item": "pear"}]}))
    assert out["fire"] and [a["ok"] for a in out["actions"]] == [False, True, True] and "mail is down" in out["actions"][0]["text"]
    assert got == [("target", {"product": "apple/2"}, "alert", "Low", "3"), ("n.ipynb", {"who": "Low"})]
    assert alerts.events(i)[0]["count"] == 2
    assert not asyncio.run(alerts.outcome("w", i, "run1", step, {"count": 2, "rows": []}))["fire"]
    assert asyncio.run(alerts.outcome("w", i, "run2", step, {"count": 0}))["reason"] == "no rows"
    with pytest.raises(ApiError, match="Unknown parameter"):
        asyncio.run(alerts.check("w", [alert(actions=json.dumps([{"kind": "pipeline", "pipeline": t, "parameters": {"nope": "1"}}]))]))
    with pytest.raises(ApiError, match="run itself"):
        asyncio.run(alerts.check("w", [alert(actions=json.dumps([{"kind": "pipeline", "pipeline": i}]))], i))
    with pytest.raises(ApiError, match="not found"):
        asyncio.run(alerts.check("other", [alert(actions=json.dumps([{"kind": "pipeline", "pipeline": t}]))]))
    items._repoint("w", "notebook", "n.ipynb", "m.ipynb")
    assert alerts.actions_of(pl.get("w", i)["steps"][0])[2]["notebook"] == "m.ipynb"
    pl.delete("w", i)
    assert alerts.events(i) == []


def test_event_keys_send_to_one_stream_only(ws):
    kid, key = ek.create("w", "s1", " my  sensor ", U)
    assert ek.reveal_once("w", "s1", "other") is None and ek.reveal_once("w", "s1", "u") == key and ek.reveal_once("w", "s1", "u") is None
    assert key not in json.dumps(db.q("select * from event_keys"), default=str)
    k = ek.find(key)
    assert (k["project_id"], k["stream"], k["label"]) == ("w", "s1", "my sensor")
    for bad in ("", "x", key[:-1] + ("A" if key[-1] != "A" else "B"), key.replace(kid, "0000000000"), key + "x" * 40):
        assert ek.find(bad) is None
    b = __import__("base64").b64encode(f"u:{key}".encode()).decode()
    assert [ek.key_of(h, p) for h, p in (({"authorization": f"Bearer {key}"}, ""), ({"authorization": f"Basic {b}"}, ""), ({"x-api-key": key}, ""), ({}, key))] == [key] * 4
    assert ek.key_of({"authorization": "Basic !!"}) == ""
    with pytest.raises(ApiError, match="No such key on this eventstream"):
        ek.revoke("w", "other", kid)                     # (another stream's key: said, not a silent "revoked")
    assert ek.find(key)
    ek.revoke("w", "s1", kid)
    assert ek.find(key) is None
    ek.create("w", "s1", "a", U); ek.create("w", "s2", "b", U)
    ek.forget("w", "s1")
    assert not ek.list_for("w", "s1") and ek.list_for("w", "s2")


def test_event_bodies_and_limits(monkeypatch):
    assert ek.parse(b'{"a": 1}', "application/json") == [b'{"a":1}']
    assert len(ek.parse(b'[{"a":1},{"b":2}]', "")) == 2 and len(ek.parse(b'{"a":1}\n\n{"b":2}\n', "application/x-ndjson")) == 2
    for bad in (b"", b"nope", b"[]", b"[1]", b'"x"', b'{"a": NaN}', b"\xff\xfe", b"[" * 100000, b'{"a":"' + b"x" * (ek.MAX_EVENT + 10) + b'"}',
                json.dumps([{"a": 1}] * 501).encode()):
        with pytest.raises(ApiError):
            ek.parse(bad, "application/json")
    ek._bucket.clear(); ek._bytes.clear()
    for _ in range(ek.BURST):
        ek.allow("k", 1, 1000.0)
    with pytest.raises(ek.TooFast):
        ek.allow("k", 1, 1000.0)
    ek.allow("k", 1, 1000.2)
    with pytest.raises(ek.TooFast, match="MB today"):
        ek.allow("k", ek.PER_DAY, 2000.0)
    ek.allow("k", ek.PER_DAY, 2000.0 + 86400)


def test_event_key_stays_out_of_the_access_log():
    import logging
    r = logging.LogRecord("uvicorn.access", 20, "", 0, "%s %s", ("POST", "/api/v1/events/poldrix_evt_abcdefghij_SECRETSECRET"), None)
    ek._Redact().filter(r)
    assert "SECRET" not in r.getMessage()


def test_a_key_in_the_address_still_works_but_every_answer_says_it_is_deprecated(ws, monkeypatch):
    """/api/v1/events/<key> (the key ends up in logs on the way): taken, for senders set up before, with Deprecation
    and Warning headers; the header forms answer without them. Studio's own log names the key's id once, never the key."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app import api

    async def send(k, events):
        return len(events)
    monkeypatch.setattr(ek, "send", send)
    ek._told.clear()
    _, key = ek.create("w", "orders", "webhook", U)
    app = FastAPI()
    app.include_router(api.router)
    c = TestClient(app)
    told = []
    monkeypatch.setattr(ek.logging.getLogger(ek.__name__), "warning", lambda *a: told.append(a[0] % a[1:]))
    for _ in range(2):
        r = c.post(f"/api/v1/events/{key}", json=[{"i": 1}, {"i": 2}])
        assert r.status_code == 202 and r.json() == {"accepted": 2}
        assert r.headers["deprecation"] == "true" and "Authorization: Bearer" in r.headers["warning"]
    assert len(told) == 1 and key.split("_")[2] in told[0] and key not in told[0]
    r = c.post("/api/v1/events/poldrix_evt_abcdefghij_" + "x" * 43, json={"i": 1})
    assert r.status_code == 401 and r.headers["deprecation"] == "true"
    for h in ({"Authorization": f"Bearer {key}"}, {"X-Api-Key": key}):
        r = c.post("/api/v1/events", json={"i": 1}, headers=h)
        assert r.status_code == 202 and "deprecation" not in r.headers and "warning" not in r.headers
    r = c.post(f"https://key:{key}@testserver/api/v1/events", json={"i": 1})         # (a webhook that can't send headers)
    assert r.status_code == 202 and "deprecation" not in r.headers


def test_the_edge_keeps_a_key_in_the_address_out_of_its_access_log():
    """Traefik writes the path of errors, 429s and slow requests (compose.yaml): the key-in-the-address form has a
    router of its own without access logs, which wins over Studio's."""
    import yaml
    text = "\n".join(line for line in repo_path("deploy/traefik-dynamic.yml").read_text().splitlines() if "# tls:" not in line)
    routers = yaml.safe_load(text)["http"]["routers"]
    r = routers["studio-event-key-path"]
    assert r["service"] == "studio" and r["observability"] == {"accessLogs": False}
    assert r["rule"] == "Host(`${DOMAIN}`) && PathPrefix(`/api/v1/events/`)"
    assert r["priority"] > max(len(x["rule"]) + 300 for x in routers.values() if "priority" not in x)   # (default priority: the rule's length)
    assert not any("observability" in x for n, x in routers.items() if n != "studio-event-key-path")


def test_an_alert_email_carries_its_rows_only_to_those_who_read_it_all(ws, monkeypatch):
    """An alert's rows are read as the workspace identity (no row rules, no masks): contributors and admins get
    them; viewers and readers get the alert, the count and the link."""
    sent = []

    async def accounts(pid):
        return {"c@real.example.org": ("c", "contributor"), "v@real.example.org": ("v", "viewer"), "r@real.example.org": ("r", "reader"), "a@real.example.org": ("a", "admin")}

    async def send(pid, to, subject, text, run):
        sent.append((to, text))
        return {"sent": len(to), "skipped": 0}
    monkeypatch.setattr(mailer, "member_accounts", accounts); monkeypatch.setattr(mailer, "send", send)
    act = [{"kind": "email", "to": "c@real.example.org, v@real.example.org, r@real.example.org, a@real.example.org, gone@real.example.org"}]
    out = asyncio.run(alerts.act("w", "Low", act, [{"customer": "Ann", "email": "ann@x.example.org"}], 1, "Low: condition met", "https://x/run", "run1", {}, 0))
    (full, rows_text), (brief, brief_text) = sent
    assert full == ["c@real.example.org", "a@real.example.org"] and "ann@x.example.org" in rows_text
    assert brief == ["v@real.example.org", "r@real.example.org"] and "ann@x.example.org" not in brief_text and "Ann" not in brief_text
    assert "https://x/run" in brief_text and "Low: condition met" in brief_text and "aren't in this email" in brief_text
    assert out[0]["ok"] and "4 sent" in out[0]["text"] and "2 without the rows" in out[0]["text"] and "gone@real.example.org" in out[0]["text"]
    sent.clear()

    async def down(pid):
        raise RuntimeError("Lakekeeper is away")
    monkeypatch.setattr(mailer, "member_accounts", down)       # (can't tell who reads what: nobody gets the rows)
    asyncio.run(alerts.act("w", "Low", act[:1], [{"email": "ann@x.example.org"}], 1, "m", "https://x", "run2", {}, 0))
    assert len(sent) == 1 and "ann@x.example.org" not in sent[0][1]
