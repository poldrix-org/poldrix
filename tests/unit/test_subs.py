import asyncio
import json

import pytest

from app import alerts, bundle, db, mailer, pipelines as pl, reports as rpt, subs, triggers
from app.auth import User
from app.services import ApiError

ME = User(sid="", sub="me", username="me", name="", token="")
OTHER = User(sid="", sub="other", username="other", name="", token="")
ACCOUNTS = {"a@real.example.org": ("me", "contributor"), "b@real.example.org": ("other", "viewer"), "r@real.example.org": ("reader", "reader"),
            "v@real.example.org": ("viewer2", "viewer")}


@pytest.fixture
def ws(monkeypatch):
    pl.init(); triggers.init(); alerts.init(); mailer.init(); subs.init()
    for t in ("pipelines", "report_subs", "offline_grants", "mail_sent"):
        db.x(f"delete from {t}")
    monkeypatch.setattr(rpt, "linked", lambda pid: [{"dashboard_id": 7, "title": "Sales"}] if pid == "w" else [])
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"})
    monkeypatch.setattr(mailer, "enabled", lambda: True)

    async def ready(user, dash_id):
        return None
    monkeypatch.setattr(rpt, "authorize_url", ready)      # (Superset's permission: given)

    async def members(pid):
        return set(ACCOUNTS)

    async def ops():
        return None

    async def roles(user, pid):
        return {"oidc~me": "contributor"}

    async def accounts(pid):                               # (whose each address is, and their role)
        return dict(ACCOUNTS)
    monkeypatch.setattr(mailer, "member_emails", members)
    monkeypatch.setattr(mailer, "member_accounts", accounts)
    monkeypatch.setattr(subs.svc, "_ops", ops); monkeypatch.setattr(subs.svc, "roles", roles)
    return lambda user=ME, to="a@real.example.org", fmt="png", when="0 7 * * 1", pid="w", dash=7, **kw: \
        asyncio.run(subs.save(user, pid, dash, "Sales", to, fmt, when, **kw))


def test_subscribing_needs_permission_members_and_a_time(ws):
    with pytest.raises(ApiError, match="allow Studio"):
        ws()
    subs.store_grant("me", "me", "rt")
    assert "rt" not in db.q("select refresh_enc from offline_grants")[0]["refresh_enc"].split(":")
    for bad, msg in (({"to": "x@else.example.org"}, "Only members"), ({"to": ""}, "at least one"), ({"fmt": "exe"}, "picture or a PDF"),
                     ({"when": " "}, "when it's sent"), ({"dash": 8}, "isn't part"), ({"pid": "v"}, "isn't part")):
        with pytest.raises(ApiError, match=msg):
            ws(**bad)
    i = ws(to="A@real.example.org, b@real.example.org", note="hi")
    p = pl.get("w", i)
    assert p["name"] == "Sales: email to a@real.example.org + 1" and p["schedule"] == "0 7 * * 1" and subs.is_sub(p)
    subs.store_grant("other", "other", "rt2")
    with pytest.raises(ApiError, match="Only the person"):
        ws(user=OTHER, to="b@real.example.org", pipeline_id=i)
    ws(to="b@real.example.org", fmt="pdf", pipeline_id=i)
    assert json.loads(subs.get(i)["recipients"]) == ["b@real.example.org"] and subs.get(i)["format"] == "pdf"
    pl.delete("w", i)
    assert subs.get(i) is None


def test_report_steps_stand_alone_and_arent_exported(ws):
    ok = [{"kind": "report", "target": "7"}]
    pl.validate("w", ok, "", {})
    for bad in (ok + [{"kind": "wait", "value": "1"}], [{"kind": "report", "target": "x"}], [{"kind": "report"}],
                [{"kind": "foreach", "items": "[1]", "inner": json.dumps(ok)}]):
        with pytest.raises(ApiError):
            pl.validate("w", bad, "", {})
    from app import mcp_server
    with pytest.raises(ApiError, match="report's page"):
        mcp_server._steps(ok)


def test_a_run_opens_it_as_the_subscriber_only_while_they_are_a_member(ws, monkeypatch):
    subs.store_grant("me", "me", "rt")
    i = ws()

    async def token(sub):
        return f"token-of-{sub}"
    monkeypatch.setattr(subs, "token_of", token)
    out = asyncio.run(subs.for_run(i))
    assert out["token"] == "token-of-me" and out["url"].endswith("/superset/dashboard/7/?standalone=3") and out["format"] == "png"
    db.x("update pipelines set steps=? where id=?", json.dumps([{"kind": "report", "target": "999"}]), i)
    assert "/7/" in asyncio.run(subs.for_run(i))["url"]                       # an edited step changes nothing

    async def gone(user, pid):
        return {"oidc~other": "admin"}
    monkeypatch.setattr(subs.svc, "roles", gone)
    with pytest.raises(ApiError, match="no longer a member"):
        asyncio.run(subs.for_run(i))
    with pytest.raises(ApiError, match="not a subscription"):
        asyncio.run(subs.for_run(12345))


def test_delivery_checks_the_file_and_goes_to_the_recorded_people(ws, monkeypatch):
    subs.store_grant("me", "me", "rt")
    i = ws(note="<b>note")
    got = {}

    async def send(pid, to, subject, text, run, file=None):
        got.update(to=to, subject=subject, text=text, file=file)
        return {"sent": 1, "skipped": 0}
    monkeypatch.setattr(mailer, "send", send)
    png = b"\x89PNG\r\n" + b"x" * 10
    asyncio.run(subs.deliver(i, "r", png, 2))
    assert got["to"] == ["a@real.example.org"] and got["subject"] == "Sales" and got["file"] == ("report.png", png) and "2 charts couldn't" in got["text"]
    for bad in (b"", b"%PDF-1.4", b"\x89PNG" + b"x" * subs.MAX_FILE):
        with pytest.raises(ApiError):
            asyncio.run(subs.deliver(i, "r", bad, 0))


def test_mail_carries_the_file(monkeypatch):
    sent = []

    class H:
        async def send(self, msg):
            sent.append(msg)
    asyncio.run(mailer._deliver(H(), "a@b.example.com", "s", "<x>\nline", ("report.png", b"abc")))
    asyncio.run(mailer._deliver(H(), "a@b.example.com", "s", "t", ("report.pdf", b"abc")))
    asyncio.run(mailer._deliver(H(), "a@b.example.com", "s\r\nBcc: x@y.z", "t"))
    png, pdf, plain = sent
    html = png.get_body(("html",))
    img = next(p for p in png.walk() if p.get_content_type() == "image/png")
    assert "&lt;x&gt;<br>line" in html.get_content() and "cid:" + img["Content-ID"][1:-1] in html.get_content()
    assert img.get_content() == b"abc" and png.get_body(("plain",)).get_content().startswith("<x>")
    att = [p for p in pdf.iter_attachments()]
    assert len(att) == 1 and att[0].get_filename() == "report.pdf" and att[0].get_content() == b"abc"
    assert not plain.is_multipart() and plain["Subject"] == "s Bcc: x@y.z" and plain["Bcc"] is None
    assert plain["To"] == "a@b.example.com" and "noreply@" in plain["From"]


def test_viewers_subscribe_themselves_only(ws):
    """A viewer subscribes only their own address, at most once an hour, and keeps a few."""
    import types
    v = types.SimpleNamespace(sid="", sub="viewer", username="vi", name="", token="", claims={"email": "B@real.example.org"})
    subs.store_grant("viewer", "vi", "rt3")
    with pytest.raises(ApiError, match="subscribe yourself only"):
        ws(user=v, to="a@real.example.org", writer=False)
    with pytest.raises(ApiError, match="once an hour"):
        ws(user=v, to="b@real.example.org", when="*/5 * * * *", writer=False)
    made = [ws(user=v, to="b@real.example.org", when=f"{m} 7 * * 1", writer=False) for m in range(subs.VIEWER_MAX)]
    with pytest.raises(ApiError, match="at most 5"):
        ws(user=v, to="b@real.example.org", writer=False)
    ws(user=v, to="b@real.example.org", when="30 8 * * *", writer=False, pipeline_id=made[0])      # (changing one of theirs is fine)
    assert subs.get(made[0])["owner_sub"] == "viewer"
    nobody = types.SimpleNamespace(sid="", sub="viewer", username="vi", name="", token="", claims={})
    with pytest.raises(ApiError, match="no email"):
        ws(user=nobody, to="b@real.example.org", writer=False)


# ── each recipient gets it opened as them: never the subscriber's view to someone else ──
def _sent(monkeypatch):
    got = []

    async def send(pid, to, subject, text, run, file=None):
        got.append({"to": to, "subject": subject, "text": text, "file": file})
        return {"sent": len(to), "skipped": 0}

    async def token(sub):
        return f"token-of-{sub}"
    monkeypatch.setattr(mailer, "send", send)
    monkeypatch.setattr(subs, "token_of", token)
    return got


def test_each_recipient_gets_it_opened_as_them(ws, monkeypatch):
    got = _sent(monkeypatch)
    subs.store_grant("me", "me", "rt")
    subs.store_grant("other", "other", "rt2")             # (b allowed it; v didn't; r is a reader; gone@ left)
    i = ws(to="b@real.example.org, r@real.example.org, a@real.example.org, v@real.example.org")
    db.x("update report_subs set recipients=? where pipeline_id=?", json.dumps(["b@real.example.org", "r@real.example.org", "a@real.example.org", "v@real.example.org", "gone@real.example.org"]), i)
    first = asyncio.run(subs.for_run(i))
    assert first["renders"] == ["a@real.example.org", "b@real.example.org"] and first["to"] == "a@real.example.org" and first["token"] == "token-of-me"
    why = " ".join(first["left_out"])
    assert "r@real.example.org (may not open" in why and "v@real.example.org (hasn't allowed" in why and "gone@real.example.org (not a member" in why
    b = asyncio.run(subs.for_run(i, "B@real.example.org"))
    assert b["token"] == "token-of-other" and b["to"] == "b@real.example.org"
    for nobody in ("r@real.example.org", "v@real.example.org", "x@else.example.org"):
        with pytest.raises(ApiError, match="doesn't get"):
            asyncio.run(subs.for_run(i, nobody))
    png = b"\x89PNG\r\n" + b"x" * 10
    out = asyncio.run(subs.deliver(i, "r", png, 0, "b@real.example.org"))
    assert [g["to"] for g in got] == [["b@real.example.org"]] and "as you see it" in got[0]["text"] and "Not sent" not in got[0]["text"]
    assert "left_out" not in out
    out = asyncio.run(subs.deliver(i, "r", png, 0))       # (the first: the subscriber's own copy, saying who got nothing and why)
    assert got[1]["to"] == ["a@real.example.org"] and "Not sent to: " in got[1]["text"] and "r@real.example.org" in got[1]["text"]
    assert len(out["left_out"]) == 3
    with pytest.raises(ApiError, match="doesn't get"):
        asyncio.run(subs.deliver(i, "r", png, 0, "r@real.example.org"))
    assert len(got) == 2


def test_the_subscriber_without_a_copy_is_told_without_the_data(ws, monkeypatch):
    got = _sent(monkeypatch)
    subs.store_grant("me", "me", "rt")
    subs.store_grant("other", "other", "rt2")
    i = ws(to="b@real.example.org, r@real.example.org")
    assert asyncio.run(subs.for_run(i))["renders"] == ["b@real.example.org"]
    asyncio.run(subs.deliver(i, "r", b"\x89PNG\r\n", 0, "b@real.example.org"))
    (mail, note) = got
    assert mail["to"] == ["b@real.example.org"] and mail["file"] is not None
    assert note["to"] == ["a@real.example.org"] and note["file"] is None and "r@real.example.org" in note["text"] and "not sent to everyone" in note["subject"]
    db.x("update report_subs set recipients=? where pipeline_id=?", json.dumps(["r@real.example.org", "v@real.example.org"]), i)
    with pytest.raises(ApiError, match="nobody gets it"):
        asyncio.run(subs.for_run(i))
    left = asyncio.run(subs.plan("w", "b@real.example.org, v@real.example.org, r@real.example.org", "me"))[1]
    assert [x.split()[0] for x in left] == ["v@real.example.org", "r@real.example.org"]


def test_an_app_snapshot_opens_as_each_recipient(ws, monkeypatch):
    from app import apps
    _sent(monkeypatch)
    subs.store_grant("me", "me", "rt")
    subs.store_grant("other", "other", "rt2")
    monkeypatch.setattr(apps, "get", lambda pid, aid: {"id": aid, "name": "Calls", "code": "import streamlit"})
    tickets = []

    async def ticket(sub, pid, aid):
        tickets.append(sub)
        return f"https://app/{sub}"
    monkeypatch.setattr(apps, "subscriber_ticket", ticket)
    i = asyncio.run(subs.save_app(ME, "w", 3, "a@real.example.org, b@real.example.org, r@real.example.org", "png", "0 7 * * 1"))
    first = asyncio.run(subs.for_run(i))
    assert first["kind"] == "app" and first["renders"] == ["a@real.example.org", "b@real.example.org"] and first["url"] == "https://app/me"
    assert asyncio.run(subs.for_run(i, "b@real.example.org"))["url"] == "https://app/other" and tickets == ["me", "other"]
    assert "r@real.example.org (may not open the workspace's apps" in " ".join(first["left_out"])


def test_member_accounts_say_whose_an_address_is(monkeypatch):
    async def ops():
        return None

    async def roles(user, pid):
        return {"oidc~u1": "viewer", "oidc~u2": "contributor", "oidc~u3": "reader", "oidc~u4": "viewer"}

    async def users(user):
        return [{"id": "oidc~u1", "email": "One@x.example.org"}, {"id": "oidc~u2", "email": "two@x.example.org"}, {"id": "oidc~u3", "email": "two@x.example.org"},
                {"id": "oidc~u4", "email": ""}, {"id": "oidc~u9", "email": "out@x.example.org"}]
    monkeypatch.setattr(mailer.svc, "_ops", ops); monkeypatch.setattr(mailer.svc, "roles", roles)
    monkeypatch.setattr(mailer.svc, "known_users", users)
    mailer._accounts.clear()
    assert asyncio.run(mailer.member_accounts("w")) == {"one@x.example.org": ("u1", "viewer")}     # (a shared address: whose can't be told)
    mailer._accounts.clear()
