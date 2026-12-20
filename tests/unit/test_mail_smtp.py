"""Outgoing mail over SMTP (mailer.py): the settings (config.SMTP_*, with RESEND_API_KEY as a shorthand) and the session."""
import asyncio
import importlib
import smtplib

import pytest

from app import config, mailer
from app.services import ApiError


def _config(monkeypatch, **env):
    for k in ("SMTP_HOST", "SMTP_PORT", "SMTP_SECURITY", "SMTP_USER", "SMTP_PASSWORD", "MAIL_FROM", "RESEND_API_KEY"):
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return importlib.reload(config)


@pytest.fixture(autouse=True)
def _restore_config():
    yield
    importlib.reload(config)


def test_any_smtp_server(monkeypatch):
    c = _config(monkeypatch, SMTP_HOST="mail.acme.example.com", SMTP_USER="u", SMTP_PASSWORD="p", MAIL_FROM="data@acme.example.com")
    assert (c.SMTP_HOST, c.SMTP_PORT, c.SMTP_SECURITY, c.SMTP_USER, c.SMTP_PASSWORD, c.MAIL_FROM) == \
        ("mail.acme.example.com", 587, "starttls", "u", "p", "data@acme.example.com") and c.MAIL_ENABLED
    c = _config(monkeypatch, SMTP_HOST="mail.acme.example.com", SMTP_PORT="465")
    assert c.SMTP_SECURITY == "ssl" and c.SMTP_USER == "" and c.MAIL_FROM == f"noreply@{c.MAIL_DOMAIN}"
    c = _config(monkeypatch, SMTP_HOST="relay.lan", SMTP_PORT="25", SMTP_SECURITY="none")
    assert c.SMTP_SECURITY == "none"


def test_resend_key_alone_is_resends_smtp(monkeypatch):
    c = _config(monkeypatch, RESEND_API_KEY="re_x")
    assert (c.SMTP_HOST, c.SMTP_PORT, c.SMTP_SECURITY, c.SMTP_USER, c.SMTP_PASSWORD) == ("smtp.resend.com", 465, "ssl", "resend", "re_x")
    c = _config(monkeypatch, RESEND_API_KEY="re_x", SMTP_HOST="mail.acme.example.com")     # (a server named wins, without Resend's login)
    assert (c.SMTP_HOST, c.SMTP_PORT, c.SMTP_USER, c.SMTP_PASSWORD) == ("mail.acme.example.com", 587, "", "")


def test_no_server_no_mail(monkeypatch):
    c = _config(monkeypatch)
    assert not c.SMTP_HOST and not c.MAIL_ENABLED and not mailer.enabled()


class FakeSmtp:
    made = []

    def __init__(self, host, port, timeout=None, context=None):
        self.host, self.port, self.calls = host, port, []
        FakeSmtp.made.append(self)

    def starttls(self, context=None):
        self.calls.append("starttls")

    def login(self, u, p):
        self.calls.append(("login", u, p))

    def send_message(self, m):
        if m["To"] == "refuse@acme.example.com":
            raise smtplib.SMTPRecipientsRefused({m["To"]: (550, b"no such user")})
        self.calls.append(("send", m["To"]))

    def quit(self):
        self.calls.append("quit")


def test_one_connection_per_session_and_a_fresh_one_after_a_refusal(monkeypatch):
    FakeSmtp.made = []
    monkeypatch.setattr(smtplib, "SMTP", FakeSmtp)
    monkeypatch.setattr(smtplib, "SMTP_SSL", FakeSmtp)
    for k, v in {"SMTP_HOST": "mail.acme.example.com", "SMTP_PORT": 587, "SMTP_SECURITY": "starttls", "SMTP_USER": "u", "SMTP_PASSWORD": "p"}.items():
        monkeypatch.setattr(config, k, v)

    async def go():
        async with mailer.session() as h:
            await mailer._deliver(h, "a@acme.example.com", "s", "t")
            await mailer._deliver(h, "b@acme.example.com", "s", "t")
            with pytest.raises(ApiError, match="refused"):
                await mailer._deliver(h, "refuse@acme.example.com", "s", "t")
            await mailer._deliver(h, "c@acme.example.com", "s", "t")
    asyncio.run(go())
    first, second = FakeSmtp.made
    assert first.calls == ["starttls", ("login", "u", "p"), ("send", "a@acme.example.com"), ("send", "b@acme.example.com"), "quit"]
    assert second.calls == ["starttls", ("login", "u", "p"), ("send", "c@acme.example.com"), "quit"]


def test_ssl_and_no_login(monkeypatch):
    FakeSmtp.made = []
    ssl_made = []
    monkeypatch.setattr(smtplib, "SMTP", FakeSmtp)
    monkeypatch.setattr(smtplib, "SMTP_SSL", lambda *a, **k: ssl_made.append(a) or FakeSmtp(*a, **k))
    for k, v in {"SMTP_HOST": "smtp.resend.com", "SMTP_PORT": 465, "SMTP_SECURITY": "ssl", "SMTP_USER": "", "SMTP_PASSWORD": ""}.items():
        monkeypatch.setattr(config, k, v)

    async def go():
        async with mailer.session() as h:
            await mailer._deliver(h, "a@acme.example.com", "s", "t")
    asyncio.run(go())
    assert ssl_made == [("smtp.resend.com", 465)] and FakeSmtp.made[0].calls == [("send", "a@acme.example.com"), "quit"]
