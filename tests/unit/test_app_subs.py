"""An app's subscription session is the subscriber's, through their permission; nothing else may claim that kind of session."""
import asyncio

from app import apps


def test_a_subscriber_ticket_needs_their_permission(monkeypatch):
    from app import subs
    monkeypatch.setattr(subs, "granted", lambda sub: False)
    try:
        asyncio.run(apps.subscriber_ticket("someone", "p", 1))
        raise AssertionError("no permission: no ticket")
    except apps.ApiError as e:
        assert "withdrew" in str(e)


def test_a_subscriber_session_is_only_ever_that_subscriber(monkeypatch):
    import base64
    import json
    from app import subs

    def tok(sub):
        body = base64.urlsafe_b64encode(json.dumps({"sub": sub, "preferred_username": sub}).encode()).decode().rstrip("=")
        return f"x.{body}.y"

    async def token_of(sub):
        return tok("someone-else")                         # (a token that isn't theirs: refused)

    async def role(user, pid):
        return "viewer"
    monkeypatch.setattr(subs, "token_of", token_of)
    monkeypatch.setattr(apps, "_role", role)
    apps._seen.clear()
    assert asyncio.run(apps._viewer(apps.SUBSCRIBER + "alice", "p")) is None

    async def token_ok(sub):
        return tok(sub)
    monkeypatch.setattr(subs, "token_of", token_ok)
    apps._seen.clear()
    u = asyncio.run(apps._viewer(apps.SUBSCRIBER + "alice", "p"))
    assert u is not None and u.sub == "alice" and u.username == "alice"
