import asyncio
import time

import pytest
import trino

from app import auth, crypto, db, services as svc
from app.auth import User
from app.services import ApiError


@pytest.fixture
def session(monkeypatch):
    db.init()
    db.x("delete from sessions")
    db.x("insert into sessions values (?,?,?,?,?,?,?,?)", "sid", "u", "u", "U", crypto.seal("old"), crypto.seal("r"), time.time() + 200, time.time())

    async def refresh(sid, s):
        s["access_token"] = "new"
        db.x("update sessions set access_token=? where id=?", crypto.seal("new"), sid)
    monkeypatch.setattr(auth, "_refresh", refresh)
    used = []

    def run(token, q, c, s, limit):
        used.append(token)
        if token == "old":
            raise trino.exceptions.HttpError("error 401: b'Invalid credentials'")
        return ["a"], [[1]]
    monkeypatch.setattr(svc, "_run_sql", run)
    return used


def user(token="old", sid="sid"):
    return User(sid=sid, sub="u", username="u", name="", token=token)


def test_a_refused_token_is_renewed_once(session, monkeypatch):
    assert asyncio.run(svc.run_sql(user(), "SELECT 1")) == (["a"], [[1]])
    assert session == ["old", "new"]
    session.clear()
    assert asyncio.run(svc.run_sql(user(), "SELECT 1"))[1] == [[1]] and session == ["old", "new"]     # renewed by another request


def test_no_session_or_keycloak_refuses(session, monkeypatch):
    with pytest.raises(ApiError, match="sign in again"):
        asyncio.run(svc.run_sql(user(sid=""), "SELECT 1"))

    async def no(sid, s):
        raise auth.LoginRequired()
    monkeypatch.setattr(auth, "_refresh", no)
    with pytest.raises(ApiError, match="sign in again"):
        asyncio.run(svc.run_sql(user(), "SELECT 1"))
    assert "sign in again" in svc.engine_down(trino.exceptions.HttpError("error 401: b'x'"))
    assert "restarting" in svc.engine_down(trino.exceptions.HttpError("error 502"))


def _jwt(exp: float) -> str:
    import base64
    import json
    part = base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode()).decode().rstrip("=")
    return f"h.{part}.s"


def test_a_token_about_to_run_out_is_renewed_first(session, monkeypatch):
    """A long call (a hand-over, a schema move) outlives a five-minute access token: renewed before it's used, and the
    user carries the new one on."""
    old = _jwt(time.time() + 10)
    db.x("update sessions set access_token=? where id='sid'", crypto.seal(old))
    u = user(token=old)
    assert asyncio.run(svc.run_sql(u, "SELECT 1"))[1] == [[1]] and session == ["new"] and u.token == "new"


def test_a_personal_access_token_is_renewed_too(session, monkeypatch):
    from app import tokens
    asked = []

    async def renewed(tid, refused):
        asked.append((tid, refused))
        return "new"
    monkeypatch.setattr(tokens, "renewed", renewed)
    u = User(sid="", sub="u", username="u", name="", token="old", pat="t1")
    assert asyncio.run(svc.run_sql(u, "SELECT 1"))[1] == [[1]] and asked == [("t1", "old")] and u.token == "new"
