"""A notebook's Keycloak token (JupyterHub's, up to two hours) outliving a disable: Studio's bearer API (api._verify, which
the notebooks, MCP, pipelines' and ML's calls go through) refuses every token issued to a person before they were disabled
or had a role taken away, though it's signed and unexpired; tokens issued after (enabled again) work."""
import asyncio
import time

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException
from starlette.requests import Request

from app import api, auth, config, db, people, tokens
from app.directory import kc

run = asyncio.run
SUB = "00000000-0000-4000-8000-0000000000b1"
_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)


class _Jwks:
    def get_signing_key_from_jwt(self, tok):
        return type("K", (), {"key": _key.public_key()})()


@pytest.fixture(autouse=True)
def signed(monkeypatch):
    monkeypatch.setattr(api, "_jwks", _Jwks())
    db.x("delete from bearer_ended")
    tokens.init()


def _token(iat: float, sub=SUB, azp="jupyterhub") -> str:
    return jwt.encode({"iss": config.ISSUER, "sub": sub, "azp": azp, "iat": int(iat), "exp": int(time.time()) + 7200,
                       "preferred_username": "nia"}, _key, algorithm="RS256")


def _req(tok: str) -> Request:
    return Request({"type": "http", "headers": [(b"authorization", f"Bearer {tok}".encode())]})


def _refused(tok: str) -> bool:
    try:
        api._verify(_req(tok))
    except HTTPException as e:
        assert e.status_code == 401
        return True
    return False


class _R:
    def __init__(self, code, body=None):
        self.status_code, self._body = code, body

    def json(self):
        return self._body


def test_an_admins_disable_ends_the_notebook_token(monkeypatch):
    old = _token(time.time() - 60)
    assert not _refused(old)
    calls = []

    async def kc_(method, path, **kw):
        calls.append((method, path))
        return _R(204)
    monkeypatch.setattr(people, "_kc", kc_)
    run(people.set_enabled(SUB, False))
    assert ("POST", f"/users/{SUB}/logout") in calls
    assert _refused(old)                                            # (signed, two hours to go: refused all the same)
    db.x("update bearer_ended set at=at-30 where sub=?", SUB)       # (half a minute later: enabled again, signed in again)
    assert not _refused(_token(time.time() - 5))                   # (a token issued after the disable works)
    assert _refused(old)
    other = _token(time.time() - 60, sub="00000000-0000-4000-8000-0000000000b2")
    assert not _refused(other)                                      # (nobody else's)


def test_the_directorys_disable_ends_it_even_when_keycloaks_sign_out_fails(monkeypatch):
    old = _token(time.time() - 60)

    async def call(method, path, **kw):
        return _R(500)                                              # (Keycloak's sign-out fails)
    monkeypatch.setattr(kc, "call", call)
    with pytest.raises(kc.ApiError):
        run(kc.revoke(SUB))
    assert _refused(old)


def test_the_mcp_endpoint_refuses_it_too():
    from app import mcp_server
    old = _token(time.time() - 60)
    assert run(mcp_server._authenticate({b"authorization": f"Bearer {old}".encode()})).sub == SUB
    auth.end_bearer_tokens(SUB)
    with pytest.raises(tokens.Invalid):
        run(mcp_server._authenticate({b"authorization": f"Bearer {old}".encode()}))


def test_bearer_ended_compares_the_issue_time():
    now = time.time()
    db.x("insert or replace into bearer_ended values (?,?)", SUB, now)
    assert auth.bearer_ended({"sub": SUB, "iat": int(now) - 1})
    assert auth.bearer_ended({"sub": SUB})                          # (no issue time: as old as can be)
    assert auth.bearer_ended({"sub": SUB, "iat": "x"})
    assert not auth.bearer_ended({"sub": SUB, "iat": int(now) + 1})
    assert not auth.bearer_ended({"sub": "someone-else", "iat": 0})
