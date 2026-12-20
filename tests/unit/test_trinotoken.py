"""Trino's Lakekeeper token from Studio's cache (trinotoken.py): only Trino's own client gets it, Keycloak is asked
once while the token lasts, and SQL endpoints made before are moved once."""
import asyncio
import base64

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import config, trinotoken


def _client(monkeypatch, answers):
    calls = []

    async def fake_keycloak(scope):
        calls.append(scope)
        return answers.pop(0) if answers else (200, {"access_token": f"tok{len(calls)}", "token_type": "Bearer", "expires_in": 300})
    monkeypatch.setattr(trinotoken, "_keycloak", fake_keycloak)
    monkeypatch.setattr(trinotoken, "_cache", {})
    app = FastAPI()
    app.include_router(trinotoken.router)
    return TestClient(app), calls


def _form(secret=None, **extra):
    return {"grant_type": "client_credentials", "client_id": "trino",
            "client_secret": config.TRINO_CLIENT_SECRET if secret is None else secret, "scope": "openid", **extra}


def test_only_trinos_own_client_and_secret_get_a_token(monkeypatch):
    c, calls = _client(monkeypatch, [])
    assert c.post(trinotoken.PATH, data=_form(secret="wrong")).status_code == 401
    assert c.post(trinotoken.PATH, data={**_form(), "client_id": "studio"}).status_code == 401
    assert c.post(trinotoken.PATH, data={**_form(), "client_secret": ""}).status_code == 401
    assert c.post(trinotoken.PATH, data={**_form(), "grant_type": "password"}).status_code == 400
    assert calls == []                               # (Keycloak never asked for a refused request)
    r = c.post(trinotoken.PATH, data=_form())
    assert r.status_code == 200 and r.json()["access_token"] == "tok1" and r.json()["token_type"] == "Bearer"
    assert r.headers["cache-control"] == "no-store"


def test_basic_authentication_works_too(monkeypatch):
    c, _ = _client(monkeypatch, [])
    basic = base64.b64encode(f"trino:{config.TRINO_CLIENT_SECRET}".encode()).decode()
    r = c.post(trinotoken.PATH, data={"grant_type": "client_credentials", "scope": "openid"}, headers={"Authorization": f"Basic {basic}"})
    assert r.status_code == 200
    bad = base64.b64encode(b"trino:nope").decode()
    assert c.post(trinotoken.PATH, data={"grant_type": "client_credentials"}, headers={"Authorization": f"Basic {bad}"}).status_code == 401


def test_keycloak_is_asked_once_while_the_token_lasts(monkeypatch):
    c, calls = _client(monkeypatch, [])
    tokens = {c.post(trinotoken.PATH, data=_form()).json()["access_token"] for _ in range(50)}
    assert tokens == {"tok1"} and calls == ["openid"]
    left = c.post(trinotoken.PATH, data=_form()).json()["expires_in"]
    assert 1 <= left <= 300                          # (what's left of it, so Trino renews it in time)


def test_a_token_about_to_expire_is_renewed_first(monkeypatch):
    c, calls = _client(monkeypatch, [(200, {"access_token": "short", "token_type": "Bearer", "expires_in": 30})])
    assert c.post(trinotoken.PATH, data=_form()).json()["access_token"] == "short"
    assert c.post(trinotoken.PATH, data=_form()).json()["access_token"] == "tok2"     # (30 s left is under the margin)
    assert len(calls) == 2


def test_keycloak_refusing_is_passed_on_and_not_cached(monkeypatch):
    c, calls = _client(monkeypatch, [(401, {"error": "unauthorized_client", "error_description": "Invalid client secret", "extra": "x"})])
    r = c.post(trinotoken.PATH, data=_form())
    assert r.status_code == 401 and r.json() == {"error": "unauthorized_client", "error_description": "Invalid client secret"}
    assert c.post(trinotoken.PATH, data=_form()).json()["access_token"] == "tok2"
    assert len(calls) == 2


def test_requests_at_once_ask_keycloak_once(monkeypatch):
    calls = []

    async def slow_keycloak(scope):
        calls.append(scope)
        await asyncio.sleep(0.05)
        return 200, {"access_token": "one", "token_type": "Bearer", "expires_in": 300}
    monkeypatch.setattr(trinotoken, "_keycloak", slow_keycloak)
    monkeypatch.setattr(trinotoken, "_cache", {})
    monkeypatch.setattr(trinotoken, "_lock", asyncio.Lock())

    class Req:
        headers = {}

        async def form(self):
            return _form()

    async def many():
        return await asyncio.gather(*(trinotoken.token(Req()) for _ in range(20)))
    answers = asyncio.run(many())
    assert all(a.status_code == 200 for a in answers) and calls == ["openid"]


def test_a_new_sql_endpoint_takes_its_token_from_the_cache():
    import inspect
    src = inspect.getsource(__import__("app.services", fromlist=["x"]).create_sql_endpoint)
    assert '"iceberg.rest-catalog.oauth2.server-uri": trinotoken.URI' in src
    assert trinotoken.URI.startswith("http://studio:8000/api/v1/internal/")         # (inside the stack: Traefik doesn't route it)
