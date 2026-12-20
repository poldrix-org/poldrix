"""Sign-in and tokens: PKCE and nonce, a fresh sign-in for a token, sign-out as a POST, reserved usernames, the reports
service told of sign-outs, and the Keycloak client settings init.sh makes."""
import asyncio
import base64
import hashlib
import json
import time
import urllib.parse
from pathlib import Path

import pytest
from starlette.requests import Request

from app import auth, config, crypto, db, limits
from support import repo_path



def _jwt(claims: dict) -> str:
    return "x." + base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=") + ".y"


def _req(path="/callback", query="", cookies=None) -> Request:
    headers = [(b"cookie", "; ".join(f"{k}={v}" for k, v in (cookies or {}).items()).encode())] if cookies else []
    return Request({"type": "http", "method": "GET", "path": path, "query_string": query.encode(), "headers": headers})


def _query(r) -> dict:
    return dict(urllib.parse.parse_qsl(urllib.parse.urlparse(r.headers["location"]).query))


def test_every_studio_sign_in_carries_pkce_and_a_nonce():
    for r in (auth.login_redirect(_req("/login")), auth.token_redirect(_req("/tokens"), "t", 90),
              auth.consent_redirect("/"), auth.second_factor_redirect("passkey")):
        q = _query(r)
        verifier = auth._derived("pkce", q["state"])
        want = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
        assert q["code_challenge"] == want and q["code_challenge_method"] == "S256" and q["nonce"] == auth._derived("nonce", q["state"])
    assert auth._derived("pkce", "a") != auth._derived("pkce", "b") and len(auth._derived("pkce", "a")) >= 43


def test_a_new_token_asks_keycloak_for_a_sign_in_within_a_day():
    assert _query(auth.token_redirect(_req("/tokens"), "t", 90))["max_age"] == str(auth.TOKEN_SIGN_IN_AGE)


def test_the_code_is_redeemed_with_its_verifier_and_the_nonce_checked(monkeypatch):
    from app.services import ApiError
    sent = {}

    class _H:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def post(self, url, data):
            sent.update(data)
            return type("R", (), {"raise_for_status": lambda s: None, "json": lambda s: tok})()
    monkeypatch.setattr(auth.httpx, "AsyncClient", lambda *a, **k: _H())
    tok = {"access_token": _jwt({"sub": "a"}), "id_token": _jwt({"nonce": auth._derived("nonce", "st")})}
    assert asyncio.run(auth._exchange(_req(query="code=c&state=st"), "st")) == tok
    assert sent["code_verifier"] == auth._derived("pkce", "st")
    for tok in ({"access_token": _jwt({"sub": "a"}), "id_token": _jwt({"nonce": "someone-elses"})},
                {"access_token": _jwt({"sub": "a"})}):                       # (no ID token: no nonce to check, refused)
        with pytest.raises(ApiError, match="didn't come back"):
            asyncio.run(auth._exchange(_req(query="code=c&state=st"), "st"))


def test_a_token_is_made_only_in_the_session_and_for_the_person_who_asked(monkeypatch):
    from app import tokens
    from app.services import ApiError
    made = []
    monkeypatch.setattr(tokens, "create", lambda tok, label, days: made.append(tok) or "tid")
    me = {"sid": "s-ann"}

    async def current(request):
        return auth.User(sid=me["sid"], sub="ann", username="ann", name="Ann", token=_jwt({"sub": "ann"}))
    monkeypatch.setattr(auth, "current_user", current)
    who = {"sub": "ann", "auth_time": time.time()}

    async def exchange(request, state):
        return {"access_token": _jwt(who), "refresh_token": "r", "expires_in": 60}
    monkeypatch.setattr(auth, "_exchange", exchange)
    state = _query(auth.token_redirect(_req("/tokens"), "t", 90, sid="s-ann"))["state"]

    def run():
        return asyncio.run(auth._token_callback(_req(query=f"code=c&state={state}"), state, "90", "dA=="))
    who["sub"] = "bob"                                           # (another account signed in at Keycloak meanwhile)
    with pytest.raises(ApiError, match="no token was made"):
        run()
    who.update(sub="ann", auth_time=time.time() - 3 * 86400)     # (Keycloak didn't ask for a fresh sign-in)
    with pytest.raises(ApiError, match="fresh sign-in"):
        run()
    me["sid"] = "s-other"                                        # (finished in another Studio session, same person)
    who["auth_time"] = time.time()
    with pytest.raises(ApiError, match="another session"):
        run()
    assert made == []
    me["sid"] = "s-ann"
    run()
    assert len(made) == 1

    async def gone(request):
        raise auth.LoginRequired()
    monkeypatch.setattr(auth, "current_user", gone)              # (the Studio session ended before the callback)
    with pytest.raises(auth.LoginRequired):
        run()


def test_making_a_token_needs_a_sign_in_within_a_day():
    db.init()
    old = auth.User(sid="old-s", sub="ann", username="ann", name="Ann", token=_jwt({"sub": "ann", "auth_time": time.time() - 2 * 86400}))
    db.x("delete from sessions where id=?", "old-s")
    db.x("insert into sessions values (?,?,?,?,?,?,?,?)", "old-s", "ann", "ann", "Ann", "x", "y", time.time() + 60, time.time() - 3 * 86400)
    with pytest.raises(auth.StepUpRequired):
        auth.require_recent_auth(old, auth.TOKEN_SIGN_IN_AGE)
    # (a source-text guard: both places that make a token, /tokens and Excel's connect, ask for that recent sign-in)
    src = (Path(auth.__file__).parent / "web" / "signin.py").read_text() + (Path(auth.__file__).parent / "addin.py").read_text()
    assert src.count("require_recent_auth(user, auth.TOKEN_SIGN_IN_AGE)") == 2


def test_signing_out_is_a_post_and_a_plain_visit_only_asks(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main
    db.init()
    db.x("insert or replace into sessions values (?,?,?,?,?,?,?,?)", "lo-1", "ann", "ann", "Ann", "x", "y", time.time() + 60, time.time())
    c = TestClient(main.app, base_url="https://testserver", follow_redirects=False)
    c.cookies.set(auth.COOKIE, "lo-1")
    r = c.get("/logout")
    assert r.status_code == 200 and 'method="post"' in r.text and db.q("select 1 from sessions where id='lo-1'")
    assert c.post("/logout", headers={"Origin": "https://evil.example"}).status_code == 403          # (the Guard)
    assert db.q("select 1 from sessions where id='lo-1'")
    r = c.post("/logout", headers={"Origin": config.PUBLIC_URL})
    assert r.status_code in (302, 303, 307) and not db.q("select 1 from sessions where id='lo-1'")


def test_scim_bodies_are_cut_off_at_a_megabyte_while_they_arrive():
    assert limits.limit_for("/scim/v2/Users") == limits.MB and limits.limit_for("/scim/v2/Groups/x") == limits.MB


def test_the_platforms_usernames_are_reserved():
    from app import directory
    assert directory.reserved_username("poldrix-ws-0123456789ab") and directory.reserved_username(" Service-Account-x")
    assert not directory.reserved_username("ann@example.com") and not directory.reserved_username("poldrixfan")


def test_the_directory_never_makes_an_account_with_a_reserved_name(monkeypatch):
    from app.directory import kc
    calls = []

    async def call(*a, **k):
        calls.append(a)
    monkeypatch.setattr(kc, "call", call)
    got = asyncio.run(kc.make({"username": "poldrix-ws-0123456789ab", "email": "", "given": "", "family": "", "ext_id": "e1"}, False))
    assert got[0] == "clash" and "keeps for its own" in got[1] and calls == []


def test_disabling_or_signing_out_tells_the_reports_service(monkeypatch):
    from app import people, reports, tokens
    db.init()
    tokens.init()
    monkeypatch.setattr(config, "SUPERSET_SYNC_SECRET", "s")
    sent = []

    async def sync(payload):
        sent.append(payload)
        return True
    monkeypatch.setattr(reports, "_sync", sync)

    class _R:
        status_code = 204
    async def kc(*a, **k):
        return _R()
    async def mine(sub, what):
        return None
    monkeypatch.setattr(people, "_kc", kc)
    monkeypatch.setattr(people, "_not_directorys", mine)
    sub = "00000000-0000-4000-8000-0000000000a1"
    asyncio.run(people.set_enabled(sub, False))
    asyncio.run(people.set_enabled(sub, True))
    assert sent == [{"sign_out": [{"sub": sub, "disable": True}]}, {"enable": [sub]}]


def test_a_sign_out_superset_missed_is_sent_again(monkeypatch):
    from app import reports
    db.init()
    monkeypatch.setattr(config, "SUPERSET_SYNC_SECRET", "s")
    up = {"v": False}
    sent = []

    async def sync(payload):
        sent.append(payload)
        return up["v"]
    monkeypatch.setattr(reports, "_sync", sync)
    reports._pending_table(); db.x("delete from superset_pending")
    assert asyncio.run(reports.sign_out("p-2", disabled=True)) is False
    assert asyncio.run(reports.retry_pending()) == 0 and db.q("select what from superset_pending")[0]["what"] == "disable"
    up["v"] = True
    assert asyncio.run(reports.retry_pending()) == 1 and not db.q("select 1 from superset_pending")
    assert sent[-1] == {"sign_out": [{"sub": "p-2", "disable": True}]}


def test_superset_asks_studio_whether_a_bearer_still_stands(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main
    db.init()
    monkeypatch.setattr(config, "SUPERSET_SYNC_SECRET", "sync-s")
    c = TestClient(main.app, base_url="http://studio:8000")
    h = {"Authorization": "Bearer sync-s"}
    db.x("delete from bearer_ended where sub='p-3'")
    assert c.get("/api/v1/internal/superset/bearer", params={"sub": "p-3", "iat": time.time()}, headers=h).json() == {"ok": True}
    auth.end_bearer_tokens("p-3")
    assert c.get("/api/v1/internal/superset/bearer", params={"sub": "p-3", "iat": time.time() - 5}, headers=h).json() == {"ok": False}
    assert c.get("/api/v1/internal/superset/bearer", params={"sub": "p-3"}, headers={"Authorization": "Bearer nope"}).status_code in (401, 403)


def _deploy(name: str) -> str:
    return repo_path(f"deploy/{name}").read_text()


def test_keycloak_client_settings():
    init = _deploy("init.sh")
    assert "for cid in jupyterhub superset openmetadata lakekeeper trino oauth2-proxy; do" in init   # (storage: the 2FA flow)
    assert '"oauth2.device.authorization.grant.enabled": "false"' in init                         # (existing installs too)
    assert '"pkce.code.challenge.method": "S256"' in init.split('clientId: "studio"')[1].split("ensure_client studio")[0]   # (required)
    directory_idp = init.split("put_idp directory")[1].split("')\"")[0]
    assert 'passMaxAge: "true"' in directory_idp
    realm = json.loads(_deploy("keycloak-realm.json").replace("${DOMAIN}", "example.org"))
    lk = next(c for c in realm["clients"] if c["clientId"] == "lakekeeper")
    assert lk["attributes"]["oauth2.device.authorization.grant.enabled"] == "false"
