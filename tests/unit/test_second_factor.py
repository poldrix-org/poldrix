"""A second factor of the person's own choice (docs/onboarding.md): Studio shows nothing else until they have one, and
starts Keycloak's own setup page for a passkey or an authenticator app."""
import asyncio
import json
import time
import urllib.parse

import pytest
from starlette.requests import Request

from app import auth, crypto, db


def _user(sub="sf-1", groups=()):
    import base64
    import json
    claims = base64.urlsafe_b64encode(json.dumps({"sub": sub, "groups": list(groups)}).encode()).decode().rstrip("=")
    return auth.User(sid="s", sub=sub, username="ann", name="Ann", token=f"x.{claims}.y")


@pytest.fixture
def kinds(monkeypatch):
    db.init()
    db.x("delete from second_factor")
    answer, calls = {"v": set()}, []

    async def second_factors(token):
        calls.append(token)
        return answer["v"]
    monkeypatch.setattr(auth, "second_factors", second_factors)
    return answer, calls


def test_without_a_second_factor_studio_asks_for_one(kinds):
    answer, calls = kinds
    with pytest.raises(auth.SecondFactorRequired):
        asyncio.run(auth.require_second_factor(_user()))
    answer["v"] = {"webauthn"}                                   # a passkey now
    asyncio.run(auth.require_second_factor(_user()))
    n = len(calls)
    asyncio.run(auth.require_second_factor(_user()))             # remembered: not asked again within the hour
    assert len(calls) == n
    db.x("update second_factor set checked_at=?", time.time() - auth.RECHECK - 1)
    answer["v"] = set()                                          # removed it since: asked again, and asked to choose
    with pytest.raises(auth.SecondFactorRequired):
        asyncio.run(auth.require_second_factor(_user()))


def test_when_keycloak_cant_say_only_who_showed_one_before_goes_on(kinds):
    answer, _ = kinds
    answer["v"] = None
    with pytest.raises(auth.SecondFactorUnknown):                  # (never seen with one: not let in on a guess)
        asyncio.run(auth.require_second_factor(_user("sf-2")))
    db.x("insert or replace into second_factor values (?,?)", "sf-2", time.time() - auth.RECHECK - 1)
    asyncio.run(auth.require_second_factor(_user("sf-2")))         # (seen with one today: Keycloak's blip locks nobody out)
    db.x("insert or replace into second_factor values (?,?)", "sf-2", time.time() - auth.UNKNOWN_GRACE - 1)
    with pytest.raises(auth.SecondFactorUnknown):                  # (seen with one long ago: not enough on its own)
        asyncio.run(auth.require_second_factor(_user("sf-2")))


def test_a_page_says_try_again_when_the_check_cant_be_made(kinds, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main
    answer, _ = kinds
    answer["v"] = None
    db.x("insert or replace into sessions values (?,?,?,?,?,?,?,?)", "sf-unk", "sf-9", "ann", "Ann", crypto.seal(_user("sf-9").token),
         crypto.seal("r"), time.time() + 3600, time.time())
    c = TestClient(main.app, base_url="https://testserver", follow_redirects=False)
    c.cookies.set(auth.COOKIE, "sf-unk")
    r = c.get("/")
    assert r.status_code == 503 and "couldn't check your second factor" in r.text


def test_the_test_accounts_are_exempt_on_test_sites_only(kinds, monkeypatch):
    answer, calls = kinds
    monkeypatch.setattr(auth.config, "TEST_SITE", True)
    asyncio.run(auth.require_second_factor(_user("sf-3", groups=["poldrix-test"])))
    assert calls == []
    monkeypatch.setattr(auth.config, "TEST_SITE", False)            # (anywhere else: the group means nothing)
    answer["v"] = {"password", "otp"}
    asyncio.run(auth.require_second_factor(_user("sf-3b", groups=["poldrix-test"])))
    assert calls


def test_the_choice_starts_keycloaks_own_setup_page():
    for method, action in (("passkey", "webauthn-register"), ("app", "CONFIGURE_TOTP")):
        r = auth.second_factor_redirect(method)
        q = urllib.parse.parse_qs(urllib.parse.urlparse(r.headers["location"]).query)
        assert q["kc_action"] == [action] and q["client_id"] == ["studio"]
        assert q["redirect_uri"][0].endswith("/callback")
        assert q["state"][0] in r.headers["set-cookie"]


def test_a_cancelled_setup_comes_back_to_the_choice():
    req = Request({"type": "http", "method": "GET", "path": "/callback",
                   "query_string": b"state=st&kc_action_status=cancelled",
                   "headers": [(b"cookie", f"{auth.STATE_COOKIE}=st|/".encode())]})
    r = asyncio.run(auth.callback(req))
    assert r.headers["location"] == "/second-factor?cancelled=1"


def test_pages_send_people_without_one_to_the_choice(kinds, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, services as svc
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    db.x("insert or replace into sessions values (?,?,?,?,?,?,?,?)", "sf-sid", "sf-4", "ann", "Ann",
         crypto.seal(_user("sf-4").token), crypto.seal("r"), time.time() + 600, time.time())
    with TestClient(main.app) as c:
        c.cookies.set(auth.COOKIE, "sf-sid")
        r = c.get("/workspaces", follow_redirects=False)
        assert r.status_code == 303 and r.headers["location"] == "/second-factor"
        r = c.get("/workspaces", headers={"HX-Request": "true"}, follow_redirects=False)
        assert r.headers.get("HX-Redirect") == "/second-factor"
        r = c.get("/second-factor")
        assert r.status_code == 200 and "A passkey" in r.text and "An authenticator app" in r.text
        r = c.post("/second-factor/start", data={"method": "passkey"}, follow_redirects=False,
                   headers={"Origin": "https://poldrix.test"})
        assert r.status_code == 303 and "kc_action=webauthn-register" in r.headers["location"]
        kinds[0]["v"] = {"otp"}                                      # set up: the choice page sends them home
        r = c.get("/second-factor", follow_redirects=False)
        assert r.status_code == 303 and r.headers["location"] == "/"


# ── recovery codes and a lost second factor ──
def test_recovery_codes_are_offered_after_a_passkey_and_dont_count_as_one(monkeypatch):
    for method, nxt in (("passkey", "/second-factor/recovery"), ("app", "/second-factor/recovery"), ("codes", "/")):
        r = auth.second_factor_redirect(method)
        q = urllib.parse.parse_qs(urllib.parse.urlparse(r.headers["location"]).query)
        assert q["kc_action"] == [auth.SETUP_ACTIONS[method]] and f"|{nxt}\"" in r.headers["set-cookie"]
    assert auth.SETUP_ACTIONS["codes"] == "CONFIGURE_RECOVERY_AUTHN_CODES"

    async def types(token):
        return {"password", "recovery-authn-codes"}
    monkeypatch.setattr(auth, "credential_types", types)
    assert asyncio.run(auth.second_factors("t")) == set()            # codes alone: still asked to choose a passkey or an app


def test_the_offer_page_and_who_skips_it(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, services as svc
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    have = {"v": {"password", "webauthn"}}

    async def types(token):
        return have["v"]

    async def factors(token):
        return have["v"] & set(auth.SECOND_FACTORS)
    monkeypatch.setattr(auth, "credential_types", types)
    monkeypatch.setattr(auth, "second_factors", factors)
    db.init(); db.x("delete from second_factor")
    db.x("insert or replace into sessions values (?,?,?,?,?,?,?,?)", "sf-sid5", "sf-5", "ann", "Ann",
         crypto.seal(_user("sf-5").token), crypto.seal("r"), time.time() + 600, time.time())
    with TestClient(main.app) as c:
        c.cookies.set(auth.COOKIE, "sf-sid5")
        r = c.get("/second-factor/recovery")
        assert r.status_code == 200 and "Make recovery codes" in r.text and 'value="codes"' in r.text
        r = c.post("/second-factor/start", data={"method": "codes"}, follow_redirects=False, headers={"Origin": "https://poldrix.test"})
        assert "kc_action=CONFIGURE_RECOVERY_AUTHN_CODES" in r.headers["location"]
        have["v"] = {"password", "webauthn", "recovery-authn-codes"}       # made them: straight on
        r = c.get("/second-factor/recovery", follow_redirects=False)
        assert r.status_code == 303 and r.headers["location"] == "/"


class _R:
    def __init__(self, code, body=None):
        self.status_code, self.body = code, body

    def json(self):
        return self.body


SUB = "00000000-0000-4000-8000-0000000000a1"


def _kc(monkeypatch, creds, user_status=200):
    from app import people
    calls = []

    async def kc(method, path, **kw):
        calls.append((method, path))
        if method == "GET" and path == f"/users/{SUB}":
            return _R(user_status, {"username": "bo", "email": "bo@example.com"})
        if method == "GET":
            return _R(200, [{"id": f"c{i}", "type": t} for i, t in enumerate(creds)])
        return _R(204)
    monkeypatch.setattr(people, "_kc", kc)
    return calls


def test_a_reset_removes_every_second_factor_and_signs_them_out(monkeypatch):
    from app import people
    db.init()
    db.x("insert or replace into second_factor values (?,?)", SUB, time.time())
    db.x("insert or replace into sessions values (?,?,?,?,?,?,?,?)", "sf-bo", SUB, "bo", "Bo", "x", "y", time.time() + 60, time.time())
    calls = _kc(monkeypatch, ["password", "otp", "webauthn", "recovery-authn-codes", "password-history"])
    db.x("delete from tokens where sub=?", SUB)
    db.x("insert into tokens values (?,?,?,?,?,?,?,?,?,?,?)", "tk1", "h", SUB, "bo", "Bo", "laptop", "r", time.time(), None, time.time() + 9e5, None)
    res = asyncio.run(people.reset_second_factor(SUB))
    assert res == {"username": "bo", "email": "bo@example.com", "removed": ["otp", "recovery-authn-codes", "webauthn"], "count": 3,
                   "tokens_revoked": 1}
    assert not db.q("select 1 from tokens where sub=?", SUB)                       # (a lost device's tokens end too)
    assert auth.bearer_ended({"sub": SUB, "iat": time.time() - 1})                 # (and every token issued until now)
    assert [c for c in calls if c[0] == "DELETE"] == [("DELETE", f"/users/{SUB}/credentials/c{i}") for i in (1, 2, 3)]   # the password stays
    assert ("POST", f"/users/{SUB}/logout") in calls
    assert not db.q("select 1 from second_factor where sub=?", SUB) and not db.q("select 1 from sessions where sub=?", SUB)


def test_studio_cant_reset_a_platform_admin(monkeypatch):
    from app import people
    from app.services import ApiError
    calls = _kc(monkeypatch, ["password", "webauthn"], user_status=403)    # (Keycloak: Studio's account may not see admins)
    with pytest.raises(ApiError, match="reset-2fa"):
        asyncio.run(people.reset_second_factor(SUB))
    assert not [c for c in calls if c[0] != "GET"]
    with pytest.raises(ApiError):
        asyncio.run(people.reset_second_factor("../users"))


def test_the_admin_page_and_mcp_reset_and_log_it(monkeypatch):
    from fastapi.testclient import TestClient
    from mcp.server.mcpserver.exceptions import ToolError
    from app import audit, main, mcp_server as m, people, services as svc
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    audit.init(); db.x("delete from audit")
    _kc(monkeypatch, ["password", "webauthn"])

    async def everyone():
        return [{"sub": SUB, "username": "bo", "email": "bo@example.com", "kind": "creator"}]
    monkeypatch.setattr(people, "people", everyone)
    admin = _user("ad-1", groups=["poldrix-admins"])
    with m.acting_as(admin):
        res = asyncio.run(m.reset_second_factor("Bo@Example.com"))
        assert res["count"] == 1
        with pytest.raises(ToolError, match="reset-2fa"):
            asyncio.run(m.reset_second_factor("nobody"))
    with m.acting_as(_user("u-2")):
        with pytest.raises(ToolError, match="platform admins"):
            asyncio.run(m.reset_second_factor("bo"))
    assert [r["action"] for r in db.q("select action from audit")] == ["Reset the second factor of bo@example.com"]


def test_a_sign_in_updates_lakekeeper_s_name_and_e_mail(monkeypatch):
    """Lakekeeper registers a user at their first sign-in; later sign-ins must update it (a rename, a new e-mail)."""
    import httpx
    seen = []

    def handler(request):
        seen.append((request.method, request.url.path, json.loads(request.content), request.headers["authorization"]))
        return httpx.Response(200, json={})
    real = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: real(transport=httpx.MockTransport(handler)))
    asyncio.run(auth.register_in_lakekeeper("tok-1"))
    assert seen == [("POST", "/management/v1/user", {"update-if-exists": True}, "Bearer tok-1")]
