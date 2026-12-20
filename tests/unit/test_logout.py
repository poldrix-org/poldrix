"""Logout leaves Keycloak without its own "Do you want to log out?" page: the session's ID token goes along as
id_token_hint, and Keycloak sends the person back to Studio."""
import time
import urllib.parse

from starlette.requests import Request

from app import auth, config, crypto, db


def _request(sid):
    return Request({"type": "http", "method": "GET", "path": "/logout", "headers": [(b"cookie", f"{auth.COOKIE}={sid}".encode())]})


def _query(r):
    return urllib.parse.parse_qs(urllib.parse.urlparse(r.headers["location"]).query)


def test_logout_sends_the_id_token_and_comes_back_to_studio():
    db.init()
    db.x("insert into sessions values (?,?,?,?,?,?,?,?)", "lo-1", "u", "u", "U", crypto.seal("a"), crypto.seal("r"), time.time() + 200, time.time())
    auth._keep_id_token("lo-1", {"id_token": "the-id-token"})
    db.x("insert or replace into session_id_tokens values ('gone', 'x')")      # a session that no longer exists
    q = _query(auth.logout(_request("lo-1")))
    assert q["id_token_hint"] == ["the-id-token"]
    assert q["post_logout_redirect_uri"] == [f"{config.PUBLIC_URL}/"] and q["client_id"] == [config.CLIENT_ID]
    assert not db.q("select 1 from sessions where id='lo-1'")
    assert not db.q("select 1 from session_id_tokens where session_id in ('lo-1', 'gone')")


def test_logout_without_an_id_token_still_signs_out():
    db.init()
    db.x("insert into sessions values (?,?,?,?,?,?,?,?)", "lo-2", "u", "u", "U", crypto.seal("a"), crypto.seal("r"), time.time() + 200, time.time())
    q = _query(auth.logout(_request("lo-2")))
    assert "id_token_hint" not in q and q["post_logout_redirect_uri"] == [f"{config.PUBLIC_URL}/"]
    assert not db.q("select 1 from sessions where id='lo-2'")


def test_logout_can_come_back_to_a_studio_page_and_nowhere_else():
    """The Excel add-in's sign-in has "Sign in as someone else": out of Studio and Keycloak, then back to that page."""
    db.init()
    assert _query(auth.logout(_request("lo-3"), "/excel-addin/connect"))["post_logout_redirect_uri"] == [f"{config.PUBLIC_URL}/excel-addin/connect"]
    for bad in ("//evil.example/x", "/\\evil.example", "https://evil.example/", "/x?y=1", "", "x"):
        assert _query(auth.logout(_request("lo-4"), bad))["post_logout_redirect_uri"] == [f"{config.PUBLIC_URL}/"], bad
