"""The test directory (images/directory-sim/sim.py): it refuses to start outside a test site; its sign-in (OIDC, a
password form, PKCE) and its SCIM push, here straight into Studio's own SCIM endpoint and so into the directory's copy."""
import base64
import hashlib
import importlib.util
import sys
import urllib.parse
from pathlib import Path

import jwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import config, db, directory
from app.directory import link, scim
from support import repo_path

SIM = repo_path("images/directory-sim/sim.py")
REDIRECT = "https://auth.t.test/realms/poldrix/broker/directory/endpoint"


def _load(name="directory_sim"):
    spec = importlib.util.spec_from_file_location(name, SIM)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_refuses_to_start_outside_a_test_site(monkeypatch):
    monkeypatch.delenv("POLDRIX_TEST_SITE", raising=False)
    with pytest.raises(SystemExit) as e:
        _load("directory_sim_refused")
    assert "test installation" in str(e.value) and "--test-site" in str(e.value)
    for v in ("0", "yes", "true", ""):
        monkeypatch.setenv("POLDRIX_TEST_SITE", v)
        with pytest.raises(SystemExit):
            _load("directory_sim_refused")


def test_studio_refuses_the_simulator_outside_a_test_site():
    import os
    import subprocess
    env = {**os.environ, "DIRECTORY_SOURCE": "sim", "POLDRIX_TEST_SITE": ""}
    r = subprocess.run([sys.executable, "-c", "import app.config"], env=env, capture_output=True, text=True, cwd=str(Path(config.__file__).parents[1]), timeout=60)
    assert r.returncode != 0 and "test sites only" in r.stderr


@pytest.fixture
def sim(monkeypatch, tmp_path):
    for k, v in {"POLDRIX_TEST_SITE": "1", "DOMAIN": "t.test", "DIRECTORY_SIM_DB": str(tmp_path / "d.db"),
                 "DIRECTORY_SIM_ADMIN_TOKEN": "admin-tok", "DIRECTORY_SIM_SCIM_TOKEN": "scim-tok",
                 "DIRECTORY_OIDC_CLIENT_ID": "poldrix", "DIRECTORY_OIDC_CLIENT_SECRET": "cs"}.items():
        monkeypatch.setenv(k, v)
    m = _load()
    m.init()
    # Studio: a test site whose source is the simulator, its SCIM token the one in .env
    directory.init()
    with db.conn() as c:
        for t in ("dir_people", "dir_roles", "dir_groups", "dir_members", "dir_scim", "dir_clashes"):
            c.execute(f"delete from {t}")
    monkeypatch.setattr(scim, "PUSHED", True)
    monkeypatch.setattr(config, "SIM_SCIM_TOKEN", "scim-tok")
    scim._hits.clear()
    studio = FastAPI()
    studio.include_router(scim.router)
    m.CLIENT = TestClient(studio, base_url="http://testserver/scim/v2")
    api = TestClient(m.app, headers={"Authorization": "Bearer admin-tok"})
    api.m = m
    return api


def _copy(username):
    rows = db.q("select * from dir_people where username=?", username)
    return rows[0] if rows else None


def test_changes_reach_studio_at_once(sim):
    assert sim.get("/api/people", headers={"Authorization": "Bearer nope"}).status_code == 401
    r = sim.post("/api/people", json={"username": "elena", "email": "Elena@Corp.test", "given": "Elena", "family": "Ruiz",
                                      "creator": True, "groups": ["Sales"]}).json()
    assert r["push"]["error"] == "" and r["password"]                        # (made here: answered once)
    p = _copy("elena")
    assert p["ext_id"] == r["id"] and p["email"] == "elena@corp.test" and p["enabled"] == 1
    assert db.q("select creator from dir_roles where person_id=?", p["id"])[0]["creator"] == 1
    assert directory.copy()["members"] == {db.q("select id from dir_groups where name='Sales'")[0]["id"]: {r["id"]}}
    # nested: Sales is in Leads, and Leads are admins: Elena is an admin through it
    sim.post("/api/groups", json={"name": "Leads", "members": ["Sales"], "admin": True})
    assert db.q("select admin from dir_roles where person_id=?", p["id"])[0]["admin"] == 1
    leads = db.q("select id from dir_groups where name='Leads'")[0]["id"]
    assert directory.copy()["members"][leads] == {r["id"]}
    # disabled, then removed from Sales, then deleted
    sim.patch("/api/people/elena", json={"enabled": False})
    assert _copy("elena")["enabled"] == 0
    sim.patch("/api/groups/Sales", json={"remove": ["elena"]})
    assert directory.copy()["members"].get(leads, set()) == set()
    assert sim.delete("/api/people/elena").json()["push"]["error"] == ""
    assert _copy("elena")["deleted"] == 1                                     # (Studio: disabled, never deleted)
    assert sim.post("/api/people", json={"username": "Leads"}).status_code == 400


def test_everything_again_finds_what_studio_has(sim):
    r = sim.post("/api/people", json={"username": "ben", "password": "pw-ben-1"}).json()
    assert "password" not in r                                                # (given, not made: not echoed)
    with sim.m.conn() as c:
        c.execute("delete from pushed")                                        # (a lost volume: nothing known pushed)
    res = sim.post("/api/resync").json()
    assert res["error"] == "" and res["pushed"] == 1
    assert db.q("select count(*) n from dir_people where username='ben'")[0]["n"] == 1   # (found by externalId: no copy)


def test_push_failure_is_said_and_caught_up(sim, monkeypatch):
    monkeypatch.setattr(config, "SIM_SCIM_TOKEN", "another")
    r = sim.post("/api/people", json={"username": "cleo"}).json()
    assert "Studio didn't take the push" in r["push"]["error"] and _copy("cleo") is None
    monkeypatch.setattr(config, "SIM_SCIM_TOKEN", "scim-tok")
    sim.post("/api/people", json={"username": "dan"})
    assert _copy("cleo") and _copy("dan")                                     # (the next change pushes what was left)


def test_import_the_export(sim):
    export = link.people_of({"s1": {"id": "s1", "username": "ann", "email": "ann@x.test", "enabled": True, "firstName": "Ann"},
                             "s2": {"id": "s2", "username": "bo", "email": "bo@x.test", "enabled": False}},
                            {"poldrix-admins": {"s1"}}, {"Finance": {"s1", "s2"}})
    r = sim.post("/api/import", json=export).json()
    assert set(r["passwords"]) == {"ann", "bo"} and r["push"]["error"] == ""
    assert _copy("bo")["enabled"] == 0 and db.q("select admin from dir_roles join dir_people on id=person_id where username='ann'")[0]["admin"] == 1
    again = sim.post("/api/import", json=export).json()
    assert again["passwords"] == {} and set(again["updated"]) == {"ann", "bo"}   # (passwords kept: imported twice, same people)
    people = {p["username"]: p for p in sim.get("/api/people").json()}
    assert people["ann"]["groups"] == ["Finance"] and people["ann"]["roles"] == ["admin"]


def _signin(sim, username, password, verifier="v" * 50):
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    q = {"client_id": "poldrix", "redirect_uri": REDIRECT, "response_type": "code", "state": "st", "nonce": "n1",
         "code_challenge": challenge, "code_challenge_method": "S256", "scope": "openid"}
    page = sim.get("/authorize", params=q)
    assert page.status_code == 200 and "Test directory" in page.text and 'type="password"' in page.text
    return sim.post("/authorize", data={**q, "username": username, "password": password}, follow_redirects=False)


def test_sign_in(sim):
    sim.post("/api/people", json={"username": "fay", "password": "right-one", "given": "Fay", "admin": True})
    fay = next(p for p in sim.get("/api/people").json() if p["username"] == "fay")
    assert _signin(sim, "fay", "wrong").status_code == 401
    r = _signin(sim, "fay", "right-one")
    assert r.status_code == 302 and r.headers["location"].startswith(REDIRECT + "?")
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(r.headers["location"]).query))
    assert q["state"] == "st"
    form = {"grant_type": "authorization_code", "code": q["code"], "redirect_uri": REDIRECT, "client_id": "poldrix"}
    assert sim.post("/token", data={**form, "client_secret": "wrong", "code_verifier": "v" * 50}).status_code == 401
    bad = sim.post("/token", data={**form, "client_secret": "cs", "code_verifier": "w" * 50})
    assert bad.json()["error"] == "invalid_grant"
    r = _signin(sim, "fay", "right-one")
    code = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(r.headers["location"]).query))["code"]
    tok = sim.post("/token", data={**form, "code": code, "client_secret": "cs", "code_verifier": "v" * 50}).json()
    jwk = sim.get("/jwks").json()["keys"][0]                                  # (the keys as Keycloak reads them)
    claims = jwt.decode(tok["id_token"], jwt.PyJWK(jwk).key, algorithms=["RS256"], audience="poldrix", issuer="https://directory.t.test")
    assert claims["sub"] == fay["id"] and claims["preferred_username"] == "fay" and claims["roles"] == ["Poldrix.Admin"]
    assert claims["nonce"] == "n1"
    assert sim.get("/userinfo", headers={"Authorization": f"Bearer {tok['access_token']}"}).json()["sub"] == fay["id"]
    # the code works once; disabled people don't sign in
    assert sim.post("/token", data={**form, "code": code, "client_secret": "cs", "code_verifier": "v" * 50}).json()["error"] == "invalid_grant"
    sim.patch("/api/people/fay", json={"enabled": False})
    assert "disabled" in _signin(sim, "fay", "right-one").text
    disc = sim.get("/.well-known/openid-configuration").json()
    assert disc["issuer"] == "https://directory.t.test" and disc["token_endpoint"].endswith("/token")


def test_sign_in_only_returns_to_this_platform(sim):
    r = sim.get("/authorize", params={"client_id": "poldrix", "redirect_uri": "https://evil.test/cb", "response_type": "code"})
    assert r.status_code == 400 and "refused" in r.text
    assert sim.get("/logout", params={"post_logout_redirect_uri": "https://evil.test/"}, follow_redirects=False).status_code == 200


def test_admin_page_needs_the_gate_and_its_form_token(sim):
    assert sim.get("/admin").status_code == 403                                  # (no X-Auth-Request-User: not through Traefik's gate)
    h = {"X-Auth-Request-User": "ad", "Origin": "https://directory.t.test", "Sec-Fetch-Site": "same-origin"}
    page = sim.get("/admin", headers=h)
    assert page.status_code == 200 and "Test directory" in page.text
    assert sim.post("/admin/people/add", headers=h, data={"username": "gus", "csrf": "nope"}).status_code == 403
    t = sim.m._csrf("ad")
    # the form token isn't anything the signing key gives (the old scheme: its first 64 bytes, a few prefixes only)
    import hmac as hmac_
    old = hmac_.new(sim.m._setting("key").encode()[:64], b"ad", "sha256").hexdigest()[:32]
    assert sim.post("/admin/people/add", headers=h, data={"username": "gus", "csrf": old}).status_code == 403
    # a post from another site, or one that says nothing about where it comes from: refused, even with the token
    for bad in ({"Origin": "https://evil.test"}, {"Sec-Fetch-Site": "cross-site"}, {"Sec-Fetch-Site": "same-site"}, {}):
        hh = {"X-Auth-Request-User": "ad", **bad}
        assert sim.post("/admin/people/add", headers=hh, data={"username": "gus", "csrf": t}).status_code == 403, bad
    assert _copy("gus") is None
    r = sim.post("/admin/people/add", headers=h, data={"username": "gus", "csrf": t}, follow_redirects=False)
    # the new password is never in the address: a one-time note, for the admin who made the change only
    assert r.status_code == 303 and "password" not in r.headers["location"].lower() and _copy("gus")
    other = sim.get(r.headers["location"], headers={**h, "X-Auth-Request-User": "someone-else"})
    assert "shown this once" not in other.text
    first = sim.get(r.headers["location"], headers=h)
    assert "shown this once" in first.text
    assert "shown this once" not in sim.get(r.headers["location"], headers=h).text     # (once)


def test_codes_failures_and_notes_are_bounded(sim, monkeypatch):
    m = sim.m
    monkeypatch.setattr(m, "CAP", 50)
    m.FAILS.clear()
    for i in range(200):                                                       # (a flood of wrong usernames)
        m._failed(f"nobody{i}")
    assert len(m.FAILS) == 50 and "nobody199" in m.FAILS
    m.FAILS["old"] = [0.0]
    m._failed("x")
    assert "old" not in m.FAILS                                               # (ten minutes old: gone)
    m.CODES.clear()
    m.CODES.update({f"c{i}": {"at": 0.0} for i in range(10)})
    sim.post("/api/people", json={"username": "hal", "password": "right-one"})
    _signin(sim, "hal", "right-one")
    assert len(m.CODES) == 1                                                   # (unused codes over two minutes old: gone)
    m.NOTES.update({f"n{i}": {"who": "ad", "note": "x", "err": "", "at": 0.0} for i in range(10)})
    m._back("ad", None, "hello")
    assert len(m.NOTES) == 1


def test_changes_pushes_and_passwords_run_off_the_event_loop(sim, monkeypatch):
    import asyncio
    seen = []

    def where():
        try:
            asyncio.get_running_loop()
            return "event loop"
        except RuntimeError:
            return "worker thread"
    real_change, real_check = sim.m.change, sim.m.check_password
    monkeypatch.setattr(sim.m, "change", lambda fn, *a: seen.append(("change", where())) or real_change(fn, *a))
    monkeypatch.setattr(sim.m, "check_password", lambda *a: seen.append(("password", where())) or real_check(*a))
    sim.post("/api/people", json={"username": "ida", "password": "right-one"})
    sim.patch("/api/people/ida", json={"given": "Ida"})
    sim.delete("/api/people/ida")
    h = {"X-Auth-Request-User": "ad", "Origin": "https://directory.t.test"}
    sim.post("/admin/groups/new", headers=h, data={"name": "Ops", "csrf": sim.m._csrf("ad")})
    sim.post("/api/people", json={"username": "joe", "password": "right-one"})
    _signin(sim, "joe", "right-one")
    assert seen and all(w == "worker thread" for _, w in seen), seen
    assert {k for k, _ in seen} == {"change", "password"}


def test_admin_pages_for_people_and_groups(sim):
    """People and Groups tabs, a page for each: edit a person (a username too), their groups, a group's members and
    everyone in it through its groups; delete asks on the page first; changes go back only to this page's own addresses."""
    h = {"X-Auth-Request-User": "ad", "Origin": "https://directory.t.test", "Sec-Fetch-Site": "same-origin"}
    t = sim.m._csrf("ad")
    ann = sim.post("/api/people", json={"username": "ann", "given": "Ann", "family": "Lee", "email": "ann@t.test"}).json()
    sim.post("/api/groups", json={"name": "Sales", "members": ["ann"]})
    sim.post("/api/groups", json={"name": "Leads", "members": ["Sales"], "admin": True})
    lst = sim.get("/admin?tab=people&q=lee", headers=h).text
    assert "Ann Lee" in lst and f"/admin/people/{ann['id']}" in lst and "Admin" in lst          # (admin through Leads)
    assert "Nobody matches" in sim.get("/admin?tab=people&q=zzz", headers=h).text
    groups = {g["name"]: g for g in sim.get("/api/groups").json()}
    page = sim.get(f"/admin/groups/{groups['Leads']['id']}", headers=h).text
    assert "Everyone in it (1)" in page and "through Sales" in page and "Ann Lee" in page
    me = sim.get(f"/admin/people/{ann['id']}", headers=h).text
    assert "through Leads" in me and "Direct" in me and "Delete…" in me and "Delete Ann Lee?" not in me
    # edit, renaming the username: Studio's copy follows
    r = sim.post("/admin/people/edit", headers=h, follow_redirects=False,
                 data={"csrf": t, "ref": ann["id"], "username": "ann.lee", "email": "ann@t.test", "given": "Ann", "family": "Lee", "to": f"/admin/people/{ann['id']}"})
    assert r.status_code == 303 and r.headers["location"].startswith(f"/admin/people/{ann['id']}?n=")
    assert _copy("ann.lee") and not _copy("ann")
    assert "taken already" in sim.get(sim.post("/admin/people/edit", headers=h, follow_redirects=False, data={
        "csrf": t, "ref": ann["id"], "username": "Sales", "to": f"/admin/people/{ann['id']}"}).headers["location"], headers=h).text
    # leave and join a group from the person's page
    sim.post("/admin/people/leave", headers=h, data={"csrf": t, "ref": ann["id"], "group": groups["Sales"]["id"]})
    assert sim.get("/api/people").json()[0]["groups"] == []
    sim.post("/admin/people/join", headers=h, data={"csrf": t, "ref": ann["id"], "group": groups["Leads"]["id"]})
    assert sim.get("/api/people").json()[0]["groups"] == ["Leads"]
    # a group can't be offered a member that would make a loop (Leads holds Sales: Sales isn't offered Leads)
    sp = sim.get(f"/admin/groups/{groups['Sales']['id']}", headers=h).text
    assert f'value="{groups["Leads"]["id"]}"' not in sp.split("Add a member")[1]
    # delete: the page asks first; the post itself deletes and goes back to the list
    assert "Delete Ann Lee?" in sim.get(f"/admin/people/{ann['id']}?confirm=delete", headers=h).text
    r = sim.post("/admin/people/delete", headers=h, follow_redirects=False, data={"csrf": t, "ref": ann["id"], "to": "/admin"})
    assert r.headers["location"].startswith("/admin?n=") and sim.get("/api/people").json() == []
    # somewhere else to go back to: refused, back to /admin
    r = sim.post("/admin/groups/rename", headers=h, follow_redirects=False, data={"csrf": t, "ref": groups["Sales"]["id"], "name": "Sales EU",
                                                                                  "to": "https://evil.test/x"})
    assert r.headers["location"].startswith("/admin?n=") and "Sales EU" in [g["name"] for g in sim.get("/api/groups").json()]
    assert sim.get("/admin/people/00000000-0000-0000-0000-000000000000", headers=h).status_code == 404


def test_the_board_adds_moves_and_takes_out_by_drag(sim):
    """The board (people left, groups right): its live changes answer with the board again and how long saving and the
    push to Poldrix took; only from the page itself, with its form token."""
    h = {"X-Auth-Request-User": "ad", "Origin": "https://directory.t.test", "Sec-Fetch-Site": "same-origin"}
    t = sim.m._csrf("ad")
    bo = sim.post("/api/people", json={"username": "bo", "given": "Bo", "family": "Dahl"}).json()
    sim.post("/api/groups", json={"name": "Sales"})
    sim.post("/api/groups", json={"name": "Care"})
    gid = {g["name"]: g["id"] for g in sim.get("/api/groups").json()}
    page = sim.get("/admin", headers=h).text
    assert 'id="people-pane"' in page and 'id="groups-pane"' in page and f'data-person="{bo["id"]}"' in page and 'draggable="true"' in page

    def live(**d):
        return sim.post("/admin/live", headers=h, data={"csrf": t, **d})
    r = live(action="add", group=gid["Sales"], member=bo["id"])
    j = r.json()
    assert r.status_code == 200 and j["what"] == "Bo Dahl added to Sales" and isinstance(j["ms"], int) and 'id="board"' in j["html"]
    assert _copy("bo") and sim.get("/api/people").json()[0]["groups"] == ["Sales"]
    j = live(action="move", group=gid["Care"], member=bo["id"], **{"from": gid["Sales"]}).json()
    assert j["what"] == "Bo Dahl moved from Sales to Care" and sim.get("/api/people").json()[0]["groups"] == ["Care"]
    j = live(action="remove", group=gid["Care"], member=bo["id"]).json()
    assert j["what"] == "Bo Dahl taken out of Care" and sim.get("/api/people").json()[0]["groups"] == []
    r = live(action="add", group="nope", member=bo["id"])
    assert r.status_code == 400 and "open the page again" in r.json()["error"]
    assert live(action="explode", group=gid["Care"], member=bo["id"]).status_code == 400
    # not from the page itself, or without its token: refused, nothing changed
    assert sim.post("/admin/live", headers={**h, "Sec-Fetch-Site": "cross-site"}, data={"csrf": t, "action": "add", "group": gid["Care"], "member": bo["id"]}).status_code == 403
    assert sim.post("/admin/live", headers=h, data={"csrf": "x", "action": "add", "group": gid["Care"], "member": bo["id"]}).status_code == 403
    assert sim.get("/api/people").json()[0]["groups"] == []


def test_a_sign_in_is_remembered_until_sign_out(sim):
    sim.post("/api/people", json={"username": "gus", "password": "pw-gus-1", "given": "Gus"})
    q = {"client_id": "poldrix", "redirect_uri": REDIRECT, "response_type": "code", "state": "s2", "scope": "openid"}
    assert sim.get("/authorize", params={**q, "prompt": "none"}, follow_redirects=False).headers["location"].endswith(
        "error=login_required&state=s2")
    r = _signin(sim, "gus", "pw-gus-1")
    ck = r.cookies.get("directory_signin")
    assert r.status_code == 302 and ck
    assert "Max-Age=604800" in r.headers["set-cookie"] and "HttpOnly" in r.headers["set-cookie"]
    sim.cookies.set("directory_signin", ck)
    again = sim.get("/authorize", params=q, follow_redirects=False)          # (no form: straight back with a code)
    assert again.status_code == 302 and "code=" in again.headers["location"]
    assert sim.get("/authorize", params={**q, "prompt": "login"}).status_code == 200          # (asked to: the form)
    sim.patch("/api/people/gus", json={"password": "pw-gus-2"})              # (a new password forgets the browser)
    assert sim.get("/authorize", params=q).status_code == 200
    r = _signin(sim, "gus", "pw-gus-2")
    sim.cookies.set("directory_signin", r.cookies.get("directory_signin"))
    sim.patch("/api/people/gus", json={"enabled": False})                    # (so does disabling the account)
    assert sim.get("/authorize", params=q).status_code == 200
    sim.patch("/api/people/gus", json={"enabled": True})
    r = _signin(sim, "gus", "pw-gus-2")
    sim.cookies.set("directory_signin", r.cookies.get("directory_signin"))
    assert sim.get("/authorize", params=q, follow_redirects=False).status_code == 302
    out = sim.get("/logout", params={"post_logout_redirect_uri": "https://t.test/"}, follow_redirects=False)
    assert out.status_code == 302 and 'directory_signin=""' in out.headers["set-cookie"]
    assert sim.get("/authorize", params=q).status_code == 200                # (signed out: the form again)


def test_the_id_token_says_when_the_password_was_typed(sim, monkeypatch):
    """Keycloak refuses a step-up sign-in (max_age) whose ID token has no auth_time; a remembered sign-in keeps its time,
    and one older than max_age gets the form again."""
    import time as clock
    sim.post("/api/people", json={"username": "hal", "password": "pw-hal-1", "given": "Hal"})
    q = {"client_id": "poldrix", "redirect_uri": REDIRECT, "response_type": "code", "state": "s3", "scope": "openid",
         "code_challenge": "v" * 50, "code_challenge_method": "plain"}
    form = {"grant_type": "authorization_code", "redirect_uri": REDIRECT, "client_id": "poldrix", "client_secret": "cs",
            "code_verifier": "v" * 50}
    jwk = sim.get("/jwks").json()["keys"][0]

    def auth_time(location):
        code = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(location).query))["code"]
        tok = sim.post("/token", data={**form, "code": code}).json()
        return jwt.decode(tok["id_token"], jwt.PyJWK(jwk).key, algorithms=["RS256"], audience="poldrix",
                          issuer="https://directory.t.test", leeway=7200)["auth_time"]   # (its clock runs an hour ahead)

    before = int(clock.time())
    r = _signin(sim, "hal", "pw-hal-1")
    typed = auth_time(r.headers["location"])
    assert before <= typed <= int(clock.time())
    sim.cookies.set("directory_signin", r.cookies.get("directory_signin"))
    later = clock.time() + 3600
    monkeypatch.setattr(clock, "time", lambda: later)
    again = sim.get("/authorize", params=q, follow_redirects=False)             # (remembered: the first sign-in's time)
    assert again.status_code == 302 and auth_time(again.headers["location"]) == typed
    assert sim.get("/authorize", params={**q, "max_age": "60"}).status_code == 200   # (too old for max_age: the form)
