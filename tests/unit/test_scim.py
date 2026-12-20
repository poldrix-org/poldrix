"""The SCIM 2.0 endpoint (directory/scim.py): requests as Microsoft Entra ID, Okta and Google send them (the shapes of their
documentation's examples: Entra's "Develop a SCIM endpoint" tutorial, Okta's "SCIM 2.0 protocol reference", Google's
standard RFC 7644 calls), into the directory's copy; the token check and its rotation; limits."""
import base64
import json

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import auth, db, directory
from app.directory import scim

USER, GROUP, PATCHOP = scim.USER, scim.GROUP, scim.PATCHOP


def _admin():
    claims = base64.urlsafe_b64encode(json.dumps({"sub": "ad", "groups": ["poldrix-admins"]}).encode()).decode().rstrip("=")
    return auth.User(sid="s", sub="ad", username="ad", name="ad", token=f"x.{claims}.y")


@pytest.fixture
def api(monkeypatch):
    directory.init()
    with db.conn() as c:
        for t in ("dir_people", "dir_roles", "dir_groups", "dir_members", "dir_scim", "dir_scim_tokens", "dir_clashes"):
            c.execute(f"delete from {t}")
    monkeypatch.setattr(scim, "PUSHED", True)
    scim._hits.clear()
    tok = scim.make_token(_admin())["token"]
    app = FastAPI()
    app.include_router(scim.router)
    c = TestClient(app, headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/scim+json"})
    c.token = tok
    return c


def _person(username):
    return db.q("select * from dir_people where lower(username)=lower(?)", username)[0]


def _members(gid):
    return {r["member_id"] for r in db.q("select member_id from dir_members where group_id=?", gid)}


# ── Microsoft Entra ID ────────────────────────────────────────────────────────────────────────────────────────────────
ENTRA_USER = {
    "schemas": ["urn:ietf:params:scim:schemas:core:2.0:User", "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User"],
    "externalId": "0a21f0f2-8d2a-4f8e-bf98-7363c4aed4ef",
    "userName": "Test_User_ab6490ee-1e48-479e-a20b-2d77186b5dd1",
    "active": True,
    "emails": [{"primary": True, "type": "work", "value": "Test_User_fd0ea19b-0777-472c-9f96-4f70d2226f2e@testuser.example.com"}],
    "meta": {"resourceType": "User"},
    "name": {"formatted": "givenName familyName", "familyName": "familyName", "givenName": "givenName"},
    "roles": [],
    "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User": {"department": "Finance", "manager": {"value": "x"}},
}


def test_entra_user_lifecycle(api):
    # Entra looks for the user first, then creates them
    r = api.get("/scim/v2/Users", params={"filter": f'userName eq "{ENTRA_USER["userName"]}"'})
    assert r.status_code == 200 and r.json()["totalResults"] == 0 and r.headers["content-type"].startswith("application/scim+json")
    r = api.post("/scim/v2/Users", json=ENTRA_USER)
    assert r.status_code == 201, r.text
    u = r.json()
    assert u["externalId"] == ENTRA_USER["externalId"] and u["active"] is True and u["meta"]["resourceType"] == "User"
    assert "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User" not in u       # (not kept: left out quietly)
    p = _person(ENTRA_USER["userName"])
    assert p["ext_id"] == ENTRA_USER["externalId"] and p["email"] == ENTRA_USER["emails"][0]["value"].lower()
    assert p["given"] == "givenName" and p["enabled"] == 1
    # the same userName again: a conflict, as the RFC says
    assert api.post("/scim/v2/Users", json=ENTRA_USER).json()["scimType"] == "uniqueness"
    # Entra's multi-valued update, capitalised ops
    r = api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": [
        {"op": "Replace", "path": 'emails[type eq "work"].value', "value": "updatedEmail@corp.example.com"},
        {"op": "Replace", "path": "name.familyName", "value": "updatedFamilyName"}]})
    assert r.status_code == 200, r.text
    assert _person(ENTRA_USER["userName"])["email"] == "updatedemail@corp.example.com"
    assert _person(ENTRA_USER["userName"])["family"] == "updatedFamilyName"
    # Entra disables with the string "False" (before its 2020 fix, still sent by many tenants)
    r = api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": [{"op": "Replace", "path": "active", "value": "False"}]})
    assert r.json()["active"] is False and _person(ENTRA_USER["userName"])["enabled"] == 0
    r = api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": [{"op": "Replace", "path": "active", "value": "True"}]})
    assert _person(ENTRA_USER["userName"])["enabled"] == 1
    # deleted: disabled in the copy (never deleted), gone from SCIM's view
    assert api.delete(f"/scim/v2/Users/{u['id']}").status_code == 204
    p = _person(ENTRA_USER["userName"])
    assert p["deleted"] == 1 and p["enabled"] == 0
    assert api.get(f"/scim/v2/Users/{u['id']}").status_code == 404
    # pushed again: the same person comes back
    r = api.post("/scim/v2/Users", json=ENTRA_USER)
    assert r.status_code == 201 and r.json()["id"] == u["id"] and _person(ENTRA_USER["userName"])["enabled"] == 1


def test_entra_groups_and_members(api):
    a = api.post("/scim/v2/Users", json={**ENTRA_USER, "userName": "a@x", "externalId": "ea"}).json()
    b = api.post("/scim/v2/Users", json={**ENTRA_USER, "userName": "b@x", "externalId": "eb"}).json()
    g = {"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group", "http://schemas.microsoft.com/2006/11/ResourceManagement/ADSCIM/2.0/Group"],
         "externalId": "8aa1a0c0-c4c3-4bc0-b4a5-2ef676900159", "displayName": "displayName", "meta": {"resourceType": "Group"}}
    r = api.get("/scim/v2/Groups", params={"excludedAttributes": "members", "filter": 'displayName eq "displayName"'})
    assert r.json()["totalResults"] == 0
    gid = api.post("/scim/v2/Groups", json=g).json()["id"]
    r = api.patch(f"/scim/v2/Groups/{gid}", json={"schemas": [PATCHOP], "Operations": [
        {"op": "Add", "path": "members", "value": [{"$ref": None, "value": a["id"]}, {"$ref": None, "value": b["id"]}]}]})
    assert r.status_code == 200 and _members(gid) == {a["id"], b["id"]}
    # is b a member? (Entra asks with a filter)
    r = api.get("/scim/v2/Groups", params={"filter": f'id eq "{gid}" and members[value eq "{b["id"]}"]', "excludedAttributes": "members"})
    assert r.json()["totalResults"] == 1 and "members" not in r.json()["Resources"][0]
    api.patch(f"/scim/v2/Groups/{gid}", json={"schemas": [PATCHOP], "Operations": [
        {"op": "Remove", "path": "members", "value": [{"$ref": None, "value": a["id"]}]}]})
    assert _members(gid) == {b["id"]}
    assert directory.copy()["members"][gid] == {"eb"}
    api.patch(f"/scim/v2/Groups/{gid}", json={"schemas": [PATCHOP], "Operations": [{"op": "Replace", "path": "displayName", "value": "Sales"}]})
    assert db.q("select name from dir_groups where id=?", gid)[0]["name"] == "Sales"
    assert api.delete(f"/scim/v2/Groups/{gid}").status_code == 204
    assert db.q("select deleted from dir_groups where id=?", gid)[0]["deleted"] == 1 and gid not in directory.copy()["members"]


# ── Okta ──────────────────────────────────────────────────────────────────────────────────────────────────────────────
OKTA_USER = {"schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"], "userName": "test.user@okta.local",
             "name": {"givenName": "Test", "familyName": "User"}, "emails": [{"primary": True, "value": "test.user@okta.local", "type": "work"}],
             "displayName": "Test User", "locale": "en-US", "externalId": "00u0000000000000test", "groups": [],
             "password": "not-a-real-password", "active": True}


def test_okta_user_and_group(api):
    r = api.get("/scim/v2/Users", params={"filter": 'userName eq "test.user@okta.local"', "startIndex": 1, "count": 100})
    assert r.json() == {"schemas": [scim.LIST], "totalResults": 0, "startIndex": 1, "itemsPerPage": 0, "Resources": []}
    u = api.post("/scim/v2/Users", json=OKTA_USER).json()
    assert "password" not in u and "password" not in db.q("select resource from dir_scim where id=?", u["id"])[0]["resource"]
    assert _person("test.user@okta.local")["ext_id"] == "00u0000000000000test"
    # Okta deactivates with a replace and no path
    r = api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": [{"op": "replace", "value": {"active": False}}]})
    assert r.status_code == 200 and _person("test.user@okta.local")["enabled"] == 0
    # and changes a profile with a whole PUT
    put = {**OKTA_USER, "id": u["id"], "name": {"givenName": "Another", "familyName": "User"}, "active": True}
    r = api.put(f"/scim/v2/Users/{u['id']}", json=put)
    assert r.status_code == 200 and _person("test.user@okta.local")["given"] == "Another" and _person("test.user@okta.local")["enabled"] == 1
    g = api.post("/scim/v2/Groups", json={"schemas": [GROUP], "displayName": "Test SCIMv2", "members": []}).json()
    api.patch(f"/scim/v2/Groups/{g['id']}", json={"schemas": [PATCHOP], "Operations": [
        {"op": "add", "path": "members", "value": [{"value": u["id"], "display": "test.user@okta.local"}]}]})
    assert _members(g["id"]) == {u["id"]}
    assert api.get(f"/scim/v2/Groups/{g['id']}").json()["members"][0]["display"] == "test.user@okta.local"
    # renamed without a path (with its id in the value), members removed by a value filter
    api.patch(f"/scim/v2/Groups/{g['id']}", json={"schemas": [PATCHOP], "Operations": [
        {"op": "replace", "value": {"id": g["id"], "displayName": "Test SCIMv2 renamed"}}]})
    assert db.q("select name from dir_groups where id=?", g["id"])[0]["name"] == "Test SCIMv2 renamed"
    api.patch(f"/scim/v2/Groups/{g['id']}", json={"schemas": [PATCHOP], "Operations": [{"op": "remove", "path": f'members[value eq "{u["id"]}"]'}]})
    assert _members(g["id"]) == set()


# ── Google Workspace ──────────────────────────────────────────────────────────────────────────────────────────────────
def test_google_user_roles_and_role_groups(api, monkeypatch):
    u = api.post("/scim/v2/Users", json={"schemas": [USER], "userName": "ann@example.org", "externalId": "103948576",
                                         "name": {"givenName": "Ann", "familyName": "Lee"},
                                         "emails": [{"value": "ann@example.org", "primary": True}], "active": True,
                                         "roles": [{"value": "Poldrix.Creator"}]}).json()
    assert db.q("select creator, admin from dir_roles where person_id=?", u["id"])[0] == {"creator": 1, "admin": 0}
    # booleans as JSON booleans, a path
    api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": [{"op": "replace", "path": "active", "value": False}]})
    assert _person("ann@example.org")["enabled"] == 0
    # roles taken away
    api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": [{"op": "remove", "path": "roles"}]})
    assert not db.q("select 1 from dir_roles where person_id=?", u["id"])
    # an admins' group (DIRECTORY_ADMIN_GROUPS) makes admins of its people
    g = api.post("/scim/v2/Groups", json={"schemas": [GROUP], "displayName": "Poldrix.Admin", "externalId": "g-01",
                                          "members": [{"value": u["id"]}]}).json()
    monkeypatch.setattr(directory, "PUSHED", True)
    assert directory.copy()["roles"]["103948576"]["admin"] is True
    assert api.delete(f"/scim/v2/Groups/{g['id']}").status_code == 204


def test_unknown_attributes_filters_and_paths(api):
    u = api.post("/scim/v2/Users", json={"schemas": [USER], "userName": "z@x", "externalId": "ez", "nickName": "zed",
                                         "x509Certificates": [{"value": "MII..."}]}).json()
    assert "nickName" not in u and "x509Certificates" not in u
    r = api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": [
        {"op": "add", "path": "urn:ietf:params:scim:schemas:extension:enterprise:2.0:User:department", "value": "Sales"},
        {"op": "add", "path": "nickName", "value": "z"}]})
    assert r.status_code == 200                                        # (attributes Studio doesn't keep: quietly ignored)
    assert api.get("/scim/v2/Users", params={"filter": 'externalId eq "ez"'}).json()["totalResults"] == 1
    assert api.get("/scim/v2/Users", params={"filter": 'userName sw "z"'}).json()["scimType"] == "invalidFilter"
    assert api.patch(f"/scim/v2/Users/{u['id']}", json={"Operations": [{"op": "move", "path": "x"}]}).status_code == 400
    assert api.post("/scim/v2/Groups", json={"schemas": [GROUP], "displayName": "G", "members": [{"value": "nobody"}]}).status_code == 400
    for p in ("/scim/v2/ServiceProviderConfig", "/scim/v2/Schemas", "/scim/v2/ResourceTypes"):
        assert api.get(p).status_code == 200
    assert api.get("/scim/v2/ServiceProviderConfig").json()["patch"]["supported"] is True


def test_malformed_input_is_a_400_with_its_scim_type(api):
    ok = {"schemas": [USER], "userName": "m@x", "externalId": "em"}
    bad = [({**ok, "name": "Mary Major"}, "invalidValue"),                       # (name as a string)
           ({**ok, "userName": 42}, "invalidValue"),                             # (userName not text)
           ({**ok, "userName": ["m@x"]}, "invalidValue"),
           ({**ok, "externalId": {"id": 1}}, "invalidValue"),
           ({"schemas": [USER], "userName": "m@x"}, "invalidValue"),           # (no externalId: could never sign in)
           ({**ok, "emails": [{"value": {"x": 1}}]}, "invalidValue")]
    for body, kind in bad:
        r = api.post("/scim/v2/Users", json=body)
        assert r.status_code == 400 and r.json()["scimType"] == kind, (body, r.text)
    assert "externalId is required" in api.post("/scim/v2/Users", json={"schemas": [USER], "userName": "m@x"}).json()["detail"]
    assert not db.q("select 1 from dir_people where username='m@x'")
    u = api.post("/scim/v2/Users", json=ok).json()
    for flt in ('userName eq "a\\qb"', 'userName eq "\\ud800"', 'members[value eq "\\x"]'):
        r = api.get("/scim/v2/Users", params={"filter": flt})
        assert r.status_code == 400 and r.json()["scimType"] == "invalidFilter", (flt, r.text)
    r = api.get("/scim/v2/Users", params={"filter": 'userName eq "a\\"b"'})        # (an escaped quote: fine)
    assert r.status_code == 200 and r.json()["totalResults"] == 0
    ops = [[{"op": "replace", "path": "name", "value": "Mary"}], [{"op": "replace", "value": {"name": "Mary"}}],
           [{"op": "replace", "path": "name.givenName", "value": {"x": 1}}],
           [{"op": "replace", "value": {"userName": 7}}], [{"op": "remove", "path": "externalId"}],
           [{"op": "remove", "path": 'emails[type eq "w\\q"]'}]]
    for o in ops:
        r = api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": o})
        assert r.status_code == 400 and r.json()["scimType"] in ("invalidValue", "invalidFilter"), (o, r.text)
    assert _person("m@x")["ext_id"] == "em"                                        # (nothing changed)


def test_an_established_external_id_never_changes(api):
    """The externalId is the account's link to the directory's sign-in (the engine finds the account by it): a PUT or PATCH
    that changes it would leave the old account, its link and its access in place, unknown to the copy and never
    disabled. Refused (mutability) whatever the form; the same id, or the person deleted and pushed anew, is fine."""
    u = api.post("/scim/v2/Users", json={"schemas": [USER], "userName": "nia@x", "externalId": "e-nia"}).json()
    changes = [("put", {"schemas": [USER], "userName": "nia@x", "externalId": "e-other"}),
               ("put", {"schemas": [USER], "userName": "nia@x", "externalId": " e-NIA "}),
               ("patch", [{"op": "replace", "path": "externalId", "value": "e-other"}]),
               ("patch", [{"op": "Replace", "value": {"externalId": "e-other", "active": False}}]),
               ("patch", [{"op": "add", "path": "urn:ietf:params:scim:schemas:core:2.0:User:externalId", "value": "e-other"}])]
    for how, body in changes:
        r = api.put(f"/scim/v2/Users/{u['id']}", json=body) if how == "put" else \
            api.patch(f"/scim/v2/Users/{u['id']}", json={"schemas": [PATCHOP], "Operations": body})
        assert r.status_code == 400 and r.json()["scimType"] == "mutability", (how, body, r.text)
        assert "e-nia" in r.json()["detail"]
    p = _person("nia@x")
    assert p["ext_id"] == "e-nia" and p["enabled"] == 1                            # (nothing changed, not even active)
    assert api.get(f"/scim/v2/Users/{u['id']}").json()["externalId"] == "e-nia"
    assert not db.q("select 1 from dir_people where ext_id='e-other'")
    # the same id again (a full PUT as directories send it): fine
    r = api.put(f"/scim/v2/Users/{u['id']}", json={"schemas": [USER], "userName": "nia@x", "externalId": "e-nia", "active": False})
    assert r.status_code == 200 and _person("nia@x")["enabled"] == 0
    # the way to a new id: delete, then create anew (the old row is deleted, so the engine disables the old account)
    assert api.delete(f"/scim/v2/Users/{u['id']}").status_code == 204
    v = api.post("/scim/v2/Users", json={"schemas": [USER], "userName": "nia@x", "externalId": "e-other"})
    assert v.status_code == 201 and v.json()["id"] != u["id"]
    assert db.q("select deleted from dir_people where id=?", u["id"])[0]["deleted"] == 1
    # advertised as such
    attrs = {a["name"]: a for a in next(x for x in api.get("/scim/v2/Schemas").json()["Resources"] if x["id"] == USER)["attributes"]}
    assert attrs["externalId"]["mutability"] == "immutable"


def test_lists_answer_from_indexed_sql_one_page_at_a_time(api, monkeypatch):
    ids = [api.post("/scim/v2/Users", json={"schemas": [USER], "userName": f"u{i}@x", "externalId": f"e{i}",
                                            "emails": [{"value": f"u{i}@x", "primary": True}]}).json()["id"] for i in range(30)]
    g = api.post("/scim/v2/Groups", json={"schemas": [GROUP], "displayName": "Big", "externalId": "gx",
                                          "members": [{"value": i} for i in ids]}).json()
    read = []
    real = scim._stored
    monkeypatch.setattr(scim, "_stored", lambda kind, rid: read.append(rid) or real(kind, rid))
    r = api.get("/scim/v2/Users", params={"filter": 'userName eq "U7@X"'}).json()
    assert r["totalResults"] == 1 and r["Resources"][0]["externalId"] == "e7" and read == [ids[7]]
    read.clear()
    r = api.get("/scim/v2/Users", params={"startIndex": 11, "count": 5}).json()
    assert r["totalResults"] == 30 and [x["id"] for x in r["Resources"]] == ids[10:15] and read == ids[10:15]
    assert api.get("/scim/v2/Users", params={"filter": 'externalId eq "e29"'}).json()["Resources"][0]["id"] == ids[29]
    assert api.get("/scim/v2/Users", params={"filter": 'emails.value eq "u3@x"'}).json()["totalResults"] == 1
    assert api.get("/scim/v2/Groups", params={"filter": 'displayName eq "big"'}).json()["Resources"][0]["id"] == g["id"]
    assert api.get("/scim/v2/Groups", params={"filter": 'externalId eq "gx"'}).json()["totalResults"] == 1
    r = api.get("/scim/v2/Groups", params={"filter": f'members[value eq "{ids[4]}"]'}).json()
    assert r["totalResults"] == 1 and len(r["Resources"][0]["members"]) == 30
    assert {m["display"] for m in r["Resources"][0]["members"]} == {f"u{i}@x" for i in range(30)}
    plan = " ".join(str(x.get("detail")) for x in db.q("explain query plan select id from dir_people where lower(username) = lower('u7@x')"))
    assert "ix_dir_people_name" in plan


# ── tokens, limits, off ───────────────────────────────────────────────────────────────────────────────────────────────
def test_tokens_hashed_two_valid_while_switching(api):
    first = api.token
    assert first not in json.dumps(db.q("select * from dir_scim_tokens"))           # (kept hashed)
    assert api.get("/scim/v2/Users", headers={"Authorization": "Bearer nope"}).status_code == 401
    assert api.get("/scim/v2/Users", headers={"Authorization": ""}).status_code == 401
    second = scim.make_token(_admin())["token"]
    for t in (first, second):                                                     # (both, while the directory switches over)
        assert api.get("/scim/v2/Users", headers={"Authorization": f"Bearer {t}"}).status_code == 200
    third = scim.make_token(_admin())["token"]
    assert api.get("/scim/v2/Users", headers={"Authorization": f"Bearer {first}"}).status_code == 401
    assert api.get("/scim/v2/Users", headers={"Authorization": f"Bearer {third}"}).status_code == 200
    tid = scim.tokens()[1]["id"]                                                  # (the second one: retired by hand)
    scim.retire_token(_admin(), tid)
    assert api.get("/scim/v2/Users", headers={"Authorization": f"Bearer {second}"}).status_code == 401


def test_limits(api, monkeypatch):
    big = {"schemas": [USER], "userName": "big", "displayName": "x" * (scim.MAX_BODY + 10)}
    assert api.post("/scim/v2/Users", json=big).status_code == 413
    monkeypatch.setattr(scim, "PER_MINUTE", 3)
    codes = [api.get("/scim/v2/Users").status_code for _ in range(5)]
    assert codes[-1] == 429


def test_refused_unless_a_pushing_directory(api, monkeypatch):
    monkeypatch.setattr(scim, "PUSHED", False)
    r = api.get("/scim/v2/Users")
    assert r.status_code == 404 and "DIRECTORY_SOURCE" in r.json()["detail"]
    with pytest.raises(scim.ApiError):
        scim.make_token(_admin())


def test_patch_without_path_and_members_replace():
    res, members = scim.patch("Group", {"displayName": "A"}, ["1", "2"], [
        {"op": "Replace", "path": "members", "value": [{"value": "3"}]},
        {"op": "add", "value": {"displayName": "B", "members": [{"value": "4"}]}}])
    assert res["displayName"] == "B" and members == ["3", "4"]
    res, _ = scim.patch("User", {"userName": "a", "active": True}, None, [{"op": "replace", "value": {"active": "False", "userName": "b"}}])
    assert res == {"userName": "b", "active": False}


def test_a_huge_or_odd_start_index_is_an_empty_page_or_a_400_not_an_error(api):
    api.post("/scim/v2/Users", json={"schemas": [USER], "userName": "one@x", "externalId": "e1",
                                     "emails": [{"value": "one@x", "primary": True}]})
    for start in ("99999999999999999999999", str(2**63), str(2**31 + 5)):
        r = api.get("/scim/v2/Users", params={"startIndex": start, "count": 5})
        assert r.status_code == 200 and r.json()["totalResults"] == 1 and r.json()["Resources"] == []
    r = api.get("/scim/v2/Users", params={"startIndex": start, "filter": 'userName eq "one@x"'})
    assert r.status_code == 200 and r.json()["Resources"] == []
    for bad in ("abc", "9" * 5000):
        r = api.get("/scim/v2/Users", params={"startIndex": bad})
        assert r.status_code == 400 and r.json()["scimType"] == "invalidValue"


def test_the_platforms_own_usernames_cant_be_pushed(api):
    """A pushed poldrix-ws-<id> would sign in to the notebook hub as a workspace's co-editing server: refused."""
    for name in ("poldrix-ws-0123456789ab", "Poldrix-Ops", "service-account-studio"):
        r = api.post("/scim/v2/Users", json={"schemas": [USER], "userName": name, "externalId": "x-" + name})
        assert r.status_code == 400 and r.json()["scimType"] == "invalidValue" and "keeps for its own" in r.json()["detail"]
    assert api.post("/scim/v2/Users", json={"schemas": [USER], "userName": "poldrixfan@x", "externalId": "pf"}).status_code == 201
