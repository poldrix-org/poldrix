"""Person pickers: the platform is single-tenant, so a field that names a person picks from the platform's people (names and
e-mail addresses; never service accounts, the automated test accounts, disabled or deleted accounts, or addresses at the
reserved test domains; invited people marked). E-mail
recipients pick from a workspace's members (only they can be mailed). Pages draw the picker; what it sends saves as before."""
import asyncio

import pytest

from app import datagov, db, people, pickpeople, services as svc, testtraces
from app.auth import User
from app.services import ApiError

run = asyncio.run
ME = User(sid="s", sub="me", username="me", name="Me", token="t")
ADMINS = pickpeople._admins                       # (the real one: the realm fixture stands in for it)
MEMBERS = {
    "A": [{"id": "1", "name": "Elena Varga", "email": "elena@x.example.org"}, {"id": "2", "name": "Workspace identity (pipelines and real-time)", "email": ""},
          {"id": "3", "name": "Marcus Bell", "email": "MARCUS@x.example.org"}],
    "B": [{"id": "3", "name": "Marcus Bell", "email": "marcus@x.example.org"}, {"id": "4", "name": "Grace Liu", "email": "grace@x.example.org"}],
    "C": [{"id": "9", "name": "Someone Else", "email": "else@x.example.org"}],
}
# Lakekeeper's users (who signed in once), as the operator lists them
LK_USERS = [
    {"id": "oidc~e1", "name": "Elena Varga", "email": "elena.varga@example.org", "user-type": "human"},
    {"id": "oidc~ad", "name": "Ada Admin", "email": "ada@x.example.org", "user-type": "human"},             # (an admin: in poldrix-admins)
    {"id": "oidc~sa", "name": "service-account-ws-1234", "email": "", "user-type": "application"},  # (a workspace identity)
    {"id": "oidc~sx", "name": "service-account-trino", "email": "trino@sa.local", "user-type": "human"},
    {"id": "oidc~t1", "name": "Tess Tester", "email": "tess@x.example.org", "user-type": "human"},          # (poldrix-test: seen at sign-in)
    {"id": "oidc~t2", "name": "Dev", "email": "poldrix-dev@x.example.org", "user-type": "human"},           # (a test account by its name)
    {"id": "oidc~d1", "name": "Dan Gone", "email": "dan@x.example.org", "user-type": "human"},              # (disabled)
    {"id": "oidc~nm", "name": "No Mail", "email": "", "user-type": "human"},
    {"id": "oidc~gn", "name": "Gina Gone", "email": "gina@x.example.org", "user-type": "human"},            # (deleted in Keycloak: Lakekeeper keeps her)
    {"id": "oidc~pr", "name": "Admin Probe", "email": "e2e-adm-1@example.invalid", "user-type": "human"},  # (a test's account, reserved domain)
]
# Keycloak's guests and creators (people.people())
KC = [
    {"sub": "e1", "username": "elena", "email": "elena.varga@example.org", "name": "Elena Varga", "enabled": True, "pending": False},
    {"sub": "t2", "username": "poldrix-dev", "email": "poldrix-dev@x.example.org", "name": "Dev", "enabled": True, "pending": False},
    {"sub": "d1", "username": "dan", "email": "dan@x.example.org", "name": "Dan Gone", "enabled": False, "pending": False},
    {"sub": "i1", "username": "ivy@x.example.org", "email": "ivy@x.example.org", "name": "ivy@x.example.org", "enabled": True, "pending": True},   # (invited, not signed in)
    {"sub": "i3", "username": "olaf@x.example.org", "email": "olaf@x.example.org", "name": "Olaf Noor", "enabled": False, "pending": True},  # (invited, then disabled)
]


@pytest.fixture
def ws(monkeypatch):
    pickpeople._cache.clear()

    async def mine(user):
        return [{"project-id": "A"}, {"project-id": "B"}]

    async def members(user, pid):
        return MEMBERS[pid]
    monkeypatch.setattr(svc, "my_workspaces", mine)
    monkeypatch.setattr(svc, "members", members)


@pytest.fixture
def realm(monkeypatch):
    db.init(); people.init(); testtraces.init()
    pickpeople._cache.clear()
    db.x("delete from invites")
    db.x("delete from test_people where sub in ('t1', 't2')")
    testtraces.person("t1", "tess", {"poldrix-test"})                                     # (the group claim at sign-in)
    db.x("insert into invites (email, sub, kind, project_id, role, invited_by, created_at, accepted_at) values "
         "('ivy@x.example.org', 'i1', 'guest', null, null, 'ada', 1, null), ('zoe@x.example.org', 'i2', 'guest', 'A', 'viewer', 'ada', 1, null)")

    async def ops():
        return ME

    async def lk(user, method, path, project=None, **kw):
        assert path == "/user"
        return {"users": LK_USERS}

    async def kc_people():
        return [dict(p) for p in KC]
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(people, "people", kc_people)

    async def admins():
        return {"ad": True, "pr": True}
    monkeypatch.setattr(pickpeople, "_admins", admins)
    yield
    db.x("delete from invites")
    db.x("delete from test_people where sub in ('t1', 't2')")
    pickpeople._cache.clear()


def test_everyone_is_the_platforms_people_without_service_test_or_disabled_accounts(realm):
    got = run(pickpeople.everyone())
    assert got == [
        {"value": "ada@x.example.org", "label": "Ada Admin", "sub": "ad"},
        {"value": "elena.varga@example.org", "label": "Elena Varga", "sub": "e1"},
        {"value": "ivy@x.example.org", "label": "ivy@x.example.org", "sub": "i1", "invited": True},          # (invited: no name yet)
        {"value": "zoe@x.example.org", "label": "zoe@x.example.org", "sub": "i2", "invited": True},          # (an open invitation into a workspace)
    ]
    assert set(got[0]) == {"value", "label", "sub"}                              # names, addresses and the account's id only


def test_a_disabled_platform_admin_isnt_offered(realm, monkeypatch):
    """Studio may read the admins' group (not change it): a disabled admin's account is left out like anyone's."""
    async def gid(name):
        assert name == "poldrix-admins"
        return "g-adm"

    class R:
        status_code = 200

        def json(self):
            return [{"id": "ad", "username": "ada", "enabled": False}, {"id": "e9", "username": "eve", "enabled": True}]

    async def kc(method, path, **kw):
        assert (method, path) == ("GET", "/groups/g-adm/members")
        return R()
    monkeypatch.setattr(people, "_group_id", gid)
    monkeypatch.setattr(people, "_kc", kc)
    assert run(ADMINS()) == {"ad": False, "e9": True}

    async def off():
        return {"ad": False}
    monkeypatch.setattr(pickpeople, "_admins", off)
    pickpeople._cache.clear()
    assert "ada@x.example.org" not in [p["value"] for p in run(pickpeople.everyone())]


def test_deleted_accounts_and_reserved_test_addresses_arent_offered(realm, monkeypatch):
    """Lakekeeper keeps whoever signed in once: who is no guest, creator or admin in Keycloak any more was deleted. Addresses at
    .invalid, .test, .example or .localhost are tests' (no mail reaches them), also as open invitations."""
    db.x("insert into invites (email, sub, kind, project_id, role, invited_by, created_at, accepted_at) values "
         "('invitee-1@example.invalid', 'i9', 'guest', 'A', 'viewer', 'ada', 1, null)")
    got = [p["value"] for p in run(pickpeople.everyone())]
    assert "gina@x.example.org" not in got and "e2e-adm-1@example.invalid" not in got and "invitee-1@example.invalid" not in got
    assert pickpeople._reserved("a@b.TEST") and pickpeople._reserved("x@localhost") and not pickpeople._reserved("a@example.org")

    async def unknown():
        return None                                                             # (the admins' group unreadable: not known who's gone)
    monkeypatch.setattr(pickpeople, "_admins", unknown)
    pickpeople._cache.clear()
    got = [p["value"] for p in run(pickpeople.everyone())]
    assert "gina@x.example.org" in got and "ada@x.example.org" in got


def test_everyone_is_kept_a_minute_and_read_anew_after_a_change(realm, monkeypatch):
    assert len(run(pickpeople.everyone())) == 4
    KC.append({"sub": "n1", "username": "nia@x.example.org", "email": "nia@x.example.org", "name": "nia@x.example.org", "enabled": True, "pending": True})
    try:
        assert len(run(pickpeople.everyone())) == 4                             # (from the copy)
        people._changed()                                                       # (an invitation, a revocation, an account disabled)
        assert "nia@x.example.org" in [p["value"] for p in run(pickpeople.everyone())]
    finally:
        KC.pop()


def test_without_keycloak_the_list_still_comes(realm, monkeypatch):
    async def down():
        raise ApiError("Keycloak is down")
    monkeypatch.setattr(people, "people", down)
    got = [p["value"] for p in run(pickpeople.everyone())]
    assert "elena.varga@example.org" in got and "tess@x.example.org" not in got and "trino@sa.local" not in got


def test_a_workspace_its_members_only(ws):
    got = run(pickpeople.suggest(ME, "A"))
    assert got == [{"value": "elena@x.example.org", "label": "Elena Varga"}, {"value": "MARCUS@x.example.org", "label": "Marcus Bell"}]   # (no service account)
    with pytest.raises(ApiError):
        run(pickpeople.suggest(ME, "C"))                                         # (not theirs: refused, nobody listed)


def test_without_a_workspace_everyone(ws, monkeypatch):
    async def everyone():
        return [{"value": "else@x.example.org", "label": "Someone Else"}]
    monkeypatch.setattr(pickpeople, "everyone", everyone)
    assert run(pickpeople.suggest(ME)) == [{"value": "else@x.example.org", "label": "Someone Else"}]


def test_an_invited_person_can_be_named_before_they_sign_in(realm, monkeypatch):
    async def nobody(user, email):
        return None
    monkeypatch.setattr(svc, "find_person", nobody)
    assert run(datagov.person("IVY@x.example.org")) == {"sub": "i1", "username": "", "name": "ivy@x.example.org", "email": "ivy@x.example.org"}
    with pytest.raises(ApiError, match="pick them from the list"):
        run(datagov.person("stranger@x.example.org"))


# ── the endpoint and the pages ────────────────────────────────────────────
def test_the_list_needs_a_signed_in_person(realm):
    from fastapi.testclient import TestClient
    from app import main
    with TestClient(main.app) as c:
        r = c.get("/people/suggest", headers={"Accept": "application/json"}, follow_redirects=False)
        assert r.status_code != 200 and "elena.varga" not in r.text
        from app.auth import current_user
        main.app.dependency_overrides[current_user] = lambda: ME
        try:
            r = c.get("/people/suggest")
            assert r.status_code == 200 and r.json()["people"][1] == {"value": "elena.varga@example.org", "label": "Elena Varga", "sub": "e1"}
            assert "private" in r.headers["cache-control"]
        finally:
            main.app.dependency_overrides.clear()


P = "0d000000-0000-0000-0000-00000000000d"


@pytest.fixture
def gov(realm, monkeypatch):
    from fastapi.testclient import TestClient
    from app import main, lakefiles, marks, folders
    from app.auth import current_user
    folders.init(); marks.init(); datagov.init()
    for t in ("asset_info", "domains", "domain_people", "workspace_domains"):
        db.x(f"delete from {t}")
    real_project_of = lakefiles.project_of
    monkeypatch.setattr(lakefiles, "project_of", lambda c: P if c == "pp_lh" else real_project_of(c))

    async def powers(user, pid, ref=None):
        return {"member": False, "write": True, "admin": True, "domain": None, "domain_roles": set(), "platform_admin": True, "ws_domain": None}

    async def roles(pid):
        return {"ad": "admin"}

    async def find_person(user, email):
        return next(({"id": u["id"], "name": u["name"], "email": u["email"]} for u in LK_USERS if u["email"] and u["email"] == email.lower()), None)
    async def names(pid=None):
        return {P: "Sales"}
    from app.web import governance as web_gov
    monkeypatch.setattr(web_gov, "_all_workspaces", names)
    monkeypatch.setattr(datagov, "powers", powers)
    monkeypatch.setattr(datagov, "_roles", roles)
    monkeypatch.setattr(svc, "find_person", find_person)
    main.app.dependency_overrides[current_user] = lambda: ME
    try:
        with TestClient(main.app) as c:
            yield c
    finally:
        main.app.dependency_overrides.clear()
        for t in ("asset_info", "domains", "domain_people", "workspace_domains"):
            db.x(f"delete from {t}")


def test_owner_and_steward_are_picked_and_saved(gov):
    base = f"/governance/t/{P}/pp_lh/dbo/orders"
    r = gov.get(base, headers={"HX-Request": "true"})
    assert r.status_code == 200
    h = r.text
    for role in ("owner", "steward"):                     # a picker over the platform's people, only people from the list
        assert f'id="gov-{role}" type="text"' in h and 'data-people-pick="/people/suggest"' in h
        assert f'<input type="hidden" name="{role}" value="">' in h and f'aria-controls="gov-{role}-list"' in h
    assert h.count("data-people-only=") == 2 and 'role="combobox"' in h and 'role="listbox"' in h
    assert 'name="contact"' in h and 'data-people-outside="someone outside the platform"' in h     # (contact: also an outside address)
    assert "gov-people-list" not in h                                                               # (no per-page list any more)
    # what the picker sends: the address of the person picked
    r = gov.post(base + "/people", data={"owner": "elena.varga@example.org", "steward": "ada@x.example.org"}, headers={"HX-Request": "true"})
    assert r.status_code == 200 and "Saved: owner Elena Varga, steward Ada Admin." in r.text
    info = datagov.info(P, datagov.table_ref("pp_lh", "dbo", "orders"))
    assert (info["owner_sub"], info["steward_sub"]) == ("e1", "ad")
    assert '<input type="hidden" name="owner" value="Elena Varga">' in r.text and 'value="Elena Varga"' in r.text   # (shown as picked)
    # unchanged fields send the name the page came with: nothing changes
    r = gov.post(base + "/people", data={"owner": "Elena Varga", "steward": ""}, headers={"HX-Request": "true"})
    assert "Saved: owner Elena Varga, steward nobody." in r.text


def test_the_picker_kinds():
    """Only people (owners…), people or a new address (adding a member: an invitation), a workspace's members (e-mail)."""
    from app.main import tpl
    pick = tpl.get_template("_macros.html").module.people_pick
    h = str(pick("dom-add-owner", "Add owner", "person", required=True, only=True))
    assert 'data-people-only="Pick a person from the list."' in h and 'name="person"' in h and h.count("name=") == 1
    assert '<input type="hidden" name="person" value="">' in h and 'aria-label="Add owner: people"' in h and " required" in h
    h = str(pick("member-add", "Person", "email", outside="they're invited as a guest", sr_label=True))
    assert "data-people-only" not in h and "data-people-outside=\"they&#39;re invited as a guest\"" in h and '<span class="sr-only">Person</span>' in h
    h = str(pick("sub-to", "To", "to", src="/people/suggest?ws=p1", value="a@x.example.org, b@x.example.org", multi=True, only="Only members of this workspace can be mailed."))
    assert 'name="to" value="a@x.example.org, b@x.example.org"' in h and "data-people-multi" in h and 'data-people-pick="/people/suggest?ws=p1"' in h
    assert 'type="hidden"' not in h
    h = str(pick("dom-add-steward", "Add steward", "person", only=True, skip=["s1", "s2"]))     # (who has the role already isn't offered)
    assert 'data-people-skip="s1,s2"' in h


def test_list_people_over_mcp(realm):
    from app import mcp_server as m
    with m.acting_as(ME):
        got = run(m.list_people())["people"]
        assert {"name": "Elena Varga", "email": "elena.varga@example.org"} in got and {"name": "ivy@x.example.org", "email": "ivy@x.example.org", "invited": True} in got
        assert run(m.list_people("elena VARGA")) == {"people": [{"name": "Elena Varga", "email": "elena.varga@example.org"}], "more": 0}
        assert run(m.list_people("nobody here"))["people"] == []
