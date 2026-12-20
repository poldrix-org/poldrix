"""Invitations give only what the inviter may give (people.py): an invited person's role is applied at their first sign-in
with Studio's own rights, so Studio checks that the inviter may give it, both when inviting and when the role is applied."""
import asyncio
import base64
import json

import httpx
import pytest

from app import dataroles, db, people, reports, services as svc
from app.auth import User
from app.services import ApiError, Forbidden


def _user(sub, groups=()):
    payload = base64.urlsafe_b64encode(json.dumps({"sub": sub, "groups": list(groups)}).encode()).decode().rstrip("=")
    return User(sid="", sub=sub, username=sub, name=sub, token=f"h.{payload}.s")


@pytest.fixture
def world(monkeypatch):
    db.init(); people.init()
    db.x("delete from invites"); db.x("delete from superset_roles")
    roles = {"oidc~u-member": "member", "oidc~u-admin": "admin", "oidc~u-contrib": "contributor"}
    granted = []

    async def kc(method, path, **kw):
        if method == "POST" and path == "/users":
            return httpx.Response(201, headers={"Location": f"https://kc/users/sub-{kw['json']['email'].split('@')[0]}"})
        return httpx.Response(204)

    async def require(user, pid, action, what):
        pass

    async def find_person(user, email):
        return None

    async def role_of(user, pid):
        return roles.get(user.lakekeeper_id, "")

    async def ops():
        return None

    async def ensure_grants(user, pid, mid, types):
        granted.append((pid, mid, tuple(types)))

    async def changed(*a):
        pass
    monkeypatch.setattr(people, "_kc", kc)
    monkeypatch.setattr(people.config, "MAIL_ENABLED", False)
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(svc, "find_person", find_person)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "ensure_grants", ensure_grants)
    monkeypatch.setattr(dataroles, "role_of", role_of)
    monkeypatch.setattr(reports, "membership_changed", changed)
    yield roles, granted
    db.x("delete from invites"); db.x("delete from superset_roles")


def test_a_member_cant_invite_an_admin(world):
    with pytest.raises(Forbidden):
        asyncio.run(people.invite(_user("u-member"), "alt@example.com", "guest", "p1", "admin"))
    assert db.q("select * from invites") == []


def test_nobody_invites_above_their_own_role(world):
    assert people.may_grant("member", "member") and people.may_grant("member", "viewer")
    assert not people.may_grant("member", "admin") and not people.may_grant("contributor", "member")
    assert not people.may_grant("", "reader")
    with pytest.raises(Forbidden):
        asyncio.run(people.invite(_user("u-contrib"), "x@example.com", "guest", "p1", "member"))


def test_an_unknown_role_is_refused(world):
    with pytest.raises(ApiError, match="role must be one of"):
        asyncio.run(people.invite(_user("u-admin"), "x@example.com", "guest", "p1", "owner"))


def test_an_admin_invites_an_admin_and_it_is_applied(world):
    _, granted = world
    asyncio.run(people.invite(_user("u-admin"), "boss@example.com", "guest", "p1", "admin"))
    row = db.q("select * from invites where email='boss@example.com'")[0]
    assert row["inviter_id"] == "oidc~u-admin" and not row["inviter_platform_admin"]
    asyncio.run(people.accept(User(sid="", sub="sub-boss", username="boss@example.com", name="", token="t")))
    assert granted == [("p1", "oidc~sub-boss", tuple(svc.ROLE_GRANTS["admin"]))]


def test_a_platform_admin_invites_any_role(world):
    _, granted = world
    asyncio.run(people.invite(_user("u-plat", ["poldrix-admins"]), "a@example.com", "guest", "p1", "admin"))
    asyncio.run(people.accept(User(sid="", sub="sub-a", username="a@example.com", name="", token="t")))
    assert granted == [("p1", "oidc~sub-a", tuple(svc.ROLE_GRANTS["admin"]))]


def test_the_inviter_is_checked_again_at_the_first_sign_in(world):
    roles, granted = world
    asyncio.run(people.invite(_user("u-admin"), "late@example.com", "guest", "p1", "admin"))
    roles["oidc~u-admin"] = "member"                       # (demoted before the invited person signed in)
    newbie = User(sid="", sub="sub-late", username="late@example.com", name="", token="t")
    asyncio.run(people.accept(newbie))
    assert granted == []
    assert db.q("select accepted_at from invites where email='late@example.com'")[0]["accepted_at"]   # (not retried forever)


def test_a_stored_admin_invitation_without_its_inviter_isnt_applied(world):
    _, granted = world
    db.x("insert into invites (email, sub, kind, project_id, role, invited_by, created_at) values (?,?,?,?,?,?,?)",
         "old@example.com", "sub-old", "guest", "p1", "admin", "someone", 1.0)
    asyncio.run(people.accept(User(sid="", sub="sub-old", username="old@example.com", name="", token="t")))
    assert granted == []
