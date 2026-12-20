"""Open invitations (people.py): listed per workspace until the first sign-in; revoking one takes back the invitation,
and the account it made only while that account was never set up."""
import asyncio
from types import SimpleNamespace as R

import pytest

from app import db, people
from app.services import ApiError

S1, S2, S3 = (f"00000000-0000-4000-8000-00000000000{n}" for n in (1, 2, 3))    # (Keycloak ids)


@pytest.fixture
def kc(monkeypatch):
    db.init(); people.init()
    db.x("delete from invites"); db.x("delete from superset_roles")
    users, calls = {}, []

    async def fake(method, path, **kw):
        calls.append((method, path))
        sub = path.rsplit("/", 1)[1]
        if method == "GET":
            return R(status_code=200, json=lambda: users[sub], text="") if sub in users else R(status_code=404, json=dict, text="")
        if method == "DELETE":
            users.pop(sub, None)
            return R(status_code=204, text="")
    monkeypatch.setattr(people, "_kc", fake)
    return users, calls


def _invite(email, sub, pid, accepted=None):
    db.x("insert into invites (email, sub, kind, project_id, role, invited_by, created_at, accepted_at) values (?,?,?,?,?,?,?,?)",
         email, sub, "guest", pid, "contributor", "ann", 1.0, accepted)
    db.x("insert or ignore into superset_roles values (?,?)", sub, pid)


def test_listed_until_accepted_and_only_for_their_workspace(kc):
    _invite("typo@exmaple.test", S1, "p1"); _invite("bob@x.example.net", S2, "p1", accepted=2.0); _invite("cy@x.example.net", S3, "p2")
    assert [i["email"] for i in people.pending_for("p1")] == ["typo@exmaple.test"]
    assert people.pending_for("p1")[0]["role"] == "contributor"


def test_revoke_removes_the_never_set_up_account(kc):
    users, calls = kc
    users[S1] = {"id": S1, "requiredActions": ["UPDATE_PASSWORD", "CONFIGURE_TOTP"]}
    _invite("typo@exmaple.test", S1, "p1")
    assert asyncio.run(people.revoke(" Typo@Exmaple.test ", "p1")) == {"revoked": "typo@exmaple.test", "account_removed": True}
    assert ("DELETE", "/users/" + S1) in calls and people.pending_for("p1") == []
    assert db.q("select * from superset_roles where sub=?", S1) == []


def test_revoke_keeps_an_account_that_was_set_up(kc):
    users, calls = kc
    users[S1] = {"id": S1, "requiredActions": []}
    _invite("ada@x.example.net", S1, "p1")
    assert asyncio.run(people.revoke("ada@x.example.net", "p1"))["account_removed"] is False
    assert not any(m == "DELETE" for m, _ in calls) and people.pending_for("p1") == []


def test_an_id_that_isnt_one_never_reaches_keycloak(kc):
    users, calls = kc
    _invite("eve@example.com", "../../realms/master", "p1")
    assert asyncio.run(people.revoke("eve@example.com", "p1"))["account_removed"] is False
    assert calls == [] and people.pending_for("p1") == []
    for bad in ("../x", "00000000-0000-4000-8000-00000000000/", None, "a" * 36 + "/groups"):
        with pytest.raises(ApiError, match="Not a person's id"):
            asyncio.run(people.set_kind(bad, "creator"))
        with pytest.raises(ApiError, match="Not a person's id"):
            asyncio.run(people.set_enabled(bad, False))
        with pytest.raises(ApiError, match="Not a person's id"):
            asyncio.run(people.reset_second_factor(bad))
    assert calls == []


def test_what_cant_be_revoked(kc):
    _invite("bob@x.example.net", S2, "p1", accepted=2.0); _invite("cy@x.example.net", S3, "p2")
    with pytest.raises(ApiError, match="No open invitation"):
        asyncio.run(people.revoke("bob@x.example.net"))              # (signed in: a member now, remove them instead)
    with pytest.raises(ApiError, match="in this workspace"):
        asyncio.run(people.revoke("cy@x.example.net", "p1"))         # (another workspace's invitation)
    with pytest.raises(ApiError):
        asyncio.run(people.revoke("nobody@x.example.net"))
