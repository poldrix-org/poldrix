"""Linking an installation's accounts to its newly connected directory (directory/link.py): by username only, previewed,
then applied with the plan's check value; never by e-mail alone."""
import asyncio

import pytest

from app.directory import link

run = asyncio.run


def _acct(sub, username, email="", dir_id=None, enabled=True):
    return {"id": sub, "username": username, "email": email or f"{username}@corp.test", "enabled": enabled,
            "attributes": {"dir_id": [dir_id]} if dir_id else {}}


ACCOUNTS = {
    "s-admin": _acct("s-admin", "admin", "ops@corp.test"),                    # break-glass: nobody in the directory has it
    "s-elena": _acct("s-elena", "elena"),
    "s-ben": _acct("s-ben", "Ben"),                                           # (any case)
    "s-cleo": _acct("s-cleo", "cleo", "cleo@corp.test"),                      # same address, another username in the directory
    "s-dev": _acct("s-dev", "dev", dir_id="sim-dev"),                         # linked already
    "s-fay": _acct("s-fay", "fay", dir_id="other-id"),                        # linked to another id: left alone
    "s-sa": _acct("s-sa", "service-account-x"),
}
PEOPLE = [{"id": "sim-elena", "username": "elena", "email": "elena@corp.test"},
          {"id": "sim-ben", "username": "ben", "email": "ben@corp.test"},
          {"id": "sim-cleo", "username": "cleo.martin", "email": "cleo@corp.test"},
          {"id": "sim-dev", "username": "dev", "email": "dev@corp.test"},
          {"id": "sim-fay", "username": "fay", "email": "fay@corp.test"},
          {"id": "sim-gus", "username": "gus", "email": "gus@corp.test"}]


def test_plan_matches_by_username_only():
    p = link.plan(ACCOUNTS, PEOPLE, {"poldrix-admins": {"s-admin"}, "poldrix-creators": {"s-ben"}})
    assert sorted((x["username"], x["dir_id"]) for x in p["link"]) == [("Ben", "sim-ben"), ("elena", "sim-elena")]
    assert [x["username"] for x in p["already"]] == ["dev"]
    assert [(x["username"], x["directory_id"]) for x in p["conflict"]] == [("fay", "sim-fay")]
    assert [x["username"] for x in p["email_only"]] == ["cleo"]                        # (reported, never linked)
    assert "never linked by address alone" in p["email_only"][0]["why"]
    assert sorted(x["username"] for x in p["local"]) == ["admin", "cleo"]
    assert sorted(x["username"] for x in p["new"]) == ["cleo.martin", "gus"]
    assert not [x for x in p["link"] + p["local"] if x["username"].startswith("service-account-")]
    assert next(x for x in p["link"] if x["username"] == "Ben")["kind"] == "creator"
    assert p["check"] == link.plan(ACCOUNTS, PEOPLE)["check"]                          # (the same plan, the same check)


def test_break_glass_accounts_stay_local_whatever_the_directory_has():
    people = PEOPLE + [{"id": "sim-admin", "username": "admin", "email": "x@corp.test"}]
    p = link.plan(ACCOUNTS, people, keep=["Admin"])
    assert "admin" not in [x["username"] for x in p["link"]]
    assert next(x for x in p["local"] if x["username"] == "admin")["why"].startswith("kept local")
    assert "admin" in [x["username"] for x in link.plan(ACCOUNTS, people)["link"]]       # (without keep: by username, as asked)
    out = link.people_of({"s1": _acct("s1", "admin"), "s2": _acct("s2", "ann")}, {}, {"Ops": {"s1", "s2"}}, keep=["admin"])
    assert [x["username"] for x in out["people"]] == ["ann"] and out["groups"] == [{"name": "Ops", "members": ["ann"]}]


def test_lookalike_usernames_are_reported_not_linked():
    people = [{"id": "d-k", "username": "\u212aevin", "email": "kevin@corp.test"},        # (KELVIN SIGN, not K)
              {"id": "d-s", "username": "strasse", "email": "s@corp.test"},
              {"id": "d-j", "username": "jürgen", "email": "j@corp.test"}]
    accounts = {"s1": _acct("s1", "kevin"), "s2": _acct("s2", "straße"), "s3": _acct("s3", "jürgen")}
    p = link.plan(accounts, people)
    assert [x["username"] for x in p["link"]] == ["jürgen"]                               # (the same characters: fine)
    bad = {x["username"]: x for x in p["conflict"]}
    assert set(bad) == {"kevin", "straße"} and "only looks like" in bad["kevin"]["why"]
    assert bad["kevin"]["directory_username"] == "\u212aevin"


def test_a_directory_id_another_account_has_is_never_given_again():
    accounts = {"s1": _acct("s1", "elena"), "s2": _acct("s2", "elena.old", dir_id="sim-elena")}
    p = link.plan(accounts, [{"id": "sim-elena", "username": "elena", "email": "elena@corp.test"}])
    assert p["link"] == [] and "another account's already (elena.old)" in p["conflict"][0]["why"]
    assert p["new"] == []
    # two accounts that both match one person: neither
    p = link.plan({"s1": _acct("s1", "Ann"), "s2": _acct("s2", "ann")}, [{"id": "d-ann", "username": "ann"}])
    assert p["link"] == [] and len(p["conflict"]) == 2


def test_plan_shows_both_addresses_and_flags_a_difference():
    accounts = {"s1": _acct("s1", "lou", "lou@old.test"), "s2": _acct("s2", "max", "MAX@corp.test")}
    p = link.plan(accounts, [{"id": "d-lou", "username": "lou", "email": "lou@corp.test"},
                             {"id": "d-max", "username": "max", "email": "max@corp.test"}])
    rows = {x["username"]: x for x in p["link"]}
    assert rows["lou"]["email"] == "lou@old.test" and rows["lou"]["directory_email"] == "lou@corp.test"
    assert rows["lou"]["email_differs"] is True and rows["max"]["email_differs"] is False
    assert "1 with another address" in p["summary"]


def test_two_directory_people_with_one_username_link_nobody():
    p = link.plan({"s1": _acct("s1", "kim")}, [{"id": "a", "username": "kim"}, {"id": "b", "username": "KIM"}])
    assert p["link"] == [] and p["duplicate"][0]["username"] == "kim"


def test_after_linking_says_what_the_directory_would_change():
    p = link.plan(ACCOUNTS, PEOPLE)
    copy = {"people": {"sim-elena": {"enabled": 0, "deleted": 0}, "sim-ben": {"enabled": 1, "deleted": 0},
                       "sim-dev": {"enabled": 1, "deleted": 0}},
            "roles": {"sim-ben": {"creator": True}}}
    changes = link.after(p, copy, set(), {"s-dev"})
    assert {(c["username"], c["change"]) for c in changes} == {("elena", "disable"), ("Ben", "creator"), ("dev", "guest")}


class _R:
    def __init__(self, code, body=None):
        self.status_code, self.body = code, body

    def json(self):
        return self.body


def test_apply_sets_dir_id_group_and_sign_in_link(monkeypatch):
    monkeypatch.setattr(link, "IDP", "directory")
    calls = []

    async def call(method, path, **kw):
        calls.append((method, path, kw.get("json")))
        if path == "/group-by-path/poldrix-directory":
            return _R(200, {"id": "g-dir"})
        if path == "/group-by-path/poldrix-local":
            return _R(200, {"id": "g-local"})
        if method == "GET" and path.startswith("/users/"):
            sub = path.split("/")[2]
            return _R(200, {**ACCOUNTS[sub], "attributes": {"locale": ["en"]}})
        return _R(204)
    p = link.plan(ACCOUNTS, PEOPLE)
    with pytest.raises(ValueError):
        run(link.apply(call, p, "not-the-check"))
    assert calls == []
    done = run(link.apply(call, p, p["check"]))
    assert all(x["ok"] for x in done) and len(done) == 2
    put = next(c for c in calls if c[0] == "PUT" and c[1] == "/users/s-elena")
    assert put[2]["attributes"] == {"locale": ["en"], "dir_id": ["sim-elena"]}               # (other attributes kept)
    assert ("PUT", "/users/s-elena/groups/g-dir", None) in calls and ("DELETE", "/users/s-elena/groups/g-local", None) in calls
    fed = next(c for c in calls if c[1] == "/users/s-elena/federated-identity/directory")
    assert fed[2] == {"identityProvider": "directory", "userId": "sim-elena", "userName": "elena"}
    assert not [c for c in calls if "s-admin" in c[1] or "s-cleo" in c[1]]                  # (local and e-mail-only: untouched)


def test_apply_says_when_keycloak_refuses():
    async def call(method, path, **kw):
        if path.startswith("/group-by-path/"):
            return _R(200, {"id": "g"})
        return _R(403) if method == "GET" and path == "/users/s-elena" else _R(200, ACCOUNTS.get(path.split("/")[-1], {})) \
            if method == "GET" else _R(204)
    p = link.plan(ACCOUNTS, PEOPLE)
    done = {x["username"]: x for x in run(link.apply(call, p, p["check"]))}
    assert done["elena"]["ok"] is False and "./poldrix link-directory" in done["elena"]["why"]
    assert done["Ben"]["ok"] is True


def test_export_for_the_simulator():
    accounts = {"s1": _acct("s1", "ann"), "s2": _acct("s2", "bo", enabled=False)}
    out = link.people_of(accounts, {"poldrix-admins": {"s1"}, "poldrix-creators": {"s2"}}, {"Sales": {"s1", "s2"}, "Ops": set()})
    assert out["people"][0] == {"username": "ann", "email": "ann@corp.test", "given": "", "family": "", "enabled": True,
                                "admin": True, "creator": False, "groups": ["Sales"], "dir_id": None}
    assert out["people"][1]["enabled"] is False and out["people"][1]["creator"] is True
    assert out["groups"] == [{"name": "Ops", "members": []}, {"name": "Sales", "members": ["ann", "bo"]}]


def test_a_sign_in_link_that_exists_counts_only_when_it_is_this_accounts(monkeypatch):
    monkeypatch.setattr(link, "IDP", "directory")
    theirs = {"s-elena": [{"identityProvider": "directory", "userId": "sim-elena"}], "s-ben": []}

    async def call(method, path, **kw):
        if path.startswith("/group-by-path/"):
            return _R(200, {"id": "g"})
        if path.endswith("/federated-identity/directory"):
            return _R(409)                                                   # (Keycloak: exists already)
        if path.endswith("/federated-identity"):
            return _R(200, theirs[path.split("/")[2]])
        if method == "GET":
            return _R(200, ACCOUNTS[path.split("/")[2]])
        return _R(204)
    p = link.plan(ACCOUNTS, PEOPLE)
    done = {x["username"]: x for x in run(link.apply(call, p, p["check"]))}
    assert done["elena"]["ok"] is True                                       # (the link there is hers: fine)
    assert done["Ben"]["ok"] is False and "linked to another account" in done["Ben"]["why"]


def test_the_mcp_tool_never_links_admins_or_local_accounts(monkeypatch):
    from app import config, mcp_server
    from app.directory import kc
    monkeypatch.setattr(config, "ADMIN_USER", "root")

    async def local(name):
        assert name == "poldrix-local"
        return {"s-ops": _acct("s-ops", "ops")}
    monkeypatch.setattr(kc, "group_members", local)
    accounts = {"s-root": _acct("s-root", "root"), "s-ops": _acct("s-ops", "ops"), "s-amy": _acct("s-amy", "amy"),
                "s-bo": _acct("s-bo", "bo")}
    keep = run(mcp_server._break_glass(accounts, {"poldrix-admins": {"s-amy", "s-ops"}}))
    people = [{"id": f"d-{n}", "username": n} for n in ("root", "ops", "amy", "bo")]
    p = link.plan(accounts, people, {"poldrix-admins": {"s-amy", "s-ops"}}, keep)
    assert [x["username"] for x in p["link"]] == ["bo"]
    assert sorted(x["username"] for x in p["local"]) == ["amy", "ops", "root"]
