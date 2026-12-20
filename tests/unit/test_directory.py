"""The directory (docs/directory.md): the copy, the one apply engine with each source's shapes, governance and workspace
roles from groups, a failed read changing nothing and the break-glass admins never touched, without Keycloak or Lakekeeper
(a small fake of each)."""
import asyncio
import base64
import json

import pytest

from app import auth, db, directory, groups, services as svc
from app.services import ApiError
from app.directory import engine, kc, manage

run = asyncio.run


def _user(sub="ad", groups_=("poldrix-admins",)):
    claims = base64.urlsafe_b64encode(json.dumps({"sub": sub, "groups": list(groups_)}).encode()).decode().rstrip("=")
    return auth.User(sid="s", sub=sub, username=sub, name=sub, token=f"x.{claims}.y")


class _R:
    def __init__(self, code, body=None, headers=None):
        self.status_code, self.body, self.headers, self.text = code, body, headers or {}, ""

    def json(self):
        return self.body


class FakeKeycloak:
    """The admin calls the engine makes: groups by path and their members, accounts (made, changed, disabled, signed out,
    found by dir_id), group memberships and sign-in links. Every change is in `changes`."""
    GROUPS = ("poldrix-directory", "poldrix-admins", "poldrix-creators", "poldrix-guests", "poldrix-local")

    def __init__(self):
        self.users: dict[str, dict] = {}
        self.members: dict[str, set[str]] = {g: set() for g in self.GROUPS}
        self.changes: list[tuple] = []
        self.links: dict[str, dict] = {}
        self.n = 0
        self.down = False
        self.link_refused = False
        self.links_unreadable = False
        self.logout_refused = False
        self.consents: dict[str, list[str]] = {}

    def add(self, username, dir_id=None, groups_=("poldrix-guests",), enabled=True):
        self.n += 1
        sub = f"00000000-0000-4000-8000-{self.n:012d}"
        self.users[sub] = {"id": sub, "username": username, "email": f"{username}@x.test", "enabled": enabled,
                           "attributes": {"dir_id": [dir_id]} if dir_id else {}}
        for g in groups_ + (("poldrix-directory",) if dir_id else ()):
            self.members[g].add(sub)
        return sub

    async def __call__(self, method, path, **kw):
        if self.down:
            raise kc.ApiError("Keycloak is down (a test)")
        parts = path.strip("/").split("/")
        if parts[0] == "group-by-path":
            name = "/".join(parts[1:])
            return _R(200, {"id": "g-" + name}) if name in self.members else _R(404)
        if parts[0] == "groups" and parts[2:] == ["members"]:
            subs = sorted(self.members[parts[1][2:] if parts[1].startswith("g-") else parts[1]])
            return _R(200, [self.users[s] for s in subs][kw.get("params", {}).get("first", 0):])
        if parts[0] == "users" and len(parts) == 1 and method == "GET":
            want = kw["params"]["q"].split(":", 1)[1]
            return _R(200, [u for u in self.users.values() if (u["attributes"].get("dir_id") or [""])[0] == want])
        if parts[0] == "users" and len(parts) == 1 and method == "POST":
            body = kw["json"]
            if any(u["username"] == body["username"] or (body.get("email") and u["email"] == body["email"]) for u in self.users.values()):
                return _R(409)
            sub = self.add(body["username"], body["attributes"]["dir_id"][0], tuple(g for g in body["groups"] if g != "poldrix-directory"))
            self.users[sub]["email"] = body.get("email") or ""
            self.changes.append(("make", body["username"]))
            return _R(201, headers={"Location": f"http://kc/admin/realms/poldrix/users/{sub}"})
        sub = parts[1]
        if len(parts) == 2 and method == "GET":
            return _R(200, self.users[sub]) if sub in self.users else _R(404)
        if len(parts) == 2 and method == "PUT":
            self.users[sub].update(kw["json"])
            self.changes.append(("put", self.users[sub]["username"], tuple(sorted(kw["json"]))))
            return _R(204)
        if parts[2:] == ["logout"]:
            if self.logout_refused:
                return _R(500)
            self.changes.append(("logout", self.users[sub]["username"]))
            return _R(204)
        if parts[2] == "groups":
            g = parts[3][2:] if parts[3].startswith("g-") else parts[3]
            (self.members[g].add if method == "PUT" else self.members[g].discard)(sub)
            self.changes.append((method, self.users[sub]["username"], g))
            return _R(204)
        if parts[2] == "federated-identity":
            if method == "GET" and self.links_unreadable:
                return _R(503)
            if method == "GET":
                return _R(200, [self.links[sub]] if sub in self.links else [])
            if sub in self.links or any(link["userId"] == kw["json"]["userId"] for link in self.links.values()):
                return _R(409)                                              # (as Keycloak: the account's, or the subject's, taken)
            if self.link_refused:
                return _R(500)
            self.links[sub] = kw["json"]
            return _R(204)
        if parts[2] == "consents":
            if method == "GET":
                return _R(200, [{"clientId": c} for c in self.consents.get(sub, [])])
            self.consents[sub].remove(parts[3])
            self.changes.append(("consent revoked", self.users[sub]["username"], parts[3]))
            return _R(204)
        raise AssertionError(f"unexpected Keycloak call {method} {path}")


@pytest.fixture
def realm(monkeypatch):
    from app import tablesecurity
    directory.init()
    groups.init()
    tablesecurity.init()                     # (a group's rules are read from it: run on its own, nothing else makes it)
    with db.conn() as c:
        for t in ("dir_people", "dir_roles", "dir_groups", "dir_members", "dir_links", "dir_state", "dir_disabled",
                  "dir_adopt_requests",
                  "dir_admin_asked", "dir_clashes", "dir_signin_ok", "dir_todos", "dir_paused", "group_roles", "group_grants",
                  "domain_group_roles", "domain_group_grants", "people_groups", "people_group_members"):
            c.execute(f"delete from {t}")
    fake = FakeKeycloak()
    monkeypatch.setattr(kc, "call", fake)
    kc._gids.clear()
    monkeypatch.setattr(kc, "IDP", "directory")
    from app import datagov, tokens
    tokens.init()
    datagov.init()

    async def members(gid):
        return [{"sub": s, "email": fake.users[s]["email"], "name": fake.users[s]["username"]} for s in sorted(fake.members.get(gid, ()))]
    monkeypatch.setattr(groups, "_members", members)

    async def nothing(*a, **kw):
        return False
    monkeypatch.setattr(groups, "sync", nothing)
    from app import tablesecurity
    monkeypatch.setattr(tablesecurity, "groups_changed", nothing)
    for m in (engine, directory):
        monkeypatch.setattr(m, "CONNECTED", True, raising=False)
    monkeypatch.setattr(engine, "SOURCE", "sim")
    monkeypatch.setattr(engine, "PUSHED", True)
    monkeypatch.setattr(directory, "PUSHED", True)
    yield fake


def _person(pid, ext, username, enabled=True, deleted=False, admin=False, creator=False):
    with db.conn() as c:
        directory.put_person(c, pid, ext, username=username, email=f"{username}@x.test", name=username.title(),
                             given=username.title(), family="Test", enabled=enabled, deleted=deleted)
        directory.put_roles(c, pid, admin, creator)


def _group(gid, name, members):
    with db.conn() as c:
        c.execute("insert or replace into dir_groups values (?,?,?,0,0)", (gid, gid, name))
        c.execute("delete from dir_members where group_id=?", (gid,))
        c.executemany("insert into dir_members values (?,?)", [(gid, m) for m in members])


# ── the copy ──────────────────────────────────────────────────────────────────────────────────────────────────────────
def test_copy_resolves_nested_groups_and_role_groups(realm, monkeypatch):
    _person("p1", "e1", "ann")
    _person("p2", "e2", "bob")
    _person("p3", "e3", "cat", deleted=True)
    _group("g1", "Sales", ["p1", "g2"])
    _group("g2", "Sales EU", ["p2", "p3", "g1"])          # (a loop: g1 ⊂ g2 ⊂ g1)
    _group("g3", "Poldrix.Creator", ["g2"])
    c = directory.copy()
    assert c["members"]["g1"] == {"e1", "e2"} and c["members"]["g2"] == {"e1", "e2"}
    assert c["roles"]["e2"] == {"admin": False, "creator": True}           # (through a role group: pushed sources)
    monkeypatch.setattr(directory, "PUSHED", False)
    assert "e2" not in directory.copy()["roles"]                           # (non-pushed sources: explicit roles only)


# ── accounts: decisions ───────────────────────────────────────────────────────────────────────────────────────────────
def _u(enabled=True, deleted=False):
    return {"enabled": 1 if enabled else 0, "deleted": 1 if deleted else 0, "username": "x"}


def test_plan_people_scim_shapes():
    accts = {"e1": {"id": "s1"}, "e2": {"id": "s2", "enabled": False}, "e3": {"id": "s3"}, "e4": {"id": "s4"}}
    users = {"e1": _u(enabled=False), "e2": _u(), "e3": _u(deleted=True), "e4": _u()}
    acts = engine.plan_people(accts, users, {"e4": {"creator": True}}, {"s2"}, set(), set(), label="the test directory")
    assert ("disable", "s1", "disabled in the test directory") in acts
    assert ("enable", "s2", "enabled again in the test directory") in acts
    assert ("disable", "s3", "deleted in the test directory") in acts
    assert ("creator", "s4", "a creator in the test directory") in acts


def test_admin_change_signs_out_once():
    accts, users = {"e1": {"id": "s1"}}, {"e1": _u()}
    roles = {"e1": {"admin": True}}
    assert [a[0] for a in engine.plan_people(accts, users, roles, set(), set(), set(), {})] == ["signout"]
    # signed out for it already (their next sign-in hasn't brought the role yet): not again every minute
    assert engine.plan_people(accts, users, roles, set(), set(), set(), {"s1": True}) == []
    # taken away again since: asked again
    assert [a[0] for a in engine.plan_people(accts, users, {}, set(), {"s1"}, set(), {"s1": True})] == ["signout"]


def test_new_accounts_only_for_enabled_people_without_one_and_no_clash():
    users = {"e1": _u(), "e2": _u(enabled=False), "e3": _u(), "e4": _u()}
    assert engine.plan_new_accounts(users, {"e3": {"id": "s3"}}, {"e4"}) == ["e1"]


# ── accounts: a whole round ───────────────────────────────────────────────────────────────────────────────────────────
def test_round_makes_accounts_disables_and_never_touches_break_glass(realm):
    glass = realm.add("admin", None, ("poldrix-admins",))                 # (local: no dir_id)
    elena = realm.add("elena", "e-elena", ("poldrix-guests",))
    _person("p-elena", "e-elena", "elena", enabled=False)
    _person("p-new", "e-new", "newbie", creator=True)
    _person("p-admin", "e-admin", "admin")                                  # (the directory has an "admin" too: a clash)
    res = run(engine.sync_once())
    assert res["accounts_made"] == 1 and ("make", "newbie") in realm.changes
    new = next(s for s, u in realm.users.items() if u["username"] == "newbie")
    assert new in realm.members["poldrix-creators"] and new in realm.members["poldrix-directory"]
    assert realm.links[new] == {"identityProvider": "directory", "userId": "e-new", "userName": "newbie"}
    assert realm.users[elena]["enabled"] is False and ("logout", "elena") in realm.changes
    assert db.q("select 1 from dir_disabled where sub=?", elena)
    assert any(t["key"] == f"handover:{elena}" for t in engine.todos())
    clash = db.q("select * from dir_clashes")
    assert [c["username"] for c in clash] == ["admin"] and "link it" in clash[0]["why"]
    assert not [c for c in realm.changes if c[1] == "admin"]               # (the break-glass admin: nothing at all)
    linked = realm.add("admin2", "e-linked")                                # (a clash linked since: listed no more)
    db.x("insert into dir_clashes values ('e-linked', 'admin2', 'no account made: x', 0)")
    run(engine.make_accounts({"e-linked": realm.users[linked]}, directory.copy()))
    assert not db.q("select 1 from dir_clashes where ext_id='e-linked'")
    assert realm.users[glass]["enabled"] is True
    # enabled again in the directory: enabled again here, and the to-do is done
    _person("p-elena", "e-elena", "elena", enabled=True)
    run(engine.sync_once())
    assert realm.users[elena]["enabled"] is True and not [t for t in engine.todos() if t["key"] == f"handover:{elena}"]


def test_an_id_on_two_accounts_changes_neither_and_is_reported(realm):
    a, b = realm.add("gus", "e-gus"), realm.add("gus2", "e-gus")            # (one directory id on two accounts)
    _person("p-gus", "e-gus", "gus", enabled=False)
    res = run(engine.sync_once())
    assert res["twins"] == 1 and res["accounts_made"] == 0
    assert realm.users[a]["enabled"] is True and realm.users[b]["enabled"] is True and realm.changes == []
    row = db.q("select * from dir_clashes where ext_id='e-gus'")[0]
    assert "2 accounts have this directory id (gus, gus2)" in row["why"]
    assert any(c["username"] == "gus" for c in manage.status()["clashes"])
    realm.users[b]["attributes"] = {}                                       # (an admin took it off the wrong one)
    run(engine.sync_once())
    assert realm.users[a]["enabled"] is False and not db.q("select 1 from dir_clashes where ext_id='e-gus'")


def test_a_missing_sign_in_link_is_made_again_or_reported(realm):
    _person("p-hal", "e-hal", "hal")
    realm.link_refused = True                                               # (made, but its link failed)
    run(engine.sync_once())
    hal = next(s for s, u in realm.users.items() if u["username"] == "hal")
    assert hal not in realm.links and "hal" in db.q("select why from dir_clashes where ext_id='e-hal'")[0]["why"]
    realm.link_refused = False
    run(engine.sync_once())                                                 # (the next round links it)
    assert realm.links[hal]["userId"] == "e-hal" and not db.q("select 1 from dir_clashes where ext_id='e-hal'")
    assert db.q("select ext_id from dir_signin_ok where sub=?", hal)[0]["ext_id"] == "e-hal"
    # the directory's sign-in for that id linked to another account: never "fine", a clash
    ivy = realm.add("ivy", "e-ivy")
    realm.links["someone-else"] = {"identityProvider": "directory", "userId": "e-ivy", "userName": "x"}
    _person("p-ivy", "e-ivy", "ivy")
    run(engine.sync_once())
    assert ivy not in realm.links and "another account" in db.q("select why from dir_clashes where ext_id='e-ivy'")[0]["why"]


def test_a_link_keycloak_cant_report_is_not_taken_as_checked(realm):
    """Keycloak can't list an account's sign-in links (an error answer): nothing is known, so nothing is recorded as
    checked (else the account's missing link would wait a day) and nothing is reported; the next round asks again."""
    kay = realm.add("kay", "e-kay")                                         # (an account without its link)
    _person("p-kay", "e-kay", "kay")
    realm.links_unreadable = True
    run(engine.sync_once())
    assert not db.q("select 1 from dir_signin_ok where sub=?", kay) and kay not in realm.links
    assert not db.q("select 1 from dir_clashes where ext_id='e-kay'")
    realm.links_unreadable = False
    run(engine.sync_once())                                                 # (the next round: it can say, the link is made)
    assert realm.links[kay]["userId"] == "e-kay"
    assert db.q("select ext_id from dir_signin_ok where sub=?", kay)[0]["ext_id"] == "e-kay"


def test_admin_taken_away_ends_tokens_and_offline_sessions(realm):
    jo = realm.add("jo", "e-jo", ("poldrix-admins",))
    realm.consents[jo] = ["oauth2-proxy", "studio"]
    db.x("insert into tokens (id, hash, sub, username) values ('pat-jo', 'h', ?, 'jo')", jo)
    db.x("insert into sessions (id, sub) values ('sid-jo', ?)", jo)
    _person("p-jo", "e-jo", "jo", admin=False)                              # (no longer an admin in the directory)
    run(engine.sync_once())
    assert ("logout", "jo") in realm.changes and realm.consents[jo] == []
    assert not db.q("select 1 from tokens where sub=?", jo) and not db.q("select 1 from sessions where sub=?", jo)


def test_a_disable_holds_when_the_sign_out_fails(realm):
    lee = realm.add("lee", "e-lee")
    _person("p-lee", "e-lee", "lee", enabled=False)
    realm.logout_refused = True
    run(engine.sync_once())
    assert realm.users[lee]["enabled"] is False and db.q("select 1 from dir_disabled where sub=?", lee)
    _person("p-lee", "e-lee", "lee", enabled=True)                         # (and so enabled again by the directory)
    realm.logout_refused = False
    run(engine.sync_once())
    assert realm.users[lee]["enabled"] is True


def test_how_someone_signed_in_decides_not_the_account(realm, monkeypatch):
    from app import audit, mailer
    told, woke = [], []
    monkeypatch.setattr(audit, "record", lambda *a, **kw: told.append(a[3]))
    monkeypatch.setattr(mailer, "enabled", lambda: False)
    monkeypatch.setattr(engine, "soon", lambda: woke.append(1))
    run(engine.signed_in({"sub": "a", "preferred_username": "ann", "identity_provider": "directory", "dir_id": "e-1"}))
    assert woke == [1] and told == []
    # a directory account that signed in with a password here (somebody gave it one): told, louder
    run(engine.signed_in({"sub": "b", "preferred_username": "bob", "sign_in": "directory", "dir_id": "e-2"}))
    assert "signed in with a password" in told[-1]
    run(engine.signed_in({"sub": "c", "preferred_username": "admin"}))
    assert "break-glass" in told[-1] and woke == [1]


def test_pushed_accounts_never_have_a_verified_address(realm, monkeypatch):
    _person("p-kim", "e-kim", "kim")
    seen = []
    fake = kc.call

    async def spy(method, path, **kw):
        if method in ("POST", "PUT") and path.startswith("/users") and "json" in kw:
            seen.append(kw["json"])
        return await fake(method, path, **kw)
    monkeypatch.setattr(kc, "call", spy)
    run(engine.sync_once())
    kim = next(s for s, u in realm.users.items() if u["username"] == "kim")
    db.x("update dir_people set email='kim.new@x.test' where id='p-kim'")
    run(engine.update_accounts({"e-kim": realm.users[kim]}, directory.copy()))
    made = next(b for b in seen if b.get("username") == "kim")
    assert made["emailVerified"] is False
    assert any(b.get("email") == "kim.new@x.test" and b.get("emailVerified") is False for b in seen)


def test_enable_again_only_who_the_directory_disabled(realm):
    sub = realm.add("dan", "e-dan", enabled=False)                         # (an admin disabled him in Poldrix)
    _person("p-dan", "e-dan", "dan")
    run(engine.sync_once())
    assert realm.users[sub]["enabled"] is False


def test_failed_read_changes_nothing(realm, monkeypatch):
    sub = realm.add("eve", "e-eve")
    _person("p-eve", "e-eve", "eve", enabled=False)
    realm.down = True
    with pytest.raises(Exception):
        run(engine.sync_once())
    realm.down = False
    assert realm.users[sub]["enabled"] is True and realm.changes == []
    assert "down" in directory.state("error")


def test_leavers_schedules_pause_and_come_back(realm):
    from app import pipelines as pl
    pl.init()
    pid = db.x("insert into pipelines (project_id, name, steps, schedule, created_by, created_at, settings) values (?,?,?,?,?,?,?)",
               "ws-1", "Nightly", "[]", "0 6 * * *", "frank", 1.0, json.dumps({"schedules": [{"cron": "0 6 * * *", "tz": "", "start": "", "end": ""}]}))
    sub = realm.add("frank", "e-frank")
    _person("p-frank", "e-frank", "frank", enabled=False)
    run(engine.sync_once())
    assert pl.schedules_of(pl.get("ws-1", pid))[0].get("on") is False
    assert "1 pipeline schedule" in next(t["text"] for t in engine.todos() if t["key"] == f"handover:{sub}")
    _person("p-frank", "e-frank", "frank", enabled=True)
    run(engine.sync_once())
    assert pl.schedules_of(pl.get("ws-1", pid))[0].get("on", True) is not False
    db.x("delete from pipelines where id=?", pid)


def test_groups_brought_in_follow_the_directory(realm):
    ann, bob = realm.add("ann", "e-ann"), realm.add("bob", "e-bob")
    realm.members["pg-sales"] = {bob}
    _person("p-ann", "e-ann", "ann")
    _person("p-bob", "e-bob", "bob")
    _group("dg-sales", "Sales", ["p-ann"])
    db.x("insert into dir_links values ('pg-sales', 'dg-sales', 'Sales', 'ad', 0, 0)")
    run(engine.sync_once())
    assert realm.members["pg-sales"] == {ann}
    _group("dg-sales", "Sales", [])
    db.x("update dir_groups set deleted=1 where id='dg-sales'")
    run(engine.sync_once())
    assert realm.members["pg-sales"] == set() and db.q("select gone from dir_links")[0]["gone"] == 1


# ── workspace roles from groups ───────────────────────────────────────────────────────────────────────────────────────
def _poldrix_group(gid, name, subs):
    with db.conn() as c:
        c.execute("insert or replace into people_groups values (?,?,0)", (gid, name))
        c.execute("delete from people_group_members where group_id=?", (gid,))
        c.executemany("insert into people_group_members values (?,?,?,?)", [(gid, s, f"{s}@x.test", s) for s in subs])


def test_workspace_roles_from_groups(realm, monkeypatch):
    roles = {"ws-a": {"oidc~hand": "admin"}}

    async def ops():
        return _user("ops")

    async def get_roles(_ops, pid):
        return dict(roles.get(pid, {}))

    async def add(_ops, pid, who, role):
        roles.setdefault(pid, {})[who] = role

    async def remove(_ops, pid, who):
        roles[pid].pop(who)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "roles", get_roles)
    monkeypatch.setattr(svc, "add_member", add)
    monkeypatch.setattr(svc, "set_role", add)
    monkeypatch.setattr(svc, "remove_member", remove)
    _poldrix_group("pg-fin", "Finance", ["s-1", "hand"])
    db.x("insert into group_roles values ('ws-a', 'pg-fin', 'viewer', 'ad', 0)")
    assert run(engine.apply_grants()) == 1
    assert roles["ws-a"] == {"oidc~hand": "admin", "oidc~s-1": "viewer"}      # (a role given by hand stays as it is)
    _poldrix_group("pg-fin", "Finance", ["hand"])
    run(engine.apply_grants())
    assert roles["ws-a"] == {"oidc~hand": "admin"}


# ── governance roles from groups ──────────────────────────────────────────────────────────────────────────────────────
def test_plan_domain_roles():
    desired = {(1, "a", "owner"), (1, "b", "steward"), (2, "c", "steward")}
    current = {(1, "a", "owner"), (1, "x", "owner"), (1, "d", "steward"), (1, "e", "steward")}
    made = {(1, "a", "owner"), (1, "d", "steward"), (2, "c", "steward"), (1, "f", "steward")}
    acts = engine.plan_domain_roles(desired, current, made)
    assert ("add", 1, "b", "steward") in acts                     # (joined the group)
    assert ("remove", 1, "d", "steward") in acts                  # (left it: the role it gave goes)
    assert ("forget", 2, "c", "steward") in acts                  # (taken away by hand while in the group: not given back)
    assert ("forget", 1, "f", "steward") in acts                  # (gone already)
    assert not [x for x in acts if x[2] in ("a", "x", "e")]       # (named by hand, or already right: as they are)


def test_domain_roles_from_groups_and_the_ownerless_todo(realm):
    from app import datagov
    datagov.init()
    did = datagov.save_domain(None, "Sales domain", "", "ad")
    _poldrix_group("pg-own", "Sales leads", ["s-lead"])
    _poldrix_group("pg-stw", "Sales data", ["s-st1", "s-st2"])
    run(manage.set_domain_group(_user(), did, "pg-own", "owner"))
    run(manage.set_domain_group(_user(), did, "Sales data", "steward"))
    run(engine.apply_domain_roles())
    d = datagov.domain(did)
    assert [p["sub"] for p in d["owners"]] == ["s-lead"] and {p["sub"] for p in d["stewards"]} == {"s-st1", "s-st2"}
    assert d["owners"][0]["by"] == "group Sales leads"
    # a role a group gives isn't taken off by hand (the group would give it back): the page offers no Remove, the server refuses
    st2 = next(p for p in d["stewards"] if p["sub"] == "s-st2")
    with pytest.raises(svc.ApiError, match="through the group Sales data"):
        datagov.set_person(did, st2, "steward", False, "ad")
    from app.main import tpl
    src = tpl.env.loader.get_source(tpl.env, "governance_domain.html")[0]
    part = src[src.index('<div class="gov-people">'):src.index("{% if gview %}")]
    html = tpl.env.from_string("{% macro people_pick() %}<pick>{{ varargs | length }}{{ kwargs | length }}{% endmacro %}" + part).render(
        d={**d, "owners": d["owners"] + [{"sub": "s-own2", "name": "Olga", "by": "ad"}]}, powers={"admin"}, owner_or_admin=True,
        role_groups=[{"group_id": "pg-stw", "name": "Sales data", "role": "steward", "members": 2, "directory": False}], all_groups=[])
    assert 'aria-label="Remove Olga as owner"' in html
    stewards = html.split('id="stewards"')[1]
    assert 'aria-label="Remove the group Sales data as stewards"' in stewards and "Remove s-st" not in stewards
    assert stewards.count('aria-label="Remove') == 1 and stewards.count('class="via-group"') == 2      # (its people, indented under it)
    assert stewards.index("Sales data") < stewards.index('class="via-group"')
    _poldrix_group("pg-stw", "Sales data", ["s-st1"])
    _poldrix_group("pg-own", "Sales leads", [])
    run(engine.apply_domain_roles())
    d = datagov.domain(did)
    assert {p["sub"] for p in d["stewards"]} == {"s-st1"} and d["owners"] == []
    assert any(t["key"] == f"ownerless:{did}" and "Sales domain" in t["text"] for t in engine.todos())
    with pytest.raises(svc.Forbidden):                             # (owners: platform admins name them)
        run(manage.set_domain_group(_user("g", ()), did, "pg-own", "owner"))
    datagov.delete_domain(did)


def test_the_handover_todo_names_the_person_and_counts_in_words(realm):
    engine.handover_todo("s-h", "Harry Test", "disabled in the test directory", 0)
    db.x("insert into domain_people values (?,?,?,?,?,?)", 7, "s-h2", "Harry Two", "steward", "admin", 0) if db.q(
        "select name from sqlite_master where name='domain_people'") else None
    t = next(t["text"] for t in engine.todos() if t["key"] == "handover:s-h")
    assert t.startswith("Harry Test was disabled") and "roles" not in t
    if db.q("select name from sqlite_master where name='domain_people'"):
        engine.handover_todo("s-h2", "Harry Two", "disabled in the test directory", 0)
        t2 = next(t["text"] for t in engine.todos() if t["key"] == "handover:s-h2")
        assert "Hand over what they look after: 1 domain role." in t2


def test_only_a_workspaces_admins_give_groups_a_role(monkeypatch):
    # (the grants are made with Studio's own rights: a member must not give a group they're in the admin role)
    from app import audit, dataroles
    db.init()
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    monkeypatch.setattr(engine, "soon", lambda: None)

    async def ok(*a, **k):
        return None
    monkeypatch.setattr(svc, "require", ok)
    monkeypatch.setattr(groups, "find", lambda gid: {"id": gid, "name": "All staff", "members": ["m"]})
    roles = {"m": "member", "a": "admin"}

    async def role_of(user, pid):
        return roles[user.sub]
    monkeypatch.setattr(dataroles, "role_of", role_of)
    member = auth.User(sid="", sub="m", username="m", name="", token="t")
    with pytest.raises(svc.ApiError, match="admins give groups"):
        run(manage.set_group_role(member, "p", "g1", "admin"))
    admin = auth.User(sid="", sub="a", username="a", name="", token="t")
    assert run(manage.set_group_role(admin, "p", "g1", "contributor"))["role"] == "contributor"


def test_a_group_made_here_is_adopted_keeping_itself_and_its_rules(realm, monkeypatch):
    # (an installation's own groups, named in row rules and roles, come to follow the directory's groups of the same name)
    from app import audit
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    monkeypatch.setattr(manage, "need_connected", lambda: None)
    monkeypatch.setattr(manage, "SOURCE", "sim")
    monkeypatch.setattr(engine, "soon", lambda: None)
    monkeypatch.setattr(groups, "_platform_admin", lambda u: u.sub == "admin")
    monkeypatch.setattr(groups, "_roles", lambda u, did: set())
    ann = realm.add("ann", "e-ann")
    bob = realm.add("bob", "e-bob")
    old = realm.add("old")                                                  # (local: no dir_id)
    with db.conn() as c:
        c.execute("insert into people_groups (id, name, read_at) values ('pg1', 'Sales managers', 0)")
        c.executemany("insert into people_group_members values ('pg1',?,?,?)", [(ann, "ann@x.test", "Ann"), (old, "old@x.test", "Old")])
    realm.members["pg1"] = {ann, old}                                      # (Keycloak's side of the same group)
    _person("p-ann", "e-ann", "ann")
    _person("p-bob", "e-bob", "bob")
    _group("dg1", "Sales managers", ["p-ann", "p-bob"])
    admin = auth.User(sid="", sub="admin", username="admin", name="", token="t")
    nobody = auth.User(sid="", sub="n", username="n", name="", token="t")
    with pytest.raises(svc.ApiError):
        run(manage.adopt(nobody, "Sales managers", "dg1"))
    plan = run(manage.adopt(admin, "Sales managers", "dg1"))
    assert plan["applied"] is False and plan["join"] == ["bob"] and plan["leave"] == ["Old"] and plan["stay"] == 1
    assert not db.q("select 1 from dir_links")                              # (a plan changes nothing)
    with pytest.raises(svc.ApiError, match="plan_id"):
        run(manage.adopt(admin, "group:pg1", "dg1", apply=True))              # (the plan first)
    assert plan["needs_approval"] is False and plan["grants"] == {"workspace_roles": [], "domain_roles": [], "rules": []}
    done = run(manage.adopt(admin, "group:pg1", "dg1", apply=True, plan_id=plan["plan_id"]))
    assert done["applied"] and db.q("select group_id from dir_links where dir_group='dg1'")[0]["group_id"] == "pg1"
    with pytest.raises(svc.ApiError, match="already"):
        run(manage.adopt(admin, "Sales managers", "dg1"))
    run(engine.apply_groups(run(kc.accounts()), directory.copy()))          # (the next round: members follow the directory's)
    assert realm.members.get("pg1") == {ann, bob}


def test_a_group_that_gives_something_is_adopted_only_when_someone_else_approves(realm, monkeypatch):
    """Linking a group that carries workspace roles, domain roles or rules to a directory group decides who gets them: as for
    a member change, someone other than the proposer answers it, for exactly that plan."""
    from app import audit, datagov
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    monkeypatch.setattr(manage, "need_connected", lambda: None)
    monkeypatch.setattr(manage, "SOURCE", "sim")
    monkeypatch.setattr(engine, "soon", lambda: None)
    monkeypatch.setattr(groups, "_platform_admin", lambda u: u.sub in ("admin", "admin2"))
    monkeypatch.setattr(groups, "_roles", lambda u, did: set())

    async def names(pid=None):
        return {"ws1": "Sales"}
    monkeypatch.setattr(datagov, "workspace_names", names)
    ann = realm.add("ann", "e-ann")
    realm.add("bob", "e-bob")
    with db.conn() as c:
        c.execute("insert into people_groups (id, name, read_at) values ('pg2', 'Finance', 0)")
        c.execute("insert into people_group_members values ('pg2',?,?,?)", (ann, "ann@x.test", "Ann"))
        c.execute("insert into group_roles values ('ws1', 'pg2', 'contributor', 'admin', 0)")
    realm.members["pg2"] = {ann}
    _person("p-ann", "e-ann", "ann")
    _person("p-bob", "e-bob", "bob")
    _group("dg2", "Finance", ["p-ann", "p-bob"])
    admin = auth.User(sid="", sub="admin", username="admin", name="", token="t")
    admin2 = auth.User(sid="", sub="admin2", username="admin2", name="", token="t")
    plan = run(manage.adopt(admin, "Finance", "dg2"))
    assert plan["needs_approval"] and plan["grants"]["workspace_roles"] == [{"workspace": "Sales", "role": "contributor"}]
    out = run(manage.adopt(admin, "Finance", "dg2", apply=True, plan_id=plan["plan_id"]))
    assert out["applied"] is False and out["proposed"] and not db.q("select 1 from dir_links where group_id='pg2'")
    rid = out["request"]
    with pytest.raises(svc.ApiError, match="waiting"):
        run(manage.adopt(admin, "Finance", "dg2", apply=True, plan_id=plan["plan_id"]))
    with pytest.raises(svc.ApiError, match="own proposal"):
        run(manage.answer_adoption(admin, rid, True))
    with pytest.raises(svc.ApiError):
        run(manage.answer_adoption(auth.User(sid="", sub="n", username="n", name="", token="t"), rid, True))
    assert [r["request"] for r in manage.adoption_requests(admin2)] == [rid]
    # what the group gives changed after it was proposed: the old proposal can't be approved
    db.x("update group_roles set role='admin' where group_id='pg2'")
    with pytest.raises(svc.ApiError, match="proposing again"):
        run(manage.answer_adoption(admin2, rid, True))
    assert db.q("select status from dir_adopt_requests where id=?", rid)[0]["status"] == "outdated"
    assert not db.q("select 1 from dir_links where group_id='pg2'")
    # who's in the directory group changed after it was proposed (bob left, carl joined): a new plan is needed
    realm.add("carl", "e-carl")
    _person("p-carl", "e-carl", "carl")
    plan = run(manage.adopt(admin, "Finance", "dg2"))
    rid = run(manage.adopt(admin, "Finance", "dg2", apply=True, plan_id=plan["plan_id"]))["request"]
    _group("dg2", "Finance", ["p-ann", "p-carl"])
    with pytest.raises(svc.ApiError, match="proposing again"):
        run(manage.answer_adoption(admin2, rid, True))
    assert db.q("select status from dir_adopt_requests where id=?", rid)[0]["status"] == "outdated"
    # who's in the Poldrix group changed after it was proposed: a new plan too
    plan = run(manage.adopt(admin, "Finance", "dg2"))
    assert plan["join"] == ["carl"]
    rid = run(manage.adopt(admin, "Finance", "dg2", apply=True, plan_id=plan["plan_id"]))["request"]
    db.x("delete from people_group_members where group_id='pg2'")
    with pytest.raises(svc.ApiError, match="proposing again"):
        run(manage.answer_adoption(admin2, rid, True))
    assert not db.q("select 1 from dir_links where group_id='pg2'")
    db.x("insert into people_group_members values ('pg2',?,?,?)", ann, "ann@x.test", "Ann")
    # the same members in another order make the same plan
    from app.directory.manage import _fingerprint
    g = manage.grants("pg2")
    assert _fingerprint("pg2", "dg2", g, ["a", "b"], ["c", "d"]) == _fingerprint("pg2", "dg2", g, ["b", "a"], ["d", "c"])
    # proposed again with the new plan, and approved by someone else
    plan = run(manage.adopt(admin, "Finance", "dg2"))
    rid = run(manage.adopt(admin, "Finance", "dg2", apply=True, plan_id=plan["plan_id"]))["request"]
    with pytest.raises(svc.ApiError, match="why"):
        run(manage.answer_adoption(admin2, rid, False))
    done = run(manage.answer_adoption(admin2, rid, True))
    assert done["status"] == "approved" and db.q("select by from dir_links where group_id='pg2'")[0]["by"] == "admin"


def test_a_group_following_the_directory_says_so_and_takes_no_proposals(realm):
    """The domain page: a group linked to a directory group names it, and offers no proposals (they'd be refused)."""
    from app.web import governance as gw
    from app.main import tpl
    _person("p-ann", "e-ann", "ann")
    _group("dg-care", "Customer care", ["p-ann"])
    db.x("insert into dir_links values ('pg-care', 'dg-care', 'Customer care', 'ad', 0, 0)")
    dgroups = [{"id": "pg-care", "ref": "care", "name": "Customer care", "members": [{"name": "Ann", "email": "ann@x.test", "sub": "s-ann"}]},
               {"id": "pg-own", "ref": "own", "name": "Credit reviewers", "members": [{"name": "Bob", "email": "bob@x.test", "sub": "s-bob"}]}]
    linked = gw._linked(dgroups)
    assert set(linked) == {"pg-care"} and linked["pg-care"]["name"] == "Customer care"
    src = tpl.env.loader.get_source(tpl.env, "governance_domain.html")[0]
    part = src[src.index('{% if gview %}\n<section class="panel pad domain-groups"'):src.index("<section role=\"tabpanel\" id=\"tab-settings\"")]
    html = tpl.env.from_string("{% macro people_pick() %}<pick>{{ varargs | length }}{{ kwargs | length }}{% endmacro %}" + part).render(
        gview=True, gidp=False, gpropose=True, ganswer=False, gshape=False, d={"id": 7, "name": "Sales"}, dgroups=dgroups, greqs=[], gused={},
        glinked=linked, gpeople=[{"sub": "s-cat", "email": "cat@x.test", "name": "Cat"}], user={"sub": "s-x"})
    care, own = html.split('id="g-pg-care"')[1].split('id="g-pg-own"')
    assert "Follows the directory group <b>Customer care</b>" in care and "Propose" not in care
    assert "Follows the directory group" not in own and "Propose taking Bob out" in own and "<pick>" in own


def test_with_a_directory_groups_come_from_it(realm, monkeypatch):
    """Connected to a directory: "Groups kept in Studio" is off (and can't be turned on), groups are only brought in."""
    from app import directory, tenant
    tenant.init()
    db.x("delete from tenant_settings where key='studio_groups'")
    monkeypatch.setattr(directory, "CONNECTED", True)
    assert tenant.on("studio_groups") is False
    assert next(s for s in tenant.all_() if s["key"] == "studio_groups")["fixed"].startswith("Off: groups come from")
    with pytest.raises(ApiError, match="Groups come from"):
        tenant.set_("studio_groups", True, "ad")
    monkeypatch.setattr(groups, "_platform_admin", lambda u: True)
    with pytest.raises(ApiError, match="bring a directory group in"):
        run(groups.create(type("U", (), {"sub": "ad", "username": "ad", "kind": "admin"})(), "Ad hoc"))
    monkeypatch.setattr(directory, "CONNECTED", False)
    assert tenant.on("studio_groups") is True


def test_the_domain_page_brings_in_a_directory_group_instead_of_making_one(realm):
    from app.main import tpl
    src = tpl.env.loader.get_source(tpl.env, "governance_domain.html")[0]
    part = src[src.index('{% if gview %}\n<section class="panel pad domain-groups"'):src.index("<section role=\"tabpanel\" id=\"tab-settings\"")]
    ctx = dict(gview=True, gidp=True, gpropose=False, ganswer=False, gshape=True, d={"id": 7, "name": "Sales"}, dgroups=[], greqs=[], gused={},
               glinked={}, gpeople=[], user={"sub": "s-x"}, dir_name="the test directory", dirq="fin", derror="", dlinked={"dg-old"},
               dfound=[{"id": "dg-fin", "name": "Finance", "description": ""}, {"id": "dg-old", "name": "Finance old", "description": ""}])
    html = tpl.env.from_string("{% macro people_pick() %}<pick>{{ varargs | length }}{{ kwargs | length }}{% endmacro %}" + part).render(dir_on=True, **ctx)
    assert "Bring in a directory group" in html and 'aria-label="Bring in Finance"' in html and "in already" in html
    assert "Make group" not in html and "Propose" not in html
    html = tpl.env.from_string("{% macro people_pick() %}<pick>{{ varargs | length }}{{ kwargs | length }}{% endmacro %}" + part).render(dir_on=False, **{**ctx, "gidp": False})
    assert "Make group" in html and "Bring in a directory group" not in html


def test_the_domain_page_passes_each_name_to_its_template_once():
    """The directory search's names (dirq, dfound…) must not clash with the page's own (dq is its quality scores):
    a clash makes /governance/domains/{id} an internal error."""
    import ast, asyncio, inspect
    from app.web import governance as gov
    keys = set(asyncio.run(gov._dir_search("", False)))
    tree = ast.parse(inspect.getsource(gov.gov_domain).lstrip())
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "page"]
    assert calls, "gov_domain renders through page()"
    named = {k.arg for k in calls[0].keywords if k.arg}
    assert not keys & named, keys & named


def test_a_new_name_reaches_studios_copies_of_it(realm):
    """A name changed in the directory: the account follows, and so do Studio's copies of it where the person holds a role
    now (and their sessions); what they did before keeps the name of the time. (Otherwise a changed last name shows the
    old one on a domain's Members tab and at the top of the page.)"""
    from app import datagov, names
    datagov.init()
    _person("p-kim", "e-kim", "kim")
    run(engine.sync_once())
    kim = next(s for s, u in realm.users.items() if u["username"] == "kim")
    did = datagov.save_domain(None, "Names domain", "", "ad")
    datagov.set_person(did, {"sub": kim, "name": "Kim Old"}, "steward", True, "ad")
    db.x("insert into sessions values ('s-k', ?, 'kim', 'Kim Old', '', '', 0, 0)", kim)
    db.x("update dir_people set given='Kim', family='New' where id='p-kim'")
    run(engine.update_accounts({"e-kim": realm.users[kim]}, directory.copy()))
    assert [p["name"] for p in datagov.domain(did)["stewards"]] == ["Kim New"]
    assert all(r["name"] == "Kim New" for r in db.q("select name from sessions where sub=?", kim))
    assert names.follow(kim, "Kim New") == 0                                     # (nothing left to change)
    assert names.follow(kim, "") == 0 and names.follow("", "x") == 0
    datagov.delete_domain(did) if not datagov.domain(did)["workspaces"] else None
