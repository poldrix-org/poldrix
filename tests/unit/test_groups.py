"""Groups of people in row and column security: kept in Keycloak, turned into their members for OPA, managed by platform admins."""
import asyncio
import base64
import json

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from app import auth, config, db, groups, lakefiles, people, services as svc, tablesecurity as ts
from app.services import ApiError

run = asyncio.run
TYPES = {"region": "varchar", "salary": "decimal(10,2)"}
ROLES = {"oidc~v1": "viewer", "oidc~v2": "viewer", "oidc~v3": "viewer", "oidc~c": "contributor"}
PARENT = "00000000-0000-4000-8000-0000000000aa"


def _user(sub="ad", groups_=("poldrix-admins",)):
    claims = base64.urlsafe_b64encode(json.dumps({"sub": sub, "groups": list(groups_)}).encode()).decode().rstrip("=")
    return auth.User(sid="s", sub=sub, username=sub, name=sub, token=f"x.{claims}.y")


ADMIN, GUEST = _user(), _user("g", ())


class _R:
    def __init__(self, code, body=None, headers=None):
        self.status_code, self.body, self.headers, self.text = code, body, headers or {}, ""

    def json(self):
        return self.body


class FakeKeycloak:
    """The few admin calls groups.py makes, on a small realm: /poldrix-groups and its children, people v1..v3 (guests and
    creators: Studio may put them in groups) and an admin (it may not)."""
    def __init__(self):
        self.groups: dict[str, dict] = {}
        self.n = 0
        self.calls = []

    async def __call__(self, method, path, **kw):
        self.calls.append((method, path))
        parts = path.strip("/").split("/")
        if path == f"/group-by-path/{groups.PARENT}":
            return _R(200, {"id": PARENT})
        if path == f"/groups/{PARENT}/children":
            if method == "GET":
                return _R(200, [{"id": g, "name": x["name"]} for g, x in self.groups.items()])
            if any(x["name"] == kw["json"]["name"] for x in self.groups.values()):
                return _R(409)
            self.n += 1
            gid = f"00000000-0000-4000-8000-{self.n:012d}"
            self.groups[gid] = {"name": kw["json"]["name"], "members": []}
            return _R(201, headers={"Location": f"http://kc/admin/realms/poldrix/groups/{gid}"})
        if parts[0] == "groups" and len(parts) == 3 and parts[2] == "members":
            return _R(200, [{"id": s, "email": f"{s}@x.example.net", "username": s} for s in self.groups[parts[1]]["members"]][kw["params"]["first"]:])
        if parts[0] == "groups" and len(parts) == 2:
            if method == "PUT":
                self.groups[parts[1]]["name"] = kw["json"]["name"]
            else:
                self.groups.pop(parts[1], None)
            return _R(204)
        if parts[0] == "users" and parts[2] == "groups":
            if parts[1] == "admin":
                return _R(403)
            m = self.groups[parts[3]]["members"]
            if method == "PUT" and parts[1] not in m:
                m.append(parts[1])
            elif method == "DELETE" and parts[1] in m:
                m.remove(parts[1])
            return _R(204)
        raise AssertionError(f"unexpected Keycloak call {method} {path}")


@pytest.fixture
def kc(monkeypatch, tmp_path):
    db.init()
    ts.init()
    from app import sharing
    sharing.init()
    groups.init()
    from app import datagov
    datagov.init()
    for t in ("table_security", "people_groups", "people_group_members", "group_domains", "group_requests", "domains", "domain_people", "workspace_domains"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='lh'")
    fake = FakeKeycloak()
    monkeypatch.setattr(groups, "_kc", fake)
    groups._parent.clear()

    async def everyone():
        return [{"sub": s, "email": f"{s}@x.example.net", "username": s, "name": s.upper(), "kind": "guest", "enabled": True} for s in ("v1", "v2", "v3")] + \
               [{"sub": "admin", "email": "admin@x.example.net", "username": "admin", "name": "Admin", "kind": "creator", "enabled": True}]
    monkeypatch.setattr(people, "people", everyone)

    async def roles(user, pid):
        return dict(ROLES)

    async def ops():
        return ADMIN

    async def known(user):
        return [{"id": m, "email": f"{m[5:]}@x.example.net"} for m in ROLES]

    async def require(user, pid, act, what):
        if user.sub == "g":
            raise ApiError("not an admin of this workspace")

    async def describe(user, *a):
        return [{"name": k, "type": v} for k, v in TYPES.items()]

    async def run_sql(user, sql, **k):
        return [], []

    async def wait(*a):
        pass

    async def workspaces(user):
        return []
    monkeypatch.setattr(svc, "workspaces", workspaces)
    for n, f in (("roles", roles), ("_ops", ops), ("known_users", known), ("require", require), ("describe", describe), ("run_sql", run_sql)):
        monkeypatch.setattr(svc, n, f)
    monkeypatch.setattr(ts, "_wait_opa", wait)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p" if c == "lh" else None)
    monkeypatch.setattr(config, "OPA_DATA_FILE", str(tmp_path / "poldrix" / "data.json"))
    db.x("insert into lakehouses (catalog, warehouse_id, project_id, warehouse_name) values ('lh', '0f0f0f0f-0000-4000-8000-000000000002', 'p', 'lh')")
    fake.opa = lambda: json.load(open(config.OPA_DATA_FILE))["security"]["lh"]["s"]["t"]
    yield fake
    for t in ("table_security", "people_groups", "people_group_members"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='lh'")


def test_a_group_becomes_its_members_in_the_decision_data():
    d = {"rows": [{"people": ["group:g1"], "filter": "region = 'north'"}, {"people": ["oidc~v3"], "filter": "region = 'south'"}],
         "columns": [{"column": "salary", "mask": "null", "except": ["group:g1"]}]}
    r = ts.resolve(d, TYPES, ROLES, {}, [], {"oidc~v1": {"group:g1"}, "oidc~v3": {"group:g1"}, "oidc~c": {"group:g1"}, "oidc~nobody": {"group:g1"}})
    assert r["users"]["v1"] == {"rows": ["(region = 'north')"], "masks": {}}
    assert r["users"]["v2"]["rows"] == ["false"] and "salary" in r["users"]["v2"]["masks"]           # not in the group: no rows, masked
    assert r["users"]["v3"]["rows"] == ["(region = 'north') OR (region = 'south')"]                   # the group's rows and their own
    assert "nobody" not in r["users"] and "c" in r["exempt"]                                          # a group gives nobody access
    assert ts.resolve(d, TYPES, ROLES, {}, [])["users"]["v1"]["rows"] == ["false"]                    # nobody in it: closed, not open


def test_rules_name_groups_by_id_or_name():
    known = {"group:g1": "Sales managers"}
    d = ts.clean({"rows": [{"people": ["group:sales MANAGERS", "v1"], "filter": "region = 'north'"}], "columns": [{"column": "salary", "except": ["group:g1"]}]},
                 TYPES, {"oidc~v1", "group:g1"}, known)
    assert d["rows"][0]["people"] == ["group:g1", "oidc~v1"] and d["columns"][0]["except"] == ["group:g1"]
    with pytest.raises(ApiError, match="no group Finance"):
        ts.clean({"rows": [{"people": ["group:Finance"], "filter": "true"}]}, TYPES, {"group:g1"}, known)


def test_saving_a_rule_for_a_group_and_membership_changes(kc):
    g = run(groups.create(ADMIN, "  Sales   managers "))
    assert g["name"] == "Sales managers" and groups.find("sales managers")["id"] == g["id"]
    run(groups.add_member(ADMIN, g["id"], "v1@x.example.net"))
    run(ts.save(ADMIN, "p", "lh", "s", "t", {"rows": [{"people": ["group:Sales managers"], "filter": "region = 'north'"}], "columns": []}))
    assert ts.get("p", "lh", "s", "t")["definition"]["rows"][0]["people"] == [g["ref"]]
    assert kc.opa()["users"]["v1"]["rows"] == ["(region = 'north')"] and kc.opa()["users"]["v2"]["rows"] == ["false"]
    # a change of members reaches the decision data at once, without touching the rule
    run(groups.add_member(ADMIN, g["id"], "v2"))
    assert kc.opa()["users"]["v2"]["rows"] == ["(region = 'north')"]
    run(groups.remove_member(ADMIN, g["ref"], "v1@x.example.net"))
    assert kc.opa()["users"]["v1"]["rows"] == ["false"]
    # one made in Keycloak (by hand, or company sign-in): within the minute (the loop's sync, then the rules worked out)
    kc.groups[g["id"]]["members"].append("v3")
    assert run(groups.sync()) is True and run(ts.refresh()) is True
    assert kc.opa()["users"]["v3"]["rows"] == ["(region = 'north')"]
    assert run(groups.sync()) is False
    # where it's used; a group in a rule isn't deleted under it
    assert groups.used_in()[g["ref"]] == [{"project_id": "p", "catalog": "lh", "schema": "s", "table": "t", "how": "rows"}]
    with pytest.raises(ApiError, match="lh.s.t"):
        run(groups.delete(ADMIN, g["id"]))
    run(groups.rename(ADMIN, g["id"], "Regional managers"))
    assert groups.names()[g["ref"]] == "Regional managers" and kc.opa()["users"]["v2"]["rows"] == ["(region = 'north')"]
    run(ts.save(ADMIN, "p", "lh", "s", "t", {}))
    assert run(groups.delete(ADMIN, g["id"]))["name"] == "Regional managers" and groups.listing() == []


def test_names_and_people_groups_refuse(kc):
    run(groups.create(ADMIN, "Finance"))
    for bad, msg in (("finance", "already"), ("poldrix-admins", "platform's own"), ("Poldrix creators", "platform's own"), ("a/b", "1 to 80"), ("", "1 to 80")):
        with pytest.raises(ApiError, match=msg):
            run(groups.create(ADMIN, bad))
    gid = groups.find("Finance")["id"]
    with pytest.raises(ApiError, match="Nobody by that email"):
        run(groups.add_member(ADMIN, gid, "stranger@x.example.net"))
    with pytest.raises(ApiError, match="only guests and creators"):
        run(groups.add_member(ADMIN, gid, "admin@x.example.net"))
    with pytest.raises(ApiError, match="aren't in"):
        run(groups.remove_member(ADMIN, gid, "v1"))


def test_only_platform_admins_manage_groups(kc, monkeypatch):
    from app import audit, mcp_server as m
    audit.init()
    db.x("delete from audit")
    with pytest.raises(ApiError, match="platform admins"):
        run(groups.create(GUEST, "Finance"))
    gid = run(groups.create(ADMIN, "Ops"))["id"]                                   # (platform-wide: platform admins only)
    for f, a in ((groups.rename, (gid, "y")), (groups.delete, (gid,)), (groups.add_member, (gid, "v1")), (groups.remove_member, (gid, "v1"))):
        with pytest.raises(ApiError, match="platform admins|Only platform admins"):
            run(f(GUEST, *a))
    with m.acting_as(GUEST):
        assert run(m.list_groups()) == {"groups": []}                              # (no domain of theirs: none to see)
        for name, kw in (("create_group", {"name": "Finance"}), ("rename_group", {"group": gid, "new_name": "y"}), ("delete_group", {"group": gid}),
                         ("add_group_member", {"group": gid, "person": "v1"}), ("set_group_domain", {"group": gid, "domain": ""})):
            with pytest.raises((ToolError, ApiError), match="platform admins"):
                run(getattr(m, name)(**kw))
    run(groups.delete(ADMIN, gid))
    assert kc.groups == {}
    from app import nbstore

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(nbstore, "access", access)
    with m.acting_as(ADMIN):                              # (through the tools' wrapper, as a client calls them: audited)
        run(m.mcp.call_tool("create_group", {"name": "Finance"}))
        run(m.mcp.call_tool("add_group_member", {"group": "finance", "person": "v2@x.example.net"}))
        assert run(m.list_groups())["groups"] == [{"id": groups.find("Finance")["ref"], "name": "Finance", "domain": None,
                                                    "people": [{"email": "v2@x.example.net", "name": "v2"}], "used_in": []}]
        run(m.save_table_security("lh", "s", "t", columns=[{"column": "salary", "mask": "null", "except": ["group:Finance"]}]))
    x = kc.opa()
    assert x["users"]["v2"]["masks"] == {} and "salary" in x["users"]["v1"]["masks"]
    acts = [r["action"] for r in db.q("select action from audit order by id")]
    assert "Create group" in acts and "Add group member" in acts                     # (in the audit log, like other admin actions)


def test_the_pickers_offer_groups():
    from starlette.requests import Request
    from app.main import tpl
    req = Request({"type": "http", "path": "/x", "query_string": b"", "headers": [], "scheme": "https", "server": ("poldrix", 443), "method": "GET"})
    x = {"definition": {"rows": [{"people": ["group:g1", "oidc~v1", "group:gone"], "filter": "region = 'north'"}], "columns": [{"column": "salary", "mask": "null", "except": ["group:g1"]}]}}
    h = tpl.get_template("_table_security.html").render(
        request=req, pid="p", catalog="lh", schema="s", table="t", x=x, admin=True, limited=False, columns=[{"name": "salary", "type": "decimal(10,2)"}],
        people=[{"id": "oidc~v1", "name": "Vera", "role": "viewer"}], groups=[{"ref": "group:g1", "name": "Sales managers", "here": 2,
                                                                  "people": [{"name": "Vera", "here": True}, {"name": "Wim", "here": False}]}], private=[], can_write=True,
        shares=[], share_to=[], masks=ts.MASKS, names={"group:g1": "Sales managers", "oidc~v1": "Vera"}, message="", error="")
    assert h.count('<optgroup label="Groups"><option value="group:g1" title="Vera, Wim">Sales managers (2 viewers here)</option></optgroup>') == 2     # Who and Except
    # a workspace admin sees who is in each group (one organisation: its people may see each other), and who doesn't view here
    assert "<b>Sales managers:</b> Vera, Wim <small class=\"muted\">(doesn't view this workspace)</small>" in h
    assert h.count('<optgroup label="People"><option value="oidc~v1">Vera</option></optgroup>') == 2
    assert 'Sales managers <small class="muted">(group)</small>, Vera, a deleted group' in h
    assert 'not for Sales managers <small class="muted">(group)</small>' in h
    g = {"id": "g1", "ref": "group:g1", "name": "Sales managers", "members": [{"sub": "v1", "email": "v1@x.example.net", "name": "Vera"}]}
    h = tpl.get_template("admin_groups.html").render(request=req, user=None, nav_workspaces=[], groups=[g], workspaces={"p": "Sales"}, error="",
                                                     used={"group:g1": [{"project_id": "p", "catalog": "lh", "schema": "s", "table": "t", "how": "rows"}]},
                                                     people=[{"sub": "v1", "email": "v1@x.example.net", "name": "Vera"}, {"sub": "v2", "email": "v2@x.example.net", "name": "Vic"}])
    assert "lh.s.t" in h and "Sales" in h and 'title="Rules name it: take it out of them first">Delete' in h
    assert '{"label": "Vic", "value": "v2@x.example.net"}' in h and '"value": "v1@x.example.net"' not in h          # (a person picker: who isn't in it yet)
    assert 'data-people-pick="#g-g1-people"' in h and 'data-people-only="Pick a guest or creator from the list."' in h


def test_an_approved_change_holds_when_the_catalog_cant_be_reached(kc, monkeypatch):
    """The member change is made in the identity provider; the rules that name the group are worked out again right after.
    When that second step can't reach the catalog (its authorisation service down), the approval still stands and is
    recorded: the minute's loop brings the rules up to date. (Once, the request stayed open with the person in the group.)"""
    from app import audit, datagov, tenant
    audit.init(); tenant.init()
    db.x("delete from tenant_settings where key='studio_groups'")
    OWNER, STEWARD = _user("o", ()), _user("st", ())
    did = datagov.save_domain(None, "Care", "", "root")
    datagov.set_person(did, {"sub": "o", "name": "Olga"}, "owner", True, "root")
    datagov.set_person(did, {"sub": "st", "name": "Stan"}, "steward", True, "root")
    g = run(groups.create(OWNER, "Customer care", did))
    r = run(groups.propose(OWNER, g["id"], "add", "v1@x.example.net", "covers the desk"))
    monkeypatch.setattr(groups, "used_in", lambda gid=None: {groups.PREFIX + g["id"]: [{"project_id": "p-care"}]})

    async def down(pids=None):
        raise RuntimeError("503 Authorization service is unavailable")
    monkeypatch.setattr(ts, "refresh", down)
    assert run(groups.answer(STEWARD, r["request"], True))["status"] == "approved"
    assert [m["sub"] for m in groups.find(g["id"])["members"]] == ["v1"]
    assert db.q("select status from group_requests where id=?", r["request"])[0]["status"] == "approved"


def test_a_domains_groups_change_by_proposal(kc, monkeypatch):
    """A domain's owners make its groups; anyone in its workspaces proposes a member change; an owner or steward (not the
    proposer) approves it, or declines with a reason; with the identity provider filling groups, Studio changes none."""
    from app import audit, datagov, tenant
    audit.init(); tenant.init()
    db.x("delete from tenant_settings where key='studio_groups'")
    OWNER, STEWARD, MEMBER = _user("o", ()), _user("st", ()), _user("mb", ())
    did = datagov.save_domain(None, "Sales", "", "root")
    datagov.set_person(did, {"sub": "o", "name": "Olga"}, "owner", True, "root")
    datagov.set_person(did, {"sub": "st", "name": "Stan"}, "steward", True, "root")
    datagov.set_workspace_domain("p-sales", did, "root")

    async def workspaces(user):          # (sh: Lakekeeper lists Sales for a table it shares with them, no role in it)
        return [{"project-id": "p-sales", "project-name": "Sales"}] if user.sub in ("mb", "sh") else []

    async def my_workspaces(user):
        return [w for w in await workspaces(user) if user.sub == "mb"]
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "my_workspaces", my_workspaces)
    with pytest.raises(ApiError, match="domain's owners make"):
        run(groups.create(STEWARD, "Sales managers", did))
    g = run(groups.create(OWNER, "Sales managers", did))
    assert g["domain_id"] == did and [x["name"] for x in run(groups.visible(MEMBER))] == ["Sales managers"] and run(groups.visible(GUEST)) == []
    SHARED = _user("sh", ())
    assert run(groups.visible(SHARED)) == [] and not run(groups.may_propose(SHARED, g))     # (a shared table isn't a role)
    with pytest.raises(ApiError, match="propose changes"):
        run(groups.propose(GUEST, g["id"], "add", "v1"))
    r = run(groups.add_member(MEMBER, g["id"], "v1@x.example.net", "new account manager"))   # (a domain's group: a proposal)
    assert r["proposed"] == "add" and groups.find(g["id"])["members"] == []
    with pytest.raises(ApiError, match="waiting for an answer already"):
        run(groups.propose(OWNER, g["id"], "add", "v1"))
    with pytest.raises(ApiError, match="owners and stewards"):
        run(groups.answer(MEMBER, r["request"], True))
    with pytest.raises(ApiError, match="Say why"):
        run(groups.answer(STEWARD, r["request"], False))
    assert run(groups.answer(STEWARD, r["request"], True))["status"] == "approved"
    assert [m["sub"] for m in groups.find(g["id"])["members"]] == ["v1"]
    r2 = run(groups.propose(OWNER, g["id"], "remove", "v1@x.example.net"))
    with pytest.raises(ApiError, match="Nobody answers their own"):
        run(groups.answer(OWNER, r2["request"], True))
    assert run(groups.answer(STEWARD, r2["request"], False, "still on the team"))["status"] == "declined"
    assert [m["sub"] for m in groups.find(g["id"])["members"]] == ["v1"]
    acts = [x["action"] for x in db.q("select action from audit order by id")]
    assert {"Proposed a group change", "Approved a group change", "Declined a group change"} <= set(acts)
    tenant.set_switch(ADMIN, "studio_groups", False) if hasattr(tenant, "set_switch") else db.x("insert or replace into tenant_settings values ('studio_groups', 0, 'ad', 0)")
    with pytest.raises(ApiError, match="identity provider"):
        run(groups.propose(MEMBER, g["id"], "add", "v2"))
    db.x("delete from tenant_settings where key='studio_groups'")
    groups.set_domain(ADMIN, g["id"], None)                                       # (platform-wide again: platform admins at once)
    assert run(groups.add_member(ADMIN, g["id"], "v2@x.example.net"))["added"] == "v2@x.example.net"


def test_nobody_approves_their_own_addition_and_one_answer_wins(kc, monkeypatch):
    """A steward approving a proposal to add themselves (to the domain's owners' group, or a group
    carrying a workspace role) is refused: another owner or steward answers. And a request being answered (its change
    under way in the identity provider) can't be answered again meanwhile: the first answer wins, not the last."""
    from app import audit, datagov, tenant
    audit.init(); tenant.init()
    db.x("delete from tenant_settings where key='studio_groups'")
    OWNER, SELF, OTHER = _user("o", ()), _user("v2", ()), _user("st", ())
    did = datagov.save_domain(None, "Finance", "", "root")
    datagov.set_person(did, {"sub": "o", "name": "Olga"}, "owner", True, "root")
    datagov.set_person(did, {"sub": "v2", "name": "Vic"}, "steward", True, "root")
    datagov.set_person(did, {"sub": "st", "name": "Stan"}, "steward", True, "root")
    g = run(groups.create(OWNER, "Finance owners", did))
    r = run(groups.propose(OWNER, g["id"], "add", "v2@x.example.net", "covers the month end"))
    with pytest.raises(ApiError, match="own addition"):
        run(groups.answer(SELF, r["request"], True))
    assert run(groups.answer(SELF, r["request"], False, "not me"))["status"] == "declined"     # (declining it is fine)

    r = run(groups.propose(OWNER, g["id"], "add", "v1@x.example.net", "new controller"))
    db.x("update group_requests set status='answering' where id=?", r["request"])               # (another answer under way)
    with pytest.raises(ApiError, match="No such open request|just now"):
        run(groups.answer(OTHER, r["request"], False, "no"))
    db.x("update group_requests set status='open' where id=?", r["request"])

    async def fails(g_, person):
        raise RuntimeError("identity provider down")
    monkeypatch.setattr(groups, "_add", fails)
    with pytest.raises(RuntimeError):
        run(groups.answer(OTHER, r["request"], True))
    assert db.q("select status from group_requests where id=?", r["request"])[0]["status"] == "open"   # (free to answer again)


def test_a_domain_owner_doesnt_delete_a_group_that_carries_roles(kc):
    """Deleting a group takes away the roles it gives (a domain's owners, a workspace's roles), so a
    domain owner can't delete one that carries any: a platform admin does, or the roles are taken off it first."""
    from app import datagov, directory
    directory.init()
    OWNER = _user("o", ())
    did = datagov.save_domain(None, "Sales", "", "root")
    datagov.set_person(did, {"sub": "o", "name": "Olga"}, "owner", True, "root")
    g = run(groups.create(OWNER, "Sales owners", did))
    db.x("delete from domain_group_roles where group_id=?", g["id"])
    db.x("delete from group_roles where group_id=?", g["id"])
    db.x("insert into domain_group_roles values (?,?,?,?,?)", did, g["id"], "owner", "root", 0)
    with pytest.raises(ApiError, match="owner role of domain"):
        run(groups.delete(OWNER, g["id"]))
    db.x("delete from domain_group_roles where group_id=?", g["id"])
    db.x("insert into group_roles values (?,?,?,?,?)", "p-ops", g["id"], "contributor", "ops-admin", 0)
    with pytest.raises(ApiError, match="contributor role in p-ops"):
        run(groups.delete(OWNER, g["id"]))
    assert groups.find(g["id"]) and db.q("select 1 from group_roles where group_id=?", g["id"])
    run(groups.delete(ADMIN, g["id"]))                                   # (a platform admin may: they decide on owners)
    assert not db.q("select 1 from group_roles where group_id=?", g["id"])
    g = run(groups.create(OWNER, "Sales helpers", did))                 # (one carrying nothing: its owners delete it)
    assert run(groups.delete(OWNER, g["id"]))["name"] == "Sales helpers"
