"""The workspace lists show the workspaces a person belongs to, not those they only reach through a shared table or a
shortcut's source (Lakekeeper lists those too)."""
import asyncio
import base64
import json

from app import auth, dataroles, services as svc


def _user(sub, groups=()):
    claims = base64.urlsafe_b64encode(json.dumps({"sub": sub, "groups": list(groups)}).encode()).decode().rstrip("=")
    return auth.User(sid="s", sub=sub, username=sub, name=sub, token=f"x.{claims}.y")


def _platform(monkeypatch, roles_by_pid):
    async def workspaces(user):
        return [{"project-id": p, "project-name": p.upper()} for p in roles_by_pid]

    async def workspace_roles(pid):
        r = roles_by_pid[pid]
        if isinstance(r, Exception):
            raise r
        return r
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(dataroles, "workspace_roles", workspace_roles)


def test_only_workspaces_with_a_role(monkeypatch):
    _platform(monkeypatch, {"mine": {"oidc~ann": "contributor"}, "read": {"oidc~ann": "reader"},
                            "source": {"oidc~bob": "admin"}})             # ann reads one of its tables: no role in it
    got = [w["project-id"] for w in asyncio.run(svc.my_workspaces(_user("ann")))]
    assert got == ["mine", "read"]


def test_platform_admins_see_every_workspace(monkeypatch):
    _platform(monkeypatch, {"mine": {"oidc~ann": "admin"}, "other": {"oidc~bob": "admin"}})
    got = [w["project-id"] for w in asyncio.run(svc.my_workspaces(_user("ann", ["poldrix-admins"])))]
    assert got == ["mine", "other"]


def test_when_the_roles_cant_be_read_the_workspace_stays(monkeypatch):
    _platform(monkeypatch, {"mine": {"oidc~ann": "admin"}, "unknown": RuntimeError("lakekeeper down")})
    got = [w["project-id"] for w in asyncio.run(svc.my_workspaces(_user("ann")))]
    assert got == ["mine", "unknown"]


def test_a_workspace_identity_sees_its_own_workspace(monkeypatch):
    """Pipeline and notebook runs act as the workspace identity, which has grants in its workspace but no role there:
    poldrix.mlflow() and poldrix.lakehouses() look the workspace up in this list (else AutoML runs fail with 'yours: ')."""
    _platform(monkeypatch, {"own": {"oidc~ann": "admin"}, "other": {"oidc~bob": "admin"}})
    real_q = svc.db.q
    monkeypatch.setattr(svc.db, "q", lambda sql, *a: [{"project_id": "own"}] if "from identities" in sql and a == ("sa-1",)
                        else [] if "from identities" in sql else real_q(sql, *a))
    assert [w["project-id"] for w in asyncio.run(svc.my_workspaces(_user("sa-1")))] == ["own"]
    assert [w["project-id"] for w in asyncio.run(svc.my_workspaces(_user("ann")))] == ["own"]       # people: by role, as before


def test_member_lists_name_the_platforms_own_accounts(monkeypatch):
    """A workspace identity shows as such; the scanner and the operator carry their names in Lakekeeper (metadata sync)."""
    names = {"oidc~ann": {"name": "Ann", "email": "ann@example.com"}, "oidc~ws": {"name": "service-account-ws-01a2"},
             "oidc~scan": {"name": "Governance metadata scanner (metadata only)"}}

    async def lk(user, method, path, project=None, **kw):
        if path == "/permissions/project/assignments":
            return {"assignments": [{"user": "oidc~ann", "type": "describe"}, {"user": "oidc~ann", "type": "select"},
                                    {"user": "oidc~ws", "type": "describe"}, {"user": "oidc~scan", "type": "describe"}]}
        return names[path.rsplit("/", 1)[1]]
    monkeypatch.setattr(svc, "lk", lk)
    got = {m["id"]: m["name"] for m in asyncio.run(svc.members(_user("admin"), "p1"))}
    assert got == {"oidc~ann": "Ann", "oidc~ws": "Workspace identity (pipelines and real-time)",
                   "oidc~scan": "Governance metadata scanner (metadata only)"}


def test_a_shared_table_opens_none_of_the_workspace(monkeypatch):
    """Lakekeeper lists the workspace a person reaches one shared table of; that gives them the table (through SQL),
    not its notebooks, runs, files, history or functions: every access check needs a role."""
    from app import nbstore

    async def allowed(user, pid):
        return {"create_warehouse"}
    monkeypatch.setattr(svc, "allowed", allowed)
    _platform(monkeypatch, {"mine": {"oidc~ann": "contributor"}, "source": {"oidc~bob": "admin"}})
    monkeypatch.setattr(nbstore, "workspaces", svc.workspaces)

    async def role_of(user, pid):                       # (conftest makes everyone an admin: the roles as given here)
        return (await dataroles.workspace_roles(pid)).get(user.lakekeeper_id, "")
    monkeypatch.setattr(dataroles, "role_of", role_of)
    ann = _user("ann")
    assert asyncio.run(nbstore.access(ann, "mine")) == (True, True)
    assert asyncio.run(nbstore.access(ann, "source")) == (False, False)
    assert asyncio.run(svc.in_workspace(ann, "source")) is False
    assert asyncio.run(svc.in_workspace(_user("ann", ["poldrix-admins"]), "source")) is True     # (platform admins: as before)
