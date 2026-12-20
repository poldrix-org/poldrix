"""Who gets a workspace's Superset role (reports.SUPERSET_ROLES): viewers and up, and its identity; not readers, not someone
Lakekeeper lists the workspace for only through a share or a subscription. sync_person, membership_changed, the sign-in record
(superset_roles) and reconcile_roles agree."""
import asyncio

import pytest

from app import config, dataroles, db, nbstore, reports, services as svc
from app.auth import User
from support import repo_path

ME = User(sid="s", sub="u-me", username="me", name="Me", token="tok")
WS = ["p-admin", "p-view", "p-read", "p-share", "p-ident"]

# the workspaces' Lakekeeper assignments: me as admin, viewer, reader; in p-share only someone else (a table of it is
# shared with me, so Lakekeeper lists it for me); p-ident: I'm its workspace identity
ASSIGNMENTS = {
    "p-admin": [{"type": "project_admin", "user": "oidc~u-me"}, {"type": "data_admin", "user": "oidc~u-me"}],
    "p-view": [{"type": "select", "user": "oidc~u-me"}, {"type": "project_admin", "user": "oidc~boss"},
               {"type": "data_admin", "user": "oidc~boss"}],
    "p-read": [{"type": "describe", "user": "oidc~u-me"}, {"type": "project_admin", "user": "oidc~boss"},
               {"type": "data_admin", "user": "oidc~boss"}],
    "p-share": [{"type": "project_admin", "user": "oidc~boss"}, {"type": "data_admin", "user": "oidc~boss"}],
    "p-ident": [{"type": "create", "user": "oidc~u-me"}, {"type": "write", "user": "oidc~u-me"}],
}


def run(coro):
    return asyncio.run(coro)


@pytest.fixture
def platform(monkeypatch):
    """Lakekeeper as the fake ASSIGNMENTS (also what dataroles.workspace_roles reads), Superset's sync endpoint recorded."""
    from app import collab, itemshares, productviews, sharing, sqldb, tablesecurity
    for m in (collab, dataroles, itemshares, productviews, sharing, sqldb, tablesecurity):
        m.init()                                # (a membership change tells them all; nothing of theirs here)
    db.x("delete from superset_roles")
    db.x("delete from reports where project_id like 'p-%'")
    db.x("delete from identities where project_id like 'p-%'")
    db.x("insert into identities (project_id, client_id, client_uuid, secret, sa_user_id, rat) values (?,?,?,?,?,?)",
         "p-ident", "ws-ident", "uuid", "", "u-me", "")
    for pid, dash in (("p-view", 11), ("p-read", 12), ("p-share", 13)):
        db.x("insert into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
             pid, dash, f"Report {dash}", "boss", 0)
    sent, asked = [], []

    async def sync(payload):
        sent.append(payload)
        return True

    async def ops():
        return "OPS"

    async def lk(user, method, path, project=None, **kw):
        assert (method, path) == ("GET", "/permissions/project/assignments")
        asked.append(project)
        if project not in ASSIGNMENTS:
            raise svc.ApiError("GET /permissions/project/assignments: 404 not found")
        return {"assignments": ASSIGNMENTS[project]}

    async def workspaces(user):
        return [{"project-id": p, "project-name": p} for p in WS]

    async def access(user, pid):            # (contributors and up may edit the reports)
        return True, pid in ("p-admin", "p-ident")
    monkeypatch.setattr(config, "SUPERSET_SYNC_SECRET", "secret")
    monkeypatch.setattr(reports, "_sync", sync)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(nbstore, "access", access)
    dataroles._roles_cache.clear()
    reports._synced.clear()
    yield {"sent": sent, "asked": asked}
    dataroles._roles_cache.clear()
    reports._synced.clear()
    db.x("delete from superset_roles")
    db.x("delete from identities where project_id like 'p-%'")
    db.x("delete from reports where project_id like 'p-%'")


def test_viewers_and_up_get_the_workspace_role_readers_and_share_only_dont(platform):
    run(reports.sync_person(ME, force=True))
    u = platform["sent"][-1]["users"][0]
    assert u["sub"] == "u-me"
    assert u["workspaces"] == ["p-admin", "p-view", "p-ident"]        # not p-read (reader), not p-share (only a share)
    assert u["edits"] == ["p-admin", "p-ident"] and u["unknown"] == []
    # what Superset reads at their next sign-in says the same
    assert sorted(reports.remembered("u-me")) == ["p-admin", "p-ident", "p-view"]
    assert u["dashboards"] == {"p-admin": [], "p-view": [11], "p-ident": []}
    # one look at each workspace's roles (not its identity's own), cached: a second sync within 30 s asks Lakekeeper nothing
    assert sorted(platform["asked"]) == ["p-admin", "p-read", "p-share", "p-view"]
    run(reports.sync_person(ME, force=True))
    assert len(platform["asked"]) == 4


def test_a_reader_who_was_remembered_loses_it(platform):
    db.x("insert into superset_roles values (?,?)", "u-me", "p-read")      # (from before: the Lakekeeper list was enough)
    run(reports.sync_person(ME, force=True))
    assert "p-read" not in reports.remembered("u-me")
    u = platform["sent"][-1]["users"][0]
    assert "p-read" not in u["workspaces"]
    # its dashboards are sent, not as theirs to edit: Superset takes them out of the owners (a contributor made a reader)
    assert u["dashboards"]["p-read"] == [12] and "p-read" not in u["edits"] and "p-read" not in u["unknown"]


def test_roles_that_cant_be_read_stay_as_studio_knew_them(platform, monkeypatch):
    real = dataroles.workspace_roles

    async def flaky(pid):
        if pid in ("p-view", "p-share"):
            raise svc.ApiError("GET /permissions/project/assignments: 503")
        return await real(pid)
    monkeypatch.setattr(dataroles, "workspace_roles", flaky)
    db.x("insert into superset_roles values (?,?)", "u-me", "p-view")      # had it: kept; p-share never had it: not given
    run(reports.sync_person(ME, force=True))
    u = platform["sent"][-1]["users"][0]
    assert u["workspaces"] == ["p-admin", "p-view", "p-ident"]
    assert sorted(u["unknown"]) == ["p-share", "p-view"]                  # (their reports' owners: left as they are)


def test_membership_changes_grant_viewers_and_revoke_readers(platform):
    ASSIGNMENTS["p-new"] = [{"type": "select", "user": "oidc~u-new"}]
    try:
        run(reports.membership_changed("oidc~u-new", "p-new", True))
        assert platform["sent"][-1] == {"grant": [{"sub": "u-new", "workspace": "p-new"}]}
        assert reports.remembered("u-new") == ["p-new"]
        ASSIGNMENTS["p-new"] = [{"type": "describe", "user": "oidc~u-new"}]       # made a reader
        db.x("insert into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
             "p-new", 21, "New", "u-new", 0)
        run(reports.membership_changed("oidc~u-new", "p-new", True))
        assert platform["sent"][-1] == {"revoke": [{"sub": "u-new", "workspace": "p-new", "dashboards": [21]}]}
        assert reports.remembered("u-new") == []
    finally:
        ASSIGNMENTS.pop("p-new", None)
        db.x("delete from reports where project_id='p-new'")


def test_reconcile_agrees_with_sync_person(platform, monkeypatch):
    # everyone Superset may still have a role for: the stale ones from before (a reader, a share), and the right ones
    for pid in WS:
        db.x("insert into superset_roles values (?,?)", "u-me", pid)
    db.x("insert into superset_roles values (?,?)", "boss", "p-view")
    db.x("insert into superset_roles values (?,?)", "gone", "p-deleted")
    revoked = []
    real = reports.membership_changed

    async def changed(sub, pid, member):
        revoked.append((sub, pid, member))
        await real(sub, pid, member)
    monkeypatch.setattr(reports, "membership_changed", changed)
    assert run(reports.reconcile_roles()) == 3
    assert sorted(revoked) == [("gone", "p-deleted", False), ("u-me", "p-read", False), ("u-me", "p-share", False)]
    left = sorted(reports.remembered("u-me"))
    assert left == ["p-admin", "p-ident", "p-view"] and reports.remembered("boss") == ["p-view"]
    # the next report action gives back exactly what the reconcile left: they no longer undo each other
    run(reports.sync_person(ME, force=True))
    assert sorted(platform["sent"][-1]["users"][0]["workspaces"]) == left
    assert sorted(reports.remembered("u-me")) == left
    revoked.clear()
    assert run(reports.reconcile_roles()) == 0 and revoked == []


def test_invited_readers_arent_remembered_for_superset(monkeypatch):
    import httpx
    from app import people
    people.init()

    async def kc(method, path, **kw):
        if method == "POST" and path == "/users":
            return httpx.Response(201, headers={"Location": f"https://kc/users/sub-{kw['json']['email'].split('@')[0]}"})
        return httpx.Response(204)

    async def require(user, pid, action, what):
        pass

    async def find_person(user, email):
        return None
    monkeypatch.setattr(people, "_kc", kc)
    monkeypatch.setattr(people.config, "MAIL_ENABLED", False)
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(svc, "find_person", find_person)
    inviter = User(sid="s", sub="u-boss", username="boss", name="Boss", token="t")
    try:
        run(people.invite(inviter, "rita@example.com", "guest", "p-inv2", "reader"))
        run(people.invite(inviter, "vic@example.com", "guest", "p-inv2", "viewer"))
        assert reports.remembered("sub-rita") == []                         # (at their first sign-in: no workspace role)
        assert reports.remembered("sub-vic") == ["p-inv2"]
    finally:
        db.x("delete from invites where project_id='p-inv2'")
        db.x("delete from superset_roles where project_id='p-inv2'")


def test_superset_takes_ownership_where_the_role_isnt_given():
    """Superset's side (images/superset/superset_config.py, inside the app: read as text): owners get into a dashboard
    without its role, so a revoke takes them out of the workspace's reports' owners, and a person's sync walks the
    dashboards Studio sends for workspaces whose role they don't get (a reader: never an owner there)."""
    text = repo_path("images/superset/superset_config.py").read_text()
    revoke = text[text.index('for g in body.get("revoke") or []:'):text.index("# live reports:")]
    assert 'g.get("dashboards")' in revoke and "thing.owners = [o for o in thing.owners if o != user]" in revoke
    assert 'ps = dict.fromkeys([*(u.get("workspaces") or []), *(owned or {})])' in text
