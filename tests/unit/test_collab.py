"""Co-editing: who writes, who watches, who isn't let in; the hub user and the address of a workspace's shared server."""
import asyncio

from app import collab, config, db, dataroles


def setup_function():
    db.init()
    collab.init()
    db.x("delete from collab_servers")
    db.x("delete from sessions where id like 'collab-test-%'")
    for sub, name in (("a", "ann"), ("b", "bob"), ("r", "rita"), ("v", "vic")):
        db.x("insert into sessions (id, sub, username, created_at) values (?,?,?,1)", f"collab-test-{sub}", sub, name)


def test_members_by_role(monkeypatch):
    async def roles(pid):
        return {"oidc~a": "admin", "oidc~b": "contributor", "oidc~v": "viewer", "oidc~r": "reader", "oidc~x": "contributor"}
    monkeypatch.setattr(dataroles, "workspace_roles", roles)

    async def nobody():
        raise RuntimeError("Keycloak away")                 # (then: as Studio saw them sign in)
    from app import people
    monkeypatch.setattr(people, "people", nobody)
    w, r = asyncio.run(collab.members("p1"))
    assert w == ["ann", "bob"] and r == ["vic"]             # (rita: a reader; x: never signed in, so no hub name yet)
    w, r = asyncio.run(collab.members("p1", ("x", "xena", "contributor")))
    assert "xena" in w


def test_hub_user_is_stable_and_maps_back(monkeypatch):
    n = collab.hub_user("01a2-workspace")
    assert n.startswith("poldrix-ws-") and collab.hub_user("01a2-workspace") == n and collab.project_of(n) == "01a2-workspace"
    monkeypatch.setattr(config, "NOTEBOOKS_URL", "https://nb.example")
    assert collab.lab_url("01a2-workspace", "shared/Sales WS/a b.ipynb") == f"https://{n}.nb.example/user/{n}/lab/tree/shared/Sales%20WS/a%20b.ipynb"
