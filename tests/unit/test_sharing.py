"""Tables shared with other workspaces: grants that follow the people."""
import asyncio

import pytest

from app import db, lakefiles, services as svc, sharing
from app.auth import User
from app.services import ApiError

U = User(sid="s", sub="u", username="ann", name="Ann", token="t")


@pytest.fixture
def lk(monkeypatch):
    sharing.init()
    for t in ("table_shares", "table_grants"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='lha'")
    db.x("insert into lakehouses values (?,?,?,?,?,?)", "lha", "A", "wh-a", "lha", "u", 0.0)
    state = {"tid": "t1", "people": {"B": {"oidc~p1": "viewer", "oidc~p2": "contributor"}}, "calls": [], "allowed": {"read_grants"}}
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "A" if c == "lha" else None)

    async def ops():
        return U

    async def rest(user, method, path, **kw):
        return {"metadata": {"table-uuid": state["tid"]}} if state["tid"] and path.endswith("/tables/t") else None

    async def roles(user, pid):
        return dict(state["people"].get(pid, {}))

    state["held"] = set()                          # (grants made by hand, outside Studio)

    async def call(user, method, path, project=None, **kw):
        if method == "GET":
            return {"assignments": [{"type": "select", "user": u} for u in state["held"]]}
        state["calls"].append((path, kw.get("json")))
        body = kw.get("json") or {}
        if path.endswith(f"/table/{state['tid']}/assignments"):
            state["held"] |= {x["user"] for x in body.get("writes", [])}
            state["held"] -= {x["user"] for x in body.get("deletes", [])}

    async def allowed(user, pid):
        return state["allowed"]

    async def workspaces(user):
        return [{"project-id": "A", "project-name": "Sales"}, {"project-id": "B", "project-name": "Finance"}]
    for k, f in (("_ops", ops), ("_rest", rest), ("roles", roles), ("lk", call), ("allowed", allowed), ("workspaces", workspaces)):
        monkeypatch.setattr(svc, k, f)
    db.x("delete from identities where project_id='B'")
    return state


def run(c):
    return asyncio.run(c)


def test_share_grants_follow_the_people(lk):
    s = run(sharing.share(U, "A", "lha", "dbo", "T", "B"))
    assert s["with"] == "Finance" and s["table_name"] == "t"
    assert lk["calls"][-1] == ("/permissions/warehouse/wh-a/table/t1/assignments", {"writes": [{"type": "select", "user": "oidc~p1"}, {"type": "select", "user": "oidc~p2"}]})
    assert [x["to_pid"] for x in sharing.shared_with("B")] == ["B"] and sharing.of_table("lha", "dbo", "t")[0]["by"] == "ann"
    lk["people"]["B"] = {"oidc~p2": "contributor", "oidc~p3": "viewer"}                       # p1 left, p3 joined
    run(sharing.members_changed("B"))
    assert lk["calls"][-2:] == [("/permissions/warehouse/wh-a/table/t1/assignments", {"deletes": [{"type": "select", "user": "oidc~p1"}]}),
                                ("/permissions/warehouse/wh-a/table/t1/assignments", {"writes": [{"type": "select", "user": "oidc~p3"}]})]
    n = len(lk["calls"])
    assert run(sharing.reconcile()) == 0 and len(lk["calls"]) == n                              # (nothing to do: nothing done)
    lk["tid"] = "t2"                                                                            # dropped and made anew: not the table shared
    lk["held"] = set()
    run(sharing.reconcile())
    assert lk["calls"][-1] == ("/permissions/warehouse/wh-a/table/t1/assignments", {"deletes": [{"type": "select", "user": "oidc~p2"}, {"type": "select", "user": "oidc~p3"}]})
    assert not sharing.shared_with("B") and sharing.of_table("lha", "dbo", "t")[0]["table_id"] is None     # (suspended)
    run(sharing.share(U, "A", "lha", "dbo", "t", "B"))                                         # shared again: this one
    assert lk["calls"][-1][0].endswith("/table/t2/assignments")
    run(sharing.unshare(U, "A", s["id"]))
    assert lk["calls"][-1][1] == {"deletes": [{"type": "select", "user": "oidc~p2"}, {"type": "select", "user": "oidc~p3"}]} and not sharing.shared_with("B")


def test_overlapping_shares_and_hand_made_grants(lk, monkeypatch):
    lk["people"]["C"] = {"oidc~p2": "viewer", "oidc~p9": "viewer"}
    lk["held"] |= {"oidc~p9"}                                                                   # p9 was granted by hand
    async def workspaces(user):
        return [{"project-id": "A", "project-name": "Sales"}, {"project-id": "B", "project-name": "Finance"}, {"project-id": "C", "project-name": "Ops"}]
    monkeypatch.setattr(svc, "workspaces", workspaces)
    run(sharing.share(U, "A", "lha", "dbo", "t", "B"))
    c = run(sharing.share(U, "A", "lha", "dbo", "t", "C"))
    assert lk["calls"][-1][1] == {"writes": [{"type": "select", "user": "oidc~p9"}]} or "oidc~p9" not in str(lk["calls"][-1])
    b = next(x for x in sharing.of_table("lha", "dbo", "t") if x["to_pid"] == "B")
    run(sharing.unshare(U, "A", b["id"]))
    assert lk["calls"][-1][1] == {"deletes": [{"type": "select", "user": "oidc~p1"}]}           # p2 stays: C needs them
    run(sharing.unshare(U, "A", c["id"]))
    gone = lk["calls"][-1][1]["deletes"]
    assert {"type": "select", "user": "oidc~p2"} in gone and {"type": "select", "user": "oidc~p9"} not in gone   # (the hand-made one stays)


def test_who_may_share_what(lk):
    for args, why in ((("A", "lha", "dbo", "t", "A"), "already"), (("A", "lha", "dbo", "t", "C"), "you're in"), (("A", "other", "dbo", "t", "B"), "isn't in this workspace"),
                      (("A", "lha", "dbo", "nope", "B"), "no table")):
        with pytest.raises(ApiError, match=why):
            run(sharing.share(U, *args))
    lk["allowed"] = set()
    with pytest.raises(ApiError, match="Only workspace admins"):
        run(sharing.share(U, "A", "lha", "dbo", "t", "B"))
    with pytest.raises(ApiError, match="isn't shared"):
        run(sharing.unshare(U, "A", 999))


def test_a_workspace_that_goes(lk):
    run(sharing.share(U, "A", "lha", "dbo", "t", "B"))
    run(sharing.forget_workspace("B"))
    assert not sharing.shared_with("B") and not db.q("select * from table_grants")
    assert lk["calls"][-1][1] == {"deletes": [{"type": "select", "user": "oidc~p1"}, {"type": "select", "user": "oidc~p2"}]}   # (its people still exist)


def test_a_share_a_subscription_reads_through_stays_as_the_subscriptions(lk):
    """A product subscription that found the table already shared made no share of its own: ending that share would take away
    what the subscription's views read (ending a plain share made before the subscription would break its views)."""
    from app import productsubs
    productsubs.init()
    db.x("delete from product_shares")
    s = run(sharing.share(U, "A", "lha", "dbo", "t", "B"))
    db.x("insert into product_shares values (?,?,?,?,?)", 7, "lha", "dbo", "t", "B")
    n = len(lk["calls"])
    out = run(sharing.unshare(U, "A", s["id"]))
    kept = sharing.of_table("lha", "dbo", "t")
    assert out["kept_for_subscription"] and len(lk["calls"]) == n                                # (no grant taken back)
    assert [(x["to_pid"], x["by"], x["policy"]) for x in kept] == [("B", productsubs.BY, "exempt")]
    db.x("delete from product_shares")                                                          # without a subscription: it goes
    out = run(sharing.unshare(U, "A", kept[0]["id"]))
    assert not out.get("kept_for_subscription") and not sharing.of_table("lha", "dbo", "t")
