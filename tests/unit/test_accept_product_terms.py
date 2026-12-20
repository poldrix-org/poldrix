"""accept_product_terms: a subscribing workspace's writer accepts a product's changed terms (before, only Studio's page could)."""
import asyncio

import pytest

from app import audit, datagov, mcp_server as m, productsubs


class U:
    username, sub, name = "grace", "s-grace", "Grace Liu"


@pytest.fixture
def sub(monkeypatch):
    m._user.set(U)
    state = {"s": {"id": 38, "status": "active"}, "changed": True, "writable": True, "accepted": []}

    async def product(name):
        return {"id": 47, "name": "Shop Sales & orders"}, None

    async def find(w):
        return "finance"

    async def writable(w):
        return state["writable"]

    async def names():
        return {}
    monkeypatch.setattr(m, "_product", product)
    monkeypatch.setattr(m, "_find_ws_any", find)
    monkeypatch.setattr(m, "_writable", writable)
    monkeypatch.setattr(datagov, "workspace_names", names)
    monkeypatch.setattr(productsubs, "current", lambda pid, w: state["s"])
    monkeypatch.setattr(productsubs, "terms_changed", lambda s, p: state["changed"])
    monkeypatch.setattr(productsubs, "accept_again", lambda user, s, p: state["accepted"].append(user.username) or {**s, "accepted_by": user.name})
    monkeypatch.setattr(productsubs, "out", lambda s, names: s)
    monkeypatch.setattr(audit, "record", lambda *a, **k: None)
    return state


def test_a_writer_accepts_changed_terms(sub):
    out = asyncio.run(m.accept_product_terms("Shop Sales & orders", "Shop Finance"))
    assert out["accepted_by"] == "Grace Liu" and sub["accepted"] == ["grace"]


@pytest.mark.parametrize("what, msg", [("writable", "may write"), ("changed", "haven't changed"), ("ended", "no active subscription")])
def test_refused(sub, what, msg):
    if what == "ended":
        sub["s"] = {"id": 38, "status": "ended"}
    else:
        sub[what] = False
    with pytest.raises(m.ToolError, match=msg):
        asyncio.run(m.accept_product_terms("Shop Sales & orders", "Shop Finance"))
    assert sub["accepted"] == []
