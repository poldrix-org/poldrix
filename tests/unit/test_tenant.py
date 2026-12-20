"""Tenant settings: everything on until a platform admin switches it off; off is refused with a clear reason."""
import pytest

from app import db, tenant
from app.services import ApiError


@pytest.fixture
def fresh():
    db.init(); tenant.init(); db.x("delete from tenant_settings")
    yield
    db.x("delete from tenant_settings")


def test_on_until_switched_off(fresh):
    assert all(s["on"] for s in tenant.all_())
    tenant.set_("downloads", False, "admin")
    assert not tenant.on("downloads") and tenant.on("sharing")
    with pytest.raises(ApiError, match="Download query results is turned off"):
        tenant.require("downloads")
    tenant.set_("downloads", True, "admin")
    tenant.require("downloads")


def test_unknown_key(fresh):
    with pytest.raises(ApiError):
        tenant.set_("everything", False, "admin")


def test_outside_ai_refused_when_off(fresh):
    import asyncio
    from app import aiproviders
    tenant.set_("external_ai", False, "admin")

    async def first():
        async for ev in aiproviders.chat({"provider": "anthropic", "model": "x", "api_key": "k"}, "s", [{"role": "user", "content": "hi"}], [], None):
            return ev
    ev = asyncio.run(first())
    assert ev["t"] == "error" and "outside the platform" in ev["v"]
