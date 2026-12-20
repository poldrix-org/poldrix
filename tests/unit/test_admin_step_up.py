"""A platform admin's changes on Studio's own pages ask for a sign-in within the last 24 hours, as the admin pages do:
making and deleting a domain, naming its owners, removing a data product. Over MCP a personal access token keeps working
for platform-admin tools: only making the token asks for a recent sign-in (auth._token_callback)."""
import asyncio
import base64
import json
import time

import pytest

from app import auth, datagov, mcp_server as m, tenant
from app.auth import User
from app.web import governance


def _admin(signed_in_ago: float) -> User:
    claims = {"sub": "adm", "groups": ["poldrix-admins"], "auth_time": time.time() - signed_in_ago}
    body = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return User(sid="", sub="adm", username="root", name="Root", token=f"x.{body}.y", pat="t1")


def test_deleting_a_domain_in_studio_asks_for_the_step_up(monkeypatch):
    gone = []
    monkeypatch.setattr(datagov, "delete_domain", lambda did: gone.append(did) or "Sales")
    with pytest.raises(auth.StepUpRequired):
        asyncio.run(governance.gov_domain_delete(1, _admin(2 * 86400)))
    assert gone == []


def test_making_a_domain_in_studio_asks_for_the_step_up(monkeypatch):
    made = []
    monkeypatch.setattr(datagov, "save_domain", lambda *a, **k: made.append(a))
    with pytest.raises(auth.StepUpRequired):
        asyncio.run(governance.gov_domain_new("Sales", "", "", _admin(2 * 86400)))
    assert made == []


def test_an_admins_access_token_keeps_doing_platform_admin_tools(monkeypatch):
    done = []
    monkeypatch.setattr(tenant, "set_", lambda key, on, by: done.append((key, on)))
    monkeypatch.setattr(m.audit, "record", lambda *a, **k: None)
    tok = m._user.set(_admin(30 * 86400))
    try:
        fn = getattr(m.set_tenant_setting, "__wrapped__", None) or getattr(m.set_tenant_setting, "fn", None) or m.set_tenant_setting
        asyncio.run(fn("external_ai", True))
    finally:
        m._user.reset(tok)
    assert done == [("external_ai", True)]
