"""What Studio's pages keep for a workspace's writers stays with them over MCP too: an app's code, usage and the pipelines
and functions it may start (list_apps), and the example values of a kept event schema (real events' fields), which
viewers and readers can't read as events either."""
import asyncio

import pytest

from app import appactions, apps, eventschema, mcp_server as m, nbstore, realtime as rt, services as svc
from app.auth import User

VIEWER = User(sid="s", sub="vic", username="vic", name="Vic", token="t")
WRITER = User(sid="s", sub="cat", username="cat", name="Cat", token="t")
SCHEMA = {"events": 2, "shapes": [{"name": "order", "fields": [
    {"name": "email", "type": "varchar", "required": True, "share": 1.0, "example": "ada@example.com"},
    {"name": "total", "type": "double precision", "required": True, "share": 1.0, "example": 12.5}]}],
    "columns": "email varchar, total double precision"}


@pytest.fixture
def ws(monkeypatch):
    async def access(user, pid):
        return True, user.username == "cat"
    monkeypatch.setattr(nbstore, "access", access)

    async def find(ref):
        return {"project-id": "P", "project-name": "Sales"}
    monkeypatch.setattr(m, "_find_seen", find)

    async def in_ws(user, pid):
        return True
    monkeypatch.setattr(svc, "in_workspace", in_ws)
    monkeypatch.setattr(apps, "list_for", lambda pid: [{"id": 1, "name": "Call List", "updated_by": "cat"}])
    monkeypatch.setattr(apps, "get", lambda pid, aid: {"description": "Who to call today", "code": "import streamlit as st"})
    monkeypatch.setattr(apps, "usage", lambda pid, aid=None: {1: {"people": 3, "opens": 9}})
    monkeypatch.setattr(appactions, "allowed", lambda aid: [{"pipeline": "Refresh", "who": "viewer", "parameters": []}])
    monkeypatch.setattr(appactions, "allowed_functions", lambda aid: [])
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "p."})
    monkeypatch.setattr(eventschema, "versions", lambda pid, stream: [
        {"version": 2, "at": 2.0, "by": "cat", "changes": ["total added"], "schema": SCHEMA},
        {"version": 1, "at": 1.0, "by": "cat", "changes": ["first"], "schema": SCHEMA}])


def as_(user, coro):
    tok = m._user.set(user)
    try:
        return asyncio.run(coro)
    finally:
        m._user.reset(tok)


def _call(tool, *a, **k):
    fn = getattr(tool, "__wrapped__", None) or getattr(tool, "fn", None) or tool
    return fn(*a, **k)


def test_list_apps_gives_viewers_names_and_addresses_only(ws):
    seen = as_(VIEWER, _call(m.list_apps, "Sales", "Call List"))["apps"]
    assert seen == [{"name": "Call List", "url": seen[0]["url"], "description": "Who to call today"}]
    full = as_(WRITER, _call(m.list_apps, "Sales", "Call List"))["apps"][0]
    assert full["code"] == "import streamlit as st" and full["opened_last_30_days"] == {"people": 3, "times": 9}
    assert full["may_start"][0]["pipeline"] == "Refresh"


def test_event_schemas_without_example_values_for_viewers(ws):
    seen = as_(VIEWER, _call(m.event_schema_versions, "Sales", "orders", with_schemas=True))
    assert "ada@example.com" not in str(seen) and "12.5" not in str(seen)
    assert seen["versions"][0]["schema"]["shapes"][0]["fields"][0]["name"] == "email"      # (the shape stays)
    full = as_(WRITER, _call(m.event_schema_versions, "Sales", "orders", with_schemas=True))
    assert "ada@example.com" in str(full)
    assert eventschema.versions("P", "orders")[0]["schema"]["shapes"][0]["fields"][0]["example"] == "ada@example.com"


def test_the_schema_panel_hides_the_examples_column_from_viewers():
    from app.web.common import tpl
    html = lambda can_write: tpl.get_template("_event_schema.html").render(
        P="P", short="orders", schema=eventschema.without_examples(SCHEMA) if not can_write else SCHEMA, versions=[],
        kept=None, error="", can_write=can_write)
    assert "Example" not in html(False) and "ada@example.com" not in html(False)
    assert "ada@example.com" in html(True)
