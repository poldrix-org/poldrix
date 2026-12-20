"""What only a workspace's writers see (saved notebook outputs, a Web step's header values, alert webhooks and e-mails) doesn't
reach viewers and readers by the side doors: the export bundle, copy_workspace and branch_out are for contributors and up,
and the workspace history shows them pipelines without those secrets (MCP history_commit, the history's diff)."""
import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from app import auth, bundle, definitions as df, gitcmd, localgit, mcp_server as m, nbstore, services as svc
from app.auth import User
from app.mcp_server import ToolError

VIEWER = User(sid="s", sub="vic", username="vic", name="Vic", token="t")
WRITER = User(sid="s", sub="cat", username="cat", name="Cat", token="t")
TOKEN = "Bearer sk-live-0123456789"
HOOK = "https://hooks.example.com/services/T000/B000/secret"
PIPELINE = df.dump({"steps": [
    {"kind": "web", "url": "https://api.example.com/x", "headers": {"Authorization": TOKEN}},
    {"kind": "alert", "source_url": HOOK, "actions": [{"kind": "webhook", "url": HOOK}, {"kind": "email", "emails": "ops@example.com"}]},
    {"kind": "foreach", "inner": [{"kind": "web", "url": "https://api.example.com/y", "headers": {"X-Key": TOKEN}}]}],
    "parameters": [], "parallel": False, "schedules": []})


@pytest.fixture
def roles(monkeypatch):
    async def access(user, pid):
        return True, user.username == "cat"
    monkeypatch.setattr(nbstore, "access", access)

    async def workspaces(user):
        return [{"project-id": "P", "project-name": "Sales"}]
    monkeypatch.setattr(svc, "workspaces", workspaces)

    async def in_ws(user, pid):
        return True
    monkeypatch.setattr(svc, "in_workspace", in_ws)

    async def find(ref):
        return {"project-id": "P", "project-name": "Sales"}
    monkeypatch.setattr(m, "_find_seen", find)
    exported = []

    async def export(user, pid, name):
        exported.append(user.username)
        return b"zip"
    monkeypatch.setattr(bundle, "export", export)
    return exported


def as_(user, coro):
    tok = m._user.set(user)
    try:
        return asyncio.run(coro)
    finally:
        m._user.reset(tok)


def _call(tool, *a, **k):
    fn = getattr(tool, "__wrapped__", None) or getattr(tool, "fn", None) or tool
    return fn(*a, **k)


def test_for_viewer_leaves_out_headers_webhooks_and_emails():
    seen = df.for_viewer("pipelines/Load.json", PIPELINE).decode()
    assert TOKEN not in seen and HOOK not in seen and "ops@example.com" not in seen
    assert "https://api.example.com/x" in seen and "Authorization" in seen          # (what the step does stays readable)
    assert df.for_viewer("queries/q.sql", b"select 1") == b"select 1"


def test_copy_workspace_and_branch_out_need_a_writer(roles):
    with pytest.raises(ToolError, match="viewer"):
        as_(VIEWER, _call(m.copy_workspace, "Sales", "Mine"))
    assert roles == []                                                               # (nothing was exported)
    with pytest.raises(ToolError, match="viewer"):
        as_(VIEWER, _call(m.branch_out, "Sales", "abc123", "Mine", "mine"))


def test_the_export_bundle_needs_a_writer(roles):
    from app.main import app
    app.dependency_overrides[auth.current_user] = lambda: VIEWER
    try:
        r = TestClient(app).get("/w/P/export", follow_redirects=False)
        assert r.status_code == 403 and roles == []
        app.dependency_overrides[auth.current_user] = lambda: WRITER
        r = TestClient(app).get("/w/P/export", follow_redirects=False)
        assert r.status_code == 200 and r.content == b"zip" and roles == ["cat"]
    finally:
        app.dependency_overrides.pop(auth.current_user, None)


def test_the_history_shows_viewers_pipelines_without_secrets(roles, monkeypatch):
    blobs = {"c2": PIPELINE, "c1": df.dump({"steps": [], "parameters": [], "parallel": False, "schedules": []})}

    async def resolve(pid, sha):
        return "repo", sha

    async def tree(repo, sha):
        return {"pipelines/Load.json": (sha, len(blobs[sha]))}

    async def git(repo, *args):
        if args[0] == "rev-parse":
            return b"c1\n"
        return blobs[args[-1]]
    monkeypatch.setattr(localgit, "resolve", resolve)
    monkeypatch.setattr(gitcmd, "tree", tree)
    monkeypatch.setattr(gitcmd, "git", git)
    seen = json.dumps(as_(VIEWER, _call(m.history_commit, "Sales", "c2", "pipelines/Load.json")))
    assert TOKEN not in seen and HOOK not in seen and "ops@example.com" not in seen
    full = json.dumps(as_(WRITER, _call(m.history_commit, "Sales", "c2", "pipelines/Load.json")))
    assert TOKEN in full and HOOK in full
