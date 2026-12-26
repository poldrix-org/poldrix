"""Route contract tests for Studio web endpoints (auth enforcement, 401/302/403, and bad-input guards)."""
from starlette.testclient import TestClient

from app import db
from app.main import app


def test_unauthenticated_studio_web_routes_redirect_to_login():
    db.init()
    client = TestClient(app, follow_redirects=False)
    for path in (
        "/workspaces",
        "/workspaces/new",
        "/catalog",
        "/monitor",
        "/account",
        "/tokens",
        "/admin/audit",
        "/admin/gateway",
        "/governance",
        "/w/00000000-0000-0000-0000-000000000000",
        "/w/00000000-0000-0000-0000-000000000000/quality",
        "/w/00000000-0000-0000-0000-000000000000/agents/1",
        "/w/00000000-0000-0000-0000-000000000000/apps/1",
    ):
        r = client.get(path)
        assert r.status_code in (302, 303, 307, 401, 403), f"{path} returned {r.status_code}"


def test_unauthenticated_rest_and_api_routes_reject():
    db.init()
    client = TestClient(app, follow_redirects=False)
    for method, path in (
        ("POST", "/api/rest/whoami"),
        ("POST", "/api/rest/list_workspaces"),
        ("GET", "/api/v1/workspaces/00000000-0000-0000-0000-000000000000/files"),
        ("POST", "/tokens"),
        ("POST", "/workspaces"),
    ):
        r = client.request(method, path)
        assert r.status_code in (302, 303, 307, 401, 403), f"{method} {path} returned {r.status_code}"


def test_health_endpoint_ok():
    client = TestClient(app)
    r = client.get("/healthz")
    assert r.status_code == 200
