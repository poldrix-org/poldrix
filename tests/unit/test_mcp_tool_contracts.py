"""Contract tests across every MCP tool registered in studio/app/mcp_server.py."""
import asyncio

from starlette.testclient import TestClient

from app import mcp_server as ms
from app.main import app


def test_all_registered_mcp_tools_have_valid_contracts():
    tools = asyncio.run(ms.mcp.list_tools())
    assert len(tools) >= 350, f"expected >= 350 MCP tools, got {len(tools)}"
    names = set()
    for t in tools:
        assert t.name and t.name == t.name.strip(), f"invalid tool name: {t.name!r}"
        assert t.name not in names, f"duplicate MCP tool name: {t.name}"
        names.add(t.name)
        assert (t.description or "").strip(), f"MCP tool {t.name} has empty description"
        schema = getattr(t, "input_schema", None) or getattr(t, "inputSchema", None) or {}
        assert schema.get("type") == "object", f"MCP tool {t.name} inputSchema must be object: {schema}"
        assert isinstance(schema.get("properties", {}), dict), f"MCP tool {t.name} properties not dict"
    assert {"whoami", "list_workspaces", "run_sql", "save_product_draft"} <= names


def test_mcp_endpoint_rejects_unauthenticated_requests():
    client = TestClient(app)
    r = client.post(
        "/mcp",
        headers={"Accept": "application/json, text/event-stream"},
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}},
    )
    assert r.status_code == 401
