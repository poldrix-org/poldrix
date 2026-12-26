"""Contract tests across every MCP tool registered in studio/app/mcp_server.py."""
import asyncio
import re

import pytest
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


def _hints():
    """Each tool's hints under the names a client gets them by."""
    return {t.name: t.annotations.model_dump(by_alias=True) for t in asyncio.run(ms.mcp.list_tools())}


def test_a_tool_must_say_what_it_does():
    with pytest.raises(TypeError):
        ms.tool()
    with pytest.raises(ValueError):
        ms.tool("writes")


def test_every_tool_sends_one_clear_hint():
    for name, a in _hints().items():
        assert a["readOnlyHint"] in (True, False) and a["destructiveHint"] in (True, False), name
        assert not (a["readOnlyHint"] and a["destructiveHint"]), name


def test_hints_agree_with_what_the_names_say():
    hints = _hints()
    takes_away = re.compile(r"(delete|drop|remove|purge|revoke|unshare|disallow|save|write)_")
    looks = re.compile(r"(list|get|search|describe_table|read_(file|notebook|workspace_file)|plan|explain|preview|compare)(_|$)")
    # makes a named version of its own, never over another; adds an allowed address
    fine = {"save_version", "save_gateway_entry"}
    assert [n for n, a in hints.items() if takes_away.match(n) and not a["destructiveHint"] and n not in fine] == []
    assert [n for n, a in hints.items() if looks.match(n) and not a["readOnlyHint"]] == []


def test_free_form_sql_and_code_get_the_worst_case():
    """A tool given SQL or code to run is destructive, unless it reads (it refuses anything else) or only keeps it."""
    keeps = {"create_alert"}                               # (made new; its SQL runs on its schedule)
    hints, wrong = _hints(), []
    for t in asyncio.run(ms.mcp.list_tools()):
        schema = getattr(t, "input_schema", None) or getattr(t, "inputSchema", None) or {}
        if {"sql", "code", "sql_template"} & set(schema["properties"]) and t.name not in keeps:
            if not (hints[t.name]["readOnlyHint"] or hints[t.name]["destructiveHint"]):
                wrong.append(t.name)
    assert wrong == []
    for name in ("run_sql", "eventhouse_sql", "query_sql_database", "query_connection", "run_saved_query", "run_notebook",
                 "run_pipeline", "run_function", "purge_product"):
        assert hints[name]["destructiveHint"], name


def test_reads_that_run_code_or_use_a_model_stay_in_the_audit_log():
    hints = _hints()
    assert all(hints[n]["readOnlyHint"] for n in ms.AUDITED_READS)
