"""What the platform can do is reachable, and described, over MCP."""
import asyncio
import inspect
import json

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from app import audit, datagov, db, folders, insights, items, marks, mcp_server as m, nbversions, pipelines as pl, recycle, services as svc, subs, agents
from app.auth import User
from support import repo_path

U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run


@pytest.fixture
def ws(monkeypatch):
    db.init()
    for x in (pl, items, folders, marks, recycle, audit, insights, nbversions, subs, agents, datagov):
        x.init()
    for t in ("audit", "agents", "item_marks", "recycle", "trino_queries"):
        db.x(f"delete from {t}")

    async def workspaces(user):
        return [{"project-id": "w1", "project-name": "Sales"}]
    acts = {"create_warehouse", "read_grants", "delete"}

    async def allowed(user, pid):
        return set(acts)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "allowed", allowed)
    import app.nbstore as nb
    monkeypatch.setattr(nb, "workspaces", workspaces)
    yield acts
    for t in ("audit", "agents", "item_marks", "recycle", "trino_queries"):
        db.x(f"delete from {t}")


def call(fn, *a, **k):
    with m.acting_as(U):
        return run(fn(*a, **k))


def test_every_step_kind_and_setting_is_described():
    for kind in pl.KINDS:
        if kind != "report":                              # (made with save_report_subscription)
            assert f'"kind": "{kind}"' in m.STEP_HELP, kind
    for key in ("at_once", "watermark", "deleted", "keys", "cases", "tries", "on_error", "actions"):
        assert f'"{key}"' in m.STEP_HELP and key in m._STEP_KEYS, key
    for t in ('"pipeline"', '"file"', '"stream"', "trigger_events", "trigger_files", '"schedules"', '"parallel"', '"notify"'):
        assert t in m.SETTINGS_HELP, t
    from app import main
    assert set(main.STEP_KEYS) - {"after"} <= set(m._STEP_KEYS)


def test_tools_are_named_in_the_instructions_and_exist():
    import re
    have = {t.name for t in run(m.mcp.list_tools())}
    used = set(re.findall(r"\b((?:list|create|delete|restore|save|ask|set|run|get|add|send|start|mark|query|audit|table|lakehouse|maintain|search|rerun|write|load|upload|enable|ingest|sink|eventhouse)_[a-z_]+)\b", m.INSTRUCTIONS))
    assert used <= have | {"lakehouse_x"}, used - have
    for n in ("eventstream_stats", "delete_data_agent", "list_report_subscriptions", "list_notebook_versions"):
        assert n in have
    for t in run(m.mcp.list_tools()):
        assert t.description and len(t.description) > 15, t.name


def test_admin_tools(ws):
    audit.record("bob", "b", "studio", "Deleted an item", "w1", "", True, {"ref": "query:1"})
    audit.record("eve", "e", "studio", "Deleted an item", "w2")
    assert [e["person"] for e in call(m.audit_log, "Sales")["entries"]] == ["bob"]
    assert call(m.query_insights, "Sales")["totals"]["n"] == 0
    for f in (m.audit_log, m.query_insights):
        with pytest.raises(ToolError, match="platform admins"):
            call(f)
    ws.discard("read_grants")
    for f in (m.audit_log, m.query_insights):
        with pytest.raises((ToolError, svc.ApiError), match="Only workspace admins"):
            call(f, "Sales")


def test_marks_and_agents(ws, monkeypatch):
    assert call(m.mark_item, "Sales", "query:1", "certified", "gold, x") == {"ref": "query:1", "endorsement": "certified", "tags": ["gold", "x"]}
    db.x("insert into agents (project_id, name, tables, instructions, examples) values ('w1', 'Bot', ?, '', '[]')", json.dumps(["lh.a.b"]))
    from app import aiconfig

    async def ask(user, pid, a, q, history):
        for e in ({"t": "text", "v": "hm"}, {"t": "tool"}, {"t": "query", "sql": "s", "columns": ["n"], "rows": [[1]]}, {"t": "text", "v": "One."}):
            yield json.dumps(e)
    monkeypatch.setattr(agents, "ask", ask)
    monkeypatch.setattr(aiconfig, "allowed", lambda u: True)
    assert call(m.ask_data_agent, "Sales", "bot", "How many?") == {"answer": "One.", "queries": [{"sql": "s", "columns": ["n"], "rows": [[1]]}]}
    with pytest.raises(ToolError, match="no single data agent"):
        call(m.ask_data_agent, "Sales", "nobody", "?")
    call(m.delete_data_agent, "Sales", "Bot")
    assert [x["kind"] for x in call(m.list_recycle_bin, "Sales")["items"]] == ["agent"]


def test_a_changed_agent_keeps_its_model(ws, monkeypatch):
    from app import semantic
    semantic.init()
    db.x("delete from semantic_models")
    sid = db.x("insert into semantic_models (project_id, name, definition) values ('w1', 'sales', '{}')")
    a = call(m.save_data_agent, "Sales", "Bot", [], model="sales")["id"]
    call(m.save_data_agent, "Sales", "Bot", [], instructions="new", id=a)
    assert call(m.list_data_agents, "Sales")["agents"][0]["model"] == "sales"
    call(m.delete_data_agent, "Sales", "Bot")
    rid = call(m.list_recycle_bin, "Sales")["items"][0]["id"]
    db.x("delete from semantic_models where id=?", sid)
    with pytest.raises(svc.ApiError, match="semantic model was deleted"):
        run(recycle.restore(U, "w1", rid))
    from app import aiconfig
    monkeypatch.setattr(aiconfig, "default_model", lambda **k: {"id": 1})
    out = [json.loads(x) for x in run(_all(agents.ask(U, "w1", {"name": "x", "model_id": sid, "tables": []}, "?", [])))]
    assert out[0]["t"] == "error" and "can't be used" in out[0]["v"]


async def _all(gen):
    return [x async for x in gen]


def test_instructions_fit_and_best_practices_are_the_doc():
    """Claude Code cuts a server's instructions at 4,096 characters: what's after never reaches the agent. The guide the
    best_practices tool serves is docs/best-practices.md, copied into the image (the docs aren't in it)."""
    from pathlib import Path
    assert len(m.INSTRUCTIONS) <= 4000, len(m.INSTRUCTIONS)
    doc = repo_path("docs/best-practices.md")
    copy = Path(m.__file__).parent / "guides" / "best-practices.md"
    assert copy.read_text() == doc.read_text(), "copy docs/best-practices.md to studio/app/guides/"
    out = run(m.best_practices())
    assert "Sharing and data products" in out["sections"] and "For AI agents" in out["sections"]
    got = run(m.best_practices("sharing"))["sections"]
    assert list(got) == ["Sharing and data products"] and "Products first" in got["Sharing and data products"]
    with pytest.raises(ToolError, match="No section"):
        run(m.best_practices("nothing like this"))
