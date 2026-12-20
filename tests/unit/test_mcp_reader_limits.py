"""What the MCP tools keep from readers and check: a pipeline's webhook and Web-step headers aren't shown to readers and
viewers, reading Files through MCP is audited, a quality template's use is taken off by who applied it, by id, two tools
name the workspace in their answers, and copy_workspace refuses a viewer (and makes no second workspace of the name)."""
import asyncio
import json
from types import SimpleNamespace as U

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from app import audit, db, mcp_server as m, nbstore, pipelines as pl, services as svc
from app.auth import User

ANN = User(sid="", sub="s-ann", username="ann", name="Ann", token="t")
WS = {"project-id": "p-1", "project-name": "Sales"}
run = asyncio.run


@pytest.fixture
def ws(monkeypatch):
    async def find(ref):
        if ref in ("Sales", "p-1"):
            return WS
        raise ToolError(f"no workspace {ref!r} that you can see (list_workspaces shows them)")

    async def yes(user, pid):
        return True
    monkeypatch.setattr(m, "_find_seen", find)
    monkeypatch.setattr(svc, "in_workspace", yes)
    return monkeypatch


def _access(monkeypatch, write):
    async def access(user, pid):
        return True, write
    monkeypatch.setattr(nbstore, "access", access)


PIPE = {"id": 3, "name": "pl_bronze_erp", "schedule": "", "project_id": "p-1", "created_by": "ann",
        "settings": {"notify": {"url": "https://hooks.slack.com/services/T0/B0/secret", "emails": ["ann@x.example.net"], "on": "failure"}},
        "steps": [{"kind": "web", "name": "call", "source_url": "https://api.example/x", "headers": json.dumps({"Authorization": "Bearer abc123"})},
                  {"kind": "foreach", "items": "['a']", "inner": json.dumps([{"kind": "web", "headers": {"X-Key": "k-999"}}])},
                  {"kind": "alert", "sql": "select 1", "source_url": "https://outlook.office.com/webhook/zzz"}]}


def test_readers_dont_see_a_pipelines_webhooks_and_headers(ws):
    async def runs(pid, limit=10):
        return []
    ws.setattr(pl, "get", lambda pid, i: PIPE)
    ws.setattr(pl, "list_for", lambda pid: [PIPE])
    ws.setattr(pl, "runs", runs)
    ws.setattr(pl, "is_notebook_run", lambda p: False)
    _access(ws, False)
    with m.acting_as(ANN):
        got = json.dumps([run(m.get_pipeline("Sales", 3)), run(m.list_pipelines("Sales"))])
    for secret in ("hooks.slack.com", "ann@x.example.net", "abc123", "k-999", "outlook.office.com"):
        assert secret not in got, secret
    assert '"Authorization": "' in got and "https://api.example/x" in got            # (which headers there are, and where it calls)
    _access(ws, True)
    with m.acting_as(ANN):
        got = json.dumps(run(m.get_pipeline("Sales", 3)))
    assert "hooks.slack.com" in got and "abc123" in got                               # (writers see it all, to change it)


def test_reading_files_and_workspace_files_is_audited(ws):
    audit.init()
    db.x("delete from audit")

    async def lh(name, write=False):
        return "p-1"

    async def at(pid, lakehouse, path, write=False):
        return pid, lakehouse, path

    async def head(pid, lakehouse, path, n):
        return b"id,amount\n1,2\n", 14

    async def read(pid, name):
        return b"print(1)", 0
    ws.setattr(m, "_lh", lh)
    ws.setattr(m, "_files_at", at)
    ws.setattr(m.lakefiles, "read_head", head)
    ws.setattr(nbstore, "read", read)
    with m.acting_as(ANN):
        run(m.read_file("sales", "Files/raw/orders.csv"))
        run(m.read_workspace_file("Sales", "load.py"))
    rows = db.q("select action, project_id, target, via from audit order by id")
    assert {(r["action"], r["project_id"], r["target"], r["via"]) for r in rows} >= {
        ("Downloaded a file", "p-1", "sales/Files/raw/orders.csv", "mcp"), ("Downloaded a workspace file", "p-1", "load.py", "mcp")}


def test_a_template_use_is_taken_off_by_who_applied_it_not_their_name(monkeypatch):
    from app import qualitytemplates as qt
    qt.init()
    db.x("delete from quality_template_uses")
    db.x("delete from quality_templates where id=77")
    db.x("insert into quality_templates (id, name, definition, domain_id) values (77, 'Not empty', '{\"kind\": \"not_null\"}', NULL)")
    monkeypatch.setattr(qt, "apply_all", lambda tid: 0)
    anna, other_anna = U(sub="s-anna", username="anna", name="Anna de Vries"), U(sub="s-anna2", username="anna2", name="Anna de Vries")
    uid = db.x("insert into quality_template_uses (template_id, how, by, at, by_sub) values (77, 'table', 'Anna de Vries', 0, 's-anna')")
    with pytest.raises(svc.ApiError, match="who applied it"):
        qt.unuse(other_anna, uid)
    qt.unuse(anna, uid)
    assert not db.q("select 1 from quality_template_uses where id=?", uid)
    db.x("delete from quality_templates where id=77")


def test_two_tools_named_the_workspace_by_a_key_it_hasnt(ws):
    from app import aidocs, apps
    aidocs.init()
    ws.setattr(apps, "list_for", lambda pid: [])
    _access(ws, True)
    with m.acting_as(ANN):
        assert run(m.list_table_doc_drafts(workspace="Sales"))["workspace"] == "Sales"
        with pytest.raises(ToolError, match="no app 'nope' in Sales"):
            run(m.describe_app("Sales", "nope", "x"))


def test_copy_workspace_makes_no_second_workspace_of_a_name(ws):
    made = []

    async def export(user, pid, name):
        return {}

    async def create(user, name):
        made.append(name)
        return "p-new"
    ws.setattr(m.bundle, "export", export)
    ws.setattr(svc, "create_workspace", create)
    _access(ws, False)                                                   # (a viewer of Sales)
    with m.acting_as(ANN), pytest.raises(ToolError, match="viewer"):
        run(m.copy_workspace("Sales", "Sales"))
    assert made == []
