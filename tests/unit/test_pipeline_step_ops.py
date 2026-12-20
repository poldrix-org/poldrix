"""update_pipeline step_ops: change one step of a pipeline by name without resending the others."""
import asyncio

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from app import alerts, db, mailer, mcp_server as m, nbstore, pipelines as pl, services as svc, subs, triggers, variables
from app.auth import User

U = User(sid="", sub="u", username="ann", name="", token="t")


def wait(name="", v="1", **k):
    return {"kind": "wait", "value": v, **({"name": name} if name else {}), **k}


STEPS = [wait("a"), wait("b"), wait("c")]


def names(steps):
    return [s["name"] for s in steps]


def test_ops_by_name():
    assert names(m._step_ops(STEPS, [{"op": "move", "step": "c", "before": "a"}])) == ["c", "a", "b"]
    assert names(m._step_ops(STEPS, [{"op": "move", "step": "a", "after": "c"}])) == ["b", "c", "a"]
    assert names(m._step_ops(STEPS, [{"op": "delete", "step": "B"}])) == ["a", "c"]
    out = m._step_ops(STEPS, [{"op": "insert", "with": wait("x", 5), "after": "a"}, {"op": "insert", "with": wait("z")}])
    assert names(out) == ["a", "x", "b", "c", "z"] and out[1]["value"] == "5"          # cleaned like a full save
    out = m._step_ops(STEPS, [{"op": "replace", "step": "b", "with": {"kind": "sql", "name": "b", "lakehouse": "lh",
                                                                       "sql": "select 1;"}}])
    assert out[1] == {"kind": "sql", "name": "b", "lakehouse": "lh", "sql": "select 1"}
    out = m._step_ops([wait("a", timeout="60")], [{"op": "update", "step": "a", "fields": {"value": 9, "timeout": None}}])
    assert out == [{"kind": "wait", "name": "a", "value": "9"}]
    for bad in ([{"op": "delete", "step": "nope"}], [{"op": "insert", "with": wait("a")}],
                [{"op": "move", "step": "a", "before": "b", "after": "c"}], [{"op": "rename", "step": "a"}],
                [{"op": "replace", "step": "a"}], [{"op": "move", "step": "a", "before": "a"}]):
        with pytest.raises(ToolError):
            m._step_ops(STEPS, bad)


def test_unnamed_steps_keep_their_names():
    out = m._step_ops([wait(), wait(), wait("last", after=[{"step": "step1", "on": "success"}])],
                      [{"op": "delete", "step": "step2"}, {"op": "move", "step": "last", "before": "step1"}])
    assert names(out) == ["last", "step1"]          # "step1" is still the first wait, whatever its place


def test_update_pipeline_with_step_ops(monkeypatch):
    db.init(); pl.init(); variables.init(); triggers.init(); mailer.init(); alerts.init(); subs.init()  # noqa: E702

    async def workspaces(user):
        return [{"project-id": "w1", "project-name": "Sales"}]

    async def allowed(user, pid):
        return {"create_warehouse", "read_grants", "delete"}
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "allowed", allowed)
    monkeypatch.setattr(nbstore, "workspaces", workspaces)
    pid = pl.create("w1", "Ops", STEPS, "", U, None)
    try:
        with m.acting_as(U):
            out = asyncio.run(m.update_pipeline("Sales", pid, step_ops=[{"op": "move", "step": "c", "before": "a"}]))
            assert names(out["steps"]) == ["c", "a", "b"] and names(pl.get("w1", pid)["steps"]) == ["c", "a", "b"]
            with pytest.raises(ToolError, match="not both"):
                asyncio.run(m.update_pipeline("Sales", pid, steps=STEPS, step_ops=[{"op": "delete", "step": "a"}]))
            with pytest.raises(svc.ApiError, match="runs after 'nope'"):  # the same checks as a full save
                asyncio.run(m.update_pipeline("Sales", pid, step_ops=[
                    {"op": "update", "step": "a", "fields": {"after": [{"step": "nope", "on": "success"}]}}]))
    finally:
        pl.delete("w1", pid)
