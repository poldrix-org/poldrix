"""Refresh activities in pipelines — a Dataflow step (Fabric's Dataflow activity) and a Refresh semantic model step."""
import ast
import json
from types import SimpleNamespace

import pytest

from app import db, pipelines as pl, semantic, triggers
from app.auth import User
from app.services import ApiError
from support import repo_path

U = User(sid="", sub="u", username="u", name="", token="")
RUNNER = repo_path("images/pipelines/poldrix_pipelines/__init__.py")


@pytest.fixture
def ws():
    from app import alerts, dataflows, mailer
    pl.init(); triggers.init(); alerts.init(); mailer.init(); dataflows.init(); semantic.init()
    db.x("delete from pipelines"); db.x("delete from dataflows"); db.x("delete from semantic_models")
    flow_pipe = pl.create("w", "Dataflow: orders", [{"kind": "set", "variable": "x", "value": "1"}], "", U, {"dataflow": 1})
    with db.conn() as c:
        c.execute("insert into dataflows (id, project_id, name, spec, pipeline_id, updated_by, updated_at) values (1, 'w', 'Orders', '{}', ?, 'u', 0)", (flow_pipe,))
        c.execute("insert into dataflows (id, project_id, name, spec, pipeline_id, updated_by, updated_at) values (2, 'w', 'Unsaved', '{}', NULL, 'u', 0)")
        c.execute("insert into dataflows (id, project_id, name, spec, pipeline_id, updated_by, updated_at) values (3, 'v', 'Theirs', '{}', ?, 'u', 0)", (flow_pipe,))
        c.execute("insert into semantic_models (id, project_id, name, definition, lakehouse, schema_name, published, updated_by, updated_at) "
                  "values (7, 'w', 'sales', '{}', 'lh', 'gold', '[]', 'u', 0)")
        c.execute("insert into semantic_models (id, project_id, name, definition, updated_by, updated_at) values (8, 'w', 'draft', '{}', 'u', 0)")
    return flow_pipe


def test_dataflow_step_by_name_runs_its_pipeline(ws):
    pid = pl.create("w", "nightly", [{"kind": "dataflow", "name": "shape", "target": "orders"}], "", U)
    p = pl.get("w", pid)
    assert p["steps"][0]["target"] == "1"                         # kept as the dataflow's id (it may be renamed)
    assert pl.calls(p["steps"]) == {ws} and set(pl.reachable("w", p["steps"])) == {ws}
    assert pl.step_summary(p["steps"][0]) == ("Dataflow Orders", "inside this run")
    got = pl.child_for_run("w", pl.launch_steps(p["steps"]), pl.dataflow_pipeline("w", 1)["pipeline_id"], {})
    assert got["name"] == "Dataflow: orders" and [s["kind"] for s in got["steps"]] == ["set"]
    pl.validate("w", [{"kind": "foreach", "items": "['a']", "inner": json.dumps([{"kind": "dataflow", "name": "f", "target": "Orders"}])}], "", {})


def test_dataflow_step_rules(ws):
    for target, msg in (("nope", "no dataflow called nope"), ("2", "no pipeline yet"), ("3", "pick a dataflow"), ("", "pick a dataflow")):
        with pytest.raises(ApiError, match=msg):
            pl.create("w", "bad", [{"kind": "dataflow", "target": target}], "", U)


def test_semantic_step_rules(ws):
    pid = pl.create("w", "models", [{"kind": "semantic", "name": "m", "target": "Sales"}, {"kind": "set", "variable": "n", "value": "{{ steps.m.views }}"}], "", U)
    s = pl.get("w", pid)["steps"][0]
    assert s["target"] == "7" and pl.step_summary(s) == ("Refresh sales", "views in lh.gold")
    for target, msg in (("draft", "isn't published yet"), ("nope", "no semantic model called nope"), ("", "pick a semantic model")):
        with pytest.raises(ApiError, match=msg):
            pl.create("w", "bad", [{"kind": "semantic", "target": target}], "", U)
    assert "dataflow" in pl.INNER_KINDS and "semantic" in pl.INNER_KINDS
    assert pl.KIND_LABELS["semantic"] == "Refresh semantic model"


def test_runner_semantic_step_publishes_again():
    tree = ast.parse(RUNNER.read_text())
    keep = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_run_semantic"]
    sent = []
    ns = {"_studio": lambda label, path, body, token: sent.append(path) or {"model": "sales", "lakehouse": "lh", "schema": "gold",
                                                                           "views": ["lh.gold.sales_orders"], "dropped": [], "notes": []}}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "runner", "exec"), ns)
    logged = []
    ctx = SimpleNamespace(log=SimpleNamespace(info=logged.append))
    out = ns["_run_semantic"](ctx, SimpleNamespace(workspace_id="w"), "tok", SimpleNamespace(target="7"), "step 1/1 (semantic)")
    assert sent == ["/workspaces/w/semantic-models/7/publish"] and out == {"views": 1, "dropped": 0}
    assert "sales published in lh.gold: 1 view(s)" in logged[0]


def test_runner_dataflow_step_asks_for_the_dataflow():
    src = RUNNER.read_text()
    assert 'step.kind in ("pipeline", "dataflow")' in src and '{"dataflow": int(step.target)} if step.kind == "dataflow"' in src
