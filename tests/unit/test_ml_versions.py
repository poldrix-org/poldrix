"""ml_model_version: delete a registered model's version, or point an alias (champion, challenger) at one."""
import asyncio

import pytest
from fastapi import HTTPException
from mcp.server.mcpserver.exceptions import ToolError

from app import db, endpoints, mcp_server as m, ml, nbstore, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run


@pytest.fixture
def mlf(monkeypatch):
    db.init(); endpoints.init()  # noqa: E702
    db.x("delete from model_endpoints")
    state = {"versions": {"1", "2"}, "aliases": {"champion": "1"}, "calls": []}

    async def models(pid):
        return [{"name": "demand", "aliases": [{"alias": a, "version": v} for a, v in state["aliases"].items()]}]

    async def api(pid, method, path, **kw):
        state["calls"].append((method, path, kw.get("json") or kw.get("params")))
        if path == "model-versions/get" and kw["params"]["version"] not in state["versions"]:
            raise HTTPException(502, "MLflow: RESOURCE_DOES_NOT_EXIST")
        return {}
    monkeypatch.setattr(ml, "models", models)
    monkeypatch.setattr(ml, "_api", api)
    yield state
    db.x("delete from model_endpoints")


def test_delete_and_alias(mlf):
    assert run(ml.delete_version("w1", "demand", 2)) == "2"
    assert mlf["calls"][-1] == ("DELETE", "model-versions/delete", {"name": "demand", "version": "2"})
    with pytest.raises(ApiError, match="no version 7"):
        run(ml.delete_version("w1", "demand", 7))
    with pytest.raises(ApiError, match="Model not found"):
        run(ml.delete_version("w1", "other", 1))
    db.x("insert into model_endpoints (project_id, model, version) values ('w1', 'demand', '1')")
    with pytest.raises(ApiError, match="endpoint"):
        run(ml.delete_version("w1", "demand", 1))                      # served right now
    assert run(ml.set_alias("w1", "demand", "challenger", "2")) == "2"
    assert mlf["calls"][-1] == ("POST", "registered-models/alias", {"name": "demand", "alias": "challenger", "version": "2"})
    for bad in ("latest", "v3", "two words", ""):
        with pytest.raises(ApiError, match="alias"):
            run(ml.set_alias("w1", "demand", bad, "2"))
    run(ml.remove_alias("w1", "demand", "champion"))
    assert mlf["calls"][-1] == ("DELETE", "registered-models/alias", {"name": "demand", "alias": "champion"})
    with pytest.raises(ApiError, match="no alias"):
        run(ml.remove_alias("w1", "demand", "nope"))


def test_the_tool_needs_a_writer(mlf, monkeypatch):
    async def workspaces(user):
        return [{"project-id": "w1", "project-name": "Sales"}]
    acts = {"read_grants"}

    async def allowed(user, pid):
        return set(acts)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "allowed", allowed)
    monkeypatch.setattr(nbstore, "workspaces", workspaces)
    with m.acting_as(U):
        with pytest.raises(ToolError, match="you're a viewer"):
            run(m.ml_model_version("Sales", "demand", "delete", 2))
        acts.add("create_warehouse")
        assert run(m.ml_model_version("Sales", "demand", "alias", 2, "champion")) == {"model": "demand", "alias": "champion", "version": "2"}
        with pytest.raises(ToolError, match="no version"):
            run(m.ml_model_version("Sales", "demand", "delete", 9))
        with pytest.raises(ToolError, match="action"):
            run(m.ml_model_version("Sales", "demand", "rename", 1))


def test_a_models_versions_with_their_main_metric_and_run(monkeypatch):
    """One question to MLflow for all runs; a version whose run is gone says so instead of failing."""
    run_a, asked = "a" * 32, []

    async def api(pid, method, path, **kw):
        asked.append(path)
        return {"model-versions/search": {"model_versions": [{"version": "9", "creation_timestamp": 1000, "run_id": run_a}, {"version": "10", "creation_timestamp": 2000, "run_id": "b" * 32}, {"version": "2"}]},
                "registered-models/search": {"registered_models": [{"name": "churn", "aliases": [{"alias": "champion", "version": "9"}]}]},
                "experiments/search": {"experiments": [{"experiment_id": "4", "name": "e"}]},
                "runs/search": {"runs": [{"info": {"run_id": run_a, "run_name": "calm-owl", "experiment_id": "4"}, "data": {"metrics": [{"key": "training_accuracy", "value": 1.0}, {"key": "val_rmse", "value": 0.4}]}}]}}[path]
    monkeypatch.setattr(ml, "_api", api)
    got = asyncio.run(ml.versions("p", "churn"))
    assert [v["version"] for v in got] == ["10", "9", "2"] and asked.count("runs/search") == 1
    assert got[1]["metric"] == ("val_rmse", 0.4) and got[1]["run_name"] == "calm-owl" and got[1]["aliases"] == ["champion"]
    assert got[0]["run"] is None and got[0]["metric"] is None and got[2]["at"] is None


def test_the_main_metric_is_one_of_a_test_before_one_of_the_training():
    assert ml.main_metric({"training_roc_auc": 1.0, "test_f1": 0.7, "test_accuracy": 0.8})[0] == "test_accuracy"
    assert ml.main_metric({"best_loss": 0.2, "system/cpu": 3})[0] == "best_loss" and ml.main_metric({"system/cpu": 3}) is None
