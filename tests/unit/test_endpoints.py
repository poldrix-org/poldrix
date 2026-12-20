"""Model endpoints (endpoints.py): who turns them on and calls them, rows, and load-on-first-use (runner and MLflow stood in)."""
import asyncio

import pytest

from app import dataroles, db, endpoints as ep, scoring
from app.auth import User
from app.services import ApiError

run = asyncio.run
ANN, VIC, RAY = (User(sid="", sub=s, username=s, name="", token="t") for s in ("ann", "vic", "ray"))


@pytest.fixture
def m(monkeypatch, tmp_path):
    db.init(); ep.init()
    db.x("delete from model_endpoints")
    roles = {"ann": "contributor", "vic": "viewer", "ray": "reader"}

    async def role_of(user, pid):
        return roles.get(user.sub, "")
    monkeypatch.setattr(dataroles, "role_of", role_of)

    async def model(pid, name):
        if name != "churn":
            raise ApiError("Model not found in this workspace.")
        return {"name": name, "versions": [3, 2, 1]}
    monkeypatch.setattr(scoring, "model", model)
    runner = {"loaded": set(), "asks": []}

    async def ask(req, timeout=150):
        runner["asks"].append(req)
        if "predict" in req:
            if req["predict"] not in runner["loaded"]:
                return {"not_loaded": True}
            return {"predictions": [len(r) for r in req["rows"]]}
        if "load" in req:
            runner["loaded"].add(req["load"])
            return {"loaded": True, "inputs": ["a"]}
        if "unload" in req:
            runner["loaded"].discard(req["unload"])
        return {"ok": True, "loaded": sorted(runner["loaded"])}
    monkeypatch.setattr(ep, "_ask", ask)
    fetched = []

    async def fetch(pid, model, version, folder):
        fetched.append((model, version))
    monkeypatch.setattr(ep, "_fetch", fetch)
    monkeypatch.setattr(ep, "_folder", lambda key: str(tmp_path / key.replace(":", "_")))
    yield {"runner": runner, "fetched": fetched}
    db.x("delete from model_endpoints")


def test_turning_on_and_versions(m):
    with pytest.raises(ApiError, match="Contributors"):
        run(ep.enable(VIC, "w1", "churn", 1))
    with pytest.raises(ApiError, match="no version 9"):
        run(ep.enable(ANN, "w1", "churn", 9))
    assert run(ep.enable(ANN, "w1", "churn", ""))["version"] == "3"                  # (the newest)
    run(ep.predict(VIC, "w1", "churn", [{"a": 1}]))
    assert "w1:churn:3" in m["runner"]["loaded"]
    run(ep.enable(ANN, "w1", "churn", 2))                                            # (another version: the old one unloaded)
    assert "w1:churn:3" not in m["runner"]["loaded"] and ep.get("w1", "churn")["version"] == "2"


def test_load_on_first_use_then_from_memory(m):
    run(ep.enable(ANN, "w1", "churn", 3))
    out = run(ep.predict(VIC, "w1", "churn", [{"a": 1, "b": 2}, {"a": 3}]))
    assert out["predictions"] == [2, 1] and out["loaded_now"] and m["fetched"] == [("churn", "3")]
    out = run(ep.predict(ANN, "w1", "churn", {"columns": ["a", "b"], "data": [[1, 2]]}))          # (MLflow's dataframe_split)
    assert out["predictions"] == [2] and not out["loaded_now"] and len(m["fetched"]) == 1
    assert ep.get("w1", "churn")["calls"] == 2


def test_who_calls_and_what_rows(m):
    run(ep.enable(ANN, "w1", "churn", 3))
    with pytest.raises(ApiError, match="Readers"):
        run(ep.predict(RAY, "w1", "churn", [{"a": 1}]))
    with pytest.raises(ApiError, match="no endpoint"):
        run(ep.predict(VIC, "w1", "other", [{"a": 1}]))
    for bad in ([], "x", [1, 2], [{"a": 1}] * 1001):
        with pytest.raises(ApiError):
            run(ep.predict(VIC, "w1", "churn", bad))


def test_turning_off_and_forgetting(m):
    run(ep.enable(ANN, "w1", "churn", 3))
    run(ep.predict(VIC, "w1", "churn", [{"a": 1}]))
    with pytest.raises(ApiError, match="Contributors"):
        run(ep.disable(VIC, "w1", "churn"))
    run(ep.disable(ANN, "w1", "churn"))
    assert not m["runner"]["loaded"] and ep.of_workspace("w1") == []
    run(ep.enable(ANN, "w1", "churn", 3))
    run(ep.forget_workspace("w1"))
    assert ep.of_workspace("w1") == []
