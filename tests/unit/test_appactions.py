"""Apps that start a pipeline (appactions.py): allowed per app by a workspace admin, for contributors or every viewer;
the run is the workspace's, with the viewer's name; values only the pipeline's parameters; a try-out starts nothing."""
import asyncio
import time
from types import SimpleNamespace

import pytest

from app import appactions as aa, apps, audit, db, pipelines as pl, recycle, services as svc, triggers, alerts, mailer, tenant, variables
from app.auth import User
from app.services import ApiError

run = asyncio.run
ADMIN = User(sid="", sub="a", username="ann", name="Ann", token="")
VIEWER = User(sid="", sub="v", username="vic", name="Vic", token="")


@pytest.fixture
def ws(monkeypatch):
    pl.init(); triggers.init(); alerts.init(); mailer.init(); recycle.init(); audit.init(); tenant.init(); variables.init(); apps.init()
    from app import subs
    subs.init()
    for t in ("pipelines", "app_actions", "app_action_starts", "apps"):
        db.x(f"delete from {t}")

    async def require(user, pid, what, doing):
        if user.username != "ann":
            raise ApiError(f"Only workspace admins can {doing}.")
    monkeypatch.setattr(svc, "require", require)
    launched = []

    async def launch(pipeline, user, values=None, trigger="manual", by="", **kw):
        launched.append({"pipeline": pipeline["name"], "user": user, "values": values, "trigger": trigger, "by": by, **kw})
        return f"run{len(launched)}"
    monkeypatch.setattr(pl, "launch", launch)
    p = pl.create("w1", "Credit holds", [{"kind": "set", "variable": "x", "value": "{{ customers }}"}], "", ADMIN,
                  {"parameters": [{"name": "customers", "default": ""}]})
    db.x("insert into apps (project_id, name, code, updated_by, updated_at) values ('w1', 'Controllers desk', '', 'ann', 0)")
    app_id = db.q("select id from apps where name='Controllers desk'")[0]["id"]
    return SimpleNamespace(p=p, app=app_id, launched=launched)


def test_only_admins_allow_and_only_allowed_apps_start(ws):
    with pytest.raises(ApiError, match="may not start"):
        run(aa.start(VIEWER, "contributor", "w1", ws.app, "Credit holds", {"customers": "1,2"}))
    with pytest.raises(ApiError, match="Only workspace admins"):
        run(aa.allow(VIEWER, "w1", ws.app, "Credit holds"))
    with pytest.raises(ApiError, match="who:"):
        run(aa.allow(ADMIN, "w1", ws.app, "Credit holds", who="everyone"))
    assert run(aa.allow(ADMIN, "w1", ws.app, "Credit holds"))["who"] == "contributor"
    assert [g["pipeline"] for g in aa.allowed(ws.app)] == ["Credit holds"]
    out = run(aa.start(VIEWER, "contributor", "w1", ws.app, "credit holds", {"customers": "1,2"}))
    assert out["started"] and out["run_id"] == "run1" and "/pipelines/" in out["url"]
    l = ws.launched[0]
    assert l["user"] is None and l["trigger"] == "app" and l["by"] == "Vic in Controllers desk"
    assert l["values"] == {"customers": "1,2"} and l["tags"] == {"poldrix/from-app": str(ws.app), "poldrix/app-viewer": "vic"}


def test_who_may_press(ws):
    run(aa.allow(ADMIN, "w1", ws.app, ws.p))
    with pytest.raises(ApiError, match="Only contributors"):
        run(aa.start(VIEWER, "viewer", "w1", ws.app, ws.p, {}))
    run(aa.allow(ADMIN, "w1", ws.app, ws.p, who="viewer"))                    # (again: changes who)
    assert run(aa.start(VIEWER, "viewer", "w1", ws.app, ws.p, {}))["started"]


def test_values_only_the_pipelines_parameters(ws):
    run(aa.allow(ADMIN, "w1", ws.app, ws.p))
    with pytest.raises(ApiError, match="Unknown parameter"):
        run(aa.start(VIEWER, "contributor", "w1", ws.app, ws.p, {"sql": "DROP TABLE x"}))
    with pytest.raises(ApiError, match="longer than"):
        run(aa.start(VIEWER, "contributor", "w1", ws.app, ws.p, {"customers": "x" * 5000}))
    assert run(aa.start(VIEWER, "contributor", "w1", ws.app, ws.p, {"customers": 42}))["started"]
    assert ws.launched[-1]["values"] == {"customers": "42"}


def test_try_out_starts_nothing(ws):
    out = run(aa.start(ADMIN, "admin", "w1", 0, ws.p, {"customers": "1"}, test=True))
    assert out["started"] is False and out["test"] and ws.launched == []


def test_rate_limit_per_viewer(ws, monkeypatch):
    run(aa.allow(ADMIN, "w1", ws.app, ws.p))
    monkeypatch.setattr(aa, "PER_VIEWER", (2, 600))
    for _ in range(2):
        run(aa.start(VIEWER, "contributor", "w1", ws.app, ws.p, {}))
    with pytest.raises(ApiError, match="At most 2"):
        run(aa.start(VIEWER, "contributor", "w1", ws.app, ws.p, {}))
    assert run(aa.start(ADMIN, "admin", "w1", ws.app, ws.p, {}))["started"]      # (someone else may)


def test_disallow_and_forgotten_with_the_pipeline(ws):
    run(aa.allow(ADMIN, "w1", ws.app, ws.p))
    run(aa.disallow(ADMIN, "w1", ws.app, ws.p))
    with pytest.raises(ApiError, match="may not start"):
        run(aa.start(VIEWER, "contributor", "w1", ws.app, ws.p, {}))
    run(aa.allow(ADMIN, "w1", ws.app, ws.p))
    pl.delete("w1", ws.p)
    assert aa.allowed(ws.app) == []


def test_socket_routes_start_requests(ws, monkeypatch):
    run(aa.allow(ADMIN, "w1", ws.app, ws.p))
    db.x("insert into app_caps (cap, sid, project_id, app_id, expires) values ('c1', 's1', 'w1', ?, ?)", ws.app, time.time() + 60)

    async def viewer(sid, pid):
        return VIEWER

    async def role(user, pid):
        return "contributor"
    monkeypatch.setattr(apps, "_viewer", viewer)
    monkeypatch.setattr(apps, "_role", role)
    out = run(apps.answer({"cap": "c1", "start": {"pipeline": "Credit holds", "values": {"customers": "7"}}}))
    assert out["started"] and ws.launched[-1]["values"] == {"customers": "7"}
    out = run(apps.answer({"cap": "c1", "start": {"pipeline": "Nope"}}))
    assert "No pipeline" in out["error"]


def test_an_app_calls_a_function_it_was_allowed(ws, monkeypatch):
    """poldrix_app.call_function: allowed per app and function by a workspace admin; runs as the viewer; a try-out calls nothing."""
    from app import udf
    udf.init()
    db.x("delete from udfs")
    db.x("delete from app_functions")
    db.x("delete from app_function_calls")
    item = udf.get("w1", udf.save("w1", None, "reorders", "import fabric.functions as fn\nudf = fn.UserDataFunctions()\n"
                                  "@udf.function()\ndef approve(stock_item_id: int, quantity: int) -> int:\n    return 7\n", ADMIN))
    ran = []

    async def run_(user, pid, x, function, args, via="studio", source=None):
        ran.append((user.username, pid, x["name"], function, args, via))
        return {"error": "quantity: 1 to 10,000", "log": "", "ms": 1} if args.get("quantity") == 0 else {"result": 7, "log": "", "ms": 1}
    monkeypatch.setattr(udf, "run", run_)
    with pytest.raises(ApiError, match="may not call reorders.approve"):
        run(aa.call(VIEWER, "viewer", "w1", ws.app, "reorders", "approve", {"stock_item_id": 1, "quantity": 5}))
    t = run(aa.call(VIEWER, "viewer", "w1", ws.app, "reorders", "approve", {}, test=True))
    assert t["called"] is False and t["test"] and ran == []                                          # (a try-out: nothing's called)
    with pytest.raises(ApiError, match="admins"):
        run(aa.allow_function(VIEWER, "w1", ws.app, "reorders", "approve"))
    with pytest.raises(ApiError, match="no function nope"):
        run(aa.allow_function(ADMIN, "w1", ws.app, "reorders", "nope"))
    assert run(aa.allow_function(ADMIN, "w1", ws.app, "reorders", "approve"))["who"] == "contributor"
    with pytest.raises(ApiError, match="Only contributors"):
        run(aa.call(VIEWER, "viewer", "w1", ws.app, "reorders", "approve", {"stock_item_id": 1, "quantity": 5}))
    run(aa.allow_function(ADMIN, "w1", ws.app, "reorders", "approve", who="viewer"))
    assert [(g["functions"], g["function"], g["who"]) for g in aa.allowed_functions(ws.app)] == [("reorders", "approve", "viewer")]
    out = run(aa.call(VIEWER, "viewer", "w1", ws.app, "reorders", "approve", {"stock_item_id": 1, "quantity": 5}))
    assert out == {"called": True, "result": 7, "function": "reorders.approve"}
    assert ran[-1] == ("vic", "w1", "reorders", "approve", {"stock_item_id": 1, "quantity": 5}, "app")      # (as the viewer)
    with pytest.raises(ApiError, match="quantity: 1 to 10,000"):                                         # (the function's own error)
        run(aa.call(VIEWER, "viewer", "w1", ws.app, "reorders", "approve", {"stock_item_id": 1, "quantity": 0}))
    monkeypatch.setattr(aa, "PER_VIEWER_CALLS", (2, 600))                                              # (two calls so far)
    with pytest.raises(ApiError, match="At most 2 calls"):
        run(aa.call(VIEWER, "viewer", "w1", ws.app, "reorders", "approve", {"stock_item_id": 1, "quantity": 5}))
    run(aa.disallow_function(ADMIN, "w1", ws.app, "reorders", "approve"))
    assert aa.allowed_functions(ws.app) == []
    aa.forget_app(ws.app)
