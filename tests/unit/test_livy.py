"""Livy API (livy.py): batches as runs of a Spark job definition, sessions as a kernel in the person's notebook server,
Livy's JSON shapes, and who may do what (a token; viewers read batches, contributors submit; a session is its owner's)."""
import json
import time

import pytest
from fastapi.testclient import TestClient

from app import db, livy, mcp_server as M, nbstore, pipelines as pl, tokens
from app.auth import User

ANN = User(sid="", sub="s-ann", username="ann", name="Ann", token="kc")
BOB = User(sid="", sub="s-bob", username="bob", name="Bob", token="kc")
WS = {"project-id": "p", "project-name": "Sales"}
H = {"Authorization": "Bearer poldrix_pat_ann"}
HB = {"Authorization": "Bearer poldrix_pat_bob"}


@pytest.fixture
def client(monkeypatch):
    from app import alerts, lakefiles, mailer, services, subs, triggers, variables
    from app.main import app
    db.init(); pl.init(); variables.init(); triggers.init(); mailer.init(); alerts.init(); subs.init(); livy.init()
    with db.conn() as c:
        c.execute("delete from livy_batches"); c.execute("delete from livy_sessions"); c.execute("delete from livy_statements")
    monkeypatch.setattr(lakefiles, "project_of", lambda lh: "p" if lh in ("sales", "hr") else None)

    async def auth(headers):
        who = {b"Bearer poldrix_pat_ann": ANN, b"Bearer poldrix_pat_bob": BOB}.get(headers.get(b"authorization"))
        if who is None:
            raise tokens.Invalid("send Authorization: Bearer <personal access token>")
        return who
    monkeypatch.setattr(M, "_authenticate", auth)

    async def find_ws(ref):
        if ref not in ("Sales", "p"):
            raise M.ToolError(f"no workspace {ref!r} that you can see")
        return WS
    monkeypatch.setattr(M, "_find_ws", find_ws)

    async def access(user, pid):                         # Ann contributes, Bob views
        return True, user.sub == "s-ann"
    monkeypatch.setattr(nbstore, "access", access)

    async def files(pid):
        return [{"name": "agg.py"}, {"name": "notes.md"}]
    monkeypatch.setattr(nbstore, "list_files", files)

    async def lakehouses(user, pid):
        return [{"sql_endpoint": "sales"}, {"sql_endpoint": "hr"}]
    monkeypatch.setattr(services, "lakehouses", lakehouses)
    monkeypatch.setattr(pl, "identity", lambda pid: {"client_id": "x"})

    async def nothing(*a, **k):
        return None
    launched = []

    async def launch(p, user, values=None, trigger="manual", by="", **kw):
        launched.append({"p": p, "user": user.username, "trigger": trigger, **kw})
        return f"run-{len(launched)}"
    monkeypatch.setattr(pl, "launch", launch)
    status = {}

    async def statuses(ids):
        return {i: status.get(i, "STARTED") for i in ids if i}
    monkeypatch.setattr(livy, "_statuses", statuses)

    async def events(run_id, limit=10_000):
        return [{"message": "job: running agg.py with Spark on sales", "level": "INFO"}, {"message": "  | 42 rows", "level": "INFO"},
                {"message": "debug: Multiprocess executor started", "level": "DEBUG"}]
    monkeypatch.setattr(pl, "run_events", events)
    cancelled = []

    async def cancel(run_id):
        cancelled.append(run_id)
    monkeypatch.setattr(pl, "cancel", cancel)
    with TestClient(app) as c:
        c.launched, c.status, c.cancelled = launched, status, cancelled
        yield c


def test_a_token_is_needed_and_the_workspace_must_be_yours(client):
    assert client.get("/api/livy/w/Sales/batches").status_code == 401
    assert client.get("/api/livy/w/Sales/batches", headers={"Authorization": "Bearer nope"}).status_code == 401
    r = client.get("/api/livy/w/Other/batches", headers=H)
    assert r.status_code == 404 and "Other" in r.json()["msg"]


def test_a_batch_runs_the_file_as_a_spark_job(client):
    r = client.post("/api/livy/w/Sales/batches", headers=H, json={
        "file": "agg.py", "args": ["--day", 5], "conf": {"spark.sql.shuffle.partitions": "8"}, "driverMemory": "2g",
        "lakehouse": "sales", "name": "nightly", "numExecutors": 4})
    assert r.status_code == 201, r.text
    b = r.json()
    assert isinstance(b["id"], int) and b["state"] == "starting" and b["appId"] == "run-1" and b["name"] == "nightly" and b["log"] == []
    run = client.launched[0]
    step = run["p"]["steps"][0]
    assert run["trigger"] == "livy" and run["tags"] == {"poldrix/livy-batch": str(b["id"])} and run["user"] == "ann"
    assert step["script"] == "agg.py" and step["lakehouse"] == "sales"
    assert json.loads(step["parameters"]) == {"args": ["--day", "5"], "conf": {"spark.sql.shuffle.partitions": "8", "spark.driver.memory": "2g"}}
    p = pl.same_name("p", "Livy: agg.py", None)
    assert p and pl.is_spark_job(p)                                                  # (an item of the workspace: Monitor shows its runs)
    from app import folders
    folders.init()
    [livy] = [f for f in folders.children("p", None) if f["name"] == "Livy"]
    assert folders.placement("p")[f"pipeline:{p['id']}"] == livy["id"]            # (filed out of the way)
    r2 = client.post("/api/livy/w/p/lakehouses/hr/batches", headers=H, json={"file": "agg.py"})
    assert r2.status_code == 201 and r2.json()["lakehouse"] == "hr"                 # (Fabric's URL shape names the lakehouse)
    assert pl.same_name("p", "Livy: agg.py", None)["id"] == p["id"]                 # (one item per file)


def test_batch_states_list_log_and_cancel(client):
    bid = client.post("/api/livy/w/Sales/batches", headers=H, json={"file": "agg.py", "lakehouse": "sales"}).json()["id"]
    lst = client.get("/api/livy/w/Sales/batches", headers=HB).json()                 # (viewers read the workspace's batches)
    assert lst["total"] == 1 and lst["from"] == 0 and lst["sessions"][0]["state"] == "running"
    one = client.get(f"/api/livy/w/Sales/batches/{bid}", headers=H).json()
    assert one["log"] == ["job: running agg.py with Spark on sales", "42 rows"]     # (the platform's chatter left out)
    assert client.get(f"/api/livy/w/Sales/batches/{bid}/log?from=1&size=5", headers=H).json() == \
        {"id": bid, "from": 1, "total": 2, "log": ["42 rows"]}
    # a run's log is for contributors, members and admins (it ran as the workspace identity): a viewer gets its state only
    assert client.get(f"/api/livy/w/Sales/batches/{bid}", headers=HB).json()["log"] == []
    assert client.get(f"/api/livy/w/Sales/batches/{bid}/log", headers=HB).status_code == 403
    for dag, state in (("SUCCESS", "success"), ("FAILURE", "dead"), ("CANCELED", "killed"), ("QUEUED", "starting")):
        client.status["run-1"] = dag
        assert client.get(f"/api/livy/w/Sales/batches/{bid}/state", headers=H).json() == {"id": bid, "state": state}
    assert client.delete(f"/api/livy/w/Sales/batches/{bid}", headers=HB).status_code == 403    # (viewers don't cancel)
    client.status["run-1"] = "STARTED"
    assert client.delete(f"/api/livy/w/Sales/batches/{bid}", headers=H).json() == {"msg": "deleted"}
    assert client.cancelled == ["run-1"]
    assert client.get(f"/api/livy/w/Sales/batches/{bid}", headers=H).status_code == 404
    assert client.get("/api/livy/w/Sales/batches", headers=H).json()["total"] == 0


def test_what_a_batch_is_refused(client):
    for body, says in [({"file": "agg.py", "lakehouse": "sales"}, None),
                       ({"file": "nope.py", "lakehouse": "sales"}, "No .py file"),
                       ({"file": "notes.md"}, ".py file"),
                       ({"file": "agg.py"}, "Say which lakehouse"),
                       ({"file": "agg.py", "lakehouse": "theirs"}, "No lakehouse"),
                       ({"file": "agg.py", "lakehouse": "sales", "className": "x.Main"}, "Python file"),
                       ({"file": "agg.py", "lakehouse": "sales", "proxyUser": "root"}, "proxyUser"),
                       ({"file": "agg.py", "lakehouse": "sales", "conf": {"spark.sql.catalog.x": "y"}}, "set by the platform"),
                       ({"file": "agg.py", "lakehouse": "sales", "driverMemory": "8g"}, "at most 3g"),
                       ({"file": "agg.py", "lakehouse": "sales", "args": "x"}, "list")]:
        r = client.post("/api/livy/w/Sales/batches", headers=H, json=body)
        if says is None:
            assert r.status_code == 201
        else:
            assert r.status_code == 400 and says in r.json()["msg"], (body, r.text)
    r = client.post("/api/livy/w/Sales/batches", headers=HB, json={"file": "agg.py", "lakehouse": "sales"})
    assert r.status_code == 403 and "viewer" in r.json()["msg"]
    assert client.post("/api/livy/w/Sales/batches", headers=H, content=b"[1]").status_code == 400


def test_the_kernels_replies_are_livys_output():
    mid, req = livy.execute_request("print(1)")
    assert req["header"]["msg_id"] == mid and req["content"]["code"] == "print(1)" and req["channel"] == "shell"
    ok = livy.collect([{"msg_type": "execute_input", "content": {"execution_count": 3}},
                       {"msg_type": "stream", "content": {"name": "stdout", "text": "hi\n"}},
                       {"msg_type": "execute_result", "content": {"execution_count": 3, "data": {"text/plain": "42"}}}])
    assert ok == {"status": "ok", "execution_count": 3, "data": {"text/plain": "hi\n42"}}
    sql = livy.collect([{"msg_type": "display_data", "content": {"data": {"application/json": {"schema": {}, "data": [[1]]}, "text/plain": "t"}}}])
    assert sql["data"]["application/json"] == {"schema": {}, "data": [[1]]}
    err = livy.collect([{"msg_type": "error", "content": {"ename": "NameError", "evalue": "x", "traceback": ["\x1b[31mNameError\x1b[0m: x"]}}])
    assert err == {"status": "error", "execution_count": 0, "ename": "NameError", "evalue": "x", "traceback": ["NameError: x"]}
    assert livy.statement_code("select 1", "sql") == '_poldrix_livy_sql("select 1")'
    assert "lh.spark(" in livy.bootstrap("pyspark", "sales", {}, False, 1) and "shared=True" in livy.bootstrap("pyspark", "sales", {}, True, 1)
    assert "spark" not in livy.bootstrap("python", "sales", {}, False, 1)


def test_a_statements_output_is_kept_within_its_limits_as_it_comes(monkeypatch):
    """The kernel's replies aren't all kept in Studio's memory until the kernel goes idle (and cut only afterwards): each
    reply is taken as it comes and only what the output keeps stays: text up to
    MAX_OUTPUT, a JSON result up to MAX_JSON, the error's start and its traceback's end."""
    import asyncio
    import sys
    import types
    from app import services as svc
    mid = {}

    class Socket:
        def __init__(self, n):
            self.n = n

        async def send(self, raw):
            mid["id"] = json.loads(raw)["header"]["msg_id"]

        def __aiter__(self):
            return self._go()

        async def _go(self):
            p = {"msg_id": mid["id"]}
            yield json.dumps({"parent_header": {"msg_id": "other"}, "msg_type": "stream", "content": {"text": "x" * 1000}})
            for i in range(self.n):
                yield json.dumps({"parent_header": p, "msg_type": "stream", "content": {"text": "y" * 999 + "\n"}})
                if i == 10:
                    big = {"schema": {}, "data": [["z" * 1000]] * 200}
                    yield json.dumps({"parent_header": p, "msg_type": "display_data", "content": {"data": {"application/json": big}}})
            yield json.dumps({"parent_header": p, "msg_type": "status", "content": {"execution_state": "idle"}})

    class Connect:
        def __init__(self, url, **k):
            pass

        async def __aenter__(self):
            return Socket(3000)

        async def __aexit__(self, *a):
            return False
    kept = []
    real_add = livy.Output.add

    def add(self, m, size=None):
        real_add(self, m, size)
        kept.append(sum(len(x) for x in self.text))
    monkeypatch.setattr(livy.Output, "add", add)
    monkeypatch.setitem(sys.modules, "websockets.asyncio.client", types.SimpleNamespace(connect=Connect))

    async def base(username, start=True):
        return "http://hub/user/ann/"

    async def headers(username):
        return {"Authorization": "token t"}
    monkeypatch.setattr(livy.Kernels, "base", staticmethod(base))
    monkeypatch.setattr(svc, "server_headers", headers)
    monkeypatch.setattr(livy, "MAX_JSON", 100_000)
    out = asyncio.run(livy.Kernels.execute("ann", "k1", "for i in range(3000): print('y' * 999)"))
    text = out["data"]["text/plain"]
    assert len(text) < livy.MAX_OUTPUT + 200 and "cut: the output was longer" in text and "more than a statement keeps" in text
    assert "application/json" not in out["data"]
    assert max(kept) <= livy.MAX_OUTPUT + 1                              # (never more than the output keeps, while it came)
    err = livy.collect([{"msg_type": "error", "content": {"ename": "E", "evalue": "v" * 50_000, "traceback": ["t" * 50_000] * 5000}}])
    assert len(err["evalue"]) == 10_000 and len(err["traceback"]) == 100 and len(err["traceback"][0]) == 10_000


@pytest.fixture
def kernels(monkeypatch):
    seen = {"code": [], "down": [], "interrupt": []}

    async def start(username, kernel):
        seen["kernel"] = (username, kernel)
        return "k1"

    async def execute(username, kid, code):
        seen["code"].append((username, kid, code))
        if "boom" in code:
            return livy._error_output("boom", "ValueError")
        return {"status": "ok", "execution_count": len(seen["code"]), "data": {"text/plain": "done"}}

    async def alive(username, kid):
        return seen.get("alive", True)

    async def down(username, kid):
        seen["down"].append(kid)

    async def interrupt(username, kid):
        seen["interrupt"].append(kid)
    for k, f in (("start", start), ("execute", execute), ("alive", alive), ("shutdown", down), ("interrupt", interrupt)):
        monkeypatch.setattr(livy.Kernels, k, staticmethod(f))
    return seen


def _wait(client, url, headers, until, key="state", seconds=30):
    end = time.monotonic() + seconds                                    # (a deadline, not a count: a busy machine is slower)
    while True:
        j = client.get(url, headers=headers).json()
        if j.get(key) in until:
            return j
        if time.monotonic() > end:
            raise AssertionError(j)
        time.sleep(0.05)


def test_a_session_runs_statements_in_its_owners_kernel(client, kernels):
    r = client.post("/api/livy/w/Sales/sessions", headers=H, json={"kind": "pyspark", "lakehouse": "sales",
                                                                    "conf": {"spark.poldrix.sharedSession": "true"}})
    assert r.status_code == 201, r.text
    s = r.json()
    assert s["kind"] == "pyspark" and s["state"] in ("not_started", "starting", "idle") and s["owner"] == "ann"
    _wait(client, f"/api/livy/w/Sales/sessions/{s['id']}", H, ("idle",))
    assert kernels["kernel"] == ("ann", "python3")
    assert 'lakehouse("sales")' in kernels["code"][0][2] and "shared=True" in kernels["code"][0][2]
    st = client.post(f"/api/livy/w/Sales/sessions/{s['id']}/statements", headers=H, json={"code": "1 + 1"}).json()
    assert st["id"] == 0 and st["state"] in ("waiting", "running", "available")
    done = _wait(client, f"/api/livy/w/Sales/sessions/{s['id']}/statements/0", H, ("available",))
    assert done["output"] == {"status": "ok", "execution_count": 2, "data": {"text/plain": "done"}} and done["progress"] == 1.0
    client.post(f"/api/livy/w/Sales/sessions/{s['id']}/statements", headers=H, json={"code": "select 1", "kind": "sql"})
    bad = client.post(f"/api/livy/w/Sales/sessions/{s['id']}/statements", headers=H, json={"code": "boom"}).json()
    out = _wait(client, f"/api/livy/w/Sales/sessions/{s['id']}/statements/{bad['id']}", H, ("available",))["output"]
    assert out["status"] == "error" and out["ename"] == "ValueError"
    assert kernels["code"][2][2] == '_poldrix_livy_sql("select 1")'
    lst = client.get(f"/api/livy/w/Sales/sessions/{s['id']}/statements", headers=H).json()
    assert lst["total_statements"] == 3 and [x["id"] for x in lst["statements"]] == [0, 1, 2]
    assert client.get(f"/api/livy/w/Sales/sessions/{s['id']}", headers=HB).status_code == 404       # (another's session isn't there)
    assert client.get("/api/livy/w/Sales/sessions", headers=HB).json()["total"] == 0
    assert "ready" in client.get(f"/api/livy/w/Sales/sessions/{s['id']}/log", headers=H).json()["log"][-1]
    assert client.delete(f"/api/livy/w/Sales/sessions/{s['id']}", headers=H).json() == {"msg": "deleted"}
    assert kernels["down"] == ["k1"]
    assert client.get(f"/api/livy/w/Sales/sessions/{s['id']}", headers=H).status_code == 404


def test_sessions_are_bounded_and_end_with_their_kernel(client, kernels):
    r = client.post("/api/livy/w/Sales/sessions", headers=HB, json={"lakehouse": "sales"})
    assert r.status_code == 403                                                       # (viewers don't run code)
    for body, says in [({"kind": "spark", "lakehouse": "sales"}, "Scala"), ({"kind": "x", "lakehouse": "sales"}, "kind"), ({}, "Say which lakehouse")]:
        r = client.post("/api/livy/w/Sales/sessions", headers=H, json=body)
        assert r.status_code == 400 and says in r.json()["msg"]
    ids = [client.post("/api/livy/w/Sales/sessions", headers=H, json={"lakehouse": "sales", "kind": k}).json()["id"] for k in ("python", "sql")]
    r = client.post("/api/livy/w/Sales/sessions", headers=H, json={"lakehouse": "sales"})
    assert r.status_code == 429 and "at most 2" in r.json()["msg"]
    _wait(client, f"/api/livy/w/Sales/sessions/{ids[0]}", H, ("idle",))
    assert kernels["kernel"][1] in ("poldrix-python", "python3")
    r = client.post(f"/api/livy/w/Sales/sessions/{ids[0]}/statements", headers=H, json={"code": "select 1", "kind": "sql"})
    assert r.status_code == 400 and "Python session" in r.json()["msg"]
    kernels["alive"] = False                                                          # (culled when idle)
    assert client.get(f"/api/livy/w/Sales/sessions/{ids[0]}/state", headers=H).json()["state"] == "dead"
    r = client.post(f"/api/livy/w/Sales/sessions/{ids[0]}/statements", headers=H, json={"code": "1"})
    assert r.status_code == 409 and "dead" in r.json()["msg"]


def test_a_restart_ends_what_was_on_the_way(client):
    db.x("insert into livy_sessions (project_id, sub, username, kind, lakehouse, conf, state, log, created_at, deleted) values ('p','s-ann','ann','pyspark','sales','{}','starting','[]',0,0)")
    sid = db.q("select max(id) i from livy_sessions")[0]["i"]
    db.x("insert into livy_statements (session_id, id, code, kind, state) values (?, 0, '1', 'pyspark', 'running')", sid)
    livy.init()
    assert db.q("select state from livy_sessions where id=?", sid)[0]["state"] == "error"
    st = db.q("select * from livy_statements where session_id=?", sid)[0]
    assert st["state"] == "error" and "restarted" in json.loads(st["output"])["evalue"]
