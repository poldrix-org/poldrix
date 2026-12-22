import asyncio
import json
import os
import time

import pytest

from app import db, nbstore, pipelines as pl, realtime as rt, reports, services as svc
from app.auth import User
from app.services import ApiError
from support import REPO, repo_path

USER = User(sid="s", sub="u1", username="alice", name="Alice", token="tok")


def run(coro):
    return asyncio.run(coro)


# ── names ───────────────────────────────────────────────────────────────
def test_folder_names_unique_and_safe():
    f = nbstore.folder_names([
        {"project-id": "a" * 36, "project-name": "Sales / EU"},
        {"project-id": "b" * 36, "project-name": "Sales / EU"},
        {"project-id": "c" * 36, "project-name": "..."},
    ])
    assert f["a" * 36] == "Sales - EU"
    assert f["b" * 36] == "Sales - EU (bbbbbbbb)"
    assert f["c" * 36] == "workspace"


@pytest.mark.parametrize("name", ["../x", "a/b", "", ".", "..", "a\\b"])
def test_bad_file_names_rejected(name):
    with pytest.raises(ApiError):
        nbstore._check_name(name)


def test_lakehouse_names():
    assert svc.NAME_RE.match("sales_2026")
    for bad in ("Sales", "1abc", "a-b", "a", "x" * 50):
        assert not svc.NAME_RE.match(bad)


# ── members & grants ────────────────────────────────────────────────────
class FakeLK:
    def __init__(self, assignments):
        self.assignments = assignments
        self.posts = []

    async def __call__(self, user, method, path, project=None, **kw):
        if path == "/permissions/project/assignments" and method == "GET":
            return {"assignments": self.assignments}
        if path == "/permissions/project/assignments" and method == "POST":
            self.posts.append(kw["json"])
            return None
        if path.startswith("/user/"):
            return {"name": path.split("~")[-1]}
        raise AssertionError(path)


def test_member_roles_and_trino_hidden(monkeypatch):
    fake = FakeLK([
        {"type": "project_admin", "user": "oidc~boss"}, {"type": "data_admin", "user": "oidc~boss"},
        {"type": "create", "user": "oidc~dev"}, {"type": "write", "user": "oidc~dev"},
        {"type": "select", "user": "oidc~reader"},
        {"type": "data_admin", "user": svc.TRINO_PRINCIPAL},
    ])
    monkeypatch.setattr(svc, "lk", fake)
    roles = {m["name"]: m["role"] for m in run(svc.members(USER, "p"))}
    assert roles == {"boss": "admin", "dev": "contributor", "reader": "viewer"}


def test_add_member_writes_only_missing(monkeypatch):
    fake = FakeLK([{"type": "project_admin", "user": "oidc~boss"}])
    monkeypatch.setattr(svc, "lk", fake)
    run(svc.add_member(USER, "p", "oidc~boss", "admin"))
    assert fake.posts == [{"writes": [{"type": "data_admin", "user": "oidc~boss"}]}]
    fake.posts.clear()
    fake.assignments.append({"type": "data_admin", "user": "oidc~boss"})
    run(svc.add_member(USER, "p", "oidc~boss", "admin"))
    assert fake.posts == []                      # nothing to write: OpenFGA rejects duplicates


def test_opa_catalog_map(tmp_path):
    db.x("insert into lakehouses values (?,?,?,?,?,?)", "sales", "proj-1", "wh-1", "sales", "a", 0)
    svc.write_opa_data()
    data = json.load(open(os.environ["OPA_DATA_FILE"]))
    assert data["catalogs"]["sales"] == "proj-1/sales"
    assert data["catalogs"]["lakehouse"] == "lakehouse"   # static catalogs kept
    db.x("delete from lakehouses where catalog='sales'")


# ── reports ─────────────────────────────────────────────────────────────
def test_virtual_dataset_per_lakehouse_table(monkeypatch):
    calls = []

    async def fake_call(self, method, path, **kw):
        calls.append((method, path, kw))
        if path.startswith("/api/v1/database/"):
            return {"result": [{"id": 7}]}
        if method == "GET" and path == "/api/v1/dataset/":
            return {"result": []}
        if method == "POST" and path == "/api/v1/dataset/":
            return {"id": 42}
    monkeypatch.setattr(reports.Superset, "call", fake_call)

    async def go():
        async with reports.Superset(USER) as sc:
            return await sc.ensure_dataset("sales", "bronze", 'or"ders')
    assert run(go()) == 42
    body = calls[-1][2]["json"]
    assert body["table_name"] == 'sales.bronze.or"ders'          # unique across lakehouses
    assert body["sql"] == 'SELECT * FROM "sales"."bronze"."or""ders"'


# ── pipelines ───────────────────────────────────────────────────────────
@pytest.mark.parametrize("steps,schedule", [
    ([], ""),
    ([{"kind": "shell"}], ""),
    ([{"kind": "notebook"}], ""),
    ([{"kind": "sql", "lakehouse": "x", "sql": " "}], ""),
    ([{"kind": "sql", "lakehouse": "x", "sql": "select 1"}], "every minute"),
])
def test_pipeline_validation(steps, schedule):
    with pytest.raises(ApiError):
        pl.create("p", "n", steps, schedule, USER)


def _pipeline_with_identity():
    from app import crypto
    db.x("insert or replace into identities values (?,?,?,?,?,?)", "p", "ws-p", "uuid", crypto.seal("secret"), "sa", crypto.seal("rat"))
    pid = pl.create("p", "nightly", [{"kind": "sql", "lakehouse": "x", "sql": "select 1"}], "0 6 * * *", USER)
    return pl.get("p", pid)


def test_launch_spec_carries_nonce_not_secret():
    p = _pipeline_with_identity()
    spec = pl.launch_spec(p, "manual", "alice")
    cfg = spec
    assert cfg["nonce"] and cfg["pipeline_id"] == p["id"] and "secret" not in json.dumps(spec)
    assert spec["tags"]["poldrix/workspace"] == "p" and spec["tags"]["poldrix/trigger"] == "manual"


class FakeToken:
    def __init__(self, *a, **k): pass
    async def __aenter__(self): return self
    async def __aexit__(self, *a): pass
    async def post(self, url, data=None, **kw):
        assert data["client_id"] == "ws-p" and data["grant_type"] == "client_credentials"
        class R:
            def raise_for_status(self): pass
            def json(self): return {"access_token": "AT", "expires_in": 7200}
        return R()


def _studio_runs(runs: dict, nonce: str):
    """Runs in Studio's run table: run_id -> (workspace, pipeline id, status), each started with this code."""
    from app import runs as rq
    rq.init()
    for rid, (pid, pipeline_id, status) in runs.items():
        db.x("insert or replace into runs (id, pipeline_id, workspace_id, status, tags, created, nonce) values (?,?,?,?,?,?,?)",
             rid, pipeline_id or 0, pid, status, json.dumps({"poldrix/workspace": pid, "poldrix/pipeline": str(pipeline_id)}),
             time.time(), nonce)


def test_redeem_single_use_bound_to_run(monkeypatch):
    monkeypatch.setattr(pl.httpx, "AsyncClient", FakeToken)
    p = _pipeline_with_identity()
    nonce = pl.launch_spec(p, "manual", "alice")["nonce"]
    _studio_runs({"run-1": (p["project_id"], p["id"], "STARTED"),
                  "other": ("someone-else", 999, "STARTED"),
                  "queued": (p["project_id"], p["id"], "QUEUED")}, nonce)
    _studio_runs({"another-code": (p["project_id"], p["id"], "STARTING")}, "some other run's code")
    for wrong in ("other", "queued", "nope", "another-code"):        # someone who learned the code
        with pytest.raises(ApiError):
            run(pl.redeem(nonce, wrong))
    from app import runs as rq
    assert rq.status("run-1") == "STARTED"
    db.x("update runs set status='STARTING' where id='run-1'")
    cred = run(pl.redeem(nonce, "run-1"))
    assert cred["access_token"] == "AT" and rq.status("run-1") == "STARTED"         # (its process got going)
    assert cred["tags"]["poldrix/workspace"] == p["project_id"]
    # the steps come from Studio, bound to the code at launch (not from the run config)
    assert cred["steps"] == [{"kind": s["kind"], "name": f"step{i}", "after": json.dumps(pl.deps(s, i, p["steps"])), **{k: s.get(k, "") for k in ("notebook", "lakehouse", "sql", "script", "source_url", "target", "mode", "connection", "parameters", "method", "headers", "body", "variable", "value", "condition", "items", "on_error", "keys", "to", "subject", "actions", "cases", "tries", "at_once", "watermark", "deleted")}, "retries": 0, "retry_wait": 30, "timeout": 0, "inner": ""}
                             for i, s in enumerate(p["steps"], start=1)]
    assert cred["params"] == {} and cred["pipeline_name"]
    assert (cred["pipeline_id"], cred["workspace_id"]) == (p["id"], p["project_id"])
    with pytest.raises(ApiError):
        run(pl.redeem(nonce, "run-1"))                   # single use
    assert pl.run_owner("run-1")["client_id"] == "ws-p"
    # the connection key: only the run process has it (never stored in clear)
    key = cred["connection_key"]
    assert pl.connection_key_ok("run-1", key)
    assert not pl.connection_key_ok("run-1", "") and not pl.connection_key_ok("run-1", key + "x")
    assert not pl.connection_key_ok("other", key)
    assert key not in str(db.q("select * from run_nonces"))


def test_redeem_expired(monkeypatch):
    monkeypatch.setattr(pl.httpx, "AsyncClient", FakeToken)
    p = _pipeline_with_identity()
    nonce = pl.launch_spec(p, "manual", "alice")["nonce"]
    _studio_runs({"run-2": (p["project_id"], p["id"], "STARTED")}, nonce)
    db.x("update run_nonces set created_at=? where nonce=?", time.time() - pl.NONCE_TTL - 1, nonce)
    with pytest.raises(ApiError):
        run(pl.redeem(nonce, "run-2"))


def test_redeem_refuses_a_code_without_bound_steps(monkeypatch):
    """Codes issued before steps were bound (or inserted some other way) don't redeem."""
    monkeypatch.setattr(pl.httpx, "AsyncClient", FakeToken)
    p = _pipeline_with_identity()
    nonce = pl.launch_spec(p, "manual", "alice")["nonce"]
    _studio_runs({"run-3": (p["project_id"], p["id"], "STARTED")}, nonce)
    db.x("update run_nonces set steps=null where nonce=?", nonce)
    with pytest.raises(ApiError):
        run(pl.redeem(nonce, "run-3"))


def test_no_internal_pipeline_api_and_redeem_refuses_strangers():
    from fastapi.testclient import TestClient
    from app.main import app
    with TestClient(app) as c:
        assert c.get("/api/v1/internal/pipelines", headers={"Authorization": "Bearer a-guessed-secret"}).status_code == 404
        assert c.post("/api/v1/internal/pipelines/runs/00000000-0000-0000-0000-000000000000/finished").status_code == 404
        assert c.post("/api/v1/pipelines/redeem", json={"nonce": "x", "run_id": "y"}).status_code == 403


# ── real-time ───────────────────────────────────────────────────────────
@pytest.fixture
def rt_workspace(monkeypatch):
    from app import crypto
    db.x("insert or replace into realtime (project_id, tag, kafka_user, kafka_password, rw_password, ro_password) values (?,?,?,?,?,?)", "proj", "abcdef123456",
         "ws-abcdef123456", *map(crypto.seal, ("kp", "rwp", "rop")))
    stmts = []

    async def fake_rw(user, password, database, statements, fetch_last=False):
        stmts.extend(statements)
        return ([], [])
    monkeypatch.setattr(rt, "rw", fake_rw)
    return stmts


def test_eventhouse_listed_only_once_used(rt_workspace, monkeypatch):
    assert not run(rt.in_use("nope", False))              # real-time not enabled
    assert not run(rt.in_use("proj", False))              # empty eventhouse: hidden
    assert run(rt.in_use("proj", True))                   # an eventstream: shown, and stays shown

    async def no_rw(*a, **k):
        raise AssertionError("no RisingWave query once shown")
    monkeypatch.setattr(rt, "rw", no_rw)
    assert run(rt.in_use("proj", False))
    db.x("update realtime set shown=0 where project_id='proj'")

    async def one_table(user, password, database, statements, fetch_last=False):
        return (["count"], [(1,)])
    monkeypatch.setattr(rt, "rw", one_table)
    assert run(rt.in_use("proj", False))                  # a table in it: shown


def test_ingest_requires_workspace_topic_and_valid_columns(rt_workspace):
    with pytest.raises(ApiError):
        run(rt.ingest_topic("proj", "ws.other.orders", "t", "id int"))
    with pytest.raises(ApiError):
        run(rt.ingest_topic("proj", "ws.abcdef123456.orders", "t", "id int; drop table x"))
    run(rt.ingest_topic("proj", "ws.abcdef123456.orders", "orders", "id int, item varchar"))
    create = rt_workspace[0]
    assert "properties.sasl.password = secret kafka_password" in create
    assert "kp" not in create                          # never the password itself


def test_sink_uses_identity_secret_and_vended_credentials(rt_workspace):
    with pytest.raises(ApiError):
        run(rt.sink_to_lakehouse("proj", "orders", "sales", "rt", "orders", "upsert", ""))
    run(rt.sink_to_lakehouse("proj", "orders", "sales", "rt", "orders", "append-only", ""))
    sink = rt_workspace[0]
    assert "catalog.credential = secret workspace_identity" in sink
    assert "vended_credentials = 'true'" in sink and "warehouse.path = 'proj/sales'" in sink


# ── stack rendering ─────────────────────────────────────────────────────
def test_render_escapes_shell_and_rejects_stray_dollars(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(repo_path("scripts")))
    from render_compose import render
    (tmp_path / "deploy").mkdir()
    (tmp_path / "deploy/a.sh").write_text('echo "$HOME $(date)"\n')
    (tmp_path / "deploy/b.json").write_text('{"d": "${DOMAIN}"}\n')
    out = render("configs:\n  a:\n    file: deploy/a.sh\n  b:\n    file: deploy/b.json", tmp_path)
    assert 'echo "$$HOME $$(date)"' in out and '{"d": "${DOMAIN}"}' in out
    (tmp_path / "deploy/c.json").write_text('{"d": "$HOME"}\n')
    with pytest.raises(SystemExit):
        render("configs:\n  c:\n    file: deploy/c.json", tmp_path)


# ── templates ───────────────────────────────────────────────────────────
def test_all_templates_compile():
    from app.main import tpl
    import pathlib
    names = [p.name for p in repo_path("studio/app/templates").glob("*.html")]
    assert len(names) > 20
    for n in names:
        tpl.get_template(n)


def test_item_types_have_icons_and_pages():
    from app import items
    src = repo_path("studio/app/templates/_macros.html").read_text()
    for t in items.TYPES:
        assert f"'{t}'" in src, f"no icon for {t}"


def test_alert_validation():
    ok = [{"kind": "alert", "lakehouse": "x", "sql": "select 1", "source_url": "https://ntfy.example.com/t"}]
    pid = pl.create("p", "a", ok, "*/15 * * * *", USER)
    assert pl.is_alert(pl.get("p", pid))
    for bad in ({**ok[0], "source_url": "ftp://x"}, {**ok[0], "sql": " "}):
        with pytest.raises(ApiError):
            pl.create("p", "a", [bad], "", USER)


def test_files_policy_is_scoped():
    from app import lakefiles
    p = lakefiles.files_policy("ws/p/lh/Files/", write=False)
    acts = [a for st in p["Statement"] for a in st["Action"]]
    assert "s3:PutObject" not in acts and "s3:GetObject" in acts
    assert p["Statement"][0]["Resource"] == ["arn:aws:s3:::lakehouse/ws/p/lh/Files/*"]
    assert "s3:PutObject" in lakefiles.files_policy("ws/p/lh/Files/", write=True)["Statement"][0]["Action"]


def test_bundle_renames_rewrite_whole_words():
    from app import bundle
    r = bundle.parse_renames("_test", "sales=sales_prod", ["sales", "hr"])
    assert r == {"sales": "sales_prod", "hr": "hr_test"}
    assert bundle.rewrite('poldrix.lakehouse("sales") FROM sales.dbo.x, wholesales, sales_2', r, code=True) == \
        'poldrix.lakehouse("sales_prod") FROM sales_prod.dbo.x, wholesales, sales_2'
    with pytest.raises(ApiError):
        bundle.parse_renames("-bad", "", ["sales"])


def test_connections_page_renders_with_data():
    from app.main import tpl
    from app import connections as cn
    from starlette.requests import Request
    req = Request({"type": "http", "path": "/w/p/connections", "query_string": b"", "headers": [],
                   "scheme": "https", "server": ("poldrix", 443), "method": "GET"})
    html_ = tpl.get_template("connections.html").render(
        request=req, user=None, nav_workspaces=[], ws={"project-id": "p", "project-name": "W"}, can_write=True,
        kinds=cn.KINDS, connections=[{"name": "crm", "kind": "postgres", "host": "h", "port": 5432,
                                      "database": "d", "username": "u", "created_by": "a",
                                      "created_at": time.time()}])
    assert "crm" in html_ and "h:5432" in html_


def test_connection_secret_roundtrip(monkeypatch):
    from app import connections as cn
    monkeypatch.setattr(cn, "check_host", lambda host, port=0: None)
    cn.init()
    run(cn.save("p", "postgres", "crm", "h", 5432, "d", "u", "s3cret", USER, test=False))
    assert "s3cret" not in str(db.q("select * from connections where name='crm'"))
    assert cn.get("p", "crm", with_secret=True)["password"] == "s3cret"
    assert "password" not in cn.get("p", "crm")


MINE = "01a1fd79-c125-75d1-aa91-c15f220947fb"
VIEWED = "01a1fd79-0f75-7325-864c-46aa6e244e5b"
OTHER = "01a1fd7c-2428-744d-912d-be29a7749273"


@pytest.fixture
def mlflow_proxy(monkeypatch):
    import httpx
    from fastapi.testclient import TestClient
    from app import ml
    from app.main import app
    seen = []

    async def handler(request: httpx.Request):
        seen.append({"path": request.url.path, "len": request.headers.get("content-length"),
                     "body": await request.aread(), "user": request.headers.get("x-forwarded-user"),
                     "ws": request.headers.get("x-mlflow-workspace")})
        return httpx.Response(200, headers={"content-type": "application/json"}, stream=httpx.ByteStream(b"{}"))
    monkeypatch.setattr(ml, "_client", httpx.AsyncClient(base_url="http://mlflow:5000",
                                                         transport=httpx.MockTransport(handler)))
    ml._ensured.clear()
    ml._access.clear()

    async def who(request):
        return USER

    async def can(user, pid):
        return {MINE: (True, True), VIEWED: (True, False)}.get(pid, (False, False))

    async def wss(user):
        return [{"project-id": MINE, "project-name": "Data Science"}, {"project-id": VIEWED, "project-name": "RTI"}]
    monkeypatch.setattr(ml, "_who", who)
    monkeypatch.setattr(ml, "_can", can)
    monkeypatch.setattr(svc, "workspaces", wss)
    with TestClient(app) as c:
        yield c, seen


def test_mlflow_proxy_forwards_body_and_sets_workspace(mlflow_proxy):
    c, seen = mlflow_proxy
    r = c.post("/mlflow/api/2.0/mlflow/runs/create", json={"experiment_id": "7"},
               headers={"X-MLFLOW-WORKSPACE": f"ws-{MINE}"})
    assert r.status_code == 200
    call = [x for x in seen if x["path"].endswith("runs/create")][0]
    assert call["body"] == b'{"experiment_id":"7"}' and call["len"] == str(len(call["body"]))
    assert call["user"] == "alice" and call["ws"] == f"ws-{MINE}"
    assert any(x["path"].endswith("/workspaces") for x in seen)      # created on first use


def test_mlflow_proxy_forwards_a_delete_with_a_body(mlflow_proxy):
    """MLflow deletes a registered model with DELETE and a JSON body: the body goes along with its Content-Length
    (seen: 'Too little data for declared Content-Length', a 500, and the model stayed)."""
    c, seen = mlflow_proxy
    r = c.request("DELETE", "/mlflow/ajax-api/2.0/mlflow/registered-models/delete", json={"name": "late-delivery"},
                  headers={"X-MLFLOW-WORKSPACE": f"ws-{MINE}"})
    assert r.status_code == 200
    call = [x for x in seen if x["path"].endswith("registered-models/delete")][0]
    assert call["body"] == b'{"name":"late-delivery"}' and call["len"] == str(len(call["body"]))


def test_mlflow_proxy_enforces_workspaces(mlflow_proxy):
    c, seen = mlflow_proxy
    api = "/mlflow/api/2.0/mlflow"
    assert c.post(f"{api}/experiments/search", json={}).status_code == 400              # no workspace
    assert c.post(f"{api}/experiments/search", json={}, headers={"X-MLFLOW-WORKSPACE": "default"}).status_code == 400
    assert c.post(f"{api}/experiments/search", json={}, headers={"X-MLFLOW-WORKSPACE": f"ws-{OTHER}"}).status_code == 403
    viewer = {"X-MLFLOW-WORKSPACE": f"ws-{VIEWED}"}
    assert c.post(f"{api}/experiments/search", json={}, headers=viewer).status_code == 200   # read
    assert c.get(f"{api}/runs/get?run_id=x", headers=viewer).status_code == 200
    assert c.post(f"{api}/runs/create", json={}, headers=viewer).status_code == 403          # write
    assert c.post(f"{api}/registered-models/create", json={"name": "m"}, headers=viewer).status_code == 403
    assert c.post("/mlflow/graphql", json={"query": "mutation { x }"}, headers=viewer).status_code == 403
    assert c.post("/mlflow/graphql", json={"query": "query { y }"}, headers=viewer).status_code == 200
    assert not any(x["ws"] == f"ws-{OTHER}" for x in seen)
    # workspaces: only mine, never managed through MLflow
    ws = c.get("/mlflow/ajax-api/3.0/mlflow/workspaces").json()["workspaces"]
    assert {w["name"] for w in ws} == {f"ws-{MINE}", f"ws-{VIEWED}"}
    assert c.get(f"/mlflow/api/3.0/mlflow/workspaces/ws-{OTHER}").status_code == 404
    assert c.post("/mlflow/api/3.0/mlflow/workspaces", json={"name": "x"}).status_code == 403
    assert c.delete(f"/mlflow/api/3.0/mlflow/workspaces/ws-{MINE}").status_code == 403
    # UI assets need no workspace
    assert c.get("/mlflow/static-files/x.js").status_code == 200


# ── MCP server + personal access tokens ─────────────────────────────────
def _fake_kc_token(sub="u-mcp", username="mcp-user"):
    import base64 as b64
    payload = b64.urlsafe_b64encode(json.dumps({"sub": sub, "preferred_username": username,
                                                "name": "MCP User"}).encode()).decode().rstrip("=")
    return {"access_token": f"h.{payload}.s", "refresh_token": "offline-rt", "expires_in": 300}


def test_tokens_roundtrip_and_revoke(monkeypatch):
    from app import tokens
    tokens.init()
    tid = tokens.create(_fake_kc_token(), "laptop", 30)
    plain = tokens.reveal_once(tid, "u-mcp")
    assert plain.startswith(f"poldrix_pat_{tid}_") and tokens.reveal_once(tid, "u-mcp") is None
    u = run(tokens.user_for(plain))
    assert u.username == "mcp-user" and u.token.startswith("h.")
    with pytest.raises(tokens.Invalid):
        run(tokens.user_for(plain[:-2] + "xx"))
    with pytest.raises(tokens.Invalid):
        run(tokens.user_for("poldrix_pat_nope"))
    assert tokens.list_for("u-mcp")[0]["label"] == "laptop"
    sent = []

    class H:
        def __init__(self, **k): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def post(self, url, data):
            sent.append(url.rsplit("/", 1)[1])
            return type("R", (), {"status_code": 200})
    monkeypatch.setattr(tokens.httpx, "AsyncClient", H)
    from app import subs
    subs.init()
    db.x("delete from sessions where sub='u-mcp'")
    other = tokens.create(_fake_kc_token(), "other", 30)
    subs.store_grant("u-mcp", "mcp-user", "rt")
    run(tokens.revoke(tid, "u-mcp"))
    with pytest.raises(tokens.Invalid):
        run(tokens.user_for(plain))
    close = lambda: run(tokens.close()) or list(sent)     # Keycloak would end all of it: only told when there's nothing left
    assert close() == []
    run(subs.withdraw("u-mcp"))
    assert not subs.granted("u-mcp") and close() == []
    run(tokens.revoke(other, "u-mcp"))
    db.x("insert into sessions values ('s-mcp','u-mcp','m','m','','',?,0)", time.time() - 3600)
    assert close() == []
    db.x("delete from sessions where id='s-mcp'")
    assert close() == ["revoke"] and close() == ["revoke"] and not db.q("select 1 from ended_tokens where sub='u-mcp'")


def _mcp_call(c, headers, method, params=None):
    r = c.post("/mcp", headers={"Accept": "application/json, text/event-stream",
                                "Content-Type": "application/json", "MCP-Protocol-Version": "2025-06-18",
                                **headers},
               json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}})
    return r


def test_mcp_requires_token_and_lists_tools(monkeypatch):
    from fastapi.testclient import TestClient
    from app import tokens
    from app.main import app
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    tokens.init()
    tid = tokens.create(_fake_kc_token(), "t", 30)
    plain = tokens.reveal_once(tid, "u-mcp")
    with TestClient(app) as c:
        assert _mcp_call(c, {}, "tools/list").status_code == 401
        assert _mcp_call(c, {"Authorization": "Bearer poldrix_pat_bad"}, "tools/list").status_code == 401
        auth = {"Authorization": f"Bearer {plain}"}
        r = _mcp_call(c, auth, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                               "clientInfo": {"name": "t", "version": "1"}})
        assert r.status_code == 200, r.text
        r = _mcp_call(c, auth, "tools/list")
        assert r.status_code == 200, r.text
        tools = {t["name"]: t for t in r.json()["result"]["tools"]}
        for name in ("list_workspaces", "create_lakehouse", "run_sql", "write_notebook", "run_notebook",
                     "create_pipeline", "get_run", "add_chart", "send_events", "eventhouse_sql",
                     "create_alert", "create_mirror", "save_copy_job", "list_source_tables", "list_ml_runs", "copy_workspace",
                     "save_domain", "set_domain_person", "set_workspace_domain", "answer_approval", "share_item", "create_automl", "link_git", "list_gateway", "set_workspace_events", "mark_private_column"):
            assert name in tools, name
            assert tools[name]["description"]
        assert "kind" in tools["create_pipeline"]["description"] and "big_number_total" in tools["add_chart"]["description"]
        assert tools["delete_workspace"]["annotations"]["destructiveHint"] is True
        assert tools["list_tables"]["annotations"]["readOnlyHint"] is True
        r = _mcp_call(c, auth, "tools/call", {"name": "whoami", "arguments": {}})
        body = r.json()["result"]
        assert not body.get("isError"), body
        assert "mcp-user" in body["content"][0]["text"]
        # tool errors come back as readable tool errors, not crashes
        async def no_ws(user):
            return []
        monkeypatch.setattr(svc, "workspaces", no_ws)
        r = _mcp_call(c, auth, "tools/call", {"name": "get_workspace", "arguments": {"workspace": "Nope"}})
        body = r.json()["result"]
        assert body["isError"] and "no workspace 'Nope'" in body["content"][0]["text"]


def test_mcp_pipeline_steps_cleaned():
    from app import mcp_server as m
    steps = m._steps([{"kind": "copy", "lakehouse": "lh", "source_url": " https://x/y.parquet ",
                       "target": "dbo.t", "junk": 1}, {"kind": "sql", "lakehouse": "lh", "sql": "select 1;"}])
    assert steps[0] == {"kind": "copy", "lakehouse": "lh", "source_url": "https://x/y.parquet",
                        "target": "dbo.t", "mode": "overwrite"}
    assert steps[1]["sql"] == "select 1"


def test_mcp_url_check_blocks_internal():
    from app import mcp_server as m
    for url in ("http://127.0.0.1/x", "http://localhost:8888/", "file:///etc/passwd", "http://10.0.0.5/a"):
        with pytest.raises(m.ToolError):
            run(m._resolve_public(url))


def test_mcp_notebook_cells():
    from app import mcp_server as m
    assert m._cell({"type": "sql", "source": "SELECT 1"})["source"] == "%%sql\nSELECT 1"
    assert m._cell({"type": "markdown", "source": "# hi"})["cell_type"] == "markdown"
    text, err = m._outputs_text([{"output_type": "stream", "text": "ok\n"},
                                 {"output_type": "error", "ename": "ValueError", "evalue": "bad",
                                  "traceback": ["\x1b[31mTraceback\x1b[0m", "ValueError: bad"]}])
    assert text == "ok\n" and err.startswith("ValueError: bad") and "\x1b" not in err


def test_access_errors_explained():
    msg = 'Access Denied: Cannot access catalog bikes'
    out = svc.explain(msg)
    assert out.startswith(msg) and "Settings → Members" in out
    assert svc.explain("line 1:8: Column 'x' cannot be resolved") == "line 1:8: Column 'x' cannot be resolved"


def test_non_member_notice_renders():
    from app.main import tpl
    html = tpl.env.get_template("workspace.html").render(
        ws={"project-id": "p1", "project-name": "W"}, items=[], item_types={}, item_groups={}, can_write=True, member=False,
        user=USER, nav_workspaces=[], request=type("R", (), {"url": type("U", (), {"path": "/w/p1"})(),
                                                              "query_params": {}})())
    assert "not a member" in html and "/w/p1/settings" in html


def test_samples_resume_after_restart(monkeypatch):
    from app import samples
    samples.init()
    launched = []
    monkeypatch.setattr(samples, "_launch", lambda *a: launched.append(a))
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "ws.abc."} if pid == "p1" else None)
    run(samples.start("p1", "ws.abc.bikes", "bicycles", 30))
    db.x("insert or replace into samples values (?,?,?,?)", "ws.old.x", "gone", "stocks", time.time() + 600)
    db.x("insert or replace into samples values (?,?,?,?)", "ws.abc.done", "p1", "stocks", time.time() - 5)
    launched.clear()
    samples.resume()                       # as after a restart
    assert [a[1] for a in launched] == ["ws.abc.bikes"]
    assert {r["topic"] for r in db.q("select topic from samples")} == {"ws.abc.bikes"}
    samples.stop_workspace("p1")
    assert db.q("select * from samples") == []


def test_step_states_from_run_log():
    steps = [{"kind": "copy"}, {"kind": "notebook", "notebook": "a.ipynb"}, {"kind": "sql"}]
    ev = [{"message": "running as workspace identity ws-x", "level": "INFO"},
          {"message": "step 1/3 (copy): 10/70 files", "level": "INFO"},
          {"message": "step 2/3 (notebook): executing a.ipynb", "level": "INFO"},
          {"message": "error: ZeroDivisionError: division by zero", "level": "ERROR"}]
    st = pl.step_states(steps, "FAILURE", ev, ["02-a.ipynb"])
    assert [s["state"] for s in st] == ["success", "failed", "skipped"]
    assert st[1]["error"].startswith("ZeroDivisionError") and st[1]["outputs"] == ["02-a.ipynb"]
    assert st[0]["lines"][0]["message"].startswith("step 1/3")
    assert [s["state"] for s in pl.step_states(steps, "STARTED", ev[:2], [])] == ["running", "pending", "pending"]
    assert [s["state"] for s in pl.step_states(steps, "SUCCESS", ev[:2], [])] == ["success"] * 3
    assert pl.setup_lines(ev, 3)[0]["message"].startswith("running as")
    assert pl.step_summary({"kind": "copy", "source_url": "https://x.blob.core.windows.net/s/full/",
                            "target": "Files/raw", "lakehouse": "lh"}) == ("Copy s/full/", "x.blob.core.windows.net → Files/raw")


def test_canvas_renders_for_pipeline_and_run():
    from app.main import tpl
    p = {"id": 3, "name": "P", "schedule": None, "steps": [{"kind": "copy", "lakehouse": "lh", "source_url": "https://h/f.parquet",
                                                           "target": "dbo.t", "mode": "overwrite"},
                                                          {"kind": "sql", "lakehouse": "lh", "sql": "select 1"}]}
    ctx = dict(user=USER, nav_workspaces=[], ws={"project-id": "w1", "project-name": "W"}, p=p, can_write=True,
               enabled=True, runs=[], handled={}, request=type("R", (), {"url": type("U", (), {"path": "/"})(), "query_params": {}})())
    html = tpl.env.get_template("pipeline.html").render(**ctx)
    assert html.count('class="pl-node') == 3 and "Copy f.parquet" in html and 'data-for="2"' in html
    states = pl.step_states(p["steps"], "FAILURE", [{"message": "step 1/2 (copy): done", "level": "INFO"},
                                                   {"message": "step 2/2 (sql): running", "level": "INFO"},
                                                   {"message": "error: bad column", "level": "ERROR"}], [])
    html = tpl.env.get_template("_run_state.html").render(**ctx, run_id="r" * 36, status="FAILURE", events=[], info={"params": {}},
                                                          outputs=[], states=states, setup=[])
    assert "pl-node failed" in html and "bad column" in html


def test_pipeline_editor_save(monkeypatch):
    from fastapi.testclient import TestClient
    from app import main
    from app.auth import current_user
    main.app.dependency_overrides[current_user] = lambda: USER
    ws = {"project-id": "w1", "project-name": "W"}

    async def writer(user, pid):
        return ws

    async def nothing(*a, **k):
        return None

    async def lakehouses(user, pid):
        return [{"sql_endpoint": "lh", "id": "x", "name": "lh"}]

    async def files(pid):
        return [{"name": "a.ipynb"}, {"name": "job.py"}]
    from app.web import pipelines as web_pipelines
    monkeypatch.setattr(web_pipelines, "_writer", writer)            # (the pipelines' routes: app/web/pipelines.py)
    monkeypatch.setattr(main.svc, "lakehouses", lakehouses)
    monkeypatch.setattr(main.nbstore, "list_files", files)
    monkeypatch.setattr(main.svc, "workspaces", nothing)
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    try:
        with TestClient(main.app) as c:
            r = c.post("/w/w1/pipelines/save", data="name=x")                  # form posts refused
            assert r.status_code == 415
            r = c.post("/w/w1/pipelines/save", json={"name": "", "steps": []})
            assert r.status_code == 400 and r.json()["step"] == 0
            r = c.post("/w/w1/pipelines/save", json={"name": "P", "steps": [{"kind": "sql", "lakehouse": "lh"}]})
            assert r.status_code == 400 and "SQL steps need" in r.json()["error"]
            steps = [{"kind": "notebook", "notebook": "a.ipynb"},
                     {"kind": "sql", "lakehouse": "lh", "sql": "select 1;", "junk": "x"}]
            r = c.post("/w/w1/pipelines/save", json={"name": "P", "schedule": "", "steps": steps})
            assert r.status_code == 200, r.text
            pid = int(r.json()["url"].rsplit("/", 1)[1])
            saved = pl.get("w1", pid)
            assert saved["steps"][1] == {"kind": "sql", "lakehouse": "lh", "sql": "select 1"}
            r = c.post(f"/w/w1/pipelines/save?id={pid}", json={"name": "P2", "schedule": "0 6 * * *", "steps": steps[:1]})
            assert r.status_code == 200 and pl.get("w1", pid)["name"] == "P2" and len(pl.get("w1", pid)["steps"]) == 1
            html = c.get(f"/w/w1/pipelines/{pid}/edit").text
            assert 'id="pe-data"' in html and "a.ipynb" in html and "P2" in html
            assert "pe-data" in c.get("/w/w1/pipelines/new").text
    finally:
        main.app.dependency_overrides.clear()


def test_add_chart_form_params():
    from app.main import chart_params
    viz, p = chart_params("bar", "stateprovince", "SUM", "sumofprofit", "Profit", 15, "")
    assert viz == "echarts_timeseries_bar" and p["x_axis_sort"] == "Profit" and p["order_desc"] and p["row_limit"] == 15
    viz, p = chart_params("big_number_total", "", "COUNT", "", "Rows", 15, "")
    assert p["metric"]["sqlExpression"] == "COUNT(*)"
    assert chart_params("line", "date", "AVG", "x", "X", 5, "P1M")[1]["time_grain_sqla"] == "P1M"
    with pytest.raises(ApiError):
        chart_params("pie", "", "SUM", "x", "X", 5, "")
    with pytest.raises(ApiError):
        chart_params("table", "a", "SUM", "", "X", 5, "")
    qc = reports.query_context(7, "echarts_timeseries_bar", chart_params("bar", "s", "SUM", "p", "P", 15, "")[1])
    assert qc["queries"][0]["orderby"] == [[{"expressionType": "SIMPLE", "column": {"column_name": "p"},
                                             "aggregate": "SUM", "label": "P"}, False]]
    # a second column: a table's next level, a bar/line series; ignored where it means nothing
    assert chart_params("table", "cat", "COUNT", "", "N", 50, "", "product")[1]["groupby"] == ["cat", "product"]
    viz, p = chart_params("bar", "cat", "COUNT", "", "N", 50, "", "region")
    assert p["groupby"] == ["region"] and "x_axis_sort" not in p
    assert [c if isinstance(c, str) else c["label"] for c in reports.query_context(7, viz, p)["queries"][0]["columns"]] == ["cat", "region"]
    assert chart_params("line", "d", "COUNT", "", "N", 5, "P1M", "region")[1]["groupby"] == ["region"]
    assert "groupby" not in chart_params("bar", "cat", "COUNT", "", "N", 50, "", "cat")[1]       # same column twice
    assert chart_params("pie", "cat", "COUNT", "", "N", 50, "", "region")[1]["groupby"] == ["cat"]


def test_csrf_guard_and_frame_headers(monkeypatch):
    from fastapi.testclient import TestClient
    from app.main import app
    monkeypatch.setattr(svc, "write_opa_data", lambda: None)
    with TestClient(app) as c:
        r = c.post("/w/x/delete", headers={"Origin": "https://evil.example"})
        assert r.status_code == 403
        r = c.post("/w/x/delete", headers={"Referer": "https://evil.example/page"})
        assert r.status_code == 403
        r = c.post("/w/x/delete", headers={"Origin": "https://poldrix.test"}, follow_redirects=False)
        assert r.status_code != 403                    # same origin: on to the login redirect
        r = c.get("/healthz")
        assert r.headers["content-security-policy"] == "frame-ancestors 'self'"
        assert r.headers["x-content-type-options"] == "nosniff"


def test_connection_hosts_outside_the_platform(monkeypatch):
    from app import connections as cn
    import ipaddress
    monkeypatch.setattr(cn, "_local_networks", lambda: [ipaddress.ip_network("172.20.0.0/16")])
    for bad in ("localhost", "127.0.0.1", "169.254.1.1", "172.20.0.5"):
        with pytest.raises(ApiError):
            cn.check_host(bad)
    from app import gateway
    gateway.init()
    db.x("delete from gateway")
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        cn.check_host("192.168.1.50", 5432)  # the LAN: only what a platform admin allowed
    db.x("insert into gateway (host, port, addrs, added_at) values ('192.168.1.50', 5432, '[\"192.168.1.50\"]', 0)")
    cn.check_host("192.168.1.50", 5432)
    with pytest.raises(ApiError):
        cn.check_host("192.168.1.50", 22)    # that server's other ports stay closed
    db.x("delete from gateway")
    import socket
    real = socket.getaddrinfo
    monkeypatch.setattr("socket.getaddrinfo", lambda h, *a, **k: [(2, 1, 6, "", ("172.20.0.9", 0))] if h == "poldrix-test-pg" else real(h, *a, **k))
    monkeypatch.setattr(cn.config, "TEST_SITE", True)
    cn.check_host("poldrix-test-pg")         # a test database on Studio's own network (a test site)
    monkeypatch.setattr("socket.getaddrinfo", lambda h, *a, **k: [(2, 1, 6, "", ("192.168.1.9", 0))])
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        cn.check_host("poldrix-test-pg", 5432)   # the same name answered from the LAN: checked as any other


def test_sink_upkeep_parses_definitions():
    d = ("CREATE SINK s FROM v WITH (connector = 'iceberg', type = 'upsert', "
         "warehouse.path = 'p-1/bikes', database.name = 'rt', table.name = 'bikes', "
         "commit_checkpoint_interval = '10', catalog.credential = secret workspace_identity)")
    assert rt._opt(d, "connector") == "iceberg"
    assert rt._opt(d, "table.name") == "bikes" and rt._opt(d, "database.name") == "rt"
    assert rt._opt(d, "warehouse.path").partition("/")[2] == "bikes"
    stale = {k for k, v in rt.SINK_UPKEEP.items() if rt._opt(d, k) != v}
    assert "commit_checkpoint_interval" in stale and "enable_snapshot_expiration" in stale


def test_secrets_encrypted_at_rest_and_migrated():
    from app import crypto
    # rows written in plain text (by hand, or by a tool that bypassed seal()): identity secret, passwords
    db.x("insert or replace into identities values (?,?,?,?,?,?)", "p-enc", "ws-p-enc", "u", "plain-secret", "sa", None)
    db.x("insert or replace into realtime (project_id, tag, kafka_user, kafka_password, rw_password, ro_password) values (?,?,?,?,?,?)", "p-enc", "tag", "ws-tag", "k", "r", "o")
    db.x("insert or replace into connections values (?,?,?,?,?,?,?,?,?,?,?)", "p-enc", "crm", "postgres",
         "h", 5432, "d", "u", "pg-pass", "", "me", 0)
    assert crypto.migrate() >= 5
    assert crypto.migrate() == 0                                     # idempotent
    raw = db.q("select secret from identities where project_id='p-enc'")[0]["secret"]
    assert raw.startswith("v1:") and "plain-secret" not in raw
    assert pl.identity("p-enc")["secret"] == "plain-secret"
    assert rt.info("p-enc")["rw_password"] == "r"
    from app import connections as cn
    assert cn.get("p-enc", "crm", with_secret=True)["password"] == "pg-pass"
    with pytest.raises(ValueError):
        crypto.unseal("not-encrypted")


def test_body_limits():
    from fastapi.testclient import TestClient
    from app import limits
    from app.main import app
    assert limits.limit_for("/w/p/lh/sales/files/upload") > 500 * limits.MB
    assert limits.limit_for("/w/p/settings") == limits.DEFAULT
    with TestClient(app) as c:
        big = str(limits.DEFAULT + 1)
        r = c.post("/w/p/settings", headers={"content-length": big}, content=b"")
        assert r.status_code == 413
        r = c.put("/api/v1/workspaces/p/files/x.ipynb", headers={"content-length": str(101 * limits.MB)}, content=b"")
        assert r.status_code == 413

    async def chunks():
        for _ in range(3):
            yield b"x" * 10

    async def drain(limit):
        return b"".join([c async for c in limits.capped(chunks(), limit)])
    assert run(drain(30)) == b"x" * 30
    with pytest.raises(ApiError):
        run(drain(25))


def test_superset_role_sync_payloads(monkeypatch):
    sent = []

    async def fake_sync(payload):
        sent.append(payload)
        return True
    monkeypatch.setattr(reports, "_sync", fake_sync)
    db.x("insert or replace into lakehouses values (?,?,?,?,?,?)", "salesdw", "p-sync", "wh1", "salesdw", "me", 0)
    db.x("insert or ignore into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
         "p-sync", 42, "Sales", "me", 0)
    run(reports.sync_workspaces(["p-sync"]))
    assert sent[-1] == {"workspaces": {"p-sync": {"catalogs": ["salesdw"], "dashboards": [42], "shared": {}}}}
    from app import dataroles

    async def roles(pid):
        return {"oidc~abc": "viewer"}
    monkeypatch.setattr(dataroles, "workspace_roles", roles)
    run(reports.membership_changed("oidc~abc", "p-sync", True))
    assert sent[-1] == {"grant": [{"sub": "abc", "workspace": "p-sync"}]}
    run(reports.membership_changed("oidc~abc", "p-sync", False))
    assert sent[-1] == {"revoke": [{"sub": "abc", "workspace": "p-sync", "dashboards": [42]}]}


def test_mlflow_workspace_deletion_is_retried(monkeypatch):
    import httpx
    from app import ml
    state = {"empty": False}

    async def handler(request: httpx.Request):
        if request.method == "DELETE" and "/workspaces/" in request.url.path:
            return httpx.Response(204 if state["empty"] else 500, json={"error_code": "INVALID_STATE"})
        return httpx.Response(200, json={})
    monkeypatch.setattr(ml, "_client", httpx.AsyncClient(base_url="http://mlflow:5000",
                                                         transport=httpx.MockTransport(handler)))
    run(ml.delete_workspace("p-gone"))
    assert db.q("select * from mlflow_pending_delete where project_id='p-gone'")
    state["empty"] = True
    assert run(ml._drop_workspace("p-gone"))


def test_mlflow_deletion_waits_for_gc(monkeypatch):
    """MLflow refuses to drop a workspace until mlflow-gc purged its deleted experiments (a day later): retrying before
    that only logs errors (seen: 24 failed DELETEs an hour apart per deleted workspace). So the first try is after GC_WAIT."""
    import httpx
    from app import ml
    tries = []

    async def handler(request: httpx.Request):
        tries.append(request.url.path)
        return httpx.Response(204)
    monkeypatch.setattr(ml, "_client", httpx.AsyncClient(base_url="http://mlflow:5000", transport=httpx.MockTransport(handler)))
    db.x("delete from mlflow_pending_delete")
    db.x("insert into mlflow_pending_delete values ('p-young', ?)", 1000.0)
    db.x("insert into mlflow_pending_delete values ('p-old', ?)", 1000.0 - ml.GC_WAIT)
    assert run(ml.retry_due(now=1000.0 + 3600)) == ["p-old"]
    assert tries == [f"/mlflow/api/3.0/mlflow/workspaces/{ml.workspace_name('p-old')}"]       # the young one isn't tried yet
    assert [r["project_id"] for r in db.q("select project_id from mlflow_pending_delete")] == ["p-young"]


def _user_with_groups(sub, groups):
    import base64 as b64
    payload = b64.urlsafe_b64encode(json.dumps({"sub": sub, "groups": groups}).encode()).decode().rstrip("=")
    return User(sid="", sub=sub, username=sub, name=sub, token=f"h.{payload}.s")


def test_account_kinds_and_workspace_quota(monkeypatch):
    admin = _user_with_groups("u-admin", ["poldrix-admins"])
    creator = _user_with_groups("u-creator", ["poldrix-creators"])
    guest = _user_with_groups("u-guest", [])
    assert (admin.kind, creator.kind, guest.kind) == ("admin", "creator", "guest")
    assert svc.workspace_quota(admin) is None and svc.workspace_quota(guest) == 0
    assert svc.workspace_quota(creator) == svc.DEFAULT_WORKSPACE_QUOTA
    made = []

    async def ops():
        return User(sid="", sub="ops", username="ops", name="", token="t")

    async def lk(user, method, path, project=None, **kw):
        if method == "POST" and path == "/project":
            made.append(kw["json"]["project-name"])
            return {"project-id": f"p-{len(made)}"}
        return {"assignments": []}

    async def changed(*a):
        pass
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(reports, "membership_changed", changed)
    with pytest.raises(ApiError, match="not create them"):
        run(svc.create_workspace(guest, "Nope"))
    for i in range(svc.DEFAULT_WORKSPACE_QUOTA):
        run(svc.create_workspace(creator, f"W{i}"))
    with pytest.raises(ApiError, match="limit"):
        run(svc.create_workspace(creator, "One too many"))
    db.x("insert or replace into quotas values (?,?)", "u-creator", svc.DEFAULT_WORKSPACE_QUOTA + 1)
    run(svc.create_workspace(creator, "Raised"))
    assert len(made) == svc.DEFAULT_WORKSPACE_QUOTA + 1


def test_invitations(monkeypatch):
    import httpx
    from app import people
    people.init()
    calls = []

    async def kc(method, path, **kw):
        calls.append((method, path, kw.get("json")))
        if method == "POST" and path == "/users":
            return httpx.Response(201, headers={"Location": "https://kc/users/new-sub-1"})
        return httpx.Response(204)

    async def require(user, pid, action, what):
        pass

    async def find_person(user, email):
        return {"id": "oidc~old"} if email == "known@example.com" else None
    added, granted = [], []

    async def add_member(user, pid, mid, role):
        added.append((pid, mid, role))

    async def ops():
        return USER

    async def ensure_grants(user, pid, mid, types):
        granted.append((pid, mid, tuple(types)))

    async def changed(*a):
        pass
    monkeypatch.setattr(people, "_kc", kc)
    monkeypatch.setattr(people.config, "MAIL_ENABLED", False)
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(svc, "find_person", find_person)
    monkeypatch.setattr(svc, "add_member", add_member)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "ensure_grants", ensure_grants)
    monkeypatch.setattr(reports, "membership_changed", changed)
    ws_admin = _user_with_groups("u-wsadmin", ["poldrix-creators"])
    # someone with an account: just added
    assert run(people.invite(ws_admin, "known@example.com", "guest", "p-inv", "viewer")) == {"added": "oidc~old"}
    assert added == [("p-inv", "oidc~old", "viewer")]
    # someone new: a guest account with password + 2FA setup, a temporary password (no mail yet)
    res = run(people.invite(ws_admin, "New.Person@Example.com", "guest", "p-inv", "contributor"))
    assert res["invited"] == "new.person@example.com" and res["temporary_password"] and not res["emailed"]
    body = next(j for m, p, j in calls if m == "POST" and p == "/users")
    assert body["groups"] == ["poldrix-guests"] and body["requiredActions"] == ["UPDATE_PASSWORD"]     # (the second factor: chosen in Studio)
    # only platform admins invite creators or without a workspace
    with pytest.raises(ApiError):
        run(people.invite(ws_admin, "x@example.com", "creator", "p-inv", "viewer"))
    with pytest.raises(ApiError):
        run(people.invite(ws_admin, "y@example.com", "guest"))
    # first sign-in: the role is applied, then they start in that workspace
    newbie = User(sid="", sub="new-sub-1", username="new.person@example.com", name="", token="t")
    run(people.accept(newbie))
    assert granted == [("p-inv", "oidc~new-sub-1", tuple(svc.ROLE_GRANTS["contributor"]))]
    assert people.landing(newbie) == "/w/p-inv"
    # the inviter's one-time notice: once, and only for them
    key = people.stash("u-wsadmin", res)
    assert people.take("someone-else", key) is None and people.take("u-wsadmin", key) == res
    assert people.take("u-wsadmin", key) is None


# ── schedules ───────────────────────────────────────────────────────────
def test_schedule_describe_and_validate():
    from app import schedules as sc
    tz = f" ({sc.TZ})"
    assert sc.describe("15 7 * * *") == "Every day at 07:15" + tz
    assert sc.describe("15 7 * * 1-5") == "Weekdays at 07:15" + tz
    assert sc.describe("0 6 * * 0,1") == "Every Monday, Sunday at 06:00" + tz
    assert sc.describe("*/15 * * * *") == "Every 15 minutes"
    assert sc.describe("30 * * * *") == "Every hour at :30"
    assert sc.describe("5 */4 * * *") == "Every 4 hours at :05" + tz
    assert sc.describe("0 9 1 * *") == "Monthly on day 1 at 09:00" + tz
    assert sc.describe("0 9 * 1 *") == "cron 0 9 * 1 *" + tz
    assert sc.describe("") == "On demand"
    assert sc.validate("  15  7 * * * ") == "15 7 * * *"
    assert sc.validate("") == ""
    for bad in ("15 7 * *", "60 7 * * *", "15 24 * * *", "0 0 0 * *", "0 6 * * mon; rm", "a b c d e"):
        with pytest.raises(ApiError):
            sc.validate(bad)


def test_dashboard_layout_fills_rows_three_wide():
    from app.reports import layout_with
    pos = layout_with({}, {7: "a", 8: "b", 9: "c", 10: "d"}, "T")
    rows = [pos[r]["children"] for r in pos["GRID_ID"]["children"]]
    assert [[pos[c]["meta"]["chartId"] for c in r] for r in rows] == [[7, 8, 9], [10]]
    assert layout_with(pos, {7: "a", 8: "b", 9: "c", 10: "d"}, "T") is None          # nothing to do
    pos2 = layout_with(pos, {7: "a", 9: "c", 10: "d", 11: "e"}, "T")                 # 8 deleted, 11 new
    rows = [[pos2[c]["meta"]["chartId"] for c in pos2[r]["children"]] for r in pos2["GRID_ID"]["children"]]
    assert rows == [[7, 9], [10, 11]]
    assert all(k in pos2 for r in pos2["GRID_ID"]["children"] for k in pos2[r]["children"])
    # a layout Superset saved: a full-width chart in the last row → the new chart gets a new row
    sup = {"GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-x"]},
           "ROW-x": {"type": "ROW", "id": "ROW-x", "children": ["CHART-a"]},
           "CHART-a": {"type": "CHART", "id": "CHART-a", "children": [], "meta": {"chartId": 1, "width": 12}}}
    out = layout_with(sup, {1: "a", 2: "b"}, "T")
    assert len(out["GRID_ID"]["children"]) == 2


def test_add_chart_number_formats():
    from app.main import number_format, with_format
    assert number_format("SMART_NUMBER") == ("SMART_NUMBER", None)
    assert number_format("EUR") == (",.2f", {"symbol": "EUR", "symbolPosition": "prefix"})
    assert number_format("custom", " +,.2f ") == ("+,.2f", None)
    assert number_format("nonsense") == ("SMART_NUMBER", None)
    for bad in ("", "{{x}}", ",.2fff", "abc"):
        with pytest.raises(ApiError):
            number_format("custom", bad)
    assert with_format("echarts_timeseries_bar", {"a": 1}, "N", ",d", None) == {"a": 1, "y_axis_format": ",d"}
    assert with_format("pie", {}, "N", ".1%", None) == {"number_format": ".1%"}
    assert with_format("big_number_total", {}, "N", *number_format("USD"))["currency_format"]["symbol"] == "USD"
    assert with_format("table", {}, "Sales", *number_format("EUR"))["column_config"]["Sales"] == {
        "d3NumberFormat": ",.2f", "currencyFormat": {"symbol": "EUR", "symbolPosition": "prefix"}}
    assert with_format("table", {"x": 1}, "N", "SMART_NUMBER", None) == {"x": 1}


# ── renaming a workspace ────────────────────────────────────────────────
def test_rename_workspace_keeps_old_names_and_unique(monkeypatch):
    from app import tours
    tours.init()
    projects = [{"project-id": "p1", "project-name": "Sales"}, {"project-id": "p2", "project-name": "Ops"}]
    calls = []

    async def ops():
        return "OPS"

    async def lk(user, method, path, project=None, **kw):
        if path == "/project-list":
            return {"projects": [dict(p) for p in projects if user != "OTHER" or p["project-id"] == "p2"]}
        calls.append((user, method, path, project, kw.get("json")))
        for p in projects:
            if p["project-id"] == project:
                p["project-name"] = kw["json"]["new-name"]
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "lk", lk)
    db.x("delete from workspace_aliases")
    u = "PERSON"
    assert run(svc.rename_workspace(u, "p1", "  Sales   EMEA ")) == "Sales"
    assert calls[-1] == ("PERSON", "POST", "/project/rename", "p1", {"new-name": "Sales EMEA"})   # as the person
    assert svc.aliases("p1") == ["Sales"] and svc.aliased("sales", ["p1", "p2"]) == ["p1"]
    with pytest.raises(ApiError, match="already have a workspace"):
        run(svc.rename_workspace(u, "p1", "ops"))
    with pytest.raises(ApiError, match="another of your workspaces"):
        run(svc.rename_workspace(u, "p2", "Sales"))                 # p1's old name stays p1's
    with pytest.raises(ApiError):
        run(svc.rename_workspace(u, "p1", " "))
    run(svc.rename_workspace(u, "p1", "Sales"))                     # back again: no alias for itself
    assert svc.aliases("p1") == ["Sales EMEA"]
    n = len(calls)
    run(svc.rename_workspace(u, "p1", "Sales"))                     # unchanged: nothing to do
    assert len(calls) == n
    # names aren't unique across people: someone else's old name doesn't block yours
    assert svc.aliased("Sales EMEA", ["p2"]) == []
    with pytest.raises(ApiError, match="another of your workspaces"):
        run(svc.rename_workspace(u, "p2", "Sales EMEA"))           # the person who sees both: no
    run(svc.rename_workspace("OTHER", "p2", "Sales EMEA"))          # someone who sees only p2: fine
    assert svc.aliases("p2") == ["Ops"]
    svc.forget_aliases("p1")
    svc.forget_aliases("p2")
    assert svc.aliases("p1") == []


def test_api_workspaces_lists_earlier_names(monkeypatch):
    from fastapi.testclient import TestClient
    from app import api, main
    main.app.dependency_overrides[api.bearer_user] = lambda: USER

    async def wss(user):
        return [{"project-id": "p9", "project-name": "New name"}]

    async def access(user, pid):
        return True, True
    monkeypatch.setattr(svc, "my_workspaces", wss)
    monkeypatch.setattr(nbstore, "access", access)
    db.x("insert or replace into workspace_aliases values (?,?,?)", "Old name", "p9", 1.0)
    try:
        r = TestClient(main.app).get("/api/v1/workspaces")
        assert r.status_code == 200, r.text
        assert r.json()[0]["aliases"] == ["Old name"] and r.json()[0]["name"] == "New name"
    finally:
        main.app.dependency_overrides.clear()
        svc.forget_aliases("p9")


# ── renaming items ──────────────────────────────────────────────────────
def test_rename_items_moves_references(monkeypatch):
    import json as _json
    from app import connections as cn, items
    cn.init()
    items.init()
    pid = "rn-ws"
    for t in ("pipelines", "connections", "queries"):
        db.x(f"delete from {t} where project_id=?", pid)
    db.x("insert into connections (project_id, name, kind, host, port, database, username, secret, created_at) "
         "values (?,?,?,?,?,?,?,?,?)", pid, "crm", "postgres", "db", 5432, "x", "u", "s", 1.0)
    p1 = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at) values (?,?,?,?,?,?)",
              pid, "nightly", _json.dumps([{"kind": "notebook", "notebook": "Load.ipynb"},
                                           {"kind": "mirror", "connection": "crm", "lakehouse": "lh", "target": "m"}]),
              "0 6 * * *", "me", 1.0)
    db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at) values (?,?,?,?,?,?)",
         pid, "Run: Load", _json.dumps([{"kind": "notebook", "notebook": "Load.ipynb"}]), None, "me", 1.0)
    files = [{"name": "Load.ipynb"}, {"name": "Other.ipynb"}]
    moved = []

    async def list_files(p):
        return files

    async def mv(p, old, new):
        moved.append((old, new))
    monkeypatch.setattr(nbstore, "list_files", list_files)
    monkeypatch.setattr(nbstore, "rename", mv)

    r = run(items.rename(USER, pid, "notebook:Load.ipynb", "Load sales"))
    assert moved == [("Load.ipynb", "Load sales.ipynb")] and r["pipelines_updated"] == ["Run: Load", "nightly"]
    steps = {p["name"]: p["steps"] for p in pl.list_for(pid)}
    assert steps["nightly"][0]["notebook"] == "Load sales.ipynb" and "Run: Load sales" in steps
    with pytest.raises(ApiError, match="already a notebook"):
        run(items.rename(USER, pid, "notebook:Load sales.ipynb", "Other"))

    r = run(items.rename(USER, pid, "connection:crm", "crm-eu"))
    assert r["pipelines_updated"] == ["nightly"] and cn.get(pid, "crm-eu")
    assert pl.get(pid, p1)["steps"][1]["connection"] == "crm-eu"
    with pytest.raises(ApiError):
        run(items.rename(USER, pid, "connection:crm-eu", "Not Valid"))

    qid = db.x("insert into queries (project_id,name,target,sql,created_by,updated_at) values (?,?,?,?,?,?)",
               pid, "q1", "lakehouse:lh", "select 1", "me", 1.0)
    assert run(items.rename(USER, pid, f"query:{qid}", "  Orders  by  day "))["new"] == "Orders by day"
    assert run(items.rename(USER, pid, f"pipeline:{p1}", "Nightly load"))["old"] == "nightly"
    assert pl.get(pid, p1)["schedule"] == "0 6 * * *"
    with pytest.raises(ApiError):
        run(items.rename(USER, pid, f"query:{qid}", "   "))


# ── shortcuts ───────────────────────────────────────────────────────────
def test_files_shortcuts_resolve_and_list(monkeypatch):
    from app import lakefiles, shortcuts
    shortcuts.init()
    db.x("delete from shortcuts")
    db.x("insert or replace into lakehouses values (?,?,?,?,?,?)", "srclh", "p-src", "wh-src", "srclh", "me", 1.0)
    shortcuts._record("mylh", "files", "landing/sales", {"lakehouse": "srclh", "path": "raw/2026"}, "me")
    shortcuts._record("mylh", "files", "ext", {"connection": "s3c", "bucket": "b1", "prefix": ""}, "me")
    access = {"p-src": (True, False)}

    async def acc(user, pid):
        return access.get(pid, (False, False))
    monkeypatch.setattr(nbstore, "access", acc)
    assert shortcuts.files_shortcut_at("mylh", "landing/sales/q1/x.csv")[1] == "q1/x.csv"
    assert shortcuts.files_shortcut_at("mylh", "landing/salesX") is None
    assert run(shortcuts.resolve(USER, "p-me", "mylh", "landing/sales/q1/x.csv")) == ("p-src", "srclh", "raw/2026/q1/x.csv")
    assert run(shortcuts.resolve(USER, "p-me", "mylh", "plain/y.csv")) == ("p-me", "mylh", "plain/y.csv")
    assert run(shortcuts.resolve(USER, "p-me", "mylh", "ext/a.csv")) == ("p-me", "mylh", "ext/a.csv")     # a mount
    for p in ("landing/sales/new.csv", "ext/a.csv"):
        with pytest.raises(ApiError, match="read-only"):
            run(shortcuts.resolve(USER, "p-me", "mylh", p, write=True))
    access["p-src"] = (False, False)
    with pytest.raises(ApiError, match="can't read srclh"):
        run(shortcuts.resolve(USER, "p-me", "mylh", "landing/sales/x.csv"))
    # the parent folder shows the shortcut; a listing from the source is re-rooted
    top = shortcuts.decorate("mylh", "landing", [{"name": "other", "path": "landing/other", "dir": True}])
    assert [(e["name"], e.get("shortcut")) for e in top] == [("other", None), ("sales", "srclh/Files/raw/2026")]
    inner = shortcuts.decorate("mylh", "landing/sales", [{"name": "q1", "path": "raw/2026/q1", "dir": True}], listed_from="srclh")
    assert inner[0]["path"] == "landing/sales/q1"
    # notebook credentials: read access to the source folder too
    pol = lakefiles.files_policy("ws/p-me/mylh/Files/", True, ["ws/p-src/srclh/Files/raw/2026/"])
    reads = [s for s in pol["Statement"] if s["Action"] == ["s3:GetObject"]][0]["Resource"]
    assert reads == ["arn:aws:s3:::%s/ws/p-src/srclh/Files/raw/2026/*" % lakefiles.config.S3_BUCKET]
    shortcuts.forget("mylh")
    assert shortcuts.list_for("mylh") == []


def test_table_shortcut_spark_sql():
    from app import shortcuts
    assert shortcuts._spark_sql(["a", "dbo", "t`x"]) == "SELECT * FROM `a`.`dbo`.`t``x`"


def test_superset_roles_reconciled_with_membership(monkeypatch):
    from app import services
    db.x("delete from superset_roles")
    db.x("insert into superset_roles values (?,?)", "alice", "p1")
    db.x("insert into superset_roles values (?,?)", "bob", "p1")
    db.x("insert into superset_roles values (?,?)", "carol", "gone")
    revoked = []

    async def ops():
        return "OPS"

    async def lk(user, method, path, project=None, **kw):
        if project == "gone":
            raise ApiError("GET /permissions/project/assignments: 404 not found")
        return {"assignments": [{"type": "select", "user": "oidc~alice"}]}

    async def changed(sub, pid, member):
        revoked.append((sub, pid, member))
        db.x("delete from superset_roles where sub=? and project_id=?", sub, pid)
    monkeypatch.setattr(services, "_ops", ops)
    monkeypatch.setattr(services, "lk", lk)
    monkeypatch.setattr(reports, "membership_changed", changed)
    assert run(reports.reconcile_roles()) == 2
    assert sorted(revoked) == [("bob", "p1", False), ("carol", "gone", False)]


def test_s3_shortcut_values_cant_inject_storage_commands(monkeypatch):
    from app import connections as cn, shortcuts
    cn.init()
    evil = "x\nfs.rm -r /buckets/lakehouse"
    for kw in ({"username": "AKIA1", "password": evil}, {"username": "AK IA", "password": "s"},
               {"username": "AKIA1", "password": "s", "database": "eu west\n"}):
        args = {"username": "AKIA1", "password": "s", "database": "us-east-1", **kw}
        with pytest.raises(ApiError):
            run(cn.save("p", "s3", "c1", "s3.example.com", 443, args["database"], args["username"],
                        args["password"], USER, test=False))
    ran = []

    async def fake_exec(*a, **k):
        ran.append(a)
        raise AssertionError("the shell must not run")
    monkeypatch.setattr(shortcuts.asyncio if hasattr(shortcuts, "asyncio") else __import__("asyncio"),
                        "create_subprocess_exec", fake_exec)
    with pytest.raises(ApiError, match="unsafe"):
        run(shortcuts._weed("remote.configure -name=a\nfs.rm -r /buckets"))
    with pytest.raises(ApiError):
        shortcuts._shell_word("a b", "x")
    with pytest.raises(ApiError):
        shortcuts._shell_word("../../etc", "x")
    assert shortcuts._shell_word("/buckets/lakehouse/ws/p/lh/Files/raw", "x")
    assert not ran


def test_cron_steps_and_ranges():
    from app import schedules as sc
    for bad in ("*/0 * * * *", "0 */25 * * *", "5-2 * * * *", "0 0 * * 8"):
        with pytest.raises(ApiError):
            sc.validate(bad)
    assert sc.validate("*/15 9-17 * * 1-5") == "*/15 9-17 * * 1-5"


def test_delete_items_refuses_what_is_still_used(monkeypatch):
    import json as _json
    from app import alerts, folders, items, marks, recycle, subs
    for m in (items, folders, marks, recycle, alerts, subs):
        m.init()

    async def nothing(*a, **k):
        return None
    monkeypatch.setattr(pl, "delete_outputs", nothing)
    deleted = []

    async def nb_delete(pid, name, user):
        deleted.append(name)
    monkeypatch.setattr(recycle, "file", nb_delete)
    pid = "del-ws"
    db.x("delete from pipelines where project_id=?", pid)
    used = db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at) values (?,?,?,?,?,?)",
                pid, "nightly", _json.dumps([{"kind": "notebook", "notebook": "Load.ipynb"}]), None, "me", 1.0)
    db.x("insert into pipelines (project_id,name,steps,schedule,created_by,created_at,settings) values (?,?,?,?,?,?,?)",
         pid, "Run: Load", _json.dumps([{"kind": "notebook", "notebook": "Load.ipynb"}]), None, "me", 1.0,
         _json.dumps({"notebook_run": True}))                  # (run_notebook's: marked)
    with pytest.raises(ApiError, match="nightly"):
        run(items.delete(USER, pid, "notebook:Load.ipynb"))
    assert run(items.delete(USER, pid, f"pipeline:{used}")) == "nightly"
    assert run(items.delete(USER, pid, "notebook:Load.ipynb")) == "Load"
    assert deleted == ["Load.ipynb"] and pl.list_for(pid) == []          # "Run: Load" went with it
    qid = db.x("insert into queries (project_id,name,target,sql,created_by,updated_at) values (?,?,?,?,?,?)",
               pid, "q", "lakehouse:lh", "select 1", "me", 1.0)
    assert run(items.delete(USER, pid, f"query:{qid}")) == "q"
    with pytest.raises(ApiError):
        run(items.delete(USER, pid, "lakehouse:x"))


def test_closing_a_notebook_stops_its_idle_kernel_only(monkeypatch):
    import httpx
    sessions = [{"id": "s1", "path": "shared/W/a.ipynb", "kernel": {"execution_state": "idle"}},
                {"id": "s2", "path": "shared/W/b.ipynb", "kernel": {"execution_state": "busy"}}]
    deleted = []

    minted = []

    async def hub(method, path, **kw):
        if method == "POST":                     # a 60 s token for this one server, not Studio's own
            minted.append((path, kw["json"]))
            return httpx.Response(200, json={"token": "tmp-u", "expires_in": 60})
        return httpx.Response(200, json={"server": "https://u.nb.example/user/u/"})

    def handler(req):
        assert req.headers["Authorization"] == "token tmp-u"
        if req.method == "GET":
            return httpx.Response(200, json=sessions)
        deleted.append(req.url.path.rsplit("/", 1)[1])
        return httpx.Response(204)
    real = httpx.AsyncClient
    monkeypatch.setattr(svc, "hub", hub)
    monkeypatch.setattr(svc.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(handler)))
    assert run(svc.stop_notebook_kernel("u", "shared/W/a.ipynb")) == "stopped" and deleted == ["s1"]
    assert run(svc.stop_notebook_kernel("u", "shared/W/b.ipynb")) == "busy" and deleted == ["s1"]
    assert run(svc.stop_notebook_kernel("u", "shared/W/c.ipynb")) == "none"
    assert minted[0] == ("/poldrix/server-token/u", {"kind": "access"})          # minted by the hub


def test_background_jobs_record_success_and_failure():
    from app import jobs
    jobs.init()

    async def go():
        async def ok():
            return "done"

        async def bad():
            raise RuntimeError("nope")
        a = jobs.start("p-job", "load", "A", "/x", "me", ok)
        b = jobs.start("p-job", "load", "B", "/y", "me", bad)
        for _ in range(50):
            if all(jobs.get(i)["status"] != "running" for i in (a, b)):
                break
            await asyncio.sleep(0.01)
        return a, b
    a, b = run(go())
    assert jobs.get(a)["status"] == "success" and jobs.get(a)["message"] == "done"
    assert jobs.get(b)["status"] == "failed" and "nope" in jobs.get(b)["message"]
    assert [j["id"] for j in jobs.recent(["p-job"])][:2] == [b, a]


def test_table_lineage_from_lake_views_and_shortcuts(monkeypatch):
    import json as _json
    from app import governance, lakeviews, shortcuts
    shortcuts.init()
    db.x("delete from lake_views"); db.x("delete from shortcuts")

    async def no_om(*a, **k):
        return None
    monkeypatch.setattr(governance, "_om", no_om)
    db.x("insert into lake_views (catalog, schema_name, name, deps) values (?,?,?,?)", "lh", "silver", "clean",
         _json.dumps([["lh", "bronze", "orders"]]))
    db.x("insert into lake_views (catalog, schema_name, name, deps) values (?,?,?,?)", "lh", "gold", "daily",
         _json.dumps([["lh", "silver", "clean"]]))
    shortcuts._record("other", "table", "shortcuts.clean", {"table": "lh.silver.clean"}, "me")
    lin = run(governance.lineage("lh", "silver", "clean"))
    assert lin["upstream"] == [{"name": "lh.bronze.orders", "via": "lake view query"}]
    assert {d["name"] for d in lin["downstream"]} == {"lh.gold.daily", "other.shortcuts.clean"}
    db.x("delete from lake_views"); db.x("delete from shortcuts")


def test_folders_tree_moves_and_delete():
    from app import folders
    from app.services import ApiError
    folders.init()
    pid = "ws-folders"
    folders.forget_workspace(pid)
    a = folders.create(pid, None, "Bronze")
    b = folders.create(pid, a, "Raw")
    with pytest.raises(ApiError):
        folders.create(pid, None, "bronze")              # unique among siblings, any case
    with pytest.raises(ApiError):
        folders.create(pid, None, "a/b")
    with pytest.raises(ApiError):
        folders.move_folder(pid, a, b)                   # not inside itself
    folders.place(pid, "notebook:x.ipynb", b)
    assert folders.placement(pid) == {"notebook:x.ipynb": b}
    assert [f["name"] for f in folders.path(pid, b)] == ["Bronze", "Raw"]
    assert dict(folders.tree(pid))[b] == "Bronze / Raw"
    folders.renamed(pid, "notebook:x.ipynb", "notebook:y.ipynb")
    assert folders.placement(pid) == {"notebook:y.ipynb": b}
    folders.delete(pid, b)                               # contents move up a level
    assert folders.placement(pid) == {"notebook:y.ipynb": a}
    folders.delete(pid, a)                               # ... to the top
    assert folders.placement(pid) == {}
    parent = None
    for i in range(folders.MAX_DEPTH):
        parent = folders.create(pid, parent, f"L{i}")
    with pytest.raises(ApiError):
        folders.create(pid, parent, "too deep")
    with pytest.raises(ApiError):
        folders.place(pid, "query:1", 999999)            # not a folder of this workspace
    folders.forget_workspace(pid)


def test_schedule_next_runs():
    import datetime as dt
    from zoneinfo import ZoneInfo
    from app import schedules
    tz = ZoneInfo(schedules.TZ)
    at = dt.datetime(2026, 11, 22, 8, 0, tzinfo=tz)                     # a Sunday
    assert [t.strftime("%a %H:%M") for t in schedules.next_runs("15 7 * * *", 2, at)] == ["Mon 07:15", "Tue 07:15"]
    assert [t.strftime("%H:%M") for t in schedules.next_runs("*/20 * * * *", 3, at)] == ["08:20", "08:40", "09:00"]
    assert schedules.next_runs("0 9 * * 1-5", 1, at)[0].strftime("%a %d") == "Mon 23"
    assert schedules.next_runs("0 6 1 * *", 1, at)[0].strftime("%d %b") == "01 Dec"
    # day of month and day of week both set: either matches (cron)
    assert schedules.next_runs("0 6 25 * 3", 1, at)[0].strftime("%a %d") == "Wed 25"
    assert schedules.next_runs("", 1, at) == []


def test_monitor_filters_and_health(monkeypatch):
    import time as _t
    from app import monitor
    from app.auth import User
    now = _t.time()
    me = User(sid="x", sub="s1", username="me", name="Me", token="t")
    rows = [
        {"kind": "pipeline", "type": "notebook", "name": "Nightly load", "pid": "w1", "workspace": "Sales",
         "status": "failed", "start": now - 3600, "end": now - 3500, "trigger": "schedule", "by": "", "pipeline_id": 1, "exists": True},
        {"kind": "pipeline", "type": "notebook", "name": "Nightly load", "pid": "w1", "workspace": "Sales",
         "status": "success", "start": now - 90000, "end": now - 89900, "trigger": "schedule", "by": "", "pipeline_id": 1, "exists": True},
        {"kind": "lakeview", "type": "lakeview", "name": "Refresh lake views (lh)", "pid": "w2", "workspace": "Ops",
         "status": "success", "start": now - 60, "end": now - 50, "trigger": "manual", "by": "me", "pipeline_id": None},
    ]
    f = lambda **kw: [r["name"] for r in monitor.filter_runs(me, rows, **kw)]
    assert f(status="failed") == ["Nightly load"]
    assert len(f(status="failed,success")) == 3 and f(status="failed,canceled") == ["Nightly load"]
    assert len(f(status="failed,bogus")) == 1 and len(f(status=",")) == 3            # unknown values ignored
    assert f(ws="w2") == ["Refresh lake views (lh)"]
    assert f(by="mine") == ["Refresh lake views (lh)"]
    assert f(by="schedule", range_="24h") == ["Nightly load"]          # the older success is outside 24 h
    assert len(f(range_="7d")) == 3 and f(q="ops") == ["Refresh lake views (lh)"]
    monkeypatch.setattr(monitor.pl, "list_for", lambda pid: [{"id": 1, "name": "Nightly load", "schedule": "0 2 * * *",
                                                             "steps": [{"kind": "notebook"}]}] if pid == "w1" else [])
    h = monitor.health(rows, {"w1": "Sales", "w2": "Ops"})
    assert len(h) == 1 and h[0]["rate"] == 50 and h[0]["last_failure"]["status"] == "failed"
    assert [r["status"] for r in h[0]["recent"]] == ["success", "failed"]   # oldest → newest
    assert h[0]["next"] and h[0]["typical"] == 100
    up = monitor.upcoming({"w1": "Sales"})
    assert 1 <= len(up) <= 3 and up[0]["name"] == "Nightly load"


def test_governance_pushes_lake_view_and_shortcut_lineage(monkeypatch):
    import json as _json
    from app import governance, shortcuts
    shortcuts.init()
    db.x("delete from lake_views"); db.x("delete from shortcuts")
    db.x("insert into lake_views (catalog, schema_name, name, deps) values (?,?,?,?)", "lh", "silver", "clean",
         _json.dumps([["lh", "bronze", "orders"], ["lh", "bronze", "lines"]]))
    shortcuts._record("other", "table", "sc.clean", {"table": "lh.silver.clean"}, "me")
    want = governance.wanted_edges()
    assert want == {"lakehouses.lh.silver.clean": {"lakehouses.lh.bronze.orders": governance.LV_MARK,
                                                   "lakehouses.lh.bronze.lines": governance.LV_MARK},
                    "lakehouses.other.sc.clean": {"lakehouses.lh.silver.clean": governance.SC_MARK}}
    # a fake catalog: every table known except bronze.lines (not synced yet); one stale edge of ours
    # and one someone drew by hand into silver.clean
    tables = {f: f"id:{f}" for f in ("lakehouses.lh.silver.clean", "lakehouses.lh.bronze.orders",
                                     "lakehouses.other.sc.clean", "lakehouses.lh.old.gone", "lakehouses.x.y.z")}
    calls = []

    async def fake_om(method, path, **kw):
        calls.append((method, path))
        if method == "GET" and path.startswith("/tables/name/"):
            f = path.removeprefix("/tables/name/")
            return {"id": tables[f]} if f in tables else None
        if method == "GET" and path == "/lineage/table/id:lakehouses.lh.silver.clean":
            return {"nodes": [{"id": "id:lakehouses.lh.old.gone", "fullyQualifiedName": "lakehouses.lh.old.gone"},
                              {"id": "id:lakehouses.x.y.z", "fullyQualifiedName": "lakehouses.x.y.z"}],
                    "upstreamEdges": [{"fromEntity": "id:lakehouses.lh.old.gone", "lineageDetails": {"description": governance.LV_MARK}},
                                      {"fromEntity": "id:lakehouses.x.y.z", "lineageDetails": {"description": "by hand"}}]}
        return {}
    monkeypatch.setattr(governance, "_om", fake_om)
    r = run(governance.push_lineage())
    puts = [p for m, p in calls if m == "PUT"]
    deletes = [p for m, p in calls if m == "DELETE"]
    assert r == {"edges": 2, "removed": 1} and len(puts) == 2                # bronze.lines waits for the sync
    assert deletes == ["/lineage/table/id:lakehouses.lh.old.gone/table/id:lakehouses.lh.silver.clean"]
    db.x("delete from lake_views"); db.x("delete from shortcuts")


def test_table_lineage_lists_reports(monkeypatch):
    from app import governance
    db.x("delete from lake_views"); db.x("delete from shortcuts")

    async def fake_om(method, path, **kw):
        if path.startswith("/lineage/table/name/"):
            return {"entity": {"id": "me"},
                    "nodes": [{"id": "d1", "type": "dashboard", "fullyQualifiedName": "reports.50", "displayName": "Sales (gold)"},
                              {"id": "m1", "type": "dashboardDataModel", "fullyQualifiedName": "reports.model.61"},
                              {"id": "t2", "type": "table", "fullyQualifiedName": "lakehouses.lh.gold.daily"}],
                    "downstreamEdges": [{"fromEntity": "me", "toEntity": "d1"}, {"fromEntity": "me", "toEntity": "m1"},
                                        {"fromEntity": "me", "toEntity": "t2"}]}
        return None
    monkeypatch.setattr(governance, "_om", fake_om)
    lin = run(governance.lineage("lh", "silver", "clean"))
    assert {"name": "lh.gold.daily", "via": "lineage"} in lin["downstream"]
    assert {"name": "Sales (gold)", "via": "report", "dash_id": 50} in lin["downstream"]
    assert len(lin["downstream"]) == 2                                          # the data model isn't listed


def test_openlineage_events_become_writes(monkeypatch):
    import json as _json
    from app import openlineage as ol, governance, shortcuts
    ol.init(); shortcuts.init()
    for t in ("lineage_writes", "openlineage_events", "lake_views", "shortcuts"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('lh', 'other')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_name) values ('lh', 'p1', 'wh1')")
    db.x("insert into lakehouses (catalog, project_id, warehouse_name) values ('other', 'p2', 'wh2')")
    db.x("insert into sessions (id, sub, username, created_at) values ('s-ol', 'sub-1', 'alice', 1)")
    db.x("delete from pipelines where id=7")
    db.x("insert into pipelines (id, project_id, name, steps, schedule) values (7, 'p1', 'Load', '[]', '')")
    monkeypatch.setenv("POLDRIX_LINEAGE_KEY", "platform-key")
    assert ol.sender("Bearer platform-key") == ("trino", "")
    key, exp = ol.key_for("alice")
    assert ol.sender(f"Bearer {key}") == ("spark", "alice")
    assert ol.sender(f"Bearer {key}", now=exp + 1) is None                    # expired
    assert ol.sender(f"Bearer {key.replace(':alice:', ':bob:')}") is None    # not bob's
    forged = f"ol2:alice:{exp + 10 * 86400}:{key.rsplit(':', 1)[1]}"             # later expiry
    assert ol.sender(f"Bearer {forged}") is None
    assert ol.sender("Bearer ol1:alice:" + "0" * 40) is None and ol.sender("") is None
    monkeypatch.delenv("STUDIO_LINEAGE_SIGNING_KEY")
    with pytest.raises(RuntimeError):
        ol.key_for("alice")
    assert ol.sender(f"Bearer {key}") is None
    monkeypatch.setenv("STUDIO_LINEAGE_SIGNING_KEY", "test-lineage-signing-key-0123456789abcdef")
    # Trino (as captured from 484): CTAS from a notebook
    trino = {"eventType": "COMPLETE", "job": {"namespace": "trino://trino:8080",
             "name": "notebook:/home/jovyan/shared/sales-ws/Load.ipynb,sub-1,20261122_1"},
             "inputs": [{"namespace": "trino://trino:8080", "name": "lh.bronze.orders"}],
             "outputs": [{"namespace": "trino://trino:8080", "name": "lh.silver.orders"}]}
    run(ol.receive("trino", "", trino)); run(ol.receive("trino", "", {**trino, "eventType": "START"}))
    run(ol.receive("trino", "", trino))
    w = ol.into("lh", "silver", "orders")
    assert len(w) == 1 and w[0]["src"] == "lh.bronze.orders" and w[0]["via_kind"] == "notebook" \
        and w[0]["via"] == "shared/sales-ws/Load.ipynb" and w[0]["who"] == "alice" and w[0]["runs"] == 2
    # Spark: Iceberg table by its symlink, Files by s3a path; only where the person has a role
    roles = {("alice", "p1"): {"write"}, ("alice", "p2"): set(), ("alice", "p3"): {"select"}}

    async def can(u, p, write=False):
        g = roles.get((u, p), set())
        return bool(g & ol.WRITE_GRANTS) if write else bool(g)
    monkeypatch.setattr(ol, "_can", can)
    spark = {"eventType": "COMPLETE", "job": {"namespace": "pipeline:7:Load.ipynb", "name": "poldrix.write"},
             "inputs": [{"namespace": "s3://lakehouse", "name": "ws/p1/wh1/Files/raw/sales.csv"}],
             "outputs": [{"namespace": "s3://lakehouse", "name": "ws/p1/wh1/0193/0194",
                          "facets": {"symlinks": {"identifiers": [{"namespace": "https://catalog.example/catalog", "name": "bronze.sales", "type": "TABLE"}]}}},
                         {"namespace": "trino://x", "name": "other.dbo.t"}]}
    run(ol.receive("spark", "alice", spark))
    w = ol.into("lh", "bronze", "sales")
    assert [(x["src_kind"], x["src"], x["via_kind"], x["via"]) for x in w] == [("files", "lh/Files/raw/sales.csv", "pipeline", "7:Load.ipynb")]
    assert ol.into("other", "dbo", "t") == []                         # no role in p2: not recorded
    # pipeline copy (our own event) and a lake view's refresh (has its own lineage) and self-reads
    run(ol.receive("spark", "alice", {"eventType": "COMPLETE", "job": {"namespace": "pipeline:7"},
                                      "inputs": [{"namespace": "url", "name": "https://x/y.parquet"}],
                                      "outputs": [{"namespace": "poldrix", "name": "lh.bronze.y"}]}))
    assert ol.into("lh", "bronze", "y")[0]["src"] == "https://x/y.parquet"
    # a PyIceberg write reported by poldrix.py (same signed key): labelled, and the role check holds
    pyi = {"eventType": "COMPLETE", "producer": "https://github.com/poldrix-org/poldrix/notebook/pyiceberg",
           "job": {"namespace": "notebook:shared/sales-ws/Py.ipynb", "name": "pyiceberg"},
           "inputs": [{"namespace": "poldrix", "name": "lh.bronze.orders"}, {"namespace": "poldrix-files", "name": "lh/Files/raw"}],
           "outputs": [{"namespace": "poldrix", "name": "lh.silver.py"}]}
    run(ol.receive("spark", "alice", pyi))
    run(ol.receive("spark", "alice", {**pyi, "outputs": [{"namespace": "poldrix", "name": "other.dbo.py"}]}))
    w = ol.into("lh", "silver", "py")
    assert {(x["src_kind"], x["src"]) for x in w} == {("table", "lh.bronze.orders"), ("files", "lh/Files/raw")} \
        and {x["engine"] for x in w} == {"pyiceberg"} and w[0]["via"] == "shared/sales-ws/Py.ipynb"
    assert ol.into("other", "dbo", "py") == []
    db.x("insert into lake_views (catalog, schema_name, name, deps) values ('lh', 'gold', 'v', '[]')")
    run(ol.receive("trino", "", {**trino, "outputs": [{"namespace": "trino://t", "name": "lh.gold.v"},
                                                      {"namespace": "trino://t", "name": "lh.bronze.orders"}]}))
    assert ol.into("lh", "gold", "v") == [] and ol.into("lh", "bronze", "orders") == []
    # → the governance catalog (table → table only) and the Lineage tab
    want = governance.wanted_edges()
    want.pop("lakehouses.lh.silver.py", None)
    assert want["lakehouses.lh.silver.orders"] == {"lakehouses.lh.bronze.orders": f"{governance.OL_MARK} by notebook Load"}
    assert "lakehouses.lh.bronze.sales" not in want                     # from Files: not a catalog edge

    async def no_om(*a, **k):
        return None
    monkeypatch.setattr(governance, "_om", no_om)
    lin = run(governance.lineage("lh", "bronze", "sales"))
    assert lin["upstream"][0]["name"] == "lh · Files/raw/sales.csv" and lin["upstream"][0]["via"].startswith("pipeline ") \
        and "(notebook Load)" in lin["upstream"][0]["via"] and lin["upstream"][0]["via_ref"] == "7:Load.ipynb"
    ol.forget_table("lh", "silver", "orders")
    assert ol.into("lh", "silver", "orders") == []
    for t in ("lineage_writes", "openlineage_events", "lake_views"):
        db.x(f"delete from {t}")
    db.x("delete from sessions where id='s-ol'")


def test_notebook_pyiceberg_lineage(monkeypatch):
    """poldrix.py: a PyIceberg write reports what the kernel read since its previous write."""
    import importlib.util, sys, types
    sent = []

    class Txn:
        def __init__(self, t): self._table = t
        def append(self, df): pass
        def overwrite(self, df): pass
        def commit_transaction(self): return self._table

    class CTT(Txn):
        def commit_transaction(self): return self._table

    class Table:
        def __init__(self, cat, ident): self.catalog, self._identifier = cat, ident
        def scan(self): return "scan"
        def to_polars(self): return "lazy"
    pt = types.ModuleType("pyiceberg.table")
    pt.Table, pt.Transaction, pt.CreateTableTransaction = Table, Txn, CTT
    monkeypatch.setitem(sys.modules, "pyiceberg", types.ModuleType("pyiceberg"))
    monkeypatch.setitem(sys.modules, "pyiceberg.table", pt)
    spec = importlib.util.spec_from_file_location("poldrix_nb", repo_path("images/notebook/poldrix.py"))
    poldrix = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "poldrix_nb", poldrix)
    spec.loader.exec_module(poldrix)
    monkeypatch.setattr(poldrix, "_get", lambda url: {"key": "k", "endpoint": "/api/v1/openlineage"})
    monkeypatch.setattr(poldrix, "lineage_source", lambda: "notebook:shared/ws/x.ipynb")
    monkeypatch.setattr(poldrix.requests, "post", lambda url, json, **kw: sent.append(json) or types.SimpleNamespace(raise_for_status=lambda: None))
    poldrix._instrument_pyiceberg()
    cat = types.SimpleNamespace(_poldrix_lh="lh")
    orders, out, out2 = Table(cat, ("bronze", "orders")), Table(cat, ("silver", "x")), Table(cat, ("silver", "y"))
    orders.scan(); out.to_polars()                      # reading the output itself doesn't count
    for f in ("a", "b", "c", "d"):
        poldrix._read("poldrix-files", f"lh/Files/raw/{f}.csv")
    poldrix._read("poldrix-files", "lh/Files/one.json")
    tx = Txn(out); tx.append(None); tx.commit_transaction()
    ev = sent[-1]
    assert ev["outputs"] == [{"namespace": "poldrix", "name": "lh.silver.x"}] and ev["job"]["namespace"] == "notebook:shared/ws/x.ipynb"
    assert [(i["namespace"], i["name"]) for i in ev["inputs"]] == [
        ("poldrix", "lh.bronze.orders"), ("poldrix-files", "lh/Files/raw"), ("poldrix-files", "lh/Files/one.json")]
    tx = Txn(out2); tx.overwrite(None); tx.commit_transaction()      # nothing read since: same inputs
    assert sent[-1]["inputs"] == ev["inputs"] and sent[-1]["outputs"][0]["name"] == "lh.silver.y"
    n = len(sent)
    Txn(out).commit_transaction()                        # no write staged: no report
    tx = CTT(Table(types.SimpleNamespace(), ("a", "b"))); tx.append(None); tx.commit_transaction()   # not a Poldrix catalog
    assert len(sent) == n


def test_notebook_spark_reads_for_pyiceberg(monkeypatch):
    """poldrix.py: a Spark DataFrame brought into Python notes the tables and Files its plan reads."""
    import importlib.util, sys, types
    spec = importlib.util.spec_from_file_location("poldrix_nb2", repo_path("images/notebook/poldrix.py"))
    poldrix = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, "poldrix_nb2", poldrix)
    spec.loader.exec_module(poldrix)

    class Opt:
        def __init__(self, v): self.v = v
        def isDefined(self): return self.v is not None
        def get(self): return self.v

    class Seq(list):
        def size(self): return len(self)
        def apply(self, i): return self[i]

    def leaf(kind, **kw):
        cls = types.SimpleNamespace(getSimpleName=lambda: kind)
        return types.SimpleNamespace(getClass=lambda: cls, **kw)
    ident = types.SimpleNamespace(namespace=lambda: ["bronze"], name=lambda: "orders")
    cat = types.SimpleNamespace(name=lambda: "lh")
    files = types.SimpleNamespace(location=lambda: types.SimpleNamespace(rootPaths=lambda: Seq(["s3a://b/ws/p/lh/Files/raw"])))
    leaves = Seq([leaf("DataSourceV2Relation", catalog=lambda: Opt(cat), identifier=lambda: Opt(ident)),
                  leaf("LogicalRelation", relation=lambda: files), leaf("LocalRelation")])
    plan = types.SimpleNamespace(collectLeaves=lambda: leaves)
    df = types.SimpleNamespace(_jdf=types.SimpleNamespace(queryExecution=lambda: types.SimpleNamespace(analyzed=lambda: plan)))
    seen = []
    lh = types.SimpleNamespace(_file_read=lambda p: seen.append(p) or poldrix._read("poldrix-files", "lh/Files/raw"))
    poldrix._lh_for_session[1] = lh
    poldrix._spark_read(df)
    assert poldrix._reads == [("poldrix", "lh.bronze.orders"), ("poldrix-files", "lh/Files/raw")] and seen == ["s3a://b/ws/p/lh/Files/raw"]
    poldrix._spark_read(types.SimpleNamespace())           # not a Spark DataFrame: ignored


def test_delete_shortcut_item(monkeypatch):
    """⋯ → Delete on a shortcut removes only the shortcut: a table shortcut's view, a Files shortcut's entry."""
    from app import items as itm, shortcuts, services as svc
    shortcuts.init()
    db.x("delete from shortcuts where catalog='sc_lh'")
    db.x("delete from lakehouses where catalog='sc_lh'")
    db.x("insert into lakehouses (catalog, project_id, warehouse_name) values ('sc_lh', 'p-sc', 'wh')")
    shortcuts._record("sc_lh", "table", "dbo.orders", {"table": "other.dbo.orders"}, "alice")
    shortcuts._record("sc_lh", "files", "ext", {"lakehouse": "other", "path": "raw"}, "alice")
    dropped, removed = [], []

    async def drop_table(user, c, s, t, view=False):
        dropped.append((c, s, t, view)); shortcuts.forget(c, "table", f"{s}.{t}")

    async def remove_files(pid, c, path):
        removed.append((pid, c, path)); shortcuts.forget(c, "files", path)
    monkeypatch.setattr(svc, "drop_table", drop_table)
    monkeypatch.setattr(shortcuts, "remove_files", remove_files)
    assert "shortcut" in itm.DELETABLE
    assert run(itm.delete(None, "p-sc", "shortcut:sc_lh:table:dbo.orders")) == "orders"
    assert dropped == [("sc_lh", "dbo", "orders", True)]
    assert run(itm.delete(None, "p-sc", "shortcut:sc_lh:files:ext")) == "ext" and removed == [("p-sc", "sc_lh", "ext")]
    import pytest
    with pytest.raises(svc.ApiError):                   # another workspace's lakehouse, or gone already
        run(itm.delete(None, "p-other", "shortcut:sc_lh:files:ext"))


def test_tour_steps_over_mcp():
    """Every tour step that the tour can do has its MCP calls, and every call is a real MCP tool
    taking exactly those arguments (with this run's names filled in)."""
    import inspect, json as _json
    from app import mcp_server, tours
    registered = {t.name for t in run(mcp_server.mcp.list_tools())}
    for t in tours.all_tours():
        ids = {s.id for s in t.steps}
        assert set(t.mcp) <= ids, (t.slug, set(t.mcp) - ids)
        run_ = {"id": 0, "pid": "p-tour", "ws_name": f"{t.title} (tour)", "state": {},
                "vars": {**{k: f"{b}_abc123" for k, b in t.lakehouses.items()}, "suffix": "abc123",
                         **(t.extra_vars("abc123") if t.extra_vars else {})}}
        ctx = tours.Ctx(user=None, run=run_)
        for step in t.steps:
            calls = tours.mcp_calls(ctx, t, step)
            if step.do or step.id == "workspace":
                assert calls, f"{t.slug}/{step.id}: no MCP calls"
            for c in calls:
                assert c["tool"] in registered, f"{t.slug}/{step.id}: no MCP tool {c['tool']}"
                inspect.signature(getattr(mcp_server, c["tool"])).bind(**c["args"])   # raises on a wrong/missing argument
                _json.dumps(c["args"])
                if "lakehouse" in c["args"] and c["args"]["lakehouse"]:
                    assert c["args"]["lakehouse"] in run_["vars"].values(), (t.slug, step.id, c["args"]["lakehouse"])
                if "workspace" in c["args"]:
                    assert c["args"]["workspace"] == run_["ws_name"]
    assert "create_lakehouse {" in tours.mcp_text(tours.mcp_calls(ctx, t, t.steps[1]))


def test_tutorial_docs_show_the_tours_mcp_calls():
    """docs/tutorials/mcp/*.md carry each tour's MCP calls, generated (scripts/tour_mcp_docs.py): in step; each guide
    links its page."""
    from app import tours
    docs = repo_path("docs/tutorials")
    for t in tours.all_tours():
        name = tours.DOCS[t.slug][0]
        text = (docs / "mcp" / name).read_text()
        assert tours.doc_with_mcp(text, t) == text, f"mcp/{name} is out of date: run scripts/tour_mcp_docs.py"
        assert f"](mcp/{name})" in (docs / name).read_text(), f"{name} doesn't link mcp/{name}"


def test_skill_tutorials_show_the_tours_mcp_calls():
    """skills/poldrix/tutorials.md is generated from the tours (scripts/tour_mcp_docs.py): in step."""
    from app import tours
    p = repo_path(str(tours.SKILL_FILE))
    assert p.read_text() == tours.skill_markdown(), "skills/poldrix/tutorials.md is out of date: run scripts/tour_mcp_docs.py"


def test_openlineage_intake_is_bounded_and_scoped(monkeypatch):
    """A signed key claims only outputs it may write and sources it may read; events are capped;
    a pipeline is named only in its own workspace (a client's Trino source text is free-form)."""
    from app import openlineage as ol
    ol.init()
    for t in ("lineage_writes", "openlineage_events"):
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog in ('ola', 'olb', 'olc')")
    for c, p in (("ola", "pa"), ("olb", "pb"), ("olc", "pc")):
        db.x("insert into lakehouses (catalog, project_id, warehouse_name) values (?, ?, 'wh')", c, p)
    db.x("delete from pipelines where id in (9001, 9002)")
    db.x("insert into pipelines (id, project_id, name, steps, schedule) values (9001, 'pa', 'Mine', '[]', '')")
    db.x("insert into pipelines (id, project_id, name, steps, schedule) values (9002, 'pb', 'Secret name', '[]', '')")
    grants = {"pa": {"write"}, "pb": {"select"}, "pc": set()}

    async def can(u, p, write=False):
        g = grants.get(p, set()) if u == "mallory" else set()
        return bool(g & ol.WRITE_GRANTS) if write else bool(g)
    monkeypatch.setattr(ol, "_can", can)
    t = lambda n: {"namespace": "poldrix", "name": n}
    ev = {"eventType": "COMPLETE", "job": {"namespace": "notebook:shared/ws/x.ipynb"},
          "inputs": [t("olb.s.readable"), t("olc.s.secret"), {"namespace": "url", "name": "https://x/y"}],
          "outputs": [t("ola.s.out"), t("olb.s.viewer_only"), t("olc.s.none")]}
    run(ol.receive("spark", "mallory", ev))
    rows = db.q("select out_catalog, src from lineage_writes order by src")
    assert [(r["out_catalog"], r["src"]) for r in rows] == [("ola", "https://x/y"), ("ola", "olb.s.readable")]
    # capped: 25k x 25k inputs/outputs never become pairs
    db.x("delete from lineage_writes")
    big = {**ev, "inputs": [t(f"ola.s.i{i}") for i in range(25000)], "outputs": [t(f"ola.s.o{i}") for i in range(25000)]}
    run(ol.receive("spark", "mallory", big))
    n = db.q("select count(*) n from lineage_writes")[0]["n"]
    assert 0 < n <= ol.MAX_PAIRS
    # pipeline names: only the output workspace's own pipelines
    db.x("delete from lineage_writes")
    tr = {"eventType": "COMPLETE", "job": {"name": "pipeline:9002,sub-x,q1"},
          "inputs": [t("ola.s.a")], "outputs": [t("ola.s.b")]}
    run(ol.receive("trino", "", tr))
    run(ol.receive("trino", "", {**tr, "job": {"name": "pipeline:9001,sub-x,q2"}, "outputs": [t("ola.s.c")]}))
    vias = {r["out_table"]: (r["via_kind"], r["via"]) for r in db.q("select * from lineage_writes")}
    assert vias == {"b": ("sql", "a pipeline"), "c": ("pipeline", "9001")}


def test_stop_kernel_takes_only_a_listed_session(monkeypatch):
    """Monitor → Stop: the session id goes into a URL sent with Studio's hub token, so only a UUID
    the person's server lists is accepted ("../../hub/api/users/x" would reach the hub's admin API)."""
    import types
    from app import monitor as mon, services as svc
    sid = "0b5c3e2a-1111-4222-8333-944455556666"
    calls = []

    async def hub(method, path, **kw):
        if method == "POST":
            return types.SimpleNamespace(status_code=200, json=lambda: {"token": "tmp"})
        return types.SimpleNamespace(status_code=200, json=lambda: {"server": "http://nb/user/alice/"})
    monkeypatch.setattr(svc, "hub", hub)

    class Client:
        def __init__(self, **kw): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def get(self, url, headers=None):
            assert headers == {"Authorization": "token tmp"}       # never Studio's hub token
            calls.append(("GET", url))
            return types.SimpleNamespace(status_code=200, json=lambda: [{"id": sid}])
        async def delete(self, url, headers=None):
            calls.append(("DELETE", url))
            return types.SimpleNamespace(status_code=204)
    monkeypatch.setattr(mon.httpx, "AsyncClient", Client)
    alice = types.SimpleNamespace(username="alice", kind="user")
    for bad in ("../../../../hub/api/users/bob", "x", sid + "/../x", ""):
        with pytest.raises(svc.ApiError):
            run(mon.stop_kernel(alice, "alice", bad))
    assert calls == []
    assert run(mon.stop_kernel(alice, "alice", "0b5c3e2a-1111-4222-8333-000000000000")) == "none"   # not one of its sessions
    assert ("DELETE", f"http://nb/user/alice/api/sessions/{sid}") not in calls
    assert run(mon.stop_kernel(alice, "alice", sid)) == "stopped" and calls[-1] == ("DELETE", f"http://nb/user/alice/api/sessions/{sid}")
    with pytest.raises(svc.ApiError):
        run(mon.stop_kernel(alice, "bob", sid))                                   # someone else's


def test_governance_names_stay_in_their_table():
    from app import governance as g, services as svc
    assert g.fqn("lh", "dbo", "orders") == "lakehouses.lh.dbo.orders"
    for bad in (("lh", "s", "x/../lakehouses.other.s.t"), ("lh", "s", "a b"), ("lh", "", "t"), ("lh", "s", "t?x=1")):
        with pytest.raises(svc.ApiError):
            g.fqn(*bad)
    assert g._fqn_or_none("lh.s.t") == "lakehouses.lh.s.t" and g._fqn_or_none("lh.s.x/../y") is None


def test_tour_links_stay_on_site_or_https():
    from app import tours
    out = str(tours.safe_html('<a href="/w/1">ok</a> <a href="//evil.example/x">bad</a> <a href="/\\evil.example">bad</a>'))
    assert '<a href="/w/1">' in out and 'href="//evil' not in out and 'href="/\\' not in out


def test_upload_from_url_connects_to_the_checked_address(monkeypatch):
    """upload_file_from_url resolves once and connects to that address (no DNS rebinding to an
    internal service between the check and the connection)."""
    import socket
    from app import mcp_server as m
    answers = {"good.example": "93.184.216.34", "bad.example": "10.1.2.3"}
    monkeypatch.setattr(socket, "getaddrinfo",
                        lambda host, port, **kw: [(2, 1, 6, "", (answers[host], port))])
    target, headers, ext = run(m._resolve_public("https://good.example/data.csv"))
    assert str(target) == "https://93.184.216.34/data.csv"
    assert headers == {"Host": "good.example"} and ext == {"sni_hostname": "good.example"}
    t2, h2, e2 = run(m._resolve_public("http://good.example:8080/x"))
    assert str(t2) == "http://93.184.216.34:8080/x" and h2 == {"Host": "good.example:8080"} and e2 == {}
    for bad in ("http://bad.example/x", "ftp://good.example/x", "http://u:p@good.example/x"):
        with pytest.raises(m.ToolError):
            run(m._resolve_public(bad))


def test_access_denied_on_a_fresh_lakehouse_says_it_is_getting_ready():
    from app import db, services as svc
    db.x("delete from lakehouses where catalog in ('fresh_lh', 'old_lh')")
    db.x("insert into lakehouses values ('fresh_lh', 'p1', 'w1', 'fresh_lh', 'a', ?)", time.time() - 20)
    db.x("insert into lakehouses values ('old_lh', 'p1', 'w2', 'old_lh', 'a', ?)", time.time() - 3600)
    assert "getting ready" in svc.explain("Access Denied: Cannot access catalog fresh_lh")
    assert "getting ready" in svc.explain("Access Denied: Cannot select from table x", "fresh_lh")
    assert svc.explain("Access Denied: Cannot access catalog old_lh").endswith(svc.ACCESS_HINT)
    assert "getting ready" not in svc.explain("Access Denied: Cannot access catalog fresh_lhx")
    assert svc.explain("Syntax error") == "Syntax error"


def _load_poldrix_nb(monkeypatch, modname):
    import importlib.util, sys
    spec = importlib.util.spec_from_file_location(modname, repo_path("images/notebook/poldrix.py"))
    poldrix = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, modname, poldrix)
    spec.loader.exec_module(poldrix)
    return poldrix


def test_notebook_default_lakehouse(monkeypatch):
    """poldrix.py: the default lakehouse comes from a pipeline's env, else the notebook's metadata
    (Studio's or Fabric's), else the workspace's only lakehouse."""
    poldrix = _load_poldrix_nb(monkeypatch, "poldrix_nb3")
    monkeypatch.delenv("POLDRIX_DEFAULT_LAKEHOUSE", raising=False)
    monkeypatch.setattr(poldrix, "_notebook_path", lambda: "shared/sales/Load.ipynb")
    monkeypatch.setattr(poldrix, "_get", lambda url: [{"id": "p1", "name": "Sales", "folder": "sales"}])
    lhs = [{"lakehouse": "sales_lh", "project_id": "p1", "workspace": "Sales"},
           {"lakehouse": "other", "project_id": "p2", "workspace": "Other"}]
    monkeypatch.setattr(poldrix, "lakehouses", lambda: lhs)
    meta = {}
    monkeypatch.setattr(poldrix, "_notebook_metadata", lambda path: meta)
    assert poldrix.default_lakehouse() == ("sales_lh", "p1")                  # the workspace's only one
    meta.update({"dependencies": {"lakehouse": {"default_lakehouse_name": "fabric_lh"}}})
    assert poldrix.default_lakehouse() == ("fabric_lh", "p1")                 # Fabric's metadata
    meta.update({"poldrix": {"lakehouse": "studio_lh", "workspace": "Other"}})
    assert poldrix.default_lakehouse() == ("studio_lh", "Other")              # Studio's wins, its own workspace
    monkeypatch.setenv("POLDRIX_DEFAULT_LAKEHOUSE", "run_lh")
    assert poldrix.default_lakehouse() == ("run_lh", None)                    # a pipeline run says so
    monkeypatch.delenv("POLDRIX_DEFAULT_LAKEHOUSE")
    meta.clear(); lhs.append({"lakehouse": "second", "project_id": "p1", "workspace": "Sales"})
    assert poldrix.default_lakehouse() is None                                # two to choose from: none


def test_notebook_lh_and_spark_placeholders(monkeypatch):
    """`lh` / `spark` are ready at kernel start but attach nothing until used; display and
    completion probes don't trigger them; first use puts the real object in the namespace."""
    import sys, types
    poldrix = _load_poldrix_nb(monkeypatch, "poldrix_nb4")
    ns = {}
    ip = types.SimpleNamespace(user_ns=ns, register_magic_function=lambda *a, **kw: None,
                               find_line_magic=lambda n: None, set_custom_exc=lambda *a: None)
    monkeypatch.setitem(sys.modules, "IPython", types.SimpleNamespace(get_ipython=lambda: ip))
    attached = []

    class FakeLh:
        name = "sales_lh"
        def sql(self, q): return f"ran {q}"
    monkeypatch.setattr(poldrix, "default_lakehouse", lambda: ("sales_lh", "p1"))
    monkeypatch.setattr(poldrix, "lakehouse", lambda n, workspace=None: attached.append((n, workspace)) or FakeLh())
    poldrix.kernel_defaults()
    assert isinstance(ns["lh"], poldrix._Placeholder) and isinstance(ns["spark"], poldrix._Placeholder)
    assert "sales_lh" in repr(ns["lh"]) and attached == []
    for probe in ("_repr_html_", "_ipython_display_", "__wrapped__"):
        with pytest.raises(AttributeError):
            getattr(ns["lh"], probe)
    assert attached == []
    assert ns["lh"].sql("select 1") == "ran select 1"                       # first use attaches
    assert attached == [("sales_lh", "p1")] and isinstance(ns["lh"], FakeLh)
    calls = []
    def strict(n, workspace=None):
        calls.append(workspace)
        if workspace is not None:
            raise LookupError("not in that workspace")
        return FakeLh()
    monkeypatch.setattr(poldrix, "lakehouse", strict)
    assert poldrix._default_lh_object().name == "sales_lh" and calls == ["p1", None]   # hint off: by name
    ns["spark"] = "mine"; poldrix.kernel_defaults()                           # a cell's own value stays
    assert ns["spark"] == "mine"
    monkeypatch.setattr(poldrix, "default_lakehouse", lambda: None)
    ns.clear(); poldrix.kernel_defaults()
    with pytest.raises(LookupError, match="no default lakehouse"):
        ns["lh"].sql("x")


def test_notebook_run_now_and_recent_runs(monkeypatch):
    """Run now goes through one "Run: <notebook>" pipeline (made once); the notebook's runs are
    those of every pipeline that runs it, newest first."""
    p0 = _pipeline_with_identity()
    db.x("delete from pipelines where project_id='p' and name like 'Run: %'")
    launched = []

    async def launch(p, user):
        launched.append(p["name"]); return f"run-{len(launched)}"

    async def runs(pipeline_id, limit=20):
        return [{"id": f"r{pipeline_id}-{i}", "status": "SUCCESS", "start": 100.0 * pipeline_id + i,
                 "end": None, "trigger": "manual", "by": "alice"} for i in range(2)]
    monkeypatch.setattr(pl, "launch", launch)
    monkeypatch.setattr(pl, "runs", runs)
    p, rid = run(pl.run_notebook_now(USER, "p", "W", "Load.ipynb"))
    p2, rid2 = run(pl.run_notebook_now(USER, "p", "W", "Load.ipynb"))
    assert p["name"] == "Run: Load" and p2["id"] == p["id"] and (rid, rid2) == ("run-1", "run-2")
    assert len([x for x in pl.list_for("p") if x["name"] == "Run: Load"]) == 1
    sched = pl.create("p", "Load (scheduled)", [{"kind": "notebook", "notebook": "Load.ipynb"}], "0 6 * * *", USER)
    assert {x["id"] for x in pl.notebook_pipelines("p", "Load.ipynb")} == {p["id"], sched}
    assert p0["id"] not in {x["id"] for x in pl.notebook_pipelines("p", "Load.ipynb")}
    rs = run(pl.notebook_runs("p", "Load.ipynb"))
    assert [r["start"] for r in rs] == sorted((r["start"] for r in rs), reverse=True) and len(rs) == 4
    assert {r["pipeline_id"] for r in rs} == {p["id"], sched}


def test_spawn_status_reads_the_hub_progress(monkeypatch):
    import httpx
    from app import services as svc
    state = {"pending": "spawn", "ready": False}

    async def hub(method, path, **kw):
        return httpx.Response(200, json={"servers": {"": dict(state)}})
    body = ('data: {"progress": 0, "message": "Server requested"}\n\n'
            'data: {"progress": 50, "message": "Pulling image"}\n\n')

    def handler(req):
        assert req.url.path.endswith("/users/alice/server/progress")
        return httpx.Response(200, text=body, headers={"content-type": "text/event-stream"})
    real = httpx.AsyncClient
    monkeypatch.setattr(svc, "hub", hub)
    monkeypatch.setattr(svc.httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(handler)))
    st = run(svc.spawn_status("alice"))
    assert st == {"ready": False, "pending": "spawn", "message": "Pulling image", "progress": 50, "url": None}
    state.update(pending=None, ready=True)
    assert run(svc.spawn_status("alice"))["ready"] is True


def test_notebook_explorer_snippets():
    """What clicking a table or file in the notebook's lakehouse pane inserts."""
    from app import main as m
    t = m._table_snippets("sales_lh", "dbo", "orders")
    assert t["spark"] == 'df = spark.read.table("sales_lh.dbo.orders")\ndf.limit(100).toPandas()'
    assert t["sql"].startswith("%%sql\nSELECT * FROM sales_lh.dbo.orders")
    assert 'poldrix.lakehouse("sales_lh").sql("SELECT * FROM dbo.orders LIMIT 100")' == t["trino"]
    assert 'csv("Files/raw/a b.csv")' in m._file_snippet("sales_lh", "raw/a b.csv", default=True)
    assert 'spark.read.parquet("Files/x.parquet")' in m._file_snippet("lh", "x.parquet", default=True)
    att = m._file_snippet("other_lh", "raw/a.csv", default=False)         # attached: Spark's keys cover it
    assert 'csv("other_lh/Files/raw/a.csv")' in att
    other = m._file_snippet("other_lh", "raw/a.csv", default=False, attached=False)   # not attached: its own keys
    assert 'src = poldrix.lakehouse("other_lh")' in other and "pd.read_csv(src.fs.open(src.file_key(\"raw/a.csv\")))" in other
    weird = m._file_snippet("lh", 'x"; import os #.bin', default=True)     # names stay string literals
    assert 'lh.file_key("x\\"; import os #.bin")' in weird


def test_notebook_explorer_lists_only_readable_lakehouses(monkeypatch):
    from app import main as m, services as svc
    db.x("delete from lakehouses where catalog in ('nbx_a', 'nbx_b', 'nbx_c')")
    for c, p in (("nbx_a", "w1"), ("nbx_b", "w2"), ("nbx_c", "w3")):
        db.x("insert into lakehouses (catalog, project_id) values (?, ?)", c, p)

    async def workspaces(user):
        return [{"project-id": "w1", "project-name": "One"}, {"project-id": "w2", "project-name": "Two"}]
    monkeypatch.setattr(svc, "workspaces", workspaces)
    got = [l for l in run(m._nb_lakehouses(USER, "w1")) if l["name"].startswith("nbx_")]
    assert got == [{"name": "nbx_a", "workspace": "One", "here": True},
                   {"name": "nbx_b", "workspace": "Two", "here": False}]       # not w3's


def test_split_sql_scripts():
    """The SQL editor runs a script statement by statement: ; outside quotes and comments splits."""
    from app import services as svc
    from app.tours import warehouse
    assert svc.split_sql("SELECT 1;") == ["SELECT 1"]
    assert svc.split_sql("SELECT 1") == ["SELECT 1"]
    assert [q.splitlines()[-1] if q.startswith("--") else q.split()[0] for q in svc.split_sql(warehouse.TT)] == \
        ["UPDATE dbo.dimension_city SET salesterritory = 'Tour' WHERE city = 'Bazemore'", "WHERE city = 'Bazemore'",
         "UPDATE dbo.dimension_city SET salesterritory = 'Southeast' WHERE city = 'Bazemore'"]
    assert len(svc.split_sql(warehouse.TT)) == 3
    assert svc.split_sql("SELECT 'a;b', \"c;d\" -- x;y\n; /* p;q */ SELECT 2") == \
        ["SELECT 'a;b', \"c;d\" -- x;y", "/* p;q */ SELECT 2"]
    assert svc.split_sql("SELECT 'it''s; fine'; ;;  -- only a comment;\n") == ["SELECT 'it''s; fine'"]
    assert svc.split_sql("") == [] and svc.split_sql("-- nothing\n/* here */") == []


def test_pipeline_sql_steps_split_like_the_editor():
    """The pipelines' copy of split_sql (it can't import Studio) is the same code."""
    import ast
    root = REPO
    def src(path):
        tree = ast.parse((root / path).read_text())
        f = next(n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name == "split_sql")
        f.body = [b for b in f.body if not (isinstance(b, ast.Expr) and isinstance(b.value, ast.Constant))]   # docstrings
        return ast.dump(f)
    assert src("studio/app/services.py") == src("images/pipelines/poldrix_pipelines/__init__.py")


def test_notebook_parameters_from_the_tagged_cell():
    from app import main as m
    nb = {"cells": [
        {"cell_type": "code", "metadata": {}, "source": "x = 1"},
        {"cell_type": "code", "metadata": {"tags": ["parameters"]},
         "source": ['run_date = "2026-11-23"\n', "limit: int = 100\n", "rate = 0.5\n", "dry = False\n",
                    "names = ['a', 'b']\n", "nothing = None\n", "computed = len('x')\n", "a = b = 2\n"]}]}
    got = {p["name"]: (p["kind"], p["text"]) for p in m.notebook_parameters(nb)}
    assert got == {"run_date": ("str", "2026-11-23"), "limit": ("int", "100"), "rate": ("float", "0.5"),
                   "dry": ("bool", "false"), "names": ("list", '["a", "b"]'), "nothing": ("none", "null")}
    assert m.notebook_parameters({"cells": [{"cell_type": "code", "metadata": {}, "source": "x = 1"}]}) == []
    assert m._parameter_value("int", "250") == 250 and m._parameter_value("str", "42") == "42"
    assert m._parameter_value("bool", "true") is True and m._parameter_value("list", '["c"]') == ["c"]
    with pytest.raises(ApiError):
        m._parameter_value("int", "twelve")


def test_notebook_step_parameters_validated_and_bound_per_run(monkeypatch):
    assert pl.parameters_json({"run_date": "2026-11-23", "n": 3}) == '{"run_date": "2026-11-23", "n": 3}'
    assert pl.parameters_json('{"a": [1, "x"]}') == '{"a": [1, "x"]}' and pl.parameters_json({}) == ""
    for bad in ('{"1x": 1}', '[1, 2]', '{"a": {"nested": 1}}', "not json", {"bad name": 1}):
        with pytest.raises(ApiError):
            pl.parameters_json(bad)
    p0 = _pipeline_with_identity()
    db.x("delete from pipelines where project_id='p' and name like 'Run: %'")
    seen = []

    async def launch(p, user):
        seen.append(pl.launch_spec(p, "manual", "alice")); return "run-x"

    monkeypatch.setattr(pl, "launch", launch)
    p, _ = run(pl.run_notebook_now(USER, "p", "W", "Load.ipynb", {"limit": 5}))
    cfg = seen[-1]
    assert cfg["steps"][0]["parameters"] == '{"limit": 5}'
    bound = json.loads(db.q("select steps from run_nonces where nonce=?", cfg["nonce"])[0]["steps"])
    assert bound[0]["parameters"] == '{"limit": 5}'                      # what the run will execute
    assert "parameters" not in json.dumps(pl.get("p", p["id"])["steps"])   # the pipeline keeps none


def test_notebook_versions(monkeypatch):
    """Every save keeps a version; one person's autosaves minutes apart are one; unchanged content
    adds none; named versions are never pruned; delete and rename carry the history."""
    from app import nbversions as nv, objstore
    store = {}

    async def put(key, data, bucket=None): store[key] = bytes(data)
    async def get(key, bucket=None): return (store[key], "t") if key in store else None
    async def delete(key, bucket=None): store.pop(key, None)
    async def copy(src, dst, bucket=None): store[dst] = store[src]
    async def delete_prefix(prefix, bucket=None):
        for k in [k for k in store if k.startswith(prefix)]: store.pop(k)
    for n, f in dict(put=put, get=get, delete=delete, copy=copy, delete_prefix=delete_prefix).items():
        monkeypatch.setattr(objstore, n, f)
    clock = [1000.0]
    monkeypatch.setattr(nv.time, "time", lambda: clock[0])
    db.x("delete from nb_versions where project_id='pv'")
    run(nv.record("pv", "a.ipynb", b"v1", "alice"))
    clock[0] += 60; run(nv.record("pv", "a.ipynb", b"v2", "alice"))         # autosave: same version
    assert [v["size"] for v in nv.list_for("pv", "a.ipynb")] == [2] and run(nv.read("pv", "a.ipynb", nv.list_for("pv", "a.ipynb")[0]["id"])) == b"v2"
    clock[0] += 60; run(nv.record("pv", "a.ipynb", b"v3", "bob"))           # someone else: a new one
    clock[0] += 600; run(nv.record("pv", "a.ipynb", b"v4", "bob"))          # later: a new one
    assert run(nv.record("pv", "a.ipynb", b"v4", "bob")) is None             # unchanged: none
    run(nv.record("pv", "a.ipynb", b"v4", "bob", label="Release"))          # names the current one
    vs = nv.list_for("pv", "a.ipynb")
    assert [(v["by"], v["label"]) for v in vs] == [("bob", "Release"), ("bob", ""), ("alice", "")]
    assert run(nv.record("pv", "notes.txt", b"x", "bob")) is None            # notebooks only
    monkeypatch.setattr(nv, "KEEP", 1)
    clock[0] += 600; run(nv.record("pv", "a.ipynb", b"v5", "carol"))
    assert [v["label"] for v in nv.list_for("pv", "a.ipynb")] == ["", "Release"]   # named kept, old pruned
    run(nv.renamed("pv", "a.ipynb", "b.ipynb"))
    assert not nv.list_for("pv", "a.ipynb") and len(nv.list_for("pv", "b.ipynb")) == 2
    assert all(k.startswith("_studio/versions/pv/b.ipynb/") for k in store)
    run(nv.forget("pv", "b.ipynb"))
    assert not nv.list_for("pv", "b.ipynb") and not store
    from app import main as m
    assert m._nb_sources(json.dumps({"cells": [{"cell_type": "code", "source": ["x = 1\n", "y"]}]}).encode()) == \
        ["# ── cell 1 (code)", "x = 1", "y", ""]


def _notebookutils(monkeypatch):
    """images/notebook's Poldrix + notebookutils, importable here (the notebook image's PYTHONPATH)."""
    import importlib, sys
    nbdir = str(repo_path("images/notebook"))
    monkeypatch.syspath_prepend(nbdir)
    for m in [m for m in sys.modules if m == "poldrix" or m.startswith(("notebookutils", "mssparkutils"))]:
        monkeypatch.delitem(sys.modules, m)
    poldrix = importlib.import_module("poldrix")
    nu = importlib.import_module("notebookutils")
    return poldrix, nu


def test_notebookutils_fs_paths_and_files(monkeypatch, tmp_path):
    poldrix, nu = _notebookutils(monkeypatch)
    import fsspec
    mem = fsspec.filesystem("memory")
    mem.store.clear(); mem.pseudo_dirs.clear(); mem.pseudo_dirs.append("")

    class Lh:
        def __init__(self, name): self.name, self.fs = name, mem
        def file_key(self, rel=""): return f"/bucket/{self.name}/Files/{rel}".rstrip("/")
    asked = []
    monkeypatch.setattr(poldrix, "_resolved", lambda n: Lh("sales_lh"))
    monkeypatch.setattr(poldrix, "lakehouse", lambda n, workspace=None: asked.append((n, workspace)) or Lh(n))
    fs = nu.fs
    assert fs.put("Files/raw/a.csv", "id\n1\n") and fs.exists("Files/raw/a.csv")
    assert fs.head("/lakehouse/default/Files/raw/a.csv") == "id\n1\n"
    assert [f.name for f in fs.ls("Files/raw")] == ["a.csv"] and fs.ls("Files/raw")[0].path == "Files/raw/a.csv"
    with pytest.raises(FileExistsError):
        fs.put("Files/raw/a.csv", "x")
    fs.append("Files/raw/a.csv", "2\n")
    assert fs.head("Files/raw/a.csv") == "id\n1\n2\n"
    fs.cp("Files/raw/a.csv", "abfss://Sales@onelake.dfs.fabric.microsoft.com/other_lh.Lakehouse/Files/in/a.csv")
    assert ("other_lh", "Sales") in asked and mem.exists("/bucket/other_lh/Files/in/a.csv")
    fs.cp("Files/raw", f"file:{tmp_path}/copy", recurse=True)
    assert (tmp_path / "copy" / "a.csv").read_text() == "id\n1\n2\n"
    fs.mv("other_lh/Files/in/a.csv", "Files/moved.csv")
    assert fs.exists("Files/moved.csv") and not fs.exists("other_lh/Files/in/a.csv")
    with pytest.raises(IsADirectoryError):
        fs.rm("Files/raw")
    assert fs.rm("Files/raw", recurse=True) and not fs.exists("Files/raw/a.csv")
    for bad in ("Tables/dbo/x", "s3://bucket/x", "relative.csv"):
        with pytest.raises(ValueError):
            fs.ls(bad)
    with pytest.raises(NotImplementedError):
        fs.mount("abfss://x", "/mnt/x")


def test_notebookutils_notebook_run_exit_and_run_magic(monkeypatch):
    import types, sys
    poldrix, nu = _notebookutils(monkeypatch)
    child = [{"type": "markdown", "tags": [], "source": "# child"},
             {"type": "code", "tags": ["parameters"], "source": "limit = 1\nlabel = 'x'"},
             {"type": "code", "tags": [], "source": "total = limit * 10"},
             {"type": "code", "tags": [], "source": "notebookutils.notebook.exit(f'{label}:{total}')"},
             {"type": "code", "tags": [], "source": "raise RuntimeError('not reached')"}]
    monkeypatch.setattr(poldrix, "notebook_cells", lambda name, ws=None: child if name == "Child" else (_ for _ in ()).throw(FileNotFoundError(name)))
    assert nu.notebook.run("Child", 30, {"limit": 4, "label": "run"}) == "run:40"
    assert nu.notebook.run("Child") == "x:10"
    res = nu.notebook.runMultiple(["Child", "Missing"])
    assert res["Child"] == {"exitVal": "x:10", "exception": None} and "FileNotFoundError" in res["Missing"]["exception"]
    with pytest.raises(nu.notebook.NotebookExit) as e:
        nu.notebook.exit(42)
    assert e.value.value == "42"
    # %run: the child's cells in *this* namespace, parameters applied after its parameters cell
    ns, ran = {}, []

    class Res:
        def __init__(self, err=None): self.error_before_exec, self.error_in_exec = None, err

    def run_cell(src, store_history=False):
        ran.append(src)
        try:
            exec(src, ns)
            return Res()
        except Exception as ex:          # noqa: BLE001
            return Res(ex)
    magics = {}
    ip = types.SimpleNamespace(run_cell=run_cell, find_line_magic=lambda n: (lambda line: ("builtin", line)),
                               register_magic_function=lambda f, magic_kind, magic_name: magics.__setitem__(magic_name, f))
    monkeypatch.setitem(sys.modules, "IPython", types.SimpleNamespace(get_ipython=lambda: ip))
    ns["notebookutils"] = nu
    names = []
    monkeypatch.setattr(poldrix, "notebook_cells", lambda name, ws=None: names.append(name) or child)
    poldrix._register_run_magic()
    assert magics["run"]('1 - Load data {"limit": 2}') == "x:20" and names == ["1 - Load data"]
    assert ns["total"] == 20 and not any("not reached" in s for s in ran)
    assert magics["run"]("helpers.py") == ("builtin", "helpers.py")           # files: IPython's %run
    assert magics["run"]("-i script.py") == ("builtin", "-i script.py")


def test_notebook_snippets_are_valid_code():
    import ast
    from app import nbsnippets
    groups = nbsnippets.for_lakehouse("sales_lh")
    assert groups and all(items for _, items in groups)
    for group, items in groups:
        for title, code in items:
            assert "{lh}" not in code, title
            if code.startswith("%%"):
                continue                                         # a cell magic: its body is SQL
            py = "\n".join(l for l in code.splitlines() if not l.startswith("%"))
            ast.parse(py)                                        # (%run lines are IPython's)
    assert any("sales_lh.dbo.my_table" in c for _, items in groups for _, c in items)
    assert any("my_lakehouse" in c for _, items in nbsnippets.for_lakehouse(None) for _, c in items)


def test_wrangler_code_pandas_and_spark():
    """Data Wrangler steps become pandas / PySpark code; names and values stay literals."""
    from app import wrangler as w
    steps = [{"op": "drop_columns", "columns": ["tmp"]},
             {"op": "rename", "column": "Order ID", "to": "order_id"},
             {"op": "change_type", "column": "qty", "type": "int"},
             {"op": "filter", "column": "qty", "cmp": ">=", "value": "2"},
             {"op": "filter", "column": "city", "cmp": "contains", "value": 'a"; import os #'},
             {"op": "drop_duplicates", "columns": []},
             {"op": "fill_missing", "column": "note", "value": "n/a"},
             {"op": "sort", "column": "qty", "ascending": "false"},
             {"op": "text", "column": "city", "how": "strip"}]
    body = w.pandas_body(steps)
    compile(body, "preview", "exec")
    cell = w.code(steps, "pandas", "orders")
    compile(cell, "cell", "exec")
    assert cell.startswith("import pandas as pd") and "orders_clean = clean_data(orders.copy())" in cell
    spark = w.code(steps, "spark", "orders")
    compile(spark, "cell", "exec")
    assert 'df = df.withColumnRenamed("Order ID", "order_id")' in spark
    assert 'df = df.filter(F.col("qty") >= F.lit(2))' in spark and "df = df.dropDuplicates()" in spark
    evil = w.code([{"op": "drop_columns", "columns": ["x\nimport os; os.system('id')"]}], "pandas", "d")
    assert "\nimport os; os.system" not in evil            # a column name can't start a line of code
    compile(evil, "cell", "exec")
    import pytest
    with pytest.raises(Exception):
        w.code(steps, "pandas", "orders; import os")
    pd = pytest.importorskip("pandas")          # not in Studio's image: runs where pandas is
    df = pd.DataFrame({"tmp": [1, 2, 3], "Order ID": [1, 2, 2], "qty": ["3", "1", "5"],
                       'city': [' a"; import os #x ', "b", ' a"; import os # '], "note": [None, "x", None]})
    env = {"pd": pd, "df": df}
    exec(body, env)
    out = env["df"]
    assert list(out.columns) == ["order_id", "qty", "city", "note"]
    assert out["qty"].tolist() == [5, 3] and out["note"].tolist() == ["n/a", "n/a"]
    assert out["city"].tolist() == ['a"; import os #', 'a"; import os #x']


def test_notebook_kernel_modes_and_attached_lakehouses(monkeypatch):
    """Kernel choice (PySpark / Python / Spark SQL) and Files paths into attached lakehouses."""
    import sys, types
    poldrix = _load_poldrix_nb(monkeypatch, "poldrix_nb5")
    # Spark SQL kernel: a cell is SQL unless it starts with a magic or a shell line
    assert poldrix._sql_cells(["SELECT 1\n"]) == ["%%sql\n", "SELECT 1\n"]
    assert poldrix._sql_cells(["-- note\n", "SELECT 1\n"])[0] == "%%sql\n"
    assert poldrix._sql_cells(["%%pyspark\n", "x = 1\n"]) == ["%%pyspark\n", "x = 1\n"]
    assert poldrix._sql_cells(["!ls\n"]) == ["!ls\n"] and poldrix._sql_cells([]) == []
    # Python kernel: `spark` explains itself instead of starting
    ns = {}
    ip = types.SimpleNamespace(user_ns=ns, register_magic_function=lambda *a, **kw: None,
                               find_line_magic=lambda n: None, set_custom_exc=lambda *a: None,
                               input_transformers_cleanup=[])
    monkeypatch.setitem(sys.modules, "IPython", types.SimpleNamespace(get_ipython=lambda: ip))
    monkeypatch.setattr(poldrix, "default_lakehouse", lambda: ("sales_lh", "p1"))
    monkeypatch.setenv("POLDRIX_KERNEL_MODE", "python")
    poldrix.kernel_defaults()
    assert isinstance(ns["spark"], poldrix._NoSpark) and "Python kernel" in repr(ns["spark"])
    with pytest.raises(RuntimeError, match="PySpark"):
        ns["spark"].read
    monkeypatch.setenv("POLDRIX_KERNEL_MODE", "sql")
    ns.clear(); poldrix.kernel_defaults()
    assert poldrix._sql_cells in ip.input_transformers_cleanup and isinstance(ns["spark"], poldrix._Placeholder)
    # attached lakehouses: from the metadata (interactive) or the run's env (pipelines)
    monkeypatch.delenv("POLDRIX_DEFAULT_LAKEHOUSE", raising=False)
    monkeypatch.setattr(poldrix, "_notebook_path", lambda: "shared/sales/x.ipynb")
    monkeypatch.setattr(poldrix, "_notebook_metadata", lambda p: {"poldrix": {"lakehouse": "sales_lh", "lakehouses": [
        {"name": "raw_lh", "workspace": "Other"}, {"name": "sales_lh"}, "junk"]}})
    poldrix._meta_cache.clear()
    assert poldrix.attached_lakehouses() == [("sales_lh", "p1"), ("raw_lh", "Other")]
    monkeypatch.setenv("POLDRIX_DEFAULT_LAKEHOUSE", "sales_lh")
    monkeypatch.setenv("POLDRIX_ATTACHED_LAKEHOUSES", "raw_lh, other_lh")
    assert [n for n, _ in poldrix.attached_lakehouses()] == ["sales_lh", "raw_lh", "other_lh"]
    # Spark paths: "<lh>/Files/…" and abfss://…/<lh>.Lakehouse/Files/… of an attached lakehouse
    default = types.SimpleNamespace(name="sales_lh", files=lambda rel: f"s3a://b/p1/sales_lh/Files/{rel}")
    poldrix._attached_files.clear(); poldrix._attached_files["raw_lh"] = "s3a://b/p2/raw_lh/Files/"
    monkeypatch.setattr(poldrix, "_lakehouse_names", lambda: ["sales_lh", "raw_lh", "not_attached"])
    assert poldrix._other_files_path("raw_lh/Files/a//b.csv", default) == "s3a://b/p2/raw_lh/Files/a/b.csv"
    assert poldrix._other_files_path("abfss://ws@onelake.dfs.fabric.microsoft.com/raw_lh.Lakehouse/Files/x.csv",
                                   default) == "s3a://b/p2/raw_lh/Files/x.csv"
    assert poldrix._other_files_path("sales_lh/Files/x.csv", default) == "s3a://b/p1/sales_lh/Files/x.csv"
    assert poldrix._other_files_path("data/x.csv", default) is None and poldrix._other_files_path("Files/x", default) is None
    with pytest.raises(ValueError, match="isn't attached"):
        poldrix._other_files_path("not_attached/Files/x.csv", default)


def test_pipeline_notebook_env_kernel_and_lakehouses():
    """A pipeline run's kernel gets the notebook's default and attached lakehouses and its kernel."""
    import importlib.util, json, sys, types
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()
    import ast
    tree = ast.parse(src)
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_default_lakehouse_env")
    ns = {"json": json}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "env", "exec"), ns)
    env = ns["_default_lakehouse_env"]
    nb = {"metadata": {"kernelspec": {"name": "poldrix-sql"}, "poldrix": {"lakehouse": "a", "lakehouses": [{"name": "b"}, {"x": 1}]}}}
    assert env(json.dumps(nb).encode()) == {"POLDRIX_KERNEL_MODE": "sql", "POLDRIX_DEFAULT_LAKEHOUSE": "a",
                                            "POLDRIX_ATTACHED_LAKEHOUSES": "b"}
    assert env(json.dumps({"metadata": {"kernelspec": {"name": "python3"}}}).encode()) == {}
    assert env(b"not json") == {}


def test_notebook_conditional_write(monkeypatch):
    """If-Match: a save only lands on the content its writer read; otherwise Conflict (HTTP 412)."""
    from app import nbstore, objstore
    store = {}

    async def put(key, data, bucket=None): store[key] = bytes(data)
    async def get(key, bucket=None): return (store[key], "t") if key in store else None
    monkeypatch.setattr(objstore, "put", put); monkeypatch.setattr(objstore, "get", get)

    async def after(pid, name, data, by, nv): return {"name": name}
    monkeypatch.setattr(nbstore, "_after_write", after)
    run(nbstore.write("pc", "a.txt", b"one"))
    tag = nbstore.etag(b"one")
    run(nbstore.write("pc", "a.txt", b"two", if_match=f'"{tag}"'))          # read "one", saves "two"
    with pytest.raises(nbstore.Conflict):
        run(nbstore.write("pc", "a.txt", b"three", if_match=tag))            # still thinks it's "one"
    assert store[nbstore._key("pc", "a.txt")] == b"two"
    with pytest.raises(nbstore.Conflict):
        run(nbstore.write("pc", "gone.txt", b"x", if_match=tag))             # deleted meanwhile
    run(nbstore.write("pc", "a.txt", b"four", if_match="*"))                 # any existing content
    run(nbstore.write("pc", "a.txt", b"five"))                               # no If-Match: as before
    assert store[nbstore._key("pc", "a.txt")] == b"five"


def test_recent_tabs_that_lead_nowhere(monkeypatch):
    import asyncio
    from app import db, items, nbstore, services as svc
    from app.auth import User
    P, Q = "01a20000-0000-7000-8000-000000000001", "01a20000-0000-7000-8000-000000000002"
    U = User(sid="s", sub="u", username="ann", name="Ann", token="t")

    async def spaces(user):
        return [{"project-id": P}]

    async def files(pid):
        return [{"name": "a b.ipynb"}]
    monkeypatch.setattr(svc, "workspaces", spaces)
    monkeypatch.setattr(nbstore, "list_files", files)
    qid = db.x("insert into queries (project_id, name, sql) values (?,?,?)", P, "gone-test", "select 1")
    here = [f"/w/{P}/queries/{qid}", f"/w/{P}/nb/a%20b.ipynb", f"/w/{P}/environment", f"/w/{P}/ml/models/x", f"/w/{P}/eventstreams/s", f"/w/{P}/connections", "/status", f"/w/{P}"]
    lost = [f"/w/{P}/queries/{qid + 9999}", f"/w/{P}/nb/c.ipynb", f"/w/{P}/lh/never_there", f"/w/{Q}/queries/{qid}", f"/w/{P}/models/987654", f"/w/{P}/report/987654", f"/w/{P}/pipelines/987654"]
    assert asyncio.run(items.gone(U, [*here, *lost, 5, None])) == lost

    async def down(pid):
        raise OSError
    monkeypatch.setattr(nbstore, "list_files", down)
    assert asyncio.run(items.gone(U, [f"/w/{P}/nb/c.ipynb"])) == []
    db.x("delete from queries where id=?", qid)


def test_admin_starts_where_no_new_sign_in_is_needed():
    import re
    root = repo_path("studio/app")
    t = (root / "templates/base.html").read_text()
    status = re.findall(r"\('(/admin/[a-z-]+)', '([^']+)', \(", t[t.index("set tabs_status"):t.index("set tabs_config")])
    conf = re.findall(r"\('(/admin/[a-z-]+)', '([^']+)', \(", t[t.index("set tabs_config"):t.index("{% for url, label, prefixes in (tabs_config")])
    assert [x for _, x in status] == ["Status", "Runs", "Capacity", "Query insights", "Audit log"]     # (watching: Status)
    assert [x for _, x in conf] == ["People & Groups", "Workspaces", "Brands & Theme", "Gateway", "AI & Runtime", "Platform policy"]                        # (changing: Configuration)
    assert 'href="/admin/status">' in t and 'href="/admin/people">' in t
    srcs = [f.read_text().replace("@router.", "@app.") for f in [root / "main.py", *sorted((root / "web").glob("*.py"))]]   # (the routes, in main.py or a router)
    m = next(x for x in srcs if "@app.get(\"/admin/observatory\"" in x)
    o = m[m.index("@app.get(\"/admin/observatory\"") :][:2900]          # (a view, no step-up: it stays open on a screen)
    m = "\n".join(srcs)
    assert o.count("platform_status.require_admin(user)") == 4      # (the page, the machine, the graph, the stream)
    assert "require_admin(user)" in m[m.index('@app.get("/admin")'):][:400] and '@app.get("/admin/people"' in m
