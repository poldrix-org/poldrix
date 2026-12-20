"""An API connection used from code (connections.request; poldrix.connection(name).request/get/post): Studio adds the stored
credentials, sends the request only to the connection's own address under its base path, follows no redirect, masks the
credentials in what comes back and in errors; contributors and the workspace's own connections only, as .query(); audited."""
import asyncio
import base64
import http.server
import json
import threading

import pytest

from app import audit, connections as cn, crypto, db, nbstore, recycle
from app.auth import User
from app.services import ApiError, Forbidden
from support import repo_path

U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run
PW = "rpc-Pa55word/+&x"


class _Echo(http.server.BaseHTTPRequestHandler):
    """Answers with what it got (as some APIs do), a redirect for /go, a JSON-RPC answer for POST /."""
    def _answer(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n).decode() if n else ""
        if self.path.startswith("/v1/go"):
            self.send_response(302)
            self.send_header("Location", f"https://elsewhere.example/?k={PW}")
            self.end_headers()
            return
        if self.path.startswith("/big"):
            out = b"x" * 5000
        elif self.command == "POST" and self.path == "/" and body:
            rpc = json.loads(body)
            ok = self.headers.get("Authorization") == "Basic " + base64.b64encode(f"rpcuser:{PW}".encode()).decode()
            self.send_response(200 if ok else 401)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"result": 840000 if ok else None, "id": rpc["id"]}).encode())
            return
        else:
            out = json.dumps({"path": self.path, "headers": dict(self.headers), "body": body}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("X-Seen", self.headers.get("Authorization") or "")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)
    do_GET = do_POST = do_PUT = do_DELETE = _answer

    def log_message(self, *a):
        pass


@pytest.fixture
def server(monkeypatch):
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Echo)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    monkeypatch.setenv("POLDRIX_CONNECTION_ALLOW_HOSTS", "127.0.0.1")     # (the test API on loopback, as the platform's test hosts)
    yield srv.server_address[1]
    srv.shutdown()


def _rest(port, auth="basic:rpcuser", base="", pw=PW, kind="rest"):
    return {"name": "erp-rpc", "kind": kind, "host": "127.0.0.1", "port": port, "database": base, "username": auth,
            "password": pw, "options": json.dumps({"plain": True})}


def test_basic_auth_json_rpc(server):
    out = cn.request_sync(_rest(server), "post", "/", body={"jsonrpc": "1.0", "id": 7, "method": "getblockcount", "params": []})
    assert out["status"] == 200 and json.loads(out["text"]) == {"result": 840000, "id": 7}
    bad = cn.request_sync(_rest(server, pw="wrong-password"), "POST", "/", body={"jsonrpc": "1.0", "id": 1, "method": "x", "params": []})
    assert bad["status"] == 401                                     # (the API's own answer, whatever its status)


def test_credentials_never_come_back(server):
    token = base64.b64encode(f"rpcuser:{PW}".encode()).decode()
    out = cn.request_sync(_rest(server, base="/v1"), "GET", "/echo?a=1", params={"b": [2, 3], "c": None, "d": True})
    seen = json.loads(out["text"])
    assert seen["path"] == "/v1/echo?a=1&b=2&b=3&d=true" and seen["headers"]["Host"] == f"127.0.0.1:{server}"
    assert seen["headers"]["Authorization"] == "Basic ***" and out["headers"]["x-seen"] == "Basic ***"
    assert PW not in out["text"] and token not in json.dumps(out)
    assert cn._mask(b'{"echo": "rpc-Pa55word\\/+&x"}', cn._masks([PW])) == b'{"echo": "***"}'     # (PHP's JSON escapes /)
    q = cn.request_sync(_rest(server, auth="query:api_key", base="/v1"), "GET", "/echo")
    assert json.loads(q["text"])["path"] == "/v1/echo?api_key=***"
    s = cn.request_sync(_rest(server, auth="", kind="secret", base="/ignored"), "GET", "/echo", auth="header:X-Api-Key")
    assert json.loads(s["text"])["path"] == "/echo" and json.loads(s["text"])["headers"]["X-Api-Key"] == "***"
    r = cn.request_sync(_rest(server, base="/v1"), "GET", "/go")
    assert r["status"] == 302 and PW not in r["headers"]["location"] and "elsewhere" in r["headers"]["location"]   # (not followed)


def test_only_under_the_connections_address():
    c = _rest(8332, base="/api")
    for bad in ("http://evil.example/x", "//evil.example/x", "/a/../../b", "/a/%2e%2e/b", "/a\\b", "/a b", "/a#x", "/a/./b"):
        with pytest.raises(ApiError, match="path"):
            cn._http_target(c, bad, None)
    assert cn._http_target(c, "", None) == "/api" and cn._http_target(c, "items/1", [["x", "1"]]) == "/api/items/1?x=1"
    with pytest.raises(ApiError, match="params"):
        cn._http_target(c, "/x", "a=1")


def test_auth_is_the_connections_and_headers_stay_ours():
    with pytest.raises(ApiError, match="saved with the connection"):
        cn._http_auth(_rest(1), "bearer")
    assert cn._http_auth(_rest(1, kind="secret", auth=""), None)[0] == {"Authorization": f"Bearer {PW}"}
    for bad in ("none", "weird"):
        with pytest.raises(ApiError, match="auth"):
            cn._http_auth(_rest(1, kind="secret", auth=""), bad)
    with pytest.raises(ApiError, match="HTTP itself"):
        cn._http_auth(_rest(1, kind="secret", auth=""), "header:Host")
    h, _, _ = cn._http_auth(_rest(1), None)
    for name in ("Host", "authorization", "Transfer-Encoding", "Bad Name"):
        with pytest.raises(ApiError, match="headers"):
            cn._http_headers({name: "x"}, h)
    with pytest.raises(ApiError, match="headers"):
        cn._http_headers({"X-A": "a\r\nInjected: 1"}, h)
    assert cn._http_headers({"Content-Type": "text/xml", "X-Trace": 1}, h) == {"Content-Type": "text/xml", "X-Trace": "1"}


def test_kinds_methods_and_limits(server, monkeypatch):
    with pytest.raises(ApiError, match="Only REST API and secret"):
        cn.request_sync({**_rest(server), "kind": "postgres"}, "GET")
    with pytest.raises(ApiError, match="method"):
        cn.request_sync(_rest(server), "TRACE")
    with pytest.raises(ApiError, match="not both"):
        cn.request_sync(_rest(server), "POST", body={}, data=b"x")
    monkeypatch.setattr(cn, "MAX_HTTP_ANSWER", 1000)
    with pytest.raises(ApiError, match="answer over"):
        cn.request_sync(_rest(server), "GET", "/big")
    monkeypatch.setattr(cn, "MAX_HTTP_BODY", 10)
    with pytest.raises(ApiError, match="request body"):
        cn.request_sync(_rest(server), "POST", data=b"x" * 11)


def test_errors_say_what_without_the_url(monkeypatch, server):
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    closed = s.getsockname()[1]
    s.close()
    with pytest.raises(ApiError) as e:
        cn.request_sync(_rest(closed, auth="query:key"), "GET", "/x")
    assert "refused" in str(e.value) and PW not in str(e.value) and "/x" not in str(e.value)
    with pytest.raises(ApiError, match="secure connection"):                     # (HTTPS unless saved with Plain HTTP)
        cn.request_sync({**_rest(server), "options": ""}, "GET", "/x")
    monkeypatch.delenv("POLDRIX_CONNECTION_ALLOW_HOSTS")
    with pytest.raises(ApiError, match="platform's own"):                       # (the gateway's rules, as for queries)
        cn.request_sync(_rest(server), "GET", "/x")


@pytest.fixture
def st(monkeypatch):
    db.init()
    cn.init()
    recycle.init()
    for t in ("connections", "connection_shares"):
        db.x(f"delete from {t}")
    db.x("insert into connections values (?,?,?,?,?,?,?,?,?,?,?)", "w1", "erp-rpc", "rest", "127.0.0.1", 1, "", "basic:rpcuser",
         crypto.seal(PW), json.dumps({"plain": True}), "ann", 0.0)
    db.x("insert into connections values (?,?,?,?,?,?,?,?,?,?,?)", "w2", "shared-api", "rest", "127.0.0.1", 1, "", "bearer",
         crypto.seal(PW), "", "ann", 0.0)
    db.x("insert into connection_shares values (?,?,?,?,?)", "w2", "shared-api", "w1", "ann", 0.0)
    seen = {"audit": [], "role": (True, True), "sent": []}
    monkeypatch.setattr(audit, "record", lambda who, sub, via, action, pid="", target="", ok=True, detail=None, **k:
                        seen["audit"].append((action, pid, target, detail or {})))

    async def access(user, pid):
        return seen["role"]
    monkeypatch.setattr(nbstore, "access", access)

    def sync(c, method, path, params, headers, body, data, timeout, auth):
        seen["sent"].append((c["name"], c["password"], method, path))
        return {"status": 200, "reason": "OK", "headers": {}, "text": "{}"}
    monkeypatch.setattr(cn, "request_sync", sync)
    return seen


def test_contributors_and_own_connections_only_audited(st):
    out = run(cn.request(U, "w1", "erp-rpc", "POST", "/", body={"jsonrpc": "1.0", "id": 1, "method": "getblock", "params": ["h"]}))
    assert out["status"] == 200 and st["sent"] == [("erp-rpc", PW, "POST", "/")]
    assert st["audit"][-1] == ("Called a connection's API", "w1", "erp-rpc", {"request": "POST /", "rpc": "getblock", "outcome": "ok", "status": 200})
    with pytest.raises(ApiError, match="shared with this workspace"):           # (as .query(): a shared one is for Copy steps)
        run(cn.request(U, "w1", "shared-api", "GET", "/x?token=1"))
    assert len(st["audit"]) == 1                                                  # (refused before anything is sent, as .query())
    st["role"] = (True, False)
    with pytest.raises(Forbidden, match="Contributors"):
        run(cn.request(U, "w1", "erp-rpc", "GET"))
    assert len(st["sent"]) == 1


def test_the_endpoint(st):
    from fastapi.testclient import TestClient
    from app import api
    from app.main import app
    app.dependency_overrides[api.bearer_user] = lambda: U
    try:
        c = TestClient(app)
        r = c.post("/api/v1/connections/w1/erp-rpc/request", json={"method": "POST", "path": "/", "json": None, "timeout": 30})
        assert r.status_code == 200 and r.json()["status"] == 200 and st["sent"][-1] == ("erp-rpc", PW, "POST", "/")
        assert c.post("/api/v1/connections/w1/nope/request", json={}).status_code == 400
        assert c.post("/api/v1/connections/w1/erp-rpc/request", json={"data_base64": "%%"}).status_code == 400
    finally:
        app.dependency_overrides.clear()


def test_the_notebook_client(monkeypatch):
    import importlib
    root = repo_path("images/notebook")
    monkeypatch.syspath_prepend(str(root))
    import poldrix
    poldrix = importlib.reload(poldrix)
    monkeypatch.setattr(poldrix, "token", lambda *a, **k: "tok")
    sent = []

    class R:
        status_code = 200

        def json(self):
            return {"status": 500, "reason": "Internal Server Error", "headers": {"Content-Type": "application/json"},
                    "text": json.dumps({"result": None, "error": {"code": -8, "message": "Block height out of range"}})}

    def post(url, json=None, headers=None, timeout=None):
        sent.append((url, json, timeout))
        return R()
    monkeypatch.setattr(poldrix.requests, "post", post)
    node = poldrix.Connection("erp-rpc", "w1")
    r = node.post("/", json={"method": "getblockhash", "params": [10**9]}, timeout=20)
    assert sent[0][0].endswith("/api/v1/connections/w1/erp-rpc/request") and sent[0][2] == 80
    assert sent[0][1]["json"] == {"method": "getblockhash", "params": [10**9]} and "data" not in sent[0][1]
    assert r.status_code == 500 and not r.ok and r.json()["error"]["code"] == -8 and r.headers["content-type"] == "application/json"
    with pytest.raises(poldrix.requests.HTTPError, match="500 Internal Server Error from erp-rpc"):
        r.raise_for_status()
    node.get("/x", data=b"\x00\x01")
    assert "json" not in sent[1][1] and sent[1][1]["data_base64"] == "AAE=" and sent[1][1]["method"] == "GET"
