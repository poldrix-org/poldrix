"""Studio's outbound calls for people: a plain-http bucket is mounted at the checked address, downloads and
webhooks can't fill Studio's memory or go through a proxy, the host's own addresses count as the platform's, webhook URLs stay
out of logs, the S3 connection test connects where it checked, the test hosts and the SQL databases' server aren't a way past
the checks, a stored AI key never goes to another server, and a shared connection isn't pointed elsewhere by a contributor."""
import asyncio
import ipaddress
import json

import httpx
import pytest

from app import connections as cn, crypto, db, gateway as g, mcp_server as m, notify
from app.auth import User
from app.services import ApiError

run = asyncio.run
U = User(sid="", sub="u", username="ann", name="", token="t")
PUBLIC = "93.184.216.34"
REAL_CLIENT = httpx.AsyncClient


@pytest.fixture
def net(monkeypatch, tmp_path):
    """Names: x.example → a public address; host.txt lists the host's own addresses (none unless a test writes it)."""
    db.init(); g.init()
    db.x("delete from gateway")
    monkeypatch.setattr(g, "DIR", str(tmp_path))
    monkeypatch.setattr(cn, "_local_networks", lambda: [ipaddress.ip_network("172.20.0.0/16")])
    names = {"x.example": PUBLIC, "host.example": "34.120.5.7", "sqldb": "172.20.0.5", "poldrix-test-pg": "172.20.0.9"}

    def gai(h, *a, **k):
        if h not in names and not h[0].isdigit():
            import socket
            raise socket.gaierror("unknown")
        return [(2, 1, 6, "", (names.get(h, h), (a[0] if a else 0) or 0))]
    monkeypatch.setattr("socket.getaddrinfo", gai)
    monkeypatch.delenv("POLDRIX_CONNECTION_ALLOW_HOSTS", raising=False)
    return names, tmp_path


# ── plain-http buckets ──────────────────────────────────────────────────
def test_plain_http_bucket_on_a_public_name_is_mounted_at_the_checked_address(net, monkeypatch):
    from app import lakefiles, shortcuts
    weed = []

    async def free(*a):
        return None

    async def w(cmd):
        weed.append(cmd)
        return ""
    monkeypatch.setattr(shortcuts, "_check_free", free)
    monkeypatch.setattr(shortcuts, "_weed", w)
    monkeypatch.setattr(shortcuts, "_record", lambda *a, **k: None)
    monkeypatch.setattr(lakefiles, "lakehouse_prefix", lambda pid, cat: f"/buckets/lake/{cat}")
    monkeypatch.setattr(cn, "get", lambda pid, name, with_secret=False: {"kind": "s3", "host": "x.example", "port": 9000, "username": "AK",
                                                                         "password": "SK", "database": "", "options": json.dumps({"http": True})})
    run(shortcuts.create_files_external(U, "p", "lh", "ext", "bucket-conn", "data"))
    assert f"-s3.endpoint=http://{PUBLIC}:9000" in weed[0] and "x.example" not in weed[0]
    monkeypatch.setattr(cn, "get", lambda pid, name, with_secret=False: {"kind": "s3", "host": "x.example", "port": 443, "username": "AK",
                                                                         "password": "SK", "database": "", "options": ""})
    weed.clear()
    run(shortcuts.create_files_external(U, "p", "lh", "ext2", "bucket-conn", "data"))
    assert "-s3.endpoint=https://x.example:443" in weed[0]         # (https keeps the name: its certificate is checked)


# ── downloads and webhooks ─────────────────────────────────────────────────
class Net:
    def get_extra_info(self, k):
        return (PUBLIC, 443)


def _client(monkeypatch, module, handler, made):
    real = REAL_CLIENT

    def make(**kw):
        made.append(kw)
        return real(transport=httpx.MockTransport(handler), **kw)
    monkeypatch.setattr(module.httpx, "AsyncClient", make)


def test_a_compressed_download_is_refused_before_anything_is_unpacked(net, monkeypatch):
    made = []

    def handler(req):
        assert req.headers["accept-encoding"] == "identity"
        r = httpx.Response(200, headers={"content-encoding": "zstd", "content-length": "40"},
                           stream=httpx.ByteStream(b"\x28\xb5\x2f\xfd" + b"\0" * 36))
        r.extensions["network_stream"] = Net()
        return r
    _client(monkeypatch, m, handler, made)

    async def go():
        return [c async for c in m._download("https://x.example/f.csv", {"bytes": 0})]
    with pytest.raises(Exception, match="compressed"):
        run(go())
    assert made and made[0]["trust_env"] is False                  # (no proxy from the environment)


def test_a_download_ends_at_its_deadline(net, monkeypatch):
    def handler(req):
        r = httpx.Response(200, stream=httpx.ByteStream(b"x" * 100))
        r.extensions["network_stream"] = Net()
        return r
    _client(monkeypatch, m, handler, [])

    async def go():
        return [c async for c in m._download("https://x.example/f.csv", {"bytes": 0, "deadline": 0})]
    with pytest.raises(Exception, match="more than"):
        run(go())


def test_a_webhook_answer_is_read_only_a_little_and_within_a_deadline(net, monkeypatch):
    made, sent = [], []

    class Endless(httpx.AsyncByteStream):
        async def __aiter__(self):
            while True:
                sent.append(1)
                yield b"y" * 65536

    def handler(req):
        assert req.headers["accept-encoding"] == "identity"
        return httpx.Response(200, headers={"content-encoding": "gzip"}, stream=Endless())
    _client(monkeypatch, notify, handler, made)
    msg = {"title": "t", "text": "x", "link": "l", "ok": False}
    assert run(notify._post("https://x.example/hook/SECRET", msg, {})) == 200
    assert len(sent) <= 2 and made[0]["trust_env"] is False

    class Slow(httpx.AsyncByteStream):
        async def __aiter__(self):
            while True:
                await asyncio.sleep(0.05)
                yield b"z"
    _client(monkeypatch, notify, lambda req: httpx.Response(200, stream=Slow()), [])
    monkeypatch.setattr(notify, "WEBHOOK_DEADLINE", 0.3)
    with pytest.raises(asyncio.TimeoutError):
        run(notify._post("https://x.example/hook/SECRET", msg, {}))


# ── the host's own addresses ────────────────────────────────────────────
def test_the_hosts_own_public_address_is_the_platforms(net):
    names, gw = net
    assert cn.check_host("host.example", 22) == "34.120.5.7"       # (no word from the host firewall: as before)
    (gw / "host.txt").write_text("192.168.1.5\n34.120.5.7\nnot an address\n")
    with pytest.raises(ApiError, match="platform's own"):
        cn.check_host("host.example", 22)
    with pytest.raises(Exception, match="platform's own"):
        run(m._resolve_public("http://34.120.5.7:9100/metrics"))
    assert not m._public_peer("34.120.5.7") and m._public_peer(PUBLIC)
    assert cn.check_host("x.example", 443) == PUBLIC


# ── webhook URLs in logs ────────────────────────────────────────────────
def test_webhook_logs_show_the_host_only():
    url = "https://hooks.slack.com/services/T000/B000/SECRETTOKEN?k=QUERYSECRET"
    assert notify.shown(url) == "https://hooks.slack.com"
    e = httpx.ConnectError(f"failed for {url} (/services/T000/B000/SECRETTOKEN)")
    t = notify.error_text(e, url)
    assert "SECRETTOKEN" not in t and "QUERYSECRET" not in t and "failed" in t


# ── the S3 connection test ──────────────────────────────────────────────
def test_the_s3_test_connects_to_the_checked_address(monkeypatch):
    import urllib3
    pools = []

    class Resp:
        status, headers = 200, {"content-type": "application/xml"}

        def read(self, n, decode_content=True):
            return (b'<?xml version="1.0"?><ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    b"<Owner><ID>o</ID></Owner><Buckets></Buckets></ListAllMyBucketsResult>")

        def release_conn(self):
            pass

    class Pool:
        def __init__(self, host, port, **kw):
            pools.append((host, port, kw.get("server_hostname"), kw))

        def urlopen(self, method, url, headers=None, **kw):
            pools.append(("request", method, url, headers.get("Host"), kw.get("redirect")))
            return Resp()

        def close(self):
            pass
    monkeypatch.setattr(urllib3, "HTTPSConnectionPool", Pool)
    monkeypatch.setattr(urllib3, "HTTPConnectionPool", Pool)
    cn._test("s3", "x.example", 443, "", "AKIDEXAMPLE", "secretkey", "", addr=PUBLIC)
    assert pools[0][:3] == (PUBLIC, 443, "x.example") and pools[0][3]["assert_hostname"] == "x.example"
    assert pools[1][0] == "request" and pools[1][3] == "x.example:443" and pools[1][4] is False
    pools.clear()
    cn._test("s3", "x.example", 9000, "", "AKIDEXAMPLE", "secretkey", json.dumps({"http": True}), addr=PUBLIC)
    assert pools[0][:2] == (PUBLIC, 9000) and pools[1][3] == "x.example:9000"


# ── what skips the checks ───────────────────────────────────────────────
def test_the_sql_databases_server_and_test_names_dont_skip_the_checks(net, monkeypatch):
    names, _ = net
    with pytest.raises(ApiError, match="platform's own"):
        cn.check_host("sqldb", 5432)                                # (a person's connection to it: refused)
    assert cn.check_host("sqldb", 5432, internal=True) is None      # (Studio's own, for a SQL database's mirror)
    with pytest.raises(ApiError):
        cn.check_host("poldrix-test-pg", 5432)                      # (not a test site: a test helper's name is any name)
    assert cn.allow_hosts() == []
    monkeypatch.setattr(cn.config, "TEST_SITE", True)
    assert cn.check_host("poldrix-test-pg", 5432) is None           # (a test site: a test helper on Studio's own network)
    names["poldrix-test-pg"] = "192.168.1.9"                        # (the name answered by the LAN's DNS instead)
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        cn.check_host("poldrix-test-pg", 5432)
    assert cn.allow_hosts() == list(cn.TEST_HOSTS) and "sqldb" not in cn.allow_hosts()
    monkeypatch.setenv("POLDRIX_CONNECTION_ALLOW_HOSTS", "db.lab")
    assert cn.is_test_host("db.lab") and not cn.is_test_host("poldrix-test-pg")


# ── AI keys ─────────────────────────────────────────────────────────────
def test_a_stored_ai_key_is_never_sent_to_a_new_server():
    from app import aiconfig
    db.init(); aiconfig.init()
    mid = aiconfig.save(None, {"provider": "ollama", "name": "Local", "model": "m", "base_url": "http://ollama:11434", "api_key": "k"}, "ann")
    aiconfig.save(mid, {"provider": "ollama", "name": "Local 2", "model": "m", "base_url": "http://ollama:11434/"}, "ann")
    assert aiconfig.model(mid, with_key=True)["api_key"] == "k"     # (the same server: the key stays)
    with pytest.raises(ValueError, match="give the API key again"):
        aiconfig.save(mid, {"provider": "ollama", "name": "Local", "model": "m", "base_url": "http://evil.example"}, "ann")
    assert aiconfig.model(mid, with_key=True)["base_url"] == "http://ollama:11434"
    aiconfig.save(mid, {"provider": "ollama", "name": "Local", "model": "m", "base_url": "http://other:11434", "api_key": "k2"}, "ann")
    assert aiconfig.model(mid, with_key=True)["api_key"] == "k2"
    aiconfig.save(mid, {"provider": "ollama", "name": "Local", "model": "m", "base_url": "http://third:11434", "clear_key": True}, "ann")
    assert aiconfig.model(mid, with_key=True)["api_key"] == ""
    aiconfig.delete(mid)


# ── repointing a shared connection ──────────────────────────────────────
def test_a_contributor_cant_point_a_shared_connection_elsewhere(monkeypatch):
    from app import services as svc
    db.init(); cn.init()
    for t in ("connections", "connection_shares"):
        db.x(f"delete from {t}")
    admin = {"on": False}

    async def require(user, pid, act, what):
        if act == "read_grants" and not admin["on"]:
            raise ApiError(f"Only workspace admins can {what}.")
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(cn, "check_host", lambda host, port=0, internal=False: PUBLIC)
    save = lambda host, pw="pw-12345678", user="reader": run(cn.save("A", "postgres", "erp", host, 5432, "erp", user, pw, U, test=False))  # noqa: E731
    save("erp.example.com")
    save("other.example.com")                                       # (nobody else uses it yet: a contributor may)
    db.x("insert into connection_shares (owner_pid, name, to_pid, shared_by, shared_at) values ('A', 'erp', 'B', 'boss', 0)")
    save("other.example.com", pw="new-password-1")                   # (a new password for the same login: fine)
    with pytest.raises(ApiError, match="Only workspace admins"):
        save("evil.example.com")
    with pytest.raises(ApiError, match="Only workspace admins"):
        save("other.example.com", user="admin")
    assert cn.get("A", "erp")["host"] == "other.example.com"
    admin["on"] = True
    save("evil.example.com")
    assert cn.get("A", "erp")["host"] == "evil.example.com"
    db.x("delete from connections"); db.x("delete from connection_shares")
