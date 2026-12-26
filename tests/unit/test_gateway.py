"""The gateway (gateway.py): private servers a platform admin allows, the file the host firewall reads, who uses it."""
import asyncio
import ipaddress
import os

import pytest

from app import connections as cn, db, gateway as g
from app.services import ApiError

run = asyncio.run
IP = ipaddress.ip_address


@pytest.fixture
def gw(monkeypatch, tmp_path):
    db.init(); g.init()
    db.x("delete from gateway")
    monkeypatch.setattr(g, "DIR", str(tmp_path))
    monkeypatch.setattr(cn, "_local_networks", lambda: [ipaddress.ip_network("172.20.0.0/16")])
    names = {"nas.home": ["192.168.1.20"], "db.home": ["10.0.0.7"], "example.org": ["93.184.216.34"],
             "studio": ["172.20.0.3"], "both.home": ["192.168.1.30", "8.8.8.8"], "loop.home": ["127.0.0.1"]}
    monkeypatch.setattr(g, "_resolve", lambda h: [IP(a) for a in names.get(h, [h] if h[0].isdigit() else [])])
    return tmp_path


def test_entries_are_private_servers_only(gw):
    r = run(g.add("NAS.home.", "9000", "the NAS's S3", "ann"))
    assert r == {"host": "nas.home", "port": 9000, "addrs": ["192.168.1.20"]}
    for host, port, says in [("example.org", 443, "internet"), ("studio", 80, "platform itself"), ("loop.home", 80, "platform itself"),
                             ("127.0.0.1", 5432, "platform itself"), ("nowhere.home", 80, "resolve"), ("nas.home", 0, "Port"),
                             ("nas.home", "x", "Port"), ("bad host", 1, "Host"), ("nas.home", 70000, "Port")]:
        with pytest.raises(ApiError, match=says):
            run(g.add(host, port, "", "ann"))
    r = run(g.add("both.home", 22, "", "ann"))
    assert r["addrs"] == ["192.168.1.30"]                     # only the private address goes to the firewall


def test_the_firewall_file_follows_the_entries(gw):
    run(g.add("nas.home", 9000, "", "ann"))
    run(g.add("db.home", 5432, "", "ann"))
    assert open(gw / "allow.txt").read() == "10.0.0.7 5432\n192.168.1.20 9000\n"
    t = os.path.getmtime(gw / "allow.txt")
    assert g.write() is False and os.path.getmtime(gw / "allow.txt") == t     # unchanged: not rewritten (the host re-applies on change)
    assert g.entries()[0]["applied"] is None                    # no word from the host yet
    (gw / "applied.txt").write_text("10.0.0.7 5432 open\n192.168.1.20 9000 the server itself\n")
    e = {x["host"]: x for x in g.entries()}
    assert e["db.home"]["applied"] == {"10.0.0.7": "open"} and e["nas.home"]["applied"] == {"192.168.1.20": "the server itself"}
    assert g.remove("db.home", 5432) and not g.remove("db.home", 5432)
    assert open(gw / "allow.txt").read() == "192.168.1.20 9000\n"


def test_allowed_by_name_or_by_address(gw):
    run(g.add("nas.home", 9000, "", "ann"))
    assert g.allowed("nas.home", 9000) and g.allowed("NAS.home", "9000")
    assert g.allowed("192.168.1.20", 9000)                      # the same server by its address
    assert not g.allowed("nas.home", 9001) and not g.allowed("db.home", 9000)
    g.check("nas.home", 9000, [IP("192.168.1.20")])
    g.check("example.org", 443, [IP("93.184.216.34")])          # the internet needs no entry
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        g.check("db.home", 5432, [IP("10.0.0.7")])
    with pytest.raises(ApiError, match="platform's own"):
        g.check("nas.home", 9000, [IP("172.20.0.9")])            # a name that now points inside the platform


def test_names_are_resolved_again(gw, monkeypatch):
    t = [10_000.0]
    monkeypatch.setattr(g.time, "time", lambda: t[0])
    run(g.add("nas.home", 9000, "", "ann"))
    # IP migrates / rotates: both old (in 30-min grace window) and new are open
    t[0] += 60
    monkeypatch.setattr(g, "_resolve", lambda h: [IP("192.168.1.99")])
    assert run(g.refresh()) == 1
    assert open(gw / "allow.txt").read() == "192.168.1.20 9000\n192.168.1.99 9000\n"
    # After grace window expires, old IP drops automatically and only new IP remains
    t[0] += g.GRACE_SECONDS + 1
    assert run(g.refresh()) == 1
    assert open(gw / "allow.txt").read() == "192.168.1.99 9000\n"
    # Transient DNS failure: kept as it was
    monkeypatch.setattr(g, "_resolve", lambda h: [])
    assert run(g.refresh()) == 0 and g.entries()[0]["addrs"] == ["192.168.1.99"]
    # Poisoned to point inside the platform: cleared immediately (no grace window!)
    monkeypatch.setattr(g, "_resolve", lambda h: [IP("172.20.0.5")])
    run(g.refresh())
    assert open(gw / "allow.txt").read() == ""


def test_instant_on_demand_failover_and_rotating_pool(gw, monkeypatch):
    t = [20_000.0]
    monkeypatch.setattr(g.time, "time", lambda: t[0])
    run(g.add("nas.home", 9000, "", "ann"))
    # Registered hostname resolves to a brand-new private IP on first request -> opened immediately
    t[0] += 5
    g.check("nas.home", 9000, [IP("192.168.1.88")], "connections")
    assert open(gw / "allow.txt").read() == "192.168.1.20 9000\n192.168.1.88 9000\n"
    # Rotating DNS returns a third IP -> pool accumulates cleanly
    t[0] += 5
    g.check("nas.home", 9000, [IP("192.168.1.89")], "connections")
    assert g.entries()[0]["addrs"] == ["192.168.1.20", "192.168.1.88", "192.168.1.89"]
    # Unregistered raw IP literal or unregistered hostname is STILL refused
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        g.check("192.168.1.77", 9000, [IP("192.168.1.77")], "connections")
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        g.check("other.home", 9000, [IP("192.168.1.77")], "connections")
    # Platform-own address on registered hostname is STILL refused (never added!)
    with pytest.raises(ApiError, match="platform's own"):
        g.check("nas.home", 9000, [IP("172.20.0.9")], "connections")
    assert "172.20.0.9" not in open(gw / "allow.txt").read()
    # Cap at MAX_ADDRS_PER_ENTRY (keeps most recently seen IPs)
    for i in range(40):
        t[0] += 1
        g.check("nas.home", 9000, [IP(f"192.168.50.{i + 1}")], "connections")
    assert len(g.entries()[0]["addrs"]) == g.MAX_ADDRS_PER_ENTRY
    assert "192.168.50.40" in g.entries()[0]["addrs"]
    assert "192.168.1.20" not in g.entries()[0]["addrs"]


def test_bucket_shortcuts_on_the_lan(gw, monkeypatch):
    from app import shortcuts
    monkeypatch.setattr("socket.getaddrinfo", lambda h, *a, **k: [(0, 0, 0, "", ("192.168.1.20", 0))])
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        shortcuts._check_remote_reachable("nas.home", 9000)
    run(g.add("nas.home", 9000, "", "ann"))
    monkeypatch.setenv("SEAWEED_REMOTE_ALLOW_PRIVATE", "false")
    with pytest.raises(ApiError, match="SEAWEED_REMOTE_ALLOW_PRIVATE"):
        shortcuts._check_remote_reachable("nas.home", 9000)     # the storage servers' own guard is still on
    monkeypatch.setenv("SEAWEED_REMOTE_ALLOW_PRIVATE", "true")
    shortcuts._check_remote_reachable("nas.home", 9000)


def test_git_and_webhooks_on_the_lan(gw, monkeypatch):
    from app import gitcmd, mcp_server
    monkeypatch.setattr("socket.getaddrinfo", lambda h, p, **k: [(0, 0, 0, "", ("192.168.1.20", p))])
    with pytest.raises(ApiError, match="Configuration → Gateway"):
        run(gitcmd.reach("https://nas.home/team/repo.git", "u", "t"))
    with pytest.raises(Exception, match="only public"):
        run(mcp_server._resolve_public("https://nas.home/hook"))
    run(g.add("nas.home", 443, "", "ann"))
    assert ("http.curloptResolve", "nas.home:443:192.168.1.20") in run(gitcmd.reach("https://nas.home/team/repo.git", "u", "t"))
    target, headers, _ = run(mcp_server._resolve_public("https://nas.home/hook", gateway_ok=True))
    assert target.host == "192.168.1.20" and headers == {"Host": "nas.home"}
    with pytest.raises(Exception, match="only public"):
        run(mcp_server._resolve_public("https://nas.home/hook"))  # uploads from a URL stay public-only
    with pytest.raises(ApiError, match="https://"):
        gitcmd.check_url("http://nas.home/team/repo.git")          # port 80 isn't allowed
    run(g.add("nas.home", 80, "", "ann"))
    gitcmd.check_url("http://nas.home/team/repo.git")


def test_ipv6_and_mapped_addresses(gw, monkeypatch):
    for host in ("::ffff:172.20.0.3", "[::ffff:127.0.0.1]"):
        with pytest.raises(ApiError, match="platform itself"):
            run(g.add(host, 80, "", "ann"))
    with pytest.raises(ApiError, match="IPv4"):
        run(g.add("fd00::5", 80, "", "ann"))
    with pytest.raises(ApiError, match="platform's own"):
        g.check("x.example", 80, [IP("::ffff:172.20.0.3")])
    assert run(g.add("::ffff:192.168.1.20", 9000, "", "ann"))["host"] == "192.168.1.20"
    assert not g.allowed("nas6.home", 9000, [IP("fd00::20")])


def test_a_name_that_moved_waits_for_the_firewall(gw, monkeypatch):
    run(g.add("nas.home", 9000, "", "ann"))
    assert not g.allowed("nas.home", 9000, [IP("192.168.1.77")])        # not what the firewall opened
    assert g.allowed("nas.home", 9000, [IP("192.168.1.20")])
    assert g.remove("NAS.home.", 9000) and not g.entries()             # the same name as add() writes it


def test_connection_tests_use_the_checked_address(gw, monkeypatch):
    seen = {}
    monkeypatch.setattr("socket.getaddrinfo", lambda h, *a, **k: [(0, 0, 0, "", ("192.168.1.20", 0))])
    run(g.add("nas.home", 5432, "", "ann"))
    assert cn.check_host("nas.home", 5432) == "192.168.1.20"
    import psycopg

    class Conn:
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def execute(self, q): pass
    monkeypatch.setattr(psycopg, "connect", lambda **k: seen.update(k) or Conn())
    cn._test("postgres", "nas.home", 5432, "d", "u", "p", "", "192.168.1.20")
    assert seen["host"] == "nas.home" and seen["hostaddr"] == "192.168.1.20"
