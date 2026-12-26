"""CORE-02 unit + in-process integration tests:
1. Narrow private CIDR:port support & atomic allow-hosts.json in studio/app/gateway.py
2. Host firewall dynamic helper (deploy/host/poldrix-egress-helper.py): TTL clamping, deny-list, 32-IP & 1000-total caps, Unix socket
3. Synchronized DNS-intercepting proxy (images/dns-proxy/dns_proxy.py): RFC 1035 parser, CNAME chains, synchronized firewall open BEFORE DNS reply, cache fast-path
"""
import asyncio
import importlib.util
import ipaddress
import json
import socket
import struct
from pathlib import Path

import pytest

from app import connections as cn, db, gateway as g
from app.services import ApiError

run = asyncio.run
IP = ipaddress.ip_address


def _load_mod(name: str, rel: str):
    for root in (Path("/srv"), Path(__file__).resolve().parents[2]):
        p = root / rel
        if p.exists():
            spec = importlib.util.spec_from_file_location(name, p)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            return mod
    pytest.skip(f"{rel} not mounted")


@pytest.fixture
def gw(monkeypatch, tmp_path):
    db.init()
    g.init()
    db.x("delete from gateway")
    monkeypatch.setattr(g, "DIR", str(tmp_path))
    monkeypatch.setattr(g, "host_addrs", lambda: frozenset({IP("192.168.50.10")}))
    monkeypatch.setattr(cn, "_local_networks", lambda: [ipaddress.ip_network("172.20.0.0/16")])
    names = {
        "db.corp.local": ["10.20.4.15"],
        "api.corp.local": ["10.20.4.20"],
        "studio": ["172.20.0.3"],
    }
    monkeypatch.setattr(g, "_resolve", lambda h: [IP(a) for a in names.get(h, [h] if h[0].isdigit() else [])])
    return tmp_path


# ── 1. Narrow private CIDR:port & allow-hosts.json ────────────────────────

def test_gateway_narrow_private_cidr_add_match_and_rejections(gw):
    r = run(g.add("10.20.4.5/28", 5432, "RDS private subnet", "admin"))
    assert r == {"host": "10.20.4.0/28", "port": 5432, "addrs": ["10.20.4.0/28"]}

    # /32 normalizes to bare IPv4
    r32 = run(g.add("10.20.9.9/32", 443, "single", "admin"))
    assert r32["host"] == "10.20.9.9"

    # Matching IPs inside 10.20.4.0/28 are allowed; outside are rejected
    assert g.allowed("10.20.4.12", 5432, [IP("10.20.4.12")]) is True
    g.check("10.20.4.12", 5432, [IP("10.20.4.12")], "connections")
    assert g.allowed("10.20.4.99", 5432, [IP("10.20.4.99")]) is False
    assert g.allowed("10.20.4.12", 5433, [IP("10.20.4.12")]) is False

    # Broad CIDRs (< /24), public CIDRs, IPv6 CIDRs, and overlapping platform/host/loopback CIDRs are rejected
    for bad, msg in (
        ("10.20.0.0/23", "CIDR too broad"),
        ("10.0.0.0/8", "CIDR too broad"),
        ("8.8.8.0/28", "internet"),
        ("127.0.0.0/28", "overlaps"),
        ("169.254.1.0/28", "overlaps"),
        ("172.20.5.0/28", "overlaps"),       # overlaps Docker bridge 172.20.0.0/16
        ("192.168.50.0/28", "overlaps"),     # contains host IP 192.168.50.10
        ("fd00::/64", "IPv4"),
    ):
        with pytest.raises(ApiError, match=msg):
            run(g.add(bad, 5432, "", "admin"))


def test_gateway_writes_allow_hosts_json_for_dns_proxy(gw):
    run(g.add("db.corp.local", 5432, "pg", "admin"))
    run(g.add("db.corp.local", 5433, "pg-ro", "admin"))
    run(g.add("10.20.4.0/28", 443, "subnet", "admin"))

    allow_txt = (gw / "allow.txt").read_text()
    assert "10.20.4.15 5432" in allow_txt
    assert "10.20.4.0/28 443" in allow_txt

    hosts_data = json.loads((gw / "allow-hosts.json").read_text())
    assert hosts_data["version"] == 1
    assert hosts_data["hosts"] == {"db.corp.local": [5432, 5433]}
    assert hosts_data["cidrs"] == [{"cidr": "10.20.4.0/28", "port": 443}]


# ── 2. Host Egress Helper (deploy/host/poldrix-egress-helper.py) ──────────

def test_egress_helper_validation_clamping_and_caps():
    helper_mod = _load_mod("poldrix_egress_helper", "deploy/host/poldrix-egress-helper.py")
    opened = []

    class FakeBackend(helper_mod.FirewallBackend):
        def __init__(self):
            super().__init__(kind="nft")

        def ensure_table(self):
            pass

        def open_rule(self, ip, port, timeout):
            opened.append((ip, port, timeout))

    now = [1000.0]
    h = helper_mod.EgressHelper(
        backend=FakeBackend(),
        own_ips=frozenset({IP("192.168.50.10")}),
        bridge_nets=[ipaddress.IPv4Network("172.20.0.0/16")],
        clock=lambda: now[0],
    )

    # TTL clamping: 30s -> max(60, 600) = 600s; 5000s -> min(10000, 3600) = 3600s
    r1 = h.handle_request({"op": "open", "host": "db.corp.local", "ip": "10.20.4.15", "port": 5432, "ttl": 30})
    assert r1 == {"ok": True, "ip": "10.20.4.15", "port": 5432, "timeout": 600, "backend": "nft"}
    r2 = h.handle_request({"op": "open", "host": "db.corp.local", "ip": "10.20.4.16", "port": 5432, "ttl": 5000})
    assert r2["ok"] is True and r2["timeout"] == 3600

    # Defense-in-depth rejections
    for bad_req in (
        {"op": "delete", "host": "db.corp.local", "ip": "10.20.4.15", "port": 5432},
        {"op": "open", "host": "db.corp.local", "ip": "8.8.8.8", "port": 5432},           # public
        {"op": "open", "host": "db.corp.local", "ip": "127.0.0.1", "port": 5432},         # loopback
        {"op": "open", "host": "db.corp.local", "ip": "169.254.169.254", "port": 80},     # link-local IMDS
        {"op": "open", "host": "db.corp.local", "ip": "192.168.50.10", "port": 5432},     # host IP
        {"op": "open", "host": "db.corp.local", "ip": "172.20.0.5", "port": 5432},        # Docker bridge
        {"op": "open", "host": "db.corp.local", "ip": "10.20.4.15", "port": 0},           # bad port
    ):
        res = h.handle_request(bad_req)
        assert res["ok"] is False, f"should have rejected {bad_req}"

    # Per-host 32-IP cap enforced
    for i in range(30):
        res = h.handle_request({"op": "open", "host": "db.corp.local", "ip": f"10.20.5.{i + 1}", "port": 5432, "ttl": 60})
        assert res["ok"] is True
    over = h.handle_request({"op": "open", "host": "db.corp.local", "ip": "10.20.5.99", "port": 5432, "ttl": 60})
    assert over["ok"] is False and "per-host IP cap" in over["error"]

    # Advancing clock past TTL expires old entries cleanly
    now[0] += 4000
    after_exp = h.handle_request({"op": "open", "host": "db.corp.local", "ip": "10.20.5.99", "port": 5432, "ttl": 60})
    assert after_exp["ok"] is True

    # FirewallBackend nft and ipset command generation
    calls = []
    nft_be = helper_mod.FirewallBackend(kind="nft", runner=lambda *a, **kw: calls.append((a, kw)))
    nft_be.ensure_table()
    nft_be.open_rule("10.20.4.15", 5432, 600)
    assert calls[0][0][0] == ["nft", "-f", "-"] and "dyn_allow" in calls[0][1]["input"]
    assert "10.20.4.15 . 5432 timeout 600s" in calls[1][1]["input"]

    calls.clear()
    ipset_be = helper_mod.FirewallBackend(kind="ipset", runner=lambda *a, **kw: calls.append((a, kw)))
    ipset_be.ensure_table()
    ipset_be.open_rule("10.20.4.15", 5432, 600)
    assert calls[0][0][0][:3] == ["ipset", "create", "poldrix_dyn_allow"]
    assert calls[1][0][0][:4] == ["ipset", "add", "poldrix_dyn_allow", "10.20.4.15,tcp:5432"]


# ── 3. End-to-End Synchronized DNS Proxy + CNAME Chain + Unix Socket ──────

def _encode_name(name: str) -> bytes:
    return b"".join(bytes([len(p)]) + p.encode("ascii") for p in name.strip(".").split(".")) + b"\x00"


def _build_query(txid: int, qname: str) -> bytes:
    hdr = struct.pack("!HHHHHH", txid, 0x0100, 1, 0, 0, 0)
    return hdr + _encode_name(qname) + struct.pack("!HH", 1, 1)


def _build_cname_a_response(query: bytes, qname: str, cname_target: str, ips: list[tuple[str, int]]) -> bytes:
    txid = struct.unpack("!H", query[:2])[0]
    hdr = struct.pack("!HHHHHH", txid, 0x8180, 1, 1 + len(ips), 0, 0)
    qsec = _encode_name(qname) + struct.pack("!HH", 1, 1)
    cname_rdata = _encode_name(cname_target)
    ans = _encode_name(qname) + struct.pack("!HHIH", 5, 1, 30, len(cname_rdata)) + cname_rdata
    for ip_s, ttl in ips:
        ans += _encode_name(cname_target) + struct.pack("!HHIH", 1, 1, ttl, 4) + socket.inet_aton(ip_s)
    return hdr + qsec + ans


def test_dns_proxy_cname_chain_opens_firewall_before_reply_and_caches(tmp_path):
    helper_mod = _load_mod("poldrix_egress_helper_e2e", "deploy/host/poldrix-egress-helper.py")
    dns_mod = _load_mod("poldrix_dns_proxy_e2e", "images/dns-proxy/dns_proxy.py")

    opened: list[tuple[str, int, int]] = []

    class FakeBackend(helper_mod.FirewallBackend):
        def __init__(self):
            super().__init__(kind="nft")

        def ensure_table(self):
            pass

        def open_rule(self, ip, port, timeout):
            opened.append((ip, port, timeout))

    allow_path = tmp_path / "allow-hosts.json"
    allow_path.write_text(json.dumps({"version": 1, "hosts": {"db.corp.local": [5432]}, "cidrs": []}))
    sock_path = str(tmp_path / "gw.sock")

    async def _scenario():
        # 1. Start host helper over real Unix socket
        helper = helper_mod.EgressHelper(
            backend=FakeBackend(),
            own_ips=frozenset({IP("192.168.50.10")}),
            bridge_nets=[ipaddress.IPv4Network("172.20.0.0/16")],
        )
        helper_srv = await helper_mod.serve_unix(helper, sock_path)

        # 2. Start mock rotating upstream UDP DNS server (returns CNAME -> rotating private IPv4)
        current_ip = ["10.20.4.15"]

        class MockUpstream(asyncio.DatagramProtocol):
            def connection_made(self, transport):
                self.transport = transport

            def datagram_received(self, data, addr):
                qn = dns_mod.parse_dns_question(data)
                if qn == "db.corp.local":
                    resp = _build_cname_a_response(data, qn, "rds-blue.internal", [(current_ip[0], 30)])
                elif qn == "evil.corp.local":
                    resp = _build_cname_a_response(data, qn, "rebind.internal", [("127.0.0.1", 30)])
                else:
                    resp = _build_cname_a_response(data, qn, "other.internal", [("10.99.99.99", 30)])
                self.transport.sendto(resp, addr)

        loop = asyncio.get_running_loop()
        up_tr, _ = await loop.create_datagram_endpoint(MockUpstream, local_addr=("127.0.0.1", 0))
        up_port = up_tr.get_extra_info("sockname")[1]

        # 3. Start Poldrix DNS proxy pointing at mock upstream + real Unix socket helper
        proxy = dns_mod.DnsProxy(
            allowlist=dns_mod.AllowlistStore(str(allow_path)),
            helper_sock=sock_path,
            upstream_host="127.0.0.1",
            upstream_port=up_port,
        )
        px_tr, _ = await dns_mod.start_udp_proxy(proxy, "127.0.0.1", 0)
        px_port = px_tr.get_extra_info("sockname")[1]

        try:
            # First query: CNAME -> 10.20.4.15 MUST open firewall BEFORE DNS reply arrives!
            r1 = await dns_mod.forward_udp(_build_query(1, "db.corp.local"), "127.0.0.1", px_port)
            qn1, ans1 = dns_mod.parse_dns_answers(r1)
            assert qn1 == "db.corp.local" and ans1 == [("10.20.4.15", 30)]
            assert opened == [("10.20.4.15", 5432, 600)]
            assert proxy.helper_calls == 1

            # Second query for same IP hits warm cache (0 extra helper calls!)
            await dns_mod.forward_udp(_build_query(2, "db.corp.local"), "127.0.0.1", px_port)
            assert proxy.helper_calls == 1

            # Live IP failover to 10.20.4.99: firewall opens new IP immediately before DNS reply arrives!
            current_ip[0] = "10.20.4.99"
            r3 = await dns_mod.forward_udp(_build_query(3, "db.corp.local"), "127.0.0.1", px_port)
            _, ans3 = dns_mod.parse_dns_answers(r3)
            assert ans3 == [("10.20.4.99", 30)]
            assert opened == [("10.20.4.15", 5432, 600), ("10.20.4.99", 5432, 600)]
            assert proxy.helper_calls == 2

            # Non-allowlisted hostname never touches host firewall
            await dns_mod.forward_udp(_build_query(4, "unlisted.corp.local"), "127.0.0.1", px_port)
            assert proxy.helper_calls == 2

            # Poisoned allowlisted hostname resolving to loopback is rejected by host helper
            allow_path.write_text(json.dumps({"version": 1, "hosts": {"db.corp.local": [5432], "evil.corp.local": [5432]}, "cidrs": []}))
            await dns_mod.forward_udp(_build_query(5, "evil.corp.local"), "127.0.0.1", px_port)
            assert len(opened) == 2

            # Malformed & oversized Unix socket requests return structured errors cleanly
            r, w = await asyncio.open_unix_connection(sock_path)
            try:
                w.write(b"{not-json\n")
                await w.drain()
                assert json.loads((await r.readline()).decode())["ok"] is False
                w.write(b"x" * 5000 + b"\n")
                await w.drain()
                assert "too large" in json.loads((await r.readline()).decode())["error"]
            finally:
                w.close()
        finally:
            px_tr.close()
            up_tr.close()
            helper_srv.close()
            await helper_srv.wait_closed()

    run(_scenario())

    # Edge cases for RFC 1035 parser, pointer compression, AllowlistStore missing file, and clamp_ttl
    assert dns_mod.parse_dns_question(b"\x00\x01") is None
    assert dns_mod.parse_dns_answers(b"\x00\x01") == (None, [])
    # Compressed pointer in answer section: C0 0C points back to QNAME at offset 12
    q = _build_query(7, "db.corp.local")
    comp_resp = (
        struct.pack("!HHHHHH", 7, 0x8180, 1, 1, 0, 0)
        + q[12:]
        + b"\xc0\x0c" + struct.pack("!HHIH", 1, 1, 60, 4) + socket.inet_aton("10.20.4.55")
    )
    assert dns_mod.parse_dns_answers(comp_resp) == ("db.corp.local", [("10.20.4.55", 60)])
    assert dns_mod.AllowlistStore(str(tmp_path / "missing.json")).ports_for("db.corp.local") == []
    assert helper_mod.clamp_ttl("bad") == 600
    assert helper_mod.FirewallBackend(kind="noop").kind == "noop"
