"""The gateway takes a narrow private range (address/24 to /32) with a port, besides servers by name or address."""
import asyncio
import ipaddress

import pytest

from app import connections as cn, db, gateway as g
from app.services import ApiError

run = asyncio.run
IP = ipaddress.ip_address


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
