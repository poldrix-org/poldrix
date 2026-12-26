#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Poldrix Synchronized DNS-Intercepting Proxy (CORE-02, Cilium toFQDNs model).

Runs unprivileged (`cap_drop: [ALL]`, read-only rootfs, zero CAP_NET_ADMIN).
Intercepts UDP DNS queries from notebook/pipeline containers, forwards to upstream DNS,
follows CNAME chains back to the originally queried allowlisted hostname from
`/gateway/allow-hosts.json`, and asks the host firewall helper over a Unix socket to open
each private IPv4:port BEFORE returning the DNS answer to the client.
"""
from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import socket
import struct
import time
from pathlib import Path
from typing import Any

ALLOW_HOSTS_PATH = os.environ.get("POLDRIX_ALLOW_HOSTS", "/gateway/allow-hosts.json")
HELPER_SOCK_PATH = os.environ.get("POLDRIX_EGRESS_SOCK", "/run/poldrix-egress/gw.sock")
UPSTREAM_DNS = os.environ.get("POLDRIX_UPSTREAM_DNS", "1.1.1.1")
UPSTREAM_PORT = int(os.environ.get("POLDRIX_UPSTREAM_DNS_PORT", "53"))
LISTEN_HOST = os.environ.get("POLDRIX_DNS_LISTEN", "0.0.0.0")
LISTEN_PORT = int(os.environ.get("POLDRIX_DNS_PORT", "5353"))
CACHE_RENEW_MARGIN = 60     # renew dynamic firewall rule when < 60s left in local cache


def _read_name(pkt: bytes, offset: int) -> tuple[str, int]:
    """Decode an RFC 1035 domain name with compression-pointer support."""
    labels: list[str] = []
    jumped = False
    end_offset = offset
    seen_ptrs: set[int] = set()
    while offset < len(pkt):
        length = pkt[offset]
        if length == 0:
            if not jumped:
                end_offset = offset + 1
            break
        if (length & 0xC0) == 0xC0:
            if offset + 1 >= len(pkt):
                raise ValueError("truncated DNS pointer")
            ptr = ((length & 0x3F) << 8) | pkt[offset + 1]
            if ptr in seen_ptrs or ptr >= len(pkt):
                raise ValueError("invalid DNS pointer loop")
            seen_ptrs.add(ptr)
            if not jumped:
                end_offset = offset + 2
                jumped = True
            offset = ptr
            continue
        offset += 1
        if offset + length > len(pkt):
            raise ValueError("truncated DNS label")
        labels.append(pkt[offset:offset + length].decode("ascii", errors="replace").lower())
        offset += length
    return ".".join(labels).rstrip("."), end_offset


def parse_dns_question(pkt: bytes) -> str | None:
    """Return the lowercased QNAME of the first question in a DNS packet, or None."""
    if len(pkt) < 12:
        return None
    qdcount = struct.unpack("!H", pkt[4:6])[0]
    if qdcount < 1:
        return None
    try:
        qname, _ = _read_name(pkt, 12)
        return qname or None
    except ValueError:
        return None


def parse_dns_answers(pkt: bytes) -> tuple[str | None, list[tuple[str, int]]]:
    """Parse a DNS response packet.

    Returns `(qname, [(ipv4_str, ttl), ...])` for all IPv4 A records reachable from `qname`
    directly or via any CNAME chain in the answer section.
    """
    if len(pkt) < 12:
        return None, []
    qdcount, ancount = struct.unpack("!HH", pkt[4:8])
    if qdcount < 1:
        return None, []
    try:
        qname, off = _read_name(pkt, 12)
        if off + 4 > len(pkt):
            return None, []
        off += 4
        # Skip any extra questions
        for _ in range(qdcount - 1):
            _, off = _read_name(pkt, off)
            off += 4
    except ValueError:
        return None, []

    cnames: dict[str, str] = {}
    a_records: list[tuple[str, str, int]] = []
    for _ in range(ancount):
        if off >= len(pkt):
            break
        try:
            rname, off = _read_name(pkt, off)
        except ValueError:
            break
        if off + 10 > len(pkt):
            break
        rtype, rclass, ttl, rdlen = struct.unpack("!HHIH", pkt[off:off + 10])
        off += 10
        if off + rdlen > len(pkt):
            break
        rdata_off = off
        off += rdlen
        if rclass != 1:
            continue
        if rtype == 5:      # CNAME
            try:
                target, _ = _read_name(pkt, rdata_off)
                if rname and target:
                    cnames[rname] = target
            except ValueError:
                continue
        elif rtype == 1 and rdlen == 4:     # A (IPv4)
            ip_s = socket.inet_ntoa(pkt[rdata_off:rdata_off + 4])
            a_records.append((rname, ip_s, ttl))

    # Walk CNAME chain starting at qname to find every owner name that belongs to this query
    chain_names: set[str] = {qname}
    cur = qname
    for _ in range(16):
        nxt = cnames.get(cur)
        if not nxt or nxt in chain_names:
            break
        chain_names.add(nxt)
        cur = nxt

    matched = [(ip_s, ttl) for owner, ip_s, ttl in a_records if owner in chain_names]
    return qname, matched


class AllowlistStore:
    """Watches allow-hosts.json on (mtime_ns, size) change and returns allowlisted ports for a hostname."""

    def __init__(self, path: str = ALLOW_HOSTS_PATH):
        self.path = path
        self._sig: tuple[int, int] | None = None
        self._hosts: dict[str, list[int]] = {}

    def ports_for(self, hostname: str) -> list[int]:
        p = Path(self.path)
        try:
            st = p.stat()
            sig = (st.st_mtime_ns, st.st_size)
            if sig != self._sig:
                data = json.loads(p.read_text(encoding="utf-8"))
                raw = data.get("hosts") or {}
                self._hosts = {
                    str(k).strip().lower().rstrip("."): [int(port) for port in v]
                    for k, v in raw.items()
                }
                self._sig = sig
        except OSError:
            self._sig = None
            self._hosts = {}
        return self._hosts.get(hostname.strip().lower().rstrip("."), [])


async def open_via_unix_socket(sock_path: str, host: str, ip: str, port: int, ttl: int, timeout: float = 2.0) -> dict[str, Any]:
    reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(sock_path), timeout=timeout)
    try:
        msg = json.dumps({"op": "open", "host": host, "ip": ip, "port": port, "ttl": ttl}) + "\n"
        writer.write(msg.encode("utf-8"))
        await writer.drain()
        raw = await asyncio.wait_for(reader.readline(), timeout=timeout)
        return json.loads(raw.decode("utf-8")) if raw else {"ok": False, "error": "empty helper reply"}
    finally:
        writer.close()


class _UpstreamUDPProtocol(asyncio.DatagramProtocol):
    def __init__(self, fut: asyncio.Future[bytes]):
        self.fut = fut

    def datagram_received(self, data: bytes, addr: Any) -> None:
        if not self.fut.done():
            self.fut.set_result(data)

    def error_received(self, exc: Exception) -> None:
        if not self.fut.done():
            self.fut.set_exception(exc)


async def forward_udp(query: bytes, upstream_host: str, upstream_port: int, timeout: float = 3.0) -> bytes:
    loop = asyncio.get_running_loop()
    fut: asyncio.Future[bytes] = loop.create_future()
    transport, _ = await loop.create_datagram_endpoint(
        lambda: _UpstreamUDPProtocol(fut),
        remote_addr=(upstream_host, upstream_port),
    )
    try:
        transport.sendto(query)
        return await asyncio.wait_for(fut, timeout=timeout)
    finally:
        transport.close()


class DnsProxy:
    """Intercepts DNS replies, opens private allowlisted IPs via host helper BEFORE returning reply."""

    def __init__(
        self,
        allowlist: AllowlistStore,
        helper_sock: str = HELPER_SOCK_PATH,
        upstream_host: str = UPSTREAM_DNS,
        upstream_port: int = UPSTREAM_PORT,
        clock=time.time,
    ):
        self.allowlist = allowlist
        self.helper_sock = helper_sock
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.clock = clock
        self.warm_cache: dict[tuple[str, int], float] = {}      # (ip, port) -> expires_at
        self.helper_calls = 0

    async def process_query(self, query: bytes) -> bytes:
        resp = await forward_udp(query, self.upstream_host, self.upstream_port)
        qname, answers = parse_dns_answers(resp)
        if not qname or not answers:
            return resp
        ports = self.allowlist.ports_for(qname)
        if not ports:
            return resp
        now = self.clock()
        for ip_s, ttl in answers:
            try:
                ip_obj = ipaddress.IPv4Address(ip_s)
            except ValueError:
                continue
            if ip_obj.is_global:
                continue
            for port in ports:
                exp = self.warm_cache.get((ip_s, port), 0.0)
                if exp - now > CACHE_RENEW_MARGIN:
                    continue
                reply = await open_via_unix_socket(self.helper_sock, qname, ip_s, port, ttl)
                self.helper_calls += 1
                if reply.get("ok"):
                    self.warm_cache[(ip_s, port)] = now + int(reply.get("timeout") or 600)
        return resp


class _ProxyUDPProtocol(asyncio.DatagramProtocol):
    def __init__(self, proxy: DnsProxy):
        self.proxy = proxy
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: Any) -> None:
        asyncio.create_task(self._handle(data, addr))

    async def _handle(self, data: bytes, addr: Any) -> None:
        try:
            resp = await self.proxy.process_query(data)
            if self.transport is not None:
                self.transport.sendto(resp, addr)
        except Exception as exc:
            print(f"poldrix-dns: query error: {exc!r}", flush=True)


async def start_udp_proxy(proxy: DnsProxy, host: str = LISTEN_HOST, port: int = LISTEN_PORT):
    loop = asyncio.get_running_loop()
    return await loop.create_datagram_endpoint(lambda: _ProxyUDPProtocol(proxy), local_addr=(host, port))


async def main() -> None:
    proxy = DnsProxy(AllowlistStore(ALLOW_HOSTS_PATH))
    transport, _ = await start_udp_proxy(proxy, LISTEN_HOST, LISTEN_PORT)
    print(f"poldrix-dns: listening udp://{LISTEN_HOST}:{LISTEN_PORT} -> {UPSTREAM_DNS}:{UPSTREAM_PORT}", flush=True)
    try:
        await asyncio.Future()
    finally:
        transport.close()


if __name__ == "__main__":
    asyncio.run(main())
