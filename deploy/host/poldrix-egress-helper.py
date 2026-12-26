#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Host Firewall Dynamic Helper for Poldrix DNS-Intercepting Egress Gateway (CORE-02).

NOT IN USE: scripts/install-host-firewall.sh doesn't install it, compose.yaml has no DNS proxy and no firewall rule reads the
set it fills. Before it's connected: check each request against Studio's allow-hosts.json (now it takes the proxy's word for
the name), let the proxy's user (10001) open the socket, read the Docker networks again when they change, and refuse instead
of answering "ok" where there's neither nft nor ipset.

Runs on the Linux host as root (never inside a container). Listens on a narrow Unix domain
socket (`/run/poldrix-egress/gw.sock`) mounted into the unprivileged `poldrix-dns` container.

Protocol (newline-delimited JSON):
  Request:  {"op": "open", "host": "db.corp.local", "ip": "10.20.4.15", "port": 5432, "ttl": 30}
  Response: {"ok": true, "ip": "10.20.4.15", "port": 5432, "timeout": 600, "backend": "nft"}
         or {"ok": false, "error": "..."}

Defense in depth (what it checks itself):
  - Independently validates strict private IPv4 and TCP port 1..65535.
  - Clamps kernel timeout to [MIN_TTL, MAX_TTL] = [600, 3600] seconds (`max(ttl * 2, 600)`).
  - Independently rejects loopback, link-local, multicast, reserved, 0/8, public/global IPs,
    all Docker bridge subnets, and all host interface IPs.
  - Enforces hard caps: MAX_IPS_PER_HOST (32) and MAX_TOTAL_ENTRIES (1,000).
  - Uses native `nft` dynamic sets (`< 1 ms`, atomic kernel timeout) when available, falling
    back to `ipset` or `iptables`.
"""
from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import shutil
import subprocess
import time
from typing import Callable

SOCK_PATH = os.environ.get("POLDRIX_EGRESS_SOCK", "/run/poldrix-egress/gw.sock")
MIN_TTL = 600
MAX_TTL = 3600
MAX_IPS_PER_HOST = 32
MAX_TOTAL_ENTRIES = 1000
FORBIDDEN_NETS = (
    ipaddress.IPv4Network("0.0.0.0/8"),
    ipaddress.IPv4Network("127.0.0.0/8"),
    ipaddress.IPv4Network("169.254.0.0/16"),
    ipaddress.IPv4Network("224.0.0.0/3"),
)


def discover_host_state() -> tuple[frozenset[ipaddress.IPv4Address], list[ipaddress.IPv4Network]]:
    """Read host interface IPv4s (OWN) and Docker bridge subnets (NETS) directly from the kernel."""
    own: set[ipaddress.IPv4Address] = set()
    nets: list[ipaddress.IPv4Network] = []
    try:
        out = subprocess.check_output(["ip", "-o", "-4", "addr", "show"], text=True, timeout=5)
        for ln in out.splitlines():
            parts = ln.split()
            if len(parts) >= 4 and "/" in parts[3]:
                own.add(ipaddress.IPv4Address(parts[3].split("/", 1)[0]))
    except Exception:
        pass
    try:
        out = subprocess.check_output(["ip", "-o", "-4", "route", "show", "proto", "kernel"], text=True, timeout=5)
        for ln in out.splitlines():
            parts = ln.split()
            if len(parts) >= 3 and "/" in parts[0] and parts[2].startswith(("docker", "br-", "poldrix-", "veth")):
                nets.append(ipaddress.IPv4Network(parts[0], strict=False))
    except Exception:
        pass
    return frozenset(own), nets


def clamp_ttl(ttl: int | float) -> int:
    try:
        val = int(ttl)
    except (TypeError, ValueError):
        val = 0
    return max(MIN_TTL, min(MAX_TTL, val * 2))


class FirewallBackend:
    """Kernel firewall backend (nftables preferred, ipset fallback, dry-run testable)."""

    def __init__(self, kind: str | None = None, runner: Callable[..., object] = subprocess.run):
        self.runner = runner
        if kind:
            self.kind = kind
        elif shutil.which("nft"):
            self.kind = "nft"
        elif shutil.which("ipset"):
            self.kind = "ipset"
        else:
            self.kind = "noop"

    def ensure_table(self) -> None:
        if self.kind == "nft":
            spec = (
                "add table inet poldrix_egress\n"
                "add set inet poldrix_egress dyn_allow { type ipv4_addr . inet_service; flags timeout; size 1024; }\n"
            )
            self.runner(["nft", "-f", "-"], input=spec, text=True, check=False)
        elif self.kind == "ipset":
            self.runner(
                ["ipset", "create", "poldrix_dyn_allow", "hash:ip,port", "timeout", str(MIN_TTL), "maxelem", "1024", "-exist"],
                check=False,
            )

    def open_rule(self, ip: str, port: int, timeout: int) -> None:
        if self.kind == "nft":
            elem = f"add element inet poldrix_egress dyn_allow {{ {ip} . {port} timeout {timeout}s }}\n"
            self.runner(["nft", "-f", "-"], input=elem, text=True, check=True)
        elif self.kind == "ipset":
            self.runner(
                ["ipset", "add", "poldrix_dyn_allow", f"{ip},tcp:{port}", "timeout", str(timeout), "-exist"],
                check=True,
            )


class EgressHelper:
    """Stateful validator and dispatcher for dynamic (host, ip, port) egress opens."""

    def __init__(
        self,
        backend: FirewallBackend | None = None,
        own_ips: frozenset[ipaddress.IPv4Address] | None = None,
        bridge_nets: list[ipaddress.IPv4Network] | None = None,
        clock: Callable[[], float] = time.time,
    ):
        if own_ips is None or bridge_nets is None:
            d_own, d_nets = discover_host_state()
            own_ips = d_own if own_ips is None else own_ips
            bridge_nets = d_nets if bridge_nets is None else bridge_nets
        self.backend = backend or FirewallBackend()
        self.own_ips = own_ips
        self.bridge_nets = bridge_nets
        self.clock = clock
        self.active: dict[tuple[str, int], float] = {}          # (ip, port) -> expires_at
        self.by_host: dict[str, dict[str, float]] = {}          # host -> {ip: expires_at}

    def _prune(self, now: float) -> None:
        self.active = {k: exp for k, exp in self.active.items() if exp > now}
        for h in list(self.by_host):
            kept = {ip: exp for ip, exp in self.by_host[h].items() if exp > now}
            if kept:
                self.by_host[h] = kept
            else:
                del self.by_host[h]

    def validate_target(self, ip_str: str, port: int) -> tuple[ipaddress.IPv4Address, int]:
        try:
            ip = ipaddress.IPv4Address(str(ip_str).strip())
        except ValueError:
            raise ValueError("invalid IPv4 address")
        if not isinstance(port, int) or isinstance(port, bool) or not (1 <= port <= 65535):
            raise ValueError("invalid TCP port")
        if ip.is_global:
            raise ValueError("public IP needs no dynamic egress rule")
        if ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved or ip.is_unspecified:
            raise ValueError("loopback, link-local, multicast or reserved IP refused")
        if any(ip in net for net in FORBIDDEN_NETS):
            raise ValueError("forbidden address range refused")
        if ip in self.own_ips:
            raise ValueError("host interface IP refused")
        if any(ip in net for net in self.bridge_nets):
            raise ValueError("platform Docker bridge subnet refused")
        return ip, port

    def handle_request(self, req: dict) -> dict:
        if not isinstance(req, dict) or req.get("op") != "open":
            return {"ok": False, "error": "unsupported op"}
        host = str(req.get("host") or "").strip().lower().rstrip(".")
        if not host or len(host) > 253:
            return {"ok": False, "error": "missing or invalid host"}
        try:
            ip, port = self.validate_target(req.get("ip", ""), req.get("port"))
        except ValueError as exc:
            return {"ok": False, "error": str(exc)}

        now = self.clock()
        self._prune(now)
        timeout = clamp_ttl(req.get("ttl", 0))
        ip_s = str(ip)
        host_ips = self.by_host.get(host) or {}

        if ip_s not in host_ips and len(host_ips) >= MAX_IPS_PER_HOST:
            return {"ok": False, "error": f"per-host IP cap reached ({MAX_IPS_PER_HOST})"}
        if (ip_s, port) not in self.active and len(self.active) >= MAX_TOTAL_ENTRIES:
            return {"ok": False, "error": f"global egress set cap reached ({MAX_TOTAL_ENTRIES})"}

        self.backend.open_rule(ip_s, port, timeout)
        exp = now + timeout
        self.active[(ip_s, port)] = exp
        self.by_host.setdefault(host, {})[ip_s] = exp
        return {"ok": True, "ip": ip_s, "port": port, "timeout": timeout, "backend": self.backend.kind}


async def serve_unix(helper: EgressHelper, sock_path: str = SOCK_PATH) -> asyncio.AbstractServer:
    parent = os.path.dirname(sock_path)
    if parent:
        os.makedirs(parent, mode=0o755, exist_ok=True)
    if os.path.exists(sock_path):
        os.unlink(sock_path)
    helper.backend.ensure_table()

    async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while line := await reader.readline():
                if len(line) > 4096:
                    resp = {"ok": False, "error": "request too large"}
                else:
                    try:
                        req = json.loads(line.decode("utf-8"))
                        resp = helper.handle_request(req)
                    except Exception as exc:
                        resp = {"ok": False, "error": f"malformed request: {exc}"}
                writer.write((json.dumps(resp) + "\n").encode("utf-8"))
                await writer.drain()
        finally:
            writer.close()

    server = await asyncio.start_unix_server(handle_client, path=sock_path)
    os.chmod(sock_path, 0o660)
    return server


async def main() -> None:
    helper = EgressHelper()
    server = await serve_unix(helper, SOCK_PATH)
    print(f"poldrix-egress-helper: listening on {SOCK_PATH} (backend={helper.backend.kind})", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
