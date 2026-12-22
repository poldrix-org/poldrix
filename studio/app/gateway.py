"""The gateway (Fabric: on-premises data gateway): private addresses the platform may reach.

User code (notebooks, pipeline runs) is kept off the LAN by the host firewall, and Studio refuses
private addresses for connections, webhooks, git servers and S3 shortcuts. A platform admin lists
here the private servers that are wanted, as host and TCP port: a database on the LAN, a NAS's
S3, a git server, a webhook receiver at home.

- Studio lets connections, webhooks, git and bucket shortcuts reach exactly those host:port pairs.
- It writes them, resolved to addresses, to the `gateway` volume (allow.txt). On the host,
  `poldrix-egress.path` sees the file change and re-applies the firewall (deploy/host/poldrix-egress.sh),
  which opens each pair for notebooks and pipeline runs and writes back what it applied (applied.txt).
  The host checks again on its side: the server itself, loopback, link-local and multicast stay closed.
- Names are resolved again every hour (an address from DHCP may change).

Public internet addresses need no entry. The platform's own services can never be added.
"""
import asyncio
import ipaddress
import json
import os
import re
import socket
import time

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists gateway (
  host text not null, port integer not null, note text not null default '',
  addrs text not null default '[]', added_by text not null default '', added_at real not null,
  resolved_at real not null default 0,
  primary key (host, port));
"""
DIR = os.environ.get("POLDRIX_GATEWAY_DIR", "/gateway")
HOST_RE = re.compile(r"^(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$")
MAX = 200


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _norm_host(host: str) -> str:
    host = (host or "").strip().lower().rstrip(".")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    try:
        a = _v4(ipaddress.ip_address(host))
    except ValueError:
        a = None
    if a is not None:
        if a.version != 4:
            raise ApiError("IPv4 addresses only (the platform's networks have no IPv6).")
        return str(a)
    if not HOST_RE.match(host):
        raise ApiError("Host: a name (nas.home) or an address (192.168.1.20).")
    return host


def _v4(a):
    """An IPv4 address written as IPv6 (::ffff:10.0.0.1) is that IPv4 address."""
    return getattr(a, "ipv4_mapped", None) or a


def _resolve(host: str) -> list:
    try:
        return sorted({_v4(ipaddress.ip_address(a[4][0].split("%")[0])) for a in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)}, key=str)
    except socket.gaierror:
        return []


_HOST: dict = {"mtime": None, "addrs": frozenset()}


def host_addrs() -> frozenset:
    """The host's own addresses, as the host firewall wrote them (host.txt: deploy/host/poldrix-egress.sh), its public one
    included on a server that has one on an interface. Traffic from Studio to them is delivered on the host itself, past
    any provider firewall: the host's services are the platform's own, never reached for people."""
    path = os.path.join(DIR, "host.txt")
    try:
        mtime = os.path.getmtime(path)
        if mtime != _HOST["mtime"]:
            out = set()
            for line in open(path).read().splitlines()[:200]:
                try:
                    out.add(_v4(ipaddress.ip_address(line.strip())))
                except ValueError:
                    continue
            _HOST.update(mtime=mtime, addrs=frozenset(out))
    except OSError:
        _HOST.update(mtime=None, addrs=frozenset())
    return _HOST["addrs"]


def _platform_own(a) -> bool:
    from .connections import _local_networks
    a = _v4(a)
    return a.is_loopback or a.is_link_local or a.is_unspecified or a.is_multicast or a.is_reserved \
        or any(a in n for n in _local_networks()) or a in host_addrs()


def entries() -> list[dict]:
    rows = db.q("select * from gateway order by host, port")
    applied = _applied()
    for r in rows:
        r["addrs"] = json.loads(r["addrs"] or "[]")
        r["applied"] = {a: applied.get((a, r["port"])) for a in r["addrs"]} if applied is not None else None
    return rows


async def add(host: str, port, note: str, by: str) -> dict:
    host = _norm_host(host)
    try:
        port = int(port)
    except (TypeError, ValueError):
        raise ApiError("Port: a number from 1 to 65535.")
    if not 1 <= port <= 65535:
        raise ApiError("Port: a number from 1 to 65535.")
    note = (note or "").strip()[:200]
    addrs = await asyncio.to_thread(_resolve, host)
    if not addrs:
        raise ApiError(f"Can't resolve {host}: the platform's DNS doesn't know it.")
    if any(_platform_own(a) for a in addrs):
        raise ApiError(f"{host} is the platform itself (or loopback, link-local or multicast): those stay closed.")
    if all(a.is_global for a in addrs):
        raise ApiError(f"{host} is on the internet: public addresses need no gateway entry.")
    if not any(a.version == 4 and not a.is_global for a in addrs):
        raise ApiError(f"{host} has no private IPv4 address (the platform's networks have no IPv6).")
    if len(db.q("select 1 from gateway")) >= MAX:
        raise ApiError(f"At most {MAX} entries.")
    v4 = [str(a) for a in addrs if a.version == 4 and not a.is_global]
    db.x("insert or replace into gateway (host, port, note, addrs, added_by, added_at, resolved_at) values (?,?,?,?,?,?,?)",
         host, port, note, json.dumps(v4), by, time.time(), time.time())
    write()
    return {"host": host, "port": port, "addrs": v4}


def remove(host: str, port: int) -> bool:
    try:
        key = (_norm_host(host), int(port))
    except (ApiError, TypeError, ValueError):
        return False
    n = len(db.q("select 1 from gateway where host=? and port=?", *key))
    db.x("delete from gateway where host=? and port=?", *key)
    write()
    return bool(n)


def allowed(host: str, port: int, addrs=None) -> bool:
    """host:port is a gateway entry, and the addresses it resolves to now are among the entry's (the ones the
    firewall opened): by its name, or by its address. So a name that moved is refused until it's resolved again."""
    try:
        port = int(port)
        host = _norm_host(host)
    except (ApiError, TypeError, ValueError):
        return False
    found = [_v4(a) for a in (addrs if addrs is not None else _resolve(host))]
    if any(a.version != 4 for a in found if not a.is_global):
        return False                                   # (a private IPv6 address: the firewall opens none)
    now = {str(a) for a in found if not a.is_global}  # (the private ones: public addresses need no entry)
    return bool(now) and any(now <= set(json.loads(r["addrs"] or "[]")) for r in db.q("select addrs from gateway where port=?", port))


def check(host: str, port: int, addrs: list, what: str = "") -> None:
    """Raise unless every address is public or host:port is a gateway entry; the platform's own never."""
    addrs = [_v4(a) for a in addrs]
    if any(_platform_own(a) for a in addrs):
        raise ApiError(f"{host!r} is one of the platform's own services; {what or 'this'} must be outside it.")
    if all(a.is_global for a in addrs) or allowed(host, port, addrs):
        return
    raise ApiError(f"{host}:{port} is on a private network. A platform admin can allow it under Configuration → Gateway.")


# ── the file the host firewall reads ──────────────────────────────────────

def _lines() -> str:
    out = []
    for r in db.q("select host, port, addrs from gateway order by host, port"):
        for a in json.loads(r["addrs"] or "[]"):
            out.append(f"{a} {r['port']}")
    return "\n".join(sorted(set(out))) + ("\n" if out else "")


def write() -> bool:
    """allow.txt: one 'address port' per line. Written only when it changes (the host re-applies on change)."""
    if not os.path.isdir(DIR):
        return False
    path, text = os.path.join(DIR, "allow.txt"), _lines()
    try:
        if open(path).read() == text:
            return False
    except OSError:
        pass
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(text)
    os.replace(tmp, path)
    return True


def _applied() -> dict | None:
    """What the host firewall says it did: {(address, port): 'open' | the reason it refused}; None: no word from it."""
    try:
        text = open(os.path.join(DIR, "applied.txt")).read()
    except OSError:
        return None
    out = {}
    for line in text.splitlines():
        f = line.split(None, 2)
        if len(f) >= 3 and f[1].isdigit():
            out[(f[0], int(f[1]))] = f[2].strip()
    return out


def firewall_seen() -> float | None:
    try:
        return os.path.getmtime(os.path.join(DIR, "applied.txt"))
    except OSError:
        return None


async def refresh() -> int:
    """Resolve the names again: an address may have changed. Returns how many entries changed."""
    n = 0
    for r in db.q("select host, port, addrs from gateway"):
        addrs = await asyncio.to_thread(_resolve, r["host"])
        if not addrs:
            continue                                   # not resolvable just now: keep what it was
        v4 = json.dumps([str(a) for a in addrs if a.version == 4 and not a.is_global and not _platform_own(a)])
        if v4 != r["addrs"]:
            n += 1
        db.x("update gateway set addrs=?, resolved_at=? where host=? and port=?", v4, time.time(), r["host"], r["port"])
    write()
    return n


async def loop():
    init()
    write()
    while True:
        try:
            if n := await refresh():
                print(f"studio: gateway: {n} name(s) resolved to new addresses", flush=True)
        except Exception as e:                         # noqa: BLE001
            print(f"studio: gateway refresh: {e!r}", flush=True)
        await asyncio.sleep(3600)


def private_s3() -> bool:
    """SeaweedFS may fetch from private addresses (SEAWEED_REMOTE_ALLOW_PRIVATE, its -allowUntrustedRemoteEndpoints)."""
    return os.environ.get("SEAWEED_REMOTE_ALLOW_PRIVATE", "false").lower() in ("1", "true", "yes")
