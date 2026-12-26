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
- Names are re-resolved every minute in the background AND on demand when a registered hostname
  resolves to a new private IPv4 during a Studio request. Previously-seen IPs stay open for a
  30-minute rolling grace window (capped at 32 IPs/entry) so rotating DNS pools and failovers don't
  drop connections; any hostname that resolves to a platform-own address is immediately cleared.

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
  addrs text not null default '[]', seen text not null default '{}',
  added_by text not null default '', added_at real not null,
  resolved_at real not null default 0,
  primary key (host, port));
"""
DIR = os.environ.get("POLDRIX_GATEWAY_DIR", "/gateway")
HOST_RE = re.compile(r"^(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$")
MAX = 200
MIN_CIDR_PREFIX = 24        # narrow private CIDRs only (/24 to /32, at most 256 addresses)
REFRESH_SECONDS = 60        # re-resolve gateway hostnames every minute (DHCP / failover / rotating DNS)
GRACE_SECONDS = 1800        # keep recently-seen IPs open 30 min so rotating pools & active failover don't drop
MAX_ADDRS_PER_ENTRY = 32    # cap IPs retained per hostname entry


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        cols = {r[1] for r in c.execute("pragma table_info(gateway)").fetchall()}
        if "seen" not in cols:
            c.execute("alter table gateway add column seen text not null default '{}'")


def _is_ip(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        return False


def _parse_cidr(host: str) -> ipaddress.IPv4Network | None:
    if "/" not in (host or ""):
        return None
    try:
        net = ipaddress.ip_network(host, strict=False)
    except ValueError:
        return None
    return net if isinstance(net, ipaddress.IPv4Network) else None


def _cidr_overlaps_forbidden(net: ipaddress.IPv4Network) -> bool:
    from .connections import _local_networks
    forbidden = (
        ipaddress.IPv4Network("0.0.0.0/8"),
        ipaddress.IPv4Network("127.0.0.0/8"),
        ipaddress.IPv4Network("169.254.0.0/16"),
        ipaddress.IPv4Network("224.0.0.0/3"),
    )
    if any(net.overlaps(f) for f in forbidden):
        return True
    for ln in _local_networks():
        if isinstance(ln, ipaddress.IPv4Network) and net.overlaps(ln):
            return True
    for ha in host_addrs():
        if ha.version == 4 and ha in net:
            return True
    return False


def _load_seen(row: dict) -> dict[str, float]:
    raw = json.loads(row.get("seen") or "{}")
    if raw:
        return {str(k): float(v) for k, v in raw.items()}
    ts = float(row.get("resolved_at") or row.get("added_at") or 0)
    return {str(a): ts for a in json.loads(row.get("addrs") or "[]")}


def _merge_seen(prev_seen: dict[str, float], fresh_v4: list[str], now: float) -> tuple[list[str], dict[str, float]]:
    """Retain IPs seen within GRACE_SECONDS plus fresh_v4, capped at MAX_ADDRS_PER_ENTRY (newest first)."""
    merged: dict[str, float] = {}
    for ip_str, ts in prev_seen.items():
        if now - ts > GRACE_SECONDS:
            continue
        try:
            a = _v4(ipaddress.ip_address(ip_str))
        except ValueError:
            continue
        if a.version == 4 and not a.is_global and not _platform_own(a):
            merged[str(a)] = ts
    for ip_str in fresh_v4:
        merged[ip_str] = now
    if len(merged) > MAX_ADDRS_PER_ENTRY:
        top = sorted(merged.items(), key=lambda kv: (-kv[1], kv[0]))[:MAX_ADDRS_PER_ENTRY]
        merged = dict(top)
    return sorted(merged.keys()), merged


def _norm_host(host: str) -> str:
    host = (host or "").strip().lower().rstrip(".")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if "/" in host:
        try:
            net = ipaddress.ip_network(host, strict=False)
        except ValueError:
            raise ApiError("Host: a name (nas.home), an address (192.168.1.20), or a narrow CIDR (10.20.4.0/28).")
        if net.version != 4:
            raise ApiError("IPv4 addresses only (the platform's networks have no IPv6).")
        if net.prefixlen < MIN_CIDR_PREFIX:
            raise ApiError(f"CIDR too broad (/{net.prefixlen}): use /{MIN_CIDR_PREFIX} to /32 (at most 256 addresses).")
        return str(net.network_address) if net.prefixlen == 32 else str(net)
    try:
        a = _v4(ipaddress.ip_address(host))
    except ValueError:
        a = None
    if a is not None:
        if a.version != 4:
            raise ApiError("IPv4 addresses only (the platform's networks have no IPv6).")
        return str(a)
    if not HOST_RE.match(host):
        raise ApiError("Host: a name (nas.home), an address (192.168.1.20), or a narrow CIDR (10.20.4.0/28).")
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


def used_by(rows: list[dict], resolve: bool = True) -> dict[tuple[str, int], list[dict]]:
    """{(host, port): [{pid, name, gone, shared: [pid]}]}: the saved connections that reach each entry's server and port, by its name or
    an address, with the workspaces they're shared with. gone: its workspace is in the recycle bin. Notebooks, webhooks and git can
    use an entry without a connection, so none here doesn't mean unused. resolve: look up names that no entry has."""
    from . import recycle
    gone = recycle.workspaces()
    shared: dict[tuple[str, str], list[str]] = {}
    for r in db.q("select owner_pid, name, to_pid from connection_shares order by to_pid"):
        if r["to_pid"] not in gone:
            shared.setdefault((r["owner_pid"], r["name"]), []).append(r["to_pid"])
    ports = {r["port"] for r in rows}
    addrs_of: dict[str, set[str]] = {}
    for r in rows:
        addrs_of.setdefault(r["host"], set()).update(r["addrs"])
    out: dict[tuple[str, int], list[dict]] = {(r["host"], r["port"]): [] for r in rows}
    for c in db.q("select project_id, name, host, port from connections order by project_id, name"):
        if c["port"] not in ports:
            continue
        try:
            host = _norm_host(c["host"])
        except ApiError:
            continue
        if host not in addrs_of:
            addrs_of[host] = {host} if _is_ip(host) else {str(a) for a in _resolve(host)} if resolve else set()
        for r in rows:
            if r["port"] != c["port"]:
                continue
            nets = [n for x in r["addrs"] if (n := _parse_cidr(x)) is not None]
            if host == r["host"] or addrs_of[host] & set(r["addrs"]) or any(_is_ip(a) and ipaddress.ip_address(a) in n for a in addrs_of[host] for n in nets):
                out[(r["host"], r["port"])].append({"pid": c["project_id"], "name": c["name"], "gone": c["project_id"] in gone,
                                                    "shared": shared.get((c["project_id"], c["name"]), [])})
    return out


async def add(host: str, port, note: str, by: str) -> dict:
    host = _norm_host(host)
    try:
        port = int(port)
    except (TypeError, ValueError):
        raise ApiError("Port: a number from 1 to 65535.")
    if not 1 <= port <= 65535:
        raise ApiError("Port: a number from 1 to 65535.")
    note = (note or "").strip()[:200]
    net = _parse_cidr(host)
    if net is not None:
        if _cidr_overlaps_forbidden(net):
            raise ApiError(f"{host} overlaps the platform itself (or loopback, link-local or multicast): those stay closed.")
        if net.is_global:
            raise ApiError(f"{host} is on the internet: public addresses need no gateway entry.")
        if len(db.q("select 1 from gateway")) >= MAX:
            raise ApiError(f"At most {MAX} entries.")
        now = time.time()
        v4 = [str(net)]
        seen = {str(net): now}
        db.x("insert or replace into gateway (host, port, note, addrs, seen, added_by, added_at, resolved_at) values (?,?,?,?,?,?,?,?)",
             host, port, note, json.dumps(v4), json.dumps(seen), by, now, now)
        write()
        return {"host": host, "port": port, "addrs": v4}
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
    now = time.time()
    v4 = sorted({str(a) for a in addrs if a.version == 4 and not a.is_global})
    seen = {a: now for a in v4}
    db.x("insert or replace into gateway (host, port, note, addrs, seen, added_by, added_at, resolved_at) values (?,?,?,?,?,?,?,?)",
         host, port, note, json.dumps(v4), json.dumps(seen), by, now, now)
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


def _sync_hostname(host: str, port: int, found: list) -> bool:
    """If (host, port) is a registered non-IP gateway hostname and `found` has valid private IPv4s (none platform-own),
    merge them into its rolling pool and rewrite allow.txt immediately (0-second failover for Studio connections)."""
    if _is_ip(host) or _parse_cidr(host) is not None:
        return False
    rows = db.q("select * from gateway where host=? and port=?", host, port)
    if not rows:
        return False
    if any(_platform_own(a) for a in found):
        return False
    if any(a.version != 4 for a in found if not a.is_global):
        return False
    fresh = sorted({str(a) for a in found if a.version == 4 and not a.is_global})
    if not fresh:
        return False
    now = time.time()
    v4, seen = _merge_seen(_load_seen(rows[0]), fresh, now)
    db.x("update gateway set addrs=?, seen=?, resolved_at=? where host=? and port=?",
         json.dumps(v4), json.dumps(seen), now, host, port)
    write()
    return set(fresh) <= set(v4)


def allowed(host: str, port: int, addrs=None) -> bool:
    """host:port is a gateway entry, and the addresses it resolves to now are among the entry's (the ones the
    firewall opened): by its name, or by its address. Pure read check (use check() for on-demand failover sync)."""
    try:
        port = int(port)
        host = _norm_host(host)
    except (ApiError, TypeError, ValueError):
        return False
    found = [_v4(a) for a in (addrs if addrs is not None else _resolve(host))]
    if any(_platform_own(a) for a in found):
        return False
    if any(a.version != 4 for a in found if not a.is_global):
        return False                                   # (a private IPv6 address: the firewall opens none)
    now_ips = [a for a in found if not a.is_global]      # (the private ones: public addresses need no entry)
    if not now_ips:
        return False
    for r in db.q("select addrs from gateway where port=?", port):
        allowed_items = json.loads(r["addrs"] or "[]")
        nets = [n for item in allowed_items if (n := _parse_cidr(item)) is not None]
        exact = {item for item in allowed_items if "/" not in item}
        if all((str(ip) in exact) or any(ip in n for n in nets) for ip in now_ips):
            return True
    return False


def check(host: str, port: int, addrs: list, what: str = "") -> None:
    """Raise unless every address is public or host:port is a gateway entry; the platform's own never.
    For a registered gateway hostname whose IP migrated or rotated, syncs the new private IPv4 into the
    rolling pool and allow.txt on demand so Studio connections succeed immediately without waiting for refresh()."""
    addrs = [_v4(a) for a in addrs]
    if any(_platform_own(a) for a in addrs):
        raise ApiError(f"{host!r} is one of the platform's own services; {what or 'this'} must be outside it.")
    if all(a.is_global for a in addrs) or allowed(host, port, addrs):
        return
    try:
        nh = _norm_host(host)
        np = int(port)
    except (ApiError, TypeError, ValueError):
        nh, np = "", 0
    if nh and 1 <= np <= 65535 and _sync_hostname(nh, np, addrs):
        return
    raise ApiError(f"{host}:{port} is on a private network. A platform admin can allow it under Configuration → Gateway.")


# ── the file the host firewall reads ──────────────────────────────────────

def _lines() -> str:
    out = []
    for r in db.q("select host, port, addrs from gateway order by host, port"):
        for a in json.loads(r["addrs"] or "[]"):
            out.append(f"{a} {r['port']}")
    return "\n".join(sorted(set(out))) + ("\n" if out else "")


def _allow_hosts_json() -> str:
    """Structured allowlist for the Poldrix DNS-intercepting proxy (allow-hosts.json)."""
    hosts: dict[str, list[int]] = {}
    cidrs: list[dict] = []
    for r in db.q("select host, port from gateway order by host, port"):
        h, p = r["host"], int(r["port"])
        if _parse_cidr(h) is not None:
            cidrs.append({"cidr": h, "port": p})
        elif not _is_ip(h):
            hosts.setdefault(h, []).append(p)
    return json.dumps({"version": 1, "hosts": hosts, "cidrs": cidrs}, indent=2, sort_keys=True) + "\n"


def _write_if_changed(path: str, text: str) -> bool:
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


def write() -> bool:
    """allow.txt: one 'address-or-cidr port' per line; allow-hosts.json: hostname->ports map for DNS proxy."""
    if not os.path.isdir(DIR):
        return False
    changed = _write_if_changed(os.path.join(DIR, "allow.txt"), _lines())
    _write_if_changed(os.path.join(DIR, "allow-hosts.json"), _allow_hosts_json())
    return changed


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
    """Resolve the names again: keep recently-seen IPs for GRACE_SECONDS (rotating DNS / failover), immediately
    clear any hostname that now resolves to a platform-own address. Returns how many entries changed."""
    n = 0
    now = time.time()
    for r in db.q("select * from gateway"):
        if _parse_cidr(r["host"]) is not None:
            net = _parse_cidr(r["host"])
            if _cidr_overlaps_forbidden(net):
                db.x("update gateway set addrs='[]', seen='{}', resolved_at=? where host=? and port=?", now, r["host"], r["port"])
                n += 1
            continue
        addrs = await asyncio.to_thread(_resolve, r["host"])
        if not addrs:
            continue                                   # not resolvable just now: keep what it was
        if any(_platform_own(a) for a in addrs):
            v4, seen = [], {}
        else:
            fresh = sorted({str(a) for a in addrs if a.version == 4 and not a.is_global})
            v4, seen = _merge_seen(_load_seen(r), fresh, now)
        v4_json = json.dumps(v4)
        if v4_json != r["addrs"]:
            n += 1
        db.x("update gateway set addrs=?, seen=?, resolved_at=? where host=? and port=?",
             v4_json, json.dumps(seen), now, r["host"], r["port"])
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
        await asyncio.sleep(REFRESH_SECONDS)


def private_s3() -> bool:
    """SeaweedFS may fetch from private addresses (SEAWEED_REMOTE_ALLOW_PRIVATE, its -allowUntrustedRemoteEndpoints)."""
    return os.environ.get("SEAWEED_REMOTE_ALLOW_PRIVATE", "false").lower() in ("1", "true", "yes")
