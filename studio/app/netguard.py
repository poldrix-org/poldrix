"""Where Studio may send a request for a person (a URL to download, a webhook to call): one resolver for all of them.

The host is resolved once (in a thread: getaddrinfo blocks), every address it has is checked, and the request is aimed at
the checked address itself, with the Host header and the TLS name kept the host's. So DNS can't answer differently for
the connection (rebinding): nothing is sent to an address that wasn't checked.

What may be reached (`allow`):
- "public": public internet addresses only;
- "gateway": those, and a private host:port that a platform admin allowed (Configuration → Gateway);
- "not_ours": any address but the platform's own (an operator's choice for webhooks: POLDRIX_NOTIFY_ALLOW_PRIVATE).
In every case the platform's own services (its Docker networks, loopback, link-local, the host's own addresses) are
refused.
"""
import asyncio
import ipaddress
import socket
from urllib.parse import urlparse

import httpx

from .services import ApiError

ALLOW = ("public", "gateway", "not_ours")


class Refused(ApiError):
    """A URL Studio won't send a request to (the reason is in the message)."""


async def resolve(url: str, allow: str = "public") -> tuple[httpx.URL, dict, dict]:
    """(the URL aimed at the checked address, the Host header, the request's extensions: the TLS name). Refused when the
    URL or one of its host's addresses isn't allowed."""
    from . import gateway
    if allow not in ALLOW:
        raise ValueError(f"allow: one of {', '.join(ALLOW)}")
    u = urlparse(url)
    if u.scheme not in ("http", "https") or not u.hostname or u.username or u.password:
        raise Refused("http(s) URLs only")
    port = u.port or (443 if u.scheme == "https" else 80)
    try:
        infos = await asyncio.to_thread(socket.getaddrinfo, u.hostname, port, type=socket.SOCK_STREAM)
    except socket.gaierror:
        raise Refused(f"can't resolve {u.hostname}") from None
    addrs = [ipaddress.ip_address(a[0].split("%")[0]) for *_, a in infos]
    if not addrs:
        raise Refused(f"can't resolve {u.hostname}")
    if any(gateway._platform_own(a) for a in addrs):       # (the host's own addresses too, its public one: gateway.host_addrs)
        raise Refused(f"{u.hostname} is one of the platform's own services: only addresses outside it")
    if allow != "not_ours" and not all(a.is_global for a in addrs):
        if allow != "gateway":
            raise Refused("only public internet addresses (use a connection for internal databases)")
        try:
            await asyncio.to_thread(gateway.check, u.hostname, port, addrs, "the address")
        except Exception as e:
            raise Refused(str(e)) from None
    target = httpx.URL(url).copy_with(host=str(addrs[0]))
    host = u.hostname if u.port in (None, 443 if u.scheme == "https" else 80) else f"{u.hostname}:{u.port}"
    ext = {"sni_hostname": u.hostname} if u.scheme == "https" else {}
    return target, {"Host": host}, ext
