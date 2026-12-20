"""Point the tests at a restore drill's copy (a site's drill script, POLDRIX_DRILL=1) instead of production, inside the test process only:
with POLDRIX_DRILL_IP and POLDRIX_DRILL_DOMAIN set (and this folder on PYTHONPATH), the domain and its subdomains resolve to the
drill VM (and the notebooks' address, POLDRIX_DRILL_NB_HOST, with its subdomains) for Python (requests, httpx, MCP clients) and for the Chromium that Playwright starts (--host-resolver-rules).
TLS still checks the real names, so the restored certificates must hold. Nothing else on the machine is affected."""
import os
import socket

IP, DOMAIN = os.environ.get("POLDRIX_DRILL_IP", ""), os.environ.get("POLDRIX_DRILL_DOMAIN", "")
# (the notebooks' address, NOTEBOOKS_HOST, is beside the platform's, not under it: it must go to the drill VM as well, or
# the notebook tests reach production's hub)
NB = os.environ.get("POLDRIX_DRILL_NB_HOST", "")
NAMES = [n for n in (DOMAIN, NB) if n]


def _ours(host) -> bool:
    # (async clients, through anyio, ask with the name as bytes: those must go to the VM too, or MCP checks reach production)
    if isinstance(host, (bytes, bytearray)):
        host = host.decode("ascii", "ignore")
    return isinstance(host, str) and any(host == n or host.endswith("." + n) for n in NAMES)


if IP and DOMAIN:
    _real = socket.getaddrinfo

    def getaddrinfo(host, *a, **k):
        return _real(IP if _ours(host) else host, *a, **k)
    socket.getaddrinfo = getaddrinfo

    try:                                   # (only where Playwright is installed: the e2e test's environment)
        from playwright.sync_api._generated import BrowserType
        _launch = BrowserType.launch
        RULE = "--host-resolver-rules=" + ",".join(f"MAP {n} {IP},MAP *.{n} {IP}" for n in NAMES)

        def launch(self, *a, args=None, **k):
            return _launch(self, *a, args=[*(args or []), RULE], **k)
        BrowserType.launch = launch
    except Exception:                      # noqa: BLE001 — no Playwright here
        pass
