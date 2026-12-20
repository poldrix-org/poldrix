# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "httpx", "mcp==2.3.0", "confluent-kafka>=2.6"]
# ///
"""A small MCP client for tests: a personal access token for the dev user (made through Studio's
real token flow: Keycloak login, offline token), then tool calls against https://<domain>/mcp.

    uv run tests/mcp_client.py tools          # list the tools
    uv run tests/mcp_client.py call list_workspaces '{}'
"""
import asyncio
import html
import json
import os
import re
import sys
import time
from pathlib import Path

import httpx
import requests

sys.path.insert(0, str(Path(__file__).parent))
from studio_e2e import STUDIO, Ctx  # noqa: E402

TOKEN_FILE = Path(os.environ.get("POLDRIX_MCP_TOKEN_FILE", Path(__file__).parent / ".mcp-dev-token"))


def dev_token(label="mcp tests") -> str:
    """The dev user's PAT, cached in tests/.mcp-dev-token (gitignored); made once via Studio."""
    if TOKEN_FILE.exists():
        tok = TOKEN_FILE.read_text().strip()
        r = requests.post(f"{STUDIO}/mcp", headers={"Authorization": f"Bearer {tok}",
                                                    "Accept": "application/json, text/event-stream"},
                          json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
        if r.status_code != 401:
            return tok
    c = Ctx(dev=True)
    c.login(c.s, f"{STUDIO}/login", c.user)
    r = c.s.post(f"{STUDIO}/tokens", data={"label": label, "days": "30"})
    if "kc-form-login" in r.text:               # SSO session gone: sign in again on the way
        m = re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', r.text)
        r = c.s.post(html.unescape(m.group(1)), data={"username": c.user, "password": c.password,
                                                       "credentialId": ""})
    m = re.search(r"(poldrix_pat_[a-z0-9]{10}_[A-Za-z0-9_-]+)", r.text)
    if not m:
        raise SystemExit(f"no token on {r.url}: {re.sub(r'<[^>]+>', ' ', r.text)[:400]}")
    TOKEN_FILE.write_text(m.group(1))
    TOKEN_FILE.chmod(0o600)
    return m.group(1)


class ToolFailed(Exception):
    pass


class Client:
    """Synchronous wrapper: one MCP session in a background event loop."""

    def __init__(self, token: str, url=f"{STUDIO}/mcp"):
        from mcp import ClientSession
        from mcp.client.streamable_http import streamable_http_client
        self.loop = asyncio.new_event_loop()
        self._http = httpx.AsyncClient(headers={"Authorization": f"Bearer {token}"},
                                       timeout=httpx.Timeout(900, connect=20))

        async def start():
            self._cm = streamable_http_client(url, http_client=self._http)
            r, w, *_ = await self._cm.__aenter__()
            self._sess = ClientSession(r, w)
            await self._sess.__aenter__()
            await self._sess.initialize()
        self.loop.run_until_complete(start())
        self.calls = 0

    def tools(self):
        return self.loop.run_until_complete(self._sess.list_tools()).tools

    def __call__(self, _tool, **args):
        self.calls += 1
        t0 = time.time()
        res = self.loop.run_until_complete(self._sess.call_tool(_tool, args))
        text = "".join(getattr(c, "text", "") for c in res.content)
        if res.is_error:
            raise ToolFailed(f"{_tool}: {text}")
        try:
            out = json.loads(text)
        except ValueError:
            out = text
        if os.environ.get("MCP_TRACE"):
            print(f"      · {_tool} ({time.time() - t0:.1f}s)", flush=True)
        return out

    def try_(self, _tool, **args):
        """Like a call, but returns the error text instead of raising (idempotent replays)."""
        try:
            return self(_tool, **args)
        except ToolFailed as e:
            return {"error": str(e)}


def main():
    c = Client(dev_token())
    if sys.argv[1:2] == ["tools"]:
        for t in c.tools():
            print(f"{t.name:28} {(t.description or '').splitlines()[0][:100]}")
        print(len(c.tools()), "tools")
    elif sys.argv[1:2] == ["catalog"]:        # markdown tool list (skills/poldrix/reference.md)
        for t in c.tools():
            d = (t.description or "").split("\n\n")[0].split("Steps (run")[0].split("Common viz_type")[0]
            print(f"- `{t.name}` — {' '.join(d.split())}")
    elif sys.argv[1:2] == ["call"]:
        print(json.dumps(c(sys.argv[2], **json.loads(sys.argv[3] if len(sys.argv) > 3 else "{}")), indent=1)[:20000])


if __name__ == "__main__":
    main()
