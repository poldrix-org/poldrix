"""In front of the catalog's public address (Traefik forwardAuth): tables with row or column security aren't given to the
people they limit. Spark and PyIceberg read a table's files themselves, so it's the whole table or nothing.

It only ever refuses: who somebody is and what they may do is still decided by Lakekeeper, which checks the same token.
So the token's subject is read here without checking its signature; a token that isn't genuine is refused there.
It reads what Studio wrote for OPA (the same file). Run: python -m app.catalogguard (compose: catalog-guard)."""
import base64
import http.server
import json
import os
import re
import socketserver
import sys
import threading
import urllib.parse
import uuid

DATA = os.environ.get("OPA_DATA_FILE", "/opa-data/poldrix/data.json")
PORT = 8300
_lock, _seen = threading.Lock(), {"at": None, "data": {}}
# what somebody who's limited in a lakehouse may ask of it: looking around, and tables that aren't protected
PLAIN = re.compile(r"^(namespaces(/[^/]+(/(tables|views|properties))?)?|namespaces/[^/]+/views/[^/]+|config)$")
TABLE = re.compile(r"^namespaces/([^/]+)/tables/([^/]+)(/(credentials|metrics))?$")


def data() -> dict:
    """The file, read again when it changed. Unreadable: what was known before; never known: an error (so nothing passes)."""
    st = os.stat(DATA)
    at = (st.st_mtime_ns, st.st_size, st.st_ino)
    with _lock:
        if _seen["at"] != at:
            with open(DATA) as f:
                _seen["data"], _seen["at"] = json.load(f), at
        return _seen["data"]


def subject(auth: list[str]) -> str | None:
    """The subject of a bearer token; None: there's none to read."""
    if len(auth) != 1:
        return None
    kind, _, tok = auth[0].strip().partition(" ")
    parts = tok.strip().split(".")
    if kind.lower() != "bearer" or len(parts) != 3:
        return None
    try:
        p = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
        return p["sub"] if isinstance(p.get("sub"), str) else None
    except (ValueError, KeyError, AttributeError, TypeError):
        return None


def _id(s: str) -> str:
    """A warehouse id however it's written (without dashes, in capitals, braces, urn:uuid:)."""
    try:
        return str(uuid.UUID(s.strip()))
    except ValueError:
        return ""


def refused(d: dict, method: str, uri: str, auth: list[str]) -> str:
    """Why a request is refused ("": it isn't)."""
    path = uri.split("?", 1)[0].split("#", 1)[0]
    raw = path.split("/")
    seg = [urllib.parse.unquote(s) for s in raw]
    guard, sec = d.get("guard") or {}, d.get("security") or {}
    if not sec:
        return ""
    if len(auth) > 1:
        return "one sign-in at a time"
    who = subject(auth)
    if who in guard.get("services", []) and who:
        return ""
    # which lakehouse it's about: a warehouse id anywhere in the path (catalog/v1/<id>/…, and the signers')
    ids = [x for s in seg if (x := _id(s)) in guard.get("warehouses", {})]
    if not ids:
        # signing files' addresses for clients without credentials of their own: not for those with a limit anywhere
        if "sign" in [s.lower() for s in seg] or "aws" in [s.lower() for s in seg]:
            return "" if who and all(who in t["exempt"] for c in sec.values() for s in c.values() for t in s.values()) else "signing isn't possible here"
        return ""
    for wid in ids:
        schemas = sec.get(guard["warehouses"][wid]) or {}
        # (a rename through the catalog, Spark's or PyIceberg's, can't take a table's rules along: the new name would be
        #  open. Not in a lakehouse with rules, for anyone: rename with SQL, where the rules go with the table.)
        if schemas and [urllib.parse.unquote(s).lower() for s in raw[-2:]] == ["tables", "rename"] and method.upper() == "POST":
            return "tables in this lakehouse have row or column security: rename with SQL (ALTER TABLE … RENAME TO …), which keeps them"
        limits = {(s, t) for s, ts in schemas.items() for t, e in ts.items() if who is None or who not in e["exempt"]}
        if not limits:
            continue
        rest = raw[[_id(s) for s in seg].index(wid) + 1:]
        if any(urllib.parse.unquote(s) in ("", ".", "..") or "/" in urllib.parse.unquote(s) or "+" in s for s in rest):
            return "that address isn't understood"
        tail = "/".join(rest)
        m = TABLE.match(tail)
        if m:
            name = (".".join(urllib.parse.unquote(m[1]).lower().split("\x1f")), urllib.parse.unquote(m[2]).lower())
            if name in limits:
                return f"{name[0]}.{name[1]} has row or column security: read it with SQL (Spark and PyIceberg would read all of it)"
            continue
        if not PLAIN.match(tail):
            return "not with the limited access you have in this lakehouse"
    return ""


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 30

    def do_GET(self):
        try:
            if self.path == "/healthz":
                data()
                why = ""
            else:
                why = refused(data(), self.headers.get("X-Forwarded-Method", "GET"), self.headers.get("X-Forwarded-Uri", ""), self.headers.get_all("Authorization") or [])
            code = 403 if why else 200
        except Exception as e:                            # noqa: BLE001 — whatever it is: not let through
            print("guard:", repr(e)[:300], flush=True)
            code, why = 503, "the catalog's guard isn't available"
        body = json.dumps({"error": {"message": why, "type": "ForbiddenException", "code": code}}).encode() if why else b""
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_POST = do_PUT = do_DELETE = do_HEAD = do_PATCH = do_GET

    def log_message(self, *a):
        pass


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    request_queue_size = 256


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        import urllib.request
        sys.exit(0 if urllib.request.urlopen(f"http://127.0.0.1:{PORT}/healthz", timeout=5).status == 200 else 1)
    print("guard: ready", flush=True)
    Server(("0.0.0.0", PORT), Handler).serve_forever()
