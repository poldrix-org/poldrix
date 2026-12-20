"""The edge's per-app routes, for certificates fetched per address (TLS_MODE=http, docs/install.md).

Each workspace app has an address of its own (apps.host_of: app-<id>-<workspace>.<domain>, its draft another), matched at
Traefik by one regex rule. A wildcard certificate (TLS_MODE=dns:<provider>, or a bought one: manual) covers them all.
Without one, Let's Encrypt's HTTP challenge gives a certificate per address, and Traefik only fetches one for an address
it finds in a Host() rule: so Studio writes a router per app address into the edge-routes volume (apps.yml), which
Traefik's file provider watches. In the other modes the file is empty.
"""
import asyncio
import os
import re
import tempfile

from . import config, db

DIR = os.environ.get("POLDRIX_EDGE_ROUTES", "/edge")
FILE = "apps.yml"
_last = None


def per_address() -> bool:
    return config.TLS_MODE == "http"


def render() -> str:
    """apps.yml's content: a Host() router per published app and per draft, both to Studio (which serves apps)."""
    if not per_address():
        return "# certificates cover every app address (TLS_MODE is not http): no routes needed here\n"
    from . import apps, recycle
    gone = recycle.workspaces()
    lines = ["# written by Studio (edge.py): a router per app address, so each gets a certificate (TLS_MODE=http)",
             "http:", "  routers:"]
    n = 0
    for r in db.q("select id, project_id from apps order by id"):
        if r["project_id"] in gone:
            continue
        for draft in (False, True):
            host = apps.host_of(r["project_id"], r["id"], draft)
            if not re.fullmatch(r"[a-z0-9.-]+", host):
                continue
            name = re.sub(r"[^a-z0-9-]", "-", host.split(".")[0])
            lines += [f"    {name}:", f"      rule: \"Host(`{host}`)\"", "      service: studio", "      entryPoints: [websecure]",
                      "      tls: { certResolver: le }"]
            n += 1
    if not n:
        return "# no apps yet\n"
    return "\n".join(lines) + "\n"


def sync() -> bool:
    """Write apps.yml when its content changed (atomically: Traefik never reads half a file). True when written."""
    global _last
    text = render()
    if text == _last or not os.path.isdir(DIR):
        return False
    path = os.path.join(DIR, FILE)
    try:
        with open(path) as f:
            if f.read() == text:
                _last = text
                return False
    except OSError:
        pass
    fd, tmp = tempfile.mkstemp(dir=DIR, prefix=".apps-", suffix=".tmp")
    with os.fdopen(fd, "w") as f:
        f.write(text)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)
    _last = text
    return True


async def loop():
    """Keeps apps.yml current: new apps, drafts, deleted or recycled workspaces (and right after a start)."""
    while True:
        try:
            if sync():
                print("studio: edge routes for the apps' addresses updated", flush=True)
        except Exception as e:                                # noqa: BLE001 — tried again in a minute
            print(f"studio: edge routes: {e!r}", flush=True)
        await asyncio.sleep(60)
