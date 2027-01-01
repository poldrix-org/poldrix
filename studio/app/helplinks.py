"""Help & feedback: where this installation's people ask, suggest and report.

The menu's links open the project's GitHub in a new tab; nothing is sent from here, and no page's address goes along
(rel=noreferrer). Who sees them is a platform admin's choice (Configuration > Tenant settings, MCP set_help_links):
admins (the default), everyone, or nobody; a support page of the organisation's own takes their place.
POLDRIX_EXTERNAL_LINKS=off in .env (a closed network) wins over that: no link of this kind leaves the installation."""
import os
import re
import time
import urllib.parse

from . import db
from .services import ApiError

REPO = "https://github.com/poldrix-org/poldrix"
WHO = {"admins": "Platform admins", "everyone": "Everyone", "nobody": "Nobody"}
SCHEMA = "create table if not exists help_links (k text primary key, v text, by text, at real);"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def external() -> bool:
    """May links lead outside this installation? (.env: POLDRIX_EXTERNAL_LINKS)"""
    return os.environ.get("POLDRIX_EXTERNAL_LINKS", "on").strip().lower() not in ("off", "0", "false", "no")


def version() -> str:
    """The release this is (2027.01.1), or "" for a build of main."""
    v = os.environ.get("POLDRIX_VERSION", "").strip()
    return v if re.fullmatch(r"\d{4}\.\d{2}\.\d+", v) else ""


def _kept() -> dict[str, str]:
    try:
        return {r["k"]: r["v"] for r in db.q("select k, v from help_links")}
    except Exception:                                      # noqa: BLE001 — (no table yet)
        return {}


def settings() -> dict:
    kept = _kept()
    return {"who": kept.get("who") if kept.get("who") in WHO else "admins",
            "support_url": kept["support_url"] if "support_url" in kept else address(os.environ.get("POLDRIX_SUPPORT_URL", ""), quiet=True),
            "external": external()}


def address(url: str, quiet: bool = False) -> str:
    """An https (or http, or mailto) address, or "" for none."""
    url = (url or "").strip()
    p = urllib.parse.urlsplit(url)
    ok = not url or (len(url) <= 300 and not re.search(r"[\s<>\"']", url)
                     and ((p.scheme in ("https", "http") and p.hostname) or (p.scheme == "mailto" and "@" in p.path)))
    if not ok:
        if quiet:
            return ""
        raise ApiError("The support page is an address like https://support.example.com or mailto:help@example.com.")
    return url


def set_(who: str, support_url: str, by: str) -> dict:
    if who not in WHO:
        raise ApiError("Who sees the links: admins, everyone or nobody.")
    url = address(support_url)
    now = time.time()
    with db.conn() as c:
        c.executemany("insert or replace into help_links values (?,?,?,?)", [("who", who, by, now), ("support_url", url, by, now)])
    return settings()


def menu(kind: str) -> dict:
    """What the Help & feedback menu shows somebody of this kind: {links: [(label, what it is, url)], support, version, who}."""
    s = settings()
    seen = s["who"] == "everyone" or (s["who"] == "admins" and kind == "admin")
    links, support = [], ""
    if seen and s["support_url"]:
        support = s["support_url"]
    elif seen and s["external"]:
        links = [("Ask a question", "GitHub Discussions, answered by the community", f"{REPO}/discussions/new?category=q-a"),
                 ("Suggest a feature", "", f"{REPO}/discussions/new?category=ideas")]
    return {"links": links, "support": support, "report": bool(links), "version": version(), "who": s["who"]}


def report(kind: str, host: dict | None = None, groups: list[dict] | None = None, page: str = "") -> str:
    """What to paste into a bug report: version, size and how the services do. Put together from a fixed list, so no
    name, address, log line or setting is in it; the server's part is for platform admins."""
    import platform as machine
    out = ["### Poldrix", f"- Version: {version() or 'a build of main'}"]
    if page:
        out.append(f"- Page: `{page}`")
    if kind == "admin":
        if host:
            mem, cpu = host.get("mem") or {}, host.get("cpu") or {}
            out += ["", "### Server", f"- {cpu.get('n') or '?'} CPU cores ({machine.machine()}), {(mem.get('total') or 0) / 2**30:.0f} GB of memory, "
                                      f"{100 * (mem.get('used') or 0) / (mem.get('total') or 1):.0f}% used"]
            full = max((f.get("pct") or 0 for f in host.get("fs") or []), default=None)
            if full is not None:
                out.append(f"- Fullest disk: {full:.0f}%")
        if groups:
            out += ["", "### Services"]
            for g in groups:
                if g["key"] in ("notebooks", "tests", "other"):      # (their containers carry people's names)
                    continue
                bad = [r for r in g["rows"] if r["level"] in ("bad", "warn")]
                out.append(f"- {g['title']}: " + ("fine" if not bad else f"{len(bad)} of {len(g['rows'])} not fine"))
    return "\n".join(out) + "\n"


def route(path: str) -> str:
    """A page's address without what names anything: /w/01a2…/lh/sales becomes /w/…/lh/…"""
    words = {"w", "lh", "admin", "status", "runs", "capacity", "pipelines", "notebooks", "reports", "queries", "catalog", "products", "governance", "monitor",
             "alerts", "apps", "hub", "tours", "tools", "account", "workspaces", "deployments", "settings", "quality", "history", "storage", "insights",
             "people", "groups", "tenant", "ai", "audit", "models", "semantic", "agents", "functions", "eventstreams", "eventhouse", "sqldb", "connections"}
    parts = [p if p in words else "…" for p in urllib.parse.urlsplit(path or "").path.split("/") if p][:6]
    return "/" + "/".join(parts) if parts else "/"
