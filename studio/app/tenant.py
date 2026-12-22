"""Tenant settings (Fabric: Admin portal > Tenant settings): features platform admins switch off for everyone.

Every switch is on by default (the platform as it was); turning one off is enforced where the feature acts, on the
server, whoever asks (Studio, MCP, REST), and its buttons are hidden. What's switched and by whom is in the audit log.
"""
import time

from . import db
from .services import ApiError

SWITCHES = {
    "downloads": ("Download query results", "CSV and Excel files of a query's result: Studio's SQL editors, reports (Superset's CSV and Excel export, SQL Lab), over MCP more rows than a SQL editor shows (500), and the OData feed for Excel and Power BI Desktop."),
    "sharing": ("Share with other workspaces", "Tables, semantic models and reports shared read-only with another workspace, and pipelines another workspace may start."),
    "apps": ("Workspace apps", "Making, publishing and opening Streamlit apps."),
    "subscriptions": ("Email subscriptions", "Reports and apps sent by email on a schedule."),
    "git": ("Git sync with outside hosts", "Connecting workspaces to GitHub and other Git hosts (the platform's own Git stays)."),
    "studio_groups": ("Groups kept in Studio", "Domains keep their groups' members in Studio: members of a domain's workspaces propose changes, its owners and stewards approve. Off when groups come from the company identity provider (Okta, JumpCloud, etc.): members change there."),
    "external_ai": ("AI models outside the platform", "Anthropic and OpenAI-compatible endpoints; off: only the platform's own (Ollama), so no data goes to an outside AI."),
}
SCHEMA = "create table if not exists tenant_settings (key text primary key, value integer, by text, at real);"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _by_directory(key: str) -> bool:
    """A switch a connected directory decides: with one, groups come from it ("Groups kept in Studio" is off)."""
    if key != "studio_groups":
        return False
    from . import directory
    return directory.CONNECTED


def on(key: str) -> bool:
    if _by_directory(key):
        return False
    try:
        r = db.q("select value from tenant_settings where key=?", key)
    except Exception:                                      # noqa: BLE001 — (no table yet: everything is on)
        return True
    return True if not r else bool(r[0]["value"])


def require(key: str):
    """Raise when a platform admin switched this off."""
    if not on(key):
        raise ApiError(f"{SWITCHES[key][0]} is turned off on this platform (a platform admin: Configuration > Tenant settings).")


def all_() -> list[dict]:
    rows = {r["key"]: r for r in db.q("select * from tenant_settings")}
    from . import directory
    return [{"key": k, "label": a, "what": b, "on": on(k), "fixed": f"Off: groups come from {directory.NAME}." if _by_directory(k) else "",
             "by": rows[k]["by"] if k in rows else None, "at": rows[k]["at"] if k in rows else None} for k, (a, b) in SWITCHES.items()]


def set_(key: str, value: bool, who: str):
    if key not in SWITCHES:
        raise ApiError("No such tenant setting.")
    if value and _by_directory(key):
        from . import directory
        raise ApiError(f"Groups come from {directory.NAME} on this platform: bring a directory group in (Configuration › People & Groups, or a domain's page).")
    db.x("insert or replace into tenant_settings values (?,?,?,?)", key, int(bool(value)), who, time.time())


def flags() -> dict[str, bool]:
    """For templates: which features are on."""
    return {k: on(k) for k in SWITCHES}
