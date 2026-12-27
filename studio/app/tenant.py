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


# ── who would miss a feature ──────────────────────────────────────────────
USE_DAYS = 30
_FILES = ("Downloaded query results", "Downloaded a query result")
_UNMASKED, _FEED = "Downloaded unmasked private data", "Read through the OData feed"      # (the first: next to the download's own entry from
#                                                                                           a SQL editor (via studio), instead of it elsewhere)
_GROUPS = ("Made a group", "Proposed a group change", "Approved a group change", "Declined a group change")


def _n(n: int, one: str, many: str = "") -> str:
    return f"{n} {one if n == 1 else many or one + 's'}"


def used() -> dict[str, list[str]]:
    """{switch: what its last 30 days were, in a few words}: people and times from the audit log (indexed by action), and what is
    set up now where that says more. [] when nobody used it; without the tests' own people and workspaces. What isn't logged
    (a report's own CSV export, most AI requests) gets no number."""
    from . import aiconfig, testtraces
    since = time.time() - USE_DAYS * 86400
    ours = "project_id not in (select pid from test_workspaces)"

    def log(actions, more: str = "") -> tuple[int, int]:
        r = db.q(f"select count(distinct sub) people, coalesce(sum(n), 0) times from audit where action in ({','.join('?' * len(actions))}) and at >= ? "
                 f"and ok=1 and {testtraces.NOT_PEOPLE} and {ours} {more}", *actions, since)[0]
        return r["people"], r["times"]
    out: dict[str, list[str]] = {k: [] for k in SWITCHES}
    people, times = log((*_FILES, _UNMASKED), f"and not (action='{_UNMASKED}' and via in ('studio', 'odata'))")
    if people:
        out["downloads"].append(f"{_n(people, 'person', 'people')}, {_n(times, 'download')}")
    people, times = log((_FEED, _UNMASKED), f"and (action='{_FEED}' or via='odata')")
    if people:
        out["downloads"].append(f"{_n(people, 'person', 'people')} read through the Excel feed, {_n(times, 'time')}")
    n = db.q(f"select count(*) n from (select project_id from table_shares union select project_id from item_shares union select project_id from pipeline_grants) where {ours}")[0]["n"]
    if n:
        out["sharing"].append(f"{_n(n, 'workspace')} share{'s' if n == 1 else ''} something")
    r = db.q(f"select count(distinct sub) people, count(distinct app_id) apps from app_opens where last >= ? and {testtraces.NOT_PEOPLE} and {ours}", since)[0]
    if r["people"]:
        out["apps"].append(f"{_n(r['people'], 'person', 'people')} opened {_n(r['apps'], 'app')}")
    r = db.q(f"select count(distinct owner_sub) people, count(*) n from report_subs where owner_sub not in (select sub from test_people) and {ours}")[0]
    if r["n"]:
        out["subscriptions"].append(f"{_n(r['n'], 'subscription')} of {_n(r['people'], 'person', 'people')}")
    n = db.q(f"select count(*) n from git_links where {ours}")[0]["n"]
    if n:
        out["git"].append(f"{_n(n, 'workspace')} connected")
    people, times = log(_GROUPS)
    if people:
        out["studio_groups"].append(f"{_n(people, 'person', 'people')}, {_n(times, 'change')}")
    by: dict[str, list[str]] = {}
    for key, (label, _) in aiconfig.FEATURES.items():
        m = aiconfig.model_for(key)
        if m and m["provider"] != "ollama":
            by.setdefault(m["name"] if m["model"] == (aiconfig.model(m["id"]) or {}).get("model") else m["model"], []).append(label)
    for name, uses in by.items():
        out["external_ai"].append(f"{uses[0]} uses {name}" if len(uses) == 1 else f"{uses[0]} and {_n(len(uses) - 1, 'other AI use')} use {name}")
    return out
