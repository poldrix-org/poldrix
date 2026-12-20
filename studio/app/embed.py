"""Reports in other sites (Fabric: embed for your organization): a report shown in a page elsewhere, to people who
sign in with their platform account and see what they may see there (row security holds). Nothing anonymous.

Platform admins list the sites that may show reports (Configuration > Tenant settings, MCP set_embed_sites): a site
not on it can't frame them (Content-Security-Policy frame-ancestors on the embed pages, and on Superset, whose policy
must allow the outer page too). /embed/w/<workspace>/report/<id> is the page to put in an iframe; a person not signed in
gets a "Sign in" button (Keycloak's page can't be framed: it opens in a pop-up).

Browsers send the platform's sign-in cookie to a frame inside another site only when that site is the same site (here:
*.<parent domain>) or third-party cookies are allowed; elsewhere the frame asks to sign in again.
"""
import re
import time

from . import db
from .services import ApiError

SCHEMA = "create table if not exists embed_sites (origin text primary key, by text, at real);"
ORIGIN = re.compile(r"^https://(\*\.)?([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}(:\d{2,5})?$")
MAX = 50


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def sites() -> list[str]:
    try:
        return [r["origin"] for r in db.q("select origin from embed_sites order by origin")]
    except Exception:                                      # noqa: BLE001 — (no table yet)
        return []


def clean(origin: str) -> str:
    from . import config
    o = (origin or "").strip().lower().rstrip("/")
    if not ORIGIN.match(o):
        raise ApiError(f"Not a site: {origin[:100]!r}. As https://intranet.example.com (or https://*.example.com), without a path.")
    # never the people's notebook servers (<user>.<notebooks host>, pages their owners write) or anything covering them: one
    # user's page there could show reports with somebody else's session (a wildcard matches any depth)
    nb = config.NOTEBOOKS_URL.split("://", 1)[1].split("/")[0].split(":")[0].lower()
    host = o.split("://", 1)[1].split(":")[0]
    under = host[2:] if host.startswith("*.") else None
    if host == nb or host.endswith("." + nb) or (under and (nb == under or nb.endswith("." + under))):
        raise ApiError(f"Not {origin[:100]!r}: it takes in the notebook servers ({nb}), whose pages their owners write. "
                       "Name the site itself.")
    return o


def set_(origins, who: str) -> list[str]:
    """The sites that may show reports, all of them (an empty list: none)."""
    want = sorted({clean(o) for o in (origins if isinstance(origins, list) else re.split(r"[\s,]+", str(origins or ""))) if str(o).strip()})
    if len(want) > MAX:
        raise ApiError(f"At most {MAX} sites.")
    with db.conn() as c:
        c.execute("delete from embed_sites")
        c.executemany("insert into embed_sites values (?,?,?)", [(o, who, time.time()) for o in want])
    return want


def frame_ancestors() -> str:
    return " ".join(["'self'", *sites()])
