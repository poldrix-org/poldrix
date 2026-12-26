"""Care for the databases connections point at: who asked, and how much at once.

**A label on every query.** Each statement Poldrix sends to a connection's database starts with a comment naming the
person, the item, the workspace and the run: /* poldrix user=ann item=pipeline:pl_bronze_erp ws=Sales run=1a2b3c4d */.
Whoever looks after that database sees in its own query list where a slow one comes from.

**Limits, per connection** (its options, "limits"; workspace admins set them):
- at_once: queries at the same time, over Studio and every run together. The next one waits.
- seconds: how long one may take. rows: how many one may read (a copy that would read more fails; it's never cut short).
- closed: hours nothing is asked of it: {"from": "08:00", "to": "18:00", "days": "weekdays" | "every"}, in the platform's
  time zone. What asks then is refused, saying until when.

A connection made before this has none and works as it did; a new one starts with NEW. A mirror that follows a database's
change log says who it is in its session's name, and has no limits: it reads the log, not the tables (its first full copy
does have them).

at_once is counted in connection_slots, because runs live in containers of their own: a run asks Studio for a slot (api.py),
keeps it while it reads and gives it back. One whose run died lapses after TTL seconds."""
import datetime as dt
import json
import re
import secrets
import time
from contextlib import contextmanager
from zoneinfo import ZoneInfo

from . import db
from .services import ApiError

SCHEMA = """
create table if not exists connection_slots (id text primary key, project_id text not null, name text not null, holder text, until real not null);
create index if not exists connection_slots_of on connection_slots (project_id, name);
"""
NEW = {"at_once": 4, "seconds": 900, "rows": 10_000_000}
MOST = {"at_once": 100, "seconds": 24 * 3600, "rows": 10_000_000_000}
WHAT = {"at_once": "Queries at once", "seconds": "Seconds per query", "rows": "Rows per query"}
DAYS = ("weekdays", "every")
CLOCK = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")
TTL = 120
WAIT = 10                                                  # (how long a person's own query waits for its turn)


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


# ── the label ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def _word(v) -> str:
    """Safe inside a comment and in a driver's %s formatting: no way to end the comment, no spaces, no percent sign."""
    return re.sub(r"[^\w.@:-]+", "_", str(v or ""), flags=re.A)[:80].strip("_") or "-"


def label(user: str, item: str, workspace: str, run: str = "") -> str:
    return f"poldrix user={_word(user)} item={_word(item)} ws={_word(workspace)}" + (f" run={_word(run)}" if run else "")


def tagged(sql: str, text: str) -> str:
    return f"/* {text} */ {sql}" if text else sql


async def marked(c: dict, user, pid: str, item: str) -> dict:
    """The connection, with the label for what this person asks through this item of workspace pid."""
    from . import datagov
    names = await datagov.workspace_names()
    return {**c, "label": label(getattr(user, "username", "") or str(user or ""), item, names.get(pid, pid))}


# ── the limits ────────────────────────────────────────────────────────────────────────────────────────────────────────
def of(c: dict) -> dict:
    """A connection's limits ({} when it has none)."""
    try:
        got = json.loads(c.get("options") or "{}").get("limits")
    except (ValueError, AttributeError):
        return {}
    return got if isinstance(got, dict) else {}


def check(given: dict) -> dict:
    """Limits as they're kept: empty or 0 means no limit."""
    if not isinstance(given, dict):
        raise ApiError("Limits: an object with at_once, seconds, rows and closed.")
    if more := set(given) - {*MOST, "closed"}:
        raise ApiError(f"Limits: at_once, seconds, rows and closed; not {', '.join(sorted(map(str, more)))[:100]}.")
    out = {}
    for k, most in MOST.items():
        v = given.get(k)
        if v in (None, "", 0, "0"):
            continue
        try:
            n = int(v)
        except (TypeError, ValueError):
            n = 0
        if not 1 <= n <= most:
            raise ApiError(f"{WHAT[k]}: a whole number from 1 to {most:,}, or nothing for no limit.")
        out[k] = n
    q = given.get("closed") or {}
    if not isinstance(q, dict):
        raise ApiError('closed: {"from": "08:00", "to": "18:00", "days": "weekdays"}.')
    if q.get("from") or q.get("to"):
        a, b, days = str(q.get("from") or ""), str(q.get("to") or ""), str(q.get("days") or "weekdays")
        if not CLOCK.match(a) or not CLOCK.match(b) or a == b:
            raise ApiError("Closed hours: two different times such as 08:00 and 18:00.")
        if days not in DAYS:
            raise ApiError("Closed hours: on weekdays or every day.")
        out["closed"] = {"from": a, "to": b, "days": days}
    return out


def said(limits: dict) -> str:
    """The limits in words, for the Connections page."""
    q = limits.get("closed")
    return " · ".join([*(f"{limits[k]:,} {w}" for k, w in (("at_once", "at once"), ("seconds", "s each"), ("rows", "rows each")) if limits.get(k)),
                       *([f"closed {q['from']}–{q['to']}" + (" on weekdays" if q["days"] == "weekdays" else "")] if q else [])])


def closed(limits: dict, now: dt.datetime | None = None) -> str:
    """Until when the source is closed now ("18:00"), or "". Hours past midnight belong to the day they began."""
    q = limits.get("closed")
    if not q:
        return ""
    if now is None:
        from . import schedules
        now = dt.datetime.now(ZoneInfo(schedules.TZ))
    t, a, b = now.strftime("%H:%M"), q["from"], q["to"]
    if a < b:
        inside, began = a <= t < b, now
    else:
        inside, began = t >= a or t < b, now if t >= a else now - dt.timedelta(days=1)
    return b if inside and (q["days"] == "every" or began.weekday() < 5) else ""


def refuse_closed(c: dict):
    if until := closed(of(c)):
        raise ApiError(f"{c.get('name')} is closed to queries until {until}: its admins keep these hours free for the system itself.")


def take(pid: str, name: str, at_once: int, holder: str = "", ttl: float = TTL) -> str | None:
    """A slot on the connection (the owner's workspace and its name), or None when they're all taken."""
    now, sid = time.time(), secrets.token_hex(12)
    db.x("delete from connection_slots where until<?", now)
    got = db.claim("insert into connection_slots (id, project_id, name, holder, until) select ?,?,?,?,? where "
                   "(select count(*) from connection_slots where project_id=? and name=? and until>=?) < ?",
                   sid, pid, name, holder[:200], now + ttl, pid, name, now, at_once)
    return sid if got else None


def keep(sid: str, holder: str, ttl: float = TTL) -> bool:
    return db.claim("update connection_slots set until=? where id=? and holder=? and until>=?", time.time() + ttl, sid, holder, time.time())


def free(sid: str, holder: str | None = None):
    db.x("delete from connection_slots where id=? and (? is null or holder=?)", sid, holder, holder)


@contextmanager
def turn(c: dict, seconds: float):
    """Studio's own query on a connection: refused in closed hours, and when no slot comes free soon. (Blocks: on a thread.)"""
    refuse_closed(c)
    n = of(c).get("at_once")
    if not n:
        yield
        return
    end = time.monotonic() + WAIT
    while not (sid := take(c["project_id"], c["name"], n, "studio", seconds + 30)):
        if time.monotonic() > end:
            raise ApiError(f"{c['name']} takes {n} quer{'y' if n == 1 else 'ies'} at once, and they're all busy: try again in a moment.")
        time.sleep(0.25)
    try:
        yield
    finally:
        free(sid)


async def save(user, pid: str, name: str, given: dict) -> dict:
    """As a workspace admin: set a database connection's limits (what isn't given has none)."""
    from . import audit, connections as cn, services as svc
    await svc.require(user, pid, "read_grants", "set a connection's limits")
    c = cn.get(pid, name)
    if c["kind"] not in cn.QUERY_KINDS:
        raise ApiError("Only database connections (Postgres, MySQL/MariaDB, SQL Server) have limits.")
    cn.refuse_sqldb_own(name)
    limits = check(given)
    o = {k: v for k, v in cn._options(c).items() if k != "limits"}
    if limits:
        o["limits"] = limits
    db.x("update connections set options=? where project_id=? and name=?", json.dumps(o) if o else "", pid, name)
    audit.record(user.username, user.sub, "studio", "Set a connection's limits", pid, f"connection:{name}", detail={"limits": limits, "before": of(c)})
    return {"connection": name, "limits": limits}
