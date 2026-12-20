"""Surge protection (Fabric: surge protection / workspace-level limits): how many pipeline runs one workspace may have going
at once, so a busy workspace can't take every run slot of the platform (3, runs.LIMITS). Platform admins set it for
every workspace ("*") and per workspace; none: no limit of its own (the platform's slots only).

The run queue keeps the limit (runs.LANES: poldrix/lane-1 and poldrix/lane-2, per
value): a limited workspace's runs are tagged with its id under the key of its limit when they're launched; the others
wait in the queue, they aren't refused. A change holds for runs launched after it.
"""
import re
import time

from . import db
from .runs import LIMITS
from .services import ApiError

SLOTS = LIMITS["poldrix/batch"]            # (the batch runs at once)
SCHEMA = "create table if not exists workspace_limits (project_id text primary key, runs integer, by text, at real);"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _get(key: str) -> int | None:
    try:
        r = db.q("select runs from workspace_limits where project_id=?", key)
    except Exception:                                      # noqa: BLE001 — (no table yet: no limits)
        return None
    return r[0]["runs"] if r else None


def runs_for(pid: str) -> int | None:
    """At most this many runs at once (1 or 2), or None: no limit of its own. A workspace's own setting wins over every
    workspace's; 0 as its own setting: no limit, whatever every workspace's is."""
    own = _get(pid)
    if own is not None:
        return own or None
    return _get("*") or None


def tags(pid: str) -> dict:
    n = runs_for(pid)
    return {f"poldrix/lane-{n}": pid} if n in (1, 2) else {}


def set_(key: str, runs: int | None, who: str):
    """key: a workspace id or "*" (every workspace). runs: 1 or 2; None removes the setting; 0 (a workspace only): no limit."""
    if key != "*" and not re.fullmatch(r"[0-9a-f][0-9a-f-]{7,63}", key or ""):
        raise ApiError("No such workspace.")
    if runs is None:
        db.x("delete from workspace_limits where project_id=?", key)
        return
    if runs not in ((0, 1, 2) if key != "*" else (1, 2)):
        raise ApiError(f"Runs at once: 1 or 2 (the platform has {SLOTS}){', or none' if key != '*' else ''}.")
    db.x("insert or replace into workspace_limits values (?,?,?,?)", key, runs, who, time.time())


def all_() -> dict:
    return {r["project_id"]: r for r in db.q("select * from workspace_limits")}


def described(pid: str) -> str:
    n = runs_for(pid)
    return f"at most {n} run{'s' if n != 1 else ''} at once" if n else f"no limit (the platform runs {SLOTS} at once)"
