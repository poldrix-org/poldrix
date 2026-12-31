"""Who uses a workspace's reports: opens per report and day, combining native report opens in Studio's SQLite
and legacy Superset opens. Contributors see how often, workspace admins also who."""
import collections
import datetime as dt

from . import db, reports as rpt
from .services import ApiError

DAYS = 90


def _ensure_table():
    db.x("""create table if not exists native_report_opens (
      dashboard_id integer not null, sub text not null, name text not null, day text not null,
      n integer not null default 0, last text not null,
      primary key (dashboard_id, sub, day))""")


def record_open(dash_id: int, user):
    """Record a native report open (per user per UTC day; retains last DAYS days)."""
    try:
        _ensure_table()
        now = dt.datetime.now(dt.timezone.utc)
        day = now.date().isoformat()
        ts = now.isoformat(timespec="seconds")
        name = (getattr(user, "name", "") or getattr(user, "username", "") or "somebody")[:120]
        db.x(
            "insert into native_report_opens (dashboard_id, sub, name, day, n, last) values (?,?,?,?,1,?) "
            "on conflict(dashboard_id, sub, day) do update set n=n+1, name=excluded.name, last=excluded.last",
            int(dash_id), str(user.sub), name, day, ts,
        )
    except Exception:
        pass


def shape(rows: list[dict], reports: list[dict], names: bool, today: dt.date) -> list[dict]:
    """What the page shows: [{dash, title, opens, people, d30, before, last, days, who}], most opened first. `rows`: {dash, sub, name, day, n, last}."""
    by = collections.defaultdict(list)
    for r in rows:
        by[r["dash"]].append(r)
    since, before = (today - dt.timedelta(days=29)).isoformat(), (today - dt.timedelta(days=59)).isoformat()
    out = []
    for rep in reports:
        mine = by.get(rep["dashboard_id"], [])
        who, days = {}, collections.Counter()
        for r in mine:
            days[r["day"]] += r["n"]
            w = who.setdefault(r["sub"], {"name": r["name"] or "somebody", "n": 0, "last": ""})
            w["n"] += r["n"]
            w["last"] = max(w["last"], r["last"])
        out.append({"dash": rep["dashboard_id"], "title": rep["title"], "opens": sum(days.values()), "people": len(who), "last": max((r["last"] for r in mine), default=""),
                    "d30": sum(n for d, n in days.items() if d >= since), "before": sum(n for d, n in days.items() if before <= d < since),
                    "people30": len({r["sub"] for r in mine if r["day"] >= since}),
                    "days": [days.get((today - dt.timedelta(days=i)).isoformat(), 0) for i in range(29, -1, -1)],
                    "who": sorted(who.values(), key=lambda w: (-w["n"], w["name"].lower()))[:50] if names else None})
    return sorted(out, key=lambda r: (-r["d30"], -r["opens"], r["title"].lower()))


async def report(pid: str, names: bool) -> list[dict]:
    from . import nativereports as nr
    reports = rpt.linked(pid)
    if not reports:
        return []
    today = dt.datetime.now(dt.timezone.utc).date()
    cutoff = (today - dt.timedelta(days=DAYS)).isoformat()
    native_ids = [r["dashboard_id"] for r in reports if nr.is_native(r["dashboard_id"])]
    superset_ids = [r["dashboard_id"] for r in reports if r["dashboard_id"] not in native_ids]
    rows: list[dict] = []
    if native_ids:
        _ensure_table()
        ph = ",".join("?" for _ in native_ids)
        for x in db.q(f"select dashboard_id as dash, sub, name, day, n, last from native_report_opens "
                      f"where dashboard_id in ({ph}) and day >= ?", *native_ids, cutoff):
            rows.append(x)
    if superset_ids:
        a = await rpt._sync_answer({"usage": {"dashboards": superset_ids, "days": DAYS}})
        if a is None or "usage" not in a:
            if not native_ids:
                raise ApiError("Superset doesn't answer right now: try again in a moment.")
        else:
            rows.extend(a["usage"])
    return shape(rows, reports, names, today)
