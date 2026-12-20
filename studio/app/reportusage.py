"""Who uses a workspace's reports: opens per report and day, from Superset's own log (opened in Studio or in Superset alike).

Asked when the page is opened; Studio keeps nothing of it. Contributors see how often, workspace admins also who."""
import collections
import datetime as dt

from . import reports as rpt
from .services import ApiError

DAYS = 90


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
    reports = rpt.linked(pid)
    if not reports:
        return []
    a = await rpt._sync_answer({"usage": {"dashboards": [r["dashboard_id"] for r in reports], "days": DAYS}})
    if a is None or "usage" not in a:
        raise ApiError("Superset doesn't answer right now: try again in a moment.")
    return shape(a["usage"], reports, names, dt.datetime.now(dt.timezone.utc).date())
