"""Values far from normal in a table: per hour, day, week or month a count, sum or average (per group when asked), compared with the
moments before it. What's unusual is told by SQL alone, which people can keep as a query or turn into an alert.

A moment is unusual when it's further from the median of the ones before it than so many times what they usually are (the median
of their distances, which one outlier doesn't stretch as it would a standard deviation), and by more than a twentieth of it (so a
value that hardly ever moves doesn't make noise). Optionally only with the same hour of the day or day of the
week. It isn't a forecast: a trend or a season longer than what's compared with shows up as unusual."""
import decimal
import re

from . import services as svc
from .services import ApiError

GRAINS = {"hour": ("Hour", 168), "day": ("Day", 56), "week": ("Week", 26), "month": ("Month", 18)}          # (label, moments compared with)
AGGS = {"count": "Number of rows", "sum": "Sum", "avg": "Average", "min": "Least", "max": "Most"}
SENSE = {"low": ("Only the extreme", 4.0), "normal": ("Normal", 3.0), "high": ("Also the slight", 2.0)}
SEASONS = {"": "all moments before", "week": "the same day of the week", "day": "the same hour of the day"}
KEEP, LEAST = 400, 8                # moments looked at, and at least so many to compare with
TIME = re.compile(r"^(date|timestamp)", re.I)
NUMBER = re.compile(r"^(tinyint|smallint|integer|bigint|real|double|decimal)\b", re.I)


def q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def choices(columns: list[dict]) -> dict:
    return {"times": [c["name"] for c in columns if TIME.match(c["type"])], "numbers": [c["name"] for c in columns if NUMBER.match(c["type"])],
            "groups": [c["name"] for c in columns if re.match(r"^(varchar|char|boolean|tinyint|smallint|integer|bigint)", c["type"], re.I)]}


def clean(form: dict, columns: list[dict]) -> dict:
    """What somebody asked for, checked against the table's columns."""
    ch = choices(columns)
    if not ch["times"]:
        raise ApiError("This table has no date or time column, so there's no before to compare with.")
    d = {"time": form.get("time") or ch["times"][0], "grain": form.get("grain") or "day", "agg": form.get("agg") or "count", "measure": form.get("measure") or "", "group": form.get("group") or "",
         "sense": form.get("sense") or "normal", "season": form.get("season") or "", "gaps": bool(form.get("gaps"))}
    if d["time"] not in ch["times"]:
        raise ApiError("Pick a date or time column.")
    if d["grain"] not in GRAINS or d["agg"] not in AGGS or d["sense"] not in SENSE or d["season"] not in SEASONS:
        raise ApiError("That isn't one of the choices.")
    if d["agg"] == "count":
        d["measure"] = ""
    elif d["measure"] not in ch["numbers"]:
        raise ApiError("Pick a number column to add up or average.")
    if d["group"] and d["group"] not in ch["groups"]:
        raise ApiError("Group by a text, whole number or yes/no column.")
    kind = next(c["type"] for c in columns if c["name"] == d["time"])
    if d["grain"] == "hour" and kind.lower().startswith("date"):
        raise ApiError("A date has no hours: look per day, week or month.")
    if (d["season"] == "week" and d["grain"] != "day") or (d["season"] == "day" and d["grain"] != "hour"):
        raise ApiError("The same day of the week goes with days, the same hour of the day with hours.")
    return {**d, "type": kind}


def sql(catalog: str, schema: str, table: str, d: dict, only: str = "", max_groups: int = 50) -> str:
    """The query: every moment with its value, what was expected and whether it's unusual (only="bad": just those; "last": the
    newest complete moment when it's unusual, for an alert)."""
    g, t = d["grain"], q(d["time"])
    # moments in UTC, without a zone; the one that's going on isn't complete and doesn't count
    col = f"{t} AT TIME ZONE 'UTC'" if "with time zone" in d["type"].lower() else t
    at = f"CAST(date_trunc('{g}', {col}) AS timestamp(0))"
    now = f"CAST(date_trunc('{g}', current_timestamp AT TIME ZONE 'UTC') AS timestamp(0))"
    value = {"count": "CAST(count(*) AS double)", "sum": f"CAST(sum({q(d['measure'])}) AS double)", "avg": f"CAST(avg({q(d['measure'])}) AS double)",
             "min": f"CAST(min({q(d['measure'])}) AS double)", "max": f"CAST(max({q(d['measure'])}) AS double)"}[d["agg"]]
    grp = f"CAST({q(d['group'])} AS varchar)" if d["group"] else "CAST('' AS varchar)"
    empty = "0" if d["agg"] in ("count", "sum") else "NULL"
    part = "grp" + {"": "", "week": ", day_of_week(at)", "day": ", hour(at)"}[d["season"]]
    n = GRAINS[g][1] if not d["season"] else {"week": 12, "day": 28}[d["season"]]
    least = LEAST if not d["season"] else 4
    k = SENSE[d["sense"]][1]
    end = f"date_add('{g}', -1, {now})" if d["gaps"] else "max(at)"
    unusual = (f"n >= {least} AND value IS NOT NULL AND abs(value - mean) > {k} * coalesce(sd, 0) AND abs(value - mean) > 0.05 * abs(mean) AND value <> mean")
    label = d["group"] or "group"
    if label.lower() in ("at", "value", "expected", "low", "high", "unusual"):
        label += "_group"
    out = f"""WITH raw AS (
  SELECT {at} AS at, {grp} AS grp, {value} AS value
  FROM {q(catalog)}.{q(schema)}.{q(table)}
  WHERE {t} IS NOT NULL
  GROUP BY 1, 2),
known AS (SELECT * FROM raw WHERE at < {now}),
grps AS (SELECT grp FROM known GROUP BY 1 ORDER BY count(*) DESC, grp LIMIT {max_groups}),
span AS (SELECT min(at) AS first, {end} AS last FROM known),
moments AS (
  SELECT m.at FROM span CROSS JOIN UNNEST(sequence(greatest(first, date_add('{g}', -{KEEP}, last)), last, INTERVAL '{7 if g == 'week' else 1}' {'DAY' if g == 'week' else g.upper()})) AS m(at)
  WHERE first IS NOT NULL AND last >= first),
series AS (
  SELECT m.at, g.grp, coalesce(k.value, {empty}) AS value
  FROM moments m CROSS JOIN grps g LEFT JOIN known k ON k.at = m.at AND (k.grp = g.grp OR (k.grp IS NULL AND g.grp IS NULL))),
middles AS (
  SELECT at, grp, value, approx_percentile(value, 0.5) OVER w AS mean, count(value) OVER w AS n
  FROM series
  WINDOW w AS (PARTITION BY {part} ORDER BY at ROWS BETWEEN {n} PRECEDING AND 1 PRECEDING)),
judged AS (
  SELECT at, grp, value, mean, n,
    coalesce(nullif(1.4826 * approx_percentile(abs(value - mean), 0.5) OVER w, 0), 1.2533 * avg(abs(value - mean)) OVER w) AS sd
  FROM middles
  WINDOW w AS (PARTITION BY {part} ORDER BY at ROWS BETWEEN {n} PRECEDING AND 1 PRECEDING))
SELECT at, grp AS {q(label)}, value, round(mean, 4) AS expected,
  round(mean - {k} * coalesce(sd, 0), 4) AS low, round(mean + {k} * coalesce(sd, 0), 4) AS high,
  coalesce({unusual}, false) AS unusual
FROM judged"""
    if only == "bad":
        out += f"\nWHERE coalesce({unusual}, false)\nORDER BY 1 DESC, 2"
    elif only == "last":
        out += f"\nWHERE coalesce({unusual}, false) AND at = (SELECT max(at) FROM moments)\nORDER BY 2"
    else:
        out += "\nORDER BY 2, 1"
    return out


async def look(user, catalog: str, schema: str, table: str, d: dict) -> dict:
    """{"series": [{"group", "points": [{at, value, low, high, bad}]}], "bad": [...], "groups"}: run as the person who asks."""
    rows = (await svc.run_sql(user, sql(catalog, schema, table, d, max_groups=6 if d["group"] else 1), catalog=catalog, limit=6 * (KEEP + 2)))[1]
    f = lambda v: None if v is None else float(v) if isinstance(v, (int, float, decimal.Decimal)) else v      # noqa: E731
    by: dict = {}
    for at, g, v, mean, low, high, bad in rows:
        by.setdefault("" if g is None else str(g), []).append({"at": str(at)[:16], "value": f(v), "expected": f(mean), "low": f(low), "high": f(high), "bad": bad in (True, "true")})
    bad = sorted(({"group": g, **p} for g, ps in by.items() for p in ps if p["bad"]), key=lambda p: p["at"], reverse=True)
    return {"series": [{"group": g, "points": ps, **drawn(ps)} for g, ps in by.items()], "bad": bad, "moments": max((len(p) for p in by.values()), default=0)}


def drawn(points: list[dict], w: int = 600, h: int = 110) -> dict:
    """A series as SVG: its line, the band of what's normal, the unusual ones."""
    vals = [x for p in points for x in (p["value"],) if x is not None] or [0.0]
    lo, hi = min(vals), max(vals)
    pad = (hi - lo) * 0.15 or abs(hi) * 0.1 or 1.0
    lo, hi = lo - pad, hi + pad
    x = lambda i: i / max(1, len(points) - 1) * (w - 8) + 4                  # noqa: E731
    y = lambda v: h - 3 - (min(max(v, lo), hi) - lo) / (hi - lo) * (h - 6)   # noqa: E731
    line, up = "", False
    for i, p in enumerate(points):
        if p["value"] is None:
            up = False
            continue
        line += f"{'L' if up else 'M'}{x(i):.1f},{y(p['value']):.1f}"
        up = True
    band = [(i, p) for i, p in enumerate(points) if p["low"] is not None and p["high"] is not None]
    area = " ".join([f"{x(i):.1f},{y(p['high']):.1f}" for i, p in band] + [f"{x(i):.1f},{y(p['low']):.1f}" for i, p in reversed(band)])
    return {"w": w, "h": h, "line": line, "band": area, "dots": [{"x": round(x(i), 1), "y": round(y(p["value"]), 1), **p} for i, p in enumerate(points) if p["bad"]]}


def name_of(schema: str, table: str, d: dict) -> str:
    what = "rows" if d["agg"] == "count" else f"{d['agg']} of {d['measure']}"
    return f"{schema}.{table}: unusual {what} per {d['grain']}" + (f" and {d['group']}" if d["group"] else "")


def alert(catalog: str, schema: str, table: str, d: dict) -> dict:
    """A new alert's fields (nothing is made yet): about the newest complete moment, checked a little after each ends."""
    every = {"hour": "10 * * * *", "day": "0 6 * * *", "week": "0 6 * * 1", "month": "0 6 1 * *"}[d["grain"]]
    return {"mode": "change", "lakehouse": catalog, "sql": sql(catalog, schema, table, d, "last"), "schedule": every, "name_hint": name_of(schema, table, d)[:200],
            "note": "It looks at the newest complete " + d["grain"] + (", also when nothing came in it." if d["gaps"] else " that has data: when nothing comes in any more, it stays quiet.")}
