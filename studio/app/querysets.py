"""KQL querysets (Fabric: a KQL queryset, several named queries on an eventhouse in one item): a saved query on the eventhouse
whose SQL holds tabs, each a name and a query. Kept in the saved query's text, a line "-- tab: <name>" before each, so
everything a saved query has (folders, moving, the recycle bin, history, Git, copies of a workspace) keeps all its tabs.

Each tab is run on its own (RisingWave SQL, as the person: viewers read), or all of them, one result each; a result with
a label or time column and number columns can be shown as a chart.
"""
import datetime as dt
import re

from .services import ApiError

TAB = re.compile(r"^--\s*tab:\s*(.*?)\s*$", re.M | re.I)
MAX_TABS, MAX_NAME = 20, 60


def tabs(sql: str) -> list[dict]:
    """[{"name", "sql"}] of a queryset's text; text before the first tab line is a tab of its own ("Query 1")."""
    sql = sql or ""
    marks = list(TAB.finditer(sql))
    out = []
    head = sql[:marks[0].start()] if marks else sql
    if head.strip():
        out.append({"name": "Query 1", "sql": head.strip()})
    for i, m in enumerate(marks):
        body = sql[m.end():marks[i + 1].start() if i + 1 < len(marks) else len(sql)]
        out.append({"name": " ".join(m.group(1).split())[:MAX_NAME] or f"Query {len(out) + 1}", "sql": body.strip()})
    return out


def is_set(q: dict) -> bool:
    """Is a saved query a queryset (on the eventhouse, with tab lines)?"""
    return q.get("target") == "eventhouse" and bool(TAB.search(q.get("sql") or ""))


def text(items: list[dict]) -> str:
    """The saved text of tabs [{"name", "sql"}]: checked (names given and different, 1 to MAX_TABS)."""
    if not isinstance(items, list) or not 1 <= len(items) <= MAX_TABS:
        raise ApiError(f"A queryset has 1 to {MAX_TABS} tabs.")
    seen, parts = set(), []
    for i, t in enumerate(items, start=1):
        if not isinstance(t, dict):
            raise ApiError("Each tab is {name, sql}.")
        name = " ".join(str(t.get("name") or "").split())[:MAX_NAME] or f"Query {i}"
        if name.lower() in seen:
            raise ApiError(f"Two tabs are called {name!r}.")
        seen.add(name.lower())
        body = str(t.get("sql") or "").strip()
        if TAB.search(body):
            raise ApiError(f"Tab {name!r}: a line starting with '-- tab:' would start another tab.")
        parts.append(f"-- tab: {name}\n{body}")
    return "\n\n".join(parts) + "\n"


def pick(sql: str, tab: str | int) -> dict:
    """One tab, by its name (any case) or number (from 1)."""
    ts = tabs(sql)
    if str(tab).isdigit() and 1 <= int(tab) <= len(ts):
        return ts[int(tab) - 1]
    hit = [t for t in ts if t["name"].lower() == str(tab).strip().lower()]
    if not hit:
        raise ApiError(f"No tab {tab!r} (tabs: {', '.join(t['name'] for t in ts)}).")
    return hit[0]


# ── a result as a chart ───────────────────────────────────────────────────
def _num(v):
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        from decimal import Decimal
        if isinstance(v, Decimal):
            return float(v)
    except ImportError:                                   # pragma: no cover
        pass
    return None


def _time(v):
    if isinstance(v, dt.datetime):
        return v.timestamp()
    if isinstance(v, dt.date):
        return dt.datetime(v.year, v.month, v.day).timestamp()
    if isinstance(v, str) and re.match(r"^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?)?", v):
        try:
            return dt.datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def chart(cols: list[str], rows: list, width: int = 640, height: int = 200) -> dict | None:
    """A line (by a time or number first column) or bar chart (by a label first column, the first 30) of up to three number
    columns; None when the result isn't one to chart. {"kind", "x", "series": [{"name", "points"|"bars"}], "width",
    "height", "max", "min", "first", "last"}."""
    if len(cols) < 2 or not rows or len(rows) > 5000:
        return None
    ys = [i for i in range(1, len(cols)) if all(_num(r[i]) is not None or r[i] is None for r in rows) and any(_num(r[i]) is not None for r in rows)][:3]
    if not ys:
        return None
    xs_time = [_time(r[0]) for r in rows]
    xs_num = [_num(r[0]) for r in rows]
    by = xs_time if all(x is not None for x in xs_time) else xs_num if all(x is not None for x in xs_num) else None
    vals = [_num(r[i]) for r in rows for i in ys if _num(r[i]) is not None]
    hi, lo = max(vals), min(0.0, min(vals))
    span = (hi - lo) or 1.0
    pad = 4
    y = lambda v: round(height - pad - (v - lo) / span * (height - 2 * pad), 1)        # noqa: E731
    out = {"x": cols[0], "width": width, "height": height, "max": hi, "min": lo, "series": []}
    if by is not None:
        order = sorted(range(len(rows)), key=lambda k: by[k])
        x0, x1 = by[order[0]], by[order[-1]]
        xr = (x1 - x0) or 1.0
        for i in ys:
            pts = [f"{round(pad + (by[k] - x0) / xr * (width - 2 * pad), 1)},{y(_num(rows[k][i]))}" for k in order if _num(rows[k][i]) is not None]
            out["series"].append({"name": cols[i], "points": " ".join(pts)})
        out.update(kind="line", first=str(rows[order[0]][0]), last=str(rows[order[-1]][0]))
        return out
    top = rows[:30]
    slot = (width - 2 * pad) / len(top)
    bw = max(1.0, slot / (len(ys) + 0.5))
    for j, i in enumerate(ys):
        bars = []
        for k, r in enumerate(top):
            v = _num(r[i]) or 0.0
            bars.append({"x": round(pad + k * slot + j * bw, 1), "y": min(y(v), y(0)), "w": round(bw * 0.9, 1), "h": round(abs(y(0) - y(v)), 1),
                         "label": f"{r[0]}: {v:g}"})
        out["series"].append({"name": cols[i], "bars": bars})
    out.update(kind="bar", first=str(top[0][0]), last=str(top[-1][0]))
    return out
