"""Scorecards: goals with a target, an owner and a due date, each on a measure of a semantic model or filled in by
hand, and what they were every day (Fabric: scorecards and metrics).

Measured goals are read once a day (and when somebody asks) as the workspace identity, or as the person when the
workspace has none: the numbers its contributors and admins see (they may read every row anyway). Viewers see their
own: measured as them (row and column rules hold) when they look, at most once a day unless they ask, and kept per person
(scorecard_mine), so neither the totals nor their history reach them. A goal is met, at risk (within its margin of the target) or behind; with no value: unknown."""
import asyncio
import datetime as dt
import decimal
import json
import logging
import math
import time
import uuid
from zoneinfo import ZoneInfo

from . import db, nbstore, schedules, semantic
from .services import ApiError, Forbidden

log = logging.getLogger("studio.scorecards")
MAX_GOALS, KEEP_DAYS, HOUR = 50, 1100, 6
STANDS, FRESH, WAIT = 3, 300, 6   # a goal stands still from so many days on; when tables last changed: kept so long, waited for so long (seconds)
STATES = {"met": "on target", "risk": "at risk", "behind": "behind", "unknown": "no value yet"}

SCHEMA = """
create table if not exists scorecards (id integer primary key autoincrement, project_id text, name text, description text default '', goals text default '[]',
  snapshot text default '', updated_by text, updated_at real);
create unique index if not exists ux_scorecards on scorecards(project_id, name);
create table if not exists scorecard_values (scorecard_id integer, goal text, day text, value real, error text default '', note text default '', who text, at real,
  primary key (scorecard_id, goal, day));
create table if not exists scorecard_mine (scorecard_id integer, goal text, sub text, day text, value real, error text default '', at real,
  primary key (scorecard_id, goal, sub, day));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def forget_workspace(pid: str):
    db.x("delete from scorecard_mine where scorecard_id in (select id from scorecards where project_id=?)", pid)
    db.x("delete from scorecard_values where scorecard_id in (select id from scorecards where project_id=?)", pid)
    db.x("delete from scorecards where project_id=?", pid)


def today() -> str:
    return dt.datetime.now(ZoneInfo(schedules.TZ)).date().isoformat()


# ── the goals ─────────────────────────────────────────────────────────────
def number(v, what: str, optional=False):
    if v is None or str(v).strip() == "":
        if optional:
            return None
        raise ApiError(f"{what}: a number.")
    try:
        x = float(str(v).strip().replace(" ", ""))
    except ValueError:
        x = math.nan
    if not math.isfinite(x) or isinstance(v, bool):
        raise ApiError(f"{what}: a number, like 1000 or 0.25, not {str(v)[:40]!r}.")
    return x


def clean(pid: str, goals, have: list[dict]) -> list[dict]:
    """The goals as stored; one that keeps its id, or its name, keeps its history."""
    if not isinstance(goals, list) or len(goals) > MAX_GOALS:
        raise ApiError(f"Goals as a list, {MAX_GOALS} at most.")
    models = {m["id"]: m for m in semantic.list_for(pid)}
    byname, ids, out = {m["name"]: m["id"] for m in models.values()}, {g["id"] for g in have}, []
    for g in goals:
        if not isinstance(g, dict):
            raise ApiError("A goal is {name, model, measure, target, …}.")
        name = " ".join(str(g.get("name") or "").split())[:120]
        if not name:
            raise ApiError("Every goal needs a name.")
        if name.lower() in {x["name"].lower() for x in out}:
            raise ApiError(f"Two goals are called {name}.")
        mid = g.get("model_id") or byname.get(str(g.get("model") or "").strip().lower()) or 0
        if g.get("model") and not mid:
            raise ApiError(f"{name}: there's no semantic model called {str(g['model'])[:60]}.")
        try:
            mid = int(mid)
        except (TypeError, ValueError):
            raise ApiError(f"{name}: pick a semantic model.") from None
        measure = str(g.get("measure") or "").strip().lower() if mid else ""
        if mid:
            if mid not in models:
                raise ApiError(f"{name}: its semantic model isn't in this workspace.")
            if measure not in semantic.model(models[mid]).measures:
                raise ApiError(f"{name}: {models[mid]['name']} has no measure {measure[:60] or '(none picked)'}.")
        filters = g.get("filters") or []
        if not isinstance(filters, list) or len(filters) > 10 or any(not isinstance(f, dict) or not f.get("field") for f in filters):
            raise ApiError(f"{name}: filters as a list of {{field, op, value}}.")
        filters = [{"field": str(f["field"]).strip().lower()[:200], "op": str(f.get("op") or "=").lower(), **({"value": f["value"]} if "value" in f else {})} for f in filters]
        direction = str(g.get("direction") or "higher")
        if direction not in ("higher", "lower"):
            raise ApiError(f"{name}: higher or lower is better.")
        margin = number(g.get("margin") if g.get("margin") not in (None, "") else 10, f"{name}, margin")
        if not 0 <= margin <= 100:
            raise ApiError(f"{name}: the margin is 0 to 100 %.")
        due = str(g.get("due") or "").strip()
        try:
            due = due and dt.date.fromisoformat(due).isoformat()
        except ValueError:
            raise ApiError(f"{name}: the due date like 2026-12-31.") from None
        gid = g.get("id") if g.get("id") in ids else next((x["id"] for x in have if x["name"].lower() == name.lower()), None)
        if gid is None or gid in {x["id"] for x in out}:
            gid = uuid.uuid4().hex[:12]
        out.append({"id": gid, "name": name, "model_id": mid, "measure": measure, "filters": filters if mid else [], "target": number(g.get("target"), f"{name}, target"),
                    "direction": direction, "margin": margin, "due": due, "owner": " ".join(str(g.get("owner") or "").split())[:120], "unit": " ".join(str(g.get("unit") or "").split())[:12]})
    return out


def state(g: dict, value) -> str:
    if value is None:
        return "unknown"
    t, better = g["target"], value >= g["target"] if g["direction"] == "higher" else value <= g["target"]
    if better:
        return "met"
    return "risk" if abs(value - t) <= abs(t) * g["margin"] / 100 else "behind"


def show(v, unit: str = "") -> str:
    """A goal's value as people read it: unit "%" is percent points (95 → 95%), "ratio" a fraction (0.876 → 87.6%), a currency
    sign goes in front without a space ($57,225,431), any other unit after the number with a non-breaking space (12 orders)."""
    if v is None:
        return "—"
    if unit == "ratio":
        return f"{v * 100:,.1f}%"
    s = f"{v:,.0f}" if abs(v) >= 1000 or v == int(v) else f"{v:,.2f}".rstrip("0").rstrip(".")
    if unit in ("€", "$", "£"):
        return ("-" if v < 0 else "") + unit + s.lstrip("-")
    return f"{s}%" if unit == "%" else f"{s} {unit}" if unit else s


# ── kept in Studio ────────────────────────────────────────────────────────
def _amount(v: float, unit: str) -> str:
    """A difference between two values in words: of percentages in points (0.6 points), else as the values themselves."""
    if unit not in ("%", "ratio"):
        return show(abs(v), unit)
    n = abs(v) * (100 if unit == "ratio" else 1)
    return "less than 0.1 points" if 0 < n < 0.05 else f"{n:,.1f}".removesuffix(".0") + (" point" if round(n, 1) == 1 else " points")


def _since(day: str) -> str:
    """"yesterday", or the day ("12 Dec", with the year when it's another)."""
    d, now = dt.date.fromisoformat(day), dt.date.fromisoformat(today())
    return "yesterday" if d == now - dt.timedelta(days=1) else f"{d.day} {d:%b}" + (f" {d.year}" if d.year != now.year else "")


def words(g: dict, vals: list[dict], st: str) -> dict:
    """What's still missing, how it changed (or since which day it's the same) and how long is left, in words ("" when there's nothing
    to say). `stands`: a measured goal that shows the same value for STANDS days or more, and isn't met and due."""
    last = vals[-1]["value"] if vals else None
    gap = "" if last is None or st == "met" else f"{_amount(last - g['target'], g['unit'])} {'to go' if g['direction'] == 'higher' else 'above the target'}"
    changed, days = "", 0
    if len(vals) > 1:
        first = len(vals) - 1                              # (where the unbroken row of equal shown values begins)
        while first and (vals[first - 1]["value"] == last or show(vals[first - 1]["value"], g["unit"]) == show(last, g["unit"])):
            first -= 1
        if first < len(vals) - 1:
            changed = f"the same since {_since(vals[first]['day'])}"
            days = (dt.date.fromisoformat(vals[-1]["day"]) - dt.date.fromisoformat(vals[first]["day"])).days
        else:
            c = last - vals[-2]["value"]
            changed = ("+" if c > 0 else "−") + _amount(c, g["unit"]) + f" since {_since(vals[-2]['day'])}"
    left = (dt.date.fromisoformat(g["due"]) - dt.date.fromisoformat(today())).days if g["due"] else None
    stands = bool(g.get("model_id")) and days >= STANDS and not (st == "met" and left is not None and left <= 0)
    return {"gap": gap, "changed": changed, "stands": stands, "days_left": left, "left": "" if left is None or left < 0 else "due today" if left == 0 else f"{left} day{'' if left == 1 else 's'} left"}


def _row(r: dict) -> dict:
    return {**r, "goals": json.loads(r["goals"] or "[]")}


def list_for(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from scorecards where project_id=? order by name", pid)]


def get(pid: str, sid: int) -> dict:
    r = db.q("select * from scorecards where project_id=? and id=?", pid, sid)
    if not r:
        raise ApiError("Scorecard not found.")
    return _row(r[0])


def find(pid: str, name: str) -> dict:
    r = db.q("select * from scorecards where project_id=? and lower(name)=?", pid, str(name).strip().lower())
    if not r:
        raise ApiError(f"There's no scorecard called {str(name)[:80]} in this workspace.")
    return _row(r[0])


def save(pid: str, sid: int | None, name: str, description: str, goals, user) -> int:
    name = " ".join((name or "").split())
    if not name or len(name) > 100 or "/" in name:
        raise ApiError("Give the scorecard a name (100 characters at most, no /).")
    if db.q("select 1 from scorecards where project_id=? and lower(name)=? and id<>?", pid, name.lower(), sid or 0):
        raise ApiError(f"There's a scorecard called {name} already.")
    have = get(pid, sid)["goals"] if sid else []
    new = clean(pid, goals, have)
    vals = (name, " ".join((description or "").split())[:500], json.dumps(new), user.username, time.time())
    if sid:
        from . import audit
        audit.renamed(get(pid, sid)["name"], name)
        db.x("update scorecards set name=?, description=?, goals=?, updated_by=?, updated_at=? where project_id=? and id=?", *vals, pid, sid)
        keep = [g["id"] for g in new]
        for t in ("scorecard_values", "scorecard_mine"):
            db.x(f"delete from {t} where scorecard_id=? and goal not in ({','.join('?' * len(keep)) or chr(39) * 2})", sid, *keep)
        # what a goal measures changed: its numbers of before are of something else
        what = lambda g: (g["model_id"], g["measure"], json.dumps([{k: [str(x) for x in v] if isinstance(v, list) else str(v) for k, v in f.items()} for f in g["filters"]], sort_keys=True))   # noqa: E731
        old = {g["id"]: what(g) for g in have}
        for g in new:
            if g["id"] in old and old[g["id"]] != what(g):
                db.x("delete from scorecard_values where scorecard_id=? and goal=?", sid, g["id"])
                db.x("delete from scorecard_mine where scorecard_id=? and goal=?", sid, g["id"])
        return sid
    return db.x("insert into scorecards (name, description, goals, updated_by, updated_at, project_id) values (?,?,?,?,?,?)", *vals, pid)


def history(sid: int, goal: str, n: int = KEEP_DAYS) -> list[dict]:
    """A goal's days, oldest first."""
    return db.q("select day, value, error, note, who, at from scorecard_values where scorecard_id=? and goal=? order by day desc limit ?", sid, goal, n)[::-1]


def _mine(sid: int, goal: str, sub: str, n: int) -> list[dict]:
    """A viewer's own days of a measured goal (the notes stay the workspace's), oldest first."""
    notes = {d["day"]: d["note"] for d in history(sid, goal, n) if d["note"]}
    return [{**d, "note": notes.get(d["day"], ""), "who": "measured as you"} for d in db.q(
        "select day, value, error, at from scorecard_mine where scorecard_id=? and goal=? and sub=? order by day desc limit ?", sid, goal, sub, n)][::-1]


def board(x: dict, sub: str | None = None) -> list[dict]:
    """The goals with their last value, state, change and history; with sub, a viewer's own values of measured goals."""
    out, models = [], {m["id"]: m["name"] for m in semantic.list_for(x["project_id"])}
    for g in x["goals"]:
        h = _mine(x["id"], g["id"], sub, 400) if sub and g["model_id"] else history(x["id"], g["id"], 400)
        vals = [d for d in h if d["value"] is not None]
        last = vals[-1]["value"] if vals else None
        st = state(g, last)
        out.append({**g, "model": models.get(g["model_id"], "a deleted model" if g["model_id"] else ""), "history": h, "value": last, "state": st, "label": STATES[st],
                    "overdue": bool(g["due"] and g["due"] < today() and st != "met"), "text": show(last, g["unit"]), "target_text": show(g["target"], g["unit"]),
                    "change": last - vals[-2]["value"] if len(vals) > 1 else None, "day": vals[-1]["day"] if vals else "", "at": vals[-1]["at"] if vals else None, "error": h[-1]["error"] if h else "",
                    "note": next((d["note"] for d in reversed(h) if d["note"]), ""), "spark": spark(g, vals[-90:]), **words(g, vals, st)})
    return out


def spark(g: dict, vals: list[dict], w: int = 160, h: int = 36, text=None) -> dict | None:
    """Points of a goal's line and its target's, for an SVG."""
    if len(vals) < 2:
        return None
    nums = [v["value"] for v in vals] + [g["target"]]
    lo, hi = min(nums), max(nums)
    pad = (hi - lo) * 0.1 or abs(hi) * 0.1 or 1
    lo, hi = lo - pad, hi + pad
    days = [dt.date.fromisoformat(v["day"]).toordinal() for v in vals]
    x = lambda d: round(3 + (w - 6) * (d - days[0]) / max(days[-1] - days[0], 1), 1)      # noqa: E731
    y = lambda v: round(h - 3 - (h - 6) * (v - lo) / (hi - lo), 1)                        # noqa: E731
    pts = [{"x": x(d), "y": y(v["value"]), "day": v["day"], "text": text(v["value"]) if text else show(v["value"], g["unit"])} for d, v in zip(days, vals)]
    return {"w": w, "h": h, "line": " ".join(f"{p['x']},{p['y']}" for p in pts), "points": pts, "target": y(g["target"])}


# ── newer data than the numbers ───────────────────────────────────────────
def _clock(at: float, beside: float | None = None) -> str:
    """A time as people say it: "today at 06:03", "yesterday at 06:03", "on 12 Dec at 06:03"; only "at 08:37" on the day of `beside`."""
    zone = ZoneInfo(schedules.TZ)
    t = dt.datetime.fromtimestamp(at, zone)
    if beside is not None and dt.datetime.fromtimestamp(beside, zone).date() == t.date():
        return f"at {t:%H:%M}"
    day = t.date().isoformat()
    said = "today" if day == today() else _since(day)
    return ("" if said in ("today", "yesterday") else "on ") + f"{said} at {t:%H:%M}"


async def newer(user, pid: str, goals: list[dict]) -> str:
    """That data came in after these goals (board) were measured, in words; "" when it didn't, or it isn't known. Only what this person
    may read of the tables behind the models counts (tablestate reads them as them), and no table is named."""
    from . import dataline, status, tablestate
    measured: dict[int, float] = {}
    for g in goals:
        if g["model_id"] and g["at"]:
            measured[g["model_id"]] = min(measured.get(g["model_id"], g["at"]), g["at"])
    tables = {m: dataline.of_models(pid, [m]) for m in measured}
    names = sorted({t for ts in tables.values() for t in ts})
    if not names:
        return ""
    try:
        times = await asyncio.wait_for(status._cached(f"scorecard:{user.sub}:{','.join(names)}", FRESH, lambda: tablestate.changed(user, names)), WAIT)
    except (ApiError, asyncio.TimeoutError):
        return ""
    late = [(measured[m], max(got)) for m, ts in tables.items() if (got := [times[t] for t in ts if t in times]) and max(got) > measured[m]]
    if not late:
        return ""
    at, changed = min(a for a, _ in late), max(c for _, c in late)
    some = "These numbers were" if len(late) == len(measured) else "Some of these numbers were"
    return f"{some} measured {_clock(at)}; the tables behind them changed {_clock(changed, at)}."


# ── values ────────────────────────────────────────────────────────────────
def _put(sid: int, goal: str, value, error: str, who: str, note=None):
    db.x("insert into scorecard_values (scorecard_id, goal, day, value, error, note, who, at) values (?,?,?,?,?,?,?,?) on conflict(scorecard_id, goal, day) do update "
         "set value=coalesce(excluded.value, case when excluded.error <> '' then scorecard_values.value end), error=excluded.error, who=excluded.who, "
         "at=case when excluded.value is null and excluded.error <> '' and scorecard_values.value is not null then scorecard_values.at else excluded.at end, "   # (the value's)
         "note=case when ? then excluded.note else scorecard_values.note end",
         sid, goal, today(), value, error[:500], note or "", who, time.time(), note is not None)


async def _measure(user, pid: str, g: dict) -> float | None:
    x = semantic.get(pid, g["model_id"])
    r = await semantic.ask(user, x, [g["measure"]], (), g["filters"], limit=1)
    v = r["rows"][0][0] if r["rows"] else None
    if v is None:
        return None
    if isinstance(v, bool) or not isinstance(v, (int, float, decimal.Decimal)) or not math.isfinite(float(v)):
        raise ApiError(f"{g['measure']} isn't a number.")
    return float(v)


async def refresh(pid: str, sid: int, user=None, who: str = "schedule") -> dict:
    """Today's values of the measured goals: {"measured", "failed"}."""
    from . import quality
    x = get(pid, sid)
    out = {"measured": 0, "failed": []}
    todo = [g for g in x["goals"] if g["model_id"]]
    reader = await quality._reader(pid, user) if todo else None
    for g in todo:
        try:
            v = await asyncio.wait_for(_measure(reader, pid, g), 600)
            _put(sid, g["id"], v, "" if v is not None else "no value", who)
            out["measured"] += 1
        except (ApiError, asyncio.TimeoutError) as e:
            why = str(e)[:300] or "it took longer than 10 minutes"
            _put(sid, g["id"], None, why, who)
            out["failed"].append(f"{g['name']}: {why}")
    db.x("update scorecards set snapshot=? where id=?", today(), sid)
    db.x("delete from scorecard_values where scorecard_id=? and day < ?", sid, (dt.date.today() - dt.timedelta(days=KEEP_DAYS)).isoformat())
    return out


async def mine(user, pid: str, x: dict, again: bool = False) -> list[str]:
    """Measure the measured goals as this viewer (today's values, unless they have them already). What failed."""
    failed = []
    for g in x["goals"]:
        if not g["model_id"] or (not again and db.q("select 1 from scorecard_mine where scorecard_id=? and goal=? and sub=? and day=? and error=''",
                                                         x["id"], g["id"], user.sub, today())):
            continue
        try:
            v, why = await asyncio.wait_for(_measure(user, pid, g), 120), ""
            why = "" if v is not None else "no value"
        except (ApiError, asyncio.TimeoutError) as e:
            v, why = None, str(e)[:300] or "it took longer than 2 minutes"
            failed.append(f"{g['name']}: {why}")
        db.x("insert into scorecard_mine (scorecard_id, goal, sub, day, value, error, at) values (?,?,?,?,?,?,?) on conflict(scorecard_id, goal, sub, day) "
             "do update set value=excluded.value, error=excluded.error, at=excluded.at", x["id"], g["id"], user.sub, today(), v, why, time.time())
    db.x("delete from scorecard_mine where scorecard_id=? and day < ?", x["id"], (dt.date.today() - dt.timedelta(days=KEEP_DAYS)).isoformat())
    return failed


async def for_person(user, pid: str, x: dict, again: bool = False) -> tuple[list[dict], list[str], bool]:
    """(board, what failed, own): contributors and admins see the workspace's numbers, viewers their own."""
    if (await nbstore.access(user, pid))[1]:
        return board(x), [], False
    failed = await mine(user, pid, x, again)
    return board(x, user.sub), failed, True


async def check_in(user, pid: str, sid: int, goal: str, value="", note: str = "") -> None:
    """A value for today by hand (goals without a measure), and a note."""
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    g = next((g for g in get(pid, sid)["goals"] if g["id"] == goal or g["name"].lower() == str(goal).strip().lower()), None)
    if g is None:
        raise ApiError("That goal isn't on this scorecard.")
    v = number(value, "Value", optional=True)
    if g["model_id"] and v is not None:
        raise ApiError(f"{g['name']} is measured by its model: add a note only.")
    note = " ".join((note or "").split())[:500]
    if v is None and not note:
        raise ApiError("Give a value or a note.")
    r = db.q("select value, error from scorecard_values where scorecard_id=? and goal=? and day=?", sid, g["id"], today())
    if g["model_id"] and r:                               # (a note isn't a measurement: when it was measured stays)
        db.x("update scorecard_values set note=? where scorecard_id=? and goal=? and day=?", note, sid, g["id"], today())
        return
    _put(sid, g["id"], v if v is not None else (r[0]["value"] if r else None), r[0]["error"] if r else "", user.username, note if note else None)


async def daily(now: dt.datetime | None = None):
    now = now or dt.datetime.now(ZoneInfo(schedules.TZ))
    if now.hour < HOUR:
        return
    from . import pipelines as pl, recycle
    gone = recycle.workspaces()
    for r in db.q("select id, project_id from scorecards where coalesce(snapshot, '') <> ? and goals <> '[]'", now.date().isoformat()):
        if r["project_id"] in gone or pl.identity(r["project_id"]) is None:
            continue
        db.x("update scorecards set snapshot=? where id=?", now.date().isoformat(), r["id"])     # (one that fails isn't tried all day)
        try:
            await refresh(r["project_id"], r["id"])
        except Exception as e:                            # noqa: BLE001 — the others still get theirs
            log.warning("scorecard %s: %s", r["id"], e)


async def loop():
    while True:
        await asyncio.sleep(600)
        try:
            await daily()
        except Exception as e:                            # noqa: BLE001
            log.warning("scorecards: %s", e)


# ── as text (Git, deployment) ─────────────────────────────────────────────
def definition(x: dict, models: dict[int, str]) -> dict:
    return {"description": x["description"], "goals": [
        {"name": g["name"], **({"model": models.get(g["model_id"], ""), "measure": g["measure"], "filters": g["filters"]} if g["model_id"] else {}),
         **{k: g[k] for k in ("target", "direction", "margin", "due", "owner", "unit")}} for g in x["goals"]]}
