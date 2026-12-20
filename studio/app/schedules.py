"""Schedules are 5-field cron in the pipelines' time zone (or a schedule's own; runs.tick fires them). Studio
shows them as Fabric does: "Every day at 07:15", and builds them with a picker
(`_macros.html: schedule_picker`, `static/schedule.js`); any cron still works."""
import os
import re

from .services import ApiError

TZ = os.environ.get("PIPELINES_TIMEZONE") or "UTC"      # the platform's time zone (.env; UTC unless the installation sets another)
DAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
_FIELD = re.compile(r"^(\*|\d+(-\d+)?)(/\d+)?(,(\*|\d+(-\d+)?)(/\d+)?)*$")
_RANGES = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)]


def validate(cron: str) -> str:
    """'' (on demand) or a 5-field cron with numbers in range; returns it normalized."""
    cron = " ".join((cron or "").split())
    if not cron:
        return ""
    parts = cron.split(" ")
    if len(parts) != 5:
        raise ApiError("Schedule must be a 5-field cron expression, e.g. '15 7 * * *' (daily at 07:15).")
    for p, (lo, hi), what in zip(parts, _RANGES, ("minute", "hour", "day of month", "month", "day of week")):
        bad = ApiError(f"Schedule: the {what} field {p!r} isn't valid cron ({lo}–{hi}, *, lists, ranges, /step).")
        if not _FIELD.match(p):
            raise bad
        for item in p.split(","):
            base, _, step = item.partition("/")
            if step and not 1 <= int(step) <= hi:          # */0 would stop every schedule
                raise bad
            nums = [int(n) for n in base.split("-")] if base != "*" else []
            if any(not lo <= n <= hi for n in nums) or (len(nums) == 2 and nums[0] > nums[1]):
                raise bad
    return cron


def _days(f: str) -> list[int] | None:
    out = []
    for part in f.split(","):
        m = re.fullmatch(r"(\d)(?:-(\d))?", part)
        if not m:
            return None
        a, b = int(m[1]), int(m[2] or m[1])
        out += [d % 7 for d in range(a, b + 1)]
    return sorted(set(out))


def is_on(e: dict) -> bool:
    """Is a schedule switched on? (Absent = on; switched off it stays, and fires again once switched on.)"""
    v = (e or {}).get("on", True)
    return v.strip().lower() not in ("false", "off", "0", "no") if isinstance(v, str) else v is None or bool(v)


def entry(raw: dict) -> dict:
    """One of a pipeline's schedules: cron, time zone ("" = the platform's), first and last day; "on": false when
    switched off (only then: an entry that's on looks as it did before there was a switch)."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    cron = validate(str(raw.get("cron") or ""))
    if not cron:
        raise ApiError("A schedule needs a time (or remove it).")
    tz = str(raw.get("tz") or "").strip()
    if tz and tz != TZ:
        try:
            ZoneInfo(tz)
        except Exception:                            # noqa: BLE001 — unknown key, bad path, …
            raise ApiError(f"Unknown time zone {tz[:60]!r}; e.g. Europe/London or America/New_York.")
    out = {"cron": cron, "tz": "" if tz == TZ else tz, "start": "", "end": ""}
    for k in ("start", "end"):
        v = str(raw.get(k) or "").strip()
        if v:
            try:
                out[k] = dt.date.fromisoformat(v).isoformat()
            except ValueError:
                raise ApiError(f"A schedule's {k} date as YYYY-MM-DD.")
    if out["start"] and out["end"] and out["end"] < out["start"]:
        raise ApiError("A schedule ends before it starts.")
    if not is_on(raw):
        out["on"] = False
    return out


def active(e: dict, now=None) -> bool:
    """Is today (in the schedule's time zone) within its first and last day?"""
    import datetime as dt
    from zoneinfo import ZoneInfo
    tz = ZoneInfo(e.get("tz") or TZ)
    day = (now or dt.datetime.now(tz)).astimezone(tz).date().isoformat()
    return (not e.get("start") or day >= e["start"]) and (not e.get("end") or day <= e["end"])


def next_of(e: dict, n: int = 1, after=None) -> list:
    """The next times of a schedule, within its first and last day (none while it's switched off)."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    if not is_on(e):
        return []
    tz = ZoneInfo(e.get("tz") or TZ)
    at = after or dt.datetime.now(tz)
    if e.get("start"):
        first = dt.datetime.combine(dt.date.fromisoformat(e["start"]), dt.time(), tzinfo=tz) - dt.timedelta(minutes=1)
        at = max(at, first)
    return [t for t in next_runs(e["cron"], n, at, e.get("tz") or TZ) if active(e, t)]


def describe_entry(e: dict) -> str:
    text = describe(e["cron"], tz=False)
    if e.get("tz") or re.search(r"\d\d:\d\d|^cron |hours at", text):      # (a time of day: in which zone, the platform's if none)
        text += f" {e.get('tz') or TZ}"
    if e.get("start"):
        text += f", from {e['start']}"
    if e.get("end"):
        text += f", until {e['end']}"
    if not is_on(e):
        text += " (schedule off)"
    return text


def describe(cron: str | None, tz: bool = True) -> str:
    """Human-readable, for the shapes the picker makes; anything else is shown as cron."""
    if not cron:
        return "On demand"
    p = cron.split()
    suffix = f" ({TZ})" if tz else ""
    if len(p) != 5:
        return cron
    mi, h, dom, mon, dow = p
    if mon != "*":
        return f"cron {cron}{suffix}"
    if m := re.fullmatch(r"\*/(\d+)", mi):
        if h == dom == dow == "*":
            return f"Every {m[1]} minutes"
    if mi == "*" and h == dom == dow == "*":
        return "Every minute"
    if mi.isdigit() and dom == dow == "*" and (h == "*" or re.fullmatch(r"\*/\d+", h)):
        n = 1 if h == "*" else int(h[2:])
        every = "Every hour" if n == 1 else f"Every {n} hours"
        return f"{every} at :{int(mi):02d}" + ("" if n == 1 else suffix)
    if mi.isdigit() and re.fullmatch(r"\d+(,\d+)*", h):
        at = " and ".join(f"{int(x):02d}:{int(mi):02d}" for x in h.split(","))
        if dom == "*" and dow == "*":
            return f"Every day at {at}{suffix}"
        if dom == "*" and (ds := _days(dow)) is not None:
            if ds == [1, 2, 3, 4, 5]:
                return f"Weekdays at {at}{suffix}"
            if ds == [0, 6]:
                return f"Weekends at {at}{suffix}"
            names = [DAYS[d] for d in ds[1:] + ds[:1]] if ds and ds[0] == 0 else [DAYS[d] for d in ds]
            return f"Every {', '.join(names)} at {at}{suffix}"
        if dow == "*" and re.fullmatch(r"\d+(,\d+)*", dom):
            return f"Monthly on day {dom.replace(',', ', ')} at {at}{suffix}"
    return f"cron {cron}{suffix}"


def _expand(field: str, lo: int, hi: int) -> set[int]:
    out = set()
    for item in field.split(","):
        base, _, step = item.partition("/")
        if base == "*":
            a, b = lo, hi
        elif "-" in base:
            a, b = (int(x) for x in base.split("-"))
        else:
            a = int(base)
            b = hi if step else a                    # "5/15" = from 5 every 15
        out.update(range(a, b + 1, int(step) if step else 1))
    return out


def next_runs(cron: str | None, n: int = 1, after=None, tz_name: str = "") -> list:
    """The next `n` times (aware datetimes in TZ) a 5-field cron fires after `after` (default: now).
    Standard cron: when both day of month and day of week are restricted, either matches."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    if not cron:
        return []
    mi, h, dom, mon, dow = cron.split()
    M, H = _expand(mi, 0, 59), _expand(h, 0, 23)
    D, MO = _expand(dom, 1, 31), _expand(mon, 1, 12)
    W = {d % 7 for d in _expand(dow, 0, 7)}
    dom_any, dow_any = dom == "*", dow == "*"
    tz = ZoneInfo(tz_name or TZ)
    t = (after or dt.datetime.now(tz)).astimezone(tz).replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
    out, end = [], t + dt.timedelta(days=400)
    day = t.date()
    while len(out) < n and day <= end.date():
        wd = (day.weekday() + 1) % 7                 # cron: 0 = Sunday
        if not dom_any and not dow_any:
            ok = day.day in D or wd in W
        else:
            ok = (dom_any or day.day in D) and (dow_any or wd in W)
        if day.month in MO and ok:
            for hh in sorted(H):
                for mm in sorted(M):
                    c = dt.datetime(day.year, day.month, day.day, hh, mm, tzinfo=tz)
                    if c >= t:
                        out.append(c)
                        if len(out) == n:
                            return out
        day += dt.timedelta(days=1)
    return out
