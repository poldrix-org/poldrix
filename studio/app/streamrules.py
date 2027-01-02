"""Streaming alert rules: conditions on an eventstream's events, seen within seconds, with a state per key (Fabric Activator
rules on objects).

A rule looks at the events (JSON objects) of one stream that meet its conditions, per value of its key field (one machine,
one order; without a key: all together):
* event   every event that meets them;
* change  when an event meets them and the key's event before didn't (again after one that doesn't);
* stays   when they're met for so many seconds on end;
* window  a count, sum, average, minimum or maximum over the last so many seconds is above/below a value;
* absent  when no event that meets them came for so many seconds (a key is followed once it was seen).
An event that lacks a field of the conditions is left out. Times are the broker's, never in the future.

One thread per followed stream reads along and keeps what the rules know per key; that and how far it read are kept, so a
restart goes on where it was (windows fill up again). What fires is written down first, with the event it was, so an event
read twice fires once; then it acts, as an alert does (alerts.act), at most `per_hour` times an hour per rule.
A stream that's further behind than MAX_LAG is followed from its end again."""
import asyncio
import collections
import json
import math
import logging
import re
import threading
import time

from . import alerts, background, db, nbstore
from .services import ApiError, Forbidden

log = logging.getLogger("studio.streamrules")
KINDS = {"event": "every event that does", "change": "when it starts", "stays": "when it lasts", "window": "a total over time", "absent": "when nothing comes"}
OPS = {">": "above", ">=": "at least", "<": "below", "<=": "at most", "=": "is", "!=": "is not", "contains": "contains", "exists": "is there"}
FNS = ("count", "sum", "avg", "min", "max")
FIELD = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,62}(\.[A-Za-z_][A-Za-z0-9_-]{0,62}){0,5}$")
MAX_KEYS, MAX_WINDOW, MAX_LAG, KEEP_DAYS, BATCH = 10_000, 2_000, 100_000, 30, 500

FIRING = 3600                        # an alert fires for this long after its last event
SCHEMA = """
create table if not exists stream_rules (id integer primary key autoincrement, project_id text, name text, stream text, definition text, enabled integer default 1,
  error text default '', updated_by text, updated_at real);
create unique index if not exists ux_stream_rules on stream_rules(project_id, name);
create table if not exists stream_rule_state (rule_id integer, key text, data text, primary key (rule_id, key));
create table if not exists stream_rule_offsets (project_id text, stream text, offsets text, primary key (project_id, stream));
create table if not exists stream_rule_events (id integer primary key autoincrement, rule_id integer, key text, ident text, at real, event text, what text,
  status text default 'new', results text default '[]', unique (rule_id, key, ident));
create index if not exists ix_stream_rule_events on stream_rule_events(rule_id, at);
"""


def init():
    import sqlite3
    with db.conn() as c:
        c.executescript(SCHEMA)
        try:
            c.execute("alter table stream_rule_events add column acted_at real")     # (when it acted: "at" is the event's own time)
        except sqlite3.OperationalError:
            pass
        c.execute("delete from stream_rule_events where at < ?", (time.time() - KEEP_DAYS * 86400,))


def forget(rid: int):
    alerts.unclaim("stream", rid)
    for t in ("stream_rule_state", "stream_rule_events"):
        db.x(f"delete from {t} where rule_id=?", rid)
    db.x("delete from stream_rules where id=?", rid)


def forget_workspace(pid: str):
    for r in db.q("select id from stream_rules where project_id=?", pid):
        forget(r["id"])
    db.x("delete from stream_rule_offsets where project_id=?", pid)


# ── the rules ─────────────────────────────────────────────────────────────
def _num(v, what, lo, hi, default=None):
    if v in (None, "") and default is not None:
        return default
    try:
        x = float(str(v).strip())
    except (TypeError, ValueError):
        x = None
    if x is None or not lo <= x <= hi:
        raise ApiError(f"{what}: a number from {lo:g} to {hi:g}.")
    return int(x) if x == int(x) else x


def _field(v, what, optional=False) -> str:
    v = str(v or "").strip()
    if not v and optional:
        return ""
    if not FIELD.match(v):
        raise ApiError(f"{what}: a field of the event, like temperature or machine.id, not {v[:60]!r}.")
    return v


def _value(v):
    """A value as typed: a number, true/false, or text."""
    if isinstance(v, (int, float, bool)):
        return v
    s = str(v if v is not None else "").strip()
    if re.fullmatch(r"-?\d{1,15}(\.\d{1,10})?", s) and not re.match(r"-?0\d", s):    # (0042: an id, kept as text)
        return float(s) if "." in s else int(s)
    return {"true": True, "false": False}.get(s.lower(), s[:500])


def clean(d: dict, pid: str = "") -> dict:
    if not isinstance(d, dict):
        raise ApiError("A rule is {stream, kind, conditions, …}.")
    kind = str(d.get("kind") or "change")
    if kind not in KINDS:
        raise ApiError(f"A rule's kind is one of {', '.join(KINDS)}.")
    conds = []
    raw = d.get("conditions") or []
    if not isinstance(raw, list) or len(raw) > 10:
        raise ApiError("Conditions as a list, 10 at most.")
    for c in raw:
        if not isinstance(c, dict) or not str(c.get("field") or "").strip():
            continue
        op = str(c.get("op") or "=")
        if op not in OPS:
            raise ApiError(f"Compare with {', '.join(OPS)}.")
        v = _value(c.get("value"))
        if op in (">", ">=", "<", "<=") and (isinstance(v, bool) or not isinstance(v, (int, float))):
            raise ApiError(f"{c['field']}: {OPS[op]} needs a number.")
        conds.append({"field": _field(c["field"], "Condition"), "op": op, **({"value": v} if op != "exists" else {})})
    if not conds and kind in ("event", "change", "stays"):
        raise ApiError("Give at least one condition.")
    out = {"kind": kind, "conditions": conds, "key": _field(d.get("key"), "Key", optional=True), "cooldown": _num(d.get("cooldown"), "Quiet time", 0, 7 * 86400, 0),
           "per_hour": _num(d.get("per_hour"), "Times an hour", 1, 1000, 60)}
    if kind in ("stays", "window", "absent"):
        out["seconds"] = _num(d.get("seconds"), "Seconds", 1, 86400)
    if kind == "window":
        fn, op = str(d.get("fn") or "count"), str(d.get("op") or ">")
        if fn not in FNS or op not in (">", ">=", "<", "<="):
            raise ApiError(f"Over time: {', '.join(FNS)} is above, at least, below or at most a value.")
        out.update(fn=fn, op=op, value=_num(d.get("value"), "Value", -1e15, 1e15), field="" if fn == "count" else _field(d.get("field"), "Of field"))
    out["actions"] = alerts.clean(d.get("actions"), pid)
    out["webhook"] = str(d.get("webhook") or "").strip()
    if out["webhook"] and (not re.match(r"^https?://[^\s]+$", out["webhook"]) or len(out["webhook"]) > 1000):
        raise ApiError("The webhook is an http(s) URL.")
    if not out["actions"] and not out["webhook"]:
        raise ApiError("A rule needs something to do: a webhook, an email, a pipeline or a notebook.")
    return out


def describe(d: dict) -> str:
    conds = " and ".join(f"{c['field']} {OPS[c['op']]}" + (f" {c['value']}" if "value" in c else "") for c in d["conditions"])
    per = f" (per {d['key']})" if d["key"] else ""
    k, s = d["kind"], d.get("seconds")
    if k == "event":
        return f"every event with {conds}{per}"
    if k == "change":
        return f"when {conds} starts{per}"
    if k == "stays":
        return f"when {conds} for {s} s{per}"
    if k == "absent":
        return f"when no event{' with ' + conds if conds else ''} for {s} s{per}"
    return f"when the {d['fn']}{' of ' + d['field'] if d['field'] else ''} over {s} s is {OPS[d['op']]} {d['value']}{', events with ' + conds if conds else ''}{per}"


# ── what a rule sees ──────────────────────────────────────────────────────
def field(event, path: str):
    for p in path.split("."):
        if not isinstance(event, dict) or p not in event:
            return None
        event = event[p]
    return event


def compare(a, op: str, b) -> bool:
    if op in (">", ">=", "<", "<="):
        try:
            x = float(a) if not isinstance(a, bool) else None
        except (TypeError, ValueError):
            x = None
        if x is None or x != x:
            return False
        return {">": x > b, ">=": x >= b, "<": x < b, "<=": x <= b}[op]
    if op == "contains":
        return str(b) in (a if isinstance(a, list) else str(a)) or (isinstance(a, list) and b in a)
    same = a == b if isinstance(a, bool) == isinstance(b, bool) else False
    same = same or str(a) == str(b)
    return same if op == "=" else not same


def holds(conds: list[dict], event) -> bool | None:
    """Does an event meet the conditions? None: it lacks one of the fields."""
    ok = True
    for c in conds:
        v = field(event, c["field"])
        if c["op"] == "exists":
            ok = ok and v is not None
        elif v is None:
            return None
        else:
            ok = ok and compare(v, c["op"], c["value"])
    return ok


def total(fn: str, vals: list) -> float | None:
    if fn == "count":
        return len(vals)
    if not vals:
        return None
    return {"sum": sum, "min": min, "max": max, "avg": lambda v: sum(v) / len(v)}[fn](vals)


def kept(event) -> str:
    """An event as it's written down: of one that's too long, its short fields."""
    s = json.dumps(event, default=str)
    if len(s) <= 20_000:
        return s
    short, size = {}, 0
    for k, v in event.items() if isinstance(event, dict) else ():
        if len(str(k)) <= 200 and len(x := json.dumps(v, default=str)) <= 500 and size + len(x) < 15_000:
            short[k] = v
            size += len(x) + len(str(k)) * 2
    return json.dumps(short, default=str)


class Rule:
    """One rule with what it knows per key."""

    def __init__(self, rid: int, d: dict, states: dict | None = None, now: float | None = None):
        self.id, self.d, self.keys, self.dirty = rid, d, collections.OrderedDict(states or {}), set()
        if d["kind"] == "absent" and not d["key"] and "" not in self.keys:      # (nothing at all: counted from the rule's start)
            self.keys[""] = {"seen": now if now is not None else time.time()}
            self.dirty.add("")

    def _fire(self, key: str, st: dict, at: float, what: str, event, ident: str) -> list[dict]:
        if self.d["cooldown"] and at - st.get("fired", -1e18) < self.d["cooldown"]:
            return []
        st["fired"] = at
        return [{"rule": self.id, "key": key, "at": at, "what": what, "event": event, "ident": ident}]

    def feed(self, event, ts: float, ident: str) -> list[dict]:
        d, kind = self.d, self.d["kind"]
        if not isinstance(event, dict):
            return []
        key = ""
        if d["key"]:
            k = field(event, d["key"])
            if k is None or isinstance(k, (dict, list)):
                return []
            key = str(k)[:200]
        ok = holds(d["conditions"], event)
        if ok is None or (not ok and kind in ("event", "window", "absent")):
            return []
        st = self.keys.get(key)
        if st is None:
            if len(self.keys) >= MAX_KEYS:
                self.dirty.add(self.keys.popitem(last=False)[0])
            st = self.keys[key] = {}
        self.keys.move_to_end(key)
        self.dirty.add(key)
        if kind == "event":
            return self._fire(key, st, ts, "", event, ident)
        if kind == "change":
            was, st["on"] = st.get("on", False), ok
            return self._fire(key, st, ts, "", event, ident) if ok and not was else []
        if kind == "stays":
            if not ok:
                st.pop("since", None)
                st.pop("done", None)
                return []
            st.setdefault("since", ts)
            st["last"] = event
            return self._stays(key, st, ts)
        if kind == "absent":
            st["seen"], st["last"] = max(ts, st.get("seen", 0)), event
            st.pop("done", None)
            return []
        v = 1 if d["fn"] == "count" else field(event, d["field"])
        try:
            v = float(v)
        except (TypeError, ValueError):
            return []
        if v != v:
            return []
        st.setdefault("from", ts)
        st.setdefault("w", []).append([ts, v])
        st["last"], st["ident"] = event, ident
        return self._window(key, st, ts, ident)

    def refill(self, event, ts: float):
        """An event from before a restart, read again: a window is what it was (nothing fires)."""
        d = self.d
        if d["kind"] != "window" or not isinstance(event, dict) or not holds(d["conditions"], event):
            return
        k = field(event, d["key"]) if d["key"] else ""
        st = self.keys.get(str(k)[:200]) if k is not None else None
        v = 1 if d["fn"] == "count" else field(event, d["field"])
        try:
            v = float(v)
        except (TypeError, ValueError):
            return
        if st is not None and v == v:
            st.setdefault("w", []).append([ts, v])

    def _stays(self, key, st, now) -> list[dict]:
        if "since" in st and not st.get("done") and now - st["since"] >= self.d["seconds"]:
            st["done"] = True
            self.dirty.add(key)
            return self._fire(key, st, now, f"for {now - st['since']:.0f} s", st.get("last"), f"stays:{st['since']:.3f}")
        return []

    def _window(self, key, st, now, ident) -> list[dict]:
        d, w = self.d, st.get("w") or []
        keep = [x for x in w if x[0] > now - d["seconds"]][-MAX_WINDOW:]
        if len(keep) != len(w):
            self.dirty.add(key)
        st["w"] = keep
        if d["op"] in ("<", "<=") and now - st.get("from", now) < d["seconds"]:
            return []                                      # (a window that isn't full yet says nothing about too little)
        v = total(d["fn"], [x[1] for x in keep])
        on, was = v is not None and compare(v, d["op"], d["value"]), st.get("on", False)
        if on != was:
            st["on"] = on
            self.dirty.add(key)
        return self._fire(key, st, now, f"{d['fn']} {v:g}", st.get("last"), f"window:{ident}") if on and not was else []

    def tick(self, now: float) -> list[dict]:
        """Time passed (only when the stream has been read up to its end)."""
        kind, out = self.d["kind"], []
        if kind not in ("stays", "window", "absent"):
            return out
        for key, st in list(self.keys.items()):
            if kind == "stays":
                out += self._stays(key, st, now)
            elif kind == "window":
                if st.get("w") or st.get("on"):
                    # (a key that fell silent: "below" may start to hold as the window empties)
                    out += self._window(key, st, now, f"{st.get('ident', '')}:{len(st.get('w') or [])}")
            elif not st.get("done") and now - st.get("seen", now) >= self.d["seconds"]:
                st["done"] = True
                self.dirty.add(key)
                out += self._fire(key, st, now, f"nothing for {now - st['seen']:.0f} s", st.get("last"), f"absent:{st['seen']:.3f}")
        return out

    def stored(self) -> list[tuple]:
        """What changed since last time: (rule, key, data or None)."""
        out = []
        for k in self.dirty:
            st = self.keys.get(k)
            out.append((self.id, k, None if st is None else json.dumps({n: v for n, v in st.items() if n != "w"})))
        self.dirty = set()
        return out


# ── kept in Studio ────────────────────────────────────────────────────────
def _row(r: dict) -> dict:
    return {**r, "definition": json.loads(r["definition"])}


def list_for(pid: str, stream: str = "") -> list[dict]:
    return [_row(r) for r in db.q("select * from stream_rules where project_id=?" + (" and stream=?" if stream else "") + " order by name", pid, *([stream] if stream else []))]


def get(pid: str, rid: int) -> dict:
    r = db.q("select * from stream_rules where project_id=? and id=?", pid, rid)
    if not r:
        raise ApiError("Rule not found.")
    return _row(r[0])


def find(pid: str, name: str) -> dict:
    r = db.q("select * from stream_rules where project_id=? and lower(name)=?", pid, str(name).strip().lower())
    if not r:
        raise ApiError(f"There's no streaming alert called {str(name)[:80]}.")
    return _row(r[0])


async def save(user, pid: str, rid: int | None, name: str, stream: str, definition: dict, enabled: bool = True) -> int:
    from . import realtime as rt
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("You're a viewer in this workspace; ask an admin or contributor.")
    name = " ".join((name or "").split())
    if not name or len(name) > 100:
        raise ApiError("Give the rule a name (100 characters at most).")
    if rt.info(pid) is None or stream not in {t["short"] for t in await rt.topics(pid)}:
        raise ApiError(f"There's no eventstream called {str(stream)[:80]} in this workspace.")
    if db.q("select 1 from stream_rules where project_id=? and lower(name)=? and id<>?", pid, name.lower(), rid or 0):
        raise ApiError(f"There's a streaming alert called {name} already.")
    d = clean(definition, pid)
    if any(a["kind"] in ("pipeline", "notebook") for a in d["actions"]):
        from . import pipelines as pl
        if pl.identity(pid) is None:
            raise ApiError("Pipelines and notebooks run as the workspace identity: create it first (Settings).")
    await alerts.check(pid, [{"kind": "alert", "actions": json.dumps(d["actions"])}])
    vals = (name, stream, json.dumps(d), 1 if enabled else 0, "", user.username, time.time())
    if rid:
        old = get(pid, rid)
        from . import audit
        audit.renamed(old["name"], name)
        db.x("update stream_rules set name=?, stream=?, definition=?, enabled=?, error=?, updated_by=?, updated_at=? where project_id=? and id=?", *vals, pid, rid)
        same = ("kind", "conditions", "key", "seconds", "fn", "field", "op", "value")
        if old["stream"] != stream or any(old["definition"].get(k) != d.get(k) for k in same):
            db.x("delete from stream_rule_state where rule_id=?", rid)          # another rule: it starts afresh
            alerts.unclaim("stream", rid)
        alerts.unclaim("stream", rid, "error")                                   # (its error is gone, until it comes back)
    else:
        rid = db.x("insert into stream_rules (name, stream, definition, enabled, error, updated_by, updated_at, project_id) values (?,?,?,?,?,?,?,?)", *vals, pid)
    _changed.set()
    return rid


def switch(pid: str, rid: int, on: bool):
    get(pid, rid)
    db.x("update stream_rules set enabled=?, error='' where project_id=? and id=?", 1 if on else 0, pid, rid)
    alerts.unclaim("stream", rid)
    if on:
        db.x("delete from stream_rule_state where rule_id=?", rid)
    _changed.set()


def events(rid: int, n: int = 30) -> list[dict]:
    return [{**e, "results": json.loads(e["results"] or "[]")} for e in db.q("select * from stream_rule_events where rule_id=? order by id desc limit ?", rid, n)]


def failed(e: dict) -> bool:
    """Whether something an event (with_runs()) made its rule do went wrong: the action itself, or the run it started."""
    return any(not r.get("ok") or (r.get("run") or {}).get("status") == "FAILURE" for r in e["results"])


def tally(rid: int, evs: list[dict]) -> dict | None:
    """How often a rule fired since its oldest event still kept: {"n", "days", "failed": how many of `evs`, its latest}; None: never."""
    r = db.q("select count(*) n, min(at) first from stream_rule_events where rule_id=?", rid)[0]
    return {"n": r["n"], "days": max(1, math.ceil((time.time() - r["first"]) / 86400)), "failed": sum(map(failed, evs))} if r["n"] else None


def keys(rid: int, n: int = 50) -> list[dict]:
    return [{"key": r["key"], **json.loads(r["data"])} for r in db.q("select key, data from stream_rule_state where rule_id=? limit ?", rid, n)]


async def test(pid: str, stream: str, definition: dict, n: int = 1000) -> dict:
    """What a rule would have done with the last events of its stream (nothing is sent)."""
    from . import realtime as rt
    r = rt.info(pid)
    if r is None:
        raise ApiError("Real-time isn't enabled in this workspace.")
    d = clean(definition, pid)
    ends = (await rt.read_from(pid, stream, None, 0, 0))[1]
    got, _, _ = await rt.read_from(pid, stream, {p: max(0, o - n) for p, o in ends.items()}, n, 4_000_000)
    got.sort(key=lambda x: x[1])
    rule, fired = Rule(0, d, now=got[0][1] if got else time.time()), []
    for i, (text, at) in enumerate(got):
        fired += rule.tick(at) if d["kind"] in ("stays", "absent") else []
        fired += rule.feed(_json(text), at, str(i))
    fired += rule.tick(time.time())
    return {"events": len(got), "met": sum(1 for t, _ in got if holds(d["conditions"], _json(t))), "keys": len(rule.keys), "fired": fired}


def said(v, most: int = 80) -> str:
    """A value of an event as text, short; "" when there is none."""
    t = "" if v is None else v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, default=str)
    return t if len(t) <= most else t[:most - 1] + "…"


def tested(d: dict) -> list[str]:
    """The fields a rule looks at: its key, the one it adds up, then those of its conditions."""
    return list(dict.fromkeys(f for f in (d.get("key"), d.get("field"), *(c["field"] for c in d["conditions"])) if f))


def shown(d: dict, e: dict) -> dict:
    """What fired, to read: {"key": which one, "values": [(field, value)] of what the rule tests, "same": those a condition fixes to one
    value, "full": the whole event ("" when nothing came with it)}. Fields go by what the rule tests, never by their names."""
    event = _json(e["event"])
    fixed = {c["field"] for c in d["conditions"] if c["op"] == "="}
    got = [(f, said(field(event, f))) for f in tested(d) if f != d["key"] and field(event, f) is not None]
    return {"key": said(e["key"]), "values": [x for x in got if x[0] not in fixed], "same": [x for x in got if x[0] in fixed],
            "full": json.dumps(event, indent=2, ensure_ascii=False) if event is not None else "" if e["event"] in (None, "", "null") else str(e["event"])}


_RUN = re.compile(r"^(.*): run ([0-9a-f]{8})$", re.S)


def with_runs(pid: str, evs: list[dict]) -> list[dict]:
    """Events (events()) whose results name the run they started, as {name, url, status}, when it's one of this workspace's and still
    known; a run in another workspace, or one that's gone, stays as the text says."""
    found = {m[2] for e in evs for r in e["results"] if r.get("ok") and (m := _RUN.match(str(r.get("text") or "")))}
    runs = {r["id"][:8]: r for r in db.q("select r.id, r.pipeline_id, r.status from runs r join pipelines p on p.id=r.pipeline_id and p.project_id=r.workspace_id "
                                         "where r.workspace_id=? and substr(r.id, 1, 8) in (select value from json_each(?))", pid, json.dumps(sorted(found)))} if found else {}
    from . import approvals
    paused = approvals.paused_runs([r["id"] for r in runs.values() if r["status"] == "FAILURE"]) if runs else {}

    def one(r):
        m = _RUN.match(str(r.get("text") or "")) if r.get("ok") else None
        x = runs.get(m[2]) if m else None
        return {**r, "run": {"name": m[1], "url": f"/w/{pid}/pipelines/{x['pipeline_id']}/runs/{x['id']}", "status": paused.get(x["id"], x["status"])}} if x else r
    return [{**e, "results": [one(r) for r in e["results"]]} for e in evs]


def _json(text):
    try:
        return json.loads(text)
    except (ValueError, RecursionError):
        return None


# ── following the streams ─────────────────────────────────────────────────
_changed = threading.Event()
_followers: dict[tuple, "Follower"] = {}
_loop: asyncio.AbstractEventLoop | None = None


class Follower(threading.Thread):
    """Reads one stream for the rules on it."""

    def __init__(self, pid: str, stream: str):
        super().__init__(daemon=True, name=f"rules {pid[:8]} {stream}")
        self.pid, self.stream, self.stop, self.reload = pid, stream, threading.Event(), threading.Event()
        self.rules: dict[int, Rule] = {}
        self.offsets: dict[str, int] = {}
        self.live: dict[str, int] = {}                     # where new events start (before it: read again for the windows)
        self.ends: set[int] | None = None                  # partitions read up to their end (None: not known, as in tests)
        self.high = lambda p: -1                           # where a partition ended when it was last read from the broker
        self.newest: dict[str, float] = {}                 # the time of the last event read, per partition
        self.refilling: set[str] = set()                   # partitions that still read what's needed for the windows
        self.waiting: list[tuple] = []                     # new events that wait for that (partition, offset, event, time, id)
        self.saved, self.moved = time.monotonic(), False

    def load(self):
        """The rules as they're now; those that didn't change keep what they know."""
        self.reload.clear()
        rows = {r["id"]: r for r in list_for(self.pid, self.stream) if r["enabled"]}
        for rid in set(self.rules) - set(rows):
            del self.rules[rid]
        same = ("kind", "conditions", "key", "seconds", "fn", "field", "op", "value")
        for rid, r in rows.items():
            have, st = self.rules.get(rid), {x["key"]: json.loads(x["data"]) for x in db.q("select key, data from stream_rule_state where rule_id=?", rid)}
            if have is None:
                self.rules[rid] = Rule(rid, r["definition"], st)
            elif any(have.d.get(k) != r["definition"].get(k) for k in same):
                db.x("delete from stream_rule_state where rule_id=?", rid)
                self.rules[rid] = Rule(rid, r["definition"])
            else:
                have.d = r["definition"]

    def run(self):
        from confluent_kafka import Consumer, TopicPartition
        from . import realtime as rt
        c = None
        try:
            r = rt.info(self.pid)
            if r is None:
                return
            topic = r["prefix"] + self.stream
            c = Consumer({**rt._client_conf(r), "group.id": f"{r['prefix']}studio-rules", "enable.auto.commit": False, "enable.partition.eof": True, "auto.offset.reset": "latest",
                          "fetch.wait.max.ms": 200, "queued.max.messages.kbytes": 16384})
            self.load()
            md = c.list_topics(topic, timeout=10).topics.get(topic)
            if md is None or md.error or not md.partitions:
                raise ApiError(f"There's no eventstream called {self.stream} any more.")
            row = db.q("select offsets from stream_rule_offsets where project_id=? and stream=?", self.pid, self.stream)
            was, parts = json.loads(row[0]["offsets"]) if row else {}, []
            for p in md.partitions:
                lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                at = int(was.get(str(p), hi))
                if at > hi or at < lo or hi - at > MAX_LAG:
                    at = hi                                # (made anew, expired, or too far behind: from the end)
                self.offsets[str(p)] = self.live[str(p)] = at
                parts.append(TopicPartition(topic, p, at))
            back = max([x.d["seconds"] for x in self.rules.values() if x.d["kind"] == "window" and x.keys] or [0])
            if back:                                       # (windows aren't kept: their events are read again)
                for tp in c.offsets_for_times([TopicPartition(topic, t.partition, int((time.time() - back) * 1000)) for t in parts], timeout=10):
                    t = next(x for x in parts if x.partition == tp.partition)
                    if 0 <= tp.offset < t.offset:
                        t.offset = max(tp.offset, t.offset - MAX_LAG)
            self.ends = set()
            self.refilling = {str(t.partition) for t in parts if t.offset < self.live[str(t.partition)]}
            self.high = lambda p: c.get_watermark_offsets(TopicPartition(topic, p), cached=True)[1]
            c.assign(parts)
            db.x("delete from alert_claims where kind='stream' and state='error' and ref in (select id from stream_rules where project_id=? and stream=? and error<>'')", self.pid, self.stream)
            db.x("update stream_rules set error='' where project_id=? and stream=? and error<>''", self.pid, self.stream)
            while not self.stop.is_set():
                if self.reload.is_set():
                    self.load()
                self.step(c.consume(BATCH, timeout=0.5))
            self.save(force=True)
        except Exception as e:                             # noqa: BLE001 — said on the rules, tried again by the loop
            log.warning("rules on %s of %s: %s", self.stream, self.pid, e)
            db.x("update stream_rules set error=? where project_id=? and stream=? and enabled=1", (str(e) or type(e).__name__)[:300], self.pid, self.stream)
        finally:
            if c is not None:
                c.close()

    def step(self, msgs, now: float | None = None):
        fired, n, now = [], 0, now if now is not None else time.time()
        for m in msgs:
            if m.error():
                if self.ends is not None:
                    from confluent_kafka import KafkaError
                    if m.error().code() == KafkaError._PARTITION_EOF:
                        self.ends.add(m.partition())
                        self.refilling.discard(str(m.partition()))
                    elif m.error().code() in (KafkaError._ALL_BROKERS_DOWN, KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._UNKNOWN_PARTITION):
                        raise ApiError(f"the stream can't be read: {m.error().str()}")     # (started again; silence isn't "nothing came")
                continue
            n += 1
            if self.ends is not None:
                self.ends.discard(m.partition())
            ts = min(m.timestamp()[1] / 1000, now) if m.timestamp()[1] > 0 else now
            event, ident = _json((m.value() or b"").decode(errors="replace")), f"{m.partition()}:{m.offset()}"
            p, live = str(m.partition()), self.live.get(str(m.partition()), 0)
            self.newest[p] = max(ts, self.newest.get(p, 0))
            if m.offset() < live:
                for rule in self.rules.values():
                    rule.refill(event, ts)
            else:
                self.waiting.append((p, m.offset(), event, ts, ident))
            if m.offset() + 1 >= live:
                self.refilling.discard(p)
        if not self.refilling:                             # (a window is whole again before anything is judged by it)
            for p, offset, event, ts, ident in self.waiting:
                for rule in self.rules.values():
                    fired += rule.feed(event, ts, ident)
                self.offsets[p] = offset + 1
                self.moved = True
            self.waiting = []
            at = self._until(now, n)
            if at is not None:
                for rule in self.rules.values():
                    fired += rule.tick(at)
        if fired:
            self.record(fired)
        self.save(force=bool(fired))

    def _until(self, now: float, n: int) -> float | None:
        """Up to when the stream is known: now, when it's read to its end; on a partition that isn't, its newest event. (A busy
        partition may never be at its end: its events tell the time.)"""
        if self.ends is None:
            return now if n < BATCH else None
        out = now
        for p in self.live:
            hi = self.high(int(p))
            if int(p) in self.ends or (n < BATCH and 0 <= hi <= self.offsets.get(p, 0)):
                continue
            if p not in self.newest:
                return None
            out = min(out, self.newest[p])
        return out

    def record(self, fired: list[dict]):
        """Written down once each; then Studio acts."""
        new = 0
        with db.conn() as c:
            for rid in {f["rule"] for f in fired}:          # (it was quiet: who had it before doesn't have what fires now)
                last = c.execute("select at from stream_rule_events where rule_id=? order by id desc limit 1", (rid,)).fetchone()
                if not last or min(f["at"] for f in fired if f["rule"] == rid) - last[0] >= FIRING:
                    c.execute("delete from alert_claims where kind='stream' and ref=? and state='firing'", (rid,))
            for f in fired:
                new += c.execute("insert or ignore into stream_rule_events (rule_id, key, ident, at, event, what) values (?,?,?,?,?,?)",
                                 (f["rule"], f["key"], f["ident"], f["at"], kept(f["event"]), f["what"])).rowcount
        if new and _loop is not None and _loop.is_running():
            asyncio.run_coroutine_threadsafe(act(), _loop)

    def save(self, force=False):
        if not force and time.monotonic() - self.saved < 2:
            return
        self.saved = time.monotonic()
        changed = [x for r in self.rules.values() for x in r.stored()]
        if not changed and not self.moved:
            return
        with db.conn() as c:
            for rid, key, data in changed:
                if data is None:
                    c.execute("delete from stream_rule_state where rule_id=? and key=?", (rid, key))
                else:
                    c.execute("insert into stream_rule_state (rule_id, key, data) select ?, ?, ? where exists (select 1 from stream_rules where id=?) "
                              "on conflict(rule_id, key) do update set data=excluded.data", (rid, key, data, rid))
            c.execute("insert into stream_rule_offsets (project_id, stream, offsets) values (?,?,?) on conflict(project_id, stream) do update set offsets=excluded.offsets",
                      (self.pid, self.stream, json.dumps(self.offsets)))
        self.moved = False


_acting = asyncio.Lock()


async def act():
    """What fired and wasn't acted on yet."""
    from .config import PUBLIC_URL
    async with _acting:
        for e in db.q("select * from stream_rule_events where status='new' order by id limit 200"):
            row = db.q("select * from stream_rules where id=?", e["rule_id"])
            if not row:
                db.x("delete from stream_rule_events where id=?", e["id"])
                continue
            r = _row(row[0])
            d = r["definition"]
            if not r["enabled"]:                           # turned off since: what it found isn't acted on
                db.x("update stream_rule_events set status='held', results=? where id=?", json.dumps([{"action": "held back", "ok": True, "text": "the rule was turned off"}]), e["id"])
                continue
            hour = db.q("select count(*) n from stream_rule_events where rule_id=? and status='done' and acted_at > ?", r["id"], time.time() - 3600)[0]["n"]
            if hour >= d["per_hour"]:
                db.x("update stream_rule_events set status='held', results=? where id=?", json.dumps([{"action": "held back", "ok": True, "text": f"it acted {d['per_hour']} times this hour"}]), e["id"])
                continue
            # (first noted as done: one that fails halfway, or stops Studio, isn't done twice)
            db.x("update stream_rule_events set status='done', acted_at=? where id=?", time.time(), e["id"])
            event = _json(e["event"] or "null")
            rows = [event] if isinstance(event, dict) else []
            who = f"{d['key']} {e['key']}: " if d["key"] else ""
            subject = f"{r['name']}: {who}{e['what'] or describe(d)}"[:200]
            try:
                results = await alerts.act(r["project_id"], r["name"], d["actions"], rows, 1, subject, f"{PUBLIC_URL}/w/{r['project_id']}/rules/{r['id']}", f"rule-{e['id']}", {"poldrix/after-rule": str(r["id"])}, 0,
                                           webhook=d["webhook"], extra={"key": e["key"], "what": e["what"]})
            except Exception as x:                         # noqa: BLE001
                results = [{"action": "act", "ok": False, "text": str(x)[:300]}]
            db.x("update stream_rule_events set results=? where id=?", json.dumps(results), e["id"])
        if db.q("select 1 from stream_rule_events where status='new' limit 1"):
            asyncio.get_running_loop().call_later(0.1, lambda: background.start(act()))


def wanted() -> set[tuple]:
    from . import realtime as rt, recycle
    gone = recycle.workspaces()
    return {(r["project_id"], r["stream"]) for r in db.q("select distinct project_id, stream from stream_rules where enabled=1")
            if r["project_id"] not in gone and rt.info(r["project_id"]) is not None and r["stream"] not in recycle.names(r["project_id"], "eventstream")}


def manage(now: float, tried: dict):
    """Followers for the streams that have rules; one that stopped is tried again after half a minute."""
    want, changed = wanted(), _changed.is_set()
    _changed.clear()
    for k in list(_followers):
        f = _followers[k]
        if k not in want:
            f.stop.set()
            del _followers[k]
            if not db.q("select 1 from stream_rules where project_id=? and stream=? and enabled=1", *k):
                db.x("delete from stream_rule_offsets where project_id=? and stream=?", *k)
        elif changed:
            f.reload.set()
    for k in want:
        f = _followers.get(k)
        if (f is None or not f.is_alive()) and now - tried.get(k, -1e9) >= (0 if f is None else 30):
            tried[k] = now
            _followers[k] = Follower(*k)
            _followers[k].start()


async def loop():
    global _loop
    _loop, tried = asyncio.get_running_loop(), {}
    try:
        await act()
    except Exception as e:                                 # noqa: BLE001
        log.warning("streaming alerts: %s", e)
    while True:
        try:
            manage(time.monotonic(), tried)
        except Exception as e:                             # noqa: BLE001
            log.warning("streaming alerts: %s", e)
        for _ in range(10):
            await asyncio.sleep(0.5)
            if _changed.is_set():
                break
