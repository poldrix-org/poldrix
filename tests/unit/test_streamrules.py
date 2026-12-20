"""Streaming alert rules: conditions, state per key, each kind, what's kept over a restart, and acting once."""
import asyncio
import json
import time

import pytest

from app import alerts, db, nbstore, pipelines as pl, realtime as rt, recycle, streamrules as sr
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run
HOT = [{"field": "temp", "op": ">", "value": 80}]
base = {"webhook": "https://x.example/y"}


def rule(now=0.0, **d):
    return sr.Rule(1, sr.clean({**base, **d}), now=now)


def play(r, *events):
    """(time, event) fed in turn; the times it fired."""
    out = []
    for i, (t, e) in enumerate(events):
        out += r.feed(e, t, f"0:{i}")
    return [(f["key"], f["at"]) for f in out]


def test_rules_are_checked():
    d = sr.clean({**base, "kind": "stays", "seconds": "30", "key": "m.id", "conditions": [{"field": "temp", "op": ">", "value": "80.5"}, {"field": "", "op": "=", "value": ""}]})
    assert d["conditions"] == [{"field": "temp", "op": ">", "value": 80.5}] and d["seconds"] == 30 and d["per_hour"] == 60 and sr.clean(d) == d
    assert sr.describe(d) == "when temp above 80.5 for 30 s (per m.id)"
    for bad, msg in (({"kind": "x"}, "kind"), ({"conditions": []}, "one condition"), ({"conditions": [{"field": "a b", "op": "="}]}, "field of the event"), ({"conditions": [{"field": "a", "op": "~"}]}, "Compare"),
                     ({"conditions": [{"field": "a", "op": ">", "value": "hot"}]}, "a number"), ({"kind": "stays", "conditions": HOT}, "Seconds"), ({"kind": "window", "seconds": 5, "fn": "median", "op": ">", "value": 1}, "Over time"),
                     ({"kind": "window", "seconds": 5, "fn": "avg", "op": ">", "value": 1}, "Of field"), ({"conditions": HOT, "webhook": ""}, "something to do"), ({"conditions": HOT, "webhook": "ftp://x"}, "http"), ({"conditions": HOT, "per_hour": 0}, "Times an hour")):
        with pytest.raises(ApiError, match=msg):
            sr.clean({**base, **bad})


def test_conditions():
    h = lambda op, v, e: sr.holds([{"field": "a.b", "op": op, "value": v}], e)                  # noqa: E731
    assert h(">", 5, {"a": {"b": 6}}) and h(">", 5, {"a": {"b": "6.5"}}) and not h(">", 5, {"a": {"b": "warm"}}) and h(">", 5, {"a": {}}) is None and not h(">", 0, {"a": {"b": True}})
    assert h("=", 1, {"a": {"b": "1"}}) and h("=", True, {"a": {"b": True}}) and h("!=", "x", {"a": {"b": "y"}}) and h("contains", "rr", {"a": {"b": "error"}}) and h("contains", 2, {"a": {"b": [1, 2]}})
    assert sr.holds([{"field": "z", "op": "exists"}], {}) is False


def test_when_it_starts_per_key():
    r = rule(kind="change", key="m", conditions=HOT)
    assert play(r, (1, {"m": "a", "temp": 90}), (2, {"m": "a", "temp": 95}), (3, {"m": "b", "temp": 90}), (4, {"m": "a", "temp": 70}), (5, {"m": "a", "temp": 99}), (6, {"m": "a"}), (7, {"m": "a", "temp": 99}),
                (8, "text"), (9, {"temp": 99}), (10, {"m": {"x": 1}, "temp": 99})) == [("a", 1), ("b", 3), ("a", 5)]
    r = rule(kind="event", conditions=HOT, cooldown=10)
    assert play(r, (1, {"temp": 90}), (5, {"temp": 90}), (12, {"temp": 90}), (13, {"temp": 1})) == [("", 1), ("", 12)]


def test_when_it_lasts():
    r = rule(kind="stays", seconds=10, key="m", conditions=HOT)
    assert play(r, (0, {"m": 1, "temp": 90}), (5, {"m": 1, "temp": 91})) == [] and r.tick(9) == []
    f = r.tick(10)
    assert len(f) == 1 and f[0]["what"] == "for 10 s" and f[0]["event"]["temp"] == 91 and r.tick(50) == []
    assert play(r, (60, {"m": 1, "temp": 10}), (61, {"m": 1, "temp": 90}), (80, {"m": 1, "temp": 90})) == [("1", 80)]


def test_totals_over_time():
    r = rule(kind="window", seconds=10, fn="count", op=">=", value=3, conditions=HOT)
    assert play(r, (1, {"temp": 90}), (2, {"temp": 90}), (3, {"temp": 1}), (4, {"temp": 90}), (5, {"temp": 90})) == [("", 4)]
    assert r.tick(30) == [] and play(r, (31, {"temp": 90}), (32, {"temp": 90}), (33, {"temp": 90})) == [("", 33)]
    r = rule(kind="window", seconds=10, fn="avg", field="temp", op=">", value=50, key="m")
    assert play(r, (1, {"m": 1, "temp": 40}), (2, {"m": 1, "temp": 70}), (3, {"m": 1, "temp": "x"}), (20, {"m": 1, "temp": 10})) == [("1", 2)]
    r = rule(kind="window", seconds=10, fn="count", op="<", value=2)               # (fewer than two in the last 10 s)
    assert play(r, (1, {}), (2, {})) == []                                          # (the window isn't full yet)
    assert [f["what"] for f in r.tick(11.5)] == ["count 1"] and r.tick(30) == []


def test_when_nothing_comes():
    r = rule(kind="absent", seconds=60, key="m")
    play(r, (0, {"m": "a"}), (50, {"m": "b"}))
    assert [f["key"] for f in r.tick(61)] == ["a"] and [f["key"] for f in r.tick(200)] == ["b"] and r.tick(300) == []
    play(r, (310, {"m": "a"}))
    assert [f["key"] for f in r.tick(400)] == ["a"]
    r = rule(kind="absent", seconds=60, now=100)                                    # (nothing at all since it was made)
    assert r.tick(150) == [] and len(r.tick(161)) == 1


def test_keys_are_limited(monkeypatch):
    monkeypatch.setattr(sr, "MAX_KEYS", 3)
    r = rule(kind="change", key="m", conditions=HOT)
    play(r, *[(i, {"m": i, "temp": 90}) for i in range(5)])
    assert list(r.keys) == ["2", "3", "4"] and {(k, d is None) for _, k, d in r.stored()} >= {("0", True), ("4", False)}


@pytest.fixture
def w(monkeypatch):
    db.init()
    for m in (sr, recycle, rt, pl):
        m.init()
    T = ("stream_rules", "stream_rule_state", "stream_rule_events", "stream_rule_offsets", "recycle")
    for t in T:
        db.x(f"delete from {t}")
    st = {"write": True, "acts": []}

    async def access(user, pid):
        return True, st["write"]

    async def topics(pid):
        return [{"short": "machines", "name": "ws.x.machines"}]

    async def act(pid, name, actions, rows, count, msg, link, ident, tags, chain, webhook="", extra=None):
        st["acts"].append((name, rows, msg, extra))
        return [{"action": "webhook", "ok": True, "text": "answered 200"}]
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "ws.x."})
    monkeypatch.setattr(rt, "topics", topics)
    monkeypatch.setattr(alerts, "act", act)
    monkeypatch.setattr(pl, "identity", lambda pid: {"x": 1})
    monkeypatch.setattr(sr, "_acting", asyncio.Lock())
    yield st
    for t in T:
        db.x(f"delete from {t}")


class M:
    def __init__(self, offset, value, ts=1.0):
        self.o, self.v, self.t = offset, value, ts

    def error(self): return None                                            # noqa: E704
    def timestamp(self): return (1, int(self.t * 1000))                     # noqa: E704
    def value(self): return json.dumps(self.v).encode()                     # noqa: E704
    def partition(self): return 0                                           # noqa: E704
    def offset(self): return self.o                                         # noqa: E704


def test_following_restarting_and_acting_once(w):
    d = {**base, "kind": "change", "key": "m", "conditions": HOT}
    rid = run(sr.save(U, "p", None, "Hot", "machines", d))
    f = sr.Follower("p", "machines")
    f.load()
    now = time.time()
    f.step([M(0, {"m": "a", "temp": 90}, now), M(1, {"m": "b", "temp": 10}, now)], now)
    assert len(sr.events(rid)) == 1 and db.q("select offsets from stream_rule_offsets")[0]["offsets"] == '{"0": 2}'
    # stopped before it was saved: the same events again, from another process
    db.x("delete from stream_rule_state")
    g = sr.Follower("p", "machines")
    g.load()
    g.step([M(0, {"m": "a", "temp": 90}, now)], now)
    assert len(sr.events(rid)) == 1
    run(sr.act())
    run(sr.act())
    assert len(w["acts"]) == 1 and w["acts"][0][1] == [{"m": "a", "temp": 90}] and "m a: " in w["acts"][0][2] and sr.events(rid)[0]["status"] == "done"
    # a restart remembers that a is hot already
    h = sr.Follower("p", "machines")
    h.load()
    h.step([M(2, {"m": "a", "temp": 95}, now)], now)
    assert len(sr.events(rid)) == 1
    # changed: afresh; a name only: not
    run(sr.save(U, "p", rid, "Hot!", "machines", {**d, "cooldown": 5}))
    h.load()
    h.step([M(3, {"m": "a", "temp": 95}, now)], now)
    assert len(sr.events(rid)) == 1 and h.rules[rid].d["cooldown"] == 5
    run(sr.save(U, "p", rid, "Hot!", "machines", {**d, "conditions": [{"field": "temp", "op": ">", "value": 85}]}))
    h.load()
    h.step([M(4, {"m": "a", "temp": 95}, now)], now)
    assert len(sr.events(rid)) == 2
    # so many an hour
    run(sr.save(U, "p", rid, "Hot!", "machines", {**d, "conditions": [{"field": "temp", "op": ">", "value": 85}], "per_hour": 1}))
    run(sr.act())
    assert len(w["acts"]) == 1 and sr.events(rid)[0]["status"] == "held"
    sr.switch("p", rid, False)
    h.load()
    assert not h.rules
    recycle.streamrule("p", rid, U)
    assert not sr.list_for("p") and not sr.events(rid)
    run(recycle.restore(U, "p", db.q("select id from recycle where kind='streamrule'")[0]["id"]))
    assert sr.list_for("p")[0]["name"] == "Hot!"


def test_who_may_and_what_must_be_there(w):
    d = {**base, "kind": "change", "conditions": HOT}
    with pytest.raises(ApiError, match="no eventstream"):
        run(sr.save(U, "p", None, "x", "other", d))
    run(sr.save(U, "p", None, "x", "machines", d))
    with pytest.raises(ApiError, match="already"):
        run(sr.save(U, "p", None, "X", "machines", d))
    w["write"] = False
    with pytest.raises(ApiError, match="viewer"):
        run(sr.save(U, "p", None, "y", "machines", d))


def test_followers_follow_the_rules(w, monkeypatch):
    made = []

    class F:
        def __init__(self, pid, stream):
            self.k, self.stop, self.reload, self.alive = (pid, stream), sr.threading.Event(), sr.threading.Event(), True
            made.append(self)

        def start(self): pass                                               # noqa: E704
        def is_alive(self): return self.alive                               # noqa: E704
    monkeypatch.setattr(sr, "Follower", F)
    monkeypatch.setattr(sr, "_followers", {})
    rid, tried = run(sr.save(U, "p", None, "x", "machines", {**base, "kind": "change", "conditions": HOT})), {}
    sr.manage(100, tried)
    sr.manage(101, tried)
    assert len(made) == 1
    made[0].alive = False
    sr.manage(110, tried)
    assert len(made) == 1                                                   # (tried again after half a minute)
    sr.manage(140, tried)
    assert len(made) == 2
    sr._changed.set()
    sr.manage(141, tried)
    assert made[1].reload.is_set()
    sr.switch("p", rid, False)
    sr.manage(142, tried)
    assert made[1].stop.is_set() and not sr._followers


def test_a_restart_refills_windows_and_reads_up_first(w):
    d = {**base, "kind": "window", "seconds": 60, "fn": "count", "op": ">=", "value": 3}
    rid, now = run(sr.save(U, "p", None, "Many", "machines", d)), time.time()
    f = sr.Follower("p", "machines")
    f.load()
    f.step([M(i, {}, now) for i in range(3)], now)
    assert len(sr.events(rid)) == 1
    g = sr.Follower("p", "machines")
    g.load()
    g.live, g.ends, g.refilling = {"0": 3}, set(), {"0"}
    g.step([], now)                                                        # nothing yet: time doesn't pass
    g.step([M(i, {}, now) for i in range(3)], now)                          # read again, for the window
    g.step([M(3, {}, now)], now)
    assert len(sr.events(rid)) == 1 and len(g.rules[rid].keys[""]["w"]) == 4
    d = {**base, "kind": "absent", "seconds": 30, "key": "m"}
    rid = run(sr.save(U, "p", None, "Gone", "machines", d))
    g.load()
    g.step([M(4, {"m": "a"}, now)], now)
    g.high = lambda p: 99
    g.step([], now + 100)
    assert not sr.events(rid)                                              # (not known to be at the end)
    g.ends.add(0)
    g.step([], now + 100)
    assert len(sr.events(rid)) == 1


def test_an_event_thats_too_long_still_acts(w):
    rid = run(sr.save(U, "p", None, "Hot", "machines", {**base, "kind": "event", "conditions": HOT}))
    f = sr.Follower("p", "machines")
    f.load()
    f.step([M(0, {"temp": 90, "m": "a", "blob": "x" * 30_000}, time.time())])
    run(sr.act())
    assert w["acts"][0][1] == [{"temp": 90, "m": "a"}]


class P(M):
    def __init__(self, part, offset, value, ts):
        super().__init__(offset, value, ts)
        self.p = part

    def partition(self): return self.p                                      # noqa: E704


def test_a_window_is_whole_before_its_judged_again(w):
    d = {**base, "kind": "window", "seconds": 300, "fn": "count", "op": "<", "value": 4}
    rid, now = run(sr.save(U, "p", None, "Few", "machines", d)), time.time()
    db.x("insert into stream_rule_state values (?, '', ?)", rid, json.dumps({"from": now - 900}))
    f = sr.Follower("p", "machines")
    f.load()
    f.live, f.ends, f.refilling = {"0": 2, "1": 2}, set(), {"0", "1"}
    f.step([P(0, 0, {}, now - 9), P(0, 1, {}, now - 8), P(0, 2, {}, now)], now)   # partition 1 isn't read again yet
    assert not sr.events(rid) and f.offsets.get("0") is None and not db.q("select * from stream_rule_offsets")
    f.step([P(1, 0, {}, now - 9), P(1, 1, {}, now - 8)], now)
    assert not sr.events(rid) and f.offsets["0"] == 3 and len(f.rules[rid].keys[""]["w"]) == 5


def test_a_busy_stream_still_tells_the_time(w):
    d = {**base, "kind": "absent", "seconds": 60, "key": "m"}
    rid, now = run(sr.save(U, "p", None, "Gone", "machines", d)), 1_000_000.0
    f = sr.Follower("p", "machines")
    f.load()
    f.live, f.ends, f.high = {"0": 0}, set(), lambda p: 10_000                # never at its end
    f.step([M(0, {"m": "7"}, now), M(1, {"m": "8"}, now)], now + 1)
    f.step([M(2, {"m": "8"}, now + 59)], now + 500)
    assert not sr.events(rid)                                              # (read up to 59 s after)
    f.step([M(3, {"m": "8"}, now + 61)], now + 500)
    assert [e["key"] for e in sr.events(rid)] == ["7"]
