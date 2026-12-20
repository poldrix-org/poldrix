"""Eventstream sample sources (Fabric: "Sample data" — Bicycles, Stock market).

A sample runs inside Studio for a limited time (default 30 minutes), producing JSON events to a
workspace topic as the workspace's Kafka user. It stops when the time is up or when stopped from
the eventstream page; running samples are remembered and resume after a Studio restart.
"""
import asyncio
import json
import math
import random
import threading
import time
from datetime import datetime, timezone

from . import db, realtime as rt
from .services import ApiError

KINDS = {
    "bicycles": "Bicycles: London bike points, docks and bikes available (Fabric's tutorial sample)",
    "stocks": "Stock market: ticks for a handful of symbols",
}
_running: dict[str, dict] = {}            # topic -> {"kind", "until", "sent", "stop": Event}
SCHEMA = "create table if not exists samples (topic text primary key, project_id text, kind text, until real);"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def resume():
    """Studio (re)started: carry on with the samples that were running."""
    for r in db.q("select * from samples"):
        info = rt.info(r["project_id"])
        if r["until"] <= time.time() or info is None or not r["topic"].startswith(info["prefix"]):
            db.x("delete from samples where topic=?", r["topic"])
            continue
        _launch(r["project_id"], r["topic"], r["kind"], r["until"])
        print(f"studio: resumed sample {r['kind']} on {r['topic']}", flush=True)

_STREETS = [("BikePoints_1", "River Street, Clerkenwell", "Clerkenwell", 51.529163, -0.10997),
            ("BikePoints_2", "Phillimore Gardens, Kensington", "Kensington", 51.499606, -0.197574),
            ("BikePoints_3", "Christopher Street, Liverpool Street", "Liverpool Street", 51.521283, -0.084605),
            ("BikePoints_4", "St. Chad's Street, King's Cross", "King's Cross", 51.530059, -0.120973),
            ("BikePoints_5", "Sedding Street, Sloane Square", "Sloane Square", 51.49313, -0.156876),
            ("BikePoints_6", "Broadcasting House, Marylebone", "Marylebone", 51.518117, -0.144228),
            ("BikePoints_7", "Charlbert Street, St. John's Wood", "St. John's Wood", 51.5343, -0.168074),
            ("BikePoints_8", "Maida Vale, Maida Vale", "Maida Vale", 51.529857, -0.183486),
            ("BikePoints_9", "New Globe Walk, Bankside", "Bankside", 51.507385, -0.09644),
            ("BikePoints_10", "Park Street, Bankside", "Bankside", 51.505974, -0.092754),
            ("BikePoints_11", "Brunswick Square, Bloomsbury", "Bloomsbury", 51.523951, -0.122502),
            ("BikePoints_12", "Malet Street, Bloomsbury", "Bloomsbury", 51.521681, -0.130432),
            ("BikePoints_13", "Scala Street, Fitzrovia", "Fitzrovia", 51.519914, -0.136039),
            ("BikePoints_14", "Belgrove Street, King's Cross", "King's Cross", 51.529943, -0.123616),
            ("BikePoints_15", "Great Russell Street, Bloomsbury", "Bloomsbury", 51.517727, -0.127854),
            ("BikePoints_16", "Cartwright Gardens, Bloomsbury", "Bloomsbury", 51.526357, -0.125979),
            ("BikePoints_17", "Hatton Wall, Holborn", "Holborn", 51.521661, -0.109006),
            ("BikePoints_18", "Drury Lane, Covent Garden", "Covent Garden", 51.51477, -0.122219),
            ("BikePoints_19", "Taviton Street, Bloomsbury", "Bloomsbury", 51.525051, -0.13368),
            ("BikePoints_20", "Drummond Street, Euston", "Euston", 51.527736, -0.135273)]
_SYMBOLS = {"MSFT": 512.0, "AAPL": 248.0, "NVDA": 181.0, "AMZN": 231.0, "GOOGL": 205.0}


def _bicycles(state):
    """Each bike point wanders around its own usual fill level (some stations tend to run empty,
    some full); rush hours shift that level a little: commuters ride in in the morning, out in
    the evening. Mean-reverting, so the picture keeps changing instead of saturating."""
    docks = state.setdefault("docks", {b[0]: random.randint(12, 40) for b in _STREETS})
    usual = state.setdefault("usual", {b[0]: random.uniform(0.15, 0.85) for b in _STREETS})
    bikes = state.setdefault("bikes", {b[0]: round(docks[b[0]] * usual[b[0]]) for b in _STREETS})
    hour = datetime.now(timezone.utc).hour
    rush = 0.15 if 7 <= hour < 10 else -0.15 if 16 <= hour < 19 else 0.0
    out = []
    for bid, street, hood, lat, lon in random.sample(_STREETS, 6):
        target = docks[bid] * min(0.95, max(0.05, usual[bid] + rush))
        step = 0.3 * (target - bikes[bid]) + random.gauss(0, 1.5)
        bikes[bid] = max(0, min(docks[bid], round(bikes[bid] + step)))
        out.append({"BikepointID": bid, "Street": street, "Neighbourhood": hood, "Latitude": lat,
                    "Longitude": lon, "No_Bikes": bikes[bid], "No_Empty_Docks": docks[bid] - bikes[bid],
                    "Timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds")})
    return out


def _stocks(state):
    px = state.setdefault("px", dict(_SYMBOLS))
    out = []
    for sym in random.sample(list(px), 3):
        px[sym] = round(px[sym] * math.exp(random.gauss(0, 0.002)), 2)
        out.append({"symbol": sym, "price": px[sym], "volume": random.randint(10, 5000),
                    "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds")})
    return out


def _run(pid, topic, kind, until, stop: threading.Event, status: dict):
    from confluent_kafka import Producer
    p = Producer(rt._client_conf(rt.info(pid)))
    gen, state = (_bicycles if kind == "bicycles" else _stocks), {}
    try:
        while not stop.is_set() and time.time() < until:
            for ev in gen(state):
                p.produce(topic, json.dumps(ev).encode())
                status["sent"] += 1
            p.poll(0)
            stop.wait(1.0)
    finally:
        p.flush(10)
        _running.pop(topic, None)
        db.x("delete from samples where topic=?", topic)    # done or stopped (not: Studio exiting)


async def start(pid, topic, kind, minutes=30):
    r = rt.info(pid)
    if r is None or not topic.startswith(r["prefix"]):
        raise ApiError("not a topic of this workspace")
    if kind not in KINDS:
        raise ApiError("unknown sample")
    if topic in _running:
        raise ApiError("a sample is already running on this eventstream")
    minutes = max(1, min(int(minutes), 1440))       # up to a day
    until = time.time() + minutes * 60
    db.x("insert or replace into samples values (?,?,?,?)", topic, pid, kind, until)
    _launch(pid, topic, kind, until)


def _launch(pid, topic, kind, until):
    status = {"kind": kind, "until": until, "sent": 0, "stop": threading.Event()}
    _running[topic] = status
    threading.Thread(target=_run, args=(pid, topic, kind, until, status["stop"], status),
                     daemon=True, name=f"sample-{topic}").start()


def stop_workspace(pid):
    for r in db.q("select topic from samples where project_id=?", pid):
        stop(r["topic"])
    db.x("delete from samples where project_id=?", pid)


def stop(topic):
    s = _running.get(topic)
    if s:
        s["stop"].set()


def status(topic):
    s = _running.get(topic)
    return None if s is None else {"kind": s["kind"], "sent": s["sent"],
                                   "minutes_left": max(0, int((s["until"] - time.time()) / 60))}
