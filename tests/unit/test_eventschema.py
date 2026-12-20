"""Event schemas of an eventstream (eventschema.py): types, shapes, versions, and what ingest_eventstream gets from them."""
import asyncio
import json

import pytest

from app import db, eventschema as es, realtime as rt
from app.services import ApiError


def _events():
    out = [json.dumps({"type": "click", "user": f"u{i}", "page": "/x", "ts": "2026-11-29T10:00:00Z"}) for i in range(30)]
    out += [json.dumps({"type": "order", "user": "b", "amount": 12.5, "items": [1, 2], "ts": "2026-11-29T10:00:01+01:00", "coupon": None}) for _ in range(10)]
    out += [json.dumps({"type": "order", "user": "b", "amount": 3, "ts": "2026-11-29 10:00:01", "coupon": "X"}) for _ in range(5)]
    return out + ["not json", "[1]"]


def test_types_and_merging():
    assert [es.kind_of(v) for v in (True, 3, 2.5, {}, [], "2026-11-29T10:00:00Z", "2026-11-29 10:00", "2026-11-29", "x", None)] == \
        ["boolean", "bigint", "double precision", "jsonb", "jsonb", "timestamptz", "timestamp", "date", "varchar", ""]
    assert es.merge("bigint", "double precision") == "double precision" and es.merge("", "date") == "date"
    assert es.merge("timestamptz", "timestamp") == "timestamptz" and es.merge("date", "varchar") == "varchar" and es.merge("bigint", "varchar") == "jsonb"


def test_shapes_by_a_discriminator_found_by_itself():
    s = es.infer(_events(), stream="web-events")
    assert s["events"] == 45 and s["not_json"] == 2 and s["discriminator"] == "type"
    click, order = s["shapes"]
    assert (click["name"], click["count"], order["name"], order["count"]) == ("click", 30, "order", 15)
    f = {x["name"]: x for x in order["fields"]}
    assert f["amount"]["type"] == "double precision" and f["items"]["required"] is False and f["items"]["share"] == round(10 / 15, 3)
    assert f["ts"]["type"] == "timestamptz" and f["coupon"]["type"] == "varchar"
    assert s["columns"] == "type varchar, user varchar, page varchar, ts timestamptz, amount double precision, items jsonb, coupon varchar"
    assert s["suggest"][0].startswith("ingest_eventstream(eventstream='web-events', table='web_events'")
    assert s["suggest"][2] == 'CREATE MATERIALIZED VIEW web_events_order AS SELECT "type", "user", "amount", "items", "ts", "coupon" FROM web_events WHERE "type" = \'order\''
    one = es.infer(_events(), discriminator="user")                     # (given: grouped by it, whatever it is)
    assert one["discriminator"] == "user" and len(one["shapes"]) == 31
    with pytest.raises(ApiError, match="No event has"):
        es.infer(_events(), discriminator="nope")


def test_shapes_by_their_fields():
    s = es.infer([json.dumps({"id": 1, "temp": 2.5}), json.dumps({"id": 2}), json.dumps({"door": "open", "Room Name": "x", "Zone": "b"})])
    assert s["discriminator"] is None and [(x["count"], x["columns"]) for x in s["shapes"]] == [(2, "id bigint, temp double precision"), (1, "door varchar, zone varchar")]
    assert s["shapes"][1]["has"] == ["door", "Room Name", "Zone"] and s["unnamed"] == ["Room Name"]
    assert es.infer(["x"]) == {"events": 0, "not_json": 1, "discriminator": None, "shapes": [], "fields": [], "columns": "", "unnamed": []}


def test_versions():
    es.init()
    db.x("delete from event_schemas")
    a = es.infer(_events()[:30])
    assert es.keep("w", "web", a, "ann") == {"version": 1, "new": True, "changes": ["first version"]}
    assert es.keep("w", "web", es.infer(_events()[:20]), "ann")["new"] is False          # (the same fields: no new version)
    b = es.keep("w", "web", es.infer(_events()), "bob")
    assert b["version"] == 2 and "new field amount (double precision)" in b["changes"] and "new shape order" in b["changes"]
    assert [v["version"] for v in es.versions("w", "web")] == [2, 1] and es.latest("w", "web")["by"] == "bob"
    es.forget("w")
    assert es.versions("w", "web") == []


def test_ingest_without_columns_uses_the_schema(monkeypatch):
    from app import mcp_server as m
    from app.auth import User
    es.init()
    db.x("delete from event_schemas")
    made = []

    async def rtinfo(workspace, write=False):
        return {"project-id": "w"}, {"prefix": "ws.w."}, True

    async def peek(pid, topic, n=10):
        return _events()

    async def ingest(pid, topic, table, columns):
        made.append((topic, table, columns))
    monkeypatch.setattr(m, "_rt", rtinfo)
    monkeypatch.setattr(rt, "peek", peek)
    monkeypatch.setattr(rt, "ingest_topic", ingest)
    with m.acting_as(User(sid="", sub="u", username="ann", name="", token="t")):
        got = asyncio.run(m.infer_event_schema("ws", "web"))
        assert got["kept"]["version"] == 1 and got["discriminator"] == "type"
        out = asyncio.run(m.ingest_eventstream("ws", "web", "web"))
        assert out["columns"].startswith("type varchar, user varchar") and made[0][:2] == ("ws.w.web", "web")
        assert asyncio.run(m.event_schema_versions("ws", "web"))["versions"][0]["schema"]["columns"] == out["columns"]


def test_ingest_quotes_column_names(monkeypatch):
    sent = []
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "ws.x.", "rw_user": "u", "rw_password": "p", "database": "d", "kafka_user": "k"})

    async def rw(user, password, database, statements, fetch_last=False, limit=500):
        sent.extend(statements)

    async def grant(r):
        return None
    monkeypatch.setattr(rt, "rw", rw)
    monkeypatch.setattr(rt, "_grant_readers", grant)
    asyncio.run(rt.ingest_topic("p", "ws.x.web", "web", "user varchar, amount double precision"))
    assert 'CREATE TABLE web ("user" varchar, "amount" double precision)' in sent[0]
