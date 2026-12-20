"""Outside stream sources: connection kinds, what a source may be called, how a message becomes an event, the
RabbitMQ pull acknowledging only what was sent."""
import asyncio
import importlib.util
import sys
import types

import pytest

from app import connections as cn, db, pipelines as pl
from app.auth import User
from app.services import ApiError
from support import repo_path

spec = importlib.util.spec_from_file_location("sources", repo_path("images/pipelines/poldrix_pipelines/sources.py"))
sources = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sources)
U = User(sid="", sub="a", username="a", name="", token="t")


def test_messages_become_events():
    assert sources.event(b'{"t": 21.5}') == {"t": 21.5}
    assert sources.event(b"21.5") == {"value": 21.5}
    assert sources.event(b"hello") == {"value": "hello"}
    assert sources.event(b"\xff\x00") == {"value": "/wA=", "base64": True}
    assert sources.event(b'{"t": 1}', "plant/a/temp", wildcard=True) == {"t": 1, "_topic": "plant/a/temp"}


def test_stream_connection_kinds(monkeypatch):
    saved = []
    monkeypatch.setattr(cn, "check_host", lambda h, p: "203.0.113.5")
    monkeypatch.setattr(cn.db, "x", lambda *a: saved.append(a))
    asyncio.run(cn.save("w1", "mqtt", "plant", "mqtt.example.com", 0, "", "", "", U, test=False, http=True))
    assert saved[-1][5] == 1883 and '"plain": true' in saved[-1][9]           # (plain MQTT: 1883)
    asyncio.run(cn.save("w1", "kafka", "k", "kafka.example.com", 0, "scram-sha-256", "u", "p", U, test=False))
    assert saved[-1][5] == 9092 and saved[-1][6] == "SCRAM-SHA-256"
    with pytest.raises(ApiError, match="SASL"):
        asyncio.run(cn.save("w1", "kafka", "k", "kafka.example.com", 0, "GSSAPI", "u", "p", U, test=False))
    with pytest.raises(ApiError, match="RabbitMQ needs a user"):
        asyncio.run(cn.save("w1", "amqp", "r", "rabbit.example.com", 0, "/", "", "p", U, test=False))
    with pytest.raises(ApiError, match="JSON key"):
        asyncio.run(cn.save("w1", "pubsub", "g", "pubsub.googleapis.com", 0, "", "", "{}", U, test=False))


@pytest.mark.parametrize("kind,src,ok", [("mqtt", "plant/+/temp", True), ("mqtt", "plant/#", True), ("mqtt", "plant/#/x", False),
                                         ("mqtt", "pl+nt/x", False), ("kafka", "orders.v1", True), ("kafka", "a b", False),
                                         ("pubsub", "projects/my-proj-1/subscriptions/sub-1", True), ("kinesis", "clicks", True)])
def test_source_names(monkeypatch, kind, src, ok):
    db.init()
    import app.connections as c
    monkeypatch.setattr(c, "get", lambda pid, name, with_secret=False: {"kind": kind})
    import app.realtime as rt
    monkeypatch.setattr(rt, "info", lambda pid: {"prefix": "x."})
    step = {"kind": "mirror", "mode": "stream", "connection": "src", "source_url": src, "target": "events", "name": "source"}
    if ok:
        pl._validate_rendered("w1", [step], None)
    else:
        with pytest.raises(ApiError):
            pl._validate_rendered("w1", [step], None)


def test_rabbitmq_acknowledges_only_what_was_sent(monkeypatch):
    acked, queue = [], [b'{"n": 1}', b'{"n": 2}', b'{"n": 3}']

    class Ch:
        def basic_get(self, q, auto_ack):
            if not queue:
                return None, None, None
            return types.SimpleNamespace(delivery_tag=4 - len(queue)), None, queue.pop(0)

        def basic_ack(self, tag, multiple):
            acked.append((tag, multiple))

    class Conn:
        def __init__(self, p): pass
        def channel(self): return Ch()
        def close(self): pass
    fake = types.SimpleNamespace(BlockingConnection=Conn, ConnectionParameters=lambda **k: k, PlainCredentials=lambda u, p: (u, p), SSLOptions=lambda *a: a)
    monkeypatch.setitem(sys.modules, "pika", fake)
    sent = []
    out = sources.pull("amqp", {"host": "h", "port": 5672, "username": "u", "password": "p", "options": '{"plain": true}'}, "q", {}, lambda d: None,
                       sent.extend, print, "poldrix-x")
    assert out == {"events": 3} and [e["n"] for e in sent] == [1, 2, 3] and acked == [(3, True)]

    def boom(batch):
        raise RuntimeError("Studio said no")
    queue[:] = [b"1"]
    acked.clear()
    with pytest.raises(RuntimeError):
        sources.pull("amqp", {"host": "h", "port": 5672, "username": "u", "password": "p", "options": '{"plain": true}'}, "q", {}, lambda d: None, boom, print, "poldrix-x")
    assert acked == []                                    # (not sent: not acknowledged, it comes again)
