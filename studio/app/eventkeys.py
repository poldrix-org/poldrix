"""Sending events into an eventstream over HTTP: keys that can only send to one stream.

    POST /api/v1/events            Authorization: Bearer poldrix_evt_…   (or X-Api-Key, or Basic with the key as password:
                                   https://key:poldrix_evt_…@<host>/api/v1/events for a webhook that can't send headers)
    POST /api/v1/events/<key>      deprecated: the key in the address ends up in logs (answers say so: Deprecation and
                                   Warning headers). Kept out of Studio's access log (_Redact) and Traefik's (its own
                                   router, deploy/traefik-dynamic.yml); still taken, for senders set up before.

The body is a JSON object (one event), a JSON array, or JSON lines (application/x-ndjson). Writers of
the workspace make and revoke keys; only a hash is kept. A key dies with its stream and when real-time
is switched off. Limits: size, events per request, requests per second and bytes per day, per key.
"""
import asyncio
import base64
import hashlib
import hmac
import json
import logging
import re
import secrets
import time

from . import crypto, db, realtime as rt
from .services import ApiError

KEY_RE = re.compile(r"^poldrix_evt_([a-z0-9]{10})_([A-Za-z0-9_-]{40,60})$")
MAX_BODY = 1024 * 1024
MAX_EVENT = 256 * 1024
MAX_EVENTS = 500
RATE, BURST = 10, 60                 # requests per second, and at once
PER_DAY = 200 * 1024 * 1024
MAX_KEYS = 20                        # per stream

SCHEMA = """
create table if not exists event_keys (
  id text primary key, project_id text, stream text, hash text, label text, created_by text, created_sub text,
  created_at real, last_used real, events integer default 0, shown text);
"""
_bucket: dict[str, tuple[float, float]] = {}        # key id -> (tokens, at)
_bytes: dict[str, tuple[int, int]] = {}             # key id -> (day, bytes)
_producers: dict[str, tuple[str, object]] = {}      # project -> (password, producer)


class _Redact(logging.Filter):
    """Keys sent in the URL stay out of the access log."""
    def filter(self, record):
        record.args = tuple(re.sub(r"poldrix_evt_[A-Za-z0-9_-]+", "poldrix_evt_…", a) if isinstance(a, str) else a for a in record.args) \
            if isinstance(record.args, tuple) else record.args
        return True


# what an answer to the key-in-the-address form says (RFC 9745's Deprecation; Warning for clients that show it)
DEPRECATED = {"Deprecation": "true",
              "Warning": '299 - "A key in the address is deprecated (addresses end up in logs): send it as Authorization: Bearer, '
                         'X-Api-Key, or https://key:<key>@host/api/v1/events"'}
_told: set[str] = set()


def in_address(k: dict):
    """A key was sent in the address: said once per key (by its id, never the key) in Studio's log, so an operator can
    find the senders to move to the header."""
    if k["id"] not in _told:
        _told.add(k["id"])
        logging.getLogger(__name__).warning("event key %s (workspace %s, eventstream %s) is sent in the address, which is "
                                            "deprecated: move its sender to the Authorization header", k["id"], k["project_id"], k["stream"])


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
        if "kept" not in {r[1] for r in c.execute("pragma table_info(event_keys)")}:
            c.execute("alter table event_keys add column kept real")      # an admin said: keep it, its maker left
    logging.getLogger("uvicorn.access").addFilter(_Redact())


def _hash(secret: str) -> str:
    return hashlib.sha256(secret.encode()).hexdigest()


def list_for(pid: str, stream: str) -> list[dict]:
    return db.q("select id, label, created_by, created_at, last_used, events from event_keys where project_id=? and stream=? "
                "order by created_at", pid, stream)


def all_for(pid: str) -> list[dict]:
    """Every key of the workspace (Settings › Event keys), by eventstream."""
    return db.q("select id, stream, label, created_by, created_sub, created_at, last_used, events, kept from event_keys where project_id=? "
                "order by stream, created_at", pid)


def create(pid: str, stream: str, label: str, user) -> tuple[str, str]:
    """(id, the key itself: shown once)."""
    if len(list_for(pid, stream)) >= MAX_KEYS:
        raise ApiError(f"At most {MAX_KEYS} keys per eventstream: revoke one first.")
    kid = "".join(secrets.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(10))
    secret = secrets.token_urlsafe(32)
    plain = f"poldrix_evt_{kid}_{secret}"
    db.x("insert into event_keys (id, project_id, stream, hash, label, created_by, created_sub, created_at, shown) values (?,?,?,?,?,?,?,?,?)",
         kid, pid, stream, _hash(secret), " ".join(label.split())[:80] or "key", user.username, user.sub, time.time(), crypto.seal(plain))
    return kid, plain


def reveal_once(pid: str, stream: str, sub: str) -> str | None:
    """A key this person just made, the first time they look."""
    rows = db.q("select id, shown from event_keys where project_id=? and stream=? and created_sub=? and shown is not null "
                "order by created_at desc limit 1", pid, stream, sub)
    if not rows:
        return None
    db.x("update event_keys set shown=null where id=?", rows[0]["id"])
    return crypto.unseal(rows[0]["shown"])


def left_behind(pid: str, writers: set[str]) -> list[dict]:
    """Keys whose maker can't write here any more (left, or is a viewer now), not yet kept by an admin.
    writers: the Lakekeeper ids (oidc~sub) of the workspace's admins, members and contributors."""
    return [k for k in db.q("select id, stream, label, created_by, created_sub, created_at, last_used, events from event_keys "
                            "where project_id=? and kept is null order by created_by, created_at", pid)
            if f"oidc~{k['created_sub']}" not in writers]


def keep(pid: str, kid: str):
    db.x("update event_keys set kept=? where project_id=? and id=?", time.time(), pid, kid)


def revoke(pid: str, stream: str, kid: str):
    """A key of this eventstream gone; one of another stream (or none) is an error, never a quiet "done" while it still works."""
    if not db.claim("delete from event_keys where project_id=? and stream=? and id=?", pid, stream, kid):
        raise ApiError("No such key on this eventstream (revoked already, or a key of another eventstream).")


def forget(pid: str, stream: str | None = None):
    if stream is None:
        db.x("delete from event_keys where project_id=?", pid)
        _producers.pop(pid, None)
    else:
        db.x("delete from event_keys where project_id=? and stream=?", pid, stream)


def key_of(headers, path_key: str = "") -> str:
    """The key a request carries: in the path, as bearer token, X-Api-Key or Basic password."""
    if path_key:
        return path_key
    auth = headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    if auth.lower().startswith("basic "):
        try:
            return base64.b64decode(auth[6:]).decode().partition(":")[2]
        except ValueError:
            return ""
    return headers.get("x-api-key", "").strip()


def find(key: str) -> dict | None:
    m = KEY_RE.match(key or "")
    rows = db.q("select * from event_keys where id=?", m[1]) if m else []
    return rows[0] if rows and hmac.compare_digest(rows[0]["hash"], _hash(m[2])) else None


class TooFast(Exception):
    pass


def allow(kid: str, size: int, now: float | None = None):
    """Counts a request against the key's limits."""
    now = time.time() if now is None else now
    tokens, at = _bucket.get(kid, (float(BURST), now))
    tokens = min(float(BURST), tokens + (now - at) * RATE)
    if tokens < 1:
        _bucket[kid] = (tokens, now)
        raise TooFast(f"more than {RATE} requests per second")
    _bucket[kid] = (tokens - 1, now)
    day = int(now // 86400)
    d, n = _bytes.get(kid, (day, 0))
    n = n if d == day else 0
    if n + size > PER_DAY:
        raise TooFast(f"more than {PER_DAY // 1024 // 1024} MB today")
    _bytes[kid] = (day, n + size)


def parse(body: bytes, content_type: str) -> list[bytes]:
    """The events in a request body, each as compact JSON."""
    def strict(text):
        def bad(x):
            raise ValueError(f"{x} isn't JSON")
        return json.loads(text, parse_constant=bad)
    try:
        text = body.decode("utf-8")
        if "ndjson" in content_type or "jsonlines" in content_type or "json-seq" in content_type:
            items = [strict(ln) for ln in text.splitlines() if ln.strip()]
        else:
            v = strict(text)
            items = v if isinstance(v, list) else [v]
    except (ValueError, RecursionError) as e:
        raise ApiError(f"The body isn't JSON: {str(e)[:120]}")
    if not items:
        raise ApiError("No events.")
    if len(items) > MAX_EVENTS:
        raise ApiError(f"At most {MAX_EVENTS} events per request.")
    out = []
    for i, x in enumerate(items, start=1):
        if not isinstance(x, dict):
            raise ApiError(f"Event {i} isn't a JSON object.")
        b = json.dumps(x, separators=(",", ":"), ensure_ascii=False).encode("utf-8", "replace")
        if len(b) > MAX_EVENT:
            raise ApiError(f"Event {i} is larger than {MAX_EVENT // 1024} kB.")
        out.append(b)
    return out


def _producer(r: dict):
    from confluent_kafka import Producer
    hit = _producers.get(r["project_id"])
    if hit and hit[0] == r["kafka_password"]:
        return hit[1]
    p = Producer({**rt._client_conf(r), "message.timeout.ms": 10_000, "linger.ms": 5})
    _producers[r["project_id"]] = (r["kafka_password"], p)
    return p


async def send(k: dict, events: list[bytes]) -> int:
    r = rt.info(k["project_id"])
    if r is None:
        raise ApiError("Real-time is off in this workspace.")
    topic = r["prefix"] + k["stream"]
    from . import recycle
    if k["project_id"] in recycle.workspaces() or k["stream"] in recycle.names(k["project_id"], "eventstream"):
        raise ApiError("This eventstream was deleted.")

    def go():
        p, left, errors = _producer(r), [len(events)], []

        def done(err, _msg):
            left[0] -= 1
            if err:
                errors.append(str(err))
        for e in events:
            p.produce(topic, e, on_delivery=done)
        end = time.monotonic() + 12
        while left[0] and time.monotonic() < end:
            p.poll(0.1)
        if errors or left[0]:
            raise ApiError("not delivered: " + (errors[0][:150] if errors else "the event broker didn't answer"))
    await asyncio.to_thread(go)
    db.x("update event_keys set last_used=?, events=events+? where id=?", time.time(), len(events), k["id"])
    return len(events)
