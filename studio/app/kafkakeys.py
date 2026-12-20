"""Kafka keys: a named login per integration, instead of the workspace's one Kafka password.

Each key is its own SCRAM user in Kafka (`wsk-<tag>-<id>`), made by a contributor for one eventstream
or for all of the workspace's, its password shown once. What it may do: read and write that stream's
topic (or the workspace's topics), with consumer groups under the workspace's prefix; no creating,
deleting or reconfiguring topics (that's Studio's, with its checks and recycle bin). Keys list who made
them and are revoked one by one; keys of people who left are listed for admins (Settings), as event keys.

The workspace's own Kafka user (`ws-<tag>`, realtime.py) is Studio's and RisingWave's, never shown;
it has the same read/write rights. Workspaces whose old shared password was shown before retire it
(retire_shared_password): a new one, so whatever still used the old one stops."""
import asyncio
import secrets
import time

from . import crypto, db
from .services import ApiError

MAX_KEYS = 50                        # per workspace
SCHEMA = """
create table if not exists kafka_keys (
  id text primary key, project_id text, stream text, label text, username text, created_by text, created_sub text,
  created_at real, kept real, shown text);
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def acls(user: str, prefix: str, topic: str | None = None) -> list:
    """Read/write rights: on one topic (literal) or the workspace's (prefix), and the workspace's consumer groups."""
    from confluent_kafka.admin import AclBinding, AclOperation as Op, AclPermissionType, ResourcePatternType as P, ResourceType as R
    on = (R.TOPIC, topic, P.LITERAL) if topic else (R.TOPIC, prefix, P.PREFIXED)
    out = [AclBinding(on[0], on[1], on[2], f"User:{user}", "*", op, AclPermissionType.ALLOW) for op in (Op.READ, Op.WRITE, Op.DESCRIBE)]
    out += [AclBinding(R.GROUP, prefix, P.PREFIXED, f"User:{user}", "*", op, AclPermissionType.ALLOW) for op in (Op.READ, Op.DESCRIBE)]
    return out


def _drop_acls(a, user: str):
    from confluent_kafka.admin import AclBindingFilter, AclOperation, AclPermissionType, ResourcePatternType, ResourceType
    return a.delete_acls([AclBindingFilter(rt, None, ResourcePatternType.ANY, f"User:{user}", None, AclOperation.ANY, AclPermissionType.ANY)
                          for rt in (ResourceType.TOPIC, ResourceType.GROUP, ResourceType.BROKER)])


def list_for(pid: str, stream: str | None = None) -> list[dict]:
    """The keys that reach a stream (its own and the workspace-wide ones), or all of the workspace's."""
    if stream is None:
        return db.q("select id, stream, label, username, created_by, created_sub, created_at from kafka_keys where project_id=? order by created_at", pid)
    return db.q("select id, stream, label, username, created_by, created_sub, created_at from kafka_keys where project_id=? and (stream=? or stream='') "
                "order by created_at", pid, stream)


async def create(pid: str, stream: str, label: str, user) -> tuple[str, str]:
    """(username, password: shown once). stream '' = all of the workspace's eventstreams."""
    from . import realtime as rt
    r = rt.info(pid)
    if r is None:
        raise ApiError("Real-time isn't on in this workspace.")
    if len(list_for(pid)) >= MAX_KEYS:
        raise ApiError(f"At most {MAX_KEYS} Kafka keys per workspace: revoke one first.")
    kid = "".join(secrets.choice("abcdefghijklmnopqrstuvwxyz0123456789") for _ in range(8))
    user_, pw = f"wsk-{r['tag']}-{kid}", secrets.token_urlsafe(24)
    await rt.kafka_login(user_, pw)
    try:
        await asyncio.to_thread(rt._admin_call, lambda a: a.create_acls(acls(user_, r["prefix"], r["prefix"] + stream if stream else None)))
    except Exception:
        await rt.drop_kafka_login(user_)
        raise
    db.x("insert into kafka_keys (id, project_id, stream, label, username, created_by, created_sub, created_at, shown) values (?,?,?,?,?,?,?,?,?)",
         kid, pid, stream, " ".join(label.split())[:80] or "key", user_, user.username, user.sub, time.time(), crypto.seal(pw))
    return user_, pw


def reveal_once(pid: str, sub: str) -> dict | None:
    """A key this person just made, the first time they look: {username, password, stream}."""
    rows = db.q("select id, username, stream, shown from kafka_keys where project_id=? and created_sub=? and shown is not null "
                "order by created_at desc limit 1", pid, sub)
    if not rows:
        return None
    db.x("update kafka_keys set shown=null where id=?", rows[0]["id"])
    return {"username": rows[0]["username"], "password": crypto.unseal(rows[0]["shown"]), "stream": rows[0]["stream"]}


def _deny(user: str, topic: str) -> list:
    """No reading or writing of one topic, whatever an ALLOW says (Kafka: a DENY wins)."""
    from confluent_kafka.admin import AclBinding, AclOperation as Op, AclPermissionType, ResourcePatternType as P, ResourceType as R
    return [AclBinding(R.TOPIC, topic, P.LITERAL, f"User:{user}", "*", op, AclPermissionType.DENY) for op in (Op.READ, Op.WRITE)]


def _undeny(a, user: str, topic: str):
    from confluent_kafka.admin import AclBindingFilter, AclOperation, AclPermissionType, ResourcePatternType, ResourceType
    return a.delete_acls([AclBindingFilter(ResourceType.TOPIC, topic, ResourcePatternType.LITERAL, f"User:{user}", None,
                                           AclOperation.ANY, AclPermissionType.DENY)])


def _binned_keys(pid: str, stream: str | None) -> tuple[list[dict], list[dict]]:
    """(keys that lose their rights, workspace-wide keys kept off the one stream)."""
    if stream is None:
        return db.q("select username, stream from kafka_keys where project_id=?", pid), []
    return (db.q("select username, stream from kafka_keys where project_id=? and stream=?", pid, stream),
            db.q("select username, stream from kafka_keys where project_id=? and stream=''", pid))


async def suspend(pid: str, stream: str | None = None):
    """A workspace (or one eventstream) went into the recycle bin: its Kafka keys stop reading and writing there until it's
    restored (logins and rows stay, so a restore gives them back). Kafka away: an error, the delete doesn't happen."""
    from . import realtime as rt
    r = rt.info(pid)
    if r is None:
        return
    own, wide = _binned_keys(pid, stream)
    if not (own or wide):
        return

    def go(a):
        for k in own:
            _wait_all(_drop_acls(a, k["username"]))
        if wide:
            _wait_all(a.create_acls([b for k in wide for b in _deny(k["username"], r["prefix"] + stream)]))
    try:
        await asyncio.to_thread(rt._admin_call, go)
    except Exception:                                         # noqa: BLE001
        raise ApiError("Kafka isn't answering, and this has Kafka keys that must stop working while it's deleted: try again shortly.") from None


async def resume(pid: str, stream: str | None = None):
    """Restored from the recycle bin: its Kafka keys' rights back (from their rows), the DENYs of suspend gone."""
    from . import realtime as rt
    r = rt.info(pid)
    if r is None:
        return
    own, wide = _binned_keys(pid, stream)
    if not (own or wide):
        return

    def go(a):
        if own:
            _wait_all(a.create_acls([b for k in own for b in acls(k["username"], r["prefix"], r["prefix"] + k["stream"] if k["stream"] else None)]))
        for k in wide:
            _wait_all(_undeny(a, k["username"], r["prefix"] + stream))
    try:
        await asyncio.to_thread(rt._admin_call, go)
    except Exception:                                         # noqa: BLE001
        raise ApiError("Kafka isn't answering, so its Kafka keys can't get their rights back yet: try again shortly.") from None


def _wait_all(futures: dict):
    for f in futures.values():
        f.result(timeout=30)


async def _gone(username: str):
    from . import realtime as rt
    await asyncio.to_thread(rt._admin_call, lambda a: _drop_acls(a, username))
    await rt.drop_kafka_login(username)


async def revoke(pid: str, kid: str):
    r = db.q("select username from kafka_keys where project_id=? and id=?", pid, kid)
    if not r:
        raise ApiError("That Kafka key is gone already.")
    await _gone(r[0]["username"])
    db.x("delete from kafka_keys where project_id=? and id=?", pid, kid)
    from . import realtime as rt
    rt.LOST_KEYS.pop(r[0]["username"], None)


async def forget(pid: str, stream: str | None = None):
    """A workspace's keys (or one stream's) go with it."""
    rows = db.q("select id, username from kafka_keys where project_id=?" + (" and stream=?" if stream else ""), pid, *([stream] if stream else []))
    for k in rows:
        try:
            await _gone(k["username"])
        except Exception as e:                                # noqa: BLE001 — the row goes, the login is still known: removed later
            print(f"studio: Kafka key {k['username']} not removed yet: {e!r}", flush=True)
            db.x("insert or replace into kafka_keys_left (username, at) values (?, ?)", k["username"], time.time())
        db.x("delete from kafka_keys where id=?", k["id"])


def left_behind(pid: str, writers: set[str]) -> list[dict]:
    """Keys whose maker can't write here any more, not yet kept by an admin (as eventkeys.left_behind)."""
    return [k for k in db.q("select id, stream, label, username, created_by, created_sub, created_at from kafka_keys where project_id=? and kept is null "
                            "order by created_by, created_at", pid) if f"oidc~{k['created_sub']}" not in writers]


def keep(pid: str, kid: str):
    db.x("update kafka_keys set kept=? where project_id=? and id=?", time.time(), pid, kid)


# ── the workspace's own user ──────────────────────────────────────────────
async def retire_shared_password(pid: str):
    """A new password for the workspace's own Kafka user (the old one was shown to contributors before named keys).
    RisingWave gets it as its kafka_password secret; whatever else used the old one is refused from now on."""
    from . import realtime as rt
    r = rt.info(pid)
    if r is None:
        raise ApiError("Real-time isn't on in this workspace.")
    pw = secrets.token_urlsafe(24)
    await rt.rw(r["rw_user"], r["rw_password"], r["database"], [f"ALTER SECRET kafka_password WITH (backend = 'meta') AS {rt._q(pw)}"])
    await rt.kafka_login(r["kafka_user"], pw)
    db.x("update realtime set kafka_password=?, retired=? where project_id=?", crypto.seal(pw), time.time(), pid)
    rt.forget_clients(pid)
    left = await rt.refresh_kafka_jobs(r["database"])     # (its running streams: told the new password, or they stop)
    if left:
        raise ApiError("The password is new, but these streams still have the old one (recreate them): " + ", ".join(left[:10]))
