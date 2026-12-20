"""A deleted workspace's Kafka login stays until RisingWave has started again (realtime.purge_kafka_users), and the workspace's
own login may delete its consumer groups (apps' keys may not)."""
import asyncio

from app import db, realtime as rt


def test_kept_until_risingwave_restarts(monkeypatch):
    db.init(); rt.init()
    db.x("delete from kafka_users_left")
    db.x("insert into kafka_users_left values ('ws-old', 100), ('ws-new', 300)")
    deleted = []

    async def drop(user):
        deleted.append(user)
    monkeypatch.setattr(rt, "drop_kafka_login", drop)

    async def started():
        return 200.0                                     # (RisingWave started between the two)
    monkeypatch.setattr(rt, "_risingwave_started", started)
    assert asyncio.run(rt.purge_kafka_users()) == ["ws-old"] and deleted == ["ws-old"]
    assert [r["username"] for r in db.q("select username from kafka_users_left")] == ["ws-new"]

    async def unknown():
        return None
    monkeypatch.setattr(rt, "_risingwave_started", unknown)
    assert asyncio.run(rt.purge_kafka_users()) == []    # (not known when it started: kept)


def test_only_the_workspace_login_deletes_groups():
    from confluent_kafka.admin import AclOperation, ResourceType
    from app import kafkakeys
    mine = [(b.restype, b.operation) for b in rt._acls("ws.abc.", "ws-abc")]
    app = [(b.restype, b.operation) for b in kafkakeys.acls("key-1", "ws.abc.")]
    assert (ResourceType.GROUP, AclOperation.DELETE) in mine and (ResourceType.GROUP, AclOperation.DELETE) not in app


def test_reconcile_makes_workspace_logins_again_and_tells_of_lost_keys(monkeypatch):
    """A new, empty broker (as after a restore without the broker's data): the workspace's own login is made again from its kept
    password; a Kafka key's can't be (shown once, never kept), so the platform admins are told until it's revoked."""
    from app import datagov, kafkakeys
    db.init(); rt.init(); kafkakeys.init()
    db.x("delete from realtime"); db.x("delete from kafka_keys")
    pid = "0f3c2a1b-1111-2222-3333-abcdef123456"
    db.x("insert into realtime (project_id, tag, kafka_user, kafka_password, rw_password, ro_password, retired) values (?,?,?,?,?,?,?)",
         pid, "abcdef123456", "ws-abcdef123456", rt.crypto.seal("pw"), rt.crypto.seal("rw"), rt.crypto.seal("ro"), 0)
    db.x("insert into kafka_keys (id, project_id, stream, label, username, created_by, created_sub, created_at) values "
         "('k1', ?, 'orders', 'shop', 'wsk-abcdef123456-k1', 'ada', 's', 0), ('k2', ?, '', 'kept', 'wsk-abcdef123456-k2', 'ada', 's', 0)", pid, pid)
    made, rights = [], []

    async def logins():
        return {"admin", "wsk-abcdef123456-k2"}

    async def login(user, pw):
        made.append((user, pw))

    async def names(_pid=None):
        return {pid: "Sales"}
    monkeypatch.setattr(rt, "kafka_logins", logins)
    monkeypatch.setattr(rt, "kafka_login", login)
    monkeypatch.setattr(rt, "_admin_call", lambda fn: rights.append(fn))
    monkeypatch.setattr(datagov, "workspace_names", names)
    asyncio.run(rt.reconcile_kafka())
    assert made == [("ws-abcdef123456", "pw")] and len(rights) == 1
    assert list(rt.LOST_KEYS) == ["wsk-abcdef123456-k1"] and "shop" in rt.LOST_KEYS["wsk-abcdef123456-k1"] and "Sales" in rt.LOST_KEYS["wsk-abcdef123456-k1"]

    async def gone(user):
        pass
    monkeypatch.setattr(rt, "drop_kafka_login", gone)
    monkeypatch.setattr(kafkakeys, "_drop_acls", lambda a, u: None)
    asyncio.run(kafkakeys.revoke(pid, "k1"))
    assert not rt.LOST_KEYS
    rt.LOST_KEYS.clear(); db.x("delete from realtime"); db.x("delete from kafka_keys")


def test_lost_keys_are_platform_alerts(monkeypatch):
    from app import platformalerts, status, streamjobs
    monkeypatch.setattr(streamjobs, "gave_up", lambda: [])

    async def live():
        return {"errors": [], "host": {}, "groups": []}
    monkeypatch.setattr(status, "live", live)
    monkeypatch.setattr(rt, "LOST_KEYS", {"wsk-x-1": "Kafka key shop (wsk-x-1) of workspace Sales has no login on the broker"})
    out, whole = asyncio.run(platformalerts.current())
    assert ("kafkakey:wsk-x-1", "warn", "Kafka key shop (wsk-x-1) of workspace Sales has no login on the broker") in out and whole


def test_reconcile_at_start_waits_for_kafka(monkeypatch):
    """Kafka may still be starting: tried again until it answers, then once only; nothing to reconcile: not asked."""
    from app import kafkakeys
    db.init(); rt.init(); kafkakeys.init()
    db.x("delete from realtime"); db.x("delete from kafka_keys")
    calls = []

    async def untouched():
        calls.append("asked")
    monkeypatch.setattr(rt, "reconcile_kafka", untouched)
    asyncio.run(rt.reconcile_kafka_at_start(tries=2, every=0))
    assert not calls
    db.x("insert into kafka_keys (id, project_id, stream, label, username, created_by, created_sub, created_at) values "
         "('k', 'p', '', 'x', 'wsk-p-k', 'a', 's', 0)")

    async def rec():
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("Kafka not answering yet")
    monkeypatch.setattr(rt, "reconcile_kafka", rec)
    asyncio.run(rt.reconcile_kafka_at_start(tries=5, every=0))
    assert len(calls) == 3
    calls.clear()

    async def never():
        calls.append(1)
        raise RuntimeError("down")
    monkeypatch.setattr(rt, "reconcile_kafka", never)
    asyncio.run(rt.reconcile_kafka_at_start(tries=4, every=0))     # (gives up quietly: said in the log)
    assert len(calls) == 4
    db.x("delete from kafka_keys")


def test_sink_upkeep_leaves_recycled_workspaces_alone(monkeypatch):
    """A deleted workspace (in the recycle bin) keeps its eventhouse for a restore, but its lakehouse is gone: no upkeep."""
    from app import recycle
    db.init(); rt.init()
    db.x("delete from realtime")
    for pid, tag in (("p-live", "live00000000"), ("p-binned", "binned000000")):
        db.x("insert into realtime (project_id, tag, kafka_user, kafka_password, rw_password, ro_password, retired) values (?,?,?,?,?,?,?)",
             pid, tag, f"ws-{tag}", rt.crypto.seal("pw"), rt.crypto.seal("rw"), rt.crypto.seal("ro"), 0)
    monkeypatch.setattr(recycle, "workspaces", lambda: {"p-binned"})
    kept = []

    async def upkeep(pid, fails):
        kept.append(pid)
        return []

    async def nothing(*a, **k):
        return []

    class Stop(Exception):
        pass

    slept = []

    async def sleep(s):
        slept.append(s)
        if len(slept) > 1:
            raise Stop
    monkeypatch.setattr(rt, "maintain_workspace", upkeep)
    monkeypatch.setattr(rt, "purge_kafka_users", nothing)
    monkeypatch.setattr(rt, "failing_sinks", nothing)
    monkeypatch.setattr(rt, "_root", nothing)
    monkeypatch.setattr(rt.asyncio, "sleep", sleep)
    try:
        asyncio.run(rt.maintain_sinks())
    except Stop:
        pass
    assert kept == ["p-live"]
    db.x("delete from realtime")


def test_a_purge_waits_for_kafka_and_keys_it_couldnt_remove_are_tried_again(monkeypatch):
    """Kafka away (often right after a start, when the bin's first purge runs): nothing goes, the purge fails and is tried
    again. A key whose removal still failed part-way is kept as left behind and removed on a later round, never forgotten."""
    from app import kafkakeys, recycle
    from app.services import ApiError
    import pytest
    db.init(); rt.init(); kafkakeys.init()
    db.x("delete from kafka_keys"); db.x("delete from kafka_keys_left")

    class Down:
        def list_topics(self, timeout=None):
            raise RuntimeError("broker down")
    monkeypatch.setattr(rt, "_kadmin", lambda: Down())
    with pytest.raises(ApiError, match="Kafka isn't answering"):
        asyncio.run(rt.kafka_ready())
    from app import localgit
    monkeypatch.setattr(recycle, "_live", lambda r: False)
    monkeypatch.setattr(localgit, "purged", lambda *a: None)
    dropped = []

    async def drop_topic(pid, short):
        dropped.append(short)
    monkeypatch.setattr(rt, "drop_topic", drop_topic)
    with pytest.raises(ApiError, match="Kafka isn't answering"):
        asyncio.run(recycle._purge(None, "p", {"kind": "eventstream", "name": "orders", "payload": {"rows": {}}, "ref": "eventstream:orders"}))
    assert dropped == []                                 # (the topic, with its events, too: not while Kafka is away)
    db.x("insert into kafka_keys (id, project_id, stream, label, username, created_by, created_sub, created_at) values "
         "('k1', 'p', 'orders', 'shop', 'wsk-p-k1', 'ada', 's', 0)")

    async def gone_fails(user):
        raise RuntimeError("broker down")
    monkeypatch.setattr(kafkakeys, "_gone", gone_fails)
    asyncio.run(kafkakeys.forget("p", "orders"))
    assert [r["username"] for r in db.q("select username from kafka_keys_left")] == ["wsk-p-k1"]
    removed = []

    async def gone_ok(user):
        removed.append(user)
    monkeypatch.setattr(kafkakeys, "_gone", gone_ok)
    monkeypatch.setattr(rt, "_risingwave_started", lambda: asyncio.sleep(0))
    db.x("delete from kafka_users_left")
    assert asyncio.run(rt.purge_kafka_users()) == ["wsk-p-k1"] and removed == ["wsk-p-k1"]
    assert not db.q("select 1 from kafka_keys_left")


def test_revoking_an_event_key_through_another_eventstream_is_an_error():
    import pytest
    from app import eventkeys
    from app.services import ApiError
    db.init(); eventkeys.init()
    kid, _ = eventkeys.create("p", "orders", "shop", type("U", (), {"username": "ada", "sub": "s"})())
    with pytest.raises(ApiError, match="No such key on this eventstream"):
        eventkeys.revoke("p", "payments", kid)
    assert db.q("select 1 from event_keys where id=?", kid)
    eventkeys.revoke("p", "orders", kid)
    assert not db.q("select 1 from event_keys where id=?", kid)
