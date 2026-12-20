"""Kafka keys: read/write rights only, shown once, listed for admins when their maker left."""
from app import crypto, db, kafkakeys as kk


def test_rights_are_read_and_write():
    from confluent_kafka.admin import AclOperation as Op, ResourcePatternType as P, ResourceType as R
    one = kk.acls("wsk-t-1", "ws.t.", "ws.t.orders")
    assert {(a.restype, a.name, a.resource_pattern_type) for a in one if a.restype == R.TOPIC} == {(R.TOPIC, "ws.t.orders", P.LITERAL)}
    assert {(a.restype, a.name, a.resource_pattern_type) for a in one if a.restype == R.GROUP} == {(R.GROUP, "ws.t.", P.PREFIXED)}
    every = kk.acls("ws-t", "ws.t.")
    assert {a.name for a in every} == {"ws.t."}
    for a in one + every:
        assert a.operation in (Op.READ, Op.WRITE, Op.DESCRIBE) and a.principal in ("User:wsk-t-1", "User:ws-t")
    assert not any(a.operation == Op.WRITE for a in every if a.restype == R.GROUP)


def test_shown_once_and_left_behind():
    db.init()
    kk.init()
    db.x("delete from kafka_keys")
    db.x("insert into kafka_keys (id, project_id, stream, label, username, created_by, created_sub, created_at, shown) values "
         "('a','p','orders','app','wsk-t-a','ann','s1',1,?), ('b','p','','etl','wsk-t-b','bob','s2',2,null)", crypto.seal("pw"))
    assert [k["id"] for k in kk.list_for("p", "orders")] == ["a", "b"] and [k["id"] for k in kk.list_for("p", "other")] == ["b"]
    assert kk.reveal_once("p", "s1") == {"username": "wsk-t-a", "password": "pw", "stream": "orders"}
    assert kk.reveal_once("p", "s1") is None
    assert [k["id"] for k in kk.left_behind("p", {"oidc~s1"})] == ["b"]
    kk.keep("p", "b")
    assert kk.left_behind("p", {"oidc~s1"}) == []
    db.x("delete from kafka_keys")


def test_keys_stop_while_their_workspace_or_stream_is_in_the_bin(monkeypatch):
    """Binned: a stream's own keys lose their rights and the workspace-wide keys get a DENY on its topic; restored: back as
    they were. A whole workspace: every key's rights go, and come back."""
    import asyncio
    from confluent_kafka.admin import AclPermissionType
    from app import realtime as rt
    db.init(); rt.init(); kk.init()
    db.x("delete from kafka_keys"); db.x("delete from realtime")
    pid = "p-kk"
    db.x("insert into realtime (project_id, tag, kafka_user, kafka_password, rw_password, ro_password, retired) values (?,?,?,?,?,?,?)",
         pid, "t", "ws-t", crypto.seal("pw"), crypto.seal("rw"), crypto.seal("ro"), 0)
    db.x("insert into kafka_keys (id, project_id, stream, label, username, created_by, created_sub, created_at) values "
         "('a', ?, 'orders', 'shop', 'wsk-t-a', 'ann', 's1', 1), ('b', ?, '', 'etl', 'wsk-t-b', 'bob', 's2', 2), "
         "('c', ?, 'payments', 'pay', 'wsk-t-c', 'ann', 's1', 3)", pid, pid, pid)
    acl = set()                                      # (user, topic or prefix, ALLOW/DENY)

    class Done:
        def result(self, timeout=None):
            return None

    class Admin:
        def create_acls(self, bs):
            for b in bs:
                acl.add((b.principal[5:], b.name, b.permission_type))
            return {b: Done() for b in bs}

        def delete_acls(self, fs):
            for f in fs:
                for x in [x for x in acl if x[0] == f.principal[5:] and (f.name is None or x[1] == f.name)
                          and f.permission_type in (AclPermissionType.ANY, x[2])]:
                    acl.discard(x)
            return {f: Done() for f in fs}
    monkeypatch.setattr(rt, "_admin_call", lambda fn: fn(Admin()))
    for k in db.q("select username, stream from kafka_keys"):
        Admin().create_acls(kk.acls(k["username"], rt.info(pid)["prefix"], rt.info(pid)["prefix"] + k["stream"] if k["stream"] else None))
    before = set(acl)
    prefix = rt.info(pid)["prefix"]
    asyncio.run(kk.suspend(pid, "orders"))
    assert not any(u == "wsk-t-a" for u, _, _ in acl)
    assert ("wsk-t-b", prefix + "orders", AclPermissionType.DENY) in acl and any(u == "wsk-t-c" for u, _, _ in acl)
    asyncio.run(kk.resume(pid, "orders"))
    assert acl == before
    asyncio.run(kk.suspend(pid))
    assert acl == set()
    asyncio.run(kk.resume(pid))
    assert acl == before

    def down(fn):
        raise RuntimeError("broker down")
    monkeypatch.setattr(rt, "_admin_call", down)
    import pytest
    from app.services import ApiError
    with pytest.raises(ApiError, match="Kafka isn't answering"):
        asyncio.run(kk.suspend(pid, "orders"))
    db.x("delete from kafka_keys"); db.x("delete from realtime")
