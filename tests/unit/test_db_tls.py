"""Outside Postgres and MySQL servers are reached over TLS with their certificate checked against the saved host name
(connections.pg_tls / mysql_tls), on every path: the test before saving, queries from code, copy jobs' table lists and a
mirror's slot clean-up. Only a connection saved with "don't check the certificate" (a test server; warned about and in the
audit record) skips the check."""
import asyncio
import json
import socket
import ssl
import sys
import types

import pytest

from app import audit, connections as cn, crypto, db, mcp_server as m
from app.auth import User

ANN = User(sid="", sub="s-ann", username="ann", name="Ann", token="kc")


class _Stop(Exception):
    pass


@pytest.fixture
def drivers(monkeypatch):
    """psycopg and pymysql that record how they were asked to connect."""
    seen = []

    def pg_connect(**kw):
        seen.append(("postgres", kw))
        raise _Stop()

    def my_connect(**kw):
        seen.append(("mysql", kw))
        raise _Stop()

    class Connection:
        def __init__(self, **kw):
            my_connect(**kw)
    pg = types.SimpleNamespace(connect=pg_connect, Error=_Stop, sql=types.SimpleNamespace(SQL=str, Identifier=str))
    my = types.SimpleNamespace(connect=my_connect, Error=_Stop, cursors=types.SimpleNamespace(SSCursor=object),
                               connections=types.SimpleNamespace(Connection=Connection), err=types.SimpleNamespace(OperationalError=_Stop))
    monkeypatch.setitem(sys.modules, "psycopg", pg)
    monkeypatch.setitem(sys.modules, "psycopg.sql", pg.sql)
    monkeypatch.setitem(sys.modules, "pymysql", my)
    monkeypatch.setitem(sys.modules, "pymysql.cursors", my.cursors)
    monkeypatch.setattr(cn, "check_host", lambda host, port, **kw: "203.0.113.7")
    from app import dbread
    monkeypatch.setattr(cn, "_there", lambda what, job, seconds: dbread.read(job))       # (not in a process of its own here)
    return seen


def test_postgres_checks_the_certificate_unless_saved_otherwise():
    tls = cn.pg_tls({"host": "db.example.com", "options": ""})
    assert tls["sslmode"] == "verify-full" and tls["sslrootcert"].endswith(".pem")
    assert cn.pg_tls({"host": "db.example.com", "options": json.dumps({"tls_unverified": True})}) == {"sslmode": "prefer"}


def test_mysql_requires_tls_and_checks_the_name_not_the_address():
    ctx = cn.mysql_tls({"host": "db.example.com", "options": ""})["ssl"]
    assert isinstance(ctx, ssl.SSLContext) and ctx.verify_mode == ssl.CERT_REQUIRED and ctx.check_hostname
    a, b = socket.socketpair()
    try:                                                  # (PyMySQL passes the address it connected to: the name is checked)
        s = ctx.wrap_socket(a, server_hostname="203.0.113.7", do_handshake_on_connect=False)
        assert s.server_hostname == "db.example.com"
    finally:
        a.close(); b.close()
    assert cn.mysql_tls({"host": "db.example.com", "options": json.dumps({"tls_unverified": True})}) == {}


def test_mysql_refuses_a_server_that_doesnt_offer_tls():
    """PyMySQL 1.x would go on unencrypted when the server (or whoever is in between) leaves TLS out of its offer."""
    import pymysql
    seen = []

    class Base(pymysql.connections.Connection):
        def __init__(self, **kw):
            self.ssl, self.server_capabilities = bool(kw.get("ssl")), 0         # (the offer, without TLS)

        def _request_authentication(self):
            seen.append("login sent")
    real = pymysql.connections.Connection
    pymysql.connections.Connection = Base
    try:
        with pytest.raises(pymysql.err.OperationalError, match="doesn't offer TLS"):
            cn.mysql_connect({"host": "db.example.com", "options": ""}, host="203.0.113.7")._request_authentication()
    finally:
        pymysql.connections.Connection = real
    assert seen == []


def test_every_path_asks_for_the_check(drivers):
    c = {"kind": "postgres", "host": "db.example.com", "port": 5432, "database": "crm", "username": "u", "password": "p", "options": ""}
    with pytest.raises(Exception):
        cn._test("postgres", "db.example.com", 5432, "crm", "u", "p", "", "203.0.113.7")
    with pytest.raises(Exception):
        cn.query_sync(c, "select 1")
    with pytest.raises(_Stop):
        cn._drop_slot(c, "poldrix_x")
    from app import copyjobs
    with pytest.raises(Exception):
        copyjobs._tables_sync(c)
    with pytest.raises(Exception):
        cn._test("mysql", "db.example.com", 3306, "crm", "u", "p", "", "203.0.113.7")
    with pytest.raises(Exception):
        cn.query_sync({**c, "kind": "mysql", "port": 3306}, "select 1")
    with pytest.raises(Exception):
        copyjobs._tables_sync({**c, "kind": "mysql", "port": 3306})
    pg = [kw for k, kw in drivers if k == "postgres"]
    my = [kw for k, kw in drivers if k == "mysql"]
    assert len(pg) == 4 and all(kw["sslmode"] == "verify-full" and kw["host"] == "db.example.com" for kw in pg)
    assert len(my) == 3 and all(isinstance(kw.get("ssl"), ssl.SSLContext) for kw in my)


def test_saving_without_the_check_is_said_and_audited(monkeypatch):
    db.init(); cn.init(); audit.init()
    db.x("delete from connections where project_id='ptls'")
    monkeypatch.setattr(cn, "check_host", lambda host, port, **kw: "203.0.113.7")
    monkeypatch.setattr(cn, "_test", lambda *a, **k: None)
    monkeypatch.setattr(crypto, "seal", lambda s: "sealed")
    asyncio.run(cn.save("ptls", "postgres", "crm", "db.example.com", 5432, "crm", "u", "p", ANN))
    asyncio.run(cn.save("ptls", "mysql", "lab", "lab.example.com", 3306, "crm", "u", "p", ANN, tls_unverified=True))
    rows = {r["name"]: r for r in db.q("select name, options from connections where project_id='ptls'")}
    assert not cn.tls_unverified(rows["crm"]) and cn.tls_unverified(rows["lab"])
    assert "tls_unverified" in audit.FIELDS                     # (the save's audit record carries the choice)

    async def writer(ref):
        return {"project-id": "ptls", "project-name": "T"}
    monkeypatch.setattr(m, "_writer", writer)
    tok = m._user.set(ANN)
    try:
        fn = getattr(m.create_connection, "__wrapped__", None) or getattr(m.create_connection, "fn", None) or m.create_connection
        out = asyncio.run(fn("T", "lab2", "postgres", "lab.example.com", "crm", "u", "p", tls_unverified=True))
    finally:
        m._user.reset(tok)
    assert "isn't checked" in out["warning"]
    db.x("delete from connections where project_id='ptls'")
