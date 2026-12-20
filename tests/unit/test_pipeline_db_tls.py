"""Pipeline runs reach outside Postgres and MySQL servers as Studio does: the certificate checked against the connection's
host name (verify-full with the public CAs; for MySQL TLS required and the name checked), unless Studio says the connection
is a test server's (tls_verify false). Every connect of a run: SQL steps and scripts, Copy from a database, mirrors."""
import importlib
import ssl
import sys
import types
from pathlib import Path

import pytest

ROOT = next(p for p in (Path(__file__).resolve().parents[2] / "images" / "pipelines", Path("/srv/images/pipelines")) if p.exists())


class _Stop(Exception):
    pass


@pytest.fixture
def run(monkeypatch):
    """poldrix_pipelines with psycopg and pymysql that record how they were asked to connect."""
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
    pg = types.SimpleNamespace(connect=pg_connect, Error=_Stop)
    my = types.ModuleType("pymysql")
    my.connect, my.Error = my_connect, _Stop
    my.connections = types.SimpleNamespace(Connection=Connection)
    my.err = types.SimpleNamespace(OperationalError=_Stop)
    my.cursors = types.SimpleNamespace(SSCursor=object)
    my.constants = types.SimpleNamespace(CLIENT=types.SimpleNamespace(MULTI_STATEMENTS=1 << 16))
    for name, mod in (("psycopg", pg), ("pymysql", my), ("pymysql.cursors", my.cursors), ("pymysql.constants", my.constants)):
        monkeypatch.setitem(sys.modules, name, mod)
    monkeypatch.syspath_prepend(str(ROOT))
    for m in [m for m in sys.modules if m == "poldrix_pipelines" or m.startswith("poldrix_pipelines.")]:
        monkeypatch.delitem(sys.modules, m)
    try:
        try:
            pp = importlib.import_module("poldrix_pipelines")
        except ImportError as e:                   # (the run's own libraries aren't in Studio's test image)
            pytest.skip(f"poldrix_pipelines needs {e.name} here")
        yield pp, importlib.import_module("poldrix_pipelines.cdc"), importlib.import_module("poldrix_pipelines.dbtls"), seen
    finally:                                       # (imported here with fake drivers: not left for other tests)
        for m in [m for m in sys.modules if m == "poldrix_pipelines" or m.startswith("poldrix_pipelines.")]:
            sys.modules.pop(m, None)


CONN = {"host": "db.example.com", "port": 5432, "database": "crm", "username": "u", "password": "p"}


def test_the_helpers_follow_the_runs_flag(run):
    _, _, dbtls, _ = run
    assert dbtls.pg(CONN)["sslmode"] == "verify-full" and dbtls.pg(CONN)["sslrootcert"].endswith(".pem")
    assert dbtls.pg({**CONN, "tls_verify": True})["sslmode"] == "verify-full"
    assert dbtls.pg({**CONN, "tls_verify": False}) == {"sslmode": "prefer"}


def test_every_connect_of_a_run_checks_unless_told_otherwise(run):
    pp, cdc, _, seen = run
    pgc, myc = {**CONN, "kind": "postgres", "tls_verify": True}, {**CONN, "kind": "mysql", "port": 3306, "tls_verify": True}
    for c in (pgc, myc):
        with pytest.raises(_Stop):
            pp._db_connect(c)
    with pytest.raises(_Stop):
        cdc.Postgres(pgc, "public", "slot", print)
    with pytest.raises(_Stop):
        cdc.MySQL(myc, "shop", "slot", print)
    with pytest.raises(_Stop):
        pp._db_connect({**pgc, "tls_verify": False})
    with pytest.raises(_Stop):
        pp._db_connect({**myc, "tls_verify": False})
    pg = [kw for k, kw in seen if k == "postgres"]
    my = [kw for k, kw in seen if k == "mysql"]
    assert [kw["sslmode"] for kw in pg] == ["verify-full", "verify-full", "prefer"]
    assert all(isinstance(kw["ssl"], ssl.SSLContext) and kw["ssl"].check_hostname for kw in my[:2]) and "ssl" not in my[2]
    assert all(kw["host"] == "db.example.com" for kw in pg + my)       # (the name: what the certificate is checked against)


def test_a_mysql_server_without_tls_is_refused(run):
    _, _, dbtls, _ = run
    import pymysql
    sent = []

    class Base:
        def __init__(self, **kw):
            self.ssl, self.server_capabilities = bool(kw.get("ssl")), 0

        def _request_authentication(self):
            sent.append("login")
    pymysql.connections.Connection = Base
    with pytest.raises(_Stop):
        dbtls.mysql_connect(CONN, host="db.example.com")._request_authentication()
    assert sent == []
