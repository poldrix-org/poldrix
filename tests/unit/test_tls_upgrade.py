"""The upgrade that turned on the certificate check keeps every Postgres and MySQL connection that existed then working as
before: once, it marks them "certificate not checked" (the badge shows it, the audit log says the upgrade did it). New ones
are checked, and an admin turns the check on per connection, after which no later start marks it again."""
import asyncio
import json

import pytest

from app import audit, connections as cn, db
from app.auth import User
from app.services import ApiError

ANN = User(sid="", sub="s-ann", username="ann", name="Ann", token="kc")
PID = "tls-up"


def _add(name, kind, options=""):
    db.x("insert or replace into connections values (?,?,?,?,?,?,?,?,?,?,?)", PID, name, kind, "db.example.com", 5432, "crm",
         "u", None, options, "ann", 1.0)


def _opts(name):
    return json.loads(db.q("select options from connections where project_id=? and name=?", PID, name)[0]["options"] or "{}")


@pytest.fixture
def before(monkeypatch):
    db.init(); audit.init(); cn.init()
    db.x("delete from connections where project_id=?", PID)
    others = db.q("select project_id, name, options from connections")       # (other tests' connections: put back after)
    db.x("delete from connection_upgrades")
    _add("crm", "postgres")
    _add("shop", "mysql", json.dumps({"functions": True}))
    _add("erp", "mssql")
    _add("lab", "postgres", json.dumps({"tls_unverified": True}))
    said = []
    monkeypatch.setattr(audit, "record", lambda *a, **k: said.append((a, k)))
    yield said
    for r in others:
        db.x("update connections set options=? where project_id=? and name=?", r["options"], r["project_id"], r["name"])
    db.x("insert or ignore into connection_upgrades (name, at, changed) values (?,?,?)", cn.TLS_UPGRADE, 1.0, 0)


def test_once_the_connections_made_before_keep_working(before):
    assert sorted(x for x in cn.tls_upgrade() if x[0] == PID) == [(PID, "crm"), (PID, "shop")]   # (other tests' too)
    assert cn.tls_unverified({"options": json.dumps(_opts("crm"))}) and _opts("shop") == {"functions": True, "tls_unverified": True}
    assert _opts("erp") == {}                                            # (SQL Server: not this setting)
    assert {a[5] for a, _ in before if a[4] == PID} == {"connection:crm", "connection:shop"}
    assert all(a[0] == "upgrade" and a[3] == cn.TLS_UPGRADE_SAID for a, _ in before)


def test_never_again_once_an_admin_turned_the_check_on(before):
    cn.tls_upgrade()
    db.x("update connections set options='' where project_id=? and name='crm'", PID)        # (an admin turned it on)
    _add("new", "postgres")                                                               # (made after: checked)
    assert cn.tls_upgrade() == [] and cn.init() is None
    assert _opts("crm") == {} and _opts("new") == {}


def test_turning_the_check_on_is_tried_first(before, monkeypatch):
    cn.tls_upgrade()
    monkeypatch.setattr(cn, "check_host", lambda host, port=0, internal=False: "203.0.113.9")
    monkeypatch.setattr(cn.crypto, "unseal", lambda v: "pw")
    tried = []

    def refused(kind, host, port, database, username, password, options="", addr=None):
        tried.append(options)
        raise OSError("certificate verify failed")
    monkeypatch.setattr(cn, "_test", refused)
    with pytest.raises(ApiError, match="stays unchecked"):
        asyncio.run(cn.set_tls_check(ANN, PID, "crm", True))
    assert tried == ["{}"] and _opts("crm") == {"tls_unverified": True}
    monkeypatch.setattr(cn, "_test", lambda *a, **k: None)
    assert asyncio.run(cn.set_tls_check(ANN, PID, "shop", True))["certificate_checked"] is True
    assert _opts("shop") == {"functions": True}
    assert asyncio.run(cn.set_tls_check(ANN, PID, "shop", False))["warning"] == cn.UNVERIFIED_WARNING
    assert _opts("shop") == {"functions": True, "tls_unverified": True}
