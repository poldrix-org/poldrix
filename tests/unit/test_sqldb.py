"""SQL databases (sqldb.py): who may do what, names, the size watch, the recycle bin (Postgres itself stood in for)."""
import asyncio

import pytest

from app import db, dataroles, recycle, sqldb
from app.auth import User
from app.services import ApiError
from support import repo_path

run = asyncio.run
ANN = User(sid="", sub="ann", username="ann", name="", token="t")
VIC = User(sid="", sub="vic", username="vic", name="", token="t")
RAY = User(sid="", sub="ray", username="ray", name="", token="t")


@pytest.fixture
def pg(monkeypatch):
    db.init(); sqldb.init(); recycle.init()
    db.x("delete from sql_databases"); db.x("delete from sqldb_logins"); db.x("delete from sqldb_editors")
    roles = {"ann": "admin", "vic": "viewer", "ray": "reader"}

    async def role_of(user, pid):
        return roles.get(user.sub, "")
    monkeypatch.setattr(dataroles, "role_of", role_of)

    async def wroles(pid):
        return {f"oidc~{k}": v for k, v in roles.items()}
    monkeypatch.setattr(dataroles, "workspace_roles", wroles)
    ran = []

    async def admin(stmts, dbname="sqldb"):
        ran.append((dbname, list(stmts)))
    monkeypatch.setattr(sqldb, "_admin", admin)
    sizes = {}

    async def rows_admin(sql, args=()):
        if "pg_database_size" in sql:
            return list(sizes.items())
        return []
    monkeypatch.setattr(sqldb, "_rows_admin", rows_admin)
    yield {"ran": ran, "sizes": sizes, "roles": roles}
    db.x("delete from sql_databases"); db.x("delete from sqldb_logins"); db.x("delete from sqldb_editors"); db.x("delete from recycle where kind='sqldb'")


def test_making_one(pg):
    with pytest.raises(ApiError, match="Contributors"):
        run(sqldb.create(VIC, "w1", "Orders"))
    with pytest.raises(ApiError, match="name"):
        run(sqldb.create(ANN, "w1", "1bad;drop"))
    d = run(sqldb.create(ANN, "w1", "Orders app"))
    assert d["dbname"].startswith("db_") and d["dbname"].endswith("_orders_app") and d["owner"] == d["dbname"] + "_owner"
    stmts = [s for _, ss in pg["ran"] for s in ss]
    assert any("CREATE DATABASE" in s and "OWNER" in s for s in stmts) and any("REVOKE ALL ON DATABASE" in s and "FROM PUBLIC" in s for s in stmts)
    assert any("GRANT SELECT ON TABLES TO" in s for s in stmts)                       # (viewers read what's made later too)
    with pytest.raises(ApiError, match="already"):
        run(sqldb.create(ANN, "w1", "orders APP"))
    assert [x["name"] for x in sqldb.list_for("w1")] == ["Orders app"] and sqldb.get("w1", "orders app")["id"] == d["id"]


def test_readers_dont_connect_or_query(pg):
    d = run(sqldb.create(ANN, "w1", "Orders"))
    with pytest.raises(ApiError, match="Readers"):
        run(sqldb.credentials(RAY, "w1", d["id"]))
    with pytest.raises(ApiError, match="Readers"):
        run(sqldb.run(RAY, "w1", d["id"], "SELECT 1"))
    with pytest.raises(ApiError, match="One statement"):
        run(sqldb.run(ANN, "w1", d["id"], "SELECT 1; SELECT 2"))


def test_the_size_watch_turns_it_read_only_and_back(pg, monkeypatch):
    d = run(sqldb.create(ANN, "w1", "Big"))
    monkeypatch.setattr(sqldb, "MAX_BYTES", 1000)
    pg["sizes"][d["dbname"]] = 5000
    pg["ran"].clear()
    assert run(sqldb.watch_once()) == 1 and sqldb.get("w1", d["id"])["read_only"] == 1
    assert any("pg_terminate_backend" in str(x) for _, ss in pg["ran"] for x in ss)          # (logins paused, sessions ended)
    with pytest.raises(ApiError, match="full"):
        run(sqldb.credentials(ANN, "w1", d["id"]))
    assert run(sqldb.watch_once()) == 0
    pg["sizes"][d["dbname"]] = 10
    assert run(sqldb.watch_once()) == 1 and sqldb.get("w1", d["id"])["read_only"] == 0


def test_delete_bins_it_and_logins_follow_the_workspace(pg):
    d = run(sqldb.create(ANN, "w1", "Orders"))
    db.x("insert into sqldb_logins values (?, 'vic', 'db_x_vic', 'read', 0)", d["id"])
    pg["roles"]["vic"] = "reader"                                                    # (now a reader: no login any more)
    run(sqldb.members_changed("w1"))
    stmts = [str(x) for _, ss in pg["ran"] for x in ss]
    assert not db.q("select 1 from sqldb_logins") and any("REASSIGN OWNED BY" in x for x in stmts) and any("DROP ROLE IF EXISTS" in x for x in stmts)
    with pytest.raises(ApiError, match="Contributors"):
        run(sqldb.delete(VIC, "w1", d["id"]))
    run(sqldb.delete(ANN, "w1", d["id"]))
    assert sqldb.list_for("w1") == [] and db.q("select 1 from recycle where kind='sqldb' and ref=?", f"sqldb:{d['id']}")
    run(sqldb.restore("w1", d["id"]))
    assert [x["name"] for x in sqldb.list_for("w1")] == ["Orders"]


def test_a_name_in_the_bin_can_be_used_again_and_no_shared_login_is_made(pg):
    d = run(sqldb.create(ANN, "w1", "Orders"))
    stmts = [str(x) for _, ss in pg["ran"] for x in ss]
    assert not any("_svc" in x for x in stmts) and not any(" LOGIN " in x for x in stmts)     # (only NOLOGIN roles: nobody's SQL shares a login)
    run(sqldb.delete(ANN, "w1", d["id"]))
    d2 = run(sqldb.create(ANN, "w1", "Orders"))                                     # (the old one waits in the bin)
    assert d2["id"] != d["id"]
    with pytest.raises(ApiError, match="again"):
        run(sqldb.restore("w1", d["id"]))


def test_a_failed_create_leaves_nothing(pg, monkeypatch):
    async def boom(stmts, dbname="sqldb"):
        if any("CREATE DATABASE" in str(x) for x in stmts):
            raise RuntimeError("no room")
        pg["ran"].append((dbname, list(stmts)))
    monkeypatch.setattr(sqldb, "_admin", boom)
    with pytest.raises(RuntimeError):
        run(sqldb.create(ANN, "w1", "Broken"))
    assert sqldb.list_for("w1") == [] and not db.q("select 1 from sql_databases")


def test_login_names_are_per_person_and_never_collide():
    d = {"dbname": "db_abc123_orders"}
    a, b = sqldb._login_name(d, "sub-aaaa-1"), sqldb._login_name(d, "sub-aaaa-2")
    assert a != b and len(a) <= 63 and a.startswith("db_abc123_orders_u")


class _Conn:
    """A stand-in for psycopg's connection: records who connected and what ran."""
    def __init__(self, log, user, password):
        self.log, self.user, self.password = log, user, password

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, *a):
        self.log.append((self.user, sql))

        class Cur:
            description, statusmessage = None, "DONE"
        return Cur()

    def commit(self):
        pass

    def rollback(self):
        pass


@pytest.fixture
def editor(pg, monkeypatch):
    """_connect stood in for: the passwords Studio set (from _admin's statements) are the ones that work."""
    import psycopg
    pws, log = {}, []

    async def admin(stmts, dbname="sqldb"):
        for x in stmts:
            t = x.as_string(None) if hasattr(x, "as_string") else str(x)
            pg["ran"].append((dbname, [t]))
            if "PASSWORD '" in t:
                who = t.split('"')[1]
                pws[who] = t.split("PASSWORD '")[1].split("'")[0]
    monkeypatch.setattr(sqldb, "_admin", admin)

    def connect(dbname="sqldb", autocommit=True, user="", password=""):
        if pws.get(user) != password:
            raise psycopg.OperationalError(f'connection failed: FATAL:  password authentication failed for user "{user}"')
        return _Conn(log, user, password)
    monkeypatch.setattr(sqldb, "_connect", connect)
    return {"pws": pws, "log": log}


def test_the_editor_runs_on_the_persons_own_login_made_on_first_use(pg, editor):
    d = run(sqldb.create(ANN, "w1", "Orders"))
    pg["roles"]["vic"] = "viewer"
    run(sqldb.run(ANN, "w1", d["id"], "CREATE TABLE t (id int)"))
    run(sqldb.run(VIC, "w1", d["id"], "SELECT 1"))
    users = {u for u, _ in editor["log"]}
    a, v = sqldb._editor_name(d, "ann"), sqldb._editor_name(d, "vic")
    assert users == {a, v} and a != v and not any(u.endswith("_svc") for u in users)
    assert len(a) <= 63 and a != sqldb._login_name(d, "ann")                     # (not the Connect login: its password stays theirs)
    import re
    assert re.search(r"_e[0-9a-f]{20}$", a) and not re.search(r"_e[0-9a-f]{20}$", sqldb._login_name(d, "ann"))   # (pg_hba's pattern)
    rows = {r["sub"]: r for r in db.q("select * from sqldb_editors where db_id=?", d["id"])}
    assert rows["ann"]["level"] == "owner" and rows["vic"]["level"] == "read" and rows["ann"]["secret"] != editor["pws"][a]   # (sealed)
    stmts = [x for _, ss in pg["ran"] for x in ss]
    assert any(f'GRANT "{d["reader"]}" TO "{v}"' in x for x in stmts) and any(f'REVOKE "{d["owner"]}" FROM "{v}"' in x for x in stmts)
    assert any(f'ALTER ROLE "{v}" SET default_transaction_read_only TO on' in x for x in stmts)
    n = len(pg["ran"])
    run(sqldb.run(ANN, "w1", d["id"], "SELECT 1"))
    assert len(pg["ran"]) == n                                                      # (the second time: the login is there)


def test_a_password_changed_from_inside_touches_only_that_persons_login_and_is_set_again(pg, editor):
    d = run(sqldb.create(ANN, "w1", "Orders"))
    pg["roles"]["vic"] = "admin"
    run(sqldb.run(ANN, "w1", d["id"], "SELECT 1"))
    run(sqldb.run(VIC, "w1", d["id"], "SELECT 1"))
    a, v = sqldb._editor_name(d, "ann"), sqldb._editor_name(d, "vic")
    vic_pw = editor["pws"][v]
    editor["pws"][a] = "mine"                         # (what ALTER ROLE … PASSWORD from a DO block does)
    run(sqldb.run(ANN, "w1", d["id"], "SELECT 1"))
    assert editor["pws"][a] != "mine" and editor["log"][-1][0] == a     # (Studio set a new one and went on)
    assert editor["pws"][v] == vic_pw                                   # (nobody else's login changed)


def test_an_editor_login_goes_when_its_persons_level_changes(pg, editor):
    d = run(sqldb.create(ANN, "w1", "Orders"))
    pg["roles"]["vic"] = "admin"
    run(sqldb.run(VIC, "w1", d["id"], "SELECT 1"))
    v = sqldb._editor_name(d, "vic")
    pg["ran"].clear()
    pg["roles"]["vic"] = "viewer"
    run(sqldb.members_changed("w1"))
    stmts = [x for _, ss in pg["ran"] for x in ss]
    assert any(f'DROP ROLE IF EXISTS "{v}"' in x for x in stmts) and not db.q("select 1 from sqldb_editors where sub='vic'")
    run(sqldb.run(VIC, "w1", d["id"], "SELECT 1"))
    assert db.q("select level from sqldb_editors where sub='vic'")[0]["level"] == "read"


def test_a_full_database_keeps_the_editor_but_a_deleted_one_doesnt(pg, editor, monkeypatch):
    d = run(sqldb.create(ANN, "w1", "Big"))
    run(sqldb.run(ANN, "w1", d["id"], "SELECT 1"))
    a = sqldb._editor_name(d, "ann")

    async def rows_admin(sql, args=()):
        if "pg_database_size" in sql:
            return [(d["dbname"], 5000)]
        if "rolname = ANY" in sql:
            return [(r,) for r in args[0]]
        return []
    monkeypatch.setattr(sqldb, "_rows_admin", rows_admin)
    monkeypatch.setattr(sqldb, "MAX_BYTES", 1000)
    pg["ran"].clear()
    run(sqldb.watch_once())
    stmts = [x for _, ss in pg["ran"] for x in ss]
    assert not any(f'"{a}" NOLOGIN' in x for x in stmts) and any(f"NOT IN ('{a}')" in x for x in stmts)
    pg["ran"].clear()
    run(sqldb.delete(ANN, "w1", d["id"]))
    stmts = [x for _, ss in pg["ran"] for x in ss]
    assert any(f'"{a}" NOLOGIN' in x for x in stmts)


def test_the_maintenance_databases_are_closed_at_start(pg):
    run(sqldb.server_setup())
    stmts = [x for _, ss in pg["ran"] for x in ss]
    assert all(f"REVOKE CONNECT, TEMPORARY ON DATABASE {d} FROM PUBLIC" in stmts for d in ("postgres", "sqldb", "template1"))


def test_pg_hba_lets_editor_and_service_logins_in_from_studios_network_only():
    import pathlib
    import re
    text = repo_path("deploy/sqldb-hba.conf").read_text().replace("$$", "$")   # (the stack's renderer takes $$ for a literal $)
    lines = [ln.split() for ln in text.splitlines() if ln.strip() and not ln.startswith("#")]
    users = [ln[2] for ln in lines]
    ed, everyone = users.index("/_e[0-9a-f]{20}$"), len(users) - 1
    assert lines[everyone][:3] == ["host", "all", "all"]
    assert lines[ed][3] == "${SQLDB_SUBNET:-10.231.66.0/24}" and lines[ed + 1][2:] == ["/_e[0-9a-f]{20}$", "all", "reject"]
    assert "/_svc$" in users and users.index("/_svc$") < everyone and ed < everyone
    assert re.search(r"_e[0-9a-f]{20}$", sqldb._editor_name({"dbname": "db_abc123_" + "x" * 40}, "sub"))
