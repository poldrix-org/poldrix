"""Shared connections (docs/sharing.md): a workspace admin lets other workspaces use a database, REST, SFTP or S3
connection in their Copy steps, copy jobs and mirrors; their runs get the secret, they never see or change it, and the
owner stops it. Mirrors pick tables (an optional list; none: every table of the schema)."""
import asyncio
import importlib.util
from pathlib import Path

import pytest
from fastapi import HTTPException

from app import api, audit, connections as cn, crypto, db, pipelines as pl, recycle, services as svc
from app.auth import User
from app.services import ApiError
from support import repo_path

U = User(sid="", sub="u", username="ann", name="", token="t")
run = asyncio.run
A, B, C = "ws-owner", "ws-buyer", "ws-other"


def _cdc():
    root = repo_path("images/pipelines/poldrix_pipelines")
    spec = importlib.util.spec_from_file_location("cdc_shared", root / "cdc.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _conn(pid, name, kind, pw="secret-pw"):
    db.x("insert or replace into connections values (?,?,?,?,?,?,?,?,?,?,?)", pid, name, kind, "erp.example.com", 5432, "erp",
         "reader", crypto.seal(pw), "", "ann", 0.0)


@pytest.fixture
def st(monkeypatch):
    db.init()
    cn.init()
    pl.init()
    recycle.init()
    for t in ("connections", "connection_shares"):
        db.x(f"delete from {t}")
    _conn(A, "erp", "postgres")
    _conn(A, "api", "rest")
    _conn(A, "key", "secret")
    _conn(A, "feed", "kafka")
    s = {"admin": True, "member_of": {A: "Data & IT", B: "Purchasing", C: "Sales"}, "audit": []}
    monkeypatch.setattr(audit, "record", lambda who, sub, via, action, pid="", target="", ok=True, detail=None, **k:
                        s["audit"].append((action, pid, target, detail or {})))

    async def require(user, pid, act, what):
        if not s["admin"]:
            raise ApiError(f"Only workspace admins can {what}.")

    async def workspaces(user):
        return [{"project-id": p, "project-name": n} for p, n in s["member_of"].items()]

    async def names(pid=None):
        return {A: "Data & IT", B: "Purchasing", C: "Sales"}
    monkeypatch.setattr(svc, "require", require)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    from app import datagov
    monkeypatch.setattr(datagov, "workspace_names", names)
    return s


def test_share_use_and_stop(st):
    with pytest.raises(ApiError, match="no connection"):
        cn.get_usable(B, "erp")
    out = run(cn.share(U, A, "erp", B))
    assert out["with"] == "Purchasing" and st["audit"][-1][:3] == ("Shared a connection", A, "erp")
    c = cn.get_usable(B, "erp", with_secret=True)                 # (a run of B's gets it, password and all)
    assert c["shared_by"] == A and c["password"] == "secret-pw" and c["kind"] == "postgres"
    assert "password" not in cn.get_usable(B, "erp") and "secret" not in cn.get_usable(B, "erp")
    with pytest.raises(ApiError, match="Copy steps, copy jobs and mirrors only"):
        cn.get(B, "erp")                                          # (everything else of B's: notebooks, functions, SQL steps)
    assert [x["name"] for x in cn.shared_in(B)] == ["erp"] and cn.shared_in(C) == []
    assert [x["name"] for x in cn.usable(B)] == ["erp"] and cn.usable(B)[0]["shared_by"] == A
    assert cn.shares_of(A, "erp")[0]["to_pid"] == B
    with pytest.raises(ApiError, match="can't be shared further"):
        run(cn.share(U, B, "erp", C))
    run(cn.unshare(U, A, "erp", B))
    assert st["audit"][-1][:3] == ("Stopped sharing a connection", A, "erp")
    with pytest.raises(ApiError):
        cn.get_usable(B, "erp", with_secret=True)                 # (stopped: the next run is refused)
    assert cn.shared_in(B) == []
    with pytest.raises(ApiError, match="isn't shared"):
        run(cn.unshare(U, A, "erp", B))


def test_who_may_share_what(st):
    for name in ("key", "feed"):                                  # (secrets and stream sources stay with their workspace)
        with pytest.raises(ApiError, match="Only database, REST API, SFTP and S3"):
            run(cn.share(U, A, name, B))
    run(cn.share(U, A, "api", B))                                 # (a REST API: yes)
    with pytest.raises(ApiError, match="workspace you're in"):
        run(cn.share(U, A, "erp", "ws-stranger"))
    with pytest.raises(ApiError, match="own connection already"):
        run(cn.share(U, A, "erp", A))
    st["admin"] = False
    with pytest.raises(ApiError, match="Only workspace admins"):
        run(cn.share(U, A, "erp", B))
    with pytest.raises(ApiError, match="Only workspace admins"):
        run(cn.unshare(U, A, "api", B))
    _conn(A, "sqldb-x", "postgres")
    st["admin"] = True
    with pytest.raises(ApiError, match="SQL database"):
        run(cn.share(U, A, "sqldb-x", B))


def test_own_name_wins_and_clashes(st):
    _conn(B, "erp", "mysql", pw="bs-own")
    out = run(cn.share(U, A, "erp", B))
    assert "of its own called erp" in out["note"]
    assert cn.get_usable(B, "erp", with_secret=True)["password"] == "bs-own" and "shared_by" not in cn.get_usable(B, "erp")
    assert cn.shared_in(B) == []                                  # (hidden by its own)
    db.x("delete from connections where project_id=? and name='erp'", B)
    assert cn.get_usable(B, "erp")["shared_by"] == A
    _conn(C, "erp", "postgres")                                   # (a second owner with the same name: refused, never ambiguous)
    with pytest.raises(ApiError, match="Another workspace shares a connection called erp"):
        run(cn.share(U, C, "erp", B))
    db.x("update connections set kind='secret' where project_id=? and name='erp'", A)     # (replaced by a kind that isn't shareable)
    with pytest.raises(ApiError):
        cn.get_usable(B, "erp")


def test_deleting_cleans_up(st, monkeypatch):
    run(cn.share(U, A, "erp", B))
    run(cn.share(U, A, "api", C))
    with pytest.raises(ApiError, match="stop sharing"):
        recycle.connection(A, "erp", U)
    monkeypatch.setattr(recycle, "workspaces", lambda: {A})      # (the owner deleted, in the recycle bin: nothing is released)
    with pytest.raises(ApiError):
        cn.get_usable(B, "erp")
    assert cn.shared_in(B) == []
    monkeypatch.setattr(recycle, "workspaces", lambda: set())
    assert cn.get_usable(B, "erp")["shared_by"] == A             # (restored: as before)
    db.x("insert or replace into connection_shares values (?,?,?,?,?)", B, "mine", A, "bob", 0.0)
    cn.forget_workspace(A)                                        # (deleted for good: both ways)
    assert db.q("select * from connection_shares") == []
    db.x("insert into connection_shares values (?,?,?,?,?)", A, "erp", B, "ann", 0.0)
    cn.delete(A, "erp")
    assert cn.shares_of(A) == []


def test_steps_name_shared_connections_only_in_copy_and_mirror(st):
    run(cn.share(U, A, "erp", B))
    run(cn.share(U, A, "api", B))
    pl._validate_rendered(B, [{"kind": "mirror", "connection": "erp", "lakehouse": "lh", "target": "erp", "mode": "cdc"}], None)
    pl._validate_rendered(B, [{"kind": "copy", "connection": "erp", "lakehouse": "lh", "sql": "select 1", "target": "bronze.x", "mode": "overwrite"}], None)
    pl._validate_rendered(B, [{"kind": "copy", "connection": "api", "lakehouse": "lh", "source_url": "/orders", "target": "bronze.o", "mode": "overwrite"}], None)
    with pytest.raises(ApiError, match="Copy steps, copy jobs and mirrors only"):
        pl._validate_rendered(B, [{"kind": "sql", "connection": "erp", "sql": "update x set y = 1"}], None)
    assert cn.steps_use([{"kind": "copy", "connection": "erp"}], "erp", kinds=cn.SHARED_STEPS)
    assert not cn.steps_use([{"kind": "sql", "connection": "erp"}], "erp", kinds=cn.SHARED_STEPS)


class _Req:
    def __init__(self):
        self.headers = {"x-poldrix-connection-key": "k"}


def test_a_run_of_the_using_workspace_gets_the_secret(st, monkeypatch):
    steps = {"p": [{"kind": "mirror", "connection": "erp", "lakehouse": "lh", "target": "erp"}]}
    monkeypatch.setattr(api, "_verify", lambda r: ("", {"azp": "ws-b"}))
    monkeypatch.setattr(pl, "run_owner", lambda run_id: {"project_id": B, "pipeline_id": 1, "client_id": "ws-b"})
    monkeypatch.setattr(pl, "connection_key_ok", lambda run_id, key: key == "k")
    monkeypatch.setattr(api, "_going", lambda run_id, grace=0: None)          # (r1 runs)
    monkeypatch.setattr(pl, "get", lambda pid, i: {"steps": steps["p"]})
    monkeypatch.setattr(pl, "reachable", lambda pid, s: {})
    from app import sqldb
    monkeypatch.setattr(sqldb, "by_connection", lambda pid, name: None)
    with pytest.raises(HTTPException) as e:
        run(api.connection_for_run("erp", _Req(), "r1"))       # (not shared yet)
    assert e.value.status_code == 403
    run(cn.share(U, A, "erp", B))
    out = run(api.connection_for_run("erp", _Req(), "r1"))
    assert out["password"] == "secret-pw" and out["shared_by"] == A
    steps["p"] = [{"kind": "sql", "connection": "erp", "sql": "select 1"}]        # (a step that may not use it)
    with pytest.raises(HTTPException, match="only for Copy and Mirror"):
        run(api.connection_for_run("erp", _Req(), "r1"))
    steps["p"] = [{"kind": "mirror", "connection": "erp", "lakehouse": "lh", "target": "erp"},     # (a Mirror step beside one
                  {"kind": "sql", "connection": "erp", "sql": "delete from t"}]                    #  that may not: the run gets nothing)
    with pytest.raises(HTTPException, match="another step"):
        run(api.connection_for_run("erp", _Req(), "r1"))
    steps["p"] = [{"kind": "copy", "connection": "erp", "sql": "select 1"}]
    run(cn.unshare(U, A, "erp", B))
    with pytest.raises(HTTPException, match="nor shared with it"):
        run(api.connection_for_run("erp", _Req(), "r1"))       # (stopped: refused at once)


def test_a_sql_databases_own_connection_goes_to_its_mirror_steps_only(st, monkeypatch):
    _conn(A, "sqldb-db-abc123-orders", "postgres")
    steps = {"p": [{"kind": "mirror", "connection": "sqldb-db-abc123-orders", "lakehouse": "lh", "target": "orders"}]}
    monkeypatch.setattr(api, "_verify", lambda r: ("", {"azp": "ws-a"}))
    monkeypatch.setattr(pl, "run_owner", lambda run_id: {"project_id": A, "pipeline_id": 1, "client_id": "ws-a"})
    monkeypatch.setattr(pl, "connection_key_ok", lambda run_id, key: key == "k")
    monkeypatch.setattr(pl, "get", lambda pid, i: {"steps": steps["p"]})
    monkeypatch.setattr(api, "_going", lambda run_id, grace=0: None)           # (a run that's still going)
    monkeypatch.setattr(pl, "reachable", lambda pid, s: {})
    from app import sqldb
    monkeypatch.setattr(sqldb, "by_connection", lambda pid, name: {"dbname": "db_abc123_orders"})
    assert run(api.connection_for_run("sqldb-db-abc123-orders", _Req(), "r1"))["password"] == "secret-pw"
    for other in ({"kind": "copy", "connection": "sqldb-db-abc123-orders", "sql": "DO $$ BEGIN COMMIT; END $$"},
                  {"kind": "sql", "connection": "sqldb-db-abc123-orders", "sql": "select 1"}):
        steps["p"] = [steps["p"][0], other]
        with pytest.raises(HTTPException, match="only for its Mirror steps"):
            run(api.connection_for_run("sqldb-db-abc123-orders", _Req(), "r1"))
    with pytest.raises(ApiError, match="own connection"):
        run(cn.set_functions(U, A, "sqldb-db-abc123-orders", True))


# ── mirrors pick tables ──
def test_mirror_table_list(monkeypatch):
    from app import variables
    db.init()
    variables.init()
    assert pl.mirror_tables("") == "" and pl.mirror_tables(None) == ""
    assert pl.mirror_tables(" suppliers, PurchaseOrders ,suppliers,\n stock$1") == "suppliers,PurchaseOrders,stock$1"
    assert pl.mirror_tables(["a", "b"]) == "a,b" and pl.mirror_tables('["a", "b"]') == "a,b"
    for bad in ("public.orders", "a b", "1abc", "x;drop", ["ok", "no-dash"]):
        with pytest.raises(ApiError, match="table name"):
            pl.mirror_tables(bad)
    with pytest.raises(ApiError, match="500"):
        pl.mirror_tables([f"t{i}" for i in range(501)])
    monkeypatch.setattr(cn, "get", lambda *a, **k: {"kind": "postgres"})
    step = {"kind": "mirror", "connection": "c", "lakehouse": "lh", "target": "m", "tables": "a, b"}
    pl.validate("w", [step], "")
    assert step["tables"] == "a,b"                                # (stored as the run reads it)
    one = {"kind": "mirror", "connection": "c", "lakehouse": "lh", "target": "m", "tables": ""}
    pl.validate("w", [one], "")
    assert "tables" not in one
    with pytest.raises(ApiError, match="table name"):
        pl.validate("w", [{**step, "tables": "a.b"}], "")
    with pytest.raises(ApiError, match="no table list"):
        pl._validate_rendered("w", [{"kind": "mirror", "mode": "open", "lakehouse": "lh", "source_url": "Files/Zone", "target": "m", "tables": "a"}], None)
    assert "tables" in pl.STEP_KEYS


def test_runs_keep_only_the_listed_tables():
    cdc = _cdc()
    said = []
    tables = {"Suppliers": 1, "orders": 2, "stock": 3}
    assert cdc.picked(tables, [], said.append, "s") is tables
    assert cdc.picked(tables, ["suppliers", "stock", "gone"], said.append, "s") == {"Suppliers": 1, "stock": 3}
    assert "gone" in said[-1]
    with pytest.raises(cdc.Problem, match="none of the listed"):
        cdc.picked(tables, ["nope"], said.append, "s")
    both = {"Orders": 1, "orders": 2}                             # (an exact match comes first; otherwise case aside)
    assert cdc.picked(both, ["orders"], said.append, "s") == {"orders": 2}
    src = (Path(cdc.__file__).parent / "__init__.py").read_text()
    assert 'tables: str = ""' in src and "src.only = _mirror_only(step)" in src
    assert src.count("picked(self.tables") == 0 and (Path(cdc.__file__).read_text().count("self.tables = picked(self.tables") == 4)


def test_what_uses_a_connection_here():
    import json
    from app import connections as cn, db, runs
    runs.init()
    db.x("delete from pipelines where project_id='use-p'")
    step = {"kind": "copy", "connection": "erp", "lakehouse": "lh", "target": "a.b", "sql": "select 1"}
    for name, steps in (("copies", [step]), ("mirrors", [{**step, "kind": "mirror"}]), ("neither", [{**step, "connection": "other"}])):
        db.x("insert into pipelines (project_id, name, steps, schedule) values ('use-p', ?, ?, '')", name, json.dumps(steps))
    here = cn.used_in("use-p")["erp"]["here"]
    assert sorted((x["name"], x["kind"]) for x in here) == [("copies", "pipeline"), ("mirrors", "mirror")]
    assert cn.used_words([{"kind": "mirror"}, {"kind": "copy job"}, {"kind": "copy job"}]) == "2 copy jobs, 1 mirror"
    db.x("delete from pipelines where project_id='use-p'")
