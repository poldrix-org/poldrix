"""Connections used from code (connections.query): only database kinds, contributors only, the password stays in Studio."""
import asyncio

import pytest

from app import connections as cn, nbstore
from app.auth import User
from app.services import ApiError

run = asyncio.run


def test_only_database_kinds_and_sane_params():
    for kind in ("s3", "secret"):
        with pytest.raises(ApiError, match="Only database connections"):
            cn.query_sync({"kind": kind}, "SELECT 1")
    with pytest.raises(ApiError, match="One statement"):
        cn.query_sync({"kind": "postgres"}, "  ")
    with pytest.raises(ApiError, match="params"):
        cn.query_sync({"kind": "postgres"}, "SELECT 1", params="x")


def test_viewers_dont_use_connections_from_code(monkeypatch):
    async def access(user, pid):
        return True, False
    monkeypatch.setattr(nbstore, "access", access)
    with pytest.raises(ApiError, match="Contributors"):
        run(cn.query(User(sid="", sub="v", username="v", name="", token="t"), "w1", "crm", "SELECT 1"))


def test_cells_become_json():
    import datetime as dt
    import decimal
    assert cn._cell(decimal.Decimal("1.50")) == "1.50" and cn._cell(dt.date(2026, 1, 2)) == "2026-01-02" and cn._cell(b"\x00") == {"base64": "AA=="}


def test_sqldb_changes_only_mirror_slots():
    from app import sqldb
    for bad in ("", "pg_x", "poldrix_ZZ", "poldrix_0123456789abcdef; drop"):
        with pytest.raises(ApiError, match="slot name"):
            sqldb.changes_sync({"dbname": "x"}, "peek", {"slot": bad})


def test_pgoutput_decodes_keys():
    import struct
    from app import pgoutput
    rel = b"R" + struct.pack(">I", 7) + b"public\0orders\0" + b"d" + struct.pack(">H", 2) + b"\x01id\0" + b"\0" * 8 + b"\x00amount\0" + b"\0" * 8
    tup = struct.pack(">H", 2) + b"t" + struct.pack(">I", 1) + b"5" + b"n"
    ins = b"I" + struct.pack(">I", 7) + b"N" + tup
    com = b"C" + b"\0" + b"\0" * 8 + struct.pack(">Q", (1 << 32) + 16) + b"\0" * 8
    out = list(pgoutput.decode([rel, ins, com], {}))
    assert out == [("row", ("public", "orders"), {"id": "5"}), ("commit", (1 << 32) + 16, None)] and pgoutput.lsn(out[1][1]) == "1/10"


def test_sqldb_prefix_is_the_platforms():
    with pytest.raises(ApiError, match="sqldb-"):
        run(cn.save("w1", "postgres", "sqldb-orders", "db.example.com", 5432, "d", "u", "p", User(sid="", sub="a", username="a", name="", token="t")))


def test_rows_are_capped_by_count_and_bytes(monkeypatch):
    assert cn._capped(iter([(1,), (2,), (3,)]), 2) == ([(1,), (2,)], True)
    assert cn._capped(iter([(1,), (2,)]), 2) == ([(1,), (2,)], False)
    monkeypatch.setattr(cn, "MAX_QUERY_BYTES", 100)
    rows, cut = cn._capped(iter([("x" * 60,)] * 5), 100)
    assert cut and len(rows) == 1


def test_nobodys_sql_runs_on_a_sql_databases_own_connection(monkeypatch):
    """Its login (the mirror's) is shared by every run of the mirror: a DO block that COMMITs out of the read-only default can
    set its password, so people's statements (code, functions, quality comparisons) never run on it."""
    async def access(user, pid):
        return True, True
    monkeypatch.setattr(nbstore, "access", access)
    ann = User(sid="", sub="a", username="a", name="", token="t")
    with pytest.raises(ApiError, match="own connection"):
        run(cn.query(ann, "w1", "sqldb-db-abc123-orders", "DO $$ BEGIN COMMIT; END $$"))
    assert cn.sqldb_own("SQLDB-x") and not cn.sqldb_own("erp")
    from app import db, qualitycompare
    db.init(); cn.init()
    db.x("insert or replace into connections values (?,?,?,?,?,?,?,?,?,?,?)", "w1", "sqldb-db-abc123-orders", "postgres", "sqldb", 5432,
         "db_abc123_orders", "db_abc123_orders_repl", "x", '{"functions": true}', "a", 0.0)
    try:
        assert "sqldb-db-abc123-orders" not in cn.for_functions("w1")
        with pytest.raises(ApiError, match="own connection"):
            run(qualitycompare._source("w1", {"params": {"other": {"connection": "sqldb-db-abc123-orders"}}}, "SELECT 1"))
    finally:
        db.x("delete from connections where project_id='w1'")


def test_a_statement_that_writes_is_told_from_one_that_reads():
    from app.connections import _gives_rows
    for q in ("SELECT 1", "(select 1)", "-- x\nselect 'insert'", "WITH a AS (SELECT 'update') SELECT * FROM a", "values (1)", "INSERT INTO t VALUES (1); SELECT 1", "TABLE t"):
        assert _gives_rows(q), q
    for q in ("INSERT INTO t VALUES (1)", "create table t (a int)", "with a as (select 1) insert into t select * from a", "/* x */ UPDATE t SET a=1", "insert into t values (1) returning a;"):
        assert not _gives_rows(q), q
