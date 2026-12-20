"""Shortcuts whose source gained a column are made again on the next read (Trino refuses such a view as stale)."""
import asyncio

import trino

from app import db, services as svc, shortcuts as sc

MSG = ("View 'deptlh.sales.forecast' is stale or in invalid state: stored view column count (11) does not match column count derived "
       "from the view query analysis (12)")


def test_only_a_recorded_table_shortcut_is_healed(monkeypatch):
    sc.init()
    made = []

    async def fake_sql(tok, sql, catalog):
        made.append(sql)
        return []

    async def fake_spark(user, catalog, schema, name, parts):
        made.append(("spark", parts))

    class Tok:
        def __init__(self, pid):
            pass

        async def get(self):
            return "identity-token"
    from app import lakefiles, maintenance, pipelines as pl
    monkeypatch.setattr(maintenance, "_sql", fake_sql)
    monkeypatch.setattr(maintenance, "Token", Tok)
    monkeypatch.setattr(sc, "add_spark_dialect", fake_spark)

    async def fake_allow(user, catalog, schema, name):
        assert user.token == "identity-token"                         # (as the workspace, like the rest)
    monkeypatch.setattr(sc, "_allow_replace", fake_allow)
    monkeypatch.setattr(lakefiles, "project_of", lambda cat: "p-dept")
    monkeypatch.setattr(pl, "identity", lambda pid: {"sub": "ws"})
    assert not asyncio.run(sc.heal_stale("some other error"))
    assert not asyncio.run(sc.heal_stale(MSG))                       # not a shortcut Studio made
    sc._record("deptlh", "table", "sales.forecast", {"table": "goldlh.sales.forecast"}, "steward")
    assert asyncio.run(sc.heal_stale(MSG))
    assert 'CREATE OR REPLACE VIEW "deptlh"."sales"."forecast"' in made[0] and '"goldlh"."sales"."forecast"' in made[0]
    assert made[1] == ("spark", ["goldlh", "sales", "forecast"])
    db.x("delete from shortcuts where catalog='deptlh'")


def test_run_sql_retries_once_after_healing(monkeypatch):
    calls = []

    def fake_run(token, query, catalog, schema, limit):
        calls.append(query)
        if len(calls) == 1:
            raise trino.exceptions.TrinoQueryError({"message": MSG, "errorName": "VIEW_IS_STALE"})
        return ["x"], [[1]]

    async def healed(message):
        return True
    monkeypatch.setattr(svc, "_run_sql", fake_run)
    monkeypatch.setattr(sc, "heal_stale", healed)

    class U:
        token = "t"
    assert asyncio.run(svc.run_sql(U(), "SELECT * FROM deptlh.sales.forecast", "deptlh")) == (["x"], [[1]])
    assert len(calls) == 2
