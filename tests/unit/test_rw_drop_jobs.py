"""A workspace's RisingWave jobs dropped one by one before its database (realtime._drop_jobs): sinks, views, tables, sources."""
import asyncio

from app import realtime as rt


class Fake:
    def __init__(self):
        self.ran = []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, q, args=None):
        q = q.as_string(None) if hasattr(q, "as_string") else q
        self.ran.append(q)
        rows = {"rw_sinks": [("public", "to_lake")], "rw_materialized_views": [("public", "per_minute")],
                "rw_tables": [("public", "orders")], "rw_sources": [("public", 'odd"name')]}
        return type("R", (), {"fetchall": lambda s: next((v for k, v in rows.items() if f"rw_catalog.{k} " in q), [])})()


def test_jobs_go_one_by_one_in_order(monkeypatch):
    f = Fake()
    monkeypatch.setattr(rt.psycopg, "connect", lambda **k: f)
    asyncio.run(rt._drop_jobs("ws_x"))
    drops = [q for q in f.ran if q.startswith("DROP")]
    assert drops == ['DROP SINK IF EXISTS "public"."to_lake" CASCADE', 'DROP MATERIALIZED VIEW IF EXISTS "public"."per_minute" CASCADE',
                     'DROP TABLE IF EXISTS "public"."orders" CASCADE', 'DROP SOURCE IF EXISTS "public"."odd""name" CASCADE']


def test_no_database_no_trouble(monkeypatch):
    def boom(**k):
        raise rt.psycopg.OperationalError("database does not exist")
    monkeypatch.setattr(rt.psycopg, "connect", boom)
    asyncio.run(rt._drop_jobs("ws_gone"))
