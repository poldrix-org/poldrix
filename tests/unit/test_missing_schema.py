"""Trino's "Access Denied" for a schema that isn't there says what's actually wrong."""
import asyncio

from app import services as svc


OPS = object()


def _ops_too(monkeypatch, everything=(("information_schema",), ("bronze",))):
    """The person sees bronze; the platform's operator sees every schema there is."""
    async def run_sql(user, q, catalog=None, schema=None, limit=500):
        assert q == 'SHOW SCHEMAS FROM "lh_1"'
        return ["Schema"], [list(r) for r in (everything if user is OPS else (("information_schema",), ("bronze",)))]

    async def ops():
        return OPS
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(svc, "_ops", ops)


def test_missing_schema_is_named(monkeypatch):
    _ops_too(monkeypatch)
    out = asyncio.run(svc.missing_schema(None, "Access Denied: Cannot create table lh_1.dbo.orders"))
    assert "no schema dbo in lh_1" in out and "CREATE SCHEMA lh_1.dbo" in out and "bronze" in out
    assert asyncio.run(svc.missing_schema(None, "Access Denied: Cannot create table lh_1.bronze.orders")) is None    # (it's there: a real refusal)
    assert asyncio.run(svc.missing_schema(None, "Table 'x' does not exist")) is None


def test_unseen_lakehouse_keeps_the_refusal(monkeypatch):
    async def run_sql(*a, **k):
        raise svc.ApiError("Access Denied")
    monkeypatch.setattr(svc, "run_sql", run_sql)
    assert asyncio.run(svc.missing_schema(None, "Access Denied: Cannot create table other.dbo.t")) is None


def test_a_schema_you_cant_read_isnt_missing(monkeypatch):
    from app import datagov, lakefiles
    _ops_too(monkeypatch, (("information_schema",), ("bronze",), ("product_sales",)))
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p1")

    async def names(pid=None):
        return {"p1": "Shop Finance"}
    monkeypatch.setattr(datagov, "workspace_names", names)
    out = asyncio.run(svc.missing_schema(None, "Access Denied: Cannot select from table lh_1.product_sales.v"))
    assert "can't read lh_1.product_sales" in out and "Shop Finance" in out and "no schema" not in out
    assert "you can read: bronze" in out and "product_sales." not in out.split("you can read:")[1]
