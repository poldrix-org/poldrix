"""A hand-over's plan names the source's Quality checks steps that would have nothing left to check (a table's checks go
with it), so the source's nightly pipeline doesn't start failing with "No table of ... has quality checks" after the move."""
import json

import pytest

from app import db, handover, pipelines as pl, quality


@pytest.fixture
def src():
    quality.init()
    pl.init()
    for t in ("quality_tables", "pipelines"):
        db.x(f"delete from {t}")

    def table(sch, tbl):
        db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values (?,?,?,?)", "dit", "silver", sch, tbl)

    def pipeline(name, *steps):
        return db.x("insert into pipelines (project_id, name, steps, created_by, created_at) values (?,?,?,?,?)",
                    "dit", name, json.dumps(list(steps)), "admin", db.now())
    return table, pipeline


def q(name, lh="silver", target="", mode="warn"):
    return {"kind": "quality", "name": name, "lakehouse": lh, "target": target, "mode": mode}


def test_steps_left_with_nothing_to_check_are_named(src):
    table, pipeline = src
    table("sales", "customers")
    pipeline("Nightly", {"kind": "refresh", "name": "silver", "lakehouse": "silver"}, q("quality_silver"), q("quality_gold", lh="gold"))
    pipeline("Customers only", q("check", target="sales.customers", mode=""))
    pipeline("Something else", q("check", target="sales.orders"))
    out = handover.quality_steps_emptied("silver", "dit", [("sales", "customers")], [])
    assert [(e["pipeline"], e["step"], e["target"]) for e in out] == [("Nightly", "quality_silver", ""), ("Customers only", "check", "sales.customers")]
    assert "they all move" in out[0]["note"] and "warn that there's nothing to check" in out[0]["note"]
    assert "which moves with its checks" in out[1]["note"] and "it will fail" in out[1]["note"]


def test_a_lakehouse_that_keeps_checked_tables_and_pipelines_that_move_are_fine(src):
    table, pipeline = src
    table("sales", "customers")
    table("sales", "orders")
    pipeline("Nightly", q("quality_silver"))
    moving = pipeline("Customers load", q("check", target="sales.customers"))
    assert handover.quality_steps_emptied("silver", "dit", [("sales", "customers")], [{"kind": "pipeline", "id": moving, "name": "Customers load"}]) == []


def test_a_lake_view_is_remade_as_its_workspace(monkeypatch):
    """_remake_as_owner reaches lakeviews: a hand-over of a lake view remakes it as its new workspace."""
    import asyncio
    from app import lakeviews
    done = []

    async def as_owner(catalog, user):
        return "owner-of-" + catalog

    async def execute(who, statement, catalog, dialect=""):
        done.append((who, statement, catalog, dialect))
        return {}
    monkeypatch.setattr(lakeviews, "as_owner", as_owner)
    monkeypatch.setattr(lakeviews, "execute", execute)
    asyncio.run(handover._remake_as_owner("sales", "CREATE ...", object()))
    assert done == [("owner-of-sales", "CREATE ...", "sales", "trino")]
