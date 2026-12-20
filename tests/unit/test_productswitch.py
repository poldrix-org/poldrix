"""Switching a workspace from plain shares to its product subscription: what reads the product's tables, and the views."""
import asyncio
import json

from app import db, productswitch, products as pr, productsubs, shortcuts, sharing


def test_plan_finds_shortcuts_items_and_shares(monkeypatch):
    db.init()
    for m in (shortcuts, sharing, pr, productsubs):
        m.init()
    for t in ("shortcuts", "table_shares", "lakehouses"):
        db.x(f"delete from {t}")
    db.x("insert into lakehouses (catalog, project_id) values ('fin', 'f')")
    p = {"id": 1, "name": "Sales & orders", "slug": "sales_orders", "catalog": "sales", "project_id": "s"}
    s = {"id": 9, "status": "active", "major": 1, "minor": 0, "lakehouse": "fin", "to_pid": "f"}
    monkeypatch.setattr(pr, "get", lambda ref: p)
    monkeypatch.setattr(productsubs, "current", lambda pid_, to: s)
    # (a published version keeps [name, type] pairs)
    monkeypatch.setattr(productsubs, "version_of", lambda p_, a, b: {"tables": [{"schema": "core", "table": "fact_sales", "columns": [["id", "integer"], ["revenue", "double"]]},
                                                                               {"schema": "core", "table": "dim_customer", "columns": None}]})
    import app.nbstore as nb
    import app.definitions as df
    import app.datagov as dg

    async def access(user, pid):
        return (True, True)

    async def export(user, pid, items_only=False):
        return {"queries/margin.sql": b"-- runs on: lakehouse:fin\nselect sum(revenue) from sales.core.fact_sales", "queries/other.sql": b"select 1"}, []
    monkeypatch.setattr(nb, "access", access)
    monkeypatch.setattr(df, "export", export)
    monkeypatch.setattr(dg, "known_columns", lambda *a: [["id", "integer"], ["revenue", "double"], ["cost", "double"]])
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "fin", "table", "core.fact_sales", json.dumps({"table": "sales.core.fact_sales"}), "x", 1)
    db.x("insert into shortcuts values (?,?,?,?,?,?)", "fin", "table", "core.dim_date", json.dumps({"table": "ref.core.dim_date"}), "x", 1)
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id) values (?,?,?,?,?,?,?,?,?)",
         "s", "sales", "core", "fact_sales", "f", "ann", 1, "w", "t1")
    db.x("insert into table_shares (project_id, catalog, schema_name, table_name, to_pid, by, at, warehouse_id, table_id) values (?,?,?,?,?,?,?,?,?)",
         "s", "sales", "sales", "targets", "f", "ann", 1, "w", "t2")
    import app.lakeviews as lv
    import app.productrules as prules
    monkeypatch.setattr(lv, "list_for", lambda cat: [{"catalog": "fin", "schema": "finance", "name": "profit", "deps": [("sales", "core", "fact_sales"), ("fin", "core", "x")]},
                                                     {"catalog": "fin", "schema": "finance", "name": "other", "deps": [("ref", "core", "dim_date")]}] if cat == "fin" else [])
    monkeypatch.setattr(prules, "get", lambda pid: {"rows": [], "columns": [{"name": "No names"}]})
    x = asyncio.run(productswitch.plan(object(), "Sales & orders", "f"))
    assert x["lake_views"] == [{"lake_view": "fin.finance.profit", "reads": ["sales.core.fact_sales"], "will_read": ["fin.product_sales_orders.fact_sales__v1_0"]}]
    assert "No names" in x["lake_views_note"]
    assert x["shortcuts"] == [{"shortcut": "fin.core.fact_sales", "reads": "sales.core.fact_sales", "will_read": "fin.product_sales_orders.fact_sales__v1_0"}]
    assert x["columns_lost"] == [{"shortcut": "fin.core.fact_sales", "columns": ["cost"]}]
    assert x["items"] == [{"item": "queries/margin.sql", "names": ["sales.core.fact_sales"]}]
    assert [r["table"] for r in x["shares_to_subscription"]] == ["sales.core.fact_sales"]
    assert x["still_shared_outside_the_product"] == ["sales.sales.targets"]
    for t in ("shortcuts", "table_shares", "lakehouses"):
        db.x(f"delete from {t}")


def _nb(kernel, *cells):
    return json.dumps({"metadata": {"kernelspec": {"name": kernel}},
                       "cells": [{"cell_type": t, "source": s} for t, s in cells]}).encode()


def test_spark_notebooks_reading_a_switching_shortcut_are_found():
    """Spark can't read a product's view: a Spark notebook reading a shortcut that switches would fail. What it reads
    through the SQL endpoint (a lakehouse's .sql) is fine."""
    files = {
        "notebooks/nb_forecast.ipynb": _nb("python3", ("code", 'lh = poldrix.lakehouse("fin")\nspark = lh.spark()\nb = lh.sql("select 1")\n'
                                                              'x = spark.sql("""\n  select * from fin.reporting.budget""").toPandas()')),
        "notebooks/nb_short.ipynb": _nb("poldrix-sql", ("code", "SELECT * FROM reporting.budget")),
        "notebooks/nb_magic.ipynb": _nb("python3", ("code", "%%sql\nSELECT * FROM `fin`.`reporting`.`budget`")),
        "notebooks/nb_table.ipynb": _nb("python3", ("code", "df = spark.read.table('reporting.budget')")),
        "notebooks/nb_endpoint.ipynb": _nb("python3", ("code", 'spark = lh.spark()\nq = """select * from fin.reporting.budget"""\nlh.sql(q)'),
                                           ("code", 'lh.sql("insert into t select * from reporting.budget")')),
        "notebooks/nb_trino.ipynb": _nb("poldrix-python", ("code", "%%sql\nselect * from fin.reporting.budget")),
        "notebooks/nb_text.ipynb": _nb("python3", ("markdown", "reads `reporting.budget`"), ("code", ["x = ", "1"])),
        "notebooks/nb_other.ipynb": _nb("python3", ("code", "spark.table('reporting.budget_old'); spark.table('x.reporting.budget')")),
        "queries/q.sql": b"select * from fin.reporting.budget",
    }
    assert productswitch.spark_readers(files, ["fin.reporting.budget", "fin.core.dim_date"]) == [
        {"notebook": "nb_forecast", "reads": ["fin.reporting.budget"]},
        {"notebook": "nb_magic", "reads": ["fin.reporting.budget"]},
        {"notebook": "nb_short", "reads": ["fin.reporting.budget"]},
        {"notebook": "nb_table", "reads": ["fin.reporting.budget"]}]
    assert productswitch.spark_readers(files, []) == []


def test_switching_waits_for_spark_readers(monkeypatch):
    async def plan(user, product, pid):
        return {"plan_id": "p1", "columns_lost": [], "spark_readers": [{"notebook": "nb_forecast", "reads": ["fin.reporting.budget"]}]}
    monkeypatch.setattr(productswitch, "plan", plan)
    import pytest
    with pytest.raises(productswitch.ApiError, match="nb_forecast"):
        asyncio.run(productswitch.apply(object(), "Sales", "f", "p1"))
