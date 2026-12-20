"""Spark SQL in a notebook (images/notebook/poldrix.py, _fabric_paths): CREATE NAMESPACE <lakehouse>.<schema> makes the schema
where the SQL endpoint (Trino) and <lakehouse>.<schema>.<table> names see it, not dbo.<schema> inside dbo (Fabric's
two-part names, <lakehouse>.<table> = the table in dbo, were applied to schemas too); a schema inside a schema is refused."""
import importlib
import sys
import types

import pytest
from support import repo_path

ROOT = repo_path("images/notebook")


@pytest.fixture
def nb(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    import poldrix
    poldrix = importlib.reload(poldrix)
    lh = poldrix.Lakehouse(name="logistics", workspace="Logistics", warehouse="p1/logistics")
    poldrix._lh_for_session[1] = lh
    return poldrix, lh


@pytest.fixture
def spark(nb, monkeypatch):
    """A stand-in for pyspark's classes (none in the test image): what reaches Spark's own sql() / saveAsTable."""
    poldrix, lh = nb
    sent = []

    class SparkSession:
        conf = types.SimpleNamespace(get=lambda k, d=None: "org.apache.iceberg.spark.SparkCatalog"
                                     if k == "spark.sql.catalog.other_lh" else d)

        def sql(self, q, *a, **k):
            sent.append(q)

        def table(self, name):
            sent.append(("table", name))

    class DataFrameReader:
        def table(self, name):
            sent.append(("read", name))
    for m in ("load", "parquet", "csv", "json", "text", "orc"):
        setattr(DataFrameReader, m, lambda self, *a, **k: None)

    class DataFrameWriter:
        def __init__(self, s):
            self._spark = s

        def option(self, k, v):
            return self

        def options(self, **o):
            return self

        def partitionBy(self, *c):
            return self

        def format(self, f):
            return self

        def mode(self, m):
            return self

        def save(self, *a, **k):
            pass

        def saveAsTable(self, name, format=None, mode=None, partitionBy=None, **o):
            sent.append(("saveAsTable", name))
    for m in ("parquet", "csv", "json", "text", "orc"):
        setattr(DataFrameWriter, m, lambda self, *a, **k: None)
    sql_mod = types.ModuleType("pyspark.sql")
    sql_mod.SparkSession = SparkSession
    rw = types.ModuleType("pyspark.sql.readwriter")
    rw.DataFrameReader, rw.DataFrameWriter = DataFrameReader, DataFrameWriter
    monkeypatch.setitem(sys.modules, "pyspark", types.ModuleType("pyspark"))
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_mod)
    monkeypatch.setitem(sys.modules, "pyspark.sql.readwriter", rw)
    s = SparkSession()
    poldrix._fabric_paths(lh, s)
    sent.clear()
    return s, DataFrameWriter, sent


def test_create_namespace_makes_the_lakehouses_schema(spark):
    s, _, sent = spark
    s.sql("CREATE NAMESPACE IF NOT EXISTS logistics.bronze_erp")        # (was: logistics.dbo.bronze_erp)
    s.sql("create schema Logistics.silver")
    s.sql("CREATE NAMESPACE IF NOT EXISTS bronze_shipments")
    s.sql("-- a comment\nDROP NAMESPACE logistics.dbo_old")
    s.sql("SHOW TABLES IN logistics.bronze_erp")
    s.sql("USE logistics.bronze_erp")
    s.sql("DESCRIBE SCHEMA logistics.gold")
    assert sent == ["CREATE NAMESPACE IF NOT EXISTS logistics.bronze_erp", "create schema logistics.silver",
                    "CREATE NAMESPACE IF NOT EXISTS bronze_shipments", "-- a comment\nDROP NAMESPACE logistics.dbo_old",
                    "SHOW TABLES IN logistics.bronze_erp", "USE logistics.bronze_erp", "DESCRIBE SCHEMA logistics.gold"]


def test_two_part_table_names_still_mean_dbo(spark):
    s, _, sent = spark
    s.sql("SELECT * FROM logistics.blocks JOIN logistics.bronze_erp.trades t")
    s.sql("DESCRIBE logistics.blocks")
    s.table("logistics.blocks")
    assert sent == ["SELECT * FROM logistics.dbo.blocks JOIN logistics.bronze_erp.trades t",
                    "DESCRIBE logistics.dbo.blocks", ("table", "logistics.dbo.blocks")]


def test_fabric_tables_paths_make_their_schema_first(spark):
    s, Writer, sent = spark
    Writer(s).save("Tables/bronze_erp/trades")
    assert sent == ["CREATE NAMESPACE IF NOT EXISTS logistics.bronze_erp", ("saveAsTable", "logistics.bronze_erp.trades")]


def test_a_schema_inside_a_schema_is_refused(spark):
    s, _, sent = spark
    for q, fix in (("CREATE NAMESPACE IF NOT EXISTS logistics.dbo.bronze_x", "CREATE SCHEMA IF NOT EXISTS logistics.bronze_x"),
                   ("CREATE SCHEMA dbo.bronze_x", "CREATE SCHEMA IF NOT EXISTS <lakehouse>.bronze_x"),
                   ("create database other_lh.a.`b`", "CREATE SCHEMA IF NOT EXISTS other_lh.b")):
        with pytest.raises(ValueError, match="schema inside the schema") as e:
            s.sql(q)
        assert fix in str(e.value)
    s.sql("CREATE NAMESPACE other_lh.bronze")                                    # (another lakehouse's catalog: one level)
    s.sql("CREATE DATABASE IF NOT EXISTS spark_catalog.tmp")
    assert sent == ["CREATE NAMESPACE other_lh.bronze", "CREATE DATABASE IF NOT EXISTS spark_catalog.tmp"]
