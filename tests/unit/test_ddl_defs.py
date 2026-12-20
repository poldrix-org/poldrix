"""Tables as DDL in item definitions (definitions.py): clean text, renamed with their lakehouse, never dropped."""
import asyncio

from app import definitions as d

run = asyncio.run


def test_ddl_without_this_copys_location():
    sql = """CREATE TABLE lh.bronze.orders (
   id bigint,
   at timestamp(6)
)
WITH (
   format = 'PARQUET',
   format_version = 2,
   location = 's3://lakehouse/ws/abc/lh/bronze/orders-01a2',
   partitioning = ARRAY['day(at)']
)"""
    out = d._ddl_clean(sql)
    assert "location" not in out and "format_version" not in out and "partitioning = ARRAY['day(at)']" in out and out.endswith(")\n")
    assert d._ddl_clean("CREATE TABLE x (\n a int\n)\nWITH (\n   location = 's3://a/b'\n)") .count("location") == 0


def test_paths_follow_lakehouse_renames():
    files = {"tables/dev_lh.bronze.orders.sql": b"-- table\nCREATE TABLE dev_lh.bronze.orders (id bigint)\n", "workspace.json": b"{}"}
    out = d.renamed(files, {"dev_lh": "prod_lh"})
    assert "tables/prod_lh.bronze.orders.sql" in out and b"prod_lh.bronze.orders" in out["tables/prod_lh.bronze.orders.sql"]
    assert d.split("tables/prod_lh.bronze.orders.sql") == ("tables", "prod_lh.bronze.orders")


def test_tables_are_never_dropped_by_a_deployment():
    assert "left as it is" in run(d._remove(None, "w1", "tables", "lh.bronze.orders"))


def test_environment_spark_settings_are_checked():
    import pytest
    from app import pipelines as pl
    from app.services import ApiError
    ok = pl.spark_defaults("# mine\nspark.sql.shuffle.partitions 8\nspark.driver.memory=2g\nspark.jars.packages org.apache.spark:spark-avro_2.13:4.0.1, a:b:1.0\n")
    assert "spark.sql.shuffle.partitions 8" in ok and "spark.driver.memory 2g" in ok and ok.startswith("# mine")
    for bad, why in (("spark.sql.catalog.x foo", "set by the platform"), ("spark.hadoop.fs.s3a.access.key k", "set by the platform"),
                     ("hive.x 1", "starts with spark."), ("spark.driver.memory 8g", "at most 3g"), ("spark.jars.packages evil.jar", "Maven"),
                     ("spark.x", "needs a value")):
        with pytest.raises(ApiError, match=why):
            pl.spark_defaults(bad)
    assert pl.spark_defaults("") == ""
