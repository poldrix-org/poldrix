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


TABLE = """-- table
CREATE TABLE lh.s.t (
   id bigint NOT NULL COMMENT 'it''s -- like (this); AS',
   "like" varchar,
   r ROW("a b" integer, c decimal(10, 2))
)
COMMENT 'a location; /* x */'
WITH (
   format = 'PARQUET',
   partitioning = ARRAY['day(at)']
)
"""


def test_a_file_in_tables_makes_only_what_it_is_named_after(monkeypatch):
    import pytest
    from app import lakefiles
    from app.services import ApiError
    ran = []

    async def run_sql(user, sql, *a, **k):
        ran.append(sql)
        return [], []

    async def explore(user, cat):
        return []
    monkeypatch.setattr(lakefiles, "project_of", lambda cat: "p1")
    monkeypatch.setattr(d.svc, "run_sql", run_sql)
    monkeypatch.setattr(d.svc, "explore", explore)
    one = lambda text, name="lh.s.t": run(d._table_in(None, "p1", name, text.encode()))      # noqa: E731
    assert "made" in one(TABLE) and "CREATE TABLE IF NOT EXISTS lh.s.t (" in ran[-1]
    assert "made" in one('-- table\nCREATE TABLE lh."my-s"."T x" (\n   a integer\n)\nWITH (\n)\n', "lh.my-s.T x")
    assert "made" in one("-- view\nCREATE VIEW lh.s.t COMMENT U&'caf\\00e9' SECURITY DEFINER AS\nSELECT ';' a FROM lh.s.b\n")
    assert "SECURITY INVOKER" in ran[-1] and "DEFINER" not in ran[-1]
    ran.clear()
    for bad in ("-- table\nCREATE TABLE lh.s.t AS SELECT * FROM hr.p.pay", "-- table\nCREATE TABLE lh.s.t (a) AS SELECT * FROM hr.p.pay",
                "-- table\nCREATE TABLE lh.s.t (a integer) WITH (format = 'ORC') AS SELECT 1", "-- table\nDROP TABLE lh.s.t",
                "-- table\nCREATE TABLE lh.s.other (a integer)", "-- table\nCREATE TABLE hr.s.t (a integer)", "-- table\nCREATE TABLE s.t (a integer)",
                "-- table\nCREATE TABLE lh.s.t (LIKE hr.p.pay)", "-- table\nCREATE TABLE lh.s.t (a integer, like hr.p.pay INCLUDING PROPERTIES)",
                "-- table\nCREATE TABLE lh.s.t (a integer) WITH (location = 's3://b/hr')", "-- table\nCREATE TABLE lh.s.t (a integer); DROP TABLE hr.p.pay",
                "-- table\nCREATE TABLE lh.s.t /* x */ (a integer)", "-- table\nCREATE VIEW lh.s.t SECURITY DEFINER AS SELECT * FROM hr.p.pay",
                "-- view\nINSERT INTO lh.s.t SELECT * FROM hr.p.pay", "-- view\nCREATE VIEW lh.s.v AS SELECT 1", "-- view\nCREATE VIEW lh.s.t AS SELECT 1; DROP TABLE hr.p.pay",
                "-- view\nCREATE TABLE lh.s.t (a integer)", "-- VIEW\nCREATE VIEW lh.s.t SECURITY DEFINER AS SELECT 1", "-- x\nDROP TABLE lh.s.t",
                "-- table\nCREATE TABLE lh.s.t (a integer) WITH (\"data_location\" = 's3://b/x')", "-- table\nCREATE TABLE lh.s.t (a integer) WITH (\"Location\" = 's3://b/x')",
                "-- table\nCREATE TABLE lh.s.t (a integer) WITH (format = 'ORC', \"a=b\" = 'x')", "-- table\nCREATE TABLE lh.s.t (a integer) WITH (U&\"l\\006fcation\" = 'x')",
                "-- table\nCREATE TABLE lh.s.t (a integer) WITH (extra_properties = MAP(ARRAY['write.data.path'], ARRAY['x']))",
                "DELETE FROM hr.p.pay", "", "-- materialized lake view\nDROP MATERIALIZED LAKE VIEW hr.p.v",
                "-- materialized lake view\nCREATE MATERIALIZED LAKE VIEW hr.p.v AS SELECT 1"):
        with pytest.raises(ApiError):
            one(bad)
    assert not ran


def test_ordinary_table_properties_and_odd_views():
    from app import viewsec
    ok = """CREATE TABLE lh.s.t (
   location varchar,
   "a = b" integer
)
WITH (
   compression_codec = 'ZSTD',
   format = 'ORC',
   max_commit_retry = 4,
   object_store_layout_enabled = true,
   orc_bloom_filter_columns = ARRAY['location'],
   orc_bloom_filter_fpp = 5E-2,
   partitioning = ARRAY['location','bucket("a = b", 4)'],
   sorted_by = ARRAY['"a = b" DESC NULLS LAST']
)"""
    assert d._table_ddl(ok) == ["lh", "s", "t"]
    assert viewsec.as_invoker("CREATE VIEW a.b.c SECURITY /* x */ DEFINER AS SELECT 1") == "CREATE VIEW a.b.c SECURITY INVOKER AS SELECT 1"
    assert viewsec.as_invoker("CREATE VIEW a.b.c SECURITY DEFINER WITH (x = 'SECURITY DEFINER') AS SELECT 1") == \
        "CREATE VIEW a.b.c SECURITY INVOKER WITH (x = 'SECURITY DEFINER') AS SELECT 1"


def test_a_long_lake_view_from_a_file_lets_others_go_on(monkeypatch):
    import time
    from app import lakefiles, lakeviews
    monkeypatch.setattr(lakefiles, "project_of", lambda cat: "p1")

    async def nothing(*a, **k):
        return []

    async def ran(*a, **k):
        return [], []
    monkeypatch.setattr(d.svc, "explore", nothing)
    monkeypatch.setattr(d.svc, "run_sql", ran)
    monkeypatch.setattr(lakeviews, "execute", ran)
    real = lakeviews.parse_create
    monkeypatch.setattr(lakeviews, "parse_create", lambda *a: time.sleep(0.5) or real(*a))
    longest = [0.0]

    async def watch():
        while True:
            t = time.monotonic()
            await asyncio.sleep(0.01)
            longest[0] = max(longest[0], time.monotonic() - t)

    async def go():
        w = asyncio.ensure_future(watch())
        await asyncio.sleep(0.05)
        assert "made" in await d._table_in(None, "p1", "lh.s.t", b"-- materialized lake view\nCREATE MATERIALIZED LAKE VIEW lh.s.t AS SELECT 1 a")
        w.cancel()
    run(go())
    assert longest[0] < 0.4


def test_a_subscription_isnt_changed_by_a_file(monkeypatch):
    import pytest
    from app import subs
    from app.services import ApiError
    monkeypatch.setattr(d, "_one_of", lambda *a: None)
    monkeypatch.setattr(d.pl, "list_for", lambda pid: [{"name": "Weekly", "id": 1}])
    monkeypatch.setattr(subs, "is_sub", lambda p: True)
    for name, steps in (("Weekly", [{"kind": "sql", "sql": "SELECT 1"}]), ("New", [{"kind": "report", "report": "1"}])):
        with pytest.raises(ApiError, match="subscription"):
            d._pipeline(None, "p1", {"name": name, "steps": steps, "d": {}}, True)
