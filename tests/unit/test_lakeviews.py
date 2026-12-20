"""Materialized lake views: parsing Fabric's statements, lineage order, refresh with constraints."""
import asyncio

import pytest

from app import lakeviews as lv
from app.services import ApiError


@pytest.fixture(autouse=True)
def _contributor(monkeypatch, request):
    """The tests act as a contributor of the lakehouse's workspace (test_writer_check checks the check)."""
    if request.node.name != "test_lake_view_statements_need_a_contributor":
        async def ok(user, catalog):
            return None
        monkeypatch.setattr(lv, "_require_writer", ok)

SILVER = """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS DepotLake.silver.parcel_scans
(
CONSTRAINT weight_chk CHECK (Weight!=0) ON MISMATCH DROP
)
AS SELECT
S.Courier_ID, P.Parcel_ID, S.Weight, S.Depot_ID
FROM DepotLake.bronze.`parcels` P
LEFT JOIN DepotLake.bronze.`scans` S on P.PARCEL_ID = S.PARCEL_ID"""
CLEANED = """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS DepotLake.silver.checked_scans
(
CONSTRAINT depot_id_chk CHECK (Depot_ID is not null) ON MISMATCH FAIL
)
AS SELECT Courier_ID, Parcel_ID, Depot_ID FROM DepotLake.silver.parcel_scans"""
GOLD = """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS gold.ParcelRoute
AS SELECT
   distinct(Route_Code) AS Route_Code,
   Parcel_ID
FROM silver.checked_scans
GROUP BY Route_Code, Parcel_ID;"""


def test_statement_detection():
    assert lv.is_statement(SILVER) and lv.is_statement("-- c\nrefresh materialized lake views")
    assert lv.is_statement("DROP MATERIALIZED LAKE VIEW IF EXISTS gold.x")
    assert not lv.is_statement("CREATE MATERIALIZED VIEW x AS SELECT 1")
    assert not lv.is_statement("SELECT 'create materialized lake view'")


def test_parse_silver_with_constraint_and_backticks():
    v = lv.parse_create(SILVER, "depotlake")
    assert (v["catalog"], v["schema"], v["name"]) == ("depotlake", "silver", "parcel_scans")
    assert v["if_not_exists"] and not v["replace"]
    assert v["constraints"] == [{"name": "weight_chk", "check": "Weight!=0", "action": "drop",
                                 "trino": "Weight <> 0"}]
    assert v["deps"] == [("depotlake", "bronze", "parcels"), ("depotlake", "bronze", "scans")]
    assert "`" not in v["select"] and 'depotlake.bronze."parcels"' in v["select"]


def test_parse_defaults_fail_and_relative_names():
    v = lv.parse_create(CLEANED, "depotlake")
    assert v["constraints"][0]["action"] == "fail" and v["constraints"][0]["trino"] == "NOT Depot_ID IS NULL"
    g = lv.parse_create(GOLD, "depotlake")
    assert (g["schema"], g["name"]) == ("gold", "parcelroute")
    assert g["deps"] == [("depotlake", "silver", "checked_scans")]
    one = lv.parse_create("CREATE MATERIALIZED LAKE VIEW t2 COMMENT 'x''y' AS WITH a AS (SELECT 1 x) SELECT * FROM a JOIN t1 ON true", "lh")
    assert (one["schema"], one["name"], one["comment"]) == ("dbo", "t2", "x'y")
    assert one["deps"] == [("lh", "dbo", "t1")]          # the CTE is not a dependency


TRINO_VIEW = """CREATE MATERIALIZED LAKE VIEW lh.silver.shipments
(CONSTRAINT late CHECK (date_diff('minute', ready_at, delivered_at) >= 0) ON MISMATCH DROP)
AS SELECT CAST(ready AS timestamp(6)) AS ready_at, delivered_at,
       date_diff('minute', CAST(ready AS timestamp(6)), delivered_at) AS minutes, CAST(code AS bigint) AS code
FROM lh.bronze.invoices"""


def test_trino_sql_keeps_its_meaning():
    """SQL from run_sql / pipelines is Trino: read as Spark it became TRY_CAST, zoned timestamps, and a date_diff on dates."""
    v = lv.parse_create(TRINO_VIEW, "lh", dialect="trino")
    sel = v["select"].upper()
    assert v["dialect"] == "trino"
    assert "TIME ZONE" not in sel and "TRY_CAST" not in sel
    assert "DATE_DIFF('MINUTE', CAST(READY AS TIMESTAMP(6)), DELIVERED_AT)" in sel
    assert v["constraints"][0]["trino"].upper() == "DATE_DIFF('MINUTE', READY_AT, DELIVERED_AT) >= 0"


def test_spark_stays_the_default_for_notebooks():
    v = lv.parse_create(SILVER, "depotlake")
    assert v["dialect"] == "spark" and "`" not in v["select"]         # Spark backticks still read
    with pytest.raises(ApiError):
        lv.parse_create(TRINO_VIEW, "lh", dialect="tsql")


def test_definitions_replay_a_view_in_its_dialect(monkeypatch):
    from app import definitions, lakefiles
    seen = {}

    async def fake_execute(user, sql, catalog, dialect="spark"):
        seen.update(sql=sql, dialect=dialect)
        return [], []

    async def fake_run_sql(user, sql, *a, **k):
        return [], []

    async def fake_explore(user, cat):
        return []

    monkeypatch.setattr(lv, "execute", fake_execute)
    monkeypatch.setattr(lakefiles, "project_of", lambda cat: "p1")
    monkeypatch.setattr(definitions.svc, "run_sql", fake_run_sql)
    monkeypatch.setattr(definitions.svc, "explore", fake_explore)
    for header, want in (("-- materialized lake view\n-- dialect: trino\n", "trino"), ("-- materialized lake view\n", "spark")):
        asyncio.run(definitions._table_in(FakeUser(), "p1", "lh.silver.shipments", (header + TRINO_VIEW).encode()))
        assert seen["dialect"] == want and not seen["sql"].lstrip().startswith("--")


@pytest.mark.parametrize("bad", [
    "CREATE MATERIALIZED LAKE VIEW x (CHECK (a > 1)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW x SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW x AS INSERT INTO t VALUES (1)",
])
def test_parse_errors_are_readable(bad):
    with pytest.raises(ApiError):
        lv.parse_create(bad, "lh")


class FakeUser:
    username = "tester"
    token = "t"


def test_refresh_order_constraints_and_skip(monkeypatch):
    issued = []
    fail_counts = {"silver.checked_scans": 0}

    async def fake_sql(user, query, catalog):
        issued.append(query)
        if "WHERE false" in query:
            raise ApiError("does not exist")
        if query.startswith("SELECT count(*), count_if"):
            if "parcel_scans\" AS" in query or "silver.parcel_scans" in query:
                return ["c"], [[10, fail_counts["silver.checked_scans"]]]
            return ["c"], [[12, 2]]
        if query.startswith("SELECT count(*) FROM \"depotlake\""):
            return ["c"], [[10]]
        if query.startswith("SELECT count(*) FROM ("):
            return ["c"], [[5]]
        return [], []
    monkeypatch.setattr(lv, "_sql", fake_sql)
    u = FakeUser()
    cols, rows = asyncio.run(lv.execute(u, SILVER, "depotlake"))
    assert rows[0][:4] == ["silver.parcel_scans", "success", 10, 2]
    assert any("WHERE coalesce((Weight <> 0), false)" in q for q in issued)
    asyncio.run(lv.execute(u, CLEANED, "depotlake"))
    asyncio.run(lv.execute(u, GOLD, "depotlake"))
    # IF NOT EXISTS: unchanged, no refresh
    n = len(issued)
    assert asyncio.run(lv.execute(u, GOLD, "depotlake"))[1][0][0].endswith("unchanged")
    assert len(issued) == n
    names = [v["view"] for v in asyncio.run(lv.refresh(u, "depotlake"))["views"]]
    assert names == ["silver.parcel_scans", "silver.checked_scans", "gold.parcelroute"]
    # a FAIL constraint stops that view and skips the ones reading it
    fail_counts["silver.checked_scans"] = 3
    r = asyncio.run(lv.refresh(u, "depotlake"))
    assert r["status"] == "failed"
    assert [d["status"] for d in r["views"]] == ["success", "failed", "skipped"]
    assert "depot_id_chk (3 rows)" in r["views"][1]["message"]
    with pytest.raises(ApiError, match="depot_id_chk"):
        asyncio.run(lv.execute(u, "REFRESH MATERIALIZED LAKE VIEW silver.checked_scans", "depotlake"))
    lin = lv.lineage("depotlake")
    assert [[n["key"][2] for n in col] for col in lin] == [["parcels", "scans"], ["parcel_scans"],
                                                          ["checked_scans"], ["parcelroute"]]
    assert len(lv.runs_for("depotlake")) >= 3
    asyncio.run(lv.execute(u, "DROP MATERIALIZED LAKE VIEW gold.ParcelRoute", "depotlake"))
    assert lv.get("depotlake", "gold", "parcelroute") is None


def test_lake_view_statements_need_a_contributor(monkeypatch):
    """CREATE/REPLACE/REFRESH/DROP check write access first: nothing is stored for someone who may
    not change the lakehouse (a stored definition is what the next scheduled refresh runs)."""
    from app import lakefiles, nbstore
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p-victim" if c == "victimlh" else None)
    issued = []

    async def fake_sql(user, query, catalog):
        issued.append(query)
        return [], []
    monkeypatch.setattr(lv, "_sql", fake_sql)

    async def viewer(user, pid):
        return True, False
    monkeypatch.setattr(nbstore, "access", viewer)
    bad = "CREATE OR REPLACE MATERIALIZED LAKE VIEW victimlh.s.v AS SELECT 1 AS x"
    for stmt in (bad, "REFRESH MATERIALIZED LAKE VIEW victimlh.s.v", "DROP MATERIALIZED LAKE VIEW victimlh.s.v",
                 "REFRESH MATERIALIZED LAKE VIEWS"):
        with pytest.raises(ApiError, match="contributor"):
            asyncio.run(lv.execute(FakeUser(), stmt, "victimlh"))
    assert lv.get("victimlh", "s", "v") is None and issued == []


def test_failed_replace_keeps_the_old_definition(monkeypatch):
    async def fake_sql(user, query, catalog):
        if "WHERE false" in query:
            raise ApiError("does not exist")
        if "boom" in query:
            raise ApiError("column boom cannot be resolved")
        return ["c"], [[1]]
    monkeypatch.setattr(lv, "_sql", fake_sql)
    u = FakeUser()
    asyncio.run(lv.execute(u, "CREATE MATERIALIZED LAKE VIEW keeplh.s.v AS SELECT 1 AS x", "keeplh"))
    before = lv.get("keeplh", "s", "v")["select_sql"]
    with pytest.raises(ApiError):
        asyncio.run(lv.execute(u, "CREATE OR REPLACE MATERIALIZED LAKE VIEW keeplh.s.v AS SELECT boom FROM t", "keeplh"))
    assert lv.get("keeplh", "s", "v")["select_sql"] == before


def test_comment_becomes_the_description_unless_written_by_hand(monkeypatch):
    """A lake view's COMMENT is its governance description (not when someone described the table)."""
    from app import datagov, lakefiles
    datagov.init()
    monkeypatch.setattr(lakefiles, "project_of", lambda cat: "p-lv")
    k = ("lh", "gold", "kpi")
    ref = datagov.table_ref(*k)
    assert lv.comment_as_description(k, "Revenue per day.") and datagov.info("p-lv", ref)["description"] == "Revenue per day."
    assert lv.comment_as_description(k, "Revenue and margin per day.", old_comment="Revenue per day.")       # re-created: follows
    assert datagov.info("p-lv", ref)["description"] == "Revenue and margin per day."
    datagov.save_info("p-lv", ref, "steward", description="Written by the steward.")
    assert not lv.comment_as_description(k, "Something else.", old_comment="Revenue and margin per day.")
    assert datagov.info("p-lv", ref)["description"] == "Written by the steward."


def test_a_three_part_name_needs_no_lakehouse(monkeypatch):
    """run_sql without a lakehouse takes CREATE ... lh.schema.view: the three-part name says which lakehouse."""
    async def fake_sql(user, query, catalog):
        if "WHERE false" in query:
            raise ApiError("does not exist")
        return ["c"], [[1]]
    monkeypatch.setattr(lv, "_sql", fake_sql)
    asyncio.run(lv.execute(FakeUser(), "CREATE MATERIALIZED LAKE VIEW namedlh.s.v AS SELECT 1 AS x", ""))
    assert lv.get("namedlh", "s", "v")
    with pytest.raises(ApiError, match="lakehouse"):
        asyncio.run(lv.execute(FakeUser(), "CREATE MATERIALIZED LAKE VIEW s.v2 AS SELECT 1 AS x", ""))
