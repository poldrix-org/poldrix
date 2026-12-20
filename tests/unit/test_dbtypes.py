"""Database copies keep the types the source declares, not the ones guessed from the rows."""
import decimal
import importlib.util

import pyarrow as pa
from support import repo_path

spec = importlib.util.spec_from_file_location("dbtypes", repo_path("images/pipelines/poldrix_pipelines/dbtypes.py"))
dt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dt)


def test_sql_server_names():
    assert dt.mssql("int") == pa.int32() and dt.mssql("bigint") == pa.int64() and dt.mssql("tinyint") == pa.int32()
    assert dt.mssql("decimal(18,2)") == pa.decimal128(18, 2) and dt.mssql("numeric(38, 6)") == pa.decimal128(38, 6)
    assert dt.mssql("money") == pa.decimal128(19, 4) and dt.mssql("bit") == pa.bool_()
    assert dt.mssql("nvarchar(50)") == pa.string() and dt.mssql("uniqueidentifier") == pa.string()
    assert dt.mssql("datetime2(7)") == pa.timestamp("us") and dt.mssql("datetimeoffset(7)") == pa.timestamp("us", tz="UTC")
    assert dt.mssql("float") == pa.float64() and dt.mssql("float(24)") == pa.float32() and dt.mssql("date") == pa.date32()
    assert dt.mssql("varbinary(max)") == pa.binary()
    assert dt.mssql("geography") is None and dt.mssql("") is None        # left to the guess


def test_postgres_and_mysql_codes():
    assert dt.postgres(23) == pa.int32() and dt.postgres(1700, 12, 2) == pa.decimal128(12, 2) and dt.postgres(1700) is None
    assert dt.postgres(1184) == pa.timestamp("us", tz="UTC") and dt.postgres(999999) is None
    assert dt.mysql(3) == pa.int64() and dt.mysql(12) == pa.timestamp("us") and dt.mysql(246) is None


def test_an_all_null_column_keeps_its_declared_type():
    """The bug: a column that is NULL in every row of the first load became text (customers_archive.buyinggroupid)."""
    rows = [{"customerid": 1, "buyinggroupid": None, "creditlimit": decimal.Decimal("1100.00")},
            {"customerid": 2, "buyinggroupid": None, "creditlimit": None}]
    guessed = pa.Table.from_pylist(rows)
    assert pa.types.is_null(guessed.schema.field("buyinggroupid").type)
    t = dt.apply(guessed, {"customerid": pa.int32(), "buyinggroupid": pa.int32(), "creditlimit": pa.decimal128(18, 2)})
    assert t.schema.field("buyinggroupid").type == pa.int32() and t.column("buyinggroupid").null_count == 2
    assert t.schema.field("customerid").type == pa.int32() and t.schema.field("creditlimit").type == pa.decimal128(18, 2)
    assert t.schema.metadata[b"poldrix.declared"] == b"1"


def test_values_that_do_not_fit_keep_the_guess_and_unknown_columns_are_untouched():
    t = dt.apply(pa.Table.from_pylist([{"a": "x1", "b": 3.5}]), {"a": pa.int32()})
    assert t.schema.field("a").type == pa.string() and t.schema.field("b").type == pa.float64()
    same = pa.Table.from_pylist([{"a": 1}])
    assert dt.apply(same, {}) is same


def test_sql_server_spatial_and_clr_columns_are_read_as_values():
    sql, notes = dt.mssql_readable("SELECT * FROM [Application].[Cities]",
                                   {"CityID": "int", "Location": "geography", "Plan": "geometry", "Node": "hierarchyid", "V": "sql_variant", "Photo": "varbinary(max)"})
    assert sql == ("SELECT _src.[CityID], _src.[Location].Lat AS [Location_latitude], _src.[Location].Long AS [Location_longitude], "
                   "_src.[Plan].STX AS [Plan_x], _src.[Plan].STY AS [Plan_y], _src.[Node].ToString() AS [Node], "
                   "CAST(_src.[V] AS nvarchar(4000)) AS [V], _src.[Photo] FROM (SELECT * FROM [Application].[Cities]\n) AS _src")
    assert len(notes) == 4 and "STAsText" in notes[0]
    plain = "SELECT a FROM t"
    assert dt.mssql_readable(plain, {"a": "int", "b": "varbinary(50)"}) == (plain, [])       # (binary is kept as bytes)
    assert dt.mssql_readable(plain, {"": "geography"}) == (plain, []) and dt.mssql_readable(plain, {}) == (plain, [])
