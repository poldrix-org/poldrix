"""Data contracts: one spelling of types, what changed, what breaks a contract, and statements stopped before they do."""
import pytest

from app import contracts, db
from app.services import ApiError


def test_one_spelling_whoever_read_the_columns():
    assert contracts.spelled("int") == "integer" and contracts.spelled("string") == "varchar"
    assert contracts.spelled("decimal(10, 2)") == contracts.spelled("decimal(10,2)") == "decimal(10,2)"
    assert contracts.spelled("timestamptz") == "timestamp(6) with time zone"
    assert contracts.kind("struct") == contracts.kind("row(a varchar, b integer)") == "row"


def test_what_changed():
    before = [("id", "integer"), ("amount", "decimal(10,2)"), ("note", "varchar")]
    after = [("id", "int"), ("amount", "double"), ("region", "string")]          # (the catalog's spelling: no change for id)
    added, removed, retyped = contracts.diff(before, after)
    assert added == ["region"] and removed == ["note"] and retyped == [["amount", "decimal(10,2)", "double"]]


def test_what_breaks_a_contract():
    k = {"columns": [["id", "integer"], ["amount", "decimal(10,2)"]]}
    assert contracts.breaks(k, [("id", "int"), ("amount", "decimal(10, 2)"), ("extra", "varchar")]) == []    # (added: fine)
    assert contracts.breaks(k, [("id", "bigint")]) == ["id is bigint, not integer", "amount is gone"]


@pytest.fixture
def contracted():
    db.init(); contracts.init()
    db.x("delete from table_contracts")
    db.x("insert into table_contracts values (?,?,?,?,?,?,?)", "lh", "sales", "orders", '[["id", "integer"], ["amount", "double"]]', "", "x", 0)
    yield
    db.x("delete from table_contracts")


@pytest.mark.parametrize("sql", ["ALTER TABLE sales.orders DROP COLUMN amount", "ALTER TABLE lh.sales.orders RENAME COLUMN id TO order_id",
                                 "ALTER TABLE sales.orders ALTER COLUMN amount SET DATA TYPE varchar", "DROP TABLE sales.orders",
                                 "CREATE OR REPLACE TABLE sales.orders AS SELECT 1 AS id", "SELECT 1; drop table sales.orders"])
def test_stopped_before_it_breaks(contracted, sql):
    with pytest.raises(ApiError, match="breaks the contract of sales.orders"):
        contracts.check_sql(sql, "lh", "dbo")


@pytest.mark.parametrize("sql", ["ALTER TABLE sales.orders ADD COLUMN region varchar", "ALTER TABLE sales.orders DROP COLUMN note",
                                 "DROP TABLE sales.other", "CREATE TABLE sales.new AS SELECT 1 AS x", "SELECT * FROM sales.orders",
                                 "-- break contract\nALTER TABLE sales.orders DROP COLUMN amount", "DROP TABLE other_lh.sales.orders"])
def test_not_stopped(contracted, sql):
    contracts.check_sql(sql, "lh", "dbo")
