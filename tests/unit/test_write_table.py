"""lh.write_table (images/notebook/poldrix.py, poldrix_tables.py) against a real PyIceberg catalog: a table made, replaced
and added to without Spark, from everything it takes."""
import importlib
import sys

import pyarrow as pa
import pytest
from support import repo_path

ROOT = repo_path("images/notebook")


@pytest.fixture
def lh(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    for m in ("poldrix", "poldrix_tables"):
        monkeypatch.delitem(sys.modules, m, raising=False)
    p = importlib.import_module("poldrix")
    from pyiceberg.catalog.sql import SqlCatalog
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    monkeypatch.setattr(p.Lakehouse, "catalog", property(lambda self: cat))
    yield p.Lakehouse("sales", "Sales", "w/1")


def rows(lh, name):
    return sorted(lh.catalog.load_table(name).scan().to_arrow().to_pylist(), key=str)


def test_makes_replaces_and_adds(lh):
    import pandas as pd
    assert lh.write_table("bronze_web.visits", pd.DataFrame({"Visit ID": [1, 2], "page": ["a", None]})) == 2
    assert rows(lh, "bronze_web.visits") == [{"visit_id": 1, "page": "a"}, {"visit_id": 2, "page": None}]
    assert lh.write_table("sales.bronze_web.visits", [{"visit_id": 3, "page": "c"}], mode="append") == 1
    assert len(rows(lh, "bronze_web.visits")) == 3
    lh.write_table("bronze_web.visits", pa.table({"visit_id": [9], "country": ["NL"]}))         # a column more, one less
    assert rows(lh, "bronze_web.visits") == [{"visit_id": 9, "page": None, "country": "NL"}]
    assert lh.write_table("visits", [{"a": 1}], mode="append") == 1 and rows(lh, "dbo.visits") == [{"a": 1}]


def test_a_duckdb_query_a_reader_and_no_rows(lh):
    import duckdb
    assert lh.write_table("s.big", duckdb.sql("select i, i * 2 as twice from range(250000) t(i)")) == 250000
    t = pa.table({"i": pa.array([1], pa.int64()), "twice": pa.array([5], pa.int64())})
    assert lh.write_table("s.big", t.to_reader(), mode="append") == 1
    assert lh.catalog.load_table("s.big").scan().to_arrow().num_rows == 250001
    assert lh.write_table("s.none", duckdb.sql("select 1 as a where false")) == 0       # (made all the same)
    assert [f.name for f in lh.catalog.load_table("s.none").schema().fields] == ["a"]
    assert lh.write_table("s.big", duckdb.sql("select i, i as twice from range(0) t(i)")) == 0 and rows(lh, "s.big") == []


def test_says_what_is_wrong(lh):
    lh.write_table("s.t", [{"a": 1}])
    with pytest.raises(ValueError, match="sales.s.t has no column b"):
        lh.write_table("s.t", [{"a": 1, "b": 2}], mode="append")
    with pytest.raises(ValueError, match="both be named a_b"):
        lh.write_table("s.t2", [{"a b": 1, "a-b": 2}])
    with pytest.raises(ValueError, match="overwrite"):
        lh.write_table("s.t", [{"a": 1}], mode="replace")
    with pytest.raises(TypeError, match="DuckDB query"):
        lh.write_table("s.t", "a,b")
    assert rows(lh, "s.t") == [{"a": 1}]
