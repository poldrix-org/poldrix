"""Batches over several tables, read whole (images/notebook/poldrix.py, Lakehouse.batch): rows are tagged with the
batch's id, the batch is logged complete last, a batch that failed is neither logged nor seen by readers and its rows go
when the next one starts; readers filter batch_id <= last_complete_batch."""
import importlib

import pyarrow as pa
import pytest
from support import repo_path

ROOT = repo_path("images/notebook")


class _Field:
    def __init__(self, name):
        self.name = name


class _Table:
    """A PyIceberg table stand-in over a pyarrow Table: scan / delete with GreaterThan, append."""
    def __init__(self, data: pa.Table):
        self.data = data

    def schema(self):
        return type("S", (), {"fields": [_Field(n) for n in self.data.column_names]})()

    def _keep(self, f, matching):
        import pyarrow.compute as pc
        if type(f).__name__ == "AlwaysTrue":
            return pa.array([matching] * self.data.num_rows)
        m = pc.greater(self.data[f.term.name], f.literal.value)
        return pc.fill_null(m if matching else pc.invert(m), not matching)

    def scan(self, row_filter=None, selected_fields=("*",)):
        from pyiceberg.expressions import AlwaysTrue
        rows = self.data.filter(self._keep(row_filter or AlwaysTrue(), True))
        cols = list(selected_fields) if selected_fields != ("*",) else rows.column_names
        return type("Scan", (), {"to_arrow": lambda s: rows.select(cols)})()

    def delete(self, f):
        self.data = self.data.filter(self._keep(f, False))

    def append(self, df):
        self.data = pa.concat_tables([self.data, df.select(self.data.column_names).cast(self.data.schema)]) if self.data.num_rows else df


class _Catalog:
    def __init__(self):
        self.tables, self.namespaces, self.fail_append = {}, set(), 0

    def load_table(self, ident):
        from pyiceberg.exceptions import NoSuchTableError
        if ident not in self.tables:
            raise NoSuchTableError(ident)
        t = self.tables[ident]
        if self.fail_append:
            from pyiceberg.exceptions import CommitFailedException
            orig = t.append

            def append(df):
                if self.fail_append:
                    self.fail_append -= 1
                    raise CommitFailedException("another commit came first")
                orig(df)
            t.append = append
        return t

    def create_namespace_if_not_exists(self, ns):
        self.namespaces.add(ns)

    def create_table_if_not_exists(self, ident, schema):
        self.tables.setdefault(ident, _Table(schema.empty_table()))


@pytest.fixture
def nb(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    import poldrix
    poldrix = importlib.reload(poldrix)
    cat = _Catalog()
    monkeypatch.setattr(poldrix.Lakehouse, "catalog", property(lambda self: cat))
    monkeypatch.setattr(poldrix, "lineage_source", lambda: "pipeline:7:nb_blocks")
    monkeypatch.setattr(poldrix.time, "sleep", lambda s: None)
    lh = poldrix.Lakehouse(name="logistics", workspace="Logistics", warehouse="p1/logistics")
    return poldrix, lh, cat


def _rows(cat, t):
    return cat.tables[t].data.to_pylist()


def test_a_batch_is_seen_whole_or_not_at_all(nb):
    poldrix, lh, cat = nb
    tables = ["bronze_shipments.blocks", "logistics.bronze_shipments.Stops"]
    assert lh.last_complete_batch("blocks") == 0                                  # (no log yet)
    with lh.batch("blocks", tables) as b:
        assert b.id == 1
        for t, n in (("bronze_shipments.blocks", 2), ("bronze_shipments.stops", 3)):
            cat.tables[t] = _Table(b.tag(pa.table({"h": list(range(n))})))
    assert lh.last_complete_batch("blocks") == 1
    log = _rows(cat, "dbo.batch_log")
    assert [(r["name"], r["batch_id"], r["tables"], r["source"]) for r in log] == \
        [("blocks", 1, "bronze_shipments.blocks,bronze_shipments.stops", "pipeline:7:nb_blocks")]
    assert "dbo" in cat.namespaces and log[0]["completed_at"] is not None

    with pytest.raises(RuntimeError, match="node went away"):                     # batch 2: one table written, then a failure
        with lh.batch("blocks", tables) as b:
            assert b.id == 2
            cat.tables["bronze_shipments.blocks"].append(b.tag(pa.table({"h": [9]})))
            raise RuntimeError("node went away")
    assert lh.last_complete_batch("blocks") == 1                                  # readers: batch_id <= 1, never half of 2
    assert len(_rows(cat, "dbo.batch_log")) == 1

    with lh.batch("blocks", tables) as b:                                         # the next one removes what 2 left, is 2 itself
        assert b.id == 2 and b.removed == {"bronze_shipments.blocks": 1}
        cat.tables["bronze_shipments.blocks"].append(b.tag(pa.table({"h": [5]})))
    assert [(r["h"], r["batch_id"]) for r in _rows(cat, "bronze_shipments.blocks")] == [(0, 1), (1, 1), (5, 2)]
    assert lh.last_complete_batch("blocks") == 2 and lh.last_complete_batch("other") == 0


def test_a_table_belongs_to_one_batch_name(nb):
    poldrix, lh, cat = nb
    with lh.batch("blocks", ["bronze_shipments.blocks"]):
        pass
    with pytest.raises(ValueError, match="belongs to one batch name"):
        lh.batch("prices", ["bronze_shipments.blocks", "bronze_shipments.prices"]).__enter__()
    with lh.batch("prices", ["bronze_shipments.prices"], log="bronze_shipments.batch_log") as b:   # (another log: its own ids)
        assert b.id == 1
    assert "bronze_shipments.batch_log" in cat.tables


def test_tables_need_the_column_and_names_are_checked(nb):
    poldrix, lh, cat = nb
    cat.tables["dbo.t"] = _Table(pa.table({"x": [1]}))
    with pytest.raises(ValueError, match="has no batch_id column"):
        lh.batch("b", ["t"]).__enter__()
    for bad in ({"name": "", "tables": ["t"]}, {"name": "b", "tables": "t"}, {"name": "b", "tables": ["a.b.c.d"]},
                {"name": "b", "tables": ["batch_log"]}, {"name": "b", "tables": ["t"], "column": "x;y"}):
        with pytest.raises(ValueError):
            lh.batch(**bad)
    with pytest.raises(RuntimeError, match="inside the batch"):
        lh.batch("b", ["t"]).tag(pa.table({"x": [1]}))


def test_tag_takes_pandas_arrow_and_replaces_the_column(nb):
    poldrix, lh, cat = nb
    with lh.batch("b", ["t2"]) as b:
        try:
            import pandas as pd
            assert b.tag(pd.DataFrame({"x": [1, 2]}))["batch_id"].tolist() == [1, 1]
        except ImportError:                                                       # (not in the test image; the notebook's has it)
            pass
        t = b.tag(pa.table({"x": [1], "batch_id": pa.array([99], pa.int64())}))
        assert t.column_names == ["x", "batch_id"] and t["batch_id"].to_pylist() == [1] and t.schema.field("batch_id").type == pa.int64()
        with pytest.raises(TypeError):
            b.tag([1, 2])


def test_the_log_write_is_tried_again_when_another_commit_came_first(nb):
    poldrix, lh, cat = nb
    with lh.batch("blocks", ["t"]):
        pass
    cat.fail_append = 2
    with lh.batch("blocks", ["t"]) as b:
        pass
    assert lh.last_complete_batch("blocks") == 2


def test_with_a_real_catalog(nb, tmp_path, monkeypatch):
    """The same against PyIceberg's own catalog (sqlite; skipped where SQLAlchemy isn't installed)."""
    pytest.importorskip("sqlalchemy")
    from pyiceberg.catalog.sql import SqlCatalog
    poldrix, lh, _ = nb
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    monkeypatch.setattr(poldrix.Lakehouse, "catalog", property(lambda self: cat))
    cat.create_namespace("bronze")
    with lh.batch("blocks", ["bronze.blocks", "bronze.txs"]) as b:
        cat.create_table("bronze.blocks", schema=b.tag(pa.table({"h": [1, 2]})).schema).append(b.tag(pa.table({"h": [1, 2]})))
    with pytest.raises(KeyError):
        with lh.batch("blocks", ["bronze.blocks", "bronze.txs"]) as b:
            cat.load_table("bronze.blocks").append(b.tag(pa.table({"h": [3]})))
            raise KeyError("x")
    assert cat.load_table("bronze.blocks").scan().to_arrow().num_rows == 3
    with lh.batch("blocks", ["bronze.blocks", "bronze.txs"]) as b:
        assert b.id == 2 and b.removed == {"bronze.blocks": 1}
    assert sorted(cat.load_table("bronze.blocks").scan().to_arrow()["h"].to_pylist()) == [1, 2]
    assert lh.last_complete_batch("blocks") == 2
    log = cat.load_table("dbo.batch_log")
    assert str(log.schema().find_field("completed_at").field_type) == "timestamptz"
