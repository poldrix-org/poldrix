"""A PyIceberg table held through a long run keeps working storage credentials (images/notebook/poldrix.py, _fresh_io).

Lakekeeper vends a table's S3 credentials for an hour and serves the same ones from its cache for half of that, to
every caller (Trino's loads of the table fill it too), so a table loaded now may get credentials with ~30 minutes left.
PyIceberg keeps a table's credentials from its load for good: a run that loads its tables once and writes every ~75 s for
55 minutes would fail 40-46 minutes in with INVALID_ACCESS_KEY_ID. So a write or read renews a table's credentials first
when they're about to end."""
import importlib
from pathlib import Path

import pyarrow as pa
import pytest
from support import repo_path

ROOT = repo_path("images/notebook")

NOW = [1_800_000_000.0]
HOUR = 3600


def _io_class():
    from pyiceberg.io.pyarrow import PyArrowFileIO

    class ExpiringIO(PyArrowFileIO):
        """Local files, refused as SeaweedFS refuses an expired STS session once the credentials' time has passed."""
        def _check(self):
            if NOW[0] * 1000 >= int(self.properties["s3.session-token-expires-at-ms"]):
                raise OSError("AWS Error INVALID_ACCESS_KEY_ID during CreateMultipartUpload operation: "
                              "The access key ID you provided does not exist in our records.")

        def new_input(self, location):
            self._check()
            return super().new_input(location)

        def new_output(self, location):
            self._check()
            return super().new_output(location)
    return ExpiringIO


class _Catalog:
    """Lakekeeper as seen by PyIceberg: each load gets credentials vended at `vended_at` (its cache: maybe minutes ago)."""
    def __init__(self, root: Path):
        from pyiceberg.schema import Schema
        from pyiceberg.table.metadata import new_table_metadata
        from pyiceberg.table.sorting import UNSORTED_SORT_ORDER
        from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC
        from pyiceberg.types import LongType, NestedField
        self.root, self.loads, self.vended_at = root, 0, NOW[0]
        self.metadata = new_table_metadata(Schema(NestedField(1, "h", LongType(), required=False)),
                                           UNPARTITIONED_PARTITION_SPEC, UNSORTED_SORT_ORDER, f"file://{root}", {})
        self._poldrix_lh = "logistics"

    def load_table(self, ident):
        from pyiceberg.table import Table
        self.loads += 1
        io = _io_class()({"s3.session-token-expires-at-ms": str(int((self.vended_at + HOUR) * 1000))})
        return Table(identifier=("bronze_shipments", "stops_adjusted"), metadata=self.metadata,
                     metadata_location=f"file://{self.root}/metadata/v{self.loads}.json", io=io, catalog=self)

    def commit_table(self, table, requirements, updates):
        from pyiceberg.table import CommitTableResponse
        from pyiceberg.table.update import update_table_metadata
        self.metadata = update_table_metadata(table.metadata, updates)
        return CommitTableResponse(metadata=self.metadata, metadata_location=f"file://{self.root}/metadata/c.json")

    def _delete_old_metadata(self, io, base, new):
        pass

    def table_name_from(self, ident):
        return ident[-1]

    def supports_server_side_planning(self):
        return False


@pytest.fixture
def nb(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(ROOT))
    import poldrix
    poldrix = importlib.reload(poldrix)
    NOW[0] = 1_800_000_000.0
    monkeypatch.setattr(poldrix.time, "time", lambda: NOW[0])
    monkeypatch.setattr(poldrix, "_report_write", lambda t: None)
    monkeypatch.setattr(poldrix, "_read", lambda *a: None)
    cat = _Catalog(tmp_path)
    lh = poldrix.Lakehouse(name="logistics", workspace="Logistics", warehouse="p1/logistics")
    cat._poldrix_lakehouse = lh
    monkeypatch.setattr(poldrix.Lakehouse, "catalog", property(lambda self: cat))
    poldrix._instrument_pyiceberg()
    return poldrix, lh, cat


def _rows(tbl):
    return tbl.scan().to_arrow().num_rows


def test_a_table_held_for_a_long_run_renews_its_credentials(nb):
    poldrix, lh, cat = nb
    cat.vended_at = NOW[0] - 20 * 60            # Lakekeeper's cache: credentials vended 20 minutes ago, 40 left
    tbl = lh.table("bronze_shipments.stops_adjusted")
    assert cat.loads == 1
    for _ in range(44):                          # a write every 75 s for 55 minutes, as the run does
        cat.vended_at = NOW[0]                   # (a new load gets new credentials)
        tbl.append(pa.table({"h": pa.array([1], pa.int64())}))
        NOW[0] += 75
    assert _rows(tbl) == 44
    assert cat.loads == 2                        # renewed once, ten minutes before the first ones ended
    assert int(tbl.io.properties["s3.session-token-expires-at-ms"]) / 1000 > NOW[0]


def test_credentials_with_time_left_are_kept(nb):
    poldrix, lh, cat = nb
    tbl = lh.table("bronze_shipments.stops_adjusted")
    io = tbl.io
    NOW[0] += HOUR - poldrix.CRED_RENEW_S - 60
    tbl.append(pa.table({"h": pa.array([1], pa.int64())}))
    assert tbl.io is io and cat.loads == 1
    NOW[0] += 120                                # within CRED_RENEW_S of their end: a read renews them too
    cat.vended_at = NOW[0]
    assert _rows(tbl) == 1 and tbl.io is not io and cat.loads == 2


def test_without_renewal_the_run_fails_when_the_first_credentials_end(nb, monkeypatch):
    """What happened before: the same loop on the table's first credentials fails once they end, ~40 minutes in."""
    poldrix, lh, cat = nb
    monkeypatch.setattr(poldrix, "_fresh_io", lambda tbl: None)
    start = NOW[0]
    cat.vended_at = start - 20 * 60
    tbl = lh.table("bronze_shipments.stops_adjusted")
    with pytest.raises(OSError, match="INVALID_ACCESS_KEY_ID"):
        for _ in range(44):
            tbl.append(pa.table({"h": pa.array([1], pa.int64())}))
            NOW[0] += 75
    assert 39 * 60 <= NOW[0] - start <= 41 * 60
