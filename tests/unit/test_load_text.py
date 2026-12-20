"""Load to table: leading zeros stay (codes), or are read as numbers when asked."""
from app import lakefiles as lf


def test_padded_columns_stay_text():
    a = b"id,Zip Code,n\n1,01234,10\n2,99999,20\n"
    assert lf._padded(a, "a.csv") == {"zip_code"}
    t = lf._to_arrow(a, "a.csv", {"zip_code"})
    assert t.column("zip_code").to_pylist() == ["01234", "99999"] and str(t.schema.field("n").type) == "int64"


def test_numbers_stay_numbers():
    assert lf._padded(b"a,b,c\n0,0.5,-0\n10,1.0,3\n", "a.csv") == set()
    assert lf._padded(b"a\tb\n007\tx\n8\ty\n", "a.tsv") == {"a"}
    t = lf._to_arrow(b"a,b\n1,f\n2,t\n", "a.csv", {"b"})         # an existing text column: as written
    assert t.column("b").to_pylist() == ["f", "t"]


def _fake_lake(monkeypatch, files: dict[str, bytes], existing=None):
    """Files in a folder, a table that does (types) or doesn't (None) exist; returns what was loaded."""
    got = {}

    async def listing(pid, catalog, folder=""):
        return [{"name": p.rsplit("/", 1)[-1], "path": p, "dir": False, "size": len(b)} for p, b in files.items()]

    async def read(pid, catalog, path):
        return files[path]

    monkeypatch.setattr(lf, "listing", listing)
    monkeypatch.setattr(lf, "read", read)
    monkeypatch.setattr(lf, "_types", lambda *a: existing)
    monkeypatch.setattr(lf, "_load", lambda token, c, s, t, arrow, mode: got.update(arrow=arrow))
    monkeypatch.setattr("app.openlineage.record", lambda *a, **k: None)
    return got


class _U:
    token, username = "t", "u"


# zero-padded numbers, fixed width, in one of two files (as some exports write them)
PADDED = {"sales/a.csv": b"order_id,quantity,sales\nA,35,64906560\nB,55,44505482\n",
          "sales/b.csv": b"order_id,quantity,sales\nC,01,00518873\nD,61,74115578\n"}


def test_leading_zeros_text_or_number(monkeypatch):
    import asyncio
    got = _fake_lake(monkeypatch, PADDED)
    asyncio.run(lf.load_to_table(_U(), "p", "lh", "sales", "bronze", "sales", "overwrite"))
    t = got["arrow"]                                                  # default: codes keep their zeros, in every file
    assert t.column("quantity").to_pylist() == ["35", "55", "01", "61"] and str(t.schema.field("sales").type) == "string"
    asyncio.run(lf.load_to_table(_U(), "p", "lh", "sales", "bronze", "sales", "overwrite", leading_zeros="number"))
    t = got["arrow"]
    assert t.column("quantity").to_pylist() == [35, 55, 1, 61] and t.column("sales").to_pylist()[2] == 518873
    assert str(t.schema.field("order_id").type) == "string"           # text stays text


def test_leading_zeros_an_existing_table_keeps_its_types(monkeypatch):
    import asyncio
    got = _fake_lake(monkeypatch, PADDED, existing={"order_id": "string", "quantity": "string", "sales": "long"})
    asyncio.run(lf.load_to_table(_U(), "p", "lh", "sales", "bronze", "sales", "append"))
    assert got["arrow"].column("quantity").to_pylist() == ["35", "55", "01", "61"]          # text, as the table has it
    assert got["arrow"].column("sales").to_pylist()[2] == 518873                             # a number, as the table has it


def test_leading_zeros_must_be_text_or_number(monkeypatch):
    import asyncio
    import pytest
    _fake_lake(monkeypatch, PADDED)
    with pytest.raises(lf.ApiError):
        asyncio.run(lf.load_to_table(_U(), "p", "lh", "sales", "bronze", "sales", "overwrite", leading_zeros="numbers"))


def test_leading_zeros_number_into_a_text_table_says_so(monkeypatch):
    import asyncio
    import pytest
    _fake_lake(monkeypatch, PADDED, existing={"order_id": "string", "quantity": "string", "sales": "string"})
    with pytest.raises(lf.ApiError, match="quantity, sales as text"):
        asyncio.run(lf.load_to_table(_U(), "p", "lh", "sales", "bronze", "sales", "overwrite", leading_zeros="number"))
