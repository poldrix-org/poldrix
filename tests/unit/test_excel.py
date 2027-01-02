"""Excel into a table: the first sheet, its first row as names, kinds kept (or text when they mix)."""
import datetime as dt
import io

from openpyxl import Workbook

from app import filetables, lakefiles


def book(rows):
    wb = Workbook()
    ws = wb.active
    for r in rows:
        ws.append(r)
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue()


def test_first_sheet_typed():
    t = lakefiles._to_arrow(book([["Order id", "Product", "Amount", "Day"], [1, "apple", 2.5, dt.date(2026, 11, 1)], [], [2, "pear", 3, dt.date(2026, 11, 2)]]), "Files/x.xlsx")
    assert t.column_names == ["order_id", "product", "amount", "day"] and t.num_rows == 2
    assert t.column("amount").to_pylist() == [2.5, 3.0] and t.column("product").to_pylist() == ["apple", "pear"]


def test_mixed_kinds_become_text_and_names_dedupe():
    t = filetables.excel_table(io.BytesIO(book([["code", "code", None], ["007", 7, "x"], [12, "A1", None]])))
    assert t.column_names == ["code", "code_2", "column_3"]
    assert t.column("code").to_pylist() == ["007", "12"] and t.column("code_2").to_pylist() == ["7", "A1"]


def test_a_path_without_the_extension(tmp_path):
    f = tmp_path / "source"
    f.write_bytes(book([["a"], [1]]))
    assert filetables.excel_table(str(f)).column("a").to_pylist() == [1]
