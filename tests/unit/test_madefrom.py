# SPDX-License-Identifier: AGPL-3.0-only
"""The column builder (madefrom.py): what's clicked together as SQL and back, and a suggestion from sample rows."""
import asyncio

import pytest

from app import madefrom as mf
from app.services import ApiError

T = {"address_line_1": "varchar", "address_line_2": "varchar(80)", "city": "varchar", "state_province": "varchar", "postal_code": "varchar",
     "number": "bigint", "quantity": "integer", "unit_price": "decimal(10,2)", "cents": "bigint", "tags": "array(varchar)", "Odd name": "varchar"}


def parts(*xs):
    return [{"text": x[1:]} if x.startswith("~") else {"col": x} for x in xs]


ADDRESS = parts("address_line_1", "~, ", "address_line_2", "~, ", "city", "~, ", "state_province", "~ ", "postal_code")


def test_combine_as_sql():
    assert mf.combine_sql(ADDRESS, T) == ("concat_ws(', ', nullif(address_line_1, ''), nullif(address_line_2, ''), nullif(city, ''), "
                                          "nullif(concat_ws(' ', nullif(state_province, ''), nullif(postal_code, '')), ''))")
    assert mf.combine_sql(parts("city"), T) == "city" and mf.combine_sql(parts("number"), T) == "CAST(number AS varchar)"
    assert mf.combine_sql(parts("~O'", "Odd name", "~!"), T) == "concat('O''', nullif(\"Odd name\", ''), '!')"
    for bad, why in ((parts("nope"), "isn't a column"), (parts("~x"), "Add a column"), (parts("tags"), "array values"), ([{"x": 1}], "Parts")):
        with pytest.raises(ApiError, match=why):
            mf.combine_sql(bad, T)


def test_a_column_without_a_value_goes_with_its_separator():
    row = {"address_line_1": "8 Mill Lane", "address_line_2": None, "city": "Elbe", "state_province": "", "postal_code": "98330"}
    assert mf.fill(ADDRESS, row) == "8 Mill Lane, Elbe, 98330"
    assert mf.fill(ADDRESS, {**row, "postal_code": None}) == "8 Mill Lane, Elbe"


def test_calculate_keeps_the_old_type_and_divides_exactly():
    assert mf.calc_sql("quantity * unit_price", T, "double") == "CAST(quantity * unit_price AS double)"
    assert mf.calc_sql("cents ÷ 100", T, "decimal(12,2)").lower() == "cast(cast(cents as double) / 100 as decimal(12,2))"
    assert "nullif(quantity, 0)" in mf.calc_sql("unit_price / quantity", T, "double").lower()
    assert mf.calc_sql("cents / 100 / quantity", T, "double").lower().count("as double)") == 3
    for bad, why in (("", "Type a formula"), ("quantity *", "doesn't read"), ("city * 2", "isn't a number"), ("nope + 1", "isn't a column"), ("1 + 2", "at least one"),
                     ("(SELECT 1)", "use Advanced"), ("quantity + 'a'", "use Advanced"), ("random() * quantity", "use Advanced")):
        with pytest.raises(ApiError, match=why):
            mf.calc_sql(bad, T, "double")


def test_what_was_kept_opens_in_the_builder_again():
    import sqlglot
    kept = lambda s: sqlglot.parse_one(s, read="trino").sql(dialect="trino")      # noqa: E731 — (as products.py keeps it)
    for p in (ADDRESS, parts("city", "~ - ", "number"), parts("~Nr ", "number", "~."), parts("state_province", "~", "postal_code"), parts("city")):
        got = mf.read_back(kept(mf.combine_sql(p, T)), T, "varchar")
        assert got["mode"] == "combine", p
        assert mf.combine_sql(got["parts"], T) == mf.combine_sql(p, T)
    for f in ("quantity * unit_price", "cents / 100", "round(cents * 1.21, 2) - quantity", "unit_price / quantity", "quantity"):
        got = mf.read_back(kept(mf.calc_sql(f, T, "decimal(12,2)")), T, "decimal(12,2)")
        assert got["mode"] == "calc" and kept(mf.calc_sql(got["formula"], T, "decimal(12,2)")) == kept(mf.calc_sql(f, T, "decimal(12,2)")), f
    for s in ("CASE WHEN city = 'x' THEN 'a' END", "upper(city)", "substr(postal_code, 1, 4)", "concat_ws(city, postal_code, city)"):
        assert mf.read_back(s, T, "varchar") == {"mode": "sql"}, s


def rows(*xs, tpl=ADDRESS):
    names = ("address_line_1", "address_line_2", "city", "state_province", "postal_code")
    out = [dict(zip(names, x)) for x in xs]
    return [(mf.fill(tpl, r), r) for r in out]


PEOPLE = (("12 Harbour St", "Unit 4", "Ashford", "WA", "98304"), ("8 Mill Lane", None, "Elbe", "WA", "98330"), ("77 Pine Rd", None, "Mineral", "WA", "98355"),
          ("1 Elbe Way", "", "Elbe", "OR", "97001"), ("5 Main St", "Floor 2", "Salem", "OR", "97301"), ("9 Oak Ave", None, "Salem", "OR", "97302"))


def test_a_suggestion_finds_the_columns_and_what_joins_them():
    s = mf.guess_text(rows(*PEOPLE), list(PEOPLE and ("address_line_1", "address_line_2", "city", "state_province", "postal_code")))
    assert s == {"parts": ADDRESS, "hits": 6}
    assert mf.said(s["parts"]) == "address_line_1, address_line_2, city, state_province and postal_code, joined with a comma and a space"
    name = [("Ann de Vries", {"first": "Ann", "last": "de Vries"}), ("Bo Li", {"first": "Bo", "last": "Li"}), ("Cy Ann", {"first": "Cy", "last": "Ann"})]
    assert mf.guess_text(name, ["first", "last"])["parts"] == parts("first", "~ ", "last")
    code = [("NL-0012", {"c": "NL", "n": "0012"}), ("BE-0007", {"c": "BE", "n": "0007"}), ("DE-0100", {"c": "DE", "n": "0100"})]
    assert mf.guess_text(code, ["c", "n"])["parts"] == parts("c", "~-", "n")
    same = [("a1", {"x": "a1", "y": "1"}), ("b2", {"x": "b2", "y": "2"}), ("c3", {"x": "c3", "y": "3"})]
    assert mf.guess_text(same, ["x", "y"])["parts"] == [{"col": "x"}]                                    # (only another name)


def test_no_suggestion_when_it_doesn_t_hold():
    assert mf.guess_text([("red", {"a": "1"}), ("blue", {"a": "2"})], ["a"]) is None
    assert mf.guess_text([("x 1", {"a": "1"}), ("y 2", {"a": "2"}), ("z 3", {"a": "3"})], ["a"]) is None     # (the letters come from nowhere)
    assert mf.guess_text([("x 1", {"a": "1"})], ["a"]) is None                                               # (one row proves nothing)
    assert mf.guess_sum([("5", {"a": "5"}), ("5", {"a": "5"}), ("5", {"a": "5"})], ["a"]) is None


def test_sums():
    got = lambda data, fresh: (mf.guess_sum(data, fresh) or {}).get("formula")                            # noqa: E731
    assert got([("19.99", {"cents": "1999"}), ("5.00", {"cents": "500"}), ("120.50", {"cents": "12050"})], ["cents"]) == "cents * 0.01"
    assert got([("39.98", {"q": "2", "p": "19.99"}), ("15.00", {"q": "3", "p": "5.00"}), ("7.25", {"q": "1", "p": "7.25"})], ["q", "p"]) == "q * p"
    assert got([("30", {"net": "25", "vat": "5"}), ("12", {"net": "10", "vat": "2"}), ("7", {"net": "6", "vat": "1"})], ["net", "vat"]) == "net + vat"
    assert got([("1.2100000000000000E2", {"x": "100.0"}), ("2.42E2", {"x": "200.0"}), ("3.63E1", {"x": "30.0"})], ["x"]) == "x * 1.21"
    assert got([("6.21", {"mi": "10"}), ("12.43", {"mi": "20"}), ("3.11", {"mi": "5"}), ("62.14", {"mi": "100"})], ["mi"]) == "mi * 0.6214"     # (rounded before)


def test_same_value():
    assert mf.same_value("1.5E1", "15.00", "double") and mf.same_value(None, None, "varchar")
    assert not mf.same_value("a", None, "varchar") and not mf.same_value("15", "16", "integer") and not mf.same_value("a", "A", "varchar")


class Draft:
    """Gone without a product behind it."""
    def __init__(self):
        self.p = {"catalog": "lh"}
        self.column, self.type = "delivery_address", "varchar"
        self.types = {"id": "bigint", "address_line_1": "varchar", "city": "varchar"}
        self.fresh, self.shared = ["address_line_1", "city"], ["id"]
        self.old, self.new = ['"lh"."product_x"."c__v1_0"', '"lh"."dbo"."c" FOR TIMESTAMP AS OF x'], '"lh"."dbo"."c"'
        self.version = {"version": "1.0.0"}

    def checked(self, sql):
        return sql


def test_a_key_lines_the_rows_up_and_the_table_s_past_helps_when_the_old_view_broke(monkeypatch):
    asked = []

    async def run_sql(user, q, catalog=None, limit=0, **k):
        asked.append(q)
        if "product_x" in q:
            raise ApiError("Column 'delivery_address' cannot be resolved")
        if q.startswith("SELECT"):
            return ["a"], [["1"], ["2"], ["3"]]
        now = "'x'" in q
        return ["k"], [["1", "A 1, Elbe", "x" if now else None, "A 1", "Elbe"], ["2", "B 2, Salem", "B 2, Salem" if now else None, "B 2", "Salem"],
                       ["3", "C 3, Ashford", "C 3, Ashford" if now else None, "C 3", "Ashford"]]
    monkeypatch.setattr(mf.svc, "run_sql", run_sql)
    g = Draft()
    src, keys = asyncio.run(mf._keys(None, g))
    assert src == g.old[1] and keys == [["id"]]
    s, key = asyncio.run(mf._suggest(None, g, src, keys))
    assert key == ["id"] and s["parts"] == parts("address_line_1", "~, ", "city") and (s["hits"], s["of"]) == (3, 3)
    p = asyncio.run(mf._preview(None, g, "'x'", src, key))
    assert (p["hits"], p["of"]) == (2, 3) and p["rows"][0]["same"] is False                              # (what differs first)
    assert all('"lh"' in q for q in asked)


def test_a_suggestion_over_very_long_values_is_quick():
    import time
    fresh = [f"c{i}" for i in range(20)]
    some = [("-" * (40 + i), {"old": "-" * (40 + i), **{c: "-" * (j % 7 + 1) for j, c in enumerate(fresh)}}) for i in range(3)]
    some += [("x" * 400, {"old": "x", **{c: "y" * 176_000 for c in fresh}}) for _ in range(17)]
    t = time.process_time()
    mf.guess_text(some, fresh)
    assert time.process_time() - t < 4
