"""Unusual values: what may be asked, and the SQL of it (whether it's right is tested live, on Trino)."""
import pytest

from app import anomalies as a
from app.services import ApiError

COLS = [{"name": "at", "type": "timestamp(6) with time zone"}, {"name": "day", "type": "date"}, {"name": "am\"t", "type": "decimal(10,2)"}, {"name": "region", "type": "varchar"}, {"name": "blob", "type": "varbinary"}]


def test_what_may_be_asked():
    d = a.clean({}, COLS)
    assert d["time"] == "at" and d["grain"] == "day" and d["agg"] == "count" and d["measure"] == ""
    assert a.clean({"agg": "count", "measure": "am\"t"}, COLS)["measure"] == ""
    for bad in ({"time": "region"}, {"time": "x; drop"}, {"grain": "second"}, {"agg": "median"}, {"agg": "sum"}, {"agg": "sum", "measure": "region"}, {"group": "blob"}, {"group": "nope"}, {"sense": "x"},
                {"season": "year"}, {"season": "week", "grain": "hour"}, {"season": "day"}, {"time": "day", "grain": "hour"}):
        with pytest.raises(ApiError):
            a.clean(bad, COLS)
    with pytest.raises(ApiError, match="no date"):
        a.clean({}, [{"name": "x", "type": "varchar"}])


def test_the_sql():
    d = a.clean({"agg": "sum", "measure": "am\"t", "group": "region", "gaps": "1"}, COLS)
    s = a.sql("lh", "dbo", 't"x', d)
    assert 'sum("am""t")' in s and '"lh"."dbo"."t""x"' in s and "AT TIME ZONE 'UTC'" in s and "coalesce(k.value, 0)" in s and "PARTITION BY grp ORDER BY" in s and "date_add('day', -1" in s
    s = a.sql("lh", "dbo", "t", a.clean({"agg": "avg", "measure": "am\"t", "season": "week", "time": "day"}, COLS), "last")
    assert "coalesce(k.value, NULL)" in s and "day_of_week(at)" in s and "max(at)" in s and s.count("SELECT max(at) FROM moments") == 1 and "PRECEDING AND 1 PRECEDING" in s
    al = a.alert("lh", "dbo", "t", d)
    assert al["lakehouse"] == "lh" and al["schedule"] == "0 6 * * *" and "unusual sum" in al["name_hint"]


def test_a_group_column_of_a_taken_name():
    for n in ("at", "Value", "low"):
        c = [{"name": "day", "type": "date"}, {"name": n, "type": "varchar"}]
        t = a.sql("l", "s", "t", a.clean({"time": "day", "group": n}, c))
        assert f'AS "{n}_group"' in t and t.endswith("ORDER BY 2, 1")


def test_drawing():
    pts = [{"at": str(i), "value": v, "expected": 1, "low": 0, "high": 2, "bad": v == 9} for i, v in enumerate([1, None, 1, 9])]
    d = a.drawn(pts)
    assert d["line"].count("M") == 2 and len(d["dots"]) == 1 and d["dots"][0]["value"] == 9 and len(d["band"].split()) == 8
    assert a.drawn([])["dots"] == [] and a.drawn([{"at": "x", "value": 0.0, "low": None, "high": None, "bad": False}])["band"] == ""
