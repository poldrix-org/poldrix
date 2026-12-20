"""resize_chart: a chart's width on the report grid; charts that no longer fit move to a row below."""
import pytest

from app.reports import layout_with, resized


def _rows(pos):
    return [[pos[c]["meta"]["chartId"] for c in pos[r]["children"]] for r in pos["GRID_ID"]["children"]]


def test_widen_last_chart_in_row_that_fits():
    pos = layout_with({}, {1: "a", 2: "b", 3: "c", 4: "d", 5: "e"}, "T")
    out = resized(pos, 5, 8)
    assert _rows(out) == [[1, 2, 3], [4, 5]]
    assert next(v for v in out.values() if isinstance(v, dict) and (v.get("meta") or {}).get("chartId") == 5)["meta"]["width"] == 8
    assert _rows(pos) == [[1, 2, 3], [4, 5]]            # the input isn't changed


def test_widen_spills_the_rest_to_a_new_row_below():
    pos = layout_with({}, {1: "a", 2: "b", 3: "c", 4: "d"}, "T")
    out = resized(pos, 1, 8, 70)
    assert _rows(out) == [[1, 2], [3], [4]]
    spilled = out[out["GRID_ID"]["children"][1]]
    assert all(out[c]["parents"][-1] == spilled["id"] for c in spilled["children"])
    one = next(v for v in out.values() if isinstance(v, dict) and (v.get("meta") or {}).get("chartId") == 1)["meta"]
    assert (one["width"], one["height"]) == (8, 70)


def test_width_is_clamped_and_unknown_chart_refused():
    pos = layout_with({}, {1: "a"}, "T")
    assert _rows(resized(pos, 1, 99)) == [[1]]
    with pytest.raises(ValueError):
        resized(pos, 42, 6)
