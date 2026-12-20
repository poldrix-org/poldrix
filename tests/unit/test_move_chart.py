"""move_chart: a chart into another row (or a new one at the bottom); what no longer fits goes to a row just below; empty rows go."""
import pytest

from app.reports import layout_with, moved, resized


def _rows(pos):
    return [[pos[c]["meta"]["chartId"] for c in pos[r]["children"]] for r in pos["GRID_ID"]["children"]]


def _seven_charts():
    pos = layout_with({}, {611: "a", 612: "b", 613: "c", 614: "d", 615: "e", 616: "f", 617: "g"}, "T")
    assert _rows(pos) == [[611, 612, 613], [614, 615, 616], [617]]
    return pos


def test_a_chart_moved_into_a_full_row_pushes_the_last_one_down_and_can_go_full_width():
    pos = moved(_seven_charts(), 617, 2, 3)              # (before 616: 616 no longer fits, so it goes to a row just below)
    assert _rows(pos) == [[611, 612, 613], [614, 615, 617], [616]]
    pos = resized(pos, 616, 12)
    assert _rows(pos) == [[611, 612, 613], [614, 615, 617], [616]]
    one = next(v for v in pos.values() if isinstance(v, dict) and (v.get("meta") or {}).get("chartId") == 616)
    assert one["meta"]["width"] == 12 and one["parents"][-1] == pos["GRID_ID"]["children"][2]


def test_to_a_new_bottom_row_and_empty_rows_go():
    pos = moved(_seven_charts(), 617, 1, 1)              # (first in row 1: 613 no longer fits and goes to a row below; row 3 empties)
    assert _rows(pos) == [[617, 611, 612], [613], [614, 615, 616]]
    pos = moved(pos, 613, 4)                           # (a new row at the bottom; its old row empties and goes)
    assert _rows(pos) == [[617, 611, 612], [614, 615, 616], [613]]


def test_bad_row_and_unknown_chart():
    with pytest.raises(ValueError, match="row: 1 to 4"):
        moved(_seven_charts(), 611, 9)
    with pytest.raises(ValueError):
        moved(_seven_charts(), 42, 1)
