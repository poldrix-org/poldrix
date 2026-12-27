"""A report on a phone (images/superset/phone.js): the layout Superset gets is one chart per row, in reading order; the saved one stays."""
import json
import shutil
import subprocess

import pytest

from support import repo_path

PHONE = repo_path("images/superset/phone.js")


def on_phone(layout, meta, numbers=()):
    node = shutil.which("node")
    if not node:
        pytest.skip("no node here (scripts/check.sh has it)")
    d = {"position_json": json.dumps(layout), "json_metadata": json.dumps(meta)}
    prog = f"const m = require({json.dumps(str(PHONE))}); console.log(JSON.stringify(m.forPhone({json.dumps(d)}, new Set({json.dumps(list(numbers))}))))"
    r = subprocess.run([node, "-e", prog], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    got = json.loads(r.stdout)
    return json.loads(got["position_json"]), json.loads(got["json_metadata"]), got


def part(kind, *kids, **meta):
    return {"type": kind, "children": list(kids), "meta": meta}


def test_charts_stand_under_each_other_left_to_right_then_top_to_bottom():
    layout = {"ROOT_ID": part("ROOT", "TABS"), "TABS": part("TABS", "T1", "T2"), "T1": part("TAB", "R1", "D", "R2"), "T2": part("TAB", "R3"), "D": part("DIVIDER"),
              "R1": part("ROW", "A", "COL"), "COL": part("COLUMN", "B", "R9"), "R9": part("ROW", "C"), "R2": part("ROW", "M"), "R3": part("ROW", "Z"),
              "A": part("CHART", chartId=1, width=4, height=50), "B": part("CHART", chartId=2, width=4, height=50), "C": part("CHART", chartId=3, width=2, height=12),
              "M": part("MARKDOWN", width=3, height=9), "Z": part("CHART", chartId=4, width=6, height=40), "HEADER_ID": part("HEADER", text="Sales"), "DASHBOARD_VERSION_KEY": "v2"}
    for k, v in layout.items():
        if isinstance(v, dict):
            v["id"] = k
    got, meta, _ = on_phone(layout, {"native_filter_configuration": [{"id": "f"}]}, numbers=[2, 3])
    rows = [[got[c]["children"][0] if got[c]["type"] == "ROW" else c for c in got[t]["children"]] for t in ("T1", "T2")]
    assert rows == [["A", "B", "C", "D", "M"], ["Z"]] and all(got[i]["meta"]["width"] == 12 for i in "ABCMZ")
    assert [got[i]["meta"]["height"] for i in "ABC"] == [50, 20, 12]                                     # (a number: a low card, never made higher)
    assert got["C"]["parents"] == ["ROOT_ID", "TABS", "T1", "ROW-phone-C"] and got["HEADER_ID"] and got["DASHBOARD_VERSION_KEY"] == "v2"
    assert meta["filter_bar_orientation"] == "HORIZONTAL"


def test_a_report_without_filters_says_so_and_one_without_a_layout_stays():
    got, _, d = on_phone(None, {})
    assert got is None and d["phoneNoFilters"] is True


def test_the_script_goes_through_supersets_template_untouched():
    text = PHONE.read_text()
    assert not any(x in text for x in ("{{", "{%", "{#", "</script"))
