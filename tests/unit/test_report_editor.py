"""What the chart editor (studio/app/static/report-native.js) saves of what its form can't show; run with node."""
import json
import re
import shutil
import subprocess

import pytest
from support import repo_path


def js(expr):
    node = shutil.which("node")
    if not node:
        pytest.skip("no node here (scripts/check.sh has it)")
    page = repo_path("studio/app/static/report-native.js").read_text()
    code = page[page.index("  // ── What the editor's fields can't show"):page.index("  // ── end ──")]
    r = subprocess.run([node, "-e", f"{code}\nconst f = {{keepDims, moreDims, setLimit}}; console.log(JSON.stringify({expr}) ?? 'null')"],
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


def test_an_edit_keeps_what_the_form_has_no_field_for():
    """A table by region, country and city, opened and saved: still by all three. The form shows two."""
    o = "{groupby:['region','country','city']}"
    was = "{short:'table',dim:'region',dim2:'country'}"
    keep = lambda now, params="{groupby:['region','country']}", orig=o, w=was: js(f"f.keepDims({params}, {orig}, {w}, {now})")      # noqa: E731
    assert keep(was)["groupby"] == ["region", "country", "city"]
    assert keep("{short:'table',dim:'region',dim2:''}", "{groupby:['region']}")["groupby"] == ["region"]                              # (somebody changed them)
    assert keep("{short:'pie',dim:'region',dim2:'country'}", "{groupby:['region']}")["groupby"] == ["region"]
    assert "groupby" not in keep(was, "{query_mode:'raw'}")
    b = "{short:'bar',dim:'day',dim2:'region'}"
    assert keep("{short:'line',dim:'day',dim2:'region'}", "{groupby:['region']}", "{x_axis:'day',groupby:['region','kind']}", b)["groupby"] == ["region", "kind"]
    v = "{short:'pivot_table_v2',dim:'a',dim2:'c'}"
    got = keep(v, "{groupbyRows:['a'],groupbyColumns:['c']}", "{groupbyRows:['a','b'],groupbyColumns:['c','d']}", v)
    assert got == {"groupbyRows": ["a", "b"], "groupbyColumns": ["c", "d"]} and js(f"f.moreDims({json.dumps(got)}, 'pivot_table_v2')") == ["b", "d"]
    h = "{short:'heatmap_v2',dim:'day',dim2:'region'}"
    assert keep(h, "{all_columns_x:'day'}", "{time_grain_sqla:'P1M',groupby:[]}", h)["time_grain_sqla"] == "P1M"
    assert js(f"f.moreDims({o}, 'table')") == ["city"] and js("f.moreDims({x_axis:'d',groupby:['r']}, 'bar')") == []


def test_no_limit_stays_no_limit():
    assert js("[f.setLimit({}, '', 100), f.setLimit({row_limit:5}, '', 100), f.setLimit({}, '20', 100), f.setLimit({}, '900', 100), f.setLimit({}, '0', 100)]") == [
        {}, {}, {"row_limit": 20}, {"row_limit": 100}, {"row_limit": 1}]
    page = repo_path("studio/app/static/report-native.js").read_text()
    assert "p.row_limit || 15);" not in page.split("nr-f-limit", 1)[1].split("nr-f-grain")[0] and not re.search(r'nr-f-limit"\)\.value \|\| \d', page)
