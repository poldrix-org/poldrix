"""How a native report's charts are dressed (studio/app/static/report-format.js, run with node), and what the AI tools
hear when a setting isn't one (nativereports.look_problem)."""
import json
import re
import shutil
import subprocess

import pytest
from app import mcp_server, nativereports as nr
from support import repo_path

JS = repo_path("studio/app/static/report-format.js")


def js(expr):
    node = shutil.which("node")
    if not node:
        pytest.skip("no node here (scripts/check.sh has it)")
    r = subprocess.run([node, "-e", f"const f = require({json.dumps(str(JS))}); console.log(JSON.stringify({expr}) ?? 'null')"],
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


def test_the_number_in_a_heatmap_cell_can_always_be_read():
    """WCAG AA (4.5 to 1) in every cell of every ramp, light, dark and obsidian"""
    low = js("""[[false,false],[true,false],[true,true]].flatMap(([d,o]) => Object.entries(f.ramps(d,o)).map(([k,c]) => {
        const at = [...Array(101).keys()].map(i => f.rampAt(c, i/100));
        return [k, Math.min(...at.map(x => f.contrast(x, f.inkOn(x) === '#0B1020' ? [11,16,32] : [248,250,252])))]; }))""")
    assert not [x for x in low if x[1] < 4.2], low


def test_a_day_lands_on_the_bar_it_belongs_to():
    q = "{raw:['2020-01-01','2020-04-01','2020-07-01']}"
    assert js(f"['2020-04-01','2020-05-10','2020-08-20','2019-12-31','2021-06-01'].map(v => f.xPlace(v, {q}))") == [1, 1, 2, None, None]
    assert js("[f.xPlace(2020,{raw:['2019','2020','2021']}), f.xPlace('poland',{raw:['Norway','Poland']}), f.xPlace('Norway',{raw:['Norway','Poland'],reversed:true}), f.xPlace('Chile',{raw:['Norway']})]") == [1, 1, 1, None]
    assert js("[f.xPlace('2020',{time:true}) === Date.UTC(2020,0,1), f.xPlace('2020-03-15',{time:true}) === Date.UTC(2020,2,15), f.xPlace('soon',{time:true})]") == [True, True, None]


def test_wrapped_titles():
    assert js("f.wrap(s => s.length, 'Who actually rewired their grid', 12, 3)") == ["Who actually", "rewired", "their grid"]
    assert js("f.wrap(s => s.length, 'Who actually rewired their grid', 12, 2)") == ["Who actually", "rewired…"]
    assert js("f.wrap(s => s.length, 'Donaudampfschiff', 6, 9)") == ["Donaud", "ampfsc", "hiff"] and js("f.wrap(s => s.length, '', 6, 2)") == []


def test_range_charts_take_any_scale():
    assert js("[f.changeText(12.4,'%',String), f.changeText(-0.3,'%',String), f.changeText(-61000,'',String), f.changeText(0,'%',String)]") == ["+12 pp", "−0.3 pp", "−61000", "0 pp"]
    assert js("[f.rangeAxis([3, 98], '%').max, f.rangeAxis([3, 98000], '').max, f.rangeAxis([-5, 3], '').min]") == [105, None, None]


def test_order_notes_and_headings():
    assert js("f.ordered(['a','b','c','d'], ['c','x','a','c'])") == ["c", "a", "b", "d"]
    assert js("[f.heading({label:' '},'sum_v'), f.heading({label:'V'},'sum_v'), f.heading({},'sum_v'), f.heading(undefined,'sum_v')]") == ["", "V", "sum_v", "sum_v"]
    got = js("f.notes([{x:1,y:2,label:'a'},{x:1,y:2,label:'b',label_x:3,label_y:4},{x:9,y:1,label:'off'},{x:1}], (x,y) => x === 9 ? null : [x,y], {})")
    assert len(got["points"]) == 2 and len(got["leaders"]) == 1 and got["points"][1]["coord"] == [3, 4]


def test_every_field_is_on_the_page_and_known_to_the_server():
    page = repo_path("studio/app/templates/_report_native_body.html").read_text()
    for f in js("f.FIELDS"):
        assert f'id="nr-x-{f["id"]}"' in page or re.search(rf'\("{f["id"].replace("order", "")}", ', page), f
        assert f["key"] in nr.CONVERTIBLE_PARAM_KEYS, f
    ramps = set(js("Object.keys(f.ramps(false,false))"))
    assert ramps == set(nr.HEAT_RAMPS) and all(f'("{r}", ' in page for r in ramps - {"teal"})


def test_what_an_agent_hears():
    ok = {"heatmap_ramp": "magma", "heatmap_center": 0, "x_order": ["a", 2020], "canvas_theme": "obsidian", "point_size": 2.8, "show_header": False,
          "reference_lines": [{"value": "avg"}, {"axis": "x", "value": "2020-03-15"}], "annotations": [{"x": 2007, "y": 985, "label": "a"}]}
    assert nr.look_problem(ok) == "" and nr.look_problem({"heatmap_min": None}) == ""
    for bad, said in (({"heatmap_ramp": "rainbow"}, "teal, magma"), ({"heatmap_min": "low"}, "is a number"), ({"point_opacity": 55}, "0.01 to 1"),
                      ({"canvas_theme": "black"}, "obsidian"), ({"x_order": "a,b"}, "a list"), ({"dumbbell_labels": ["a"]}, "two"),
                      ({"dumbbell_mode": True, "metrics": [{}]}, "two metrics"), ({"scatter_raw": True, "x_metric": {"aggregate": "SUM"}}, "column names"),
                      ({"reference_lines": [{"axis": "z", "value": 1}]}, "reference line"), ({"annotations": [{"x": 1}]}, "annotation"),
                      ({"annotations": [{"x": 1, "y": 2, "label_x": 3}]}, "go together"), ({"show_header": "no"}, "true or false")):
        assert said in nr.look_problem(bad), bad


def test_a_copy_steps_options_as_an_object():
    s = mcp_server._steps([{"kind": "copy", "source_url": "https://x.org/a.csv", "target": "b.a", "file_options": {"comment": "#"}, "headers": {"A": "b"}}])[0]
    assert json.loads(s["file_options"]) == {"comment": "#"} and json.loads(s["headers"]) == {"A": "b"}


def test_years_are_known_by_their_values():
    assert js("[[1996, 2018, 2000], [1996, 1996], [1900.5, 2000], [10, 2000], [null, '2001', 2002], []].map(f.looksLikeYears)") == [True, False, False, False, True, False]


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


def test_a_missing_value_isnt_zero():
    assert js("[null, undefined, '', 'x', 0, '0', '2.5'].map(f.numOrNull)") == [None, None, None, None, 0, 0, 2.5]
    assert js("f.rangeAxis([null, 40, 60], '%')") == {"min": 0, "max": 105, "percent": True}
    page = repo_path("studio/app/static/report-native.js").read_text()
    assert not re.search(r"Number\(r\[(xIdx|yIdx|m1Idx|m2Idx)\] \|\| 0\)", page)
