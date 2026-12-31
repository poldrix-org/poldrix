"""Values from data reach the page as text, never as markup.

The Data Wrangler shows what the notebook's kernel sends back (DataFrame names, kinds, shapes, profiles); the notebook's
code chooses all of it, so each value is escaped (esc) or turned into a number (num) before it goes into innerHTML.
Studio's other innerHTML and |safe uses were reviewed: each takes escaped or constant HTML. A new one is reviewed the
same way, and then added to the lists below.
"""
import re
from pathlib import Path

from app import config

APP = Path(config.__file__).parent
STATIC, TEMPLATES = APP / "static", APP / "templates"


def _interpolations(js: str):
    """The ${...} of the template literals, innermost too."""
    out, i = [], 0
    while (i := js.find("${", i)) >= 0:
        depth, j = 0, i + 2
        while js[j] != "}" or depth:
            depth += {"{": 1, "}": -1}.get(js[j], 0)
            j += 1
        out.append(js[i + 2:j])
        i += 2
    return out


def _without_function(js: str, name: str) -> str:
    """The script without one function's body (stat(): its text is escaped as a whole where it's used)."""
    start = js.index(f"function {name}(")
    end = js.index("\n  }\n", start)
    return js[:start] + js[end:]


def test_the_data_wranglers_kernel_values_are_text():
    js = (STATIC / "nb-wrangler.js").read_text()
    assert "esc(stat(c))" in js                                  # (stat's text: escaped where it's put in)
    bad = []
    for x in _interpolations(_without_function(js, "stat")):
        x = x.strip()
        if re.fullmatch(r"(f|p|prof|c|t|r)\.[\w.\[\]]+", x):    # a kernel value as it came
            bad.append(x)
        if re.search(r"[\w\]]\.toLocaleString\(", x):          # (a string's toLocaleString is the string)
            bad.append(x)
    assert not bad, f"kernel values put into the page as markup: {bad}"


REVIEWED_INNERHTML = {"nb-ai.js", "nb-wrangler.js", "observatory.js", "pipeline-edit.js", "qstudio.js", "report-native.js", "tables.js"}
REVIEWED_SAFE = {"app_rules.html", "best_practices_guide.html", "governance_table.html"}


def test_new_raw_html_gets_reviewed():
    raw = re.compile(r"\.(innerHTML|outerHTML)\s*=(?!=)|insertAdjacentHTML\(|document\.write\(")
    uses = {p.name for p in STATIC.glob("*.js") if raw.search(p.read_text())}
    assert uses <= REVIEWED_INNERHTML, f"review these innerHTML uses (escaped or constant HTML only): {uses - REVIEWED_INNERHTML}"
    safe = {p.name for p in TEMPLATES.glob("*.html") if re.search(r"\|\s*safe\b", p.read_text())}
    assert safe <= REVIEWED_SAFE, f"review these |safe uses: {safe - REVIEWED_SAFE}"
