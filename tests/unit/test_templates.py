"""Every Studio template compiles (a broken one only fails when its page is opened)."""

import jinja2
import pytest
from support import repo_path

TEMPLATES = repo_path("studio/app/templates")


@pytest.mark.parametrize("name", sorted(p.name for p in TEMPLATES.glob("*.html")))
def test_template_compiles(name):
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(str(TEMPLATES)))
    env.filters["ts"] = str            # Studio's own filters (main.py)
    env.filters["schedule"] = str
    env.filters["tourhtml"] = str
    env.filters["tourcredit"] = str
    env.filters["dur"] = str
    env.filters["dur1"] = str
    env.filters["run_word"] = str
    env.filters["breakable"] = str
    env.filters["initial"] = lambda n: (n or "?")[:1].upper()
    env.filters["rel"] = str
    env.filters["bytes"] = str
    env.globals["static_v"] = "test"
    env.get_template(name)          # raises TemplateSyntaxError on unbalanced tags


def test_no_item_menu_inside_a_form():
    """item_menu renders forms; inside another form the first </form> closes the outer one, so the
    fields after it aren't submitted (saved queries lost their SQL that way)."""
    import re
    for p in sorted(TEMPLATES.glob("*.html")):
        depth = 0
        for m in re.finditer(r"<form\b|</form>|item_menu\(", p.read_text()):
            t = m.group(0)
            depth = depth + 1 if t.startswith("<form") else max(0, depth - 1) if t == "</form>" else depth
            assert not (t == "item_menu(" and depth), f"{p.name}: item_menu inside a <form>"
