"""A list gets a box of its own height (.scroll-list) only when something follows it on the page; the last thing on a page
runs down it (.whole)."""
import re
from pathlib import Path

from app import config

T = Path(config.__file__).parent / "templates"


def test_a_list_with_nothing_after_it_runs_down_the_page():
    for page, n in (("products.html", 2), ("governance_domain.html", 1)):
        boxes = re.findall(r'class="([^"]*scroll-list[^"]*)"', (T / page).read_text())
        assert len(boxes) == n and all("whole" in b.split() for b in boxes), (page, boxes)
    # (workspaces: boxed only while deleted ones are listed below)
    assert "scroll-list{{ '' if deleted else ' whole' }}" in (T / "workspaces.html").read_text()
    css = (T.parent / "static" / "style.css").read_text()
    assert css.index(".scroll-list { max-height") < css.index(".scroll-list.whole { max-height: none; }")
