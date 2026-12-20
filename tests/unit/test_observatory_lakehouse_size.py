"""The Observatory's lakehouse nodes have a maximum size (a lakehouse grouping many tables would otherwise outgrow the view).
A source-text guard: it checks observatory.js says so, as the script has no tests of its own."""
import re
from support import repo_path


def test_lakehouse_size_is_capped():
    src = repo_path("studio/app/static/observatory.js").read_text()
    cap = float(re.search(r"const LAKEHOUSE_MAX = ([\d.]+)", src).group(1))
    assert 1 <= cap <= 2
    assert 'n.kind === "lakehouse" && s > LAKEHOUSE_MAX' in src
