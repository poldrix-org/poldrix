"""Browsers read an input's pattern with the regular expression flag v, and silently ignore one that isn't valid under it: a
literal - / ( ) { } | [ inside [...] needs a backslash there. (The server checks every name itself; the pattern answers sooner.)"""
import re

from support import repo_path

TEMPLATES = repo_path("studio/app/templates")


def unescaped(pattern: str) -> list[str]:
    """Characters inside [...] that flag v refuses: a range's own dash (a-z) is fine."""
    bad = []
    for body in re.findall(r"\[\^?((?:\\.|[^\]\\])*)\]", pattern):
        rest = re.sub(r"\\.", "", re.sub(r"\w-\w", "", body))
        bad += [ch for ch in rest if ch in "-/(){}|["]
    return bad


def test_the_check_itself():
    assert unescaped("[a-z][a-z0-9-]{0,39}") == ["-"] and unescaped("[^/]{1,9}") == ["/"]
    assert unescaped(r"[a-z][a-z0-9._\-]*(\.[^\/\\]+)?") == []


def test_every_form_pattern_is_one_browsers_accept():
    found = [(f.name, p) for f in sorted(TEMPLATES.rglob("*.html")) for p in re.findall(r'pattern="([^"]*)"', f.read_text()) if "{{" not in p]
    assert len(found) > 30
    assert [(f, p) for f, p in found if unescaped(p)] == []
