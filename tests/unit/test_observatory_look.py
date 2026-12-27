# SPDX-License-Identifier: AGPL-3.0-only
"""The Observatory's look: always dark, the page and the 3D scene use the same colours, and text is readable."""
import re
from pathlib import Path

from app import observatory

APP = Path(observatory.__file__).parent
CSS = (APP / "static" / "observatory.css").read_text()
JS = (APP / "static" / "observatory.js").read_text()


def css(block: str) -> dict:
    body = CSS[CSS.index(block) + len(block):]
    return dict(re.findall(r"--([\w-]+): (#[0-9A-Fa-f]{6})\b", body[:body.index("}")]))


def scene() -> dict:
    body = JS[JS.index("const LOOK = {"):]
    return dict(re.findall(r'(\w+): "(#[0-9A-Fa-f]{6})"', body[:body.index("};")]))


def contrast(a: str, b: str) -> float:
    def lum(h):
        v = [int(h[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        r, g, bl = [x / 12.92 if x <= 0.03928 else ((x + 0.055) / 1.055) ** 2.4 for x in v]
        return 0.2126 * r + 0.7152 * g + 0.0722 * bl
    hi, lo = sorted((lum(a), lum(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


def test_text_is_readable_and_the_scene_has_the_pages_colours():
    c, s = css(":root {"), scene()
    for k in ("ink", "ink-2", "ink-3", "agent", "person", "data", "fail", "gov"):
        assert contrast(c[k], c["bg"]) >= 4.5, (k, contrast(c[k], c["bg"]))
    for k in ("cool", "warm", "hot"):
        assert contrast(c[k], c["bg"]) >= 3, k
    for k in ("bg", "agent", "person", "data", "fail", "gov", "cool", "warm", "hot"):
        assert c[k].lower() == s[k].lower(), k


def test_no_colour_outside_the_look():
    rest = CSS[CSS.index("* { box-sizing"):]
    assert not re.findall(r"#[0-9A-Fa-f]{6}\b|rgba\(", rest)
    after = JS[JS.index("const root = document.documentElement"):]
    assert not [x for x in re.findall(r'"#[0-9A-Fa-f]{6}"|0x[0-9A-Fa-f]{6}', after) if x != "0xffffff"]


def test_always_dark_whatever_the_account_or_the_system_says():
    html = (APP / "templates" / "observatory.html").read_text()
    assert "color-scheme: dark" in CSS and "data-mode" not in CSS and "prefers-color-scheme" not in CSS + JS + html
    assert "obs-theme" not in JS + html and "theme" not in html
