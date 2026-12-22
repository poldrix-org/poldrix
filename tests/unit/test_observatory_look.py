# SPDX-License-Identifier: AGPL-3.0-only
"""The Observatory's two looks: the page and the 3D scene use the same colours, text is readable in both, and which look a
page opens in."""
import asyncio
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import db, observatory
from app.web import observatory as page

APP = Path(observatory.__file__).parent
CSS = (APP / "static" / "observatory.css").read_text()
JS = (APP / "static" / "observatory.js").read_text()


def css(block: str) -> dict:
    body = CSS[CSS.index(block) + len(block):]
    return dict(re.findall(r"--([\w-]+): (#[0-9A-Fa-f]{6})\b", body[:body.index("}")]))


def scene(name: str) -> dict:
    body = JS[JS.index(f"\n  {name}: {{ bg:"):]
    return dict(re.findall(r'(\w+): "(#[0-9A-Fa-f]{6})"', body[:body.index("] },")]))


LOOKS = {"dark": css(":root {"), "light": css(':root[data-mode="light"] {')}


def contrast(a: str, b: str) -> float:
    def lum(h):
        v = [int(h[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        r, g, bl = [x / 12.92 if x <= 0.03928 else ((x + 0.055) / 1.055) ** 2.4 for x in v]
        return 0.2126 * r + 0.7152 * g + 0.0722 * bl
    hi, lo = sorted((lum(a), lum(b)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


@pytest.mark.parametrize("look", ["dark", "light"])
def test_text_is_readable_and_the_scene_has_the_pages_colours(look):
    c, s = LOOKS[look], scene(look)
    for k in ("ink", "ink-2", "ink-3", "agent", "person", "data", "fail", "gov"):
        assert contrast(c[k], c["bg"]) >= 4.5, (k, contrast(c[k], c["bg"]))
    for k in ("cool", "warm", "hot"):
        assert contrast(c[k], c["bg"]) >= 3, k
    for k in ("bg", "agent", "person", "data", "fail", "gov", "cool", "warm", "hot"):
        assert c[k].lower() == s[k].lower(), k
    assert set(scene("dark")) == set(scene("light"))


def test_no_colour_outside_the_two_looks():
    rest = CSS[CSS.index("* { box-sizing"):]
    assert not re.findall(r"#[0-9A-Fa-f]{6}\b|rgba\(", rest)
    after = JS[JS.index("const root = document.documentElement"):]
    assert not [x for x in re.findall(r'"#[0-9A-Fa-f]{6}"|0x[0-9A-Fa-f]{6}', after) if x != "0xffffff"]
    assert after.count("AdditiveBlending") == 1                   # (in blend(): every material asks it)


@pytest.mark.parametrize("showcase, asked, account, look", [
    (0, "", "", ""), (0, "", "light", "light"), (0, "", "dark", "dark"), (0, "light", "dark", "dark"),
    (1, "", "light", "dark"), (1, "light", "dark", "light"), (1, '"><script>', "light", "dark")])
def test_which_look_a_page_opens_in(monkeypatch, showcase, asked, account, look):
    got = {}

    async def areas():
        return {"count": 1, "areas": []}
    monkeypatch.setattr(page.platform_status, "require_admin", lambda u: None)
    monkeypatch.setattr(page.observatory, "tool_areas", areas)
    monkeypatch.setattr(page, "tpl", SimpleNamespace(TemplateResponse=lambda r, n, ctx: got.update(ctx)))
    db.x("insert into prefs (sub, theme) values ('ann', ?) on conflict(sub) do update set theme=excluded.theme", account)
    asyncio.run(page.observatory_page(None, showcase=showcase, theme=asked, user=SimpleNamespace(sub="ann", username="ann")))
    assert got["theme"] == look


def test_only_the_admins_page_remembers_a_choice_of_its_own():
    import jinja2
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(str(APP / "templates")), autoescape=True)
    full, show = (env.get_template("observatory.html").render(static_v="1", showcase=s, tools={"count": 3}, me="me", theme="dark") for s in (False, True))
    assert 'data-theme="dark"' in full and 'localStorage.getItem("obs.theme")' in full and 'id="obs-theme"' in full
    assert 'data-theme="dark"' in show and "localStorage" not in show and "obs-theme" not in show
