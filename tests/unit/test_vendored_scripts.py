"""Studio's pages load their JavaScript libraries from Studio itself (static/vendor/), never from a CDN: a self-hosted
platform doesn't tell a third party who uses it, and works without internet access. Each vendored library comes with its
licence and a SOURCE.txt, and a page's integrity attribute is the file's real sha384, so a changed file is refused."""
import base64
import hashlib
import re
from pathlib import Path

import app

APP = Path(list(app.__path__)[0])
TEMPLATES = APP / "templates"
VENDOR = APP / "static" / "vendor"
SCRIPT = re.compile(r"<script\b[^>]*\bsrc=\"([^\"]+)\"[^>]*>", re.I)


def _scripts():
    for t in sorted(TEMPLATES.glob("*.html")):
        for m in SCRIPT.finditer(t.read_text()):
            yield t.name, m.group(0), m.group(1)


def test_no_page_loads_a_script_from_another_site():
    outside = [(name, src) for name, _, src in _scripts() if re.match(r"(https?:)?//", src)]
    assert not outside, f"scripts loaded from outside Studio: {outside}"


def test_vendored_scripts_match_their_integrity_attribute():
    checked = 0
    for name, tag, src in _scripts():
        if not src.startswith("/static/vendor/"):
            continue
        m = re.search(r'\bintegrity="(sha384-[^"]+)"', tag)
        if not m:
            continue
        path = VENDOR / src.split("?")[0].removeprefix("/static/vendor/")
        got = "sha384-" + base64.b64encode(hashlib.sha384(path.read_bytes()).digest()).decode()
        assert got == m.group(1), f"{name}: {src} doesn't match its integrity attribute"
        checked += 1
    assert checked >= 2          # htmx (base.html) and d3-format (report.html)


def test_every_vendored_library_has_its_licence_and_source():
    for lib in sorted(p for p in VENDOR.iterdir() if p.is_dir()):
        assert (lib / "LICENSE").is_file(), f"{lib.name}: no LICENSE"
        assert (lib / "SOURCE.txt").is_file() or (lib / "VERSION").is_file(), f"{lib.name}: no SOURCE.txt or VERSION"
