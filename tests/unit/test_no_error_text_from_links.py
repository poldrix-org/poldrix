"""A page's own error and notice boxes never show text taken from the address: anyone could mail a link to a real Studio
page that says what they like there ("Your session expired: sign in at ..."). A failed form shows its message once
through the flash cookie (flash_redirect), which a link can't set."""
import asyncio
import re
from pathlib import Path
from types import SimpleNamespace

from app import config, tours
from app.services import ApiError
from app.web import signin

APP = Path(config.__file__).parent


def test_no_template_prints_a_query_parameter_as_a_notice():
    shown = re.compile(r"""class="(notice|error)[^"]*"[^>]*>[^<]*\{\{\s*request\.query_params""")
    bad = [p.name for p in (APP / "templates").glob("*.html") if shown.search(p.read_text())]
    assert not bad, f"text from the address printed on the page: {bad}"


def test_no_route_puts_an_error_message_in_the_address():
    msg = re.compile(r"""[?&](\w*_)?error=\{""")                 # ?error={quote(str(e))}, &chart_error={...}
    bad = [p.name for p in (APP / "web").glob("*.py") if msg.search(p.read_text())]
    assert not bad, f"use flash_redirect(..., 'error') instead: {bad}"


def test_a_tour_that_cant_start_says_so_through_the_flash(monkeypatch):
    async def start(user, slug):
        raise ApiError("That tour isn't available.")
    monkeypatch.setattr(tours, "start", start)
    r = asyncio.run(signin.tour_start("x", SimpleNamespace(sub="u1", username="u1")))
    assert r.headers["location"] == "/tours"
    assert "That%20tour" in r.headers["set-cookie"] and "__Host-poldrix_flash" in r.headers["set-cookie"]
