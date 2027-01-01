# SPDX-License-Identifier: AGPL-3.0-only
"""Every script and style sheet Studio ships is loaded by something (excel.js once wasn't: its buttons did nothing)."""
from pathlib import Path

from app import config

APP = Path(config.__file__).parent


def test_every_script_and_style_sheet_is_loaded():
    text = "\n".join(p.read_text(errors="replace") for p in APP.rglob("*") if p.suffix in (".html", ".py", ".js", ".css"))
    unused = [p.name for p in sorted((APP / "static").iterdir()) if p.suffix in (".js", ".css") and f"/{p.name}" not in text]
    assert not unused, f"no page loads {unused}"
