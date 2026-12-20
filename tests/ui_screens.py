# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright>=1.48"]
# ///
"""Screenshots of Studio pages in headless Chromium, as the dev fixture user (poldrix-dev).

    uv run tests/ui_screens.py [outdir] [path ...]     # default: the main pages
    (first run: `uv run --with playwright playwright install chromium`)
"""
import re
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent
env = dict(l.split("=", 1) for l in (ROOT / ".env").read_text().splitlines() if "=" in l and not l.startswith("#"))
D = env["DOMAIN"]
out = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp/poldrix-screens")
out.mkdir(parents=True, exist_ok=True)
paths = sys.argv[2:]

with sync_playwright() as p:
    b = p.chromium.launch()
    pg = b.new_page(viewport={"width": 1440, "height": 900}, ignore_https_errors=False)
    pg.goto(f"https://{D}/login")
    pg.fill("#username", "poldrix-dev")
    pg.fill("#password", env["E2E_DEV_PASSWORD"])
    pg.click("#kc-login")
    pg.wait_for_url(f"https://{D}/**")
    if not paths:
        pg.goto(f"https://{D}/")
        ws = re.search(r'href="(/w/[0-9a-f-]{36})">[^<]*E2E dev', pg.content()) or re.search(r'href="(/w/[0-9a-f-]{36})"', pg.content())
        w = ws.group(1) if ws else ""
        paths = ["/", "/workspaces", w, f"{w}/settings", f"{w}/lh/e2e_dev", "/catalog", "/monitor",
                 f"{w}/eventhouse", f"{w}/new/lakehouse", f"{w}/pipelines/new"]
    for i, path in enumerate(paths):
        pg.goto(f"https://{D}{path}")
        try:
            pg.wait_for_load_state("networkidle", timeout=15000)
        except Exception:               # pages that poll (MLflow, dashboards) never go idle
            pass
        pg.wait_for_timeout(int(env.get("SCREEN_WAIT_MS", "0")))
        name = f"{i:02d}-" + (re.sub(r"[^a-z0-9]+", "-", path.lower()).strip("-") or "home") + ".png"
        pg.screenshot(path=str(out / name), full_page=False)
        print(out / name)
    b.close()
