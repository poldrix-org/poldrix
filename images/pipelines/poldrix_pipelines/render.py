"""Opens a report or an app in a headless browser and saves it as a picture or PDF (subscriptions). Runs as the
sandbox user, apart from the run process. A report: the viewer's token goes with requests to the reports host only.
An app: a one-time ticket in the address opens it as its subscriber (no token). Requests to any other host are
blocked: what's shown can't send anything elsewhere."""
import json
import os
import sys
import time
import urllib.parse

from playwright.sync_api import sync_playwright

WIDTH, MAX_HEIGHT = 1400, 10_000
job = json.loads(os.environ.pop("POLDRIX_RENDER"))
host = urllib.parse.urlparse(job["url"]).hostname


def done(**kw):
    print("RENDER " + json.dumps(kw), flush=True)
    sys.exit(0)


def handle(route):
    u = urllib.parse.urlparse(route.request.url)
    if u.scheme in ("data", "blob"):
        return route.continue_()
    if u.scheme != "https" or u.hostname != host:
        return route.abort()
    if not job.get("token"):
        return route.continue_()
    return route.continue_(headers={**route.request.headers, "authorization": f"Bearer {job['token']}"})


def app_snapshot(page):
    """A Streamlit app: wait until it has run (no "running" sign for a few seconds), then all of it."""
    try:
        page.wait_for_selector('[data-testid="stApp"]', timeout=60_000)
    except Exception:
        done(error="the app didn't open: " + " ".join(page.inner_text("body").split())[:200])
    quiet, end = 0, time.time() + 150
    while time.time() < end and quiet < 4:
        busy = page.evaluate("""document.querySelectorAll('[data-testid="stStatusWidget"], [data-testid="stSpinner"], .stSpinner').length""")
        quiet = 0 if busy else quiet + 1
        time.sleep(1)
    page.add_style_tag(content="""header[data-testid="stHeader"], [data-testid="stToolbar"], [data-testid="stDecoration"],
        [data-testid="stStatusWidget"] { display: none !important }""")
    info = page.evaluate("""() => ({parts: document.querySelectorAll('[data-testid="stElementContainer"], .element-container').length,
        errors: document.querySelectorAll('[data-testid="stException"], [data-testid="stAlertContentError"], .stException').length,
        first: (document.querySelector('[data-testid="stException"], [data-testid="stAlertContentError"]') || {innerText: ''}).innerText.slice(0, 300),
        height: Math.max(...[...document.querySelectorAll('[data-testid="stMainBlockContainer"], [data-testid="stAppViewBlockContainer"], .block-container, .main')]
                         .map(e => e.getBoundingClientRect().bottom + 32), 400)})""")
    if not info["parts"]:
        done(error="the app showed nothing" + (": " + " ".join(info["first"].split())[:250] if info["first"] else ""))
    h = min(MAX_HEIGHT, int(info["height"]))
    page.set_viewport_size({"width": WIDTH, "height": h})
    time.sleep(1)
    return info["parts"], info["errors"], h


with sync_playwright() as p:
    # (no Chromium sandbox: the container has no privileges for one; this process is the sandbox user)
    b = p.chromium.launch(args=["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu",
                                # the run's network knows the edge by Studio's name; the reports host is the same edge
                                # (no other host has an address: a redirect doesn't come past handle(), and goes on with the token)
                                f"--host-resolver-rules=MAP {host} {os.environ.get('POLDRIX_DOMAIN', host)},MAP * ~NOTFOUND"])
    ctx = b.new_context(viewport={"width": WIDTH, "height": 1600}, color_scheme="light", accept_downloads=False, service_workers="block")
    ctx.route("**/*", handle)
    page = ctx.new_page()
    try:
        r = page.goto(job["url"], wait_until="domcontentloaded", timeout=60_000)
    except Exception as e:
        done(error="the report couldn't be opened: " + str(e).splitlines()[0][:200])
    if r is None or r.status >= 400:
        done(error=f"the {job.get('kind', 'report')} answered {r.status if r else 'nothing'} (its subscriber may not see it any more)")
    if job.get("kind") == "app":
        parts, errors, h = app_snapshot(page)
        if job["format"] == "pdf":
            page.emulate_media(media="screen", color_scheme="light")
            page.pdf(path=job["out"], width=f"{WIDTH}px", height=f"{h}px", print_background=True, page_ranges="1")
        else:
            page.screenshot(path=job["out"], clip={"x": 0, "y": 0, "width": WIDTH, "height": h})
        b.close()
        done(charts=parts, errors=errors, height=h)
    if job.get("kind") == "native_report":
        try:
            page.wait_for_selector('#nr-canvas[data-nr-ready="true"]', timeout=120_000)
        except Exception:
            done(error="the report didn't finish loading: " + " ".join(page.inner_text("body").split())[:200])
        page.add_style_tag(content=".nr-filter-bar, .nr-card-actions, .nr-edit-bar, .nr-resize-handle, .nr-page-bar { display: none !important }")
        time.sleep(0.5)
        info = page.evaluate("""() => {
            const cards = [...document.querySelectorAll('.nr-card')];
            const bad = cards.filter(c => c.querySelector('.nr-err'));
            const bottom = Math.max(...cards.map(c => c.getBoundingClientRect().bottom + 24), 400);
            return {charts: cards.length, errors: bad.length, first: bad.length ? bad[0].innerText.slice(0, 300) : '', height: bottom};
        }""")
        if info["charts"] and info["errors"] == info["charts"]:
            done(error="no chart could be loaded: " + " ".join(info["first"].split())[:250])
        h = min(MAX_HEIGHT, max(400, int(info["height"])))
        page.set_viewport_size({"width": WIDTH, "height": h})
        time.sleep(0.5)
        if job["format"] == "pdf":
            page.emulate_media(media="screen", color_scheme="light")
            page.pdf(path=job["out"], width=f"{WIDTH}px", height=f"{h}px", print_background=True, page_ranges="1")
        else:
            page.screenshot(path=job["out"], clip={"x": 0, "y": 0, "width": WIDTH, "height": h})
        b.close()
        done(charts=info["charts"], errors=info["errors"], height=h)
    if "/login" in urllib.parse.urlparse(page.url).path:
        done(error="Superset didn't accept the subscriber")
    try:
        page.wait_for_selector(".grid-content, .dashboard-grid, [data-test='grid-content']", timeout=60_000)
    except Exception:
        done(error="the report didn't open: " + " ".join(page.inner_text("body").split())[:200])

    page.add_style_tag(content="""[data-test="filter-bar"], [data-test="dashboard-filters-panel"], .header-controls, .filter-counts,
        [data-test*="SliceHeader"] .ant-dropdown-trigger, .chart-header .header-controls { display: none !important }""")

    def height():
        return page.evaluate("Math.max(document.body.scrollHeight, ...[...document.querySelectorAll('.dashboard, .grid-container, .dashboard-content')].map(e => e.scrollHeight + 120))")
    # charts load when they come into view: make everything fit, then wait until nothing is loading
    quiet, end = 0, time.time() + 120
    while time.time() < end and quiet < 4:
        h = min(MAX_HEIGHT, max(600, int(height())))
        if page.viewport_size["height"] < h:
            page.set_viewport_size({"width": WIDTH, "height": h})
            quiet = 0
        busy = page.evaluate("document.querySelectorAll('.loading, [data-test=\"loading-indicator\"], [aria-label=\"Loading\"], .ant-spin-spinning').length")
        quiet = 0 if busy else quiet + 1
        time.sleep(1)
    info = page.evaluate("""() => { const c = [...document.querySelectorAll('.dashboard-component-chart-holder, .dashboard-chart-id, [data-test-chart-id]')];
        const top = c.filter(x => !c.some(y => y !== x && y.contains(x)));
        const bad = top.filter(x => x.querySelector('[role=alert], .ant-alert-error, [data-test="error-alert"]'));
        return {charts: top.length, errors: bad.length, first: bad.length ? bad[0].innerText.slice(0, 300) : ''}; }""")
    if info["charts"] and info["errors"] == info["charts"]:
        done(error="no chart could be loaded: " + " ".join(info["first"].split())[:250])
    h = min(MAX_HEIGHT, max(400, int(page.evaluate("Math.max(...[...document.querySelectorAll('.grid-content, .dashboard-grid, [data-test=\"grid-content\"]')].map(e => e.getBoundingClientRect().bottom + 24))"))))
    if job["format"] == "pdf":
        page.emulate_media(media="screen", color_scheme="light")
        page.pdf(path=job["out"], width=f"{WIDTH}px", height=f"{h}px", print_background=True, page_ranges="1")
    else:
        page.screenshot(path=job["out"], clip={"x": 0, "y": 0, "width": WIDTH, "height": h})
    b.close()
    done(charts=info["charts"], errors=info["errors"], height=h)
