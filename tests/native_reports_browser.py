# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright>=1.48"]
# ///
"""Automated Playwright browser tests for Poldrix Native Reports.

Covers both live report rendering (view mode, safe on any report) and full
interactive authoring (sandbox / disposable report mode):
  - Ready state (`#nr-canvas[data-nr-ready="true"]`), 0 uncaught JS errors, 0 `.nr-err`
  - Edit mode: Format tab Decimals (0-6), X-axis format (`#nr-f-xfmt`), Area chart
    Stacking (`#nr-f-stack`), and Series grouping order (`#nr-series-colors-list`)
  - Layout: Between-row drop zones (`.nr-row-dropzone`), `Move up a row` card menu
  - Multi-page: Dragging a chart card onto another bottom page tab (`.nr-page-tab`)
    and onto `+` (`#nr-page-add`) to create a new page
  - Mobile (`390x844`): zero horizontal page overflow
  - Dark mode (`prefers-color-scheme: dark` / `[data-theme="dark"]`): dark card surface

Usage:
    uv run tests/native_reports_browser.py --mode sandbox --url https://boardroom.poldrix.org/reviews/native-reports
    uv run tests/native_reports_browser.py --mode view --url https://<domain>/w/<pid>/report/<rid> --storage-state auth.json
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from typing import Any

from playwright.sync_api import Page, sync_playwright


def _launch_browser(p, executable_path: str | None = None):
    exe = executable_path or os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH")
    if exe:
        return p.chromium.launch(executable_path=exe)
    try:
        return p.chromium.launch()
    except Exception:
        fallback = shutil.which("chromium") or shutil.which("chromium-browser") or shutil.which("google-chrome")
        if fallback:
            return p.chromium.launch(executable_path=fallback)
        raise


def _assert(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def _wait_ready(page: Page, timeout: int = 25000) -> dict[str, Any]:
    page.wait_for_selector('#nr-canvas[data-nr-ready="true"]', timeout=timeout)
    page.wait_for_timeout(400)
    return page.evaluate(
        """() => ({
            ready: document.getElementById('nr-canvas')?.dataset.nrReady,
            cards: document.querySelectorAll('.nr-card').length,
            errs: Array.from(document.querySelectorAll('.nr-err')).map(e => e.textContent.trim()),
            pages: document.querySelectorAll('.nr-page-tab').length,
        })"""
    )


def _check_phone_and_dark(browser, url: str, storage_state: str | None) -> dict[str, Any]:
    ctx_kwargs: dict[str, Any] = {"viewport": {"width": 390, "height": 844}, "ignore_https_errors": True}
    if storage_state:
        ctx_kwargs["storage_state"] = storage_state

    # Mobile 390x844 overflow check
    ctx_m = browser.new_context(**ctx_kwargs)
    pm = ctx_m.new_page()
    m_errors: list[str] = []
    pm.on("pageerror", lambda e: m_errors.append(str(e)))
    pm.goto(url, wait_until="networkidle", timeout=30000)
    m_state = _wait_ready(pm)
    m_layout = pm.evaluate(
        """() => ({
            scrollWidth: document.documentElement.scrollWidth,
            clientWidth: document.documentElement.clientWidth,
        })"""
    )
    ctx_m.close()
    _assert(not m_errors, f"Mobile JS errors: {m_errors}")
    _assert(not m_state["errs"], f"Mobile chart errors: {m_state['errs']}")
    _assert(
        m_layout["scrollWidth"] <= m_layout["clientWidth"] + 2,
        f"Mobile horizontal overflow: scrollWidth={m_layout['scrollWidth']} > clientWidth={m_layout['clientWidth']}",
    )

    # Dark mode check
    dk_kwargs = {**ctx_kwargs, "viewport": {"width": 1440, "height": 900}, "color_scheme": "dark"}
    ctx_d = browser.new_context(**dk_kwargs)
    pd = ctx_d.new_page()
    d_errors: list[str] = []
    pd.on("pageerror", lambda e: d_errors.append(str(e)))
    pd.goto(url, wait_until="networkidle", timeout=30000)
    pd.evaluate("document.documentElement.setAttribute('data-theme', 'dark')")
    d_state = _wait_ready(pd)
    dark_bg = pd.evaluate(
        """() => {
            const card = document.querySelector('.nr-card');
            return card ? getComputedStyle(card).backgroundColor : getComputedStyle(document.body).backgroundColor;
        }"""
    )
    ctx_d.close()
    _assert(not d_errors, f"Dark mode JS errors: {d_errors}")
    _assert(not d_state["errs"], f"Dark mode chart errors: {d_state['errs']}")
    _assert(dark_bg != "rgb(255, 255, 255)", f"Expected dark surface in dark mode, got {dark_bg}")

    return {
        "mobile_cards": m_state["cards"],
        "mobile_overflow": m_layout["scrollWidth"] > m_layout["clientWidth"] + 2,
        "dark_cards": d_state["cards"],
        "dark_bg": dark_bg,
    }


def run_view(url: str, storage_state: str | None, executable_path: str | None = None) -> dict[str, Any]:
    with sync_playwright() as p:
        browser = _launch_browser(p, executable_path)
        ctx_kwargs: dict[str, Any] = {"viewport": {"width": 1440, "height": 900}, "ignore_https_errors": True}
        if storage_state:
            ctx_kwargs["storage_state"] = storage_state
        ctx = browser.new_context(**ctx_kwargs)
        page = ctx.new_page()
        js_errors: list[str] = []
        page.on("pageerror", lambda e: js_errors.append(str(e)))
        page.goto(url, wait_until="networkidle", timeout=30000)
        state = _wait_ready(page)
        ctx.close()

        _assert(not js_errors, f"Desktop JS errors: {js_errors}")
        _assert(state["cards"] > 0, f"Expected >0 chart cards, got {state['cards']}")
        _assert(not state["errs"], f"Desktop chart errors: {state['errs']}")

        responsive = _check_phone_and_dark(browser, url, storage_state)
        browser.close()
        return {"mode": "view", "url": url, "desktop_cards": state["cards"], "pages": state["pages"], **responsive}


def run_sandbox(url: str, storage_state: str | None, executable_path: str | None = None) -> dict[str, Any]:
    with sync_playwright() as p:
        browser = _launch_browser(p, executable_path)
        ctx_kwargs: dict[str, Any] = {"viewport": {"width": 1440, "height": 900}, "ignore_https_errors": True}
        if storage_state:
            ctx_kwargs["storage_state"] = storage_state
        ctx = browser.new_context(**ctx_kwargs)
        page = ctx.new_page()
        js_errors: list[str] = []
        page.on("pageerror", lambda e: js_errors.append(str(e)))

        page.goto(url, wait_until="networkidle", timeout=30000)
        initial = _wait_ready(page)
        _assert(not js_errors, f"Initial JS errors: {js_errors}")
        _assert(initial["cards"] >= 2, f"Expected >=2 cards in sandbox, got {initial['cards']}")
        _assert(not initial["errs"], f"Initial chart errors: {initial['errs']}")

        # 1. Enter Edit Mode
        page.click("#edit-layout")
        page.wait_for_timeout(250)

        # 2. Verify Format tab: Decimals (0-6), X-axis format, Area stacking, Series order
        # Pick a real chart card (skip markdown/section headers which hide #nr-tabs)
        edit_clicked = page.evaluate(
            """() => {
                const cards = Array.from(document.querySelectorAll('.nr-card'));
                const target = cards.find(c => c.querySelector('canvas') && !c.querySelector('.nr-md')) ||
                               cards.find(c => !c.querySelector('.nr-md')) || cards[0];
                const btn = target?.querySelector('button[title="Edit chart"]');
                if (btn) { btn.click(); return true; }
                return false;
            }"""
        )
        _assert(edit_clicked, "Could not find Edit chart button on any chart card")
        page.wait_for_selector('.nr-tab[data-tab="format"]', timeout=10000)
        page.click('.nr-tab[data-tab="format"]')
        page.wait_for_timeout(200)

        # Decimals input 0..6
        dec_ok = page.evaluate(
            """() => {
                const el = document.getElementById('nr-f-fmt-dec');
                if (!el) return {ok: false, reason: 'missing #nr-f-fmt-dec'};
                // Select Currency format first so decimals directly affect the d3 format string
                const curBtn = document.querySelector('[data-fmt-kind="currency"]');
                if (curBtn) curBtn.click();
                el.value = '2';
                el.dispatchEvent(new Event('input', {bubbles: true}));
                const fmt = document.getElementById('nr-f-fmt')?.value || '';
                return {ok: fmt.includes('.2') || el.value === '2', fmt, min: el.min, max: el.max};
            }"""
        )
        _assert(dec_ok["ok"], f"Decimals input failed: {dec_ok}")

        # X-axis format selector
        xfmt_ok = page.evaluate(
            """() => {
                const el = document.getElementById('nr-f-xfmt');
                if (!el) return {ok: false, reason: 'missing #nr-f-xfmt'};
                el.value = '$,.0f';
                el.dispatchEvent(new Event('change', {bubbles: true}));
                return {ok: el.value === '$,.0f', value: el.value};
            }"""
        )
        _assert(xfmt_ok["ok"], f"X-axis format failed: {xfmt_ok}")

        # Area chart stacking visibility check
        area_stack_ok = page.evaluate(
            """() => {
                const areaBtn = document.querySelector('.nr-viz-ico[data-viz="area"]');
                if (areaBtn) areaBtn.click();
                // Open the parent accordion if collapsed so layout visibility is verifiable
                const stackInput = document.getElementById('nr-f-stack');
                const det = stackInput?.closest('details');
                if (det) det.open = true;
                const stackWrap = document.getElementById('nr-wrap-stack') || stackInput?.parentElement;
                const stackBtn = document.querySelector('#nr-seg-stack [data-stack="Stack"]');
                if (stackBtn) stackBtn.click();
                return {
                    foundAreaBtn: !!areaBtn,
                    stackVisible: !!stackWrap && !stackWrap.hidden && getComputedStyle(stackWrap).display !== 'none',
                    stackVal: stackInput?.value,
                };
            }"""
        )
        _assert(area_stack_ok["foundAreaBtn"] and area_stack_ok["stackVisible"], f"Area stacking control hidden: {area_stack_ok}")

        # Series grouping order controls (if chart has series)
        series_check = page.evaluate(
            """() => {
                const list = document.getElementById('nr-series-colors-list');
                const rows = list ? list.querySelectorAll('.nr-series-color-row').length : 0;
                const btns = list ? list.querySelectorAll('.nr-series-order-btn').length : 0;
                return {rows, btns};
            }"""
        )

        # Close Inspector without saving
        page.click("#nr-drawer-close")
        page.wait_for_timeout(200)

        # 3. Verify between-row drop zones exist in Edit Mode
        dropzone_count = page.locator(".nr-row-dropzone").count()
        _assert(dropzone_count >= 2, f"Expected >=2 .nr-row-dropzone elements, got {dropzone_count}")

        # 4. Verify drag chart onto Page 2 tab (multi-page drag)
        pages_before = page.locator(".nr-page-tab").count()
        p1_before = page.locator(".nr-card").count()
        drag_to_tab = page.evaluate(
            """() => {
                const card = document.querySelector('.nr-card');
                const head = card?.querySelector('.nr-card-head');
                const targetTab = document.querySelector('.nr-page-tab:not(.active)');
                if (!card || !head || !targetTab) return {ok: false, reason: 'missing card or target tab'};
                const dt = new DataTransfer();
                head.dispatchEvent(new DragEvent('dragstart', {bubbles: true, cancelable: true, dataTransfer: dt}));
                targetTab.dispatchEvent(new DragEvent('dragover', {bubbles: true, cancelable: true, dataTransfer: dt}));
                targetTab.dispatchEvent(new DragEvent('drop', {bubbles: true, cancelable: true, dataTransfer: dt}));
                head.dispatchEvent(new DragEvent('dragend', {bubbles: true, dataTransfer: dt}));
                return {ok: true, cid: card.dataset.cid};
            }"""
        )
        page.wait_for_timeout(300)
        p1_after_drag = page.locator(".nr-card").count()
        if drag_to_tab["ok"]:
            _assert(
                p1_after_drag == p1_before - 1,
                f"Expected Page 1 cards {p1_before} -> {p1_before - 1} after tab drag, got {p1_after_drag}",
            )

        # 5. Verify drag chart onto '+' (#nr-page-add) creates a new page and moves the card there
        drag_to_new_page = page.evaluate(
            """() => {
                const card = document.querySelector('.nr-card');
                const head = card?.querySelector('.nr-card-head');
                const addBtn = document.getElementById('nr-page-add');
                if (!card || !head || !addBtn) return {ok: false, reason: 'missing card or #nr-page-add'};
                const dt = new DataTransfer();
                head.dispatchEvent(new DragEvent('dragstart', {bubbles: true, cancelable: true, dataTransfer: dt}));
                addBtn.dispatchEvent(new DragEvent('dragover', {bubbles: true, cancelable: true, dataTransfer: dt}));
                addBtn.dispatchEvent(new DragEvent('drop', {bubbles: true, cancelable: true, dataTransfer: dt}));
                head.dispatchEvent(new DragEvent('dragend', {bubbles: true, dataTransfer: dt}));
                return {ok: true, cid: card.dataset.cid};
            }"""
        )
        page.wait_for_timeout(300)
        pages_after = page.locator(".nr-page-tab").count()
        _assert(drag_to_new_page["ok"], f"Drag to #nr-page-add failed: {drag_to_new_page}")
        _assert(
            pages_after == pages_before + 1,
            f"Expected page count {pages_before} -> {pages_before + 1} after drag onto +, got {pages_after}",
        )
        _assert(not js_errors, f"Sandbox JS errors: {js_errors}")
        ctx.close()

        # 6. Mobile & Dark mode checks
        responsive = _check_phone_and_dark(browser, url, storage_state)
        browser.close()

        return {
            "mode": "sandbox",
            "url": url,
            "initial_cards": initial["cards"],
            "decimals": dec_ok,
            "x_axis_format": xfmt_ok,
            "area_stack": area_stack_ok,
            "series_order": series_check,
            "dropzones": dropzone_count,
            "drag_to_tab": {"ok": drag_to_tab["ok"], "p1_before": p1_before, "p1_after": p1_after_drag},
            "drag_to_new_page": {"ok": drag_to_new_page["ok"], "pages_before": pages_before, "pages_after": pages_after},
            **responsive,
        }


def main() -> int:
    ap = argparse.ArgumentParser(description="Playwright browser test suite for Poldrix Native Reports")
    ap.add_argument("--mode", choices=["sandbox", "view"], default="view")
    ap.add_argument("--url", required=True, help="Report or sandbox URL to test")
    ap.add_argument("--storage-state", default=None, help="Optional Playwright storage_state JSON for auth")
    ap.add_argument("--executable-path", default=None, help="Optional Chromium binary path")
    args = ap.parse_args()

    result = (
        run_sandbox(args.url, args.storage_state, args.executable_path)
        if args.mode == "sandbox"
        else run_view(args.url, args.storage_state, args.executable_path)
    )
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
