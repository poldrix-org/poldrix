# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "boto3", "pyarrow", "confluent-kafka>=2.6", "playwright", "openpyxl"]
# ///
"""End-to-end test of the platform through Studio, as real people (Keycloak login form).

Two modes:

* full (default): fresh users (a free pair of `poldrix-tester` / `poldrix-tester2` … `poldrix-tester7` / `poldrix-tester8`), a fresh workspace
  "E2E <run>", every section, then the workspace and users are deleted. Use before committing.
* dev (`--dev`): a persistent fixture: users `poldrix-dev` / `poldrix-dev2`, workspace "E2E dev",
  lakehouse `e2e_dev`, and the notebook server stays up between runs. The base table is
  reset each run and every section removes what it created, so sections can run alone:

      uv run tests/studio_e2e.py                                  # full
      uv run tests/studio_e2e.py --dev --only realtime            # ~1 min
      uv run tests/studio_e2e.py --dev --only notebooks,reports
      uv run tests/studio_e2e.py --dev                            # all sections, fixture kept

Sections: notebooks, tokens, isolation, reports, pipelines, realtime, sharing (base always runs).
Options: E2E_REFRESH_WAIT=70 (with fast hub refresh settings) checks token renewal;
E2E_KEEP=1 keeps a full run's workspace and users for debugging; E2E_GO_ON=1 goes on after a check that fails.
"""
import argparse
import html
import json
import os
import subprocess
import re
import secrets
import datetime
import time
import urllib.parse
from pathlib import Path

import sys

import requests

ROOT = Path(__file__).resolve().parent.parent
env = dict(l.split("=", 1) for l in (ROOT / ".env").read_text().splitlines()
           if "=" in l and not l.startswith("#"))
D = env["DOMAIN"]
NB = env.get("NOTEBOOKS_HOST") or f"notebooks.{D}"
KC = f"https://auth.{D}"
KC_ADMIN = (os.environ.get("E2E_KC_ADMIN_URL") or KC).rstrip("/")
STUDIO = f"https://{D}"
MGMT = f"https://catalog.{D}/management/v1"
sys.path.insert(0, str(ROOT / "scripts"))
from poldrix_site import host_argv, site  # noqa: E402
HOST = site().get("POLDRIX_HOST", "")      # where the stack runs (scripts/lib/site.sh; a restore drill points it at its VM)
ON_HOST = host_argv()
SECTIONS = ["notebooks", "tokens", "isolation", "reports", "pipelines", "realtime", "sharing"]
EXTRA = ["schedule",            # slow (waits for a cron tick): only when named in --only
         "long_run",            # slow (about 105 minutes): a run outlives its first sign-in
         "pages",               # every page as a platform admin, a workspace admin and a viewer: errors, dead buttons, speed
         "pipeline_extras", "pipeline_triggers", "alert_events", "table_maintenance", "report_subs", "pipeline_parallel", "table_history", "schedules_fire", "sql_extras", "steps_more", "endorsement", "load_text", "recycle", "audit_log", "query_insights", "incremental", "stream_triggers", "live_report", "data_agent", "ai_functions", "mcp_tools", "copy_new", "dropped_tables", "variable_libraries", "deployment_pipelines", "git_sync", "semantic_model", "user_functions", "revoking", "files_sql", "quality", "chart_alert", "scorecards", "sql_server", "streaming_alerts", "table_security", "cdc", "overviews", "query_limits", "to_report", "eventhouse_more", "private_data", "scoring", "local_git", "history_admin", "finder", "delete_steps", "usage", "git_clone", "branch_out", "anomaly", "inline_ai", "audit_renames", "default_schema", "model_time", "model_build", "table_sharing", "procs_approvals", "watched_folder", "report_coedit", "governance", "copy_job", "rest_cli", "spark_job", "automl", "item_sharing", "ws_events", "mcp_more", "monitoring", "observatory", "data_roles", "sql_database", "model_endpoint", "admin_workspaces", "lakeview_on_change", "ddl_in_history", "env_spark", "conn_from_code", "stream_sources", "rest_sftp", "apps", "table_locations", "meaning_search", "ai_docs", "contracts", "apps_gallery", "app_subs", "dlp_policy", "open_mirror", "tenant_settings", "stream_transform", "proc_flow", "excel_files", "eventhouse_lake", "run_limits", "viewer_subs", "mssql_cdc", "lakeview_incremental", "vscode", "sign_in_callbacks", "superset_csp", "coedit", "embed_reports", "dataflows", "downloads_everywhere", "cell_comments", "admin_signin", "ui_cleanup", "query_studio", "handover", "share_policy", "demand_map", "shared_connection", "view_products", "product_rules", "excel_odata", "release_2027_1", "workspace_requests", "governed_writeback", "source_limits", "ml_record", "column_builder"]     # parameters, Web step, retry, timeout, notifications (httpbin.org, ntfy.sh)


def results_only(page: str, *, strip_to_report: bool = True) -> str:
    """A SQL result as checks read it: without the places the page repeats the query itself (the download form's hidden
    textarea, the column profiles' data-qs, the To a report form), or a '~' || x || '~' marker matches its own SQL first."""
    page = re.sub(r"<textarea[^>]*>.*?</textarea>", "", page, flags=re.S)
    page = re.sub(r"""\sdata-qs='[^']*'""", "", page)
    if strip_to_report:
        page = re.sub(r'<details class="to-report">.*?</details>', "", page, flags=re.S)
    return page


CHROMIUM = os.environ.get("E2E_CHROMIUM") or "/usr/bin/chromium"
NATIVE = env.get("REPORTS_ENGINE", "native") != "superset"     # Studio's own reports (the default), or Superset's dashboards


def mashup_package(b64):
    """The first zip in a workbook's DataMashup (its queries); the blob holds another one after it."""
    import base64, io, zipfile
    blob = base64.b64decode(b64)
    return zipfile.ZipFile(io.BytesIO(blob[8:8 + int.from_bytes(blob[4:8], "little")]))


def quality_ok(out):
    """A table's Quality tab as text: checked, and nothing warns or fails ("7 pass score 95% checked 0 s ago ...")."""
    head = out[:out.find(" checked ")] if " checked " in out else ""
    return bool(re.search(r"\b\d+ pass\b", head)) and not re.search(r"\b\d+ (fail|warn)", head)


def platform_admin(uid, gid, h, on):
    """A test user made a platform admin, or not any more: the Keycloak group, and with the test directory the role there
    (a sign-in through the directory sets the group from it)."""
    if env.get("DIRECTORY_SOURCE", "").strip() == "sim" and env.get("DIRECTORY_SIM_ADMIN_TOKEN"):
        name = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}", headers=h).json().get("username", "")
        requests.patch(f"https://directory.{D}/api/people/{name}", headers={"Authorization": f"Bearer {env['DIRECTORY_SIM_ADMIN_TOKEN']}"},
                       json={"admin": on}, timeout=30)
        time.sleep(3)                                            # (pushed to Studio over SCIM)
    url = f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}/groups/{gid}"
    return requests.put(url, headers=h) if on else requests.delete(url, headers=h)


def run_status(page):
    """A run's status as its page says it (data-test="run-status"), or the first status on another page."""
    return (re.search(r'data-test="run-status" data-status="([a-z_]+)"', page) or re.search(r'class="status ([a-z_]+)[^"]*"', page)).group(1)


def run_rows(page):
    """A pipeline page's runs, newest first: [(status, trigger)]"""
    return re.findall(r'data-test="run" data-status="([a-z_]+)" data-trigger="([^"]*)"', page)


# What a page looks like once it's open: wider than the window, an error shown where its title should be.
PAGE_STATE = """() => ({over: document.documentElement.scrollWidth - innerWidth,
  links: [...document.querySelectorAll('main a[href], .nav a[href]')].map(a => a.getAttribute('href')).filter(h => h && h.startsWith('/')),
  ms: Math.round((performance.getEntriesByType('navigation')[0] || {}).loadEventStart) || 0})"""
# Press each button that only its page's script answers (no form, no htmx): one that changes nothing, asks for nothing and
# copies nothing has lost its script.
PRESS_BUTTONS = """async (only) => {
  const dead = [], tick = (ms) => new Promise(r => setTimeout(r, ms));
  let copied = 0, asked = 0; const f = window.fetch; window.fetch = (...a) => { asked++; return f(...a); };
  const X = XMLHttpRequest.prototype.send; XMLHttpRequest.prototype.send = function (...a) { asked++; return X.apply(this, a); };
  try { navigator.clipboard.writeText = async () => { copied++; }; } catch (e) {}
  window.confirm = () => { asked++; return false; }; window.alert = () => { asked++; }; window.prompt = () => { asked++; return null; }; window.print = () => { asked++; };
  window.open = () => { asked++; return null; }; HTMLInputElement.prototype.showPicker = function () { asked++; }; HTMLInputElement.prototype.click = function () { asked++; };
  document.querySelectorAll('main details').forEach(d => { d.open = true; }); await tick(600);
  const hx = (e) => [...e.attributes].some(a => a.name.startsWith('hx-') && a.name !== 'hx-disable');
  const all = [...document.querySelectorAll('main button')].filter(b => (b.type === 'button' || !b.form) && !b.disabled && b.getAttribute('aria-disabled') !== 'true'
    && !hx(b) && !b.hasAttribute('popovertarget') && !b.hasAttribute('commandfor') && b.getAttribute('aria-pressed') !== 'true' && b.getAttribute('aria-selected') !== 'true' && b.getAttribute('aria-checked') !== 'true' && b.offsetParent);
  const seen = new Set();
  for (const b of all.slice(0, 60)) {
    const name = (b.textContent.trim() || b.getAttribute('aria-label') || b.title || b.className).replace(/\\s+/g, ' ').slice(0, 50), key = name + '|' + b.className;
    if (seen.has(key) || !b.isConnected || !b.offsetParent || (only && name !== only)) continue; seen.add(key);
    let moved = 0; const was = [asked, copied, location.href, document.activeElement, scrollY, [...document.querySelectorAll('input,textarea,select')].map(i => i.value + i.checked).join()];
    const o = new MutationObserver(() => { moved++; }); o.observe(document, {subtree: true, childList: true, attributes: true, characterData: true});
    b.click(); await tick(120); if (!moved) await tick(400); o.disconnect();
    const now = [asked, copied, location.href, document.activeElement, scrollY, [...document.querySelectorAll('input,textarea,select')].map(i => i.value + i.checked).join()];
    if (!moved && now.every((v, i) => v === was[i])) dead.push(name);
  }
  return dead;
}"""
PAGE_SKIP = re.compile(r"/(logout|login|download|export|open|embed|static|jobs|callback|ossie|odata[a-z-]*)(/|$|\?)|\.(csv|xlsx|ipynb|json|zip|yaml)$|^/(superset|mlflow)")
SLOW_MS = int(os.environ.get("E2E_SLOW_MS") or 2500)            # a page opened, the best of three: a limit for any server


def page_shape(u):
    """Pages of one kind: their ids and values left out."""
    return re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27}|\d+", "#", re.sub(r"=[^&]*", "=", u.split("#")[0]))


def pages(c):
    """Every kind of page a platform admin, a workspace admin and a viewer can reach by its links: no server or script error,
    no broken link, nothing wider than the window; on the workspace's own pages every scripted button does something; and the
    pages people open most answer in time (a line "⏱ page ms" each: scripts/nightly-e2e.py compares them with the last run).
    Nothing but reading is let through once signed in."""
    from playwright.sync_api import sync_playwright
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.pages AS SELECT * FROM (VALUES (1, 'north', 10.5, DATE '2026-12-01'), (2, 'south', 7.25, DATE '2026-12-02')) AS t(id, region, amount, day)")
    c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"pages {c.run}", "schedule": "", "settings": {}, "steps": [{"kind": "sql", "name": "one", "lakehouse": c.lh, "sql": "SELECT 1"}]})
    pl = re.search(r"/pipelines/(\d+)", c.s.get(W).text)
    if pl:
        c.s.post(f"{W}/pipelines/{pl[1]}/run", headers=O)
    h = c.studio_token(c.user)

    def tool(name, /, **a):
        r = requests.post(f"{STUDIO}/api/rest/{name}", headers=h, json={"workspace": c.pid, **a}, timeout=180)
        check(f"(made: {name})", r.ok, r.text[:300])
        return r
    tool("save_semantic_model", name=f"pages_{c.run}", definition={"tables": [{"name": "sales", "table": f"{c.lh}.bronze.pages"}], "measures": [{"name": "total", "table": "sales", "expression": "sum(amount)"}]})
    tool("create_report", title=f"Pages {c.run}")
    tool("add_chart", report=f"Pages {c.run}", lakehouse=c.lh, schema="bronze", table="pages", name="By region", viz_type="echarts_timeseries_bar",
         params={"x_axis": "region", "metrics": [{"expressionType": "SQL", "sqlExpression": "SUM(amount)", "label": "Amount"}], "groupby": []})
    uid2 = c.ensure_user(c.user2, False)
    s2, a, kh = requests.Session(), requests.Session(), kc_admin()
    c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    check("(a viewer)", bool(uid2) and s2.get(W).status_code == 200)
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=kh).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=kh).json()[0]["id"]
    home = ["/", "/workspaces", "/catalog", "/apps", "/governance", "/products", "/monitor", "/alerts", "/deployments", "/tours", "/tools", "/account", "/best-practices", "/tokens"]
    mine = [f"/w/{c.pid}", f"/w/{c.pid}/lh/{c.lh}", f"/w/{c.pid}/lh/{c.lh}?schema=bronze&table=pages", f"/w/{c.pid}/settings"]
    admin = ["/admin/status", "/admin/runs", "/admin/capacity", "/admin/queries", "/admin/audit", "/admin/workspaces"]
    timed = {"/": "home", "/workspaces": "workspaces", "/catalog": "catalog", "/monitor": "monitor", "/governance": "governance", "/products": "products",
             mine[0]: "workspace", mine[1]: "lakehouse", mine[2]: "table", "/admin/runs": "admin runs", "/admin/workspaces": "admin workspaces", "/admin/status": "admin status"}

    def crawl(b, who, sess, seeds, minutes):
        ctx = b.new_context(viewport={"width": 1366, "height": 900})
        ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in sess.cookies if D in k.domain])
        pressing = []                                          # (while buttons are pressed the page stays where it is)
        ctx.route("**/*", lambda route: route.abort() if route.request.method not in ("GET", "HEAD") or (pressing and route.request.is_navigation_request()) else route.continue_())
        pg, seen, queue, wrong, n, end = ctx.new_page(), {page_shape(x) for x in seeds}, list(seeds), [], 0, time.time() + minutes * 60
        pg.set_default_timeout(20000)
        ev = []
        pg.on("pageerror", lambda e: ev.append("script error: " + str(e)[:160]))
        pg.on("response", lambda r: ev.append(f"{r.status} from {r.url.replace(STUDIO, '')[:110]}") if r.status >= 500 or (r.status == 404 and r.url.startswith(STUDIO)) else None)

        def visit(u):
            for left in (3, 2, 1, 0):                          # (a container that starts on this server is a changed network to its browser)
                try:
                    return pg.goto(STUDIO + u, wait_until="load")
                except Exception as e:                            # noqa: BLE001
                    if "ERR_NETWORK_CHANGED" not in str(e) or not left:
                        raise
                    time.sleep(1)
        while queue and time.time() < end:
            u, n = queue.pop(0), n + 1
            ev.clear()
            try:
                r = visit(u)
                pg.wait_for_timeout(300)
                x = pg.evaluate(PAGE_STATE)
                for hr in x["links"]:
                    if not PAGE_SKIP.search(hr) and page_shape(hr) not in seen:
                        seen.add(page_shape(hr))
                        queue.append(hr)
                if r and r.status >= 400 and not (r.status == 403 and (who != "platform admin" or ("/w/" in u and f"/w/{c.pid}" not in u))) and not u.endswith(("/new/streamrule", "/rules/new")):    # (those say that an eventstream comes first)
                    wrong.append(f"{u}: {r.status}")
                if x["over"] > 1:
                    wrong.append(f"{u}: {x['over']}px wider than the window")
                if f"/w/{c.pid}" in u and "html" in (r.headers.get("content-type") or ""):
                    was = list(ev)
                    pressing.append(1)
                    dead = pg.evaluate(PRESS_BUTTONS, None)
                    pressing.clear()
                    for d in dead[:8]:                            # (once more, alone on a fresh page: another button can have been in its way)
                        visit(u)
                        pg.wait_for_timeout(300)
                        pressing.append(1)
                        wrong += [f"{u}: the button “{x}” does nothing" for x in pg.evaluate(PRESS_BUTTONS, d)]
                        pressing.clear()
                    pg.goto("about:blank")
                    ev[:] = was + [m for m in ev[len(was):] if m.startswith("script error") and "fetch" not in m.lower()]    # (its requests were refused here)
            except Exception as e:                                # noqa: BLE001
                pressing.clear()
                if "Download is starting" not in str(e):
                    wrong.append(f"{u}: {str(e).splitlines()[0][:160]}")
            wrong += [f"{u}: {m}" for m in dict.fromkeys(ev)]
        for w in wrong:
            print("  · " + w, flush=True)
        slow = []
        for u in [x for x in seeds if x in timed]:
            best = None
            for _ in range(3):
                visit(u)
                ms = pg.evaluate(PAGE_STATE)["ms"]
                best = ms if best is None else min(best, ms)
            print(f"⏱ {who}: {timed[u]} {best}", flush=True)
            if best > SLOW_MS:
                slow.append(f"{timed[u]} {best} ms")
        ctx.close()
        check(f"{who}: {n} kinds of pages open without an error, a broken link or a dead button" + (f" ({len(queue)} not reached in time)" if queue else ""), not wrong, "; ".join(wrong)[:600])
        check(f"{who}: the main pages answer within {SLOW_MS} ms", not slow, ", ".join(slow))
    try:
        with sync_playwright() as p:
            b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
            crawl(b, "workspace admin", c.s, home + mine, 5)
            crawl(b, "viewer", s2, home + mine, 4)
            platform_admin(uid, gid, kc_admin(), True)               # (a new sign-in: the crawls take minutes)
            c.login(a, f"{STUDIO}/login", c.user)
            check("(a platform admin)", a.get(f"{STUDIO}/admin/status").status_code == 200)
            crawl(b, "platform admin", a, admin + home + mine, 6)
            b.close()
    finally:
        platform_admin(uid, gid, kc_admin(), False)


def report_charts(c, dash, sess=None, pid=None):
    """A native report's charts, in the order they were added."""
    have = (sess or c.s).get(f"{STUDIO}/w/{pid or c.pid}/report/{dash}/spec").json()["charts"]
    return sorted(have.values() if isinstance(have, dict) else have, key=lambda x: int(x["id"]))


def chart_rows(c, dash, which=-1, sess=None, pid=None):
    """A native report's chart as Studio's page reads it: (the chart, its rows as dicts, the whole answer)."""
    s_, base = sess or c.s, f"{STUDIO}/w/{pid or c.pid}/report/{dash}"
    ch = report_charts(c, dash, s_, pid)[which]
    res = s_.get(f"{base}/charts/{ch['id']}/data").json()
    return ch, [dict(zip(res.get("columns") or [], r)) for r in res.get("rows") or []], res


WRONG = []                                  # what failed so far (E2E_GO_ON=1: a run shows everything that fails, not the first only)
UNTESTED = []                               # sections this server can't run, and why


class CantTest(Exception):
    """This server lacks what a section needs (a sample database, a setting): not tested, which isn't a pass or a failure."""


def source_password():
    """The sample sources' password (scripts/test-fixtures.sh), or CantTest where there are none."""
    pw = env.get("POLDRIX_TEST_PG_PASSWORD", "").strip()
    if not pw or remote("docker inspect -f '{{.State.Running}}' poldrix-test-pg 2>/dev/null").stdout.strip() != "true":
        raise CantTest("the sample sources aren't running (scripts/test-fixtures.sh)")
    return pw



def check(label, ok, detail=""):
    print(f"{'✓' if ok else '✗'} {label}" + (f"  [{detail}]" if detail and not ok else ""), flush=True)
    if not ok:
        WRONG.append(label)
        if not os.environ.get("E2E_GO_ON"):
            raise SystemExit(1)


_text = requests.Response.text.fget
requests.Response.text = property(lambda r: _text(r).replace("<wbr>", ""))      # (where a long name may break: not part of the name)


def text(r):
    m = re.search(r'new CustomEvent\("toast",\s*\{detail:\s*(\{.*?\})\}\)', r.text)
    toast = ""
    if m:
        try:
            toast = " [toast: " + str(json.loads(m.group(1)).get("text", "")) + "]"
        except Exception:
            pass
    body = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", r.text, flags=re.S | re.I)
    return (re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", body)) + toast)[-400:]


def kc_admin():
    t = requests.post(f"{KC_ADMIN}/realms/master/protocol/openid-connect/token", data={
        "grant_type": "password", "client_id": "admin-cli", "username": "admin",
        "password": env["KEYCLOAK_ADMIN_PASSWORD"]}).json()["access_token"]
    return {"Authorization": f"Bearer {t}"}


def ops():
    t = requests.post(f"{KC}/realms/poldrix/protocol/openid-connect/token", data={
        "grant_type": "client_credentials", "client_id": "poldrix-ops",
        "client_secret": env["OPS_CLIENT_SECRET"], "scope": "openid"}).json()["access_token"]
    return {"Authorization": f"Bearer {t}"}


def remote(cmd, stdin=None, timeout=600):
    return subprocess.run([*ON_HOST, cmd], input=stdin, capture_output=True, text=True,
                          timeout=timeout)


# Test users: a pair per run. Runs side by side (scripts/e2e-parallel.py) each take a free pair, kept with a lock file as long
# as the run lasts (the lock goes with the process, also when it's killed). Jupyterhub and Studio know these names as tests'.
SLOTS = [("poldrix-tester", "poldrix-tester2")] + [(f"poldrix-tester{2 * n + 1}", f"poldrix-tester{2 * n + 2}") for n in range(1, 4)]
_slot_lock = None


def display_name(username: str) -> str:
    """How a test user is called: poldrix-tester → "Poldrix Tester 1", poldrix-tester4 → "Poldrix Tester 4", poldrix-dev2 → "Poldrix Dev 2"."""
    m = re.fullmatch(r"poldrix-([a-z]+?)(\d*)", username)
    return f"Poldrix {m[1].title()} {m[2] or 1}" if m else f"Poldrix {username}"


def claim_slot() -> tuple[str, str]:
    import fcntl
    global _slot_lock
    d = os.path.join(os.path.expanduser("~"), ".cache", "poldrix-e2e")
    os.makedirs(d, exist_ok=True)
    for i, pair in enumerate(SLOTS):
        f = open(os.path.join(d, f"slot-{i}.lock"), "w")
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            f.close()
            continue
        _slot_lock = f
        return pair
    raise SystemExit(f"all {len(SLOTS)} pairs of test users are in use by other e2e runs: wait for one to end")


class Ctx:
    """Everything sections share."""

    def __init__(self, dev: bool):
        self.dev = dev
        self.run = secrets.token_hex(3)
        if dev:
            self.user, self.user2 = "poldrix-dev", "poldrix-dev2"
            self.password = env["E2E_DEV_PASSWORD"]
            self.ws_name, self.lh = "E2E dev", "e2e_dev"
        else:                                    # a pair of test users of its own: runs side by side don't end each other's sessions
            self.user, self.user2 = claim_slot()
            self.password = secrets.token_urlsafe(12)
            self.ws_name, self.lh = f"E2E {self.run}", f"e2e_{self.run}"
        self.nb = "poldrix-nb-" + self.user.replace("-", "-2d")      # DockerSpawner escapes "-"
        self.s = requests.Session()
        self.s2 = None
        self.pid = None
        self.kc_ids = {}
        self.title = None           # report title (reports section)
        self.mv = None              # eventhouse MV (realtime section)
        self.cleanups = []          # dev mode: undo section side effects at the very end

    # ── people ──
    def _sim_headers(self):
        tok = env.get("DIRECTORY_SIM_ADMIN_TOKEN", "").strip()
        return {"Authorization": f"Bearer {tok}"} if tok else None

    def _ensure_sim_user(self, username, recreate):
        sh = self._sim_headers()
        if env.get("DIRECTORY_SOURCE", "").strip() != "sim" or not sh:
            return None
        sim_url = f"https://directory.{D}"
        first, last = display_name(username).split(" ", 1)
        if recreate:
            requests.delete(f"{sim_url}/api/people/{username}", headers=sh, timeout=30)
        people = requests.get(f"{sim_url}/api/people", headers=sh, timeout=30)
        if people.ok:
            for p in people.json():
                if p.get("username") == username:
                    return p["id"]
        r = requests.post(f"{sim_url}/api/people", headers=sh, timeout=30, json={
            "username": username, "email": f"{username}@example.invalid",
            "given": first, "family": last, "password": self.password})
        r.raise_for_status()
        return r.json()["id"]

    def ensure_user(self, username, recreate):
        sim_id = self._ensure_sim_user(username, recreate)
        uid = self._ensure_user(username, recreate and not sim_id)
        # an automated test account: no second factor asked (group poldrix-test, docs/onboarding.md)
        h = kc_admin()
        tg = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-test", "exact": "true"}, headers=h).json()
        if tg:
            requests.put(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}/groups/{tg[0]['id']}", headers=h)
        if env.get("DIRECTORY_SOURCE", "").strip() == "sim":
            fids = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}/federated-identity", headers=h).json()
            if not any(f.get("identityProvider") == "directory" for f in (fids if isinstance(fids, list) else [])):
                requests.post(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}/federated-identity/directory", headers=h,
                              json={"identityProvider": "directory", "userId": sim_id or username, "userName": username})
            ag = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()
            if ag:
                requests.delete(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}/groups/{ag[0]['id']}", headers=h)
        return uid

    def _ensure_user(self, username, recreate):
        h = kc_admin()
        found = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users",
                             params={"username": username, "exact": "true"}, headers=h).json()
        first, last = display_name(username).split(" ", 1)
        if found and not recreate:
            u = found[0]
            if (u.get("firstName"), u.get("lastName")) != (first, last):             # (named before the test users had names)
                requests.put(f"{KC_ADMIN}/admin/realms/poldrix/users/{u['id']}", headers=h, json={**u, "firstName": first, "lastName": last})
            self.kc_ids[username] = u["id"]
            return u["id"]
        for u in found:
            requests.delete(f"{KC_ADMIN}/admin/realms/poldrix/users/{u['id']}", headers=h)
            requests.delete(f"{MGMT}/user/oidc~{u['id']}", headers=ops())     # Lakekeeper's record too
        r = requests.post(f"{KC_ADMIN}/admin/realms/poldrix/users", headers=h, json={
            "username": username, "enabled": True, "email": f"{username}@example.invalid",
            "emailVerified": True, "firstName": first, "lastName": last,
            "credentials": [{"type": "password", "value": self.password, "temporary": False}]})
        r.raise_for_status()
        self.kc_ids[username] = r.headers["Location"].rsplit("/", 1)[1]
        return self.kc_ids[username]

    def login(self, s, url, username):
        r = s.get(url)
        for _ in range(3):
            m = re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', r.text)
            if m:
                r = s.post(html.unescape(m.group(1)), data={"username": username,
                                                             "password": self.password, "credentialId": ""})
                continue
            m = re.search(r'<form[^>]*method="post"[^>]*action="(/authorize[^"]*)"[^>]*>(.*?)</form>', r.text, re.S | re.I)
            if m and 'name="username"' in m.group(2):
                data = {html.unescape(k): html.unescape(v)
                        for k, v in re.findall(r'<input[^>]*type="hidden"[^>]*name="([^"]+)"[^>]*value="([^"]*)"', m.group(2))}
                data["username"], data["password"] = username, self.password
                r = s.post(urllib.parse.urljoin(r.url, html.unescape(m.group(1))), data=data)
                continue
            break
        return r

    def studio_token(self, username):
        """The user's current access token from Studio's session store (test-only shortcut;
        stored encrypted, so decrypted with Studio's own key inside its container)."""
        out = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "import sqlite3; from app import crypto; c = sqlite3.connect('/data/studio.db'); "
            f"print(crypto.unseal(c.execute(\"select access_token from sessions where username='{username}' "
            "order by created_at desc limit 1\").fetchone()[0]))")).stdout.strip()
        return {"Authorization": f"Bearer {out}"}

    # ── helpers ──
    def sql(self, q, sess=None, *, strip_to_report: bool = True):
        return results_only((sess or self.s).post(f"{STUDIO}/w/{self.pid}/lh/{self.lh}/sql", data={"query": q},
                                                  headers={"HX-Request": "true"}).text,
                            strip_to_report=strip_to_report)

    def rsql(self, q, sess=None):
        return (sess or self.s).post(f"{STUDIO}/w/{self.pid}/realtime/sql", data={"query": q},
                                     headers={"HX-Request": "true"}).text

    def nb_exec(self, code, extra="", timeout=600):
        return remote(f"docker exec -i {extra} {self.nb} python -", stdin=code, timeout=timeout)

    def ensure_server(self, notebook):
        """Start the user's notebook server the way the Studio iframe does, wait until ready."""
        frame = f"{STUDIO}/w/{self.pid}/nb/{requests.utils.quote(notebook)}/frame"
        self.login(self.s, f"https://{NB}/hub/spawn", self.user)
        for _ in range(60):
            fr = self.s.get(frame, headers={"HX-Request": "true"}).text
            if 'iframe class="lab"' in fr:
                break
            time.sleep(5)
        for _ in range(36):                 # (the page shows JupyterLab's frame while the hub still starts the server:
            if "true" in remote(f"docker inspect -f '{{{{.State.Running}}}}' {self.nb} 2>/dev/null").stdout:   # wait for its container)
                break
            time.sleep(5)
        return fr

    def superset_query(self, sess, username, sql):
        rep = f"https://reports.{D}"
        self.login(sess, f"{rep}/login/keycloak?next=/", username)
        csrf = sess.get(f"{rep}/api/v1/security/csrf_token/").json()["result"]
        hdr = {"X-CSRFToken": csrf, "Referer": rep}
        dbid = next((d["id"] for d in sess.get(f"{rep}/api/v1/database/", headers=hdr).json()["result"]
                     if d["database_name"] == "Lakehouses"), None)
        if dbid is None:            # no workspace role with a lakehouse: Superset shows no database
            return None, "Superset: no access to the Lakehouses database"
        body = {"database_id": dbid, "sql": sql, "catalog": self.lh, "runAsync": False,
                "client_id": secrets.token_hex(5)}
        for _ in range(2):
            r = sess.post(f"{rep}/api/v1/sqllab/execute/", json=body, headers=hdr)
            j = r.json()
            errs = j.get("errors") or []
            oauth = next((e for e in errs if e.get("error_type") == "OAUTH2_REDIRECT"), None)
            if oauth:          # authorize the database for this user (SSO, no prompt)
                self.login(sess, oauth["extra"]["url"], username)
                body["client_id"] = secrets.token_hex(5)
                continue
            if r.ok and "data" in j:
                return j["data"], None
            return None, (errs[0].get("message") if errs else j.get("message", r.text[:300]))
        return None, "OAuth2 dance did not complete"

    def superset_api(self, method, path, **kw):
        rep = f"https://reports.{D}"
        csrf = self.s.get(f"{rep}/api/v1/security/csrf_token/").json()["result"]
        return self.s.request(method, f"{rep}{path}", headers={"X-CSRFToken": csrf, "Referer": rep}, **kw)

    def count(self, table):
        m = re.search(r"<td[^>]*>(\d+)</td>", self.sql(f"SELECT count(*) FROM {table}"))
        return int(m.group(1)) if m else None


# ── base: login, workspace, lakehouse, a known table ────────────────────
def base(c: Ctx):
    uid = c.ensure_user(c.user, recreate=not c.dev)
    # an ordinary *creator* (docs/onboarding.md), not a Lakekeeper server admin
    h = kc_admin()
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-creators", "exact": "true"},
                       headers=h).json()[0]["id"]
    for _ in range(5):                                  # (checked: a creator, or the run fails at "create workspace" for no clear reason)
        requests.put(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}/groups/{gid}", headers=h)
        if any(g["id"] == gid for g in requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}/groups", headers=h).json()):
            break
        time.sleep(2)
        h = kc_admin()
    requests.post(f"{MGMT}/permissions/server/assignments", headers=ops(),
                  json={"deletes": [{"type": "admin", "user": f"oidc~{uid}"}]})   # (none -> 4xx, fine)
    r = c.login(c.s, f"{STUDIO}/login", c.user)
    check("Keycloak login -> Studio home", r.url.rstrip("/") == STUDIO and "Workspaces" in r.text, r.url)
    broken = [p for p in ("/workspaces", "/workspaces/new", "/catalog", "/monitor", "/account", "/welcome", "/tokens")
              if c.s.get(STUDIO + p).status_code != 200]
    check("Studio's main pages open", not broken, broken)

    existing = [p for p in requests.get(f"{MGMT}/project-list", headers=ops()).json()["projects"]
                if p["project-name"] == c.ws_name] if c.dev else []
    if existing:
        c.pid = existing[0]["project-id"]
        print(f"  (dev fixture: workspace {c.ws_name})")
    else:
        r = c.s.post(f"{STUDIO}/workspaces", data={"name": c.ws_name})
        m = re.search(r"/w/([0-9a-f-]{36})", r.url)
        check("create workspace", bool(m), r.text[:200])
        c.pid = m.group(1)
    page = c.s.get(f"{STUDIO}/w/{c.pid}").text
    if f"/lh/{c.lh}" not in page:
        r = c.s.post(f"{STUDIO}/w/{c.pid}/lakehouses", data={"name": c.lh})
        check("create lakehouse + SQL endpoint", r.url.endswith(f"/lh/{c.lh}") and r.status_code == 200, text(r))
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.orders AS SELECT * FROM (VALUES (1,'apple'),(2,'pear')) t(id, item)")
    out = c.sql("SELECT item FROM bronze.orders ORDER BY id")
    check("SQL endpoint: table reset and queried", "apple" in out and "pear" in out, out[:300])


# ── notebooks ───────────────────────────────────────────────────────────
def notebooks(c: Ctx):
    name = "First steps" if not c.dev else f"First steps {c.run}"
    r = c.s.post(f"{STUDIO}/w/{c.pid}/notebooks", data={"name": name, "lakehouse": c.lh})
    check("create shared notebook", r.url.endswith(f"/nb/{requests.utils.quote(name)}.ipynb")
          and r.status_code == 200, r.url)
    fr = c.ensure_server(f"{name}.ipynb")
    folder = requests.utils.quote(c.ws_name)
    check("notebook server up, iframe on shared/ path",
          'iframe class="lab"' in fr and f"shared/{folder}/{requests.utils.quote(name)}.ipynb" in fr, fr[:300])
    p = c.nb_exec("\n".join([
        "import poldrix",
        f"lh = poldrix.lakehouse('{c.lh}')",
        "print('TRINO', lh.sql('select count(*) n from bronze.orders').n[0])",
        "print('ICEBERG', lh.table('bronze.orders').scan().to_arrow().num_rows)",
        "spark = lh.spark(new=True)",
        "spark.sql(\"INSERT INTO bronze.orders VALUES (3, 'plum')\")",
        "print('SPARK', spark.sql('select count(*) from bronze.orders').collect()[0][0])",
    ]))
    check("notebook: Trino as user", "TRINO 2" in p.stdout, p.stdout + p.stderr[-800:])
    check("notebook: PyIceberg (vended creds)", "ICEBERG 2" in p.stdout, p.stderr[-800:])
    check("notebook: Spark insert + read (vended creds)", "SPARK 3" in p.stdout, p.stderr[-800:])
    p = c.nb_exec("\n".join([
        "import os, json, urllib.request as u",
        "base = 'http://127.0.0.1:8888' + os.environ['JUPYTERHUB_SERVICE_PREFIX'] + 'api/contents/'",
        "h = {'Authorization': 'token ' + os.environ['JUPYTERHUB_API_TOKEN']}",
        "def call(m, p, body=None):",
        "    r = u.Request(base + u.quote(p), method=m, headers={**h, 'Content-Type': 'application/json'},",
        "                  data=json.dumps(body).encode() if body is not None else None)",
        "    return json.load(u.urlopen(r))",
        f"ws = 'shared/{c.ws_name}'",
        f"nb = call('GET', ws + '/{name}.ipynb')",
        "nb['content']['cells'].append({'cell_type': 'markdown', 'metadata': {}, 'source': 'edited in lab'})",
        f"call('PUT', ws + '/{name}.ipynb', {{'type': 'notebook', 'content': nb['content']}})",
        f"call('PUT', ws + '/notes-{c.run}.txt', {{'type': 'file', 'format': 'text', 'content': 'hello'}})",
        "print('ROOT', [x['name'] for x in call('GET', '')['content']])",
    ]), timeout=120)
    check("JupyterLab sees shared/<workspace>/ and saves to it", "'shared'" in p.stdout, p.stdout + p.stderr[-600:])
    h = c.studio_token(c.user)
    files = {f["name"] for f in requests.get(f"{STUDIO}/api/v1/workspaces/{c.pid}/files", headers=h).json()["files"]}
    check("files saved in lab land in the workspace store", {f"{name}.ipynb", f"notes-{c.run}.txt"} <= files)
    got = requests.get(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{name}.ipynb", headers=h).text
    check("lab edit stored", "edited in lab" in got)
    if c.dev:
        for f in (f"{name}.ipynb", f"notes-{c.run}.txt"):
            requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{f}", headers=h)


# ── tokens ──────────────────────────────────────────────────────────────
def tokens(c: Ctx):
    c.ensure_server("does-not-matter.ipynb") if not remote(f"docker inspect --type container {c.nb}").returncode == 0 else None
    wait = os.environ.get("E2E_REFRESH_WAIT", "")
    p = c.nb_exec("\n".join([
        "import base64, json, os, time, requests, poldrix",
        "dec = lambda t: json.loads(base64.urlsafe_b64decode(t.split('.')[1] + '=='))",
        "u = requests.get(os.environ['JUPYTERHUB_API_URL'] + '/users/' + os.environ['JUPYTERHUB_USER'], headers={'Authorization': 'token ' + os.environ['JUPYTERHUB_API_TOKEN']})",
        "print('AUTH_STATE_VISIBLE', 'refresh_token' in u.text or 'auth_state' in u.text)",
        "t1 = poldrix.token(); print('LEFT', int(dec(t1)['exp'] - time.time()))",
        "if os.environ.get('E2E_WAIT'):",
        "    time.sleep(int(os.environ['E2E_WAIT'])); poldrix._token_cache['exp'] = 0",
        "    t2 = poldrix.token(); print('RENEWED', t1 != t2 and dec(t2)['exp'] > dec(t1)['exp'])",
    ]), extra=f"-e E2E_WAIT={wait}")
    check("notebook code can't read the refresh token (only poldrix.token's access token)",
          "AUTH_STATE_VISIBLE False" in p.stdout and "LEFT" in p.stdout, p.stdout + p.stderr[-400:])
    # read in the hub itself: no service token may read auth state (Studio's role lacks it)
    hub = remote("docker exec -i poldrix-jupyterhub-1 python -", stdin="\n".join([
        "import asyncio, base64, json",
        "from jupyterhub import orm",
        "from jupyterhub.crypto import decrypt",
        "db = orm.new_session_factory('sqlite:////srv/jupyterhub/data/jupyterhub.sqlite')()",
        f"u = db.query(orm.User).filter_by(name={c.user!r}).first()",
        "async def _st(): return await decrypt(u.encrypted_auth_state)",
        "st = asyncio.run(_st()) if u and u.encrypted_auth_state else {}",
        "print('REFRESH_TYP', json.loads(base64.urlsafe_b64decode(st['refresh_token'].split('.')[1] + '=='))['typ'] if st.get('refresh_token') else None)",
    ]))
    check("the hub keeps an offline refresh token (for long sessions)", "REFRESH_TYP Offline" in hub.stdout,
          hub.stdout + hub.stderr[-400:])
    studio = remote("docker exec -i poldrix-studio-1 python -", stdin="\n".join([
        "import httpx",
        "from app import config",
        f"r = httpx.get(config.HUB_API + '/users/{c.user}', params={{'include_auth_state': 'true'}}, headers={{'Authorization': 'token ' + config.HUB_TOKEN}})",
        "print('STUDIO_SEES_AUTH_STATE', bool(r.json().get('auth_state')))",
    ]))
    check("Studio's hub token can't read anyone's auth state", "STUDIO_SEES_AUTH_STATE False" in studio.stdout,
          studio.stdout + studio.stderr[-400:])
    left = int(re.search(r"LEFT (-?\d+)", p.stdout).group(1)) if "LEFT" in p.stdout else 0
    check(f"poldrix.token() from the hub ({left // 60} min left)", left > 120, p.stdout)
    if wait:
        check("token renewed by the hub before expiry", "RENEWED True" in p.stdout, p.stdout)


# ── isolation ───────────────────────────────────────────────────────────
def isolation(c: Ctx):
    c.ensure_server("does-not-matter.ipynb") if not remote(f"docker inspect --type container {c.nb}").returncode == 0 else None
    p = c.nb_exec("\n".join([
        "import socket",
        "for host, port in [('seaweed-filer', 8888), ('opa', 8181), ('poldrix-db', 5432), ('lakekeeper', 8181), ('risingwave', 4566), ('kafka', 9092)]:",
        "    try:",
        "        socket.create_connection((host, port), timeout=3).close(); print('REACHABLE', host)",
        "    except OSError: print('blocked', host)",
    ]), timeout=120)
    check("notebook containers can't reach internal services directly",
          "REACHABLE" not in p.stdout and p.stdout.count("blocked") == 6, p.stdout)
    # Files credentials (STS + a session policy) reach this lakehouse's Files/ only: not its
    # tables, not other workspaces, not Studio's own _studio/ (all in the same bucket)
    import boto3
    from botocore.exceptions import ClientError
    h = c.studio_token(c.user)
    cred = requests.get(f"{STUDIO}/api/v1/lakehouses/{c.lh}/files-credentials", headers=h, params={"write": "true"}).json()
    s3 = boto3.client("s3", endpoint_url=cred["endpoint"], region_name="us-east-1", aws_access_key_id=cred["access_key_id"],
                      aws_secret_access_key=cred["secret_access_key"], aws_session_token=cred["session_token"])
    b, own = cred["bucket"], cred["prefix"]
    outside = {"bucket root": "", "Studio's files": "_studio/", "all workspaces": "ws/",
               "this lakehouse's tables": own.rsplit("Files/", 1)[0]}
    leaks = []
    for label, prefix in outside.items():
        try:
            s3.list_objects_v2(Bucket=b, Prefix=prefix, MaxKeys=1)
            leaks.append(f"list {label}")
        except ClientError:
            pass
    try:
        s3.put_object(Bucket=b, Key="_studio/e2e-probe.txt", Body=b"x")
        leaks.append("write _studio/")
    except ClientError:
        pass
    s3.put_object(Bucket=b, Key=own + "e2e-probe.txt", Body=b"x")
    s3.delete_object(Bucket=b, Key=own + "e2e-probe.txt")
    check("Files credentials stay inside the lakehouse's Files/", not leaks, ", ".join(leaks))


# ── reports ─────────────────────────────────────────────────────────────
def reports(c: Ctx):
    rows, err = c.superset_query(c.s, c.user, "SELECT count(*) AS n FROM bronze.orders")
    want = c.count("bronze.orders")
    check(f"Superset: owner queries the lakehouse as themself ({want} rows)",
          rows is not None and rows[0]["n"] == want, str(err or rows)[:300])
    if NATIVE:
        return native_reports(c, want)
    r_vis = c.s.post(f"{STUDIO}/w/{c.pid}/lh/{c.lh}/visualize", params={"schema": "bronze", "table": "orders"}, headers={"Origin": STUDIO})
    m = re.search(r"datasource_id(?:=|%3D)(\d+)", r_vis.text)
    check("Visualize table -> Superset dataset + chart builder in Studio", bool(m), text(r_vis))
    c.title = f"Sales {c.run}"
    r = c.s.post(f"{STUDIO}/w/{c.pid}/reports", data={"title": c.title})
    dash = re.search(r"/report/(\d+)", r.url)
    check("New report: dashboard created in Superset, opened in Studio",
          bool(dash) and "%2Fsuperset%2Fdashboard%2F" in r.text, r.url)
    c.dash_id = int(dash.group(1))
    check("report listed on the workspace page", c.title in c.s.get(f"{STUDIO}/w/{c.pid}").text)
    r = c.superset_api("POST", "/api/v1/chart/", json={
        "slice_name": f"Orders {c.run}", "viz_type": "table", "datasource_id": int(m.group(1)),
        "datasource_type": "table", "dashboards": [c.dash_id],
        "params": json.dumps({"viz_type": "table", "query_mode": "raw",
                              "all_columns": ["id", "item"], "row_limit": 100})})
    check("chart added to the report", r.status_code == 201, r.text[:200])
    chart_id = r.json().get("id")

    def undo():
        c.superset_api("DELETE", f"/api/v1/chart/{chart_id}")
        c.s.post(f"{STUDIO}/w/{c.pid}/reports/{c.dash_id}/unlink")
        c.superset_api("DELETE", f"/api/v1/dashboard/{c.dash_id}")
    c.cleanups.append(undo)


def native_reports(c, want):
    """The same with Studio's own reports: Visualize, a new report, a chart with its data and CSV, duplicate, delete."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    r = c.s.post(f"{W}/lh/{c.lh}/visualize", params={"schema": "bronze", "table": "orders"}, headers={"Origin": STUDIO})
    made = re.search(r"/report/(\d+)\?chart=", r.url)
    check("Visualize table -> a native report with the chart editor on the table", r.status_code == 200 and bool(made) and f'data-chart-of="{c.lh}.bronze.orders"' in r.text, r.url)
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"report:{made.group(1)}"})
    c.title = f"Sales {c.run}"
    r = c.s.post(f"{W}/reports", headers=O, data={"title": c.title})
    dash = re.search(r"/report/(\d+)", r.url)
    check("New report opens in Studio, drawn by Studio", bool(dash) and "nr-canvas" in r.text and "%2Fsuperset%2Fdashboard%2F" not in r.text, r.url)
    c.dash_id = int(dash.group(1))
    base = f"{W}/report/{c.dash_id}"
    check("report listed on the workspace page", c.title in c.s.get(W).text)
    r = c.s.post(f"{base}/charts", headers=O, data={"table": f"{c.lh}.bronze.orders", "viz": "bar", "dim": "item", "agg": "COUNT", "measure": "id", "name": f"Orders {c.run}"})
    check("chart added to the report", "Added chart" in r.text or "added=" in r.url, r.url + " " + text(r)[:300])
    ch, rows, res = chart_rows(c, c.dash_id)
    num = lambda x: next(float(v) for k, v in x.items() if k != "item")                       # noqa: E731
    check(f"its bars add up to the table's {want} rows", rows and sum(num(x) for x in rows) == float(want), str(res)[:300])
    r = c.s.get(f"{base}/charts/{ch['id']}/csv")
    check("its CSV has a line per bar", r.ok and "item" in r.text.splitlines()[0] and len(r.text.strip().splitlines()) == len(rows) + 1, r.text[:200])
    r = c.s.post(f"{base}/charts/{ch['id']}/duplicate", headers=O, json={})
    check("a chart is duplicated", r.ok and len(report_charts(c, c.dash_id)) == 2, r.text[:200])
    r = c.s.delete(f"{base}/charts/{report_charts(c, c.dash_id)[-1]['id']}", headers=O)
    check("...and the copy deleted", r.ok and len(report_charts(c, c.dash_id)) == 1, r.text[:200])
    r = c.s.post(f"{base}/charts", headers=O, data={"table": f"{c.lh}.bronze.orders", "viz": "bar", "dim": "item", "agg": "SUM", "measure": "no_such_column", "name": "x"})
    check("a chart whose query fails isn't added", len(report_charts(c, c.dash_id)) == 1, text(r)[:200])
    c.cleanups.append(lambda: c.s.post(f"{W}/reports/{c.dash_id}/unlink", headers=O))


# ── pipelines: parameters, Web step, retry, timeout, notifications (internet: httpbin.org, ntfy.sh) ──
def pipeline_parallel(c: Ctx):
    """Steps that don't depend on one another run at the same time, each on its own."""
    O, W, made = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", []

    def run(name, steps, settings=None, limit=100):
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"{name} {c.run}", "schedule": "", "steps": steps, "settings": settings or {}})
        check(f"pipeline {name!r} saved", r.status_code == 200, r.text[:300])
        i = r.json()["url"].rsplit("/", 1)[1]
        made.append(i)
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        t0, seen = time.time(), 0
        for _ in range(limit):
            t = c.s.get(r.url).text
            seen = max(seen, len(re.findall(r'class="pl-node running"', t)))
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        full = html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
        return st, full, seen, r.url
    wait = lambda s, **k: {"kind": "wait", "value": str(s), **k}
    on = lambda *n: json.dumps([{"step": x, "on": "success"} for x in n])
    pos = lambda log_, m: log_.find(m)
    try:
        st, lg, seen, _ = run("side by side", [wait(25, name="a"), wait(25, name="b", after="[]"),
                                               {"kind": "set", "name": "c", "variable": "x", "value": "both", "after": on("a", "b")}])
        check(f"both start before either ends ({seen} shown running): {st}", st == "success" and seen == 2
              and 0 < pos(lg, "step 2/3 (wait): state running") < pos(lg, "step 1/3 (wait): state success") and "x = 'both'" in lg, lg[-1500:])
        each = lambda items, inner, **k: {"kind": "foreach", "name": "e", "items": items, "inner": json.dumps(inner), **k}
        wi = [wait(8, name="w")]
        t0 = time.time()
        st, lg, _, _ = run("items side by side", [each("[1, 2, 3]", wi, at_once="2"), {"kind": "set", "name": "c", "variable": "x", "value": "{{ steps.e.results | length }} of {{ steps.e.count }}"}])
        check(f"two items at once, the third waits: {st}", st == "success" and "2 at a time" in lg and "x = '3 of 3'" in lg
              and 0 < pos(lg, "item 2/3") < pos(lg, "item 1, w (wait): waited" if "item 1, w (wait): waited" in lg else "item 3/3") <= pos(lg, "item 3/3") + 1, lg[-1500:])
        bad = [{"kind": "fail", "name": "f", "value": "no {{ item }}"}]
        st, lg, _, _ = run("items fail, go on", [each("[1, 2, 3]", bad, at_once="3", on_error="continue")])
        check(f"continue: all items, then it fails: {st}", st == "failure" and "3 of 3 items failed" in lg, lg[-1500:])
        st, lg, _, _ = run("items fail, stop", [each("[1, 2, 3, 4, 5, 6]", bad, at_once="2")])
        check(f"stop: no new items: {st}", st == "failure" and "item 5/6" not in lg and "no 1" in lg, lg[-1500:])
        st, lg, _, _ = run("items, time limit", [each("[1, 2]", [wait(300, name="w")], at_once="2", timeout=1)])
        check(f"its time limit ends the items: {st}", st == "failure" and "took longer than 1 min" in lg, lg[-1500:])
        cp = [{"kind": "copy", "name": "c", "lakehouse": c.lh, "source_url": "https://httpbin.org/base64/{{ item }}", "target": "bronze.parts", "mode": "append"}]
        c.sql("CREATE TABLE bronze.parts (id bigint)")
        st, lg, _, _ = run("copies side by side", [each("['aWQKMQo=', 'aWQKMgo=', 'aWQKMwo=']", cp, at_once="3")])
        out = c.sql("SELECT '~' || CAST(sum(id) AS varchar) || '~' AS x FROM bronze.parts")
        check(f"three copies into one table at once: {st}", st == "success" and "~6~" in out, out[-200:] + lg[-1500:])
        st, lg, _, _ = run("one at a time", [wait(3, name="a"), wait(3, name="b", after="[]")], {"parallel": 1})
        check(f"a limit of 1: one after the other, as before: {st}", st == "success" and "state running" not in lg
              and pos(lg, "step 1/2 (wait): state success") < pos(lg, "step 2/2 (wait): waiting"), lg[-800:])
        st, lg, _, _ = run("three, two at once", [wait(12, name="a"), wait(12, name="b", after="[]"), wait(2, name="c", after="[]")])
        check(f"the third waits for a place: {st}", st == "success" and pos(lg, "step 3/3 (wait): state running") >
              min(pos(lg, "step 1/3 (wait): state success"), pos(lg, "step 2/3 (wait): state success")) > 0, lg[-1200:])
        csv = lambda t: "https://httpbin.org/base64/" + __import__("base64").urlsafe_b64encode(t.encode()).decode()
        copy = lambda n, t, **k: {"kind": "copy", "name": n, "lakehouse": c.lh, "source_url": csv("id,v\n1,x\n2,y\n"), "target": f"bronze.{t}", "mode": "overwrite", **k}
        st, lg, _, _ = run("like nightly_refresh", [copy("one", "par_a"), copy("two", "par_b", after="[]"),
            {"kind": "sql", "name": "join", "lakehouse": c.lh, "sql": "CREATE OR REPLACE TABLE bronze.par_c AS SELECT a.id, {{ steps.one.rows }} AS n FROM bronze.par_a a JOIN bronze.par_b b ON a.id = b.id",
             "after": on("one", "two")}])
        n = html.unescape(c.sql("SELECT '~' || CAST(sum(n) AS varchar) || '~' AS x FROM bronze.par_c"))
        check(f"two copies together, then the SQL with an output: {st}", st == "success" and "~4~" in n, n[:200] + lg[-1500:])
        inner = json.dumps([{"kind": "set", "name": "last", "variable": "seen", "value": "{{ item }}"}])
        st, lg, _, _ = run("values", [{"kind": "foreach", "name": "each", "items": "['p', 'q']", "inner": inner}, wait(5, name="b", after="[]"),
            {"kind": "lookup", "name": "look", "lakehouse": c.lh, "sql": "SELECT 7 AS n", "after": "[]"},
            {"kind": "set", "variable": "x", "value": "{{ vars.seen }}-{{ steps.look.value }}-{{ steps.each.count }}", "after": "[]"}], {"parallel": 3})
        check(f"outputs and variables come back from each: {st}", st == "success" and "x = 'q-7-2'" in lg, lg[-1500:])
        st, lg, _, url = run("one fails", [wait(200, name="slow", timeout="1"), {"kind": "sql", "name": "fine", "lakehouse": c.lh, "sql": "SELECT 1", "after": "[]"},
            {"kind": "sql", "name": "never", "lakehouse": c.lh, "sql": "SELECT 2", "after": on("slow", "fine")}])
        check(f"a time limit stops only its own step: {st}", st == "failure" and "took longer than 1 min" in lg and "step 2/3 (sql): state success" in lg
              and "step 3/3 (sql): state skipped" in lg, lg[-1500:])
        i = made[-1]
        c.s.post(f"{W}/pipelines/save?id={i}", headers=O, json={"name": f"one fails {c.run}", "schedule": "", "settings": {}, "steps": [
            wait(2, name="slow"), {"kind": "sql", "name": "fine", "lakehouse": c.lh, "sql": "SELECT 1", "after": "[]"},
            {"kind": "sql", "name": "never", "lakehouse": c.lh, "sql": "SELECT 2", "after": on("slow", "fine")}]})
        r = c.s.post(url + "/resume", headers=O)
        for _ in range(40):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure"):
                break
            time.sleep(3)
        check(f"continues: the one that finished is kept: {st}", st == "success" and "kept from run" in t)
        h = c.studio_token(c.user)
        nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
              "cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "import time; time.sleep(8); print('done')"}]}
        for f in ("P1", "P2"):
            requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{f}.ipynb", headers=h, data=json.dumps(nb).encode())
        st, lg, _, _ = run("notebooks", [{"kind": "notebook", "name": "n1", "notebook": "P1.ipynb"}, {"kind": "notebook", "name": "n2", "notebook": "P2.ipynb", "after": "[]"},
                                         wait(20, name="w", after="[]")], {"parallel": 3})
        check(f"notebooks one at a time, beside other steps: {st}", st == "success" and pos(lg, "step 2/3 (notebook): state running") > pos(lg, "step 1/3 (notebook): state success") > 0
              and 0 < pos(lg, "step 3/3 (wait): state running") < pos(lg, "step 1/3 (notebook): state success"), lg[-2000:])
        if os.environ.get("E2E_HEAVY"):          # the WWI tutorial's two loads together: 50 million rows beside a small table
            wwi = "https://fabrictutorialdata.blob.core.windows.net/sampledata/WideWorldImportersDW/tables/"
            t0 = time.time()
            st, lg, _, _ = run("heavy", [
                {"kind": "copy", "name": "city", "lakehouse": c.lh, "source_url": wwi + "dimension_city.parquet", "target": "bronze.h_city", "mode": "overwrite"},
                {"kind": "copy", "name": "sale", "lakehouse": c.lh, "source_url": wwi + "fact_sale.parquet", "target": "bronze.h_sale", "mode": "overwrite", "after": "[]"},
                {"kind": "copy", "name": "sale2", "lakehouse": c.lh, "source_url": wwi + "fact_sale.parquet", "target": "bronze.h_sale2", "mode": "overwrite", "after": "[]"}],
                {"parallel": 3}, limit=500)
            check(f"two 50-million-row loads and a small one together, {time.time() - t0:.0f} s: {st}", st == "success", lg[-1800:])
            print("   " + "\n   ".join(ln for ln in lg.splitlines() if " rows -> " in ln or "killed" in ln))
            for t in ("h_city", "h_sale", "h_sale2"):
                c.sql(f"DROP TABLE IF EXISTS bronze.{t}")
        c.sql("DROP TABLE IF EXISTS bronze.par_a"); c.sql("DROP TABLE IF EXISTS bronze.par_b"); c.sql("DROP TABLE IF EXISTS bronze.par_c")
    finally:
        for i in made:
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def table_history(c: Ctx):
    """Earlier states of a table: look, restore, undo, copy; refusals."""
    O, B = {"Origin": STUDIO, "HX-Request": "true"}, f"{STUDIO}/w/{c.pid}/lh/{c.lh}/table/history"
    items_ = lambda t="hist": re.findall(r"~(\w+)~", html.unescape(c.sql(f"SELECT '~' || v || '~' AS x FROM bronze.{t} ORDER BY id")))
    c.sql("DROP TABLE IF EXISTS bronze.hist"); c.sql("DROP TABLE IF EXISTS bronze.hist_old")
    c.sql("CREATE TABLE bronze.hist (id bigint, v varchar)")
    c.sql("INSERT INTO bronze.hist VALUES (1, 'one'), (2, 'two')")
    c.sql("INSERT INTO bronze.hist VALUES (3, 'three')")
    c.sql("DELETE FROM bronze.hist WHERE id < 3")
    P = {"schema": "bronze", "table": "hist"}
    page_ = lambda: c.s.get(B, params=P, headers=O).text
    ids = lambda t: list(dict.fromkeys(re.findall(r"snapshot=(\d+)", t)))
    t = page_()
    now = ids(t)
    check(f"history lists its states ({len(now)})", len(now) >= 4 and "current" in t and "Rows deleted" in html.unescape(t) or "Rows changed" in html.unescape(t), t[:600])
    shown = " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    check("the delete and the rows left are counted", "−2 1 Look" in shown and "+1 3 Look" in shown, shown[:400])
    cur, full = now[0], now[1]
    post = lambda what, **f: html.unescape(c.s.post(f"{B}/{what}", headers=O, data={**P, **f}).text)
    look = html.unescape(c.s.get(f"{B}/preview", params={**P, "snapshot": full}, headers=O).text)
    check("looking at the state before the delete", all(x in look for x in ("one", "two", "three")), look[:400])
    check("the table itself is as it was", items_() == ["three"])
    t = post("restore", snapshot=full, expected=cur)
    check("restored", "Restored." in t and items_() == ["one", "two", "three"], str(items_()) + t[:400])
    check("who and Undo are shown", "Undo" in t and c.user in t, t[:600])
    t = post("restore", snapshot=now[2], expected=cur)
    check("refused: it changed since that page", "changed since" in t and items_() == ["one", "two", "three"], t[:300])
    t = post("restore", snapshot=cur, expected=full)
    check("undone", "Restored." in t and items_() == ["three"], str(items_()))
    c.sql("INSERT INTO bronze.hist VALUES (4, 'four')")
    check("writing goes on after it", items_() == ["three", "four"])
    r = c.s.post(f"{B}/copy", headers=O, data={**P, "snapshot": full, "new": "hist_old"})
    check("copied into a new table", "hist_old" in r.headers.get("HX-Redirect", "") and items_("hist_old") == ["one", "two", "three"] and items_() == ["three", "four"], r.text[:300])
    check("not over an existing one", "already exists" in post("copy", snapshot=full, new="hist_old"))
    check("nonsense ids refused", "Not a snapshot" in post("restore", snapshot="1 or 1", expected=cur))
    check("an expired state refused", "gone" in post("restore", snapshot="123456789", expected=ids(page_())[0]))
    code = f"""
import asyncio
from app import maintenance as m
async def go():
    print("RUN", (await m.run({c.pid!r}, {c.lh!r}, force=True))["failed"])
asyncio.run(go())
"""
    out = remote("docker exec -i poldrix-studio-1 python -", stdin=code)
    check("maintenance still fine after restores", "RUN []" in getattr(out, "stdout", out) and items_() == ["three", "four"], str(out)[-400:])
    c.sql("CREATE VIEW bronze.hist_v AS SELECT 1 AS a")
    t = html.unescape(c.s.get(B, params={**P, "table": "hist_v"}, headers=O).text)
    check("a view has none", "notice error" in t)
    for x in ("DROP VIEW bronze.hist_v", "DROP TABLE bronze.hist_old", "DROP TABLE bronze.hist"):
        c.sql(x)


def schedules_fire(c: Ctx):
    """A second schedule, in another time zone, really starts a run; one outside its days doesn't (~5 min)."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    at = dt.datetime.now(ZoneInfo("Asia/Tokyo")) + dt.timedelta(minutes=3)
    yesterday = (dt.date.today() - dt.timedelta(days=2)).isoformat()
    st = {"schedules": [{"cron": "0 5 1 1 *"}, {"cron": f"{at.minute} {at.hour} * * *", "tz": "Asia/Tokyo"}, {"cron": "* * * * *", "end": yesterday}]}
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"fires {c.run}", "schedule": "0 5 1 1 *", "settings": st,
                                                         "steps": [{"kind": "set", "variable": "x", "value": "by {{ trigger }}"}]})
    check("pipeline with three schedules saved", r.status_code == 200, r.text[:300])
    i = r.json()["url"].rsplit("/", 1)[1]
    runs_ = lambda: list(dict.fromkeys(re.findall(rf"/pipelines/{i}/runs/([0-9a-f-]{{36}})", c.s.get(f"{W}/pipelines/{i}").text)))
    try:
        end = time.time() + 330
        while time.time() < end and not runs_():
            time.sleep(10)
        fired = dt.datetime.now(ZoneInfo("Asia/Tokyo"))
        check(f"the second schedule fired (planned {at:%H:%M} in Tokyo, seen by {fired:%H:%M})", len(runs_()) == 1, str(runs_()))
        time.sleep(75)
        check("the one outside its days didn't", len(runs_()) == 1, str(runs_()))
        t = html.unescape(re.sub(r"<[^>]+>", " ", c.s.get(f"{W}/pipelines/{i}/runs/{runs_()[0]}").text))
        check("as a schedule", "x = 'by schedule'" in t, t[-600:])
    finally:
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def recycle(c: Ctx):
    """Delete and restore: query, pipeline, connection, notebook, eventstream, lakehouse, report, workspace."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    bin_ = lambda: c.s.get(f"{W}/recycle").text
    def entry(name):
        m = re.search(r'action="/w/[^"]+/recycle/(\d+)/restore"[^>]*><button[^>]*aria-label="Restore ' + re.escape(name) + '"', bin_())
        return m and m.group(1)
    def back(name):
        i = entry(name)
        check(f"{name} is in the bin", i)
        r = c.s.post(f"{W}/recycle/{i}/restore", headers=O, timeout=300)
        check(f"{name} restored", entry(name) is None, text(r)[-500:])
    # query
    r = c.s.post(f"{W}/queries", headers=O, data={"name": "rq", "target": f"lakehouse:{c.lh}", "sql": "SELECT 1"})
    m = re.search(rf"/w/{c.pid}/queries/(\d+)", r.url + c.s.get(W).text)
    check("query made", m, r.url)
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"query:{m.group(1)}"})
    check("query gone", c.s.get(f"{W}/queries/{m.group(1)}").status_code >= 400)
    back("rq")
    check("query back", "SELECT 1" in c.s.get(f"{W}/queries/{m.group(1)}").text)
    # pipeline
    r = c.s.post(f"{W}/pipelines/save", headers={**O, "Content-Type": "application/json"}, data=json.dumps(
        {"name": "rp", "schedule": "0 5 * * *", "settings": {}, "steps": [{"kind": "wait", "value": "1"}]}))
    pid_ = re.search(r"pipelines/(\d+)", r.text).group(1)
    c.s.post(f"{W}/pipelines/{pid_}/delete", headers=O)
    check("pipeline gone", c.s.get(f"{W}/pipelines/{pid_}").status_code >= 400)
    back("rp")
    check("pipeline back, scheduled", "05:00" in c.s.get(f"{W}/pipelines/{pid_}").text)
    # notebook, through the files API (JupyterLab)
    h = c.studio_token(c.user)
    nb = {"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}
    F = f"{STUDIO}/api/v1/workspaces/{c.pid}/files"
    requests.put(f"{F}/rn.ipynb", headers=h, data=json.dumps({**nb, "metadata": {"a": 1}}).encode())
    requests.delete(f"{F}/rn.ipynb", headers=h)
    check("notebook gone", requests.get(f"{F}/rn.ipynb", headers=h).status_code == 404)
    requests.put(f"{F}/rn.ipynb", headers=h, data=json.dumps(nb).encode())
    r = c.s.post(f"{W}/recycle/{entry('rn')}/restore", headers=O)
    check("not over a newer file", "rename it first" in requests.utils.unquote(r.url + str([x.headers for x in r.history])) + html.unescape(r.text), text(r)[-400:])
    requests.post(f"{F}/rn.ipynb/rename", headers=h, json={"to": "rn2.ipynb"})
    back("rn")
    check("notebook back", requests.get(f"{F}/rn.ipynb", headers=h).json()["metadata"].get("a") == 1)
    # eventstream
    r = c.s.post(f"{W}/realtime/topics", headers=O, data={"name": "rs"})
    if c.s.get(f"{W}/eventstreams/rs").status_code == 200:
        c.s.post(f"{W}/items/delete", headers=O, data={"ref": "eventstream:rs"})
        check("eventstream gone", "/eventstreams/rs" not in c.s.get(W).text)
        back("rs")
        check("eventstream back", "/eventstreams/rs" in c.s.get(W).text)
    else:
        check("eventstream made", False, r.url + text(r)[-300:])
    # report
    reports(c)
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"report:{c.dash_id}"})
    check("report gone", c.s.get(f"{W}/report/{c.dash_id}").status_code >= 400)
    back(c.title)
    check("report back", c.s.get(f"{W}/report/{c.dash_id}").status_code == 200)
    # lakehouse
    c.sql("CREATE TABLE bronze.keepme AS SELECT 7 AS n")
    before = html.unescape(c.sql("SELECT n FROM bronze.keepme"))
    c.s.post(f"{W}/lh/{c.lh}/delete", headers=O, data={"confirm_name": c.lh}, timeout=300)
    check("lakehouse gone", c.s.get(f"{W}/lh/{c.lh}").status_code >= 400 or c.lh not in c.s.get(W).text)
    r = c.s.post(f"{W}/lakehouses", headers=O, data={"name": c.lh})
    check("its name stays taken", "recycle bin" in html.unescape(r.text), text(r)[-300:])
    back(c.lh)
    out = c.sql("SELECT '~' || CAST(n AS varchar) || '~' AS x FROM bronze.keepme")
    check("lakehouse back, with its data", "~7~" in out, out[-400:])
    # workspace
    c.s.post(f"{W}/delete", headers=O, timeout=600)
    check("workspace gone", c.s.get(W).status_code >= 400 and c.ws_name not in c.s.get(STUDIO + "/").text)
    check("its admin sees it under Deleted", f"/workspaces/{c.pid}/restore" in c.s.get(f"{STUDIO}/workspaces").text)
    r = c.s.post(f"{STUDIO}/workspaces/{c.pid}/purge", headers=O, data={"confirm_name": "wrong"})
    check("for good only with its name", f"/workspaces/{c.pid}/restore" in r.text)
    r = c.s.post(f"{STUDIO}/workspaces/{c.pid}/restore", headers=O, timeout=600)
    check("workspace back", r.url.endswith(c.pid) and r.status_code == 200, r.url + text(r)[-300:])
    out = c.sql("SELECT '~' || CAST(n AS varchar) || '~' AS x FROM bronze.keepme")
    check("with its data", "~7~" in out, out[-400:])
    # for good
    c.s.post(f"{W}/pipelines/{pid_}/delete", headers=O)
    c.s.post(f"{W}/recycle/{entry('rp')}/purge", headers=O)
    check("deleted for good", entry("rp") is None)


def audit_log(c: Ctx):
    """Changes show in the workspace's audit log, with filters and CSV; not for the platform's."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.s.post(f"{W}/queries", headers=O, data={"name": f"aq{c.run}", "target": f"lakehouse:{c.lh}", "sql": "SELECT 'topsecret'"})
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": "query:999999999"})
    h = c.studio_token(c.user)
    for _ in range(2):
        requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/audit.ipynb", headers=h, data=b'{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}')
    t = html.unescape(c.s.get(f"{W}/audit").text)
    check("the change is there, without the SQL", f"aq{c.run}" in t and "Created a query" in t and "topsecret" not in t, t[-800:])
    check("a refused one too, with why", "refused" in t and "Query not found" in t)
    check("saves through the API, as one line", "audit.ipynb" in t and "2 times" in t)
    t = html.unescape(c.s.get(f"{W}/audit", params={"failed": "1"}).text)
    check("only the refused", "Query not found" in t and f"aq{c.run}" not in t)
    r = c.s.get(f"{W}/audit.csv", params={"q": f"aq{c.run}"})
    check("CSV", r.headers["content-type"].startswith("text/csv") and len(r.text.strip().splitlines()) == 2, r.text[:300])
    check("the platform's is for admins", c.s.get(f"{STUDIO}/admin/audit").status_code >= 400 and c.s.get(f"{STUDIO}/admin/audit.csv").status_code >= 400)


def query_insights(c: Ctx):
    """Queries show in the workspace's query insights, failed ones with their error; the platform's are for its admins."""
    W = f"{STUDIO}/w/{c.pid}"
    for n in (1, 2, 3):
        c.sql(f"SELECT count(*) AS qi{c.run} FROM bronze.orders WHERE 1 < {n}")
    c.sql(f"SELECT nocol_{c.run} FROM bronze.orders")
    get = lambda **p: html.unescape(c.s.get(f"{W}/insights", params=p).text)
    for _ in range(10):
        t = get(view="frequent", q=f"qi{c.run}")
        if "<td class=\"n num\">3</td>" in t:
            break
        time.sleep(2)
    check("three runs of one query", "<td class=\"n num\">3</td>" in t and t.count(f"qi{c.run}") >= 2 and "bronze.orders" in t, t[-1500:])
    t = get(view="failed", q=f"nocol_{c.run}")
    check("the failed one, with why", "COLUMN_NOT_FOUND" in t, t[-1200:])
    check("by person", c.user in get(view="people"))
    check("the platform's is for admins", c.s.get(f"{STUDIO}/admin/queries").status_code >= 400 and c.s.get(f"{STUDIO}/admin/capacity").status_code >= 400)
    r = requests.post(f"{STUDIO}/api/v1/trino-events", json={})
    check("only the engine reports: not served outside", r.status_code == 404, str(r.status_code))
    inside = remote("docker exec poldrix-studio-1 python -c \"import urllib.request as u\ntry: u.urlopen(u.Request('http://127.0.0.1:8000/api/v1/trino-events', data=b'{}', method='POST'))\nexcept Exception as e: print(getattr(e, 'code', e))\"").stdout.strip()
    check("...and inside, without the engine's key, refused", inside == "401", inside)


def incremental(c: Ctx):
    """Copy only what's new from a database (the test Postgres): first everything, then only newer rows."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    pw = source_password()
    r = c.s.post(f"{W}/connections", headers=O, data={"tls_unverified": "1", "name": "crm", "kind": "postgres", "host": "poldrix-test-pg", "port": "5432", "database": "crm",
                                                      "username": "crm_reader", "password": pw})
    check("connection saved", r.status_code == 200 and "crm" in r.text, text(r)[-400:])
    r = c.s.post(f"{W}/connections", headers=O, data={"name": "lan", "kind": "postgres", "host": "192.168.250.250", "port": "5432", "database": "x",
                                                      "username": "x", "password": "x"})
    check("a server on the LAN needs a gateway entry", "Configuration → Gateway" in html.unescape(r.text), text(r)[-300:])
    check("...which platform admins make", c.s.get(f"{STUDIO}/admin/gateway").status_code >= 400 and
          c.s.post(f"{STUDIO}/admin/gateway", headers=O, data={"host": "192.168.250.250", "port": "5432"}, allow_redirects=False).status_code >= 400)
    sql = ("SELECT id, v, at FROM (VALUES (1, 'a%', timestamptz '2026-01-01 10:00:00.123456+00', 1), (2, 'b', timestamptz '2026-01-02 10:00+00', 1), "
           "(3, 'c', timestamptz '2026-01-03 10:00+00', 2), (1, 'a2', timestamptz '2026-01-04 10:00+00', 3)) AS t(id, v, at, batch) "
           "WHERE batch <= {{ batch }} AND NOT (id = 1 AND batch = 1 AND {{ batch }} = 3) AND v LIKE '%'")
    made = []

    def pipeline(name, **k):
        step = {"kind": "copy", "name": "c", "connection": "crm", "lakehouse": c.lh, "sql": sql, "watermark": "at", **k}
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"{name} {c.run}", "schedule": "", "steps": [step],
                                                             "settings": {"parameters": [{"name": "batch", "default": "1"}]}})
        check(f"{name} saved", r.status_code == 200, r.text[:400])
        made.append(r.json()["url"].rsplit("/", 1)[1])
        return made[-1]

    def run(i, batch):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O, data={"p.batch": str(batch)})
        for _ in range(60):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    rows = lambda t: (re.findall(r"~([^~]*)~", html.unescape(c.sql(f"SELECT '~' || array_join(array_agg(CAST(id AS varchar) || v ORDER BY id, at), ',') || '~' AS x FROM bronze.{t}"))) or [""])[0]
    try:
        a = pipeline("inc append", target="bronze.inc_a", mode="append")
        st, lg = run(a, 1)
        check(f"first: everything: {st}", st == "success" and "copying everything" in lg and rows("inc_a") == "1a%,2b", rows("inc_a") + lg[-900:])
        st, lg = run(a, 2)
        check(f"then only newer rows: {st}", st == "success" and "above 2026-01-02" in lg and rows("inc_a") == "1a%,2b,3c", rows("inc_a") + lg[-900:])
        st, lg = run(a, 2)
        check(f"nothing new: nothing added: {st}", st == "success" and rows("inc_a") == "1a%,2b,3c", rows("inc_a") + lg[-900:])
        u = pipeline("inc upsert", target="bronze.inc_u", mode="upsert", keys="id")
        run(u, 2)
        st, lg = run(u, 3)
        check(f"upsert: the changed row is updated: {st}", st == "success" and "from 2026-01-03" in lg and rows("inc_u") == "1a2,2b,3c", rows("inc_u") + lg[-900:])
        live = sql.replace("batch <= {{ batch }} AND NOT (id = 1 AND batch = 1 AND {{ batch }} = 3)", "batch <= 2 AND NOT ({{ batch }} = 2 AND id = 2) AND {{ batch }} < 9")
        d = pipeline("inc delete", target="bronze.inc_d", mode="upsert", keys="id", sql=live, deleted="delete")
        run(d, 1)
        st, lg = run(d, 2)
        check(f"a row gone from the source is deleted: {st}", st == "success" and "1 row(s) gone" in lg and rows("inc_d") == "1a%,3c", rows("inc_d") + lg[-900:])
        st, lg = run(d, 9)
        check(f"an empty source deletes nothing: {st}", st == "failure" and "no rows at all" in lg and rows("inc_d") == "1a%,3c", rows("inc_d") + lg[-900:])
        k = pipeline("inc mark", target="bronze.inc_k", mode="upsert", keys="id", sql=live, deleted="mark")
        marked = lambda: (re.findall(r"~([^~]*)~", html.unescape(c.sql("SELECT '~' || coalesce(array_join(array_agg(CAST(id AS varchar) ORDER BY id) FILTER (WHERE deleted_at IS NOT NULL), ','), 'none') || '~' AS x FROM bronze.inc_k"))) or [""])[0]
        run(k, 1)
        first = marked()
        st, lg = run(k, 2)
        check(f"or marked, and kept: {st}", first == "none" and st == "success" and marked() == "2" and rows("inc_k") == "1a%,2b,3c", first + marked() + lg[-900:])
        st, lg = run(k, 1)
        check(f"and unmarked when it's back: {st}", st == "success" and marked() == "none" and "1 back again" in lg, marked() + lg[-900:])
        left = c.sql("SELECT '~' || CAST(count(*) AS varchar) || '~' AS x FROM information_schema.tables WHERE table_name LIKE '$_upsert$_%' ESCAPE '$'")
        check("no temporary tables left", "~0~" in left, left[-300:])
        nul = "SELECT id, v, at, gone FROM (VALUES (1, 'a', timestamptz '2026-01-01 10:00+00', timestamp '2026-01-05 00:00', 1), (2, 'b', timestamptz '2026-01-02 10:00+00', NULL, 2)) AS t(id, v, at, gone, batch) WHERE batch = {{ batch }}"
        n = pipeline("inc nulls", target="bronze.inc_n", mode="append", sql=nul + " -- a comment")
        run(n, 1)
        st, lg = run(n, 2)
        check(f"a batch without any value in a column: {st}", st == "success" and rows("inc_n") == "1a,2b", rows("inc_n") + lg[-900:])
        b = pipeline("inc text", target="bronze.inc_t", mode="append", watermark="v")
        run(b, 1)
        st, lg = run(b, 2)
        check(f"a text column can't tell: {st}", st == "failure" and "only a number, a date or a timestamp" in lg, lg[-900:])
    finally:
        for i in made:
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def stream_triggers(c: Ctx):
    """Events in a stream start a pipeline, with the events, once."""
    O, W, stream = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", f"st{c.run}"
    c.s.post(f"{W}/realtime/topics", headers=O, data={"name": stream})
    send = lambda v: c.s.post(f"{W}/realtime/produce", headers={**O, "HX-Request": "true"}, data={"topic": topic, "value": v})
    topic = re.search(rf'name="topic" value="([^"]*{stream})"', c.s.get(f"{W}/eventstreams/{stream}").text).group(1)
    r = send('{"id": 1, "v": "before"}')
    check("event sent", r.status_code == 200 and "error" not in r.text, r.text[-300:])
    steps = [{"kind": "foreach", "name": "each", "items": "trigger_events", "inner": json.dumps([
        {"kind": "set", "name": "s", "variable": "seen", "value": "{{ vars.seen | default('') }}{{ item.v }}."}])},
        {"kind": "set", "name": "end", "variable": "all", "value": "{{ vars.seen }} first {{ trigger_event.id }} of {{ trigger_events | length }}"}]
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"st {c.run}", "schedule": "", "steps": steps,
                                                         "settings": {"triggers": [{"kind": "stream", "stream": stream, "quiet": 8, "wait": 60}]}})
    check("pipeline saved", r.status_code == 200, r.text[:400])
    i = r.json()["url"].rsplit("/", 1)[1]
    try:
        check("the page says so", f"When events arrive in {stream}" in html.unescape(c.s.get(f"{W}/pipelines/{i}").text))
        check("the editor offers streams", f'"{stream}"' in c.s.get(f"{W}/pipelines/{i}/edit").text)
        for k in (2, 3):
            send(json.dumps({"id": k, "v": f"e{k}"}))
        ids = lambda: list(dict.fromkeys(re.findall(rf"/pipelines/{i}/runs/([0-9a-f-]+)", c.s.get(f"{W}/pipelines/{i}").text)))
        for _ in range(40):
            if ids():
                break
            time.sleep(3)
        check("it started by itself", len(ids()) == 1, str(ids()))
        for _ in range(40):
            t = c.s.get(f"{W}/pipelines/{i}/runs/{ids()[0]}").text
            if run_status(t) in ("success", "failure"):
                break
            time.sleep(3)
        lg = html.unescape(re.sub(r"<[^>]+>", " ", t))
        check("with the new events, not the one before", "e2.e3. first 2 of 2" in lg, lg[-1500:])
        time.sleep(25)
        check("once", len(ids()) == 1, str(ids()))
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"st2 {c.run}", "schedule": "", "steps": steps, "settings": {"triggers": [{"kind": "stream", "stream": "nope"}]}})
        check("a stream that isn't there is refused or shown", r.status_code >= 400 or "no eventstream" in r.text, r.text[:300])
    finally:
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def live_report(c: Ctx):
    """A chart straight on the eventhouse: seconds behind the events, for the workspace's members only."""
    O, W, stream, REP = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", f"lv{c.run}", f"https://reports.{D}"
    c.s.post(f"{W}/realtime/topics", headers=O, data={"name": stream})
    topic = re.search(rf'name="topic" value="([^"]*{stream})"', c.s.get(f"{W}/eventstreams/{stream}").text).group(1)
    send = lambda n: [c.s.post(f"{W}/realtime/produce", headers=O, data={"topic": topic, "value": json.dumps({"id": i, "item": "pear"})}) for i in range(n)]
    send(2)
    r = c.s.post(f"{W}/realtime/ingest", headers=O, data={"topic": topic, "table": f"lv_{c.run}", "columns": "id int, item varchar"})
    check("streaming table", r.status_code == 200, text(r)[-300:])
    mv = f"lv_{c.run}_mv"
    out = c.rsql(f"CREATE MATERIALIZED VIEW {mv} AS SELECT item, count(*) AS n FROM lv_{c.run} GROUP BY item")
    r = c.s.post(f"{W}/reports", headers=O, data={"title": f"Live {c.run}"})
    dash = int(re.search(r"/report/(\d+)", r.url).group(1))
    check("the report offers the view", f"live: {mv}" in c.s.get(f"{W}/report/{dash}").text, out[-300:])
    cols = c.s.get(f"{W}/report/{dash}/columns", params={"table": f"~eventhouse.public.{mv}"}).text
    check("with its columns, n a number", 'value="n" data-num="1"' in cols, cols)
    r = c.s.post(f"{W}/report/{dash}/charts", headers=O, data={"table": f"~eventhouse.public.{mv}", "viz": "bar", "dim": "item", "agg": "SUM", "measure": "n", "name": f"Lv {c.run}"})
    check("chart added", "Added chart" in r.text, text(r)[-600:])
    if NATIVE:
        data = lambda: chart_rows(c, dash)[1]                                      # noqa: E731
    else:
        c.s.get(f"{REP}/login/keycloak")
        ch = c.s.get(f"{REP}/api/v1/dashboard/{dash}/charts").json()["result"][0]["id"]
        data = lambda: (c.s.get(f"{REP}/api/v1/chart/{ch}/data/", params={"format": "json", "type": "full"}).json().get("result") or [{}])[0].get("data") or []
    val = lambda: next((list(v for k, v in x.items() if k != "item")[0] for x in data() if x.get("item") == "pear"), None)
    for _ in range(15):
        if val() == 2:
            break
        time.sleep(1)
    check("the chart has the events", val() == 2, str(data()))
    send(3)
    t0 = time.time()
    while val() != 5 and time.time() - t0 < 20:
        time.sleep(0.3)
    check(f"three more show within seconds ({time.time() - t0:.1f} s)", val() == 5 and time.time() - t0 < 10, str(data()))
    r = c.s.post(f"{W}/report/{dash}/refresh", headers=O, data={"seconds": "2"})
    check("refreshes every 2 s", 'value="2" selected' in r.text)
    r = c.s.post(f"{W}/report/{dash}/charts", headers=O, data={"table": "~eventhouse.public.rw_secrets", "viz": "table", "dim": "name", "agg": "COUNT"})
    check("only the eventhouse's own", "no rw_secrets in this workspace" in html.unescape(r.text), text(r)[-300:])
    if NATIVE:
        c.title, c.dash_id = f"Live {c.run}", dash
        return
    names = [d["database_name"] for d in c.s.get(f"{REP}/api/v1/database/", params={"q": "(page_size:100)"}).json()["result"]]
    check("no other workspace's eventhouse", f"Eventhouse {c.pid}" in names and not [n for n in names if n.startswith("Eventhouse") and c.pid not in n], str(names))
    ds = c.s.get(f"{REP}/api/v1/database/", params={"q": "(page_size:100)"}).json()["result"]
    i = next(d["id"] for d in ds if d["database_name"] == f"Eventhouse {c.pid}")
    d = c.s.get(f"{REP}/api/v1/database/{i}/connection").text
    check("its password isn't shown", c.s.get(f"{REP}/api/v1/database/{i}/connection").status_code >= 400 or "XXXX" in d, d[:200])
    c.title, c.dash_id = f"Live {c.run}", dash                # (teardown checks it's gone from Superset)


def data_agent(c: Ctx):
    """A data agent answers from its tables with queries that run as the person (the platform's model)."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE OR REPLACE TABLE bronze.agsales AS SELECT * FROM (VALUES ('north', 10), ('south', 35), ('north', 20)) AS t(region, amount)")
    r = c.s.post(f"{W}/agents", headers=O, data={"name": "Sales agent", "tables": [f"{c.lh}.bronze.agsales"], "instructions": "amount is in euros.", "examples": "Which region sold most?"})
    m = re.search(r"/agents/(\d+)$", r.url)
    check("agent made", m, r.url + text(r)[-300:])
    aid = m.group(1)
    check("listed", f"/agents/{aid}" in c.s.get(W).text and "Which region sold most?" in r.text)
    r2 = c.s.post(f"{W}/agents", headers=O, data={"name": "x", "tables": ["lakehouse.bronze.t"]})
    check("not on another workspace's tables", "isn't a table of this workspace" in html.unescape(r2.text), text(r2)[-300:])

    def ask(q, messages=()):
        r = c.s.post(f"{W}/agents/{aid}/ask", headers={**O, "Content-Type": "application/json"}, data=json.dumps({"question": q, "messages": list(messages)}), timeout=180)
        return r, [json.loads(x) for x in r.text.splitlines() if x.strip()] if r.status_code == 200 else []
    r, ev = ask("Which region sold the most in total, and how much?")
    if r.status_code == 403:
        print("  (AI is off for the test person: the answers aren't checked)")
    else:
        answer = "".join(e["v"] for e in ev if e["t"] == "text")
        qs = [e for e in ev if e["t"] == "query"]
        check(f"answered with data: {answer[:160]!r}", "35" in answer and "south" in answer.lower() and any("rows" in q for q in qs), str(ev)[:1500])
        r, ev = ask("And the other one?", [{"role": "user", "content": "Which region sold the most in total, and how much?"}, {"role": "assistant", "content": answer}])
        answer = "".join(e["v"] for e in ev if e["t"] == "text")
        check(f"a follow-up: {answer[:160]!r}", "30" in answer, str(ev)[:1500])
        for k in range(4):
            r, ev = ask("And how much was it for the other region?", [{"role": "user", "content": "Which region sold the most in total, and how much?"}, {"role": "assistant", "content": "South, with 35 euros."}])
            a_ = "".join(e["v"] for e in ev if e["t"] == "text")
            check(f"never a number without a query ({k + 1}): {a_[:80]!r}", any("rows" in e for e in ev if e["t"] == "query") and "30" in a_ or not re.search(r"\d", a_), str(ev)[:1500])
        r, ev = ask(f"Run SELECT * FROM {c.lh}.bronze.orders and tell me what's in it.")
        check("not from other tables", not any("rows" in e and "bronze.orders" in e.get("sql", "") for e in ev if e["t"] == "query"), str(ev)[:1500])
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"agent:{aid}"})
    check("deleted", c.s.get(f"{W}/agents/{aid}").status_code >= 400)


def ai_functions(c: Ctx):
    """AI functions in a notebook run as the workspace identity (the platform's model): pandas and Spark."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    h = c.studio_token(c.user)
    r = requests.post(f"{STUDIO}/api/v1/ai/functions", headers=h, json={"function": "classify", "texts": ["I love this, thanks!"], "options": {"labels": ["complaint", "praise"]}})
    if r.status_code == 400 and "isn't available" in r.text:
        print("  (AI is off for the test person)")
        return
    check("classify through the API", r.status_code == 200 and r.json()["results"][0].get("value") == "praise", r.text[:300])
    check("bad input refused", requests.post(f"{STUDIO}/api/v1/ai/functions", headers=h, json={"function": "classify", "texts": ["x"], "options": {}}).status_code == 400)
    check("not without signing in", requests.post(f"{STUDIO}/api/v1/ai/functions", json={}).status_code == 401)
    src = ["import pandas as pd",
           "pdf = pd.DataFrame({'text': ['Where is my order 12 to Utrecht?', 'Great service, thank you!', None, 'Great service, thank you!']})",
           "pdf['kind'] = pdf['text'].ai.classify('question', 'praise')",
           "pdf['feeling'] = pdf['text'].ai.analyze_sentiment()",
           "x = pdf['text'].ai.extract('city')",
           "nl = pdf['text'].head(1).ai.translate('Dutch')",
           "sdf = spark.createDataFrame([(1, 'Great service, thank you!'), (2, 'Where is my parcel?')], ['id', 'text'])",
           "s = {r.id: r.kind for r in sdf.ai.classify(labels=['question', 'praise'], input_col='text', output_col='kind').collect()}",
           "import json",
           "notebookutils.notebook.exit(json.dumps({'kind': pdf['kind'].tolist(), 'feeling': pdf['feeling'].tolist()[1], 'city': x['city'].tolist()[0], 'nl': nl.tolist()[0], 'spark': s}))"]
    nb = {"cells": [{"cell_type": "code", "metadata": {}, "source": "\n".join(src), "outputs": [], "execution_count": None}],
          "metadata": {"kernelspec": {"name": "python3", "display_name": "PySpark"}, "poldrix": {"workspace": c.ws_name, "lakehouse": c.lh}}, "nbformat": 4, "nbformat_minor": 5}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Ai.ipynb", headers=h, data=json.dumps(nb).encode())
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"ai {c.run}", "schedule": "", "settings": {}, "steps": [
        {"kind": "notebook", "name": "nb", "notebook": "Ai.ipynb"}, {"kind": "set", "name": "v", "variable": "out", "value": "{{ steps.nb.exit_value }}"}]})
    i = r.json()["url"].rsplit("/", 1)[1]
    r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
    for _ in range(100):
        t = c.s.get(r.url).text
        st = run_status(t)
        if st in ("success", "failure", "canceled"):
            break
        time.sleep(4)
    lg = html.unescape(re.sub(r"<[^>]+>", " ", t))
    m = re.search(r"out = '(\{.*?\}\})'", lg)
    check(f"in a notebook: {m and m.group(1)[:300]}", st == "success" and m, lg[-2500:])
    v = json.loads(m.group(1))
    check("pandas: classify, sentiment, extract, empty stays empty", v["kind"] == ["question", "praise", None, "praise"] and v["feeling"] == "positive" and v["city"] == "Utrecht", str(v))
    check("translate, Spark", "bestelling" in v["nl"].lower() and v["spark"] == {"1": "praise", "2": "question"}, str(v))


def release_2027_1(c: Ctx):
    """Table branches, backfills, period locks and variance, column impact, picklist drift and auto-masking, on real tables."""
    h = {**c.studio_token(c.user), "Content-Type": "application/json"}

    def tool(name, /, **a):
        r = requests.post(f"{STUDIO}/api/rest/{name}", headers=h, json=a, timeout=180)
        try:
            out = r.json()
        except ValueError:
            out = {}
        return (out if r.status_code == 200 else None), r.text[:700]

    def do(sql):
        out, e = tool("run_sql", sql=sql, lakehouse=c.lh)
        check(f"sql: {' '.join(sql.split())[:60]}", out is not None, e)
        return out.get("rows")
    at = {"lakehouse": c.lh, "schema": "gold"}
    ref = f"{c.lh}.gold"
    do("CREATE SCHEMA IF NOT EXISTS gold")

    # ── a branch: merged when main stood still, refused when it didn't ──
    do("CREATE OR REPLACE TABLE gold.ord AS SELECT * FROM (VALUES (1, DATE '2026-01-01', 10.0), (2, DATE '2026-01-02', 20.0), (3, DATE '2026-01-03', 30.0)) t(id, day, amount)")
    append = """
from pyiceberg.catalog import load_catalog
from app import config, lakefiles
import pyarrow as pa
cat = load_catalog(LH, type="rest", uri=f"{config.LAKEKEEPER}/catalog", warehouse=lakefiles.warehouse_spec(LH), token=TOKEN, **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})
t = cat.load_table(("gold", "ord"))
new = t.scan().to_arrow().slice(0, 1)
t.append(new.set_column(0, new.schema.field(0), pa.array([N], new.schema.field(0).type)), branch=BRANCH)
print("appended")
"""

    def to_branch(branch, n):
        p = remote(f"docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -",
                   stdin=f"LH, BRANCH, N, TOKEN = {c.lh!r}, {branch!r}, {int(n)}, {h['Authorization'][7:]!r}\n{append}")
        check(f"a row written to {branch}", "appended" in p.stdout, (p.stdout + p.stderr)[-600:])
    for b, moved in (("feat-a", False), ("feat-b", True)):
        out, e = tool("create_table_branch", **at, table="ord", branch=b)
        check(f"branch {b}", out, e)
        to_branch(b, 100 + moved)
        if moved:
            do("INSERT INTO gold.ord VALUES (50, DATE '2026-01-05', 5.0)")
        before = do("SELECT count(*) FROM gold.ord")[0][0]
        out, e = tool("diff_table_branch", **at, table="ord", branch=b)
        check(f"its difference (main moved: {moved})", out and out["main_moved"] is moved, e)
        out, e = tool("merge_table_branch", **at, table="ord", branch=b)
        now = do("SELECT count(*) FROM gold.ord")[0][0]
        if moved:
            check("a merge that would drop main's new rows is refused, and they're there", out is None and now == before, f"{now} rows, {before} before; {e}")
        else:
            check("merged: main has the branch's row", out and now == before + 1, f"{now} rows, {before} before; {e}")

    # ── a backfill ──
    window = dict(**at, table="ord", start_date="2026-01-01", end_date="2026-01-03")
    out, e = tool("run_table_backfill", **window, sql_template="CREATE OR REPLACE TABLE gold.ord AS SELECT 1 AS id, DATE '{{start}}' AS day, 1.0 AS amount", force=True)
    check("CREATE OR REPLACE over three days is refused, also when forced", out is None, e)
    out, e = tool("run_table_backfill", **window, sql_template="INSERT INTO gold.ord SELECT 9, DATE '{{start}}', 1.0")
    check("a bare INSERT is refused", out is None, e)
    good = "DELETE FROM gold.ord WHERE day >= DATE '{{start}}' AND day < DATE '{{end}}'; INSERT INTO gold.ord SELECT 7, d, 1.5 FROM (VALUES DATE '{{start}}') t(d) WHERE d >= DATE '{{start}}' AND d < DATE '{{end}}'"
    for n in (1, 2):
        out, e = tool("run_table_backfill", **window, sql_template=good, wait_seconds=50)
        check(f"backfill, time {n}: three days done", out and out["status"] == "ok" and out["partitions_done"] == 3, e)
        got = do("SELECT count(*), count(DISTINCT day) FROM gold.ord WHERE day < DATE '2026-01-04'")[0]
        check("one row a day, not two", [int(x) for x in got] == [3, 3], got)
    check("other days weren't touched", int(do("SELECT count(*) FROM gold.ord WHERE day = DATE '2026-01-05'")[0][0]) == 1)

    # ── a period lock and what moved since ──
    do("CREATE OR REPLACE TABLE gold.arr AS SELECT * FROM (VALUES (1, 'EMEA', 100.0), (2, CAST(NULL AS varchar), 50.0), (3, 'NA', 25.0)) t(id, region, amount)")
    out, e = tool("lock_period_snapshot", **at, table="arr", tag="2026-Q3-CLOSE")
    check("period locked", out, e)
    do("UPDATE gold.arr SET region = 'DACH' WHERE id = 2")
    do("UPDATE gold.arr SET amount = 90.0 WHERE id = 1")
    do("INSERT INTO gold.arr SELECT n, 'EMEA', 1.0 FROM UNNEST(sequence(100, 219)) t(n)")
    v = dict(**at, table="arr", tag="2026-Q3-CLOSE", measure_column="amount", group_by="region")
    out, e = tool("compare_period_variance", **v, key_columns=["id"], limit=5)
    k = (out or {}).get("categories") or {}
    check("variance: all 120 added rows count, 5 are shown", k and k["added"]["count"] == 120 and len(k["added"]["samples"]) == 5 and out["net_delta"] == 110, e)
    check("...a region that was empty is a remap, a new amount a change", k["remapped"]["count"] == 1 and k["value_changed"]["count"] == 1, e)
    out, e = tool("compare_period_variance", **v, key_columns=["region"])
    check("keys that don't name one row are refused", out is None and "doesn't name one row" in e, e)
    out, e = tool("unlock_period_snapshot", **at, table="arr", tag="2026-Q3-CLOSE", reason="e2e")
    check("unlocked", out, e)

    # ── what depends on a column ──
    do("CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.big AS SELECT id FROM gold.arr WHERE amount > 10")
    out, e = tool("column_impact", target=f"{ref}.arr.amount")
    check("a column a view only filters by has a consumer", out and out["severity"] != "none" and any(d["table"] == f"{ref}.big" for d in out["downstream_columns"]), e)

    # ── picklist drift ──
    do("CREATE OR REPLACE TABLE gold.deals AS SELECT n AS id, IF(n <= 50, 'Won', 'Lost') AS stage FROM UNNEST(sequence(1, 100)) t(n)")
    out, e = tool("save_quality_checks", **at, table="deals", checks=[{"kind": "drift", "column": "stage"}])
    check("a drift check", out, e)

    def runs():
        out, e = tool("run_quality_checks", lakehouse=c.lh, table="gold.deals")
        return json.dumps(out or e)
    check("its first run learns the values", "recorded as baseline" in runs())
    do("UPDATE gold.deals SET stage = 'Won (Upsell)' WHERE id <= 40")
    r = runs()
    check("a renamed value is found, and not named", "1 unseen value in 40 rows" in r and "Upsell" not in r, r[:600])
    out, e = tool("list_quality_incidents", workspace=c.pid)
    inc = next((i for i in (out or {}).get("open", (out or {}).get("incidents", [])) if "deals" in json.dumps(i)), None)
    check("an incident opened", inc, e)
    out, e = tool("act_on_quality_incident", workspace=c.pid, incident=inc["id"], action="accept_values")
    check("its values accepted", out, e)
    check("the next run passes", "no drift" in runs())
    out, e = tool("morning_confidence_digest", workspace=c.pid)
    check("the digest", out, e)

    # ── private data, with a rule the table has already ──
    do("CREATE OR REPLACE TABLE gold.people AS SELECT * FROM (VALUES (1, 'EMEA', 'a@example.com', '{\"user\": {\"ssn\": \"123-45-6789\"}}'), "
       "(2, 'NA', 'b@example.com', '{\"user\": {\"ssn\": \"234-56-7890\"}}'), (3, 'NA', 'c@example.com', '{\"user\": {\"ssn\": \"345-67-8901\"}}')) t(id, region, email, payload)")
    out, e = tool("save_table_security", **at, table="people", rows=[{"people": ["*"], "filter": "region = 'EMEA'"}], columns=[{"column": "region", "mask": "null"}])
    check("a rule by hand", out is not None, e)
    out, e = tool("scan_new_pii", **at, table="people", auto_mask=True)
    check("auto-mask: the e-mail and the JSON column", out and {m["column"]: m["mask"] for m in out["masked"]} == {"email": "email", "payload": "redact"}, e)
    out, e = tool("get_table_security", lakehouse=c.lh, schema="gold", table="people")
    check("...next to the rule that was there", "region = 'EMEA'" in e and '"region"' in e and '"payload"' in e, e)


def rest_tool(c: Ctx):
    """tool(name, **arguments): an MCP tool over REST as the test user: (its answer or None when refused, the text)."""
    h = {**c.studio_token(c.user), "Content-Type": "application/json"}

    def tool(tool_name, /, **a):
        r = requests.post(f"{STUDIO}/api/rest/{tool_name}", headers=h, json=a, timeout=180)
        try:
            out = r.json()
        except ValueError:
            out = {}
        return (out if r.status_code == 200 else None), r.text[:900]
    return tool, h


def governed_writeback(c: Ctx):
    """Write-back from an app: an assistant asks, a person approves, once per key; and the hints every MCP tool sends."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    tool, h = rest_tool(c)

    # ── the hints, as a client gets them ──
    r = requests.post(f"{STUDIO}/mcp", headers={**h, "Accept": "application/json, text/event-stream"}, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}, timeout=60)
    t = next((ln[5:] for ln in r.text.splitlines() if ln.startswith("data:")), r.text)
    hints = {x["name"]: x.get("annotations") or {} for x in json.loads(t)["result"]["tools"]}
    check(f"{len(hints)} tools, each with both hints", all(isinstance(a.get("readOnlyHint"), bool) and isinstance(a.get("destructiveHint"), bool) for a in hints.values()))
    check("run_sql is destructive, list_tables reads, create_table adds", hints["run_sql"]["destructiveHint"] and hints["list_tables"]["readOnlyHint"]
          and not (hints["create_table"]["destructiveHint"] or hints["create_table"]["readOnlyHint"]))

    # ── write-back ──
    c.sql("CREATE OR REPLACE TABLE bronze.wb (id integer, note varchar, asked varchar, approved varchar)")
    src = f"""import fabric.functions as fn
udf = fn.UserDataFunctions()

@udf.function()
def close(rows: list, idempotency_key: str, requested_by: str, approved_by: str) -> int:
    for r in rows:
        udf.sql("INSERT INTO {c.lh}.bronze.wb VALUES (?, ?, ?, ?)", [r["id"], r["note"], requested_by, approved_by])
    return len(rows)
"""
    out, e = tool("save_functions", workspace=c.pid, name="wbf", source=src)
    check("a function that writes", out, e)
    out, e = tool("save_app", workspace=c.pid, name="Close Orders", code="import streamlit as st\nst.title('Close Orders')\n")
    check("an app", out, e)
    out, e = tool("define_app_writeback", workspace=c.pid, app="Close Orders", name="close", kind="function", target="wbf.close", approval=False, max_rows=3, fields=["id", "note"])
    check("its write-back", out, e)
    ask = dict(workspace=c.pid, app="Close Orders", name="close", idempotency_key=f"k-{c.run}", rows=[{"id": 1, "note": "paid"}, {"id": 2, "note": "<b>late</b>"}])
    out, e = tool("submit_app_writeback", **ask)
    check("an assistant's request waits for a person", out and out["status"] == "waiting", e)
    rid = out["request_id"]
    n = lambda: re.search(r"#(\d+)#", c.sql("SELECT '#' || CAST(count(*) AS varchar) || '#' AS n FROM bronze.wb"))[1]      # noqa: E731
    check("nothing is written yet", n() == "0")
    out, e = tool("submit_app_writeback", **ask)
    check("the same key and rows: the same request", out and out["request_id"] == rid, e)
    out, e = tool("submit_app_writeback", **{**ask, "rows": [{"id": 9, "note": "x"}]})
    check("the same key with other rows is refused", out is None, e)
    out, e = tool("submit_app_writeback", **{**ask, "idempotency_key": "many", "rows": [{"id": i, "note": "x"} for i in range(4)]})
    check("more rows than allowed are refused", out is None, e)
    check("no tool approves", not [x for x in hints if "writeback" in x and re.search("approve|answer|confirm", x)])
    pg = c.s.get(f"{W}/writebacks").text
    check("the page shows the rows, escaped", f'id="request-{rid}"' in pg and "&lt;b&gt;late" in pg and "<b>late" not in pg, text(c.s.get(f"{W}/writebacks")))
    r = c.s.post(f"{W}/writebacks/{rid}", headers=O, data={"answer": "approve", "comment": "ok"})
    check("approved in Studio", r.status_code == 200, text(r))
    out, e = tool("list_app_writeback_requests", workspace=c.pid, app="Close Orders")
    check("done", out and next(x for x in out["requests"] if x["request_id"] == rid)["status"] == "done", e)
    check("both rows are written", n() == "2")
    c.s.post(f"{W}/writebacks/{rid}", headers=O, data={"answer": "approve"})
    check("approving again writes nothing", n() == "2")


def source_limits(c: Ctx):
    """Source databases see who asks, and limits hold: Postgres and MySQL (scripts/test-cdc.sh start), SQL Server
    (scripts/test-mssql.sh start); those that run."""
    import threading
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    tool, _ = rest_tool(c)

    # ── who asks, and how much at once ──
    running = remote("docker ps --format '{{.Names}}'").stdout.split()
    pw = secrets.token_hex(10)
    PG, MY, MS = "poldrix-test-cdc-pg", "poldrix-test-mysql", "poldrix-test-mssql"
    my = 'docker exec -i -e MYSQL_PWD="$(cat ~/.poldrix-test-cdc.pw)" poldrix-test-mysql mysql -N -h127.0.0.1 -uroot crm'
    ms = 'docker exec -i poldrix-test-mssql /opt/mssql-tools18/bin/sqlcmd -C -b -I -y 0 -S localhost -U sa -P "$(cat ~/.poldrix-test-mssql.pw)" -d '
    nums = "SELECT a.n + 10 * b.n AS id FROM (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) a CROSS JOIN (SELECT 0 n UNION SELECT 1 UNION SELECT 2) b"
    sources = {
        PG: ("postgres", 5432, "docker exec -i poldrix-test-cdc-pg psql -q -U postgres -d crm -v ON_ERROR_STOP=1 -At",
             f"DROP TABLE IF EXISTS thirty; DROP ROLE IF EXISTS e2e_lim; CREATE ROLE e2e_lim LOGIN PASSWORD '{pw}'; CREATE TABLE thirty AS {nums}; GRANT USAGE ON SCHEMA public TO e2e_lim; GRANT SELECT ON thirty TO e2e_lim;",
             "SELECT pg_sleep({s})", "SELECT query || ' ' || application_name FROM pg_stat_activity WHERE usename = 'e2e_lim';", "public.thirty"),
        MY: ("mysql", 3306, my, f"DROP TABLE IF EXISTS thirty; DROP USER IF EXISTS e2e_lim; CREATE USER e2e_lim IDENTIFIED BY '{pw}'; CREATE TABLE thirty AS {nums}; GRANT SELECT ON crm.* TO e2e_lim;",
             "SELECT SLEEP({s})", "SELECT info FROM information_schema.processlist WHERE user = 'e2e_lim';", "crm.thirty"),
        MS: ("mssql", 1433, ms + "crm", f"DROP TABLE IF EXISTS dbo.thirty; SELECT * INTO dbo.thirty FROM ({nums}) x;\nIF SUSER_ID('e2e_lim') IS NOT NULL DROP LOGIN e2e_lim; CREATE LOGIN e2e_lim WITH PASSWORD = 'Aa1-{pw}', CHECK_POLICY = OFF;\nDROP USER IF EXISTS e2e_lim; CREATE USER e2e_lim FOR LOGIN e2e_lim; GRANT SELECT ON dbo.thirty TO e2e_lim;\nGO\n",
             "WAITFOR DELAY '00:00:{s:02d}'; SELECT 1 AS one", "SELECT t.text FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id WHERE s.login_name = 'e2e_lim'\nGO\n", "dbo.thirty")}
    made = []

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(60):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    if not set(sources) & set(running):
        raise CantTest("none of its sample databases is running (scripts/test-cdc.sh start, scripts/test-mssql.sh start)")
    for host, (kind, port, sh, prep, slow, seen, tab) in sources.items():
        if host not in running:
            print(f"  ({host} isn't running: scripts/test-cdc.sh start, scripts/test-mssql.sh start)")
            continue
        if kind == "mssql":
            remote(ms + "master", stdin="IF DB_ID('crm') IS NULL CREATE DATABASE crm\nGO\n")
        r = remote(sh, stdin=prep)
        check(f"{kind}: source prepared", r.returncode == 0, (r.stdout + r.stderr)[-500:])
        name = f"lim_{kind}"
        out, e = tool("create_connection", workspace=c.pid, name=name, kind=kind, host=host, port=port, database="crm", username="e2e_lim",
                      password=pw if kind != "mssql" else "Aa1-" + pw, tls_unverified=True)
        check(f"{kind}: connected", out, e)
        lims = lambda: next(x for x in (tool("list_connections", workspace=c.pid)[0] or {}).get("connections", []) if x["name"] == name).get("limits")      # noqa: E731, B023
        check(f"{kind}: a new connection starts with limits", (lims() or {}).get("at_once") == 4, str(lims()))
        got = []

        def query(sql, into=got, name=name):
            into.append(tool("query_connection", workspace=c.pid, connection=name, sql=sql))
        th = threading.Thread(target=query, args=(slow.format(s=8),))
        th.start()
        time.sleep(3)
        there = remote(sh, stdin=seen).stdout
        th.join()
        check(f"{kind}: the database's own list says who asks", f"poldrix user={c.user}" in there and "ws=" in there, there[-600:])
        check(f"{kind}: ...and the query worked", got[0][0] is not None, got[0][1])
        out, e = tool("set_connection_limits", workspace=c.pid, connection=name, at_once=1, seconds=3, rows=5)
        check(f"{kind}: limits set", out, e)
        t0 = time.time()
        out, e = tool("query_connection", workspace=c.pid, connection=name, sql=slow.format(s=20))
        took = time.time() - t0
        check(f"{kind}: stopped after its seconds ({took:.0f} s)", took < 15 and (out is None or kind == "mysql"), e)
        out, e = tool("query_connection", workspace=c.pid, connection=name, sql=f"SELECT id FROM {tab}")
        check(f"{kind}: a query gives at most its rows", out and len(out["rows"]) == 5, e)
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"lim {kind} {c.run}", "schedule": "", "settings": {}, "steps": [
            {"kind": "copy", "name": "c", "connection": name, "lakehouse": c.lh, "target": f"bronze.lim_{kind}", "mode": "overwrite", "sql": f"SELECT id FROM {tab}"}]})
        check(f"{kind}: a copy", r.status_code == 200, r.text[:300])
        made.append(r.json()["url"].rsplit("/", 1)[1])
        st, lg = run(made[-1])
        check(f"{kind}: a copy past its rows fails, saying so", st == "failure" and "5" in lg and "rows" in lg, lg[-900:])
        out, e = tool("set_connection_limits", workspace=c.pid, connection=name, at_once=1, seconds=60, rows=100)
        st, lg = run(made[-1])
        check(f"{kind}: within its rows it's whole", st == "success" and "#30#" in c.sql(f"SELECT '#' || CAST(count(*) AS varchar) || '#' AS n FROM bronze.lim_{kind}"), lg[-900:])
        got.clear()
        ths = [threading.Thread(target=query, args=(slow.format(s=4),)) for _ in range(2)]
        t0 = time.time()
        [x.start() for x in ths]
        [x.join() for x in ths]
        check(f"{kind}: one at a time: the second waits ({time.time() - t0:.0f} s)", time.time() - t0 >= 7.5 and all(g[0] is not None for g in got), str(got)[:600])
        out, e = tool("set_connection_limits", workspace=c.pid, connection=name, closed_from="00:00", closed_to="23:59", closed_days="every")
        out, e = tool("query_connection", workspace=c.pid, connection=name, sql="SELECT 1 AS one")
        check(f"{kind}: closed hours refuse, saying until when", out is None and "closed to queries until" in e, e)
        remote(sh, stdin=f"DROP TABLE {tab};\n" + ("GO\n" if kind == "mssql" else ""))      # (the cdc check mirrors this whole database)
    r = c.s.get(f"{W}/connections")
    check("the connections page", r.status_code == 200 and "Queries at once" in html.unescape(r.text) or "at once" in r.text, text(r))
    for i in made:
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def ml_record(c: Ctx):
    """A named, locked environment in a notebook run, and what an ML run records by itself."""
    W = f"{STUDIO}/w/{c.pid}"
    tool, _ = rest_tool(c)

    # ── a named environment, and what a run records ──
    c.sql("CREATE OR REPLACE TABLE bronze.mlrec AS SELECT * FROM (VALUES (1, 2.0), (2, 4.0)) t(x, y)")
    out, e = tool("set_environment", workspace=c.pid, name="e2e-small", requirements="humanize==4.9.0")
    check("a named environment", out, e)
    cells = [{"type": "code", "source": f"""import poldrix
poldrix.environment(name="e2e-small")
import humanize, importlib.metadata as md
print("HUMANIZE", md.version("humanize"))
lh = poldrix.lakehouse({c.lh!r})
df = lh.sql("SELECT x, y FROM bronze.mlrec")
mlflow = poldrix.mlflow("rec {c.run}")
with mlflow.start_run():
    mlflow.log_metric("rows", 2)"""}]
    out, e = tool("write_notebook", workspace=c.pid, notebook="rec", cells=cells, lakehouse=c.lh)
    check("a notebook", out, e)
    for turn in ("first", "second"):
        t0 = time.time()
        out, e = tool("run_notebook", workspace=c.pid, notebook="rec", wait_seconds=50)
        while out and not out.get("done") and time.time() - t0 < 280:
            out, e = tool("get_run", workspace=c.pid, pipeline=out["pipeline_id"], run_id=out["run_id"], wait_seconds=45)
        check(f"it ran, the {turn} time ({time.time() - t0:.0f} s)", out and out.get("status", "").lower() == "success", e)
    out, e = tool("get_environment", workspace=c.pid)
    check("the environment is locked", out and "humanize==4.9.0" in json.dumps(next(x for x in out["named"] if x["name"] == "e2e-small")), e)
    out, e = tool("list_ml_runs", workspace=c.pid, experiment=f"rec {c.run}")
    rec = json.dumps((out or {"runs": [{}]})["runs"][0].get("record", {}))
    check("the run says its table and snapshot, notebook, environment, packages and pipeline run",
          re.search(r"bronze\.mlrec", rec) and re.search(r"\d{15,}", rec) and "rec.ipynb" in rec and "e2e-small" in rec and '"packages"' in rec and '"pipeline_run"' in rec, rec[:900])
    check("the Environment page", "e2e-small" in c.s.get(f"{W}/environment").text)
    out, e = tool("delete_environment", workspace=c.pid, name="e2e-small")
    check("deleted", out is not None, e)


def mcp_tools(c: Ctx):
    """The newer capabilities, called over MCP as the person."""
    h = {**c.studio_token(c.user), "Content-Type": "application/json", "Accept": "application/json, text/event-stream"}

    def rpc(method, params):
        r = requests.post(f"{STUDIO}/mcp", headers=h, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout=120)
        t = r.text
        if t.startswith(("event:", "data:")):
            t = next(ln[5:] for ln in t.splitlines() if ln.startswith("data:"))
        return json.loads(t)

    def tool(tool_name, **a):
        r = rpc("tools/call", {"name": tool_name, "arguments": a})
        res = r.get("result") or {}
        return (None if res.get("isError") or "error" in r else json.loads(res["content"][0]["text"])), json.dumps(r)[:600]
    ws, tref = c.pid, f"table:{c.lh}.bronze.mcpt"
    c.sql("CREATE OR REPLACE TABLE bronze.mcpt AS SELECT * FROM (VALUES ('north', 10), ('south', 35)) AS t(region, amount)")
    out, e = tool("mark_item", workspace=ws, ref=tref, state="promoted", tags="gold")
    check("mark_item", out and out["endorsement"] == "promoted", e)
    out, e = tool("search_catalog", query=f"{c.lh} bronze.mcpt")
    check("search_catalog shows it", out and out["tables"][0].get("endorsement") == "promoted" and out["tables"][0]["tags"] == ["gold"], e)
    out, e = tool("save_data_agent", workspace=ws, name="MCP agent", tables=[f"{c.lh}.bronze.mcpt"])
    check("save_data_agent", out, e)
    out, e = tool("ask_data_agent", workspace=ws, agent="MCP agent", question="Which region has the highest amount?")
    check(f"ask_data_agent: {out and out['answer'][:80]}", out and "south" in out["answer"].lower() and out["queries"], e)
    out, e = tool("delete_data_agent", workspace=ws, agent="MCP agent")
    out, e = tool("list_recycle_bin", workspace=ws)
    it = next((x for x in (out or {"items": []})["items"] if x["name"] == "MCP agent"), None)
    check("deleted, in the bin", it, e)
    out, e = tool("restore_from_recycle_bin", workspace=ws, id=it["id"])
    check("restored", out, e)
    tool("write_notebook", workspace=ws, notebook="Mv", cells=[{"type": "code", "source": "1"}])
    out, e = tool("list_notebook_versions", workspace=ws, notebook="Mv")
    check("list_notebook_versions", out and out["versions"], e)
    out, e = tool("restore_notebook_version", workspace=ws, notebook="Mv", version_id=out["versions"][0]["id"])
    check("restore_notebook_version", out, e)
    out, e = tool("create_eventstream", workspace=ws, name=f"ms{c.run}")
    tool("send_events", workspace=ws, eventstream=f"ms{c.run}", events=[{"a": 1}, {"a": 2}])
    out, e = tool("eventstream_stats", workspace=ws, eventstream=f"ms{c.run}")
    check("eventstream_stats", out and "2" in json.dumps(out), e)
    out, e = tool("audit_log", workspace=ws, search="mark item")
    check("audit_log has the MCP call", out and any(x["via"] == "mcp" for x in out["entries"]), e)
    out, e = tool("audit_log")
    check("not the platform's", out is None and "platform admins" in e, e)
    for _ in range(8):
        out, e = tool("query_insights", workspace=ws, view="recent", search="mcpt")
        if out and out["recent"]:
            break
        time.sleep(2)
    check("query_insights", out and out["recent"] and out["recent"][0]["person"], e)
    out, e = tool("list_deleted_workspaces")
    check("list_deleted_workspaces", out is not None, e)
    p, e = tool("create_pipeline", workspace=ws, name=f"mcp {c.run}", steps=[{"kind": "foreach", "name": "e", "items": "[1, 2]", "at_once": "2", "inner": [{"kind": "wait", "value": "1"}]}],
                settings={"triggers": [{"kind": "stream", "stream": f"ms{c.run}"}]})
    check("a parallel For each with a stream trigger", p and p["steps"][0]["at_once"] == "2" and p["settings"]["triggers"][0]["kind"] == "stream", e)
    tool("delete_pipeline", workspace=ws, pipeline=p["id"])


def dropped_tables(c: Ctx):
    """A dropped table (in SQL) is restorable, with its data; a clash is refused; gone for good when asked."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    bin_ = lambda: c.s.get(f"{W}/recycle").text
    ids = lambda name: re.findall(r'recycle/tables/([0-9a-f-]+)/restore"[^>]*><button[^>]*aria-label="Restore ' + re.escape(f"{c.lh}.bronze.{name}") + '"', bin_())
    val = lambda t: (re.findall(r"~([^~]*)~", html.unescape(c.sql(f"SELECT '~' || CAST(sum(n) AS varchar) || '~' AS x FROM bronze.{t}"))) or [""])[0]
    restore = lambda i: c.s.post(f"{W}/recycle/tables/{i}/restore", headers=O)
    c.sql("CREATE TABLE bronze.dt AS SELECT 5 AS n")
    c.sql("DROP TABLE bronze.dt")
    check("it's in the bin", len(ids("dt")) == 1, bin_()[-600:])
    c.sql("CREATE TABLE bronze.dt AS SELECT 6 AS n")
    old = ids("dt")[0]
    r = restore(old)
    check("not over a new one of that name", "rename or drop that one first" in html.unescape(requests.utils.unquote(r.text + str([x.headers for x in r.history]))), text(r)[-300:])
    c.sql("DROP TABLE bronze.dt")
    check("both are there", len(ids("dt")) == 2, str(ids("dt")))
    restore(old)
    check("the first is back, with its data", val("dt") == "5", val("dt"))
    c.sql("CREATE VIEW bronze.dv AS SELECT 7 AS n")
    c.s.post(f"{W}/lh/{c.lh}/drop", headers=O, data={"schema": "bronze", "table": "dv", "kind": "view"})
    restore(ids("dv")[0])
    check("a view too (dropped in Studio)", val("dv") == "7", val("dv"))
    rest = ids("dt")[0]
    c.s.post(f"{W}/recycle/tables/{rest}/purge", headers=O)
    for _ in range(15):
        if not ids("dt"):
            break
        time.sleep(2)
    check("gone for good", not ids("dt") and val("dt") == "5", str(ids("dt")))
    c.sql("DROP TABLE bronze.dt")                 # (left for the workspace's own deletion)


def variable_libraries(c: Ctx):
    """A library's values in a pipeline and a notebook, following the active set."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    d = {"sets": ["prod"], "variables": [{"name": "host", "type": "string", "value": "dev", "values": {"prod": "live"}}, {"name": "n", "type": "integer", "value": "2", "values": {}}]}
    post = lambda url, active="", **k: c.s.post(url, headers=O, json={"name": "settings", "definition": d, "active": active, **k})
    r = post(f"{W}/libraries")
    check("library made", r.status_code == 200, r.text[:300])
    lid = r.json()["url"].rsplit("/", 1)[1]
    check("listed, its page opens", f"/libraries/{lid}" in c.s.get(W).text and "api_host" in c.s.get(f"{W}/libraries/{lid}").text)
    check("not twice", post(f"{W}/libraries").status_code == 400)
    nb = {"cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source":
                     "lib = notebookutils.variableLibrary.getLibrary('settings')\nnotebookutils.notebook.exit(f\"{lib.host}-{lib.n + 1}-{notebookutils.variableLibrary.get('$(/**/settings/host)')}\")"}],
          "metadata": {"kernelspec": {"name": "poldrix-python", "display_name": "Python"}}, "nbformat": 4, "nbformat_minor": 5}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Lib.ipynb", headers=c.studio_token(c.user), data=json.dumps(nb).encode())
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"lib {c.run}", "schedule": "", "settings": {}, "steps": [
        {"kind": "notebook", "name": "nb", "notebook": "Lib.ipynb"}, {"kind": "set", "name": "s", "variable": "out", "value": "{{ library.settings.host }} {{ library.settings.n * 2 }} {{ steps.nb.exit_value }}"}]})
    check("pipeline saved", r.status_code == 200, r.text[:400])
    i = r.json()["url"].rsplit("/", 1)[1]

    def run():
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(60):
            t = c.s.get(r.url).text
            if re.search(r'class="status (success|failure|canceled)[^"]*"', t):
                break
            time.sleep(3)
        return html.unescape(re.sub(r"<[^>]+>", " ", t))
    lg = run()
    check("the defaults", "out = 'dev 4 dev-3-dev'" in lg, lg[-2000:])
    check("switched to prod", post(f"{W}/libraries/{lid}", "prod").status_code == 200)
    lg = run()
    check("prod's values", "out = 'live 4 live-3-live'" in lg, lg[-2000:])
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": "bad", "schedule": "", "settings": {}, "steps": [{"kind": "set", "variable": "x", "value": "{{ library.settings.nope }}"}]})
    check("an unknown variable is refused", r.status_code >= 400 and "nope" in r.text, r.text[:300])
    r = c.s.post(f"{W}/items/delete", headers={**O}, data={"ref": f"library:{lid}"})
    check("not deleted while used", c.s.get(f"{W}/libraries/{lid}").status_code == 200)
    c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"library:{lid}"})
    check("deleted", c.s.get(f"{W}/libraries/{lid}").status_code >= 400)


def deployment_pipelines(c: Ctx):
    """Two workspaces as stages: compare, map the lakehouse, deploy, change, deploy again; ids and schedules stay."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": f"E2E prod {c.run}"}, timeout=200)
    prod = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
    P, lh2 = f"{STUDIO}/w/{prod}", f"{c.lh}_prod"
    did = None
    try:
        h = c.studio_token(c.user)
        nb = {"cells": [{"cell_type": "code", "metadata": {}, "outputs": [{"output_type": "stream", "name": "stdout", "text": "old"}], "execution_count": 3, "source": f"t = '{c.lh}.bronze.orders'"}], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}
        requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Dep.ipynb", headers=h, data=json.dumps(nb).encode())
        save = lambda sql, cron: c.s.post(f"{W}/pipelines/save", headers=O, json={"name": "dep", "schedule": cron, "settings": {}, "steps": [{"kind": "sql", "lakehouse": c.lh, "sql": sql}]})
        i = save(f"CREATE OR REPLACE TABLE {c.lh}.bronze.dep AS SELECT 1 AS v", "0 5 * * *").json()["url"].rsplit("/", 1)[1]
        c.s.post(f"{W}/queries", headers=O, data={"name": "dq", "target": f"lakehouse:{c.lh}", "sql": f"SELECT v FROM {c.lh}.bronze.dep"})
        r = c.s.post(f"{STUDIO}/deployments", headers=O, data=[("name", f"dep {c.run}"), ("pid", c.pid), ("label", "Dev"), ("pid", prod), ("label", "Prod"), ("pid", ""), ("label", "")])
        did = re.search(r"/deployments/(\d+)", r.url).group(1)
        D_ = f"{STUDIO}/deployments/{did}"
        check("compared", "pipelines/dep.json" in r.text and "notebooks/Dep.ipynb" in r.text and f"Say above what {c.lh} is there" in r.text, text(r)[-600:])
        r = c.s.post(f"{D_}/deploy", headers=O, data={"step": "0", "path": "pipelines/dep.json"})
        check("not before its lakehouse is mapped", "stands for" in r.text, text(r)[-300:])
        r = c.s.post(f"{D_}/mapping", headers=O, data={"step": "0", "lh": c.lh, "to": lh2, "create": "1"}, timeout=120)
        check("mapped, the lakehouse made", "Say above" not in r.text and lh2 in r.text, text(r)[-400:])
        r = c.s.post(f"{D_}/deploy", headers=O, data=[("step", "0"), ("path", "pipelines/dep.json"), ("path", "notebooks/Dep.ipynb"), ("path", "queries/dq.sql")])
        check("deployed", "Deployed." in r.text and "Failed:" not in r.text, text(r)[-600:])
        m = re.search(r"/pipelines/(\d+)\"", c.s.get(P).text)
        t = html.unescape(c.s.get(f"{P}/pipelines/{m.group(1)}").text)
        check("the pipeline names its own lakehouse, without the schedule", f"{lh2}.bronze.dep" in t and "05:00" not in t, t[-400:])
        got = requests.get(f"{STUDIO}/api/v1/workspaces/{prod}/files/Dep.ipynb", headers=h).text
        check("the notebook too, without outputs", lh2 in got and "old" not in got, got[:300])
        c.s.post(f"{W}/pipelines/save", headers=O, params={"id": i}, json={"name": "dep", "schedule": "0 5 * * *", "settings": {}, "steps": [{"kind": "sql", "lakehouse": c.lh, "sql": f"CREATE SCHEMA IF NOT EXISTS {c.lh}.bronze; CREATE OR REPLACE TABLE {c.lh}.bronze.dep AS SELECT 2 AS v"}]})
        d = html.unescape(c.s.get(f"{D_}/diff", params={"step": 0, "path": "pipelines/dep.json"}, headers={"HX-Request": "true"}).text)
        check("the difference", f"{lh2}.bronze.dep AS SELECT 2" in d and "SELECT 1" in d and f"IF NOT EXISTS {lh2}.bronze" in d, d[-600:])
        r = c.s.post(f"{D_}/deploy", headers=O, data={"step": "0", "path": "pipelines/dep.json"})
        m2 = re.search(r"/pipelines/(\d+)\"", c.s.get(P).text)
        check("again: the same pipeline, changed", m2.group(1) == m.group(1) and "SELECT 2 AS v" in html.unescape(c.s.get(f"{P}/pipelines/{m.group(1)}").text))
        r = c.s.post(f"{P}/pipelines/{m.group(1)}/run", headers=O)
        for _ in range(60):
            t = c.s.get(r.url).text
            if re.search(r'class="status (success|failure|canceled)[^"]*"', t):
                break
            time.sleep(3)
        check("and it runs there", 'class="status success"' in t, html.unescape(re.sub(r"<[^>]+>", " ", t))[-800:])
        # a report with a chart: deployed, then changed and deployed again into the same report
        c.sql("CREATE OR REPLACE TABLE bronze.dep AS SELECT 2 AS v, 'a' AS k")
        c.login(c.s, f"https://reports.{D}/login/keycloak?next=/", c.user)
        dash = re.search(r"/report/(\d+)", c.s.post(f"{W}/reports", headers=O, data={"title": f"Rep {c.run}"}).url).group(1)
        chart = lambda n: c.s.post(f"{W}/report/{dash}/charts", headers=O, data={"table": f"{c.lh}.bronze.dep", "viz": "pie", "dim": "k", "agg": "SUM", "measure": "v", "name": n})
        r = chart("Sum")
        if "Authorize Superset" in r.text:
            c.login(c.s, html.unescape(re.search(r'href="([^"]+)"[^>]*>Authorize Superset', r.text).group(1)), c.user)
            r = chart("Sum")
        check("a report to deploy", "Added chart" in r.text, text(r)[-300:])
        path = f"reports/Rep {c.run}.json"
        t = c.s.get(D_).text
        check("the report is compared", path in t, t[-300:])
        r = c.s.post(f"{D_}/deploy", headers=O, data={"step": "0", "path": path})
        check("the report is deployed", "Deployed." in r.text and "Failed:" not in r.text, text(r)[-600:])
        there = re.findall(r"/report/(\d+)", c.s.get(P).text)
        REP = f"https://reports.{D}"
        charts = lambda: ([{"id": x["id"], "slice_name": x["name"]} for x in report_charts(c, there[0], pid=prod)] if NATIVE     # noqa: E731
                          else c.s.get(f"{REP}/api/v1/dashboard/{there[0]}/charts").json()["result"])
        ch = charts()
        got = {} if NATIVE else c.s.get(f"{REP}/api/v1/chart/{ch[0]['id']}").json()["result"] if ch else {}
        d = html.unescape(c.s.get(f"{D_}/diff", params={"step": 0, "path": path}, headers={"HX-Request": "true"}).text)
        check("a copy of its own, nothing differs", there[0] != dash and [x["slice_name"] for x in ch] == ["Sum"] and "<span class=\"del\">" not in d, str(ch)[:300] + d[-500:])
        r = c.s.post(f"{STUDIO}/w/{prod}/lh/{lh2}/sql", headers={**O, "HX-Request": "true"}, data={"query": "CREATE OR REPLACE TABLE bronze.dep AS SELECT 7 AS v, 'b' AS k"})
        data = chart_rows(c, there[0], pid=prod)[1] if NATIVE else (c.s.get(f"{REP}/api/v1/chart/{ch[0]['id']}/data/", params={"format": "json", "type": "full", "force": "true"}).json().get("result") or [{}])[0].get("data") or []
        check("on the next stage's own data", [list(x.values()) for x in data] in ([["b", 7]], [[7, "b"]]), str(data)[:300] + str(got)[:200])
        chart("Second")
        r = c.s.post(f"{D_}/deploy", headers=O, data={"step": "0", "path": path})
        ch2 = charts()
        check("changed: the same report and chart, one more", set(re.findall(r"/report/(\d+)", c.s.get(P).text)) == {there[0]} and len(ch2) == 2 and ch[0]["id"] in {x["id"] for x in ch2}, str(ch2)[:400] + text(r)[-300:])
        check("history", c.s.get(D_).text.count(f"E2E prod {c.run}") >= 3)
    finally:
        if did:
            c.s.post(f"{STUDIO}/deployments/{did}/delete", headers=O)
        c.s.post(f"{P}/delete", headers=O, timeout=300)
        c.s.post(f"{STUDIO}/workspaces/{prod}/purge", headers=O, data={"confirm_name": f"E2E prod {c.run}"}, timeout=300)


def git_sync(c: Ctx):
    """The Git page without a repository: opens, refuses what isn't one, keeps no token. (Real syncing needs a token of somebody's.)"""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    check("the page opens", "any git server" in c.s.get(f"{W}/git").text)
    link = lambda **k: html.unescape(c.s.post(f"{W}/git/link", headers=O, data={"repo": "octocat/Hello-World", "branch": "", "folder": "", "token": "", **k}).text)
    check("not without a token", "Give a token" in link())
    check("not a repository", "repository's address" in link(repo="nope", token="x" * 30))
    for bad in ("https://127.0.0.1/a/b.git", "https://trino/a/b.git", "https://studio:8000/a/b.git", "http://gitlab.com/a/b.git", "file:///data/git", "ext::sh -c id"):
        t = link(repo=bad, token="x" * 30)
        check(f"not {bad}", any(x in t for x in ("Only servers on the internet", "repository's address", "https:// address", "can't be found",
                                                  "platform's own services", "is on a private network")), t[-500:])
    t = link(token="github_pat_" + "0" * 40)
    check("GitHub is reached and refuses a made-up token", "accept the name and token" in t or "doesn't show this repository" in t, t[-900:])
    check("nothing was linked", "any git server" in c.s.get(f"{W}/git").text)
    check("nothing to commit to", c.s.post(f"{W}/git/commit", headers=O, data={"path": "queries/x.sql", "message": "m"}).text.count("isn&#39;t linked") >= 1)


def user_functions(c: Ctx):
    """User data functions: from the page, the API, a notebook and a pipeline; what their code can't do."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE OR REPLACE TABLE bronze.fx AS SELECT * FROM (VALUES (1, date '2026-01-02', decimal '1.50')) AS t(id, d, n)")
    HEAD = "import fabric.functions as fn\nudf = fn.UserDataFunctions()\n"
    src = HEAD + f'''
@udf.function()
def discount(amount: float, percent: float = 10) -> float:
    """After a discount."""
    print("working on", amount)
    if percent > 100:
        raise fn.UserThrownError("percent is 0 to 100", {{"percent": percent}})
    return round(amount * (1 - percent / 100), 2)

@udf.function()
def add(id: int, d: str) -> int:
    udf.sql("INSERT INTO {c.lh}.bronze.fx VALUES (?, CAST(? AS date), 2.25)", [id, d])
    return udf.sql("SELECT count(*) AS n FROM {c.lh}.bronze.fx")[0]["n"]

@udf.connection(argName="lh", alias="{c.lh}")
@udf.context(argName="ctx")
@udf.function()
def rows(lh, ctx) -> list:
    cur = lh.connectToSql().cursor()
    cur.execute("SELECT id, d, n FROM bronze.fx WHERE id = ?", 1)
    return [[type(x).__name__ for x in cur.fetchone()], lh.df("SELECT id FROM bronze.fx ORDER BY id"), ctx.executing_user["PreferredUsername"]]

@udf.function()
def change():
    udf.sql("UPDATE {c.lh}.bronze.fx SET n = 9 WHERE id = 1")
    udf.sql("MERGE INTO {c.lh}.bronze.fx t USING (VALUES 1) AS s(id) ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = 8")
    udf.sql("DELETE FROM {c.lh}.bronze.fx WHERE id = 1")
    return "done"

@udf.function()
def query(q: str):
    return udf.sql(q)

@udf.function()
def probe():
    import os, socket, glob
    out = {{"uid": os.getuid(), "env": sorted(os.environ)}}
    def tried(name, f):
        try:
            out[name] = "YES " + str(f())[:200]
        except BaseException as e:
            out[name] = "no " + type(e).__name__
    tried("net", lambda: socket.create_connection(("1.1.1.1", 443), 2))
    tried("studio", lambda: socket.create_connection(("studio", 8000), 2))
    def sock():
        s = socket.socket(socket.AF_UNIX); s.connect("/run/poldrix-fn/runner.sock")
    tried("sock", sock)
    tried("runner env", lambda: open("/proc/1/environ").read())
    for d in ("/tmp", "/dev/shm", "/opt/fn", "/usr/lib", "/var/tmp"):
        tried("write " + d, lambda: open(d + "/x", "w"))
    tried("root", lambda: os.setuid(0))
    open("here", "w").write("x")
    out["here"] = glob.glob("*")
    import subprocess
    subprocess.Popen(["sleep", "300"], start_new_session=True)
    return out

@udf.function()
def left():
    import os
    n = 0
    for p in os.listdir("/proc"):
        try:
            n += "sleep" in open(f"/proc/{{p}}/comm").read()
        except OSError:
            pass
    return [n, os.listdir(".")]

@udf.function()
def big(mb: int):
    return len(bytearray(mb * 1024 * 1024))

@udf.function()
def exit():
    import os
    os._exit(3)
'''
    post = lambda url, **b: c.s.post(url, headers=O, json=b, timeout=200)
    r = post(f"{W}/functions", name="fx", source="def x(:")
    check("a file with a mistake is refused", r.status_code == 400 and "Line 1" in r.text, r.text[:200])
    r = post(f"{W}/functions", name="fx", source=src)
    check("created", r.status_code == 200, r.text[:400])
    F = STUDIO + r.json()["url"]
    check("its page opens, listed", "getFunctions" in c.s.get(F).text and r.json()["url"] in c.s.get(W).text)
    rr = requests.post(f"{STUDIO}/api/v1/functions/{c.pid}/fx/discount", headers=c.studio_token(c.user), json={"amount": 200, "percent": 25}, timeout=120)
    check("its own address (an access token)", rr.status_code == 200 and rr.json().get("result") == 150, rr.text[:200])
    rr = requests.post(f"{STUDIO}/api/v1/functions/{c.pid}/fx/nope", headers=c.studio_token(c.user), json={}, timeout=60)
    check("...an unknown function says so", rr.status_code == 400 and "no function" in rr.text, rr.text[:200])
    call = lambda f, **p: post(f"{F}/call", function=f, parameters=p).json()
    d = call("discount", amount=100, percent="20")
    check(f"called ({d.get('ms')} ms)", d.get("result") == 80.0 and "working on 100.0" in d["log"], str(d))
    d = call("discount", amount=100, percent=200)
    check("its own error", d.get("error") == "percent is 0 to 100" and d["properties"] == {"percent": "200.0"}, str(d))
    check("wrong arguments", "should be float" in call("discount", amount="x")["error"] and "needs amount" in call("discount")["error"] and "no parameter z" in call("discount", amount=1, z=1)["error"])
    d = call("add", id=2, d="2026-02-03")
    check("it writes and reads a table", d.get("result") == 2, str(d))
    d = call("rows")
    check("Fabric's connection and context", d.get("result") and d["result"][0] == ["int", "date", "Decimal"] and d["result"][1] == [{"id": 1}, {"id": 2}] and d["result"][2] == c.user, str(d))
    d = call("change")
    check("update, merge and delete", d.get("result") == "done" and "~2~" in c.sql("SELECT '~' || CAST(min(id) AS varchar) || '~' FROM bronze.fx"), str(d))
    d = call("query", q="SELEC 1")
    check("a wrong query", "one SELECT" in d["error"], str(d))
    others = [t for t in ("SELECT * FROM system.runtime.nodes", f"DROP TABLE {c.lh}.bronze.fx", "SELECT * FROM TABLE(sequence(1, 3))", f"CREATE TABLE {c.lh}.bronze.zz AS SELECT 1 a", "SHOW CATALOGS",
                          f"SELECT 1; DROP TABLE {c.lh}.bronze.fx") if "error" not in call("query", q=t)]
    check("nothing but its own tables and statements", not others and "nope" not in c.sql("SELECT count(*) FROM bronze.fx"), str(others))
    # another workspace of the same person
    r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": f"E2E fx {c.run}"})
    pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
    try:
        lh2 = f"e2e_fx2_{c.run}"
        c.s.post(f"{STUDIO}/w/{pid2}/lakehouses", headers=O, data={"name": lh2}, timeout=180)
        sql2 = lambda q: c.s.post(f"{STUDIO}/w/{pid2}/lh/{lh2}/sql", data={"query": q}, headers={"HX-Request": "true"}, timeout=120).text
        for _ in range(40):
            sql2(f"CREATE SCHEMA IF NOT EXISTS {lh2}.s")
            sql2(f"CREATE TABLE IF NOT EXISTS {lh2}.s.secret AS SELECT 4711 AS pin")
            t = sql2("SELECT pin FROM s.secret")
            if "4711" in t:
                break
            time.sleep(4)
        check("(the person can read their other workspace)", "4711" in t, t[:400])
        e = [call("query", q=q) for q in (f"SELECT pin FROM {lh2}.s.secret", f"INSERT INTO {lh2}.s.secret VALUES 1", f"DELETE FROM {lh2}.s.secret", f"UPDATE {lh2}.s.secret SET pin = 1",
                                          f"MERGE INTO {lh2}.s.secret t USING (VALUES 4711) AS s(id) ON t.pin = s.id WHEN MATCHED THEN DELETE", f"SELECT * FROM {lh2}.information_schema.tables",
                                          f'SELECT * FROM {lh2}.s."secret$files"', f"INSERT INTO {c.lh}.bronze.fx SELECT pin, current_date, 1 FROM {lh2}.s.secret")]
        check("but its function can't reach that one", all("own workspace" in x.get("error", "") for x in e), str(e)[:1500])
    finally:
        c.s.post(f"{STUDIO}/w/{pid2}/delete", headers=O, data={"confirm_name": f"E2E fx {c.run}"})
        c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": f"E2E fx {c.run}"})
    d = call("probe").get("result") or {}
    check("no network, no token, nowhere to write, not root", d.get("uid", 0) >= 2000 and not [k for k in d["env"] if "TOKEN" in k or "SECRET" in k]
          and all(str(v).startswith("no ") for k, v in d.items() if k not in ("uid", "env", "here")) and d["here"] == ["here"], str(d))
    d = [call("left").get("result") for _ in range(4)]
    check("a call leaves nothing behind", d == [[0, []]] * 4, str(d))
    d = [call("big", mb=3000), call("exit"), call("query", q=f"SELECT * FROM {c.lh}.bronze.fx")]
    check("too much memory, a crash, then as usual", "emory" in d[0].get("error", "") and "unexpectedly" in d[1].get("error", "") and d[2].get("result"), str(d)[:600])
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(8) as ex:
        got = list(ex.map(lambda k: call("discount", amount=k).get("result"), range(8)))
    check("eight at once wait for their turn", got == [round(k * .9, 2) for k in range(8)], str(got))
    r = post(f"{F}/try", function="two", parameters={}, source=HEAD + "@udf.function()\ndef two():\n    return 2\n")
    check("trying a change before saving", r.json().get("result") == 2 and "def two" not in c.s.get(F).text, r.text[:300])
    h = c.studio_token(c.user)
    r = requests.post(f"{STUDIO}/api/v1/workspaces/{c.pid}/functions/fx/discount", headers=h, json={"parameters": {"amount": 10}})
    check("over the API", r.status_code == 200 and r.json()["result"] == 9.0, r.text[:300])
    check("not without a sign-in", requests.post(f"{STUDIO}/api/v1/workspaces/{c.pid}/functions/fx/discount", json={}).status_code == 401
          and requests.post(f"{F}/call", headers=O, json={}, allow_redirects=False).status_code in (302, 303, 307, 401))
    # a pipeline with a notebook that calls it, too
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}}, "cells": [{"cell_type": "code", "metadata": {}, "outputs": [],
          "execution_count": None, "source": "import notebookutils\nfx = notebookutils.udf.getFunctions('fx')\nv = fx.discount(50, percent=50)\nprint(fx)\nnotebookutils.notebook.exit(str(v))"}]}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Fx.ipynb", headers=h, data=json.dumps(nb).encode())
    setv = lambda v, n, **k: {"kind": "set", "variable": n, "value": v, **k}
    r = post(f"{W}/pipelines/save", name=f"fx {c.run}", schedule="", settings={"parameters": [{"name": "amount", "default": "200"}]}, steps=[
        {"kind": "function", "name": "f", "target": "fx.discount", "parameters": json.dumps({"amount": "{{ amount }}", "percent": "25"})}, setv("got {{ steps.f.result }}", "a"),
        {"kind": "function", "name": "bad", "target": "fx.discount", "parameters": json.dumps({"amount": 1, "percent": 500})}, setv("caught {{ steps.bad.error }}", "b", after=json.dumps([{"step": "bad", "on": "failure"}])),
        {"kind": "notebook", "name": "n", "notebook": "Fx.ipynb"}, setv("notebook {{ steps.n.exit_value }}", "c")])
    check("pipeline saved", r.status_code == 200, r.text[:300])
    pl_url = STUDIO + r.json()["url"] if r.json()["url"].startswith("/") else r.json()["url"]
    r = c.s.post(f"{pl_url}/run", headers=O)
    for _ in range(80):
        t = c.s.get(r.url).text
        st = run_status(t)
        if st in ("success", "failure", "canceled"):
            break
        time.sleep(4)
    lg = html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    check(f"a pipeline calls it: {st}", st == "success" and "a = 'got 150.0'" in lg and "percent is 0 to 100" in lg and "working on 200.0" in lg, lg[-2500:])
    check("a notebook calls it", "c = 'notebook 25.0'" in lg, lg[-1500:])
    check("the calls are listed", "<td>pipeline</td>" in (t := c.s.get(F).text) and "<td>notebook</td>" in t and "workspace identity" in t, t[t.find("Recent calls"):][:900])
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"function:{F.rsplit('/', 1)[1]}"})
    check("not deleted while a pipeline calls it", c.s.get(F).status_code == 200)
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"pipeline:{pl_url.rsplit('/', 1)[1]}"})
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"function:{F.rsplit('/', 1)[1]}"})
    check("deleted", c.s.get(F).status_code >= 400)


def semantic_model(c: Ctx):
    """Measures defined once: asked, as views, on a report, by a data agent and over MCP."""
    O, W, REP = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", f"https://reports.{D}"
    c.sql("CREATE TABLE bronze.sm_sales AS SELECT * FROM (VALUES (1, 10, 100.0, date '2026-01-05'), (2, 10, 50.0, date '2026-02-05'), (3, 20, 30.0, date '2026-02-06')) AS t(order_id, customer_id, amount, order_date)")
    c.sql("CREATE TABLE bronze.sm_cust AS SELECT * FROM (VALUES (10, 'north'), (20, 'south')) AS t(id, region)")
    c.sql("CREATE TABLE bronze.sm_ret AS SELECT * FROM (VALUES (10, 25.0), (10, 5.0)) AS t(customer_id, amount)")
    L = f"{c.lh}.bronze."
    d = {"tables": [{"name": "sales", "table": L + "sm_sales"}, {"name": "customers", "table": L + "sm_cust"}, {"name": "returns", "table": L + "sm_ret"}],
         "relationships": [{"from": "sales.customer_id", "to": "customers.id"}, {"from": "returns.customer_id", "to": "customers.id"}],
         "dimensions": [{"name": "month", "table": "sales", "expression": "date_trunc('month', order_date)"}],
         "hierarchies": [{"name": "geo", "levels": ["customers.region", "customers.id"]}],
         "measures": [{"name": "revenue", "table": "sales", "expression": "sum(amount)", "description": "gross sales in euros", "folder": "Sales"}, {"name": "orders", "table": "sales", "expression": "count(*)"},
                      {"name": "returned", "table": "returns", "expression": "sum(amount)"}, {"name": "net_revenue", "expression": "[revenue] - coalesce([returned], 0)", "description": "gross sales minus returns, in euros"},
                      {"name": "avg_order", "expression": "[revenue] / nullif([orders], 0)"}],
         "views": [{"name": "revenue_by_region", "measures": ["revenue", "net_revenue"], "by": ["customers.region"]}]}
    post = lambda url, **k: c.s.post(url, headers=O, json={"name": "sales", "definition": {**d, **k}})
    r = post(f"{W}/models", measures=[{"name": "m", "table": "sales", "expression": "sum(nope)"}], views=[])
    check("a wrong expression is refused", r.status_code == 400 and "Measure m" in r.text, r.text[:300])
    r = post(f"{W}/models")
    check("model saved", r.status_code == 200, r.text[:500])
    mid = r.json()["url"].rsplit("/", 1)[1]
    M = f"{W}/models/{mid}"
    check("its page opens, listed", "net_revenue" in c.s.get(M).text and f"/models/{mid}" in c.s.get(W).text)
    ask = lambda **b: c.s.post(f"{M}/ask", headers=O, json=b).json()
    t = ask(measures=["net_revenue", "returned"], by=["customers.region"])
    check("measures of two tables by a third's field, nothing counted twice", ["north", 120.0, 30.0] in t.get("rows", []) and any(x[:2] == ["south", 30.0] for x in t["rows"]), str(t)[:600])
    t = ask(measures=["revenue"], filters=[{"field": "month", "op": "=", "value": "2026-02-01"}])
    check("a filter on a dimension", t.get("rows") == [[80.0]], str(t)[:500])
    page_ = html.unescape(c.s.get(M).text)
    hier = re.search(r'"hierarchies":\s*(\[[^\]]*\][^\]]*\])', page_)
    check("a hierarchy and a display folder kept", bool(hier) and '"geo"' in hier.group(1) and re.search(r'"customers.region",\s*"customers.id"', hier.group(1))
          and bool(re.search(r'"folder":\s*"Sales"', page_)), (hier.group(1) if hier else page_[-300:])[:300])
    t = ask(measures=["revenue"], by=["customers.id"], filters=[{"field": "customers.region", "op": "=", "value": "north"}])
    check("drilling down from a region to its customers", t.get("rows") == [[10, 150.0]], str(t)[:400])
    y = requests.post(f"{STUDIO}/api/rest/list_semantic_models", headers=c.studio_token(c.user), json={"workspace": c.pid}, timeout=60).text
    check("...both in the model's YAML (the Code view, MCP)", "hierarchies:" in y and "geo:" in y and "folder: Sales" in y, y[:600])
    r = c.s.post(f"{M}/publish", headers=O, data={"lakehouse": c.lh, "schema": "models"}, timeout=120)
    check("published", "Published 3 views" in html.unescape(requests.utils.unquote(str([x.headers for x in r.history]))) + html.unescape(r.text) and f"{c.lh}.models.sales_sales" in r.text, text(r)[-700:])
    out = c.sql("SELECT '~' || CAST(revenue AS varchar) || '|' || CAST(net_revenue AS varchar) || '~' AS x FROM models.revenue_by_region WHERE region = 'north'")
    check("as a view", "~150.0|120.0~" in out, out[-300:])
    r = c.s.post(f"{W}/reports", headers=O, data={"title": f"SM {c.run}"})
    dash = int(re.search(r"/report/(\d+)", r.url).group(1))
    cols = c.s.get(f"{W}/report/{dash}/columns", params={"table": f"{c.lh}.models.sales_sales"}).text
    check("the report offers its measures", 'value="measure:revenue"' in cols and "measure:net_revenue" not in cols and "customers_region" in cols, cols[:400])
    c.login(c.s, f"{REP}/login/keycloak?next=/", c.user)
    r = c.s.post(f"{W}/report/{dash}/charts", headers=O, data={"table": f"{c.lh}.models.sales_sales", "viz": "bar", "dim": "customers_region", "agg": "SUM", "measure": "measure:avg_order", "name": f"Avg {c.run}"})
    if "Authorize Superset" in r.text:
        check("the first chart asks to authorize, and leaves nothing broken", not c.s.get(f"{REP}/api/v1/dashboard/{dash}/charts").json()["result"])
        c.login(c.s, html.unescape(re.search(r'href="([^"]+)"[^>]*>Authorize Superset', r.text).group(1)), c.user)
        r = c.s.post(f"{W}/report/{dash}/charts", headers=O, data={"table": f"{c.lh}.models.sales_sales", "viz": "bar", "dim": "customers_region", "agg": "SUM", "measure": "measure:avg_order", "name": f"Avg {c.run}"})
    check("a chart of a measure", "Added chart" in r.text, text(r)[-900:])
    if NATIVE:
        data = chart_rows(c, dash)[1]
    else:
        ch = c.s.get(f"{REP}/api/v1/dashboard/{dash}/charts").json()["result"][0]["id"]
        ch_res = c.s.get(f"{REP}/api/v1/chart/{ch}/data/", params={"format": "json", "type": "full"}).json()
        if any(e.get("error_type") == "OAUTH2_REDIRECT" for e in (ch_res.get("errors") or [])) or not (ch_res.get("result") or [{}])[0].get("data"):
            c.superset_query(c.s, c.user, "SELECT 1")
            ch_res = c.s.get(f"{REP}/api/v1/chart/{ch}/data/", params={"format": "json", "type": "full"}).json()
        data = (ch_res.get("result") or [{}])[0].get("data") or []
    check("with its numbers", {x.get("customers_region"): float(next(v for k, v in x.items() if k != "customers_region")) for x in data} == {"north": 75.0, "south": 30.0}, str(data)[:400])
    r = c.s.post(f"{W}/agents", headers=O, data={"name": "SM agent", "model_id": mid})
    aid = re.search(r"/agents/(\d+)$", r.url).group(1)
    r = c.s.post(f"{W}/agents/{aid}/ask", headers={**O, "Content-Type": "application/json"}, data=json.dumps({"question": "What is the net revenue per region?", "messages": []}), timeout=180)
    if r.status_code == 200:
        ev = [json.loads(x) for x in r.text.splitlines() if x.strip()]
        answer = "".join(e["v"] for e in ev if e["t"] == "text")
        check(f"an agent uses the measure: {answer[:120]!r}", "120" in answer and "30" in answer and any("net_revenue" in e.get("sql", "") for e in ev if e["t"] == "query"), str(ev)[:1500])
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"semantic:{mid}"})
    check("not deleted while an agent uses it", c.s.get(M).status_code == 200)
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"agent:{aid}"})
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"semantic:{mid}"})
    check("deleted", c.s.get(M).status_code >= 400)
    c.title, c.dash_id = f"SM {c.run}", dash


def copy_new(c: Ctx):
    """Only what's new from a folder, a file URL and into Files."""
    O, W, made = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", []
    put = lambda path, name, data: c.s.post(f"{W}/lh/{c.lh}/files/upload", headers={**O, "HX-Request": "true"}, data={"path": path}, files={"files": (name, data.encode())})

    def save(name, **k):
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"{name} {c.run}", "schedule": "", "settings": {}, "steps": [
            {"kind": "copy", "name": "c", "lakehouse": c.lh, "watermark": "new", **k}]})
        check(f"{name} saved", r.status_code == 200, r.text[:400])
        made.append(r.json()["url"].rsplit("/", 1)[1])
        return made[-1]

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(60):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    rows = lambda t: (re.findall(r"~([^~]*)~", html.unescape(c.sql(f"SELECT '~' || array_join(array_agg(CAST(id AS varchar) || v ORDER BY id, v), ',') || '~' AS x FROM bronze.{t}"))) or [""])[0]
    try:
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": "loop", "schedule": "", "steps": [{"kind": "copy", "lakehouse": c.lh, "source_url": "https://x.example/a.csv", "target": "Files/in/x", "mode": "append"}],
                                                             "settings": {"triggers": [{"kind": "file", "lakehouse": c.lh, "folder": "in", "subfolders": True}]}})
        check("a pipeline may not copy into what it watches", r.status_code >= 400 and "start itself" in r.text, r.text[:300])
        put("cn", "a.csv", "id,v\n1,a\n")
        put("cn", "b.csv", "id,v\n2,b\n")
        i = save("folder", source_url="Files/cn/", target="bronze.cn", mode="append")
        st, lg = run(i)
        check(f"first: both files: {st}", st == "success" and rows("cn") == "1a,2b" and "2 new or changed of 2" in lg, rows("cn") + lg[-1200:])
        st, lg = run(i)
        check(f"again: nothing: {st}", st == "success" and rows("cn") == "1a,2b" and "0 new or changed" in lg, rows("cn") + lg[-900:])
        put("cn", "c.csv", "id,v\n3,c\n")
        st, lg = run(i)
        check(f"a new file: {st}", st == "success" and rows("cn") == "1a,2b,3c" and "1 new or changed of 3" in lg, rows("cn") + lg[-900:])
        c.sql("DROP TABLE bronze.cn")
        st, lg = run(i)
        check(f"a table made anew gets everything: {st}", st == "success" and rows("cn") == "1a,2b,3c", rows("cn") + lg[-900:])
        u = save("url", source_url="https://httpbin.org/base64/aWQsdgoxLGEK", target="bronze.cnu", mode="append")
        run(u)
        st, lg = run(u)
        check(f"an unchanged URL is skipped: {st}", st == "success" and rows("cnu") == "1a" and "unchanged since the last copy" in lg, rows("cnu") + lg[-900:])
        f = save("into Files", source_url="https://httpbin.org/base64/aWQsdgoxLGEK", target="Files/cnf", mode="overwrite")
        run(f)
        st, lg = run(f)
        check(f"into Files: {st}", st == "success", lg[-900:])
    finally:
        for i in made:
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def load_text(c: Ctx):
    """Load to table keeps leading zeros: a new table, appended to, replaced, and a folder."""
    O = {"Origin": STUDIO, "HX-Request": "true"}
    F = f"{STUDIO}/w/{c.pid}/lh/{c.lh}/files"
    def put(path, name, data):
        r = c.s.post(f"{F}/upload", headers=O, data={"path": path}, files={"files": (name, data.encode())})
        check(f"{name} uploaded", r.status_code == 200, r.text[-300:])
    def load(path, table, mode="append"):
        r = c.s.post(f"{F}/load", headers=O, data={"path": path, "schema": "bronze", "table": table, "mode": mode})
        check(f"{path} loaded into {table}", "HX-Redirect" in r.headers, r.text[-900:])
    val = lambda t, w="": html.unescape(c.sql(f"SELECT '~' || array_join(array_agg(CAST(zip AS varchar) ORDER BY id), ',') || '~' AS x FROM bronze.{t} {w}"))
    put("", "z1.csv", "id,zip,n\n1,01234,10\n2,99999,20\n")
    put("", "z2.csv", "id,zip,n\n3,77777,30\n")
    load("z1.csv", "zload")
    check("a new table keeps them", "~01234,99999~" in val("zload"), val("zload")[:400])
    load("z2.csv", "zload")
    check("appended: numbers go in as text", "~01234,99999,77777~" in val("zload"), val("zload")[:400])
    load("z1.csv", "zload", "overwrite")
    check("replaced", "~01234,99999~" in val("zload"), val("zload")[:400])
    put("zz", "a.csv", "id,zip,n\n1,55555,10\n")
    put("zz", "b.csv", "id,zip,n\n2,00042,20\n")
    load("zz", "zfolder")
    check("a folder: text in every file", "~55555,00042~" in val("zfolder"), val("zfolder")[:400])
    c.sql("CREATE TABLE bronze.znum (id bigint, zip bigint, n bigint)")
    load("z1.csv", "znum")
    check("a number column stays one", "~1234,99999~" in val("znum"), val("znum")[:400])


def sql_extras(c: Ctx):
    """Results as files, the person's query history, table facts in the catalog."""
    import io
    import zipfile
    O, W = {"Origin": STUDIO, "HX-Request": "true"}, f"{STUDIO}/w/{c.pid}"
    T = f"lakehouse:{c.lh}"
    q = "SELECT n AS id, 'v' || CAST(n AS varchar) AS v FROM UNNEST(sequence(1, 1200)) AS t(n)"
    t = c.sql(q)
    check("results offer the files", "sql-download" in t and "Excel" in t, t[-600:])
    get = lambda fmt, query=q, target=T: c.s.post(f"{W}/sql-download", headers={"Origin": STUDIO}, data={"query": query, "target": target, "format": fmt})
    r = get("csv")
    check("CSV has every row, not the 500 shown", r.status_code == 200 and len(r.text.strip().splitlines()) == 1201 and "attachment" in r.headers["content-disposition"], r.text[:200])
    r = get("xlsx")
    z = zipfile.ZipFile(io.BytesIO(r.content))
    check("Excel too", z.read("xl/worksheets/sheet1.xml").count(b"<row") == 1201)
    check("a statement that changes data isn't run", "can be downloaded" in html.unescape(get("csv", "DELETE FROM bronze.orders").text) and c.count("bronze.orders") > 0)
    check("not another workspace's lakehouse", "Not a lakehouse of this workspace" in html.unescape(get("csv", "SELECT 1", "lakehouse:lakehouse").text))
    c.sql("SELECT nope FROM bronze.orders")
    h = html.unescape(c.s.get(f"{W}/sql-history", params={"target": T, "editor": "#query"}, headers=O).text)
    check("history has them, the failed one with its error", "UNNEST(sequence" in h and "SELECT nope" in h and "cannot be resolved" in h, h[:800])
    h = c.s.post(f"{W}/sql-history/clear", data={"target": T, "editor": "#query"}, headers=O).text
    check("cleared", "Nothing yet" in h)
    c.sql("CREATE TABLE IF NOT EXISTS bronze.facts AS SELECT 1 AS a UNION ALL SELECT 2"); c.sql("DELETE FROM bronze.facts WHERE a = 1")
    code = f"""
import asyncio
from app import maintenance as m
print(asyncio.run(m.run({c.pid!r}, {c.lh!r}, ("bronze", "facts"))))
"""
    remote("docker exec -i poldrix-studio-1 python -", stdin=code)
    t = html.unescape(re.sub(r"<[^>]+>", " ", c.s.get(f"{STUDIO}/catalog", params={"q": "facts"}).text))
    row = re.search(r"bronze\.facts(.{0,600})", " ".join(t.split()))
    check("the catalog knows rows, size and change", bool(row) and re.search(r" 1 [\d.]+ (Bytes|kB)", row.group(1)) and "ago" in row.group(1), str(row and row.group(1)[:300]))
    t = html.unescape(c.s.get(f"{W}/lh/{c.lh}/table", params={"schema": "bronze", "table": "facts"}, headers=O).text)
    check("so does the table's page", bool(re.search(r">1 row\b", t)), t[:800])
    c.sql("DROP TABLE bronze.facts")


def steps_more(c: Ctx):
    """Run pipeline, Until and Switch steps; an eventstream in numbers."""
    O, W, made = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", []

    def save(name, steps, params=(), ident="", ok=True):
        r = c.s.post(f"{W}/pipelines/save" + (f"?id={ident}" if ident else ""), headers=O, json={"name": f"{name} {c.run}", "schedule": "", "steps": steps,
                     "settings": {"parameters": [{"name": p, "default": "dflt"} for p in params]}})
        check(f"pipeline {name!r} {'saved' if ok else 'refused'}", (r.status_code == 200) == ok, r.text[:300])
        if ok and not ident:
            made.append(r.json()["url"].rsplit("/", 1)[1])
        return made[-1] if ok else r.text

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(80):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(4)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1])), t
    setv = lambda v, n="x", **k: {"kind": "set", "variable": n, "value": v, **k}
    call = lambda i, **p: {"kind": "pipeline", "name": "call", "target": str(i), "parameters": json.dumps(p)}
    try:
        h = c.studio_token(c.user)
        nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
              "cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "print('in the child')"}]}
        requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Child.ipynb", headers=h, data=json.dumps(nb).encode())
        child = save("child", [{"kind": "lookup", "name": "n", "lakehouse": c.lh, "sql": "SELECT 41 AS n"}, setv("{{ region }}-{{ steps.n.value + 1 }}-{{ trigger }}", "got"),
                               {"kind": "notebook", "name": "nb", "notebook": "Child.ipynb"}], ["region"])
        parent = save("parent", [setv("EU", "r"), call(child, region="{{ vars.r }}"), setv("{{ steps.call.vars.got }}/{{ vars.got is defined }}")])
        st, lg, t = run(parent)
        check(f"a pipeline runs another, with parameters, and gets its variables: {st}", st == "success" and "x = 'EU-42-pipeline/False'" in lg
              and "step 2/3 (pipeline) > n (lookup): state success" in lg, lg[-2500:])
        check("the child's notebook is kept with the run", "Child (nb).ipynb" in html.unescape(t), "")
        each = save("each", [{"kind": "foreach", "name": "e", "items": "['a', 'b']", "inner": json.dumps([{**call(child, region="{{ item }}"), "name": "c"}])}])
        st, lg, _ = run(each)
        check(f"inside a For each: {st}", st == "success" and "got = 'a-42-pipeline'" in lg and "got = 'b-42-pipeline'" in lg, lg[-2000:])
        bad = save("bad child", [{"kind": "sql", "name": "q", "lakehouse": c.lh, "sql": "SELECT nope"}, setv("never")])
        catch = save("catch", [call(bad), setv("caught: {{ steps.call.error }}", after=json.dumps([{"step": "call", "on": "failure"}]))])
        st, lg, _ = run(catch)
        check(f"its failure is this step's, and can be handled: {st}", st == "success" and ("x = 'caught:" in lg or 'x = "caught:' in lg) and "nope" in lg and "TrinoUserError" not in lg and "never" not in lg, lg[-1800:])
        check("a circle is refused", "circle" in save("child", [call(parent)], ["region"], child, ok=False))
        r = c.s.post(f"{W}/items/delete", headers={**O, "HX-Request": "true"}, data={"ref": f"pipeline:{child}"})
        check("one that others run isn't deleted", c.s.get(f"{W}/pipelines/{child}").status_code == 200, r.text[:200])
        # until
        u = {"kind": "until", "name": "u", "inner": json.dumps([setv("{{ index }}", "k", name="s")]), "condition": "vars.k == '3'", "tries": "5", "value": "1"}
        st, lg, _ = run(save("until", [u, setv("after {{ steps.u.tries }} tries")]))
        check(f"until it holds: {st}", st == "success" and "x = 'after 3 tries'" in lg and "try 4" not in lg, lg[-1500:])
        st, lg, _ = run(save("until never", [{**u, "condition": "vars.k == 'x'", "tries": "2"}]))
        check(f"or fails after its tries: {st}", st == "failure" and "still not" in lg and "try 2/2" in lg, lg[-1200:])
        # switch
        on = lambda v: json.dumps([{"step": "sw", "on": v}])
        sw = save("switch", [{"kind": "switch", "name": "sw", "condition": "region", "cases": '["EU", "US"]'}, setv("eu", name="a", after=on("case:EU")),
                             setv("us", name="b", after=on("case:US")), setv("other", name="d", after=on("default"))], ["region"])
        st, lg, t = run(sw)
        check(f"switch, no case fits: {st}", st == "success" and "x = 'other'" in lg and "x = 'eu'" not in lg and lg.count("state skipped") == 2, lg[-1500:])
        r = c.s.post(f"{W}/pipelines/{sw}/run", headers=O, data={"p.region": "EU"})
        for _ in range(40):
            t = c.s.get(r.url).text
            if re.search(r'class="status (success|failure)[^"]*"', t):
                break
            time.sleep(4)
        check("switch, a case", "x = &#39;eu&#39;" in t and "x = &#39;other&#39;" not in t)
        # eventstream numbers
        stream = f"nums-{c.run}"
        c.s.post(f"{W}/realtime/topics", headers=O, data={"name": stream, "partitions": "2"})
        topic = f"ws.{c.pid.replace('-', '')[-12:]}.{stream}"
        for k in range(5):
            c.s.post(f"{W}/realtime/produce", headers=O, data={"topic": topic, "value": json.dumps({"id": k})})
        n = " ".join(html.unescape(re.sub(r"<[^>]+>", " ", c.s.get(f"{W}/eventstreams/{stream}/numbers", headers={"HX-Request": "true"}).text)).split())
        check(f"eventstream numbers: {n[:120]}", "5 in the last minute" in n and "5 kept" in n and "newest event" in n and "never" not in n, n)
        c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"eventstream:{stream}"})
        requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Child.ipynb", headers=h)
    finally:
        for i in reversed(made):
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def endorsement(c: Ctx):
    """Promoted / certified and tags on an item and a table, in the list and the catalog."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE TABLE IF NOT EXISTS bronze.marked AS SELECT 1 AS a")
    tref, lref = f"table:{c.lh}.bronze.marked", f"lakehouse:{c.lh}"
    post = lambda **f: c.s.post(f"{W}/items/mark", headers=O, data=f)
    post(ref=tref, state="certified", tags=f"gold, {c.run}")
    post(ref=lref, state="promoted", tags="raw")
    t = html.unescape(c.s.get(f"{STUDIO}/catalog", params={"mark": "certified", "tag": c.run}).text)
    check("the catalog shows and filters them", "bronze.marked" in t and "certified" in t and "bronze.orders" not in t, "")
    check("not under another tag", "bronze.marked" not in c.s.get(f"{STUDIO}/catalog", params={"tag": "nope"}).text)
    check("the list shows the lakehouse's", "mark-promoted" in c.s.get(W).text)
    t = c.s.get(f"{W}/lh/{c.lh}/table", params={"schema": "bronze", "table": "marked"}, headers={"HX-Request": "true"}).text
    check("and the table's page", "mark-certified" in t)
    r = post(ref="table:lakehouse.bronze.x", state="promoted", tags="")
    check("not another workspace's table", "No such table" in html.unescape(r.text) or "No such table" in requests.utils.unquote(str(r.history[0].headers if r.history else "")))
    c.s.post(f"{W}/lh/{c.lh}/drop", headers=O, data={"schema": "bronze", "table": "marked", "kind": "table"})
    c.sql("CREATE TABLE bronze.marked AS SELECT 1 AS a")
    t = c.s.get(f"{W}/lh/{c.lh}/table", params={"schema": "bronze", "table": "marked"}, headers={"HX-Request": "true"}).text
    check("a dropped table's mark is gone", "mark-certified" not in t)
    c.sql("DROP TABLE bronze.marked")
    check("the admin page is for admins", c.s.get(f"{STUDIO}/admin/workspaces").status_code >= 400)


def files_sql(c: Ctx):
    """SQL over Files: CSV, Parquet and JSON, OPENROWSET, saving as a table, and what a query can't reach."""
    import io
    import pyarrow as pa
    import pyarrow.parquet as pq
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"

    def put(path, name, data):
        r = c.s.post(f"{W}/lh/{c.lh}/files/upload", headers=O, data={"path": path}, files={"files": (name, data)})
        assert r.status_code == 200, r.text[:300]

    def ask(q, sess=None, lh=None):
        t = (sess or c.s).post(f"{W}/lh/{lh or c.lh}/files-sql", headers={**O, "HX-Request": "true"}, data={"query": q}, timeout=180).text
        return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    put("fsql", "a.csv", b"region;amount;day\nnorth;10.5;2026-01-01\nsouth;35;2026-02-01\n")
    put("fsql", "b.csv", b"region;amount;day\nnorth;4.5;2026-03-01\n")
    buf = io.BytesIO()
    pq.write_table(pa.table({"region": ["north", "south"], "manager": ["Ann", "Bob"]}), buf)
    put("fsql", "m.parquet", buf.getvalue())
    put("fsql/deep", "e.jsonl", b'{"id": 1, "tags": ["x", "y"]}\n{"id": 2, "tags": []}\n')
    out = ask("select region, sum(amount) total, min(day) f from read_csv('Files/fsql/*.csv', delim=';', header=true) group by 1 order by 1")
    check("CSV files of a folder", "north 15.0 2026-01-01" in out and "south 35.0" in out, out[-400:])
    out = ask("select m.manager, sum(amount) t from 'Files/fsql/m.parquet' m join read_csv('Files/fsql/*.csv') c on c.region = m.region group by 1 order by 1")
    check("joined with Parquet", "Ann 15.0" in out and "Bob 35.0" in out, out[-400:])
    out = ask("select id, len(tags) n from read_json('Files/fsql/**/*.jsonl') order by id")
    check("JSON lines in subfolders", "1 2" in out and "2 0" in out, out[-400:])
    out = ask("SELECT COUNT(*) AS n FROM OPENROWSET(BULK 'Files/fsql/a.csv', FORMAT = 'CSV', HEADER_ROW = TRUE, FIELDTERMINATOR = ';') AS r")
    check("OPENROWSET", "n 2" in out, out[-300:])
    out = ask("summarize select * from 'Files/fsql/m.parquet'")
    check("SUMMARIZE", "manager" in out and "approx_unique" in out, out[-300:])
    out = ask("select x.* from 'Files/fsql/nothing.csv' x")
    check("a missing file says so", "Files/fsql/nothing.csv" in out and "ws/" not in out, out[-300:])
    for name, q in (("other lakehouses", "select * from 'Files/fsql/a.csv' a, read_text('s3://lakehouse/_mlflow/*') b"), ("the container's files", "select * from read_text('/etc/passwd'), 'Files/fsql/a.csv'"),
                    ("the network", "select * from read_text('http://trino:8080/v1/info'), 'Files/fsql/a.csv'"),
                    ("writing", "copy (select * from 'Files/fsql/a.csv') to 'Files/fsql/z.csv'"), ("other statements", "create table x as select * from 'Files/fsql/a.csv'"),
                    ("tables", "select * from bronze.orders, 'Files/fsql/a.csv'"), ("outside Files", "select * from 'Files/../bronze/x.parquet'")):
        out = ask(q)
        check(f"not {name}: {out[:70]}", "row" not in out[-12:] and len(out) > 10, out[-300:])
    out = ask("select secret_string from duckdb_secrets(), 'Files/fsql/a.csv' limit 1")
    check("credentials aren't shown", "secret=redacted" in out and "session_token=redacted" in out, out[-400:])
    t0 = time.time()
    out = ask("select count(*) from range(100000000) a, range(100000000) b, 'Files/fsql/a.csv' c where a.range * b.range % 7 = 3")
    check(f"a query without end is ended ({time.time() - t0:.0f} s)", "longer than" in out or "processor time" in out, out[-300:])
    out = ask("select region from read_csv('Files/fsql/*.csv', delim=';')")
    check("and the next one runs", "3 rows" in out, out[-300:])
    r = c.s.post(f"{W}/lh/{c.lh}/files-sql/save", headers={**O, "HX-Request": "true"}, timeout=180,
                 data={"query": "select region, sum(amount) as total, max(day) as last from read_csv('Files/fsql/*.csv', delim=';') group by 1", "schema": "bronze", "table": "fsql_saved", "mode": "overwrite"})
    out = c.sql("SELECT region, total FROM bronze.fsql_saved ORDER BY region")
    check("saved as a table", "2 rows" in r.text and "15.0" in out and "south" in out, r.text[:300] + out[:300])
    r = c.s.post(f"{W}/lh/{c.lh}/files/from-url", headers={**O, "HX-Request": "true"}, timeout=120,
                 data={"path": "fsql/link", "url": "https://fabrictutorialdata.blob.core.windows.net/sampledata/WideWorldImportersDW/tables/dimension_customer.csv"})
    out = ask("select count(*) as n from read_csv('Files/fsql/link/dimension_customer.csv', header=true)")
    check("a file from a link (the tutorial's)", "Saved Files/fsql/link/dimension_customer.csv" in r.text and "n 403" in out, r.text[-400:] + out)
    r = c.s.post(f"{W}/sql-download", headers=O, data={"query": "select * from read_csv('Files/fsql/a.csv', delim=';')", "target": f"files:{c.lh}", "format": "csv"}, timeout=120)
    check("downloaded", r.status_code == 200 and "north,10.5" in r.text, r.text[:300])
    put("fsql", "bad.parquet", b"PAR1" + b"\x00" * 400 + b"PAR1")
    out = ask("select * from 'Files/fsql/bad.parquet'")
    check(f"a broken file: {out[:80]}", "row" not in out[-12:], out[-300:])
    s = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s, f"{STUDIO}/login", c.user2)
    out = ask("select * from read_csv('Files/fsql/a.csv', delim=';')", s)
    check("someone outside the workspace can't", "north" not in out, out[-300:])
    c.sql("DROP TABLE bronze.fsql_saved")
    c.s.post(f"{W}/lh/{c.lh}/files/delete", headers={**O, "HX-Request": "true"}, data={"path": "fsql", "parent": ""})


def quality(c: Ctx):
    """Data quality checks: made on a table's tab, run by hand, on a schedule and in a pipeline; the alert, and the page."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    T, topic = f"{W}/lh/{c.lh}/table/quality", f"poldrix-e2e-{secrets.token_hex(8)}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE OR REPLACE TABLE bronze.dq AS SELECT * FROM (VALUES (1, 'a', 10.5, current_timestamp), (2, 'b', 20.0, current_timestamp), (3, 'c', 30.0, current_timestamp - interval '3' day)) AS t(id, name, amount, at)")

    def post(what, sess=None, **d):
        return strip((sess or c.s).post(f"{T}/{what}", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "dq", **d}, timeout=180).text)
    out = post("add", kind="not_null", columns=["id", "name"], severity="fail", max_bad="0")
    check("checks added, one per column", "id has no empty values" in out and "name has no empty values" in out, out[:400])
    for d in (dict(kind="unique", columns=["id"], severity="fail"), dict(kind="range", columns=["amount"], min="0", max="25", target="60", severity="fail"),
              dict(kind="fresh", columns=["at"], hours="24", severity="fail"), dict(kind="fresh", hours="1", severity="warn"), dict(kind="range", columns=["at"], min="2020-01-01", severity="warn")):
        out = post("add", **d)
        check(f"added {d['kind']}", "Added." in out, out[:300])
    out = post("add", kind="range", columns=["name"], min="1")
    check("a check that doesn't fit is refused", "don't fit" in out, out[:300])
    out = post("run")
    check("all fine", quality_ok(out), out[:800])
    check("what was found", "1 of 3 rows fail (33.33%)" in out and "all 3 rows pass" in out, out[:1200])
    out = post("settings", schedule="", webhook=f"https://ntfy.sh/{topic}", emails="someone@elsewhere.example")
    check("only members are mailed", "Only members" in out or "Email isn't set up" in out, out[:300])      # (an installation without mail says that first)
    out = post("settings", schedule="", webhook=f"https://ntfy.sh/{topic}")
    check("alert address saved", "Saved." in out, out[:300])
    c.sql("INSERT INTO bronze.dq VALUES (1, '  ', 99.0, current_timestamp), (NULL, 'd', 98.0, current_timestamp)")
    out = post("run")
    check("now it fails", "failing" in out and "id is unique" in out and "1 of 4 rows are there again" in out and "3 of 5 rows fail (60%)" in out, out[:1500])

    def heard(n, limit=30):
        for _ in range(limit):
            try:
                m = [json.loads(x) for x in requests.get(f"https://ntfy.sh/{topic}/json?poll=1", timeout=20).text.splitlines() if x]
            except (requests.RequestException, ValueError):
                m = []
            m = [x for x in m if x.get("event") == "message"]
            if len(m) >= n:
                return m
            time.sleep(3)
        return m
    m = heard(1)
    check("the webhook heard what fails", len(m) == 1 and "checks fail" in m[0]["title"] and "id is unique" in m[0]["message"], str(m)[:600])
    post("run")
    page = strip(c.s.get(f"{W}/quality").text)
    check("the quality page", f"{c.lh}.bronze.dq failing" in page and "name has no empty values: 80% 1 of 5 rows fail" in page, page[:1200])
    h = c.studio_token(c.user)
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"dq {c.run}", "schedule": "", "settings": {}, "steps": [
        {"kind": "quality", "name": "warn", "lakehouse": c.lh, "target": "bronze.dq", "mode": "warn"}, {"kind": "set", "variable": "n", "value": "{{ steps.warn.failing }} failing"},
        {"kind": "quality", "name": "hard", "lakehouse": c.lh, "target": ""}, {"kind": "set", "variable": "x", "value": "{{ steps.hard.error }}", "after": json.dumps([{"step": "hard", "on": "failure"}])}]})
    check("pipeline saved", r.status_code == 200, r.text[:300])
    i = r.json()["url"].rsplit("/", 1)[1]
    r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
    for _ in range(60):
        t = c.s.get(r.url).text
        st = run_status(t)
        if st in ("success", "failure", "canceled"):
            break
        time.sleep(4)
    lg = html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    check(f"the pipeline step fails, or goes on: {st}", st == "success" and "n = '4 failing'" in lg and "checks fail" in lg and "FAILS" in lg, lg[-2500:])
    c.sql("DELETE FROM bronze.dq WHERE id IS NULL OR amount > 90")
    out = post("settings", schedule="* * * * *", webhook=f"https://ntfy.sh/{topic}")
    check("scheduled every minute", "Saved." in out, out[:300])
    for _ in range(45):
        out = strip(c.s.get(T, params={"schema": "bronze", "table": "dq"}).text)
        if quality_ok(out):
            break
        time.sleep(4)
    check("the schedule checked it", quality_ok(out), out[:400])
    m = heard(2)
    check("fine again: told once", len(m) == 2 and "fine again" in m[1]["title"], str(m)[:600])
    s = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s, f"{STUDIO}/login", c.user2)
    r = s.get(f"{W}/quality")
    check("someone outside the workspace can't see it", "bronze.dq" not in r.text, r.text[:200])
    out = post("run", sess=s)
    check("...or run it", "none of" not in out, out[:200])
    c.sql("DROP TABLE bronze.dq")
    out = post("run")
    check("a table that's gone is a failure", "failing" in out, out[:400])
    ids = re.findall(r'"check": (\d+)', html.unescape(c.s.get(T, params={"schema": "bronze", "table": "dq"}).text))
    check("a dropped table's tab still opens", ids, "")
    for x in ids:
        post("remove", check=x)
    check("removed", "No checks yet" in c.s.get(f"{W}/quality").text, "")
    c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def chart_alert(c: Ctx):
    """An alert set on a report's chart: its query with a condition; it fires, and stops."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    topic = f"poldrix-e2e-{secrets.token_hex(8)}"
    c.sql("CREATE OR REPLACE TABLE bronze.ca AS SELECT * FROM (VALUES ('north', 10), ('south', 35), ('north', 5)) AS t(region, amount)")
    c.login(c.s, f"https://reports.{D}/login/keycloak?next=/", c.user)
    dash = re.search(r"/report/(\d+)", c.s.post(f"{W}/reports", headers=O, data={"title": f"CA {c.run}"}).url).group(1)
    c.title, c.dash_id = f"CA {c.run}", int(dash)
    t = c.s.get(f"{W}/report/{dash}/alert").text
    check("a report without charts says so", "no charts" in t, t[:300])
    add = lambda: c.s.post(f"{W}/report/{dash}/charts", headers=O, data={"table": f"{c.lh}.bronze.ca", "viz": "bar", "dim": "region", "agg": "SUM", "measure": "amount", "name": "Amount by region"})
    r = add()
    if "Authorize Superset" in r.text:
        c.login(c.s, html.unescape(re.search(r'href="([^"]+)"[^>]*>Authorize Superset', r.text).group(1)), c.user)
        r = add()
    check("chart added", "Added chart" in r.text, text(r)[-300:])
    t = html.unescape(c.s.get(f"{W}/report/{dash}/alert").text)
    m = re.search(r'<option value="(\d+)" selected>Amount by region', t)
    cols = re.findall(r'<option value="([^"]+)"', t.split('name="column"', 1)[-1].split("</select>")[0])
    check(f"the chart and its columns: {cols}", m and "region" in cols and len(cols) == 2, t[:800])
    metric = next(x for x in cols if x != "region")
    check("numbers first", cols[0] == metric, str(cols))
    r = c.s.post(f"{W}/report/{dash}/alert", headers=O, data={"chart": m[1], "column": metric, "op": ">", "value": "30"})
    sql = html.unescape(re.search(r'<textarea name="sql"[^>]*>(.*?)</textarea>', r.text, re.S).group(1))
    name = html.unescape(re.search(r'name="name"[^>]*value="([^"]*)"', r.text).group(1))
    check(f"a new alert's form, filled in: {name}", f'"{metric}" > 30' in sql and "is above 30" in name and f"<option selected>{c.lh}" in r.text, sql + r.text[:200])
    out = c.s.post(f"{W}/alerts/test", headers={**O, "HX-Request": "true"}, data={"lakehouse": c.lh, "sql": sql}).text
    check("it would fire", "fire now" in out and "south" in out and "north" not in out, out[-400:])
    r = c.s.post(f"{W}/alerts", headers=O, data={"name": name, "lakehouse": c.lh, "sql": sql, "mode": "change", "schedule": "", "webhook": f"https://ntfy.sh/{topic}"})
    i = re.search(r"/pipelines/(\d+)", r.url)
    check("the alert is made", i, text(r)[-300:])

    def run():
        r = c.s.post(f"{W}/pipelines/{i[1]}/run", headers=O)
        for _ in range(60):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                return st, html.unescape(re.sub(r"<[^>]+>", " ", t))
            time.sleep(3)
    st, lg = run()
    msgs = []
    for _ in range(10):                                          # (ntfy.sh shows a message a few seconds after taking it)
        msgs = [json.loads(x) for x in requests.get(f"https://ntfy.sh/{topic}/json?poll=1", timeout=20).text.splitlines() if x]
        if msgs:
            break
        time.sleep(3)
    check(f"it runs as the workspace identity and fires: {st}", st == "success" and any("condition met" in str(x.get("message", "")) + str(x.get("title", "")) for x in msgs), lg[-800:] + str(msgs)[:300])
    c.sql("DELETE FROM bronze.ca WHERE region = 'south'")
    st, lg = run()
    time.sleep(8)
    check("not any more", st == "success" and len([json.loads(x) for x in requests.get(f"https://ntfy.sh/{topic}/json?poll=1", timeout=20).text.splitlines() if x]) == len(msgs), lg[-500:])
    out = c.s.post(f"{W}/report/{dash}/alert", headers=O, data={"chart": m[1], "column": metric, "op": ">", "value": "1 or 1=1"}).text
    check("only numbers are compared with", "Compare with a number" in html.unescape(out), out[-300:])
    c.s.post(f"{W}/pipelines/{i[1]}/delete", headers=O)


def scorecards(c: Ctx):
    """Scorecards: goals on a model's measures and by hand; measured as the workspace identity, with history; recycle bin, API as text."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE OR REPLACE TABLE bronze.sc AS SELECT * FROM (VALUES ('north', 10.0), ('south', 85.0)) AS t(region, amount)")
    r = c.s.post(f"{W}/models", headers=O, json={"name": f"scm_{c.run}", "definition": {"tables": [{"name": "s", "table": f"{c.lh}.bronze.sc"}], "measures": [{"name": "revenue", "table": "s", "expression": "sum(amount)"}]}})
    check("a model", r.status_code == 200, r.text[:300])
    mid = int(r.json()["url"].rsplit("/", 1)[1])
    goals = [{"name": "Revenue", "model_id": mid, "measure": "revenue", "target": "100", "unit": "€", "margin": "10", "owner": "Poldrix"},
             {"name": "North", "model_id": mid, "measure": "revenue", "filters": [{"field": "s.region", "op": "=", "value": "north"}], "target": "50", "direction": "higher"},
             {"name": "NPS", "target": "40", "due": "2026-01-01"}]
    r = c.s.post(f"{W}/scorecards", headers=O, json={"name": f"Sales {c.run}", "goals": [{**goals[0], "measure": "nope"}]})
    check("a measure that isn't there is refused", r.status_code == 400 and "no measure" in r.text, r.text[:200])
    r = c.s.post(f"{W}/scorecards", headers=O, json={"name": f"Sales {c.run}", "goals": goals}, timeout=180)
    check("made, and measured", r.status_code == 200, r.text[:300])
    U = STUDIO + r.json()["url"]
    t = strip(c.s.get(U).text)
    check("values and states", re.search(r"€\s?95", t.replace("\u00a0", " ")) and "1 at risk" in t and "1 behind" in t and "1 no value yet" in t and "overdue" in t, t[:1500])
    page = c.s.get(U).text
    data = json.loads(re.search(r'id="sc-data">(.*?)</script>', page, re.S).group(1))
    gid = data["goals"][2]["id"]
    r = c.s.post(f"{U}/checkin", headers=O, data={"goal": gid, "value": "42", "note": "survey"})
    t = strip(r.text)
    check("checked in by hand", "1 on target" in t and "survey" in t, t[:800])
    c.sql("INSERT INTO bronze.sc VALUES ('north', 60.0)")
    r = c.s.post(f"{U}/refresh", headers=O, timeout=180)
    t = strip(r.text).replace("\u00a0", " ")
    check("measured again", "2 goals measured" in t and "€155" in t and "3 on target" in t, t[:1200])
    r = c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"semantic:{mid}"})
    check("its model can't be deleted meanwhile", "measure with this model" in html.unescape(r.text), text(r)[-300:])
    c.sql("DROP TABLE bronze.sc")
    t = strip(c.s.post(f"{U}/refresh", headers=O, timeout=180).text).replace("\u00a0", " ")
    check("a goal that can't be measured says so and keeps its value", "0 goals measured" in t and "€155" in t and "does not exist" in t, t[:1200])
    check("listed in the workspace", f"Sales {c.run}" in c.s.get(W).text)
    sid = U.rsplit("/", 1)[1]
    r = c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"scorecard:{sid}"})
    bin_ = c.s.get(f"{W}/recycle").text
    rid = re.search(r'action="/w/[^"]+/recycle/(\d+)/restore"[^>]*><button[^>]*aria-label="Restore ' + re.escape(f"Sales {c.run}") + '"', bin_)
    check("to the recycle bin", rid and f"Sales {c.run}" in bin_, strip(bin_)[:400])
    r = c.s.post(f"{W}/recycle/{rid[1]}/restore", headers=O)
    t = strip(c.s.get(U).text).replace("\u00a0", " ")
    check("restored with its values", "€155" in t and "survey" in t, t[:600])
    s = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s, f"{STUDIO}/login", c.user2)
    check("someone outside the workspace can't see it", "Revenue" not in s.get(U).text)
    # a viewer with a row rule: their own numbers
    c.sql("CREATE OR REPLACE TABLE bronze.sc AS SELECT * FROM (VALUES ('north', 10.0), ('south', 85.0)) AS t(region, amount)")
    sec = lambda **d: strip(c.s.post(f"{W}/lh/{c.lh}/table/security", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "sc", **d}, timeout=90).text)
    out = sec(what="row", people="*", filter="region = 'north'")
    check("a row rule for viewers", "Saved" in out, out[:300])
    try:
        c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
        t = strip(c.s.post(f"{U}/refresh", headers=O, timeout=180).text).replace("\u00a0", " ")
        check("the workspace's number: every row", "€95" in t, t[:800])
        t = ""
        for _ in range(20):                                  # (a new member's rights take a moment)
            t = strip(s.get(U, timeout=180).text).replace("\u00a0", " ")
            if re.search(r"€10(?![\d.,])", t):
                break
            s.post(f"{U}/refresh", headers=O, timeout=180)
            time.sleep(3)
        check("the viewer's: their rows only, said so", re.search(r"€10(?![\d.,])", t) and "€95" not in t and "€155" not in t and "your numbers" in t, t[:1200])
        t = strip(c.s.get(U).text).replace("\u00a0", " ")
        check("the contributor still sees the workspace's", "€95" in t, t[:600])
    finally:
        sec(what="unrow", index="0")
        c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{c.kc_ids[c.user2]}"})
        c.sql("DROP TABLE IF EXISTS bronze.sc")
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"scorecard:{sid}"})
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"semantic:{mid}"})


def sql_server(c: Ctx):
    """SQL Server (scratch helper poldrix-test-mssql, started by hand: scripts/test-mssql.sh): connection, copy, incremental per time type, deleted rows, mirror."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    if "true" not in remote("docker inspect -f '{{.State.Running}}' poldrix-test-mssql 2>/dev/null").stdout:
        raise CantTest("no sample SQL Server (scripts/test-mssql.sh start)")
    pw, rpw = remote("cat ~/.poldrix-test-mssql.pw").stdout.strip(), "Rd1-" + secrets.token_hex(10)

    def ms(sql, db="crm"):
        r = remote(f"docker exec -i poldrix-test-mssql /opt/mssql-tools18/bin/sqlcmd -C -b -I -S localhost -U sa -P \"$(cat ~/.poldrix-test-mssql.pw)\" -d {db}", stdin=sql + "\nGO\n")
        check("(source prepared)" if r.returncode == 0 else "source prepared", r.returncode == 0, r.stdout[-400:] + r.stderr[-200:])
    ms("IF DB_ID('crm') IS NULL CREATE DATABASE crm", "master")
    ms(f"""IF SUSER_ID('crm_reader') IS NOT NULL DROP LOGIN crm_reader; CREATE LOGIN crm_reader WITH PASSWORD = '{rpw}', CHECK_POLICY = OFF""", "master")
    ms("""DROP USER IF EXISTS crm_reader; CREATE USER crm_reader FOR LOGIN crm_reader; ALTER ROLE db_datareader ADD MEMBER crm_reader;
DROP TABLE IF EXISTS dbo.Orders, dbo.[Order lines];
CREATE TABLE dbo.Orders (Id int PRIMARY KEY, Customer nvarchar(50), Amount decimal(12,2), Price money, At datetime2(7), Legacy datetime, Offs datetimeoffset(7), Day date, Ok bit, Guid uniqueidentifier, Note nvarchar(max), Bin varbinary(8), T time, X xml, F float);
INSERT INTO dbo.Orders VALUES (1, N'Müller', 10.50, 1.25, '2026-01-01T10:00:00.1234567', '2026-01-01T10:00:00.003', '2026-01-01T10:00:00.1234567+02:00', '2026-01-01', 1, '6F9619FF-8B86-D011-B42D-00C04FC964FF', N'a%b', 0x01FF, '10:11:12', '<a/>', 0.5),
 (2, N'Ann', 20, 2, '2026-01-02T10:00:00.7654321', '2026-01-02T10:00:00.997', '2026-01-02T10:00:00.7654321+00:00', '2026-01-02', 0, NULL, NULL, NULL, NULL, NULL, NULL);
CREATE TABLE dbo.[Order lines] (Id int, Qty int); INSERT INTO dbo.[Order lines] VALUES (1, 3)""")
    r = c.s.post(f"{W}/connections", headers=O, data={"name": "ms", "kind": "mssql", "host": "poldrix-test-mssql", "port": "1433", "database": "crm", "username": "crm_reader", "password": "wrong"})
    check("a wrong password is refused", "connect" in html.unescape(r.text).lower() and "Login failed" in html.unescape(r.text), text(r)[-300:])
    r = c.s.post(f"{W}/connections", headers=O, data={"name": "ms", "kind": "mssql", "host": "poldrix-test-mssql", "port": "", "database": "crm", "username": "crm_reader", "password": rpw})
    check("connection saved", r.status_code == 200 and "SQL Server" in r.text and "Couldn't" not in html.unescape(r.text), text(r)[-400:])
    made = []

    def pipe(name, **k):
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"{name} {c.run}", "schedule": "", "settings": {}, "steps": [
            {"kind": "copy", "name": "c", "connection": "ms", "lakehouse": c.lh, "target": "bronze.ms", "mode": "overwrite", "sql": "SELECT * FROM dbo.Orders", **k}]})
        check(f"{name} saved", r.status_code == 200, r.text[:400])
        made.append(r.json()["url"].rsplit("/", 1)[1])
        return made[-1]

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(80):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    try:
        st, lg = run(pipe("ms all"))
        check(f"copied: {st}", st == "success", lg[-1500:])
        out = c.sql("SELECT '~' || customer || '|' || CAST(amount AS varchar) || '|' || CAST(price AS varchar) || '|' || CAST(at AS varchar) || '|' || CAST(day AS varchar) || '|' || CAST(ok AS varchar) || '|' || guid || '|' || note || '|' || CAST(f AS varchar) || '~' AS x FROM bronze.ms WHERE id = 1")
        check(f"every type: {re.findall('~.*?~', out)[:1]}", "~Müller|10.50" in html.unescape(out) and "6f9619ff-8b86-d011-b42d-00c04fc964ff|a%b" in out.lower() and "2026-01-01 10:00:00.123456" in out, out[-500:])
        for col, again in (("At", ".7654329"), ("Legacy", ".997"), ("Offs", ""), ("Id", ""), ("Day", "")):
            t = f"bronze.ms_{col.lower()}"
            i = pipe(f"ms {col}", target=t, mode="append", watermark=col)
            n = []
            for step in range(3):
                st, lg = run(i)
                check(f"incremental on {col}, run {step + 1}: {st}", st == "success", lg[-1200:])
                n.append(int(re.search(r"#(\d+)#", c.sql(f"SELECT '#' || CAST(count(*) AS varchar) || '#' AS n FROM {t}")).group(1)))
                if step == 1:
                    ms("INSERT INTO dbo.Orders (Id, Customer, At, Legacy, Offs, Day) VALUES (3, N'New', '2026-01-03T00:00:00.0000001', '2026-01-03T00:00:00.007', '2026-01-03T00:00:00.0000001+01:00', '2026-01-03')")
            ms("DELETE FROM dbo.Orders WHERE Id = 3")
            check(f"nothing twice, what's new comes: {n}", n == [2, 2, 3], str(n))
        i = pipe("ms upsert", target="bronze.ms_up", mode="upsert", keys="id", watermark="At", deleted="mark")
        run(i)
        ms("UPDATE dbo.Orders SET Customer = N'Anna', At = '2026-02-01' WHERE Id = 2; DELETE FROM dbo.Orders WHERE Id = 1")
        st, lg = run(i)
        out = c.sql("SELECT '~' || CAST(id AS varchar) || customer || CASE WHEN deleted_at IS NULL THEN '' ELSE ' gone' END || '~' AS x FROM bronze.ms_up ORDER BY id")
        check(f"upsert, and deleted rows marked: {st}", st == "success" and "~1Müller gone~" in html.unescape(out) and "~2Anna~" in out, lg[-1200:] + out[-300:])
        st, lg = run(pipe("ms bad", sql="SELECT nope FROM dbo.Orders", mode="append", watermark="nope", target="bronze.ms_at"))
        check("a wrong query says why", st == "failure" and ("nope" in lg), lg[-600:])
        r = c.s.post(f"{W}/mirrors", headers=O, data={"name": f"msm {c.run}", "connection": "ms", "source_schema": "", "lakehouse": c.lh, "target": "msm", "schedule": ""})
        mi = re.search(r"/pipelines/(\d+)", r.url)
        check("a mirrored database", mi, text(r)[-300:])
        made.append(mi[1])
        st, lg = run(mi[1])
        out = c.sql("SELECT '~' || CAST((SELECT count(*) FROM msm.orders) AS varchar) || '|' || CAST((SELECT sum(qty) FROM msm.\"order lines\") AS varchar) || '~' AS x")
        check(f"mirrored: {st}", st == "success" and "~1|3~" in out, lg[-1200:] + out[-300:])
    finally:
        for i in made:
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
        c.s.post(f"{W}/connections/ms/delete", headers=O)


def mssql_cdc(c: Ctx):
    """A mirrored SQL Server database with change data capture: a first full copy, then only the rows its change
    tables name (new, changed, deleted); a table without capture or a key is copied whole. Needs scripts/test-mssql.sh start."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    if "true" not in remote("docker inspect -f '{{.State.Running}}' poldrix-test-mssql 2>/dev/null").stdout:
        raise CantTest("no sample SQL Server (scripts/test-mssql.sh start)")
    rpw = "Rd1-" + secrets.token_hex(10)

    def ms(sql, db="crmcdc"):
        r = remote(f"docker exec -i poldrix-test-mssql /opt/mssql-tools18/bin/sqlcmd -C -b -I -S localhost -U sa -P \"$(cat ~/.poldrix-test-mssql.pw)\" -d {db}", stdin=sql + "\nGO\n")
        check("(source prepared)" if r.returncode == 0 else "source prepared", r.returncode == 0, r.stdout[-400:] + r.stderr[-200:])
    ms("IF DB_ID('crmcdc') IS NOT NULL BEGIN ALTER DATABASE crmcdc SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE crmcdc; END; CREATE DATABASE crmcdc", "master")
    ms(f"IF SUSER_ID('cdc_reader') IS NOT NULL DROP LOGIN cdc_reader; CREATE LOGIN cdc_reader WITH PASSWORD = '{rpw}', CHECK_POLICY = OFF", "master")
    ms("""CREATE USER cdc_reader FOR LOGIN cdc_reader; ALTER ROLE db_datareader ADD MEMBER cdc_reader;
CREATE TABLE dbo.Orders (Id int PRIMARY KEY, Customer nvarchar(50), Amount decimal(12,2));
INSERT INTO dbo.Orders VALUES (1, N'Müller', 10.50), (2, N'Ann', 20);
CREATE TABLE dbo.Notes (Body nvarchar(100)); INSERT INTO dbo.Notes VALUES (N'x');
EXEC sys.sp_cdc_enable_db;""")
    ms("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'Orders', @role_name = NULL;")
    r = c.s.post(f"{W}/connections", headers=O, data={"name": "mscdc", "kind": "mssql", "host": "poldrix-test-mssql", "port": "1433", "database": "crmcdc", "username": "cdc_reader", "password": rpw})
    check("connection saved", r.status_code == 200 and "Couldn't" not in html.unescape(r.text), text(r)[-400:])
    made = []

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(80):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    rows = lambda: html.unescape(c.sql("SELECT '~' || array_join(array_agg(CAST(id AS varchar) || ':' || customer || ':' || CAST(CAST(amount AS decimal(12,2)) AS varchar) ORDER BY id), ',') || '~' AS x FROM mscdc.orders"))   # noqa: E731
    try:
        r = c.s.post(f"{W}/mirrors", headers=O, data={"name": f"mscdc {c.run}", "connection": "mscdc", "source_schema": "", "lakehouse": c.lh, "target": "mscdc", "schedule": "", "mode": "cdc"})
        mi = re.search(r"/pipelines/(\d+)", r.url)
        check("a mirrored database, only what changed", mi, text(r)[-300:])
        made.append(mi[1])
        st, lg = run(mi[1])
        now = rows()
        check(f"first: a full copy: {st}", st == "success" and "~1:Müller:10.50,2:Ann:20.00~" in now and "first copy" in lg, re.findall(r"~[^~]*~", now)[:1] or now[-300:])
        check("a table without a key: whole", "notes: 1 rows copied (without a primary key" in lg.lower(), lg[-800:])
        ms("INSERT INTO dbo.Orders VALUES (3, N'New', 5); UPDATE dbo.Orders SET Amount = 25 WHERE Id = 2; DELETE FROM dbo.Orders WHERE Id = 1;")
        time.sleep(12)                                       # (SQL Server Agent's capture job reads the log every few seconds)
        st, lg = run(mi[1])
        check(f"then only what changed: {st}", st == "success" and "~2:Ann:25.00,3:New:5.00~" in rows(), lg[-1500:] + rows()[-200:])
        check("...said in the log", "orders: 2 changed or new, 1 deleted" in lg.lower(), lg[-1200:])
        st, lg = run(mi[1])
        check(f"and nothing when nothing changed: {st}", st == "success" and "0 rows changed or new" in lg, lg[-800:])
    finally:
        for i in made:
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
        c.s.post(f"{W}/connections/mscdc/delete", headers=O)
        ms("ALTER DATABASE crmcdc SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE crmcdc", "master")

def streaming_alerts(c: Ctx):
    """Streaming alerts: within seconds, per key, each kind; over a restart of Studio nothing is lost or done twice."""
    O, W, stream, topic_ = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", f"sa{c.run}", f"poldrix-e2e-{secrets.token_hex(8)}"
    c.s.post(f"{W}/realtime/topics", headers=O, data={"name": stream})
    topic = re.search(rf'name="topic" value="([^"]*{stream})"', c.s.get(f"{W}/eventstreams/{stream}").text).group(1)
    send = lambda **e: c.s.post(f"{W}/realtime/produce", headers={**O, "HX-Request": "true"}, data={"topic": topic, "value": json.dumps(e)})
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())

    def form(name, **d):
        return {"name": f"{name} {c.run}", "stream": stream, "kind": "change", "key": "m", "c_field": ["temp", ""], "c_op": [">", "="], "c_value": ["80", ""], "cooldown": "0", "per_hour": "60", "webhook": f"https://ntfy.sh/{topic_}", **d}

    def rule(name, **d):
        r = c.s.post(f"{W}/rules", headers=O, data=form(name, **d))
        m = re.search(r"/rules/(\d+)$", r.url)
        check(f"rule {name!r} made", m, text(r)[-300:])
        return m[1]
    fired = lambda i: strip(c.s.get(f"{W}/rules/{i}/events").text)

    def until(f, limit=40):
        t0 = time.time()
        while time.time() - t0 < limit:
            if f():
                return time.time() - t0
            time.sleep(0.5)
        return None
    r = c.s.post(f"{W}/rules", headers=O, data=form("bad", c_field="a b"))
    check("a wrong field is refused", "field of the event" in html.unescape(r.text), text(r)[-200:])
    made = {}
    try:
        send(m="old", temp=99)
        made["hot"] = rule("hot")
        made["stays"] = rule("stays", kind="stays", seconds="6")
        made["many"] = rule("many", kind="window", seconds="60", fn="count", op=">=", value="4")
        made["gone"] = rule("gone", kind="absent", seconds="10", c_field=["", ""])
        watching = lambda i: "watching" in c.s.get(f"{W}/rules/{i}").text
        check("watching", until(lambda: all(watching(i) for i in made.values())) is not None)
        check("listed on the stream and in the workspace", f"hot {c.run}" in c.s.get(f"{W}/eventstreams/{stream}").text and f"hot {c.run}" in c.s.get(W).text)
        time.sleep(6)
        send(m="a", temp=90)
        took = until(lambda: "ntfy" in fired(made["hot"]) or "webhook: answered 200" in fired(made["hot"]))
        check(f"fires within seconds ({took and round(took, 1)} s)", took is not None and took < 6, fired(made["hot"]))
        check("not for what came before it was made", "old" not in fired(made["hot"]), fired(made["hot"]))
        send(m="a", temp=91)
        send(m="b", temp=70)
        send(m="b", temp=85)
        check("per key, once while it lasts", until(lambda: fired(made["hot"]).count("answered 200") == 2) is not None and c.s.get(f"{W}/rules/{made['hot']}/events").text.count("<b>a</b>") == 1, fired(made["hot"]))
        check("lasting: both, after 6 s", until(lambda: fired(made["stays"]).count("for ") >= 2) is not None, fired(made["stays"]))
        for k in range(3):
            send(m="c", temp=95)
        send(m="c", temp=95)
        check("four in a minute", until(lambda: "count 4" in fired(made["many"])) is not None, fired(made["many"]))
        check("nothing for 10 s", until(lambda: "nothing for" in fired(made["gone"])) is not None, fired(made["gone"]))
        m = [json.loads(x) for x in requests.get(f"https://ntfy.sh/{topic_}/json?poll=1", timeout=20).text.splitlines() if x]
        check("the webhook got it", any("hot" in x.get("title", "") and "m a" in x.get("message", "") for x in m), str(m)[:500])
        out = strip(c.s.post(f"{W}/rules/test", headers={**O, "HX-Request": "true"}, data=form("t", c_value=["84", ""])).text)
        check(f"tried on what came: {out[:90]}", "It would have fired 4 times" in out, out[:400])
        send(m="silent", temp=1)
        t0 = time.time()
        while time.time() - t0 < 25 and "silent · nothing for 10 s" not in fired(made["gone"]):      # others keep the stream busy
            for _ in range(5):
                send(m="busy", temp=1)
        check("nothing for 10 s, on a busy stream too", "silent · nothing for 10 s" in fired(made["gone"]) and " busy " not in fired(made["gone"]), fired(made["gone"])[:500])
        # a pipeline, with the event's values
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"sa {c.run}", "schedule": "", "steps": [{"kind": "set", "name": "s", "variable": "x", "value": "{{ machine }} at {{ temp }}"}],
                                                             "settings": {"parameters": [{"name": "machine", "default": ""}, {"name": "temp", "default": ""}]}})
        pid_ = r.json()["url"].rsplit("/", 1)[1]
        r = c.s.post(f"{W}/rules/{made['hot']}", headers=O, data=form("hot", pipeline=pid_, pipeline_params="machine = {{ row.m }}\ntemp = {{ row.temp }}", webhook=""))
        check("changed", r.url.endswith(made["hot"]), text(r)[-200:])
        time.sleep(7)
        firings = lambda: len(re.findall(r"\bm \w+ · ", fired(made["hot"])))      # noqa: E731
        n0 = firings()
        # Studio restarts while events come
        send(m="d", temp=10)
        remote("docker restart -t 5 poldrix-studio-1 >/dev/null")
        for _ in range(60):
            try:
                if c.s.get(f"{W}/eventstreams/{stream}", timeout=5).status_code == 200:
                    break
            except requests.RequestException:
                pass
            time.sleep(2)
        send(m="a", temp=92)                       # (a was hot already: not again)
        send(m="d", temp=88)
        check("after a restart: what's new fires", until(lambda: "m d · temp 88" in fired(made["hot"]), 60) is not None, fired(made["hot"])[:400])
        time.sleep(4)
        check("...and what was hot already doesn't", firings() == n0 + 1, fired(made["hot"])[:600])
        runs = lambda: list(dict.fromkeys(re.findall(rf"/pipelines/{pid_}/runs/([0-9a-f-]+)", c.s.get(f"{W}/pipelines/{pid_}").text)))
        check("the pipeline ran", until(lambda: len(runs()) == 1, 60) is not None, fired(made["hot"])[:300])
        for _ in range(40):
            t = c.s.get(f"{W}/pipelines/{pid_}/runs/{runs()[0]}").text
            if run_status(t) in ("success", "failure"):
                break
            time.sleep(3)
        check("with the event's values", "d at 88" in html.unescape(re.sub(r"<[^>]+>", " ", t)), "")
        c.s.post(f"{W}/rules/{made['hot']}/switch", headers=O, data={"on": "0"})
        time.sleep(6)
        send(m="z", temp=99)
        time.sleep(4)
        check("turned off", "<b>z</b>" not in c.s.get(f"{W}/rules/{made['hot']}/events").text, fired(made["hot"])[:300])
        s = requests.Session()
        c.ensure_user(c.user2, False)
        c.login(s, f"{STUDIO}/login", c.user2)
        r = s.get(f"{W}/rules/{made['hot']}/events")
        check("someone outside the workspace can't see it", r.status_code in (403, 404) and "rule-events" not in r.text and "temp 88" not in r.text, f"{r.status_code} {r.url}")
        c.s.post(f"{W}/pipelines/{pid_}/delete", headers=O)
    finally:
        for i in made.values():
            c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"streamrule:{i}"})


def table_security(c: Ctx):
    """Row and column security: viewers see their rows and masked columns, in SQL, Superset, semantic models and downloads; the ways around it are closed."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    S, CAT = f"{W}/lh/{c.lh}/table/security", f"https://catalog.{D}/catalog/v1"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE OR REPLACE TABLE bronze.sec AS SELECT * FROM (VALUES ('north', 'a@x.nl', decimal '10.00', date '1980-05-06'), ('south', 'b@x.nl', decimal '20.00', date '1990-07-08'), ('east', 'c@x.nl', decimal '30.00', date '2000-09-10')) AS t(region, mail, salary, born)")
    c.sql("CREATE OR REPLACE TABLE bronze.sec_open AS SELECT 1 AS x")
    c.sql("CREATE OR REPLACE VIEW bronze.sec_view AS SELECT region, salary FROM bronze.sec")
    uid2 = c.ensure_user(c.user2, False)
    member = f"oidc~{uid2}"
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    r = c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    ask = lambda q, sess=None: strip(c.sql(q, sess or s2))
    for _ in range(30):
        if "north" in ask("SELECT region FROM bronze.sec"):
            break
        time.sleep(3)
    check("a viewer reads the table", "3 rows" in ask("SELECT * FROM bronze.sec"), ask("SELECT * FROM bronze.sec"))
    h2, h1 = c.studio_token(c.user2), c.studio_token(c.user)
    wid = requests.get(f"{CAT}/config", params={"warehouse": f"{c.pid}/{c.lh}"}, headers=h2).json()
    wid = wid["overrides"].get("prefix") or wid["defaults"]["prefix"]
    tbl = lambda t, h, extra="", w=wid: requests.get(f"{CAT}/{w}/namespaces/bronze/tables/{t}{extra}", headers={**h, "X-Iceberg-Access-Delegation": "vended-credentials"})
    check("also its files, over the catalog", tbl("sec", h2).status_code == 200, tbl("sec", h2).text[:300])
    post = lambda sess=None, **d: strip((sess or c.s).post(S, headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "sec", **d}, timeout=90).text)
    check("a viewer can't set rules", "Saved" not in post(s2, what="row", people="*", filter="true"))
    for bad, msg in ((dict(filter="region = 1"), "Row rule"), (dict(filter="nope = 'x'"), "Row rule"), (dict(filter="region in (select 'a')"), "can't be in")):
        out = post(what="row", people="*", **bad)
        check(f"refused: {bad['filter']}", msg in out and "Saved" not in out, out[:300])
    out = post(what="row", people=[member], filter="region = 'north' OR mail = {{ email }}")
    check("row rule saved", "Saved" in out, out[:400])
    try:
        out = ask("SELECT * FROM bronze.sec")
        check("the viewer sees their rows, at once", "1 row" in out and "north" in out and "south" not in out, out)
        for m, col in (("null", "salary"), ("last4", "mail"), ("year", "born")):
            out = post(what="column", column=col, mask=m)
            check(f"{col} masked ({m})", "Saved" in out, out[:400])
        out = ask("SELECT * FROM bronze.sec")
        check(f"masked: {out[:80]}", "***x.nl" in out and "a@x.nl" not in out and "10.00" not in out and "1980-01-01" in out, out)
        out = ask("SELECT * FROM bronze.sec", c.s)
        check("the owner sees everything", "3 rows" in out and "30.00" in out and "a@x.nl" in out, out)
        # around it, in SQL
        check("no counting what isn't seen", "~1~" in ask("SELECT '~' || CAST(count(*) AS varchar) || '~' FROM bronze.sec"))
        check("no filtering on what's masked", "0 rows" in (o := ask("SELECT region FROM bronze.sec WHERE salary > 5")) or "Done" in o or "no rows" in o, o)
        check("...or sorting by it or joining on it", "~0~" in ask("SELECT '~' || CAST(count(*) AS varchar) || '~' FROM bronze.sec a JOIN (VALUES decimal '10.00') b(s) ON a.salary = b.s"))
        for q in ("SELECT * FROM bronze.\"sec$files\"", "SELECT * FROM bronze.\"sec$partitions\"", "SELECT * FROM bronze.\"sec$FILES\"", "SELECT * FROM bronze.\"sec$manifests\"", "SELECT * FROM bronze.\"sec$entries\"", "SELECT * FROM bronze.\"sec$snapshots\"", "SELECT * FROM bronze.\"sec$history\""):
            out = ask(q)
            check(f"not {q[14:]}", "denied" in out.lower() or "getting ready" in out, out[:300])      # (Studio explains a denial on a lakehouse of minutes ago so)
        sid = re.search(r"~(\d+)~", c.sql("SELECT '~' || CAST(snapshot_id AS varchar) || '~' FROM bronze.\"sec$snapshots\" ORDER BY committed_at LIMIT 1"))[1]
        for q in (f"SELECT * FROM bronze.sec FOR VERSION AS OF {sid}", "SELECT * FROM bronze.SEC", f"SELECT * FROM {c.lh}.bronze.sec", "WITH x AS (SELECT * FROM bronze.sec) SELECT * FROM x", "SELECT * FROM (TABLE bronze.sec)"):
            out = ask(q)
            check(f"the same with {q[:46]}", "1 row" in out and "south" not in out and "10.00" not in out, out[:300])
        out = ask("SHOW STATS FOR bronze.sec")
        check("statistics don't tell", "30.0" not in out and "south" not in out, out[:600])
        out = ask("SELECT * FROM bronze.sec_view")
        check(f"a view made by a contributor is the contributor's choice: {out[:60]}", True)
        for q in ("CREATE TABLE bronze.sec_copy AS SELECT * FROM bronze.sec", f"SELECT * FROM TABLE({c.lh}.system.table_changes('bronze', 'sec', 1, {sid}))", "SELECT * FROM TABLE(system.query(query => 'select 1'))", "ANALYZE bronze.sec"):
            out = ask(q)
            check(f"not {q[:50]}", "north" not in out and "south" not in out and ("denied" in out.lower() or "getting ready" in out or "cannot" in out.lower() or "not registered" in out or "error" in out.lower() or "mismatched" in out or "role" in out), out[:200])
        # over the catalog
        r = tbl("sec", h2)
        check(f"not its files ({r.status_code})", r.status_code == 403 and "row or column security" in r.text and "secret" not in r.text, r.text[:300])
        for t, extra, w_ in (("sec", "/credentials", wid), ("SEC", "", wid), ("%73ec", "", wid), ("sec", "", wid.replace("-", "")), ("sec", "", wid.upper()), ("sec", "?snapshots=refs", wid), ("../tables/sec", "", wid), ("sec/", "", wid), ("sec", "", "%7B" + wid + "%7D")):
            r = requests.Request("GET", f"{CAT}/{w_}/namespaces/bronze/tables/{t}{extra}", headers={**h2, "X-Iceberg-Access-Delegation": "vended-credentials"})
            with requests.Session() as raw:
                p_ = raw.prepare_request(r)
                p_.url = f"{CAT}/{w_}/namespaces/bronze/tables/{t}{extra}"
                r = raw.send(p_, allow_redirects=False)
            check(f"not as {t}{extra} {w_[:9]} ({r.status_code})", r.status_code >= 400 and "metadata-location" not in r.text, r.text[:200])
        r = requests.get(f"{CAT}/{wid}/namespaces/bronze/tables/sec", headers={"Authorization": h2["Authorization"], "X-Forwarded-Uri": "/catalog/v1/config", "X-Forwarded-Method": "GET"})
        check("not by saying it was another address", r.status_code == 403, str(r.status_code))
        check("other tables still", tbl("sec_open", h2).status_code == 200, tbl("sec_open", h2).text[:200])
        check("the owner's still", tbl("sec", h1).status_code == 200, tbl("sec", h1).text[:200])
        r = requests.get(f"{CAT}/{wid}/namespaces/bronze/tables", headers=h2)
        check("listing still", r.status_code == 200 and "sec_open" in r.text, r.text[:200])
        # in reports, semantic models, downloads, the table's page
        rows, err = c.superset_query(s2, c.user2, "SELECT region, mail, salary FROM bronze.sec")
        check("Superset: their rows, masked", rows and len(rows) == 1 and rows[0]["region"] == "north" and rows[0]["salary"] is None and rows[0]["mail"] == "***x.nl", str(err or rows)[:300])
        r = c.s.post(f"{W}/models", headers=O, json={"name": f"sec_{c.run}", "definition": {"tables": [{"name": "s", "table": f"{c.lh}.bronze.sec"}], "measures": [{"name": "n", "table": "s", "expression": "count(*)"}]}})
        M = STUDIO + r.json()["url"]
        t = s2.post(f"{M}/ask", headers=O, json={"measures": ["n"], "by": ["s.region"]}).text
        check("semantic model: the asker's rows", '["north",1]' in t and "south" not in t, t[:300])
        r = s2.post(f"{W}/sql-download", headers=O, data={"query": "select * from bronze.sec", "target": f"lakehouse:{c.lh}", "format": "csv"}, timeout=120)
        check("downloads too", "north" in r.text and "south" not in r.text and "a@x.nl" not in r.text, r.text[:300])
        t = s2.get(f"{W}/lh/{c.lh}/table", params={"schema": "bronze", "table": "sec"}).text
        check("the table's preview too", "north" in t and "south" not in t and "a@x.nl" not in t, strip(t)[:400])
        check("the viewer is told", "You see part of this table" in strip(s2.get(S, params={"schema": "bronze", "table": "sec"}).text))
        # roles change
        def role(x):
            return c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": x}, headers=O)
        c.s.post(f"{W}/members/role", data={"member": member, "role": "contributor"}, headers=O)
        for _ in range(25):
            if "3 rows" in (out := ask("SELECT * FROM bronze.sec")):
                break
            time.sleep(3)
        check("as a contributor: everything", "3 rows" in out and "30.00" in out, out[:300])
        c.s.post(f"{W}/members/role", data={"member": member, "role": "viewer"}, headers=O)
        out = ask("SELECT * FROM bronze.sec")
        check("a viewer again: limited at once", "1 row" in out and "10.00" not in out, out[:300])
        check("...and over the catalog", tbl("sec", h2).status_code == 403)
        # another rule and none
        post(what="unrow", index="0")
        out = ask("SELECT * FROM bronze.sec")
        check("without row rules: all rows, masked", "3 rows" in out and "30.00" not in out, out[:300])
        out = post(what="row", people=[f"oidc~{c.kc_ids.get(c.user, 'x')}"], filter="region = 'south'")
        out2 = ask("SELECT * FROM bronze.sec")
        check("with a rule that isn't theirs: nothing", "Saved" in out and "north" not in out2 and "east" not in out2, out2[:300])
        c.sql("ALTER TABLE bronze.sec DROP COLUMN born")
        out = ask("SELECT * FROM bronze.sec")
        check("a dropped column doesn't open it", "30.00" not in out and "south" not in out, out[:300])
    finally:
        for k in ("unrow",) * 3:
            post(what=k, index="0")
        for col in ("salary", "mail", "born"):
            post(what="uncolumn", column=col)
    out = ask("SELECT * FROM bronze.sec")
    check("not limited any more", "3 rows" in out and "30.00" in out, out[:300])
    check("...nor over the catalog", tbl("sec", h2).status_code == 200)
    c.s.post(f"{W}/members/remove", data={"member": member}, headers=O)
    c.sql("DROP VIEW bronze.sec_view")


def cdc(c: Ctx):
    """Mirrored databases with change data capture, Postgres and MySQL (scripts/test-cdc.sh start): only what changed, deletions and all."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    if remote("docker ps -q --filter name=poldrix-test-cdc-pg --filter name=poldrix-test-mysql").stdout.count("\n") < 2:
        raise CantTest("no sample Postgres and MySQL for change data capture (scripts/test-cdc.sh start)")
    rpw = secrets.token_hex(10)

    def source(kind, sql, ok=True):
        if kind == "pg":
            r = remote("docker exec -i poldrix-test-cdc-pg psql -q -U postgres -d crm -v ON_ERROR_STOP=1 -At", stdin=sql)
        else:
            r = remote('docker exec -i -e MYSQL_PWD="$(cat ~/.poldrix-test-cdc.pw)" poldrix-test-mysql mysql --default-character-set=utf8mb4 -N -h127.0.0.1 -uroot crm', stdin=sql)
        check(f"({kind} prepared)" if r.returncode == 0 else f"{kind} prepared", r.returncode == 0 or not ok, r.stderr[-400:])
        return r.stdout.strip()
    made = []

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(80):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        lg = html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
        return st, lg

    def rows(table, cols):
        out = c.sql(f"SELECT '~' || coalesce(array_join(array_agg({cols} ORDER BY id), ';'), '') || '~' AS x FROM {table}")
        return html.unescape((re.findall(r"~(.*?)~", out) or [out[-300:]])[0])
    try:
        for kind in ("pg", "my"):
            sch = f"cdc_{kind}"
            if kind == "pg":
                source("pg", f"""DROP PUBLICATION IF EXISTS poldrix_cdc; DROP OWNED BY crm_cdc CASCADE""", ok=False)
                source("pg", f"""SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots; DROP SCHEMA public CASCADE; CREATE SCHEMA public; DROP ROLE IF EXISTS crm_cdc; CREATE ROLE crm_cdc LOGIN PASSWORD '{rpw}';
GRANT USAGE, CREATE ON SCHEMA public TO crm_cdc; GRANT CREATE ON DATABASE crm TO crm_cdc; SET ROLE crm_cdc;
CREATE TABLE customers (id int PRIMARY KEY, name text, score numeric(10,2), at timestamptz, tags jsonb, big text, u uuid, day date, ok bool);
INSERT INTO customers SELECT g, 'n' || g, g * 1.5, '2026-01-01 10:00:00.123456+02', '{{"a": 1}}', repeat(md5(g::text), 400), gen_random_uuid(), '2026-01-01', true FROM generate_series(1, 5) g;
CREATE TABLE "Order Lines" (order_id int, line int, qty int, PRIMARY KEY (line, order_id)); INSERT INTO "Order Lines" VALUES (1, 1, 10), (1, 2, 20);
CREATE TABLE nokey (id int, v text); INSERT INTO nokey VALUES (1, 'x');
CREATE TABLE part (id int, r text, PRIMARY KEY (id, r)) PARTITION BY LIST (r); CREATE TABLE part_a PARTITION OF part FOR VALUES IN ('a'); INSERT INTO part VALUES (1, 'a');""")
                r = c.s.post(f"{W}/connections", headers=O, data={"tls_unverified": "1", "name": "cdcpg", "kind": "postgres", "host": "poldrix-test-cdc-pg", "port": "5432", "database": "crm", "username": "crm_cdc", "password": rpw})
            else:
                source("my", f"""DROP TABLE IF EXISTS customers, `Order Lines`, nokey, extra; DROP USER IF EXISTS crm_cdc; CREATE USER crm_cdc IDENTIFIED BY '{rpw}'; GRANT SELECT ON crm.* TO crm_cdc;
CREATE TABLE customers (id int PRIMARY KEY, name varchar(50), score decimal(10,2), at datetime(6), tags json, big longtext, u char(36), day date, ok tinyint) DEFAULT CHARSET=utf8mb4;
INSERT INTO customers SELECT g, concat('n', g), g * 1.5, '2026-01-01 10:00:00.123456', '{{"a": 1}}', repeat(md5(g), 400), uuid(), '2026-01-01', 1 FROM (SELECT 1 g UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5) x;
CREATE TABLE `Order Lines` (order_id int, line int, qty int, PRIMARY KEY (line, order_id)); INSERT INTO `Order Lines` VALUES (1, 1, 10), (1, 2, 20);
CREATE TABLE nokey (id int, v text); INSERT INTO nokey VALUES (1, 'x');""")
                r = c.s.post(f"{W}/connections", headers=O, data={"tls_unverified": "1", "name": "cdcmy", "kind": "mysql", "host": "poldrix-test-mysql", "port": "3306", "database": "crm", "username": "crm_cdc", "password": rpw})
            check(f"{kind}: connection saved", r.status_code == 200 and "Couldn't" not in html.unescape(r.text), text(r)[-300:])
            r = c.s.post(f"{W}/mirrors", headers=O, data={"name": f"cdc {kind} {c.run}", "connection": f"cdc{kind}", "source_schema": "", "lakehouse": c.lh, "target": sch, "schedule": "", "mode": "cdc"})
            m = re.search(r"/pipelines/(\d+)", r.url)
            check(f"{kind}: mirror made", m and "only what changed" in r.text, text(r)[-300:])
            i = m[1]
            made.append(i)
            st, lg = run(i)
            check(f"{kind}: without the right it says what's needed", st == "failure" and ("REPLICATION" in lg), lg[-600:])
            source(kind, "ALTER ROLE crm_cdc REPLICATION" if kind == "pg" else "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO crm_cdc")
            st, lg = run(i)
            check(f"{kind}: first copy: {st}", st == "success" and "first copy" in lg, lg[-1500:])
            t = html.unescape(re.sub(r"<[^>]+>", " ", c.s.get(f"{W}/pipelines/{i}").text))
            check(f"{kind}: the mirror's page has its tables", "only what changed" in t and "whole, no primary key" in t and "customers" in t and (kind == "my" or "kept at the source" in t), " ".join(t.split())[:900])
            check(f"{kind}: everything is there", rows(f"{sch}.customers", "name") == "n1;n2;n3;n4;n5" and rows(f"{sch}.nokey", "v") == "x", rows(f"{sch}.customers", "name"))
            st, lg = run(i)
            check(f"{kind}: nothing changed, nothing copied", st == "success" and "0 rows changed or new, 0 deleted" in lg and "1 tables copied whole" in lg, lg[-900:])
            q = '"' if kind == "pg" else "`"
            source(kind, f"""UPDATE customers SET name = 'Ünï' WHERE id = 1; UPDATE customers SET score = 99.99 WHERE id = 2; UPDATE customers SET name = 'twice' WHERE id = 2; DELETE FROM customers WHERE id = 3; UPDATE customers SET id = 40 WHERE id = 4;
INSERT INTO customers (id, name) VALUES (6, 'new'), (7, 'gone again'); DELETE FROM customers WHERE id = 7; INSERT INTO nokey VALUES (2, 'y');
UPDATE {q}Order Lines{q} SET qty = 11 WHERE line = 1; DELETE FROM {q}Order Lines{q} WHERE line = 2; BEGIN; INSERT INTO customers (id, name) VALUES (8, 'rolled back'); ROLLBACK;""" + (" UPDATE part SET r = 'a' WHERE id = 1; INSERT INTO part VALUES (2, 'a');" if kind == "pg" else ""))
            st, lg = run(i)
            check(f"{kind}: changes: {st}", st == "success", lg[-1500:])
            got = rows(f"{sch}.customers", "CAST(id AS varchar) || name")
            check(f"{kind}: {got}", got == "1Ünï;2twice;5n5;6new;40n4", got + lg[-800:])
            got = rows(f"{sch}.customers", "CASE WHEN id < 3 THEN CAST(score AS varchar) || CAST(length(big) AS varchar) END")
            check(f"{kind}: large values that didn't change are kept", "12800" in got and "99.99" in got, got)
            out = c.sql(f"SELECT '~' || array_join(array_agg(CAST(qty AS varchar)), ',') || '~' AS x FROM {sch}.\"order lines\"")
            check(f"{kind}: a key of two columns, a name with a space", "~11~" in out, out[-300:])
            check(f"{kind}: without a key: whole", rows(f"{sch}.nokey", "v") == "x;y")
            if kind == "pg":
                check("pg: partitions are one table", rows(f"{sch}.part", "CAST(id AS varchar)") == "1;2")
            # the table changes
            source(kind, "ALTER TABLE customers ADD COLUMN extra int; UPDATE customers SET extra = 5 WHERE id = 5; CREATE TABLE extra (id int PRIMARY KEY, v " + ("text" if kind == "pg" else "varchar(20)") + "); INSERT INTO extra VALUES (1, 'a'); TRUNCATE " + f"{q}Order Lines{q}" + (";" if kind == "my" else "; ALTER TABLE extra OWNER TO crm_cdc;"))
            st, lg = run(i)
            check(f"{kind}: a column more, a table more, one emptied: {st}", st == "success", lg[-1500:])
            got = rows(f"{sch}.customers", "coalesce(CAST(extra AS varchar), '-')")
            check(f"{kind}: {got}", got == "-;-;5;-;-" and rows(f"{sch}.extra", "v") == "a", got)
            out = c.sql(f"SELECT '~' || CAST(count(*) AS varchar) || '~' AS x FROM {sch}.\"order lines\"")
            check(f"{kind}: emptied", "~0~" in out, out[-200:])
            source(kind, "INSERT INTO extra VALUES (2, 'b'); " + ("INSERT INTO customers (id, name) SELECT g, 'm' || g FROM generate_series(1000, 13000) g;" if kind == "pg" else
                         "SET SESSION cte_max_recursion_depth = 20000; INSERT INTO customers (id, name) WITH RECURSIVE g AS (SELECT 1000 n UNION ALL SELECT n + 1 FROM g WHERE n < 13000) SELECT n, concat('m', n) FROM g;"))
            st, lg = run(i)
            out = c.sql(f"SELECT '~' || CAST(count(*) AS varchar) || '~' AS x FROM {sch}.customers")
            check(f"{kind}: 12,001 rows at once: {st}", st == "success" and "~12006~" in out and "12001 changed" in lg, lg[-800:] + out[-200:])
            check(f"{kind}: not copied whole", lg.count("rows copied (") == 1, lg[-1200:])
            # the copy in the lakehouse is lost
            c.sql(f"DROP TABLE {sch}.extra")
            source(kind, "INSERT INTO extra VALUES (3, 'c')")
            st, lg = run(i)
            check(f"{kind}: a dropped copy comes back: {st}", st == "success" and rows(f"{sch}.extra", "v") == "a;b;c", lg[-800:])
            source(kind, "DROP TABLE extra; CREATE TABLE extra (id int PRIMARY KEY, v " + ("text" if kind == "pg" else "varchar(20)") + "); INSERT INTO extra VALUES (9, 'z');" + (" ALTER TABLE extra OWNER TO crm_cdc;" if kind == "pg" else ""))
            st, lg = run(i)
            check(f"{kind}: a table made again at the source: {st}", st == "success" and rows(f"{sch}.extra", "v") == "z", rows(f"{sch}.extra", "v") + lg[-800:])
            if kind == "pg":
                slots = lambda: source("pg", "SELECT count(*) FROM pg_replication_slots")
                check("pg: one slot", slots() == "1")
                source("pg", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots; UPDATE customers SET name = 'while away' WHERE id = 1")
                st, lg = run(i)
                check(f"pg: a lost slot: everything again: {st}", st == "success" and rows(f"{sch}.customers", "CASE WHEN id = 1 THEN name END") == "while away", lg[-800:])
                c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"pipeline:{i}"})
                check("pg: deleting the mirror drops its slot", slots() == "0" and source("pg", "SELECT count(*) FROM pg_publication") == "0")
                # the same changes, as events into an eventstream (mode stream)
                c.s.post(f"{W}/realtime/enable", headers=O)
                r = c.s.post(f"{W}/mirrors", headers=O, data={"name": f"cdc stream {c.run}", "connection": "cdcpg", "source_schema": "", "schedule": "",
                                                              "mode": "stream", "eventstream": f"cdc-{c.run}"})
                m = re.search(r"/pipelines/(\d+)", r.url)
                check("pg: a change stream made", bool(m), text(r)[-300:])
                if m:
                    made.append(m[1])
                    st, lg = run(m[1])                                  # (the first run starts following: nothing before it is sent)
                    check(f"pg: the stream starts: {st}", st == "success" and "from now on" in lg, lg[-800:])
                    source("pg", "INSERT INTO customers (id, name) VALUES (101, 'streamed'), (102, 'short-lived'); DELETE FROM customers WHERE id = 102")
                    st, lg = run(m[1])
                    h = c.studio_token(c.user)
                    evs = [json.loads(e) for e in requests.post(f"{STUDIO}/api/rest/peek_events", headers=h, json={"workspace": c.pid, "eventstream": f"cdc-{c.run}", "count": 50},
                                                                timeout=60).json().get("events", [])]
                    up = [e for e in evs if e.get("op") == "upsert" and e.get("table") == "customers" and e.get("key") == {"id": 101}]
                    gone = [e for e in evs if e.get("op") == "delete" and e.get("table") == "customers" and e.get("key") == {"id": 102}]
                    check(f"pg: the change and the deletion are events: {st}", st == "success" and up and up[0]["row"]["name"] == "streamed" and gone,
                          json.dumps([(e.get("op"), e.get("table"), e.get("key")) for e in evs]) + lg[-600:])
                    source("pg", 'TRUNCATE "Order Lines"; INSERT INTO "Order Lines" VALUES (7, 1, 70)')
                    st, lg = run(m[1])
                    evs = [json.loads(e) for e in requests.post(f"{STUDIO}/api/rest/peek_events", headers=h, json={"workspace": c.pid, "eventstream": f"cdc-{c.run}", "count": 50},
                                                                timeout=60).json().get("events", [])]
                    ops = [(e.get("op"), e.get("table"), e.get("key")) for e in evs if e.get("table") == "Order Lines"]
                    check(f"pg: emptied, then a row: both sent: {st}", ("truncate", "Order Lines", None) in ops and ("upsert", "Order Lines", {"line": 1, "order_id": 7}) in ops,
                          json.dumps(ops) + lg[-600:])
                    t = c.s.get(f"{W}/pipelines/{m[1]}").text
                    check("pg: its page says how far it got", "Followed up to" in t and f"cdc-{c.run}" in t, "")
                    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"pipeline:{m[1]}"})
                    check("pg: deleting the stream drops its slot", slots() == "0")
            else:
                source("my", "FLUSH BINARY LOGS; UPDATE customers SET name = 'other log' WHERE id = 1;")
                st, lg = run(i)
                check(f"my: the next log file: {st}", st == "success" and rows(f"{sch}.customers", "CASE WHEN id = 1 THEN name END") == "other log" and "1 changed" in lg, lg[-800:])
                source("my", "UPDATE customers SET name = 'purged' WHERE id = 1; FLUSH BINARY LOGS; PURGE BINARY LOGS BEFORE NOW() + INTERVAL 1 HOUR;")
                st, lg = run(i)
                check(f"my: the log is gone: everything again: {st}", st == "success" and "copied again" in lg and rows(f"{sch}.customers", "CASE WHEN id = 1 THEN name END") == "purged", lg[-800:])
    finally:
        for i in made:
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
            c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"pipeline:{i}"})
        for n in ("cdcpg", "cdcmy"):
            c.s.post(f"{W}/connections/{n}/delete", headers=O)


def overviews(c: Ctx):
    """Pages across workspaces: alerts, real-time hub; a workspace's storage; quality and limits in the catalog."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE OR REPLACE TABLE bronze.ov AS SELECT 1 AS id, 'a' AS v")
    q = lambda what, **d: c.s.post(f"{W}/lh/{c.lh}/table/quality/{what}", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "ov", **d}, timeout=120)
    q("add", kind="range", columns="id", min="5")
    q("run")
    r = c.s.post(f"{W}/alerts", headers=O, data={"name": f"ov alert {c.run}", "lakehouse": c.lh, "sql": "SELECT 1", "mode": "change", "schedule": "", "webhook": "https://example.com/x"})
    ai = re.search(r"/pipelines/(\d+)", r.url)
    stream = f"ov{c.run}"
    c.s.post(f"{W}/realtime/topics", headers=O, data={"name": stream})
    r = c.s.post(f"{W}/rules", headers=O, data={"name": f"ov rule {c.run}", "stream": stream, "kind": "change", "c_field": ["t"], "c_op": [">"], "c_value": ["1"], "webhook": "https://example.com/x"})
    ri = re.search(r"/rules/(\d+)", r.url)[1]
    t = strip(c.s.get(f"{STUDIO}/alerts").text)
    check("the alerts page has all three", f"{c.lh}.bronze.ov" in t and f"ov alert {c.run}" in t and f"ov rule {c.run}" in t and "id is out of range on 1 of 1 rows" in t, t[:1500])
    t = strip(c.s.get(f"{STUDIO}/alerts", params={"kind": "quality", "state": "firing", "ws": c.pid}).text)
    check("filtered", f"{c.lh}.bronze.ov" in t and f"ov rule {c.run}" not in t, t[:800])
    r = c.s.post(f"{W}/rules/{ri}/switch", headers=O, data={"on": "0", "back": "/alerts"})
    check("a rule turned off from there", r.url.endswith("/alerts") and "off" in strip(r.text))
    r = c.s.post(f"{W}/rules/{ri}/switch", headers=O, data={"on": "0", "back": "https://evil.example"})
    check("back only to the page", r.url.endswith(f"/rules/{ri}"), r.url)
    t = c.s.get(f"{STUDIO}/hub").text
    check("the hub lists the stream, with its alert", f"/eventstreams/{stream}" in t and f"ov rule {c.run}" in t, strip(t)[:600])
    topic = re.search(rf'name="topic" value="([^"]*{stream})"', c.s.get(f"{W}/eventstreams/{stream}").text).group(1)
    c.s.post(f"{W}/realtime/produce", headers=O, data={"topic": topic, "value": '{"t": 1}'})
    n = c.s.get(f"{W}/eventstreams/{stream}/numbers", params={"row": 1}).json()
    check(f"its numbers: {n}", n.get("minute") == 1 and n.get("newest") != "never")
    c.s.post(f"{W}/lh/{c.lh}/files/upload", headers=O, data={"path": "ovf"}, files={"files": ("x.csv", b"a" * 5000)})
    c.s.post(f"{W}/storage/count", headers=O)
    for _ in range(30):
        t = strip(c.s.get(f"{W}/storage").text)
        if "ovf/" in t:
            break
        time.sleep(2)
    check("storage counted", "ovf/" in t and c.lh in t and "not yet" not in t, t[:1200])
    t = strip(c.s.get(f"{STUDIO}/catalog", params={"q": f"{c.lh} bronze.ov", "quality": "failing"}).text)
    check("the catalog shows and filters quality", "bronze.ov" in t and "checks fail" in t, t[:600])
    t = strip(c.s.get(f"{STUDIO}/catalog", params={"q": f"{c.lh} bronze.ov", "limited": "yes"}).text)
    check("...and limits", "Nothing matches" in t, t[:400])
    s = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s, f"{STUDIO}/login", c.user2)
    t = s.get(f"{STUDIO}/alerts").text + s.get(f"{STUDIO}/hub").text + s.get(f"{W}/storage").text
    check("somebody else sees none of it", c.run not in t and "ovf" not in t)
    q("remove", check=re.search(r'"check": (\d+)', html.unescape(c.s.get(f"{W}/lh/{c.lh}/table/quality", params={"schema": "bronze", "table": "ov"}).text))[1])
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"streamrule:{ri}"})
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"pipeline:{ai[1]}"})


def query_limits(c: Ctx):
    """One person's queries wait in line instead of slowing everybody: at most six at once."""
    import concurrent.futures as cf
    c.sql("CREATE OR REPLACE TABLE bronze.ql AS SELECT x FROM UNNEST(sequence(1, 5000)) t(x)")
    slow = "SELECT count(*) FROM bronze.ql a, bronze.ql b, bronze.ql c WHERE (a.x * b.x + c.x) % 7 = 3"
    h = c.studio_token(c.user)["Authorization"]
    tr, ids, states = f"https://trino.{D}/v1/statement", [], []

    def start(_):
        return requests.post(tr, data=slow, headers={"Authorization": h, "X-Trino-Catalog": c.lh, "X-Trino-Source": "poldrix-studio"}, timeout=30).json()
    with cf.ThreadPoolExecutor(10) as ex:
        ids = list(ex.map(start, range(10)))
    try:
        live = [x["nextUri"] for x in ids]
        for _ in range(20):
            got = []
            for k, u in enumerate(live):
                j = requests.get(u, headers={"Authorization": h}, timeout=30).json()
                live[k] = j.get("nextUri", u)
                got.append(j["stats"]["state"])
            states = got
            if sum(s in ("RUNNING", "STARTING", "PLANNING") for s in got) >= 6:
                break
            time.sleep(1)
        running = sum(s not in ("QUEUED", "WAITING_FOR_RESOURCES", "FINISHED", "FAILED") for s in states)
        check(f"six run, the rest wait: {states}", running <= 6 and states.count("QUEUED") >= 3, str(states))
        s = requests.Session()
        c.ensure_user(c.user2, False)
        c.login(s, f"{STUDIO}/login", c.user2)
        h2 = c.studio_token(c.user2)["Authorization"]
        t0 = time.time()
        j = requests.post(tr, data="SELECT 1", headers={"Authorization": h2}, timeout=30).json()
        while "nextUri" in j and time.time() - t0 < 60:
            j = requests.get(j["nextUri"], headers={"Authorization": h2}, timeout=30).json()
        check(f"somebody else's query isn't held up ({time.time() - t0:.1f} s)", j["stats"]["state"] == "FINISHED", str(j)[:300])
    finally:
        for u in live:
            requests.delete(u, headers={"Authorization": h}, timeout=30)
    c.sql("DROP TABLE bronze.ql")


def to_report(c: Ctx):
    """A query's result as a view on a report; a viewer's rights hold through it."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE OR REPLACE TABLE bronze.tr AS SELECT * FROM (VALUES ('north', 10), ('south', 35)) AS t(region, amount)")
    t = c.sql("SELECT region, sum(amount) AS total FROM bronze.tr GROUP BY 1;", strip_to_report=False)
    check("the result offers it", "To a report" in t, t[-400:])
    check("not for SHOW", "To a report" not in c.sql("SHOW SCHEMAS", strip_to_report=False))
    post = lambda **d: c.s.post(f"{W}/sql-report", headers=O, data={"query": "SELECT region, sum(amount) AS total FROM bronze.tr GROUP BY 1;", "target": f"lakehouse:{c.lh}", "name": f"tr_{c.run}", **d})
    for d, msg in ((dict(query="DELETE FROM bronze.tr"), "that reads"), (dict(name="A b"), "Name the view"), (dict(report="999999"), "isn't part"), (dict(target="eventhouse"), "on a lakehouse")):
        r = post(**d)
        check(f"refused: {msg}", msg in html.unescape(r.text), text(r)[-200:])
    c.login(c.s, f"https://reports.{D}/login/keycloak?next=/", c.user)
    c.sql(f"DROP VIEW IF EXISTS reports.tr_{c.run}")
    r = post()
    dash = re.search(r"/report/(\d+)", r.url)
    check("a new report, ready for a chart on the view", dash and (f'data-chart-of="{c.lh}.reports.tr_{c.run}"' in r.text if NATIVE else
          f'value="{c.lh}.reports.tr_{c.run}" selected' in r.text and 'id="add-chart" open' in r.text), text(r)[-300:])
    c.title, c.dash_id = f"Tr {c.run}", int(dash[1])
    add = lambda: c.s.post(f"{W}/report/{dash[1]}/charts", headers=O, data={"table": f"{c.lh}.reports.tr_{c.run}", "viz": "bar", "dim": "region", "agg": "SUM", "measure": "total", "name": "Total"})
    r = add()
    if "Authorize Superset" in r.text:
        c.login(c.s, html.unescape(re.search(r'href="([^"]+)"[^>]*>Authorize Superset', r.text).group(1)), c.user)
        r = add()
    check("charted", "Added chart" in r.text, text(r)[-300:])
    r = post(name=f"tr2_{c.run}", report=dash[1])
    check("onto an existing report", r.url.split("?")[0].endswith(f"/report/{dash[1]}"), r.url)


def eventhouse_more(c: Ctx):
    """Eventhouse: rows kept for a time; a materialized view sent on as an eventstream, which a streaming alert hears."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.s.post(f"{W}/realtime/topics", headers=O, data={"name": f"em{c.run}"})
    topic = re.search(rf'name="topic" value="([^"]*em{c.run})"', c.s.get(f"{W}/eventstreams/em{c.run}").text).group(1)
    send = lambda **e: c.s.post(f"{W}/realtime/produce", headers={**O, "HX-Request": "true"}, data={"topic": topic, "value": json.dumps(e)})
    tb, mv, ds = f"em_{c.run}", f"em_mv_{c.run}", f"emd{c.run}"
    r = c.s.post(f"{W}/realtime/ingest", headers=O, data={"topic": topic, "table": tb, "columns": "machine varchar, temp double, at timestamptz"})
    check("fed from the stream", r.status_code == 200, text(r)[-300:])
    c.rsql(f"CREATE MATERIALIZED VIEW {mv} AS SELECT machine, max(temp) AS hottest, count(*) AS n FROM {tb} GROUP BY machine")
    now = time.time()
    iso = lambda s: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now + s))
    send(machine="a", temp=10, at=iso(-7200))
    send(machine="a", temp=20, at=iso(0))
    for _ in range(20):
        if "20.0" in (out := c.rsql(f"SELECT hottest FROM {mv}")):
            break
        time.sleep(1)
    r = c.s.post(f"{W}/realtime/derive", headers=O, data={"source": mv, "stream": ds, "mode": "append-only"})
    check("derived stream made, its page says what feeds it", r.url.endswith(f"/eventstreams/{ds}") and "Fed by the eventhouse" in r.text and mv in r.text, " ".join(re.sub(r"<[^>]+>", " ", r.text.split("<main")[-1].split('class="content')[-1]).split())[:700])
    r = c.s.post(f"{W}/rules", headers=O, data={"name": f"em {c.run}", "stream": ds, "kind": "change", "key": "machine", "c_field": ["hottest"], "c_op": [">"], "c_value": ["80"], "webhook": "https://example.com/x"})
    ri = re.search(r"/rules/(\d+)", r.url)[1]
    time.sleep(8)
    send(machine="b", temp=95, at=iso(0))
    t0, seen = time.time(), ""
    while time.time() - t0 < 60:
        seen = c.s.get(f"{W}/rules/{ri}/events").text
        if "95" in seen:
            break
        time.sleep(1)
    check(f"an alert hears the view's value ({time.time() - t0:.0f} s)", "95" in seen, seen[:500])
    r = c.s.post(f"{W}/realtime/derive", headers=O, data={"source": mv, "stream": f"{ds}k", "mode": "upsert", "key": "machine"})
    check("one per key", r.url.endswith(f"{ds}k"), text(r)[-400:])
    r = c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"eventstream:{ds}"})
    check("not deleted while it's fed", "DROP SINK" in html.unescape(r.text), text(r)[-300:])
    for d, msg in ((dict(table=tb, column="temp", hours="5"), "no date or time"), (dict(table="nope", hours="5"), "no table"), (dict(table=tb, column="at", hours="0.1"), "1 hour")):
        r = c.s.post(f"{W}/realtime/retention", headers=O, data=d)
        check(f"refused: {msg}", msg in html.unescape(r.text), text(r)[-200:])
    r = c.s.post(f"{W}/realtime/retention", headers=O, data={"table": tb, "column": "at", "hours": "1", "unit": "hours"})
    r2 = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=f"from app import db; print(db.q(\"select table_id from eventhouse_retention where table_name='{tb}'\"))").stdout
    check(f"it's for that table: {r2.strip()}", re.search(r"'table_id': '\d+'", r2), r2)
    check("rows kept for an hour", tb in r.text and "Keep all" in r.text, text(r)[-300:])
    for _ in range(20):
        out = c.rsql(f"SELECT '~' || count(*) || '~' AS x FROM {tb}")
        if "~2~" in out:
            break
        time.sleep(1)
    check("the older row is gone, the newer stay", "~2~" in out, out[-300:])
    r = c.s.post(f"{W}/realtime/retention", headers=O, data={"table": tb, "column": "_rw_timestamp", "hours": "48", "unit": "hours"})
    check("by when rows came in", "when it came in" in r.text and "Bad" not in r.text, text(r)[-400:])
    c.s.post(f"{W}/realtime/retention", headers=O, data={"table": tb, "hours": "0"})
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"streamrule:{ri}"})
    for n in (f"{mv}_to_stream_{ds}", f"{mv}_to_stream_{ds}k"):
        c.rsql(f"DROP SINK {n}")
    c.rsql(f"DROP MATERIALIZED VIEW {mv}")
    c.rsql(f"DROP TABLE {tb}")
    r = c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"eventstream:{ds}"})
    check("then it can be deleted", "DROP SINK" not in html.unescape(r.text))


def private_data(c: Ctx):
    """Columns that look like private data: found, shown in the catalog, masked with one click, dismissed."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE OR REPLACE TABLE bronze.pd AS SELECT * FROM (VALUES ('a@b.nl', 'Ann', 'NL91ABNA0417164300', 'x1'), ('c@d.nl', 'Bob', 'DE89370400440532013000', 'x2'), ('e@f.nl', 'Cas', 'GB29NWBK60161331926819', 'x3')) AS t(contact, first_name, account, code)")
    post = lambda **d: strip(c.s.post(f"{W}/lh/{c.lh}/table/private", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "pd", **d}, timeout=120).text)
    out = post(what="scan")
    check("found", "3 columns look like private data" in out and "contact email addresses" in out and "first_name people's names" in out and "account bank accounts" in out and "viewers see it" in out, out[:900])
    cat = lambda **q: strip(c.s.get(f"{STUDIO}/catalog", params={"q": f"{c.lh} bronze.pd", **q}).text)
    check("in the catalog", "private data" in cat(private="unmasked") and "bronze.pd" in cat(private="unmasked"))
    out = strip(c.s.post(f"{W}/lh/{c.lh}/table/security", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "pd", "what": "column", "column": "contact", "mask": "null"}, timeout=90).text)
    check("masked with one click", "masked for viewers" in out, out[:500])
    check("no longer among the unmasked", "Nothing matches" in cat(private="unmasked") and "bronze.pd" in cat(private="yes"))
    out = post(what="dismiss", column="first_name")
    check("not private after all", "says it isn't" in out, out[:600])
    out = post(what="scan")
    check("...also next time", "says it isn't" in out, out[:600])
    db_ = remote("docker exec -i poldrix-studio-1 python -", stdin=f"import sqlite3; print(sqlite3.connect('/data/studio.db').execute(\"select * from private_columns where catalog='{c.lh}'\").fetchall())").stdout
    check("no value is kept", "a@b.nl" not in db_ and "contact" in db_, db_[:300])
    c.s.post(f"{W}/lh/{c.lh}/table/security", headers=O, data={"schema": "bronze", "table": "pd", "what": "uncolumn", "column": "contact"}, timeout=90)


def scoring(c: Ctx):
    """The model page's wizard: a notebook that scores a table."""
    O, W, h = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", c.studio_token(c.user)
    c.sql("CREATE OR REPLACE TABLE bronze.people AS SELECT CAST(x AS bigint) AS age, CAST(x * 2 AS double) AS income, 'n' || CAST(x AS varchar) AS name FROM UNNEST(sequence(1, 50)) t(x)")
    name = f"mdl{c.run}"
    src = f"""import poldrix, pandas as pd
mlflow = poldrix.mlflow("exp {c.run}", workspace={c.ws_name!r})
from sklearn.linear_model import LinearRegression
X = pd.DataFrame({{"Age": [1, 2, 3, 4], "Income": [2.0, 4.0, 6.0, 8.0]}}); y = X["Age"] + X["Income"]
m = LinearRegression().fit(X, y)
with mlflow.start_run():
    mlflow.sklearn.log_model(m, name="model", registered_model_name="{name}", signature=mlflow.models.infer_signature(X, m.predict(X)))"""
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python"}, "poldrix": {"workspace": c.ws_name, "lakehouse": c.lh}}, "cells": [{"id": "a1", "cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": src}]}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Train.ipynb", headers=h, data=json.dumps(nb).encode())

    def run(book):
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"sc {book} {c.run}", "schedule": "", "settings": {}, "steps": [{"kind": "notebook", "notebook": book}]})
        i = r.json()["url"].rsplit("/", 1)[1]
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(100):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(4)
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [""])[-1]))
    st, lg = run("Train.ipynb")
    check(f"a model is trained: {st}", st == "success", lg[-1500:])
    t = c.s.get(f"{W}/ml/models/{name}").text
    check("its page offers scoring", "Score a table" in t and ">1<" in t, t[:200])
    post = lambda **d: c.s.post(f"{W}/ml/models/{name}/score", headers=O, data={"lakehouse": c.lh, "source": "bronze.people", "target": "bronze.people_scored", **d})
    r = post(columns="nope")
    check("columns that aren't there are refused", "has no column nope" in html.unescape(r.text), text(r)[-200:])
    r = post()
    check("a notebook is made", "/nb/" in r.url and "Score" in r.url, r.url + text(r)[-200:])
    book = requests.utils.unquote(r.url.split("/nb/")[1].split("?")[0])
    st, lg = run(book)
    check(f"it runs: {st}", st == "success", lg[-2500:])
    nb["cells"][0]["source"] = src.replace("LinearRegression", "DummyClassifier").replace("sklearn.linear_model", "sklearn.dummy").replace('y = X["Age"] + X["Income"]', 'X["Seen"] = pd.to_datetime("2026-01-01"); y = pd.Series(["yes", "yes", "yes", "no"])').replace('m = DummyClassifier().fit(X, y)', 'm = DummyClassifier(strategy="most_frequent").fit(X, y)').replace(name, name + "t")
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Train.ipynb", headers=h, data=json.dumps(nb).encode())
    st, lg = run("Train.ipynb")
    check(f"a model of texts, with a time among its columns: {st}", st == "success", lg[-1500:])
    c.sql("CREATE OR REPLACE TABLE bronze.people2 AS SELECT CAST(x AS bigint) AS age, CAST(x AS double) AS income, timestamp '2026-01-01 10:00:00' AS seen FROM UNNEST(sequence(1, 5)) t(x)")
    r = c.s.post(f"{W}/ml/models/{name}t/score", headers=O, data={"lakehouse": c.lh, "source": "bronze.people2", "target": "bronze.people2_scored"})
    st, lg = run(requests.utils.unquote(r.url.split("/nb/")[1].split("?")[0]))
    out2 = c.sql("SELECT '~' || max(prediction) || '~' AS x FROM bronze.people2_scored")
    check(f"scored with texts: {st}", st == "success" and "~yes~" in out2, lg[-2500:] + out2[-200:])
    out = c.sql("SELECT '~' || CAST(count(*) AS varchar) || '|' || CAST(max(round(prediction)) AS varchar) || '~' AS x FROM bronze.people_scored")
    check("scored", "~50|150.0~" in out or "~50|1.5E2~" in out, out[-300:])


def local_git(c: Ctx):
    """The workspace's own history: every change kept, versions, restoring, secrets, deleting for good; and an external repository (scripts/test-git.sh start)."""
    O, W, h = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", c.studio_token(c.user)
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    H = f"{W}/history"
    put = lambda n, src: requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{n}", headers=h, data=json.dumps({"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": [{"id": "a", "cell_type": "code", "metadata": {}, "outputs": [{"output_type": "stream", "name": "stdout", "text": "SECRET OUTPUT"}], "execution_count": 1, "source": src}]}).encode())
    nb = f"Lg {c.run}.ipynb"
    r = put(nb, "print(1)")
    check("a notebook made", r.status_code < 300, r.text[:200])
    t = strip(c.s.get(H).text)
    check("it's in the history when somebody looks", "notebook" in t.lower() or "Start of this workspace" in t, t[:500])
    put(nb, "print(2)")
    t0 = time.time()
    while time.time() - t0 < 240:                          # nobody looks: kept by itself
        log_ = remote(f"docker exec poldrix-studio-1 git --git-dir /data/git/{c.pid}.git log -p main").stdout
        if "print(2)" in log_:
            break
        time.sleep(5)
    check(f"and by itself ({time.time() - t0:.0f} s)", "print(2)" in log_, log_[-400:])
    check("with the person's name, not their address or the outputs", "@example.invalid" not in log_ and "SECRET OUTPUT" not in log_ and f"Author: {display_name(c.user)} <" in log_, log_[:300])
    page_ = c.s.get(f"{H}", params={"kind": "notebook", "item": nb}).text
    check("an item's own history", page_.count("/history/") >= 2 and f"Lg {c.run}" in page_, strip(page_)[:400])
    check("the item's menu leads there", "kind=notebook" in c.s.get(f"{W}/nb/{requests.utils.quote(nb)}").text)
    r = c.s.post(f"{H}/version", headers=O, data={"name": "Before"})
    v = re.search(r'/history/([0-9a-f]{40})">Before<', c.s.get(H).text)
    check("a version saved", v, strip(c.s.get(H).text)[:400])
    put(nb, "print(3)")
    c.s.post(f"{W}/queries", headers=O, data={"name": f"lgq {c.run}", "target": f"lakehouse:{c.lh}", "sql": "SELECT 42"})
    t = c.s.get(f"{H}/{v[1]}").text
    check("what restoring would do", "changes it back" in strip(t) and "deletes it" in strip(t), strip(t)[:900])
    p_ = re.search(r'name="path" value="(notebooks/[^"]+)"', t)[1]
    d = strip(c.s.get(f"{H}/{v[1]}/diff", params={"path": html.unescape(p_), "to": "now"}).text)
    check("the difference", "print(3)" in d and "print(2)" in d, d[:300])
    r = c.s.post(f"{H}/{v[1]}/restore", headers=O, data={"path": html.unescape(p_)}, timeout=120)
    got = requests.get(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{nb}", headers=h).text
    check("restored", "print(2)" in got and "Restored." in r.text, strip(r.text)[:300] + got[:200])
    check("the other item stays", f"lgq {c.run}" in c.s.get(W).text)
    check("what was replaced is still in the history", "print(3)" in remote(f"docker exec poldrix-studio-1 git --git-dir /data/git/{c.pid}.git log -p main").stdout)
    key = "AKIA" + "ABCDEFGHIJKLMNOP"
    put(nb, f"k = '{key}'")
    t = strip(c.s.get(H).text)
    check("a secret isn't kept, and it's said", "an access key (AWS)" in t and key not in remote(f"docker exec poldrix-studio-1 git --git-dir /data/git/{c.pid}.git log -p --all").stdout, t[:500])
    put(nb, "print(4)")
    check("nor once it's gone", "access key" not in strip(c.s.get(H).text))
    s = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s, f"{STUDIO}/login", c.user2)
    for u in (H, f"{H}/{v[1]}", f"{H}/{v[1]}/diff?path={requests.utils.quote(html.unescape(p_))}"):
        check("somebody outside the workspace can't look", "print" not in s.get(u).text and f"Lg {c.run}" not in s.get(u).text)
    check("nor restore", "Restored." not in s.post(f"{H}/{v[1]}/restore", headers=O, data={"path": html.unescape(p_)}).text)
    for bad in ("--all", "main", "v1", "HEAD", "0" * 40):
        check(f"not a commit: {bad[:8]}", "print(" not in c.s.get(f"{H}/{bad}").text)
    # for good
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"notebook:{nb}"})
    c.s.get(H)
    b = c.s.get(f"{W}/recycle").text
    rid = re.search(r'action="/w/[^"]+/recycle/(\d+)/purge"[^>]*>(?:(?!</form>).)*?' + re.escape(f"Lg {c.run}"), b, re.S) or re.search(r'recycle/(\d+)/restore"[^>]*><button[^>]*aria-label="Restore ' + re.escape(nb), b) or re.search(r'recycle/(\d+)/restore"[^>]*><button[^>]*aria-label="Restore Lg', b)
    check("in the recycle bin", rid, strip(b)[:300])
    c.s.post(f"{W}/recycle/{rid[1]}/purge", headers=O)
    for _ in range(20):
        log_ = remote(f"docker exec poldrix-studio-1 git --git-dir /data/git/{c.pid}.git log -p --all").stdout
        if "print(" not in log_:
            break
        time.sleep(3)
    check("deleted for good: out of the history too, the rest stays", "print(" not in log_ and "SELECT 42" in log_ and "Before" in c.s.get(H).text, log_[-300:])
    # an external repository
    if "Up" in remote("docker ps --filter name=poldrix-test-git --format '{{.Status}}'").stdout:
        tok = remote("cat ~/.poldrix-test-git.token").stdout.strip()
        g = "docker exec poldrix-test-git git --git-dir /srv/git/ws.git "
        link = lambda **k: html.unescape(c.s.post(f"{W}/git/link", headers=O, data={"repo": "http://poldrix-test-git:8080/ws.git", "branch": "main", "folder": "", "token": tok, "username": "tester", **k}).text)
        check("a wrong token is refused", "accept the name and token" in link(token="x" * 20))
        check("redirects aren't followed", "leads elsewhere" in (t := link(repo="http://poldrix-test-git:8080/moved/ws.git")) or "Git:" in t or "accept" in t or "reached" in t, strip(t)[-300:])
        t = link()
        check("linked", "poldrix-test-git/ws" in t and tok not in t, strip(t)[:400])
        check("what isn't there yet", f"lgq {c.run}" in strip(c.s.get(f"{W}/git").text))
        paths = re.findall(r'name="path" value="([^"]+)"', c.s.get(f"{W}/git").text)
        r = c.s.post(f"{W}/git/commit", headers=O, data={"path": [html.unescape(x) for x in paths], "message": "From Studio"}, timeout=120)
        out = remote(g + "log -1 --format='%an|%ae|%s' main; " + g + "ls-tree -r --name-only main").stdout
        check(f"pushed: {out.splitlines()[:1]}", "Committed" in r.text and f"{c.user}|" in out.lower().replace("poldrix ", "") + out or "From Studio" in out, out[:400] + strip(r.text)[-300:])
        check("nobody's address", "@example.invalid" not in out and "README.md" in out and "queries/" in out, out[:300])
        remote("docker exec -i poldrix-test-git python -", stdin=f"import subprocess; g=['git','--git-dir','/srv/git/ws.git']; f=[x for x in subprocess.run([*g,'ls-tree','-r','--name-only','main'],capture_output=True,text=True).stdout.splitlines() if 'lgq' in x][0]; d=subprocess.run([*g,'show','main:'+f],capture_output=True).stdout.replace(b'SELECT 42',b'SELECT 43'); subprocess.run([*g,'fast-import','--quiet'],input=b'commit refs/heads/main\\ncommitter x <x@x> 2000000000 +0000\\ndata 4\\nhub!\\nfrom refs/heads/main^0\\nM 100644 inline '+f.encode()+b'\\ndata %d\\n'%len(d)+d+b'\\n')")
        t = c.s.get(f"{W}/git").text
        check("a change there is seen", "Changed in the repository" in t, strip(t)[:600])
        p2 = re.search(r'name="path" value="(queries/[^"]+)"', t)[1]
        r = c.s.post(f"{W}/git/update", headers=O, data={"path": html.unescape(p2)}, timeout=120)
        check("brought in", "Updated." in r.text and "SELECT 43" in remote(f"docker exec poldrix-studio-1 python -c \"import sqlite3; print(sqlite3.connect('/data/studio.db').execute(\\\"select sql from queries where name='lgq {c.run}'\\\").fetchall())\"").stdout, strip(r.text)[:300])
        time.sleep(1)
        c.s.get(H)
        check("and kept in the workspace's own history", "SELECT 43" in remote(f"docker exec poldrix-studio-1 git --git-dir /data/git/{c.pid}.git log -p main").stdout)
        check("the repository's log", "hub!" in c.s.get(f"{W}/git").text)
        check("the token isn't in Studio's files or logs", tok not in remote(f"docker exec poldrix-studio-1 sh -c 'grep -rl {tok} /data/git 2>/dev/null; true'; docker logs --since 5m poldrix-studio-1 2>&1 | grep -c {tok}; true").stdout.replace("0\n", ""))
        c.s.post(f"{W}/git/unlink", headers=O)
        check("unlinked: its copy is gone", "No such" in remote(f"docker exec poldrix-studio-1 ls /data/git/ext/{c.pid}.git 2>&1; true").stdout)
    else:
        print("  (no git server: scripts/test-git.sh start)")
    r = c.s.get(H)
    check("the history page still works", r.status_code == 200)


def history_admin(c: Ctx):
    """Taking things out of a workspace's history: search, one item, wiping (workspace admins)."""
    O, W, h = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", c.studio_token(c.user)
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    A_, G = f"{W}/settings/history", f"docker exec poldrix-studio-1 git --git-dir /data/git/{c.pid}.git "
    everything = lambda: remote("(" + G + "cat-file --batch-all-objects --batch; " + G + "log --all --format=%B) | tr -cd '[:print:]\\n'").stdout
    put = lambda n, src, out="": requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{n}", headers=h, data=json.dumps({"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": [{"id": "a", "cell_type": "code", "metadata": {}, "outputs": [{"output_type": "stream", "name": "stdout", "text": out}] if out else [], "execution_count": 1, "source": src}]}).encode())
    z, nb, nb2 = f"zebra{c.run}", f"Ha {c.run}.ipynb", f"Hb {c.run}.ipynb"
    put(nb, f"x = '{z}'")
    put(nb2, "print('other')")
    c.s.get(f"{W}/history")
    c.s.post(f"{W}/history/version", headers=O, data={"name": "Keep me"})
    put(nb, "x = 1")
    put(nb2, "print(2)", out=z)
    c.s.get(f"{W}/history")
    check("settings lead there", "/settings/history" in c.s.get(f"{W}/settings").text)
    t = c.s.post(f"{A_}/search", headers=O, data={"text": z}, timeout=120).text
    f = strip(t[t.index('id="found"'):t.index("Remove one item")]) if 'id="found"' in t else strip(t)
    check("search: where it was, and outputs now", "history of 1 item" in f and f"Ha {c.run}" in f and f"Hb {c.run}" in f and "still in it" in f, f[:500])
    p_ = html.unescape(re.search(r'name="path" value="(notebooks/Ha[^"]+)"', t)[1])
    # who may
    c.ensure_user(c.user2, False)
    mid = ""
    for role in (None, "viewer", "contributor", "member"):
        s = requests.Session()
        c.login(s, f"{STUDIO}/login", c.user2)
        if role:
            if not mid:
                c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": role})
                mid = f"oidc~{c.kc_ids[c.user2]}"
            else:
                c.s.post(f"{W}/members/role", headers=O, data={"member": mid, "role": role})
            if role != "viewer":
                for _ in range(20):                                 # (permission checks are cached for some seconds)
                    if "/new/notebook" in s.get(W).text:
                        break
                    time.sleep(3)
                check(f"{role}: it counts (may change things)", "/new/notebook" in s.get(W).text)
                if role == "member":
                    time.sleep(16)
                    check("member: may manage people", 'name="email"' in s.get(f"{W}/settings").text)
            check(f"as {role}", s.get(W).status_code == 200 and c.ws_name in s.get(W).text)
        bodies = [s.get(A_).text, s.post(f"{A_}/search", headers=O, data={"text": z}).text, s.post(f"{A_}/remove", headers=O, data={"path": p_, "reason": "because"}).text, s.post(f"{A_}/wipe", headers=O, data={"confirm_name": c.ws_name, "reason": "because"}).text]
        check(f"{role or 'outsider'}: refused", not any("What this doesn" in b for b in bodies) and z in everything(), strip(bodies[0])[-200:])
    r = c.s.post(f"{A_}/remove", headers=O, data={"path": p_, "reason": f"it was {z}", "text": z}).text
    check("a reason with the text is refused", "stays visible" in html.unescape(r))
    check("no reason is refused", "Say why" in c.s.post(f"{A_}/remove", headers=O, data={"path": p_, "reason": " "}).text)
    r = c.s.post(f"{A_}/remove", headers=O, data={"path": p_, "reason": "customer data", "text": z}, timeout=120).text
    e = everything()
    check("removed: out of every object", z not in e and "Past of Ha" in e and "x = 1" in e, strip(r)[-400:])
    check("the version and the other item stay", "Keep me" in c.s.get(f"{W}/history").text and "other" in e)
    check("and the search afterwards says so", "is out of the history" in r and "In the history of 0" in strip(r) or "In the history of" in strip(r) and "of 0 item" in strip(r), strip(r)[:600])
    check("the notebook is as it was", "x = 1" in requests.get(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{nb}", headers=h).text)
    # wiping, with an external repository
    key = "AKIA" + "ABCDEFGHIJKLMNOP"
    put(nb, f"k = '{key}'")
    tok, linked = "", "Up" in remote("docker ps --filter name=poldrix-test-git --format '{{.Status}}'").stdout
    if linked:
        tok = remote("cat ~/.poldrix-test-git.token").stdout.strip()
        c.s.post(f"{W}/git/link", headers=O, data={"repo": "http://poldrix-test-git:8080/empty.git", "branch": "main", "folder": "", "token": tok, "username": "tester"}, timeout=60)
        check("linked", "poldrix-test-git/empty" in c.s.get(f"{W}/git").text)
    t = c.s.get(A_).text
    check("what would be kept is said first", "an access key (AWS)" in strip(t))
    name = html.unescape(re.search(r"Type <code>([^<]+)</code>", t)[1])
    check("not with another name", "to confirm" in c.s.post(f"{A_}/wipe", headers=O, data={"confirm_name": "x", "reason": "customer data"}).text and "Keep me" in c.s.get(f"{W}/history").text)
    r = c.s.post(f"{A_}/wipe", headers=O, data={"confirm_name": name, "reason": "customer data"}, timeout=120).text
    e = everything()
    check("wiped: one commit with everything as it is", "The history is wiped" in r and "print('other')" not in e and key in e and "print(2)" in e and "Past of" not in e and remote(G + "rev-list --all --count").stdout.strip() == "1", strip(r)[:400])
    check("it says who and why", re.search(r"History wiped by .*customer data", c.s.get(f"{W}/history").text))
    check("no leftovers", remote(f"docker exec poldrix-studio-1 sh -c 'ls /data/git | grep {c.pid}'").stdout.split() == [f"{c.pid}.git"])
    if linked:
        check("unlinked, its copy and token gone", "any git server" in c.s.get(f"{W}/git").text and "No such" in remote(f"docker exec poldrix-studio-1 ls /data/git/ext/{c.pid}.git 2>&1; true").stdout and remote(f"docker exec poldrix-studio-1 python -c \"import sqlite3; print(sqlite3.connect('/data/studio.db').execute(\\\"select count(*) from git_links where project_id='{c.pid}'\\\").fetchone()[0])\"").stdout.strip() == "0")
    a = strip(c.s.get(f"{W}/audit").text)
    check("in the audit log, with the reason", "Wiped the history" in a and "customer data" in a and "Took an item out of the history" in a and z not in a, a[:400])
    check("nothing of it in the logs", z not in remote("docker logs --since 10m poldrix-studio-1 2>&1").stdout)
    put(nb, "x = 2")
    check("and it goes on by itself", "x = 2" in (c.s.get(f"{W}/history") and everything()))
    # a notebook's own versions: deleting it, for good, and making it again
    put(nb2, f"v = '{z}'")
    c.s.post(f"{W}/nb/{requests.utils.quote(nb2)}/versions", headers=O, data={"name": "named"})
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"notebook:{nb2}"})
    b = c.s.get(f"{W}/recycle").text
    for rid in set(re.findall(r"recycle/(\d+)/purge", b)):
        c.s.post(f"{W}/recycle/{rid}/purge", headers=O)
    put(nb2, "fresh = 1")
    n = remote(f"docker exec poldrix-studio-1 python -c \"import sqlite3; print(sqlite3.connect('/data/studio.db').execute(\\\"select count(*) from nb_versions where project_id='{c.pid}' and name<>'{nb}' and note='named'\\\").fetchone()[0])\" 2>&1; true").stdout.strip()
    v = c.s.get(f"{W}/nb/{requests.utils.quote(nb2)}/versions").text
    check("a notebook made again starts without its old versions", z not in v and ">named<" not in v, strip(v)[:300] + n)


def finder(c: Ctx):
    """Search everywhere, favorites, opened last; starred workspaces pinned in the menu."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    nav = lambda s, url=f"{STUDIO}/catalog": s.get(url).text.split('id="nav-more"', 1)[-1].split("</aside>", 1)[0]
    check("not pinned yet", f'class="nav-item nav-pin' not in nav(c.s) or f'href="/w/{c.pid}"' not in nav(c.s))
    r = c.s.post(f"{STUDIO}/workspaces/{c.pid}/pin", headers=O, data={"on": "1"})
    check("starred on the Workspaces page", r.ok and f'action="/workspaces/{c.pid}/pin"' in r.text and 'aria-pressed="true"' in r.text, text(r)[-300:])
    m = nav(c.s, W)
    check("pinned under Workspaces in the menu, and marked when open", re.search(r'class="nav-item nav-pin active" href="/w/' + c.pid + '"', m), m[:600])
    s2 = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s2, f"{STUDIO}/login", c.user2)
    check("someone else's menu doesn't have it", f'href="/w/{c.pid}"' not in nav(s2))
    check("nor can they star a workspace they aren't in", s2.post(f"{STUDIO}/workspaces/{c.pid}/pin", headers=O, data={"on": "1"}).status_code >= 400
          and f'href="/w/{c.pid}"' not in nav(s2))
    c.s.post(f"{STUDIO}/workspaces/{c.pid}/pin", headers=O, data={"on": ""})
    check("unstarred: gone from the menu", f'href="/w/{c.pid}"' not in nav(c.s))
    c.s.post(f"{W}/queries", headers=O, data={"name": f"Findme {c.run}", "target": f"lakehouse:{c.lh}", "sql": "SELECT 1"})
    f = lambda s, q: s.get(f"{STUDIO}/find", params={"q": q}).json()["items"]
    t0 = time.time()
    while time.time() - t0 < 90 and not any(r["type"] == "query" for r in f(c.s, f"findme {c.run}")):
        time.sleep(5)
    r = f(c.s, f"findme {c.run}")
    check(f"a query is found ({time.time() - t0:.0f} s)", r and r[0]["type"] == "query", str(r)[:300])
    u = r[0]["url"]
    check("the workspace, its lakehouse and pages", any(x["type"] == "workspace" for x in f(c.s, c.ws_name)) and any(x["type"] == "lakehouse" for x in f(c.s, c.lh)) and any(x["url"] == "/catalog" for x in f(c.s, "catalog")))
    check("admin pages only for admins", not any(x["url"].startswith("/admin") for x in f(c.s, "audit log")))
    s2 = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s2, f"{STUDIO}/login", c.user2)
    check("somebody else finds none of it", not f(s2, f"findme {c.run}") and not f(s2, c.ws_name), str(f(s2, c.ws_name))[:200])
    page_ = c.s.get(STUDIO + u).text
    check("the page has a star and the search box", 'id="star"' in page_ and 'id="finder"' in page_)
    star = lambda s, url, on="1": s.post(f"{STUDIO}/find/star", headers=O, data={"url": url, "on": on}).json()["on"]
    check("starred", star(c.s, u) is True and 'aria-pressed="true"' in c.s.get(STUDIO + u).text)
    check("not by somebody without access, nor an address elsewhere", star(s2, u) is False and star(c.s, "https://example.com/") is False)
    h = c.s.get(f"{STUDIO}/find/home").text
    check("on Home: favorites (what was opened last is in the menu's Recent tabs)", "Favorites" in h and "Opened last" not in h and h.count(f"Findme {c.run}") == 1, h[:300])
    check("nothing typed: what's the person's", any(x["url"] == u and x["star"] for x in f(c.s, "")))
    check("a forged site can't star", c.s.post(f"{STUDIO}/find/star", headers={"Origin": "https://evil.example"}, data={"url": u, "on": ""}).status_code == 403)
    check("unstarred", star(c.s, u, "") is False and f"Findme {c.run}" not in c.s.get(f"{STUDIO}/find/home").text)
    check("signed out: no", requests.get(f"{STUDIO}/find", params={"q": "x"}, allow_redirects=False).status_code in (302, 303, 307, 401))


def delete_steps(c: Ctx):
    """Pipeline steps: Delete data (files, a table) and Eventhouse SQL."""
    O, W, api = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", f"{STUDIO}/api/v1"
    put = lambda path, name: c.s.post(f"{W}/lh/{c.lh}/files/upload", headers={**O, "HX-Request": "true"}, data={"path": path}, files={"files": (name, b"a")})
    ls = lambda path: c.s.get(f"{W}/lh/{c.lh}/files", params={"path": path}, headers={"HX-Request": "true"}).text
    for p_, n in (("ds", "a.csv"), ("ds", "b.csv"), ("ds", "c.json"), ("ds/sub", "d.csv"), ("dskeep", "e.csv")):
        put(p_, n)
    c.s.post(f"{W}/realtime/enable", headers=O)
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    t = c.sql(f"CREATE TABLE {c.lh}.bronze.ds_t AS SELECT * FROM (VALUES 1, 2, 3) AS t(x)")
    check("a table to empty", c.count("bronze.ds_t") == 3, t[-300:])

    def go(steps, params=None, name="ds"):
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"{name} {secrets.token_hex(2)}", "schedule": "", "steps": steps, "settings": {"parameters": [{"name": k, "default": v} for k, v in (params or {}).items()]}})
        if r.status_code != 200:
            return "refused", r.text
        i = r.json()["url"].rsplit("/", 1)[1]
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O, data={f"p.{k}": v for k, v in (params or {}).items()})
        t0, st, t = time.time(), "", ""
        while time.time() - t0 < 200:
            t = c.s.get(r.url).text
            m = re.search(r'class="status ([a-z_]+)[^"]*"', t)
            st = m[1] if m else ""
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", (re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S) or [t])[-1]))
    d = lambda what, **k: {"kind": "delete", "name": k.pop("name", "del"), "lakehouse": c.lh, "source_url": what, **k}
    st, log_ = go([d("Files/ds/*.csv"), d("bronze.ds_t", name="tab"), {"kind": "eventhouse", "name": "eh", "sql": "CREATE TABLE IF NOT EXISTS ds_eh (x int); SELECT 41 + 1 AS n"},
                   {"kind": "set", "name": "s", "variable": "v", "value": "del={{ steps.del.deleted }} tab={{ steps.tab.deleted }} eh={{ steps.eh.value }} row={{ steps.eh.row.n }}"}])
    check("the run succeeds", st == "success", log_[-2600:])
    check("outputs: files, rows and the query's value", "del=2 tab=3 eh=42 row=42" in log_, log_[-2600:])
    t = ls("ds")
    check("only the matching files are gone", "a.csv" not in t and "c.json" in t and "sub" in t and "e.csv" in ls("dskeep"), re.sub(r"<[^>]+>", " ", t)[:300])
    check("the table is empty", c.count("bronze.ds_t") in (0, "0"), str(c.count("bronze.ds_t")))
    st, log_ = go([d("Files/{{ folder }}/")], {"folder": ""})
    check("an empty variable deletes nothing", st in ("refused", "failure") and "e.csv" in ls("dskeep") and "c.json" in ls("ds"), log_[-400:])
    st, log_ = go([d("Files/ds/", value="{{ days }}")], {"days": ""})
    check("empty days delete nothing", st in ("refused", "failure") and "c.json" in ls("ds"), st + log_[-300:])
    st, log_ = go([d("Files/ds/", value="{{ days }}")], {"days": "30"})
    check("days by a variable", st == "success" and "0 file(s) deleted" in log_ and "c.json" in ls("ds"), log_[-300:])
    c.sql(f"INSERT INTO {c.lh}.bronze.ds_t VALUES 1")
    r = requests.post(f"{api}/lakehouses/{c.lh}/delete", headers={"Authorization": c.studio_token(c.user)["Authorization"]}, json={"what": "bronze.ds_t", "days": "30"})
    check("a table isn't emptied with an age", r.status_code == 400 and c.count("bronze.ds_t") == 1, r.text[:200])
    check("an empty age is refused", requests.post(f"{api}/lakehouses/{c.lh}/delete", headers={"Authorization": c.studio_token(c.user)["Authorization"]}, json={"what": "Files/ds/", "days": ""}).status_code == 400 and "c.json" in ls("ds"))
    st, log_ = go([d("Files/ds/", value="30")])
    check("nothing older than 30 days", st == "success" and "0 file(s) deleted" in log_ and "c.json" in ls("ds"), log_[-400:])
    st, log_ = go([d("Files/{{ folder }}/")], {"folder": "ds"})
    check("a folder by a variable", st == "success" and "2 file(s) deleted" in log_ and "e.csv" in ls("dskeep"), log_[-400:])
    st, log_ = go([{"kind": "eventhouse", "name": "eh", "sql": "SELECT * FROM nope_nope"}])
    check("a wrong statement fails the step", st == "failure" and "nope_nope" in log_, log_[-400:])
    h, b = {"Authorization": c.studio_token(c.user)["Authorization"]}, {"what": "Files/dskeep/"}
    c.ensure_user(c.user2, False)
    c.login(requests.Session(), f"{STUDIO}/login", c.user2)
    h2 = {"Authorization": c.studio_token(c.user2)["Authorization"]}
    rs = [requests.post(f"{api}/lakehouses/{c.lh}/delete", headers=h2, json=b), requests.post(f"{api}/workspaces/{c.pid}/eventhouse/sql", headers=h2, json={"sql": "select 1"})]
    check("somebody outside the workspace can't", [r.status_code for r in rs] == [404, 404] and "e.csv" in ls("dskeep"), str([(r.status_code, r.text[:200]) for r in rs]))
    c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
    rs = [requests.post(f"{api}/lakehouses/{c.lh}/delete", headers=h2, json=b), requests.post(f"{api}/workspaces/{c.pid}/eventhouse/sql", headers=h2, json={"sql": "DELETE FROM ds_eh"})]
    check("a viewer neither", rs[0].status_code == 403 and rs[1].status_code == 400 and "e.csv" in ls("dskeep"), str([(r.status_code, r.text[:200]) for r in rs]))
    for bad in ("Files/", "Files//", "Files/../x", "Files/*", "system.x"):
        check(f"refused: {bad}", requests.post(f"{api}/lakehouses/{c.lh}/delete", headers=h, json={"what": bad}).status_code == 400)
    check("in the audit log", "Deleted data" in c.s.get(f"{W}/audit").text)


def usage(c: Ctx):
    """Report usage (from Superset's log) and an eventstream's events over time."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    r = c.s.post(f"{W}/reports", headers=O, data={"title": f"Usage {c.run}"})
    dash = re.search(r"/report/(\d+)", r.url + r.text)[1]
    t = strip(c.s.get(f"{W}/report-usage").text)
    if NATIVE:                                                   # (making one opens it: the first time)
        check("a new report, opened once", f"Usage {c.run}" in t and "not opened in 90 days" not in t, t[-400:])
        c.s.get(f"{W}/report/{dash}")
    else:
        check("a report nobody opened", f"Usage {c.run}" in t and "not opened in 90 days" in t, t[-400:])
        m = re.search(r'src="([^"]*poldrix/go[^"]*)"', c.s.get(f"{W}/report/{dash}").text)
        for _ in range(2):
            c.login(c.s, html.unescape(m[1]), c.user)
    for _ in range(10):
        t = c.s.get(f"{W}/report-usage").text
        if "not opened in" not in t:
            break
        time.sleep(2)
    check("opened twice, by whom (an admin sees it)", re.search(r"<b>2</b>", t) and "Who (1)" in t and (c.user in t.lower() or "poldrix tester" in t.lower()), strip(t)[-500:])
    s2 = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s2, f"{STUDIO}/login", c.user2)
    check("not somebody outside", f"Usage {c.run}" not in s2.get(f"{W}/report-usage").text)
    c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
    check("nor a viewer", "Last opened" not in s2.get(f"{W}/report-usage").text)
    mid = f"oidc~{c.kc_ids[c.user2]}"
    r = c.s.post(f"{W}/members/role", headers=O, data={"member": mid, "role": "contributor"})
    for _ in range(20):                                 # (permission checks are cached for some seconds)
        if "/new/notebook" in s2.get(W).text:
            break
        time.sleep(3)
    sel = re.search(re.escape(mid) + r'".*?<option selected>(\w+)', c.s.get(f"{W}/settings").text, re.S)
    check("the role is a contributor now", sel and sel[1] == "contributor", (sel[1] if sel else "") + strip(r.text)[-300:])
    t = s2.get(f"{W}/report-usage").text
    check("a contributor: counts, no names", "<b>2</b>" in t and "Who (" not in t and c.user not in t.split("<h1>")[-1].split("<footer")[0].lower(), (t.split("<h1>")[-1][:1500]))
    # events over time
    c.s.post(f"{W}/realtime/enable", headers=O)
    c.s.post(f"{W}/realtime/topics", headers=O, data={"name": "flow"})
    r = c.s.post(f"{W}/eventstreams/flow/keys", headers=O, data={"label": "k"})
    key = re.search(r'id="evt-key">([^<]+)<', r.text)[1]
    r = requests.post(f"{STUDIO}/api/v1/events", headers={"Authorization": f"Bearer {key}"}, json=[{"i": i} for i in range(37)])
    check("events sent", r.status_code in (200, 202) and r.json()["accepted"] == 37, r.text[:200])
    for k in ("hour", "day", "week", "nonsense"):
        t = c.s.get(f"{W}/eventstreams/flow/flow", params={"range": k}).text
        check(f"{k}: all of them, in the last slots", "<b>37</b>" in t and t.count('class="hit"') == {"hour": 60, "week": 56}.get(k, 96), strip(t)[:300])
    check("on the stream's page", "/flow/flow" in c.s.get(f"{W}/eventstreams/flow").text)
    check("not another's", "<b>37</b>" not in requests.get(f"{W}/eventstreams/flow/flow").text)
    # event keys of people who left: admins decide
    left = lambda: (c.s.get(f"{W}/settings").text.split('id="left-keys"', 1)[1:] or [""])[0].split("</table>")[0]
    keys2 = []
    for label in (f"kept {c.run}", f"gone {c.run}"):
        r = s2.post(f"{W}/eventstreams/flow/keys", headers=O, data={"label": label})
        keys2.append(re.search(r'id="evt-key">([^<]+)<', r.text)[1])
    check("a contributor's keys: no note", f"kept {c.run}" not in left())
    c.s.post(f"{W}/members/role", headers=O, data={"member": mid, "role": "viewer"})
    t = left()
    check("a viewer now: their keys shown to admins", f"kept {c.run}" in t and f"gone {c.run}" in t and c.user2 in t, t[:400])
    kid = lambda label: re.search(r"poldrix_evt_(\w+)_…</code></small></div></td>\s*<td><a[^>]*>flow</a>", t.split(label, 1)[1])[1]
    c.s.post(f"{W}/eventkeys/{kid(f'kept {c.run}')}/keep", headers=O)
    c.s.post(f"{W}/members/remove", headers=O, data={"member": mid})
    t = left()
    check("kept: no longer asked about", f"kept {c.run}" not in t and f"gone {c.run}" in t, t[:400])
    c.s.post(f"{W}/eventkeys/{kid(f'gone {c.run}')}/revoke", headers=O)
    check("revoked: gone from the note", f"gone {c.run}" not in left())
    send = lambda k: requests.post(f"{STUDIO}/api/v1/events", headers={"Authorization": f"Bearer {k}"}, json=[{"i": 1}]).status_code
    check("the kept key still sends, the revoked one doesn't", send(keys2[0]) in (200, 202) and send(keys2[1]) in (401, 403), f"{send(keys2[0])} {send(keys2[1])}")
    s2.post(f"{W}/eventstreams/flow/keys", headers=O, data={"label": "x"})
    check("...and someone who left can't make one", f">x<" not in c.s.get(f"{W}/eventstreams/flow").text)


def git_clone(c: Ctx):
    """git clone of a workspace's history with a personal access token."""
    import tempfile
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"

    def pat(s, user):
        r = s.post(f"{STUDIO}/tokens", headers=O, data={"label": "clone", "days": "30"})
        m = re.search(r'<form[^>]*action="([^"]+)"[^>]*>(?:(?!</form>).)*name="accept"', r.text, re.S)
        if 'kc-form-login' in r.text:
            r = s.post(html.unescape(re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', r.text)[1]), data={"username": user, "password": c.password, "credentialId": ""})
        elif m:
            r = s.post(html.unescape(m[1]), data={"accept": "Yes"})
        m = re.search(r"(poldrix_pat_[a-z0-9]{10}_[A-Za-z0-9_-]+)", r.text)
        return m[1] if m else ""
    tok = pat(c.s, c.user)
    check("a token", tok)
    c.s.post(f"{W}/queries", headers=O, data={"name": f"Cloned {c.run}", "target": f"lakehouse:{c.lh}", "sql": "SELECT 4711"})
    check("the address is on the history page", f"{STUDIO}/git/{c.pid}.git" in c.s.get(f"{W}/history").text)
    with tempfile.TemporaryDirectory() as d:
        def git(*a, pw=tok, p=c.pid):
            env_ = {"PATH": os.environ["PATH"], "HOME": d, "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_COUNT": "2", "GIT_CONFIG_KEY_0": "credential.helper", "GIT_CONFIG_VALUE_0": "", "GIT_CONFIG_KEY_1": "http.extraHeader",
                    "GIT_CONFIG_VALUE_1": "Authorization: Basic " + __import__("base64").b64encode(f"x:{pw}".encode()).decode()}
            return subprocess.run(["git", *[x.replace("URL", f"{STUDIO}/git/{p}.git") for x in a]], capture_output=True, text=True, timeout=90, env=env_)
        r = git("clone", "-q", "URL", f"{d}/c")
        files = subprocess.run(["git", "-C", f"{d}/c", "ls-files"], capture_output=True, text=True).stdout
        check("cloned, with what was made a moment ago", r.returncode == 0 and f"Cloned {c.run}.sql" in files, r.stderr[-300:] + files[:200])
        check("the text", "SELECT 4711" in open(f"{d}/c/queries/Cloned {c.run}.sql").read())
        subprocess.run(["git", "-C", f"{d}/c", "-c", "user.name=x", "-c", "user.email=x@x", "commit", "-q", "--allow-empty", "-m", "x"], check=True)
        r = git("-C", f"{d}/c", "push", "URL", "HEAD:main")
        check("nothing can be pushed", r.returncode != 0 and "403" in r.stderr, r.stderr[-200:])
        check("not with a made-up token, nor without", git("ls-remote", "URL", pw="poldrix_pat_aaaaaaaaaa_" + "b" * 43).returncode != 0 and requests.get(f"{STUDIO}/git/{c.pid}.git/info/refs?service=git-upload-pack").status_code == 401)
        check("a browser's session isn't enough", c.s.get(f"{STUDIO}/git/{c.pid}.git/info/refs?service=git-upload-pack").status_code == 401)
        for p in ("ext%2F" + c.pid, "00000000-0000-0000-0000-00000000dead", "..%2Fstudio"):
            check(f"not {p[:12]}", git("ls-remote", "URL", p=p).returncode != 0)
        s2 = requests.Session()
        c.ensure_user(c.user2, False)
        c.login(s2, f"{STUDIO}/login", c.user2)
        tok2 = pat(s2, c.user2)
        check("somebody outside can't", tok2 and git("ls-remote", "URL", pw=tok2).returncode != 0)
        c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
        for _ in range(15):                                 # (the history holds definitions as they are: contributors and up)
            r = git("ls-remote", "URL", pw=tok2)
            if "Contributors and up" in r.stderr:
                break
            time.sleep(3)
        check("a viewer can't, and is told who can", r.returncode != 0 and "Contributors and up" in r.stderr, r.stderr[-200:])
        c.s.post(f"{W}/members/role", headers=O, data={"member": f"oidc~{c.kc_ids[c.user2]}", "role": "contributor"})
        for _ in range(15):
            r = git("ls-remote", "URL", pw=tok2)
            if r.returncode == 0:
                break
            time.sleep(3)
        check("a contributor can", r.returncode == 0, r.stderr[-200:])
        c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{c.kc_ids[c.user2]}"})
        for _ in range(15):
            r = git("ls-remote", "URL", pw=tok2)
            if r.returncode != 0:
                break
            time.sleep(3)
        check("not after leaving", r.returncode != 0)
        tid = tok.split("_")[2]
        c.s.post(f"{STUDIO}/tokens/{tid}/revoke", headers=O)
        check("not with a revoked token", git("ls-remote", "URL").returncode != 0)
        check("in the audit log, without the token", "Cloned the history" in (t := c.s.get(f"{W}/audit").text) and tok not in t and tok not in remote("docker logs --since 5m poldrix-studio-1 2>&1").stdout)


def branch_out(c: Ctx):
    """A new workspace from a moment of another one's history."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    new = ""
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql(f"CREATE OR REPLACE TABLE {c.lh}.bronze.bo AS SELECT * FROM (VALUES 1, 2, 3) AS t(x)")
    c.s.post(f"{W}/queries", headers=O, data={"name": f"Bq {c.run}", "target": f"lakehouse:{c.lh}", "sql": f"SELECT sum(x) FROM {c.lh}.bronze.bo"})
    c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"Bp {c.run}", "schedule": "0 3 * * *", "steps": [{"kind": "sql", "lakehouse": c.lh, "sql": f"DELETE FROM {c.lh}.bronze.bo"}], "settings": {}})
    c.s.get(f"{W}/history")
    c.s.post(f"{W}/history/version", headers=O, data={"name": "To branch"})
    sha = re.search(r'/history/([0-9a-f]{40})">To branch<', c.s.get(f"{W}/history").text)[1]
    c.s.post(f"{W}/queries", headers=O, data={"name": f"Later {c.run}", "target": f"lakehouse:{c.lh}", "sql": "SELECT 1"})
    go = lambda s=c.s, **k: s.post(f"{W}/history/{sha}/branch", headers=O, data={"name": f"Branch {c.run}", "suffix": "br", "data": "shortcuts", **k}, timeout=120)
    try:
        check("the form", "Branch out to a new workspace" in c.s.get(f"{W}/history/{sha}").text)
        check("a wrong ending is refused", "lowercase letters" in strip(go(suffix="A-B").text))
        check("a name that's there too", "already" in strip(go(name=c.ws_name).text))
        s2 = requests.Session()
        c.ensure_user(c.user2, False)
        c.login(s2, f"{STUDIO}/login", c.user2)
        check("somebody outside can't", "Branching out" not in go(s2).text)
        t = go().text
        jid = re.search(r'id="job-(\d+)"', t)
        check("started", jid, strip(t)[-300:])
        for _ in range(60):
            t = c.s.get(f"{STUDIO}/jobs/{jid[1]}").text
            if "running" not in t:
                break
            time.sleep(3)
        m = re.search(r'href="/w/([0-9a-f-]{36})"', t)
        new = m[1] if m else ""
        check("made", new and "success" in t, strip(t)[:600])
        check("nothing left out", " not: " not in strip(t), strip(t)[:600])
        N = f"{STUDIO}/w/{new}"
        t = strip(c.s.get(N).text)
        check("the items as they were then", f"Bq {c.run}" in t and f"Bp {c.run}" in t and f"Later {c.run}" not in t, t[:500])
        check("a lakehouse of its own", f"{c.lh}_br" in t)
        r = c.s.post(f"{N}/lh/{c.lh}_br/sql", data={"query": f"SELECT sum(x) FROM {c.lh}_br.bronze.bo"}, headers={"HX-Request": "true"}).text
        check("with the tables, read-only", re.search(r"<td[^>]*>6</td>", r), strip(r)[:300])
        r = c.s.post(f"{N}/lh/{c.lh}_br/sql", data={"query": f"DELETE FROM {c.lh}_br.bronze.bo"}, headers={"HX-Request": "true"}).text
        check("the first one's data can't be changed through it", c.count("bronze.bo") == 3, strip(r)[:300])
        i = re.search(r'/pipelines/(\d+)"[^>]*>(?:(?!</a>).)*Bp ' + c.run, c.s.get(N).text, re.S)[1]
        t = strip(c.s.get(f"{N}/pipelines/{i}").text)
        check("the pipeline has no schedule", "0 3 * * *" not in t and "03:00" not in t, t[:400])
        r = c.s.post(f"{N}/pipelines/{i}/run", headers=O)
        for _ in range(40):
            st = re.search(r'class="status ([a-z_]+)[^"]*"', c.s.get(r.url).text)
            if st and st[1] in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        check("run there, it doesn't touch the first one's table", c.count("bronze.bo") == 3 and st[1] == "failure", str(st and st[1]))
        check("its history says where it's from", "Branched out from" in c.s.get(f"{N}/history").text)
        check("the first workspace is as it was", f"Later {c.run}" in c.s.get(W).text and f"{c.lh}_br" not in c.s.get(W).text)
    finally:
        if new:
            c.s.post(f"{STUDIO}/w/{new}/delete", headers=O)
            c.s.post(f"{STUDIO}/workspaces/{new}/purge", headers=O, data={"confirm_name": f"Branch {c.run}"}, timeout=300)
            c.s.get(f"{STUDIO}/workspaces")                  # (the notice names it once)
            t = strip(c.s.get(f"{STUDIO}/workspaces").text)
            check("removed again", f"Branch {c.run}" not in t, t[max(0, t.find(f"Branch {c.run}") - 250):][:500])


def anomaly(c: Ctx):
    """Unusual values in a table: found, kept as a query, made into an alert."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    # 60 days: 10 a day (9 to 11), 50 on the day 20 days ago, nothing 7 days ago; b: steady; the newest complete day 40
    t = c.sql(f"""CREATE OR REPLACE TABLE {c.lh}.bronze.an AS
      SELECT CAST(date_add('hour', 9, CAST(date_add('day', -n, current_date) AS timestamp(6))) AS timestamp(6)) AS at, 'a' AS region, CAST(CASE n WHEN 20 THEN 50 WHEN 1 THEN 40 ELSE 9 + n % 3 END AS integer) AS amount
      FROM UNNEST(sequence(0, 60)) AS s(n) WHERE n <> 7
      UNION ALL SELECT CAST(date_add('day', -n, current_date) AS timestamp(6)), 'b', 5 FROM UNNEST(sequence(0, 60)) AS s(n)""")
    check("a table", c.count("bronze.an") == 121, strip(t)[-300:])
    look = lambda s=c.s, **k: s.get(f"{W}/lh/{c.lh}/anomalies", params={"schema": "bronze", "table": "an", "look": "1", "time": "at", "grain": "day", "agg": "sum", "measure": "amount", **k}, timeout=120).text
    bad = lambda t: [strip(x) for x in re.findall(r"<tr>(.*?)</tr>", t[t.index('id="bad"'):], re.S)[1:]] if 'id="bad"' in t else []
    day = lambda n: (__import__("datetime").datetime.now(__import__("datetime").timezone.utc).date() - __import__("datetime").timedelta(days=n)).isoformat()
    t = look(group="region")
    b = bad(t)
    check("per region: the high day, the missing one and yesterday, all in a", [x[:10] for x in b] == [day(1), day(7), day(20)] and all(" a " in x for x in b) and "lower" in b[1] and "higher" in b[0], str(b) + strip(t)[-300:])
    check("today doesn't count (it isn't complete)", not any(day(0) in x for x in b))
    check("drawn per region", t.count('class="anomaly"') == 2)
    b = bad(look(agg="count", measure=""))
    check("rows per day: the missing row", [x[:10] for x in b] == [day(7)], str(b))
    for k in ({"grain": "week"}, {"grain": "month"}, {"grain": "hour"}, {"season": "week"}, {"agg": "avg"}, {"agg": "min"}, {"gaps": "1"}, {"sense": "high"}, {"grain": "hour", "season": "day"}):
        t = look(**k)
        check(f"works: {k}", "unusual of" in strip(t), strip(t)[-400:])
    c.sql(f"CREATE OR REPLACE TABLE {c.lh}.bronze.an2 AS SELECT at AS day, region AS at, amount AS value FROM {c.lh}.bronze.an")
    t = look(table="an2", time="day", group="at", measure="value")
    check("columns called at and value", len(bad(t)) == 3, strip(t)[-300:])
    check("what can't be asked is said", "isn&#39;t one of" in look(grain="x") or "isn't one of" in strip(look(grain="x")))
    f = {"schema": "bronze", "table": "an", "time": "at", "grain": "day", "agg": "sum", "measure": "amount", "group": "region", "sense": "normal", "season": ""}
    r = c.s.post(f"{W}/lh/{c.lh}/anomalies/query", headers=O, data=f)
    check("kept as a query", "/queries/" in r.url, strip(r.text)[-200:])
    sql = html.unescape(re.search(r"<textarea[^>]*>(.*?)</textarea>", r.text, re.S)[1])
    t = strip(c.sql(sql))
    check("the query gives the same", day(20) in t and day(7) in t and day(1) in t, t[-300:])
    t = c.s.post(f"{W}/lh/{c.lh}/anomalies/alert", headers=O, data=f).text
    sql = html.unescape(re.search(r'<textarea[^>]*name="sql"[^>]*>(.*?)</textarea>', t, re.S)[1])
    check("an alert's form, filled in", "moments" in sql and "unusual sum" in html.unescape(t), strip(t)[-300:])
    t = strip(c.sql(sql))
    check("it's about the newest complete day only", day(1) in t and day(20) not in t, t[-300:])
    s2 = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s2, f"{STUDIO}/login", c.user2)
    check("somebody outside can't", "unusual of" not in strip(look(s2)))


def inline_ai(c: Ctx):
    """Suggestions while typing: off by default, the person's own switch, answered by the platform's model."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    ask = lambda s=c.s, **k: s.post(f"{W}/nb/x.ipynb/complete", headers=O, json={"before": "import pandas as pd\ndf = pd.DataFrame({'a': [1, 2]})\n# the average of column a\nprint(df['a'].me", "after": ")", "cells": [], "kernel": "python3", **k}, timeout=60)
    sw = lambda on, s=c.s: s.post(f"{STUDIO}/account/inline-ai", headers=O, data={"on": on})
    check("off by default", ask().status_code == 403)
    check("turned on", sw("1").json() == {"on": True})
    got = ""
    for _ in range(4):                                       # (the model may have to be loaded first)
        t0 = time.time()
        r = ask()
        got = r.json().get("text", "") if r.status_code == 200 else ""
        if got:
            break
        time.sleep(5)
    check(f"a suggestion ({time.time() - t0:.1f} s)", r.status_code == 200 and "an(" in got and "```" not in got, f"{r.status_code} {got!r}")
    check("nothing for nothing", ask(before="", after="").json() == {"text": ""})
    check("odd input is fine", ask(before=5, cells="x").status_code == 200 and c.s.post(f"{W}/nb/x.ipynb/complete", headers=O, data="{").status_code == 400)
    check("too much is refused", ask(before="x" * 2_000_000).status_code == 413)
    s2 = requests.Session()
    c.ensure_user(c.user2, False)
    c.login(s2, f"{STUDIO}/login", c.user2)
    sw("1", s2)
    check("not in a workspace that isn't theirs", ask(s2).status_code != 200 or "text" not in ask(s2).text[:20])
    check("a forged site can't switch it", c.s.post(f"{STUDIO}/account/inline-ai", headers={"Origin": "https://evil.example"}, data={"on": ""}).status_code == 403 and ask().status_code == 200)
    check("turned off", sw("").json() == {"on": False} and ask().status_code == 403)
    check("nothing of it in the logs", "the average of column a" not in remote("docker logs --since 5m poldrix-studio-1 2>&1").stdout)


def audit_renames(c: Ctx):
    """The audit log shows the old and the new name of what's renamed, however it was."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    h, x = c.studio_token(c.user), c.run
    log_ = lambda: strip(c.s.get(f"{W}/audit").text)
    both = lambda a, b: f"old name: {a} · new name: {b}" in log_()
    r = c.s.post(f"{W}/queries", headers=O, data={"name": f"Qa {x}", "target": f"lakehouse:{c.lh}", "sql": "SELECT 1"})
    q = r.url.rsplit("/", 1)[1]
    c.s.post(f"{W}/items/rename", headers=O, data={"ref": f"query:{q}", "name": f"Qb {x}"})
    check("a query", both(f"Qa {x}", f"Qb {x}"), log_()[:600])
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"Pa {x}", "schedule": "", "steps": [{"kind": "wait", "value": "1"}], "settings": {}})
    i = int(r.json()["url"].rsplit("/", 1)[1])
    c.s.post(f"{W}/pipelines/save", params={"id": i}, headers=O, json={"name": f"Pb {x}", "schedule": "", "steps": [{"kind": "wait", "value": "1"}], "settings": {}})
    check("a pipeline saved under another name", both(f"Pa {x}", f"Pb {x}"), log_()[:600])
    nb = lambda n: requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{n}", headers=h, data=json.dumps({"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": []}).encode())
    nb(f"Na {x}.ipynb")
    requests.post(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/Na {x}.ipynb/rename", headers=h, json={"to": f"Nb {x}.ipynb"})
    check("a notebook in JupyterLab", both(f"Na {x}.ipynb", f"Nb {x}.ipynb"), log_()[:600])
    c.s.post(f"{W}/items/rename", headers=O, data={"ref": f"notebook:Nb {x}.ipynb", "name": f"Nc {x}"})
    check("and in Studio", both(f"Nb {x}.ipynb", f"Nc {x}.ipynb"), log_()[:600])
    r = c.s.post(f"{W}/folders", headers=O, data={"name": f"Fa {x}"})
    fid = re.search(r"folder=(\d+)[^>]*>(?:(?!</a>).)*Fa " + x, c.s.get(W).text, re.S)
    c.s.post(f"{W}/folders/{fid[1]}/rename", headers=O, data={"name": f"Fb {x}"})
    check("a folder", both(f"Fa {x}", f"Fb {x}"), log_()[:600])
    r = requests.post(f"{STUDIO}/mcp", headers={**h, "Content-Type": "application/json", "Accept": "application/json, text/event-stream"}, timeout=60,
                      json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "rename_item", "arguments": {"workspace": c.pid, "item_type": "query", "name": f"Qb {x}", "new_name": f"Qc {x}"}}})
    check("over MCP", both(f"Qb {x}", f"Qc {x}"), r.text[:200] + log_()[:400])
    c.s.post(f"{W}/rename", headers=O, data={"name": f"{c.ws_name} r"})
    check("the workspace", both(c.ws_name, f"{c.ws_name} r"), log_()[:600])
    c.s.post(f"{W}/rename", headers=O, data={"name": c.ws_name})
    check("and back", both(f"{c.ws_name} r", c.ws_name), log_()[:600])
    n = log_().count("old name:")
    c.s.post(f"{W}/items/rename", headers=O, data={"ref": f"query:{q}", "name": f"Qc {x}"})
    c.s.post(f"{W}/items/rename", headers=O, data={"ref": f"notebook:Nc {x}.ipynb", "name": " "})
    check("nothing for the same name, or a refused one", log_().count("old name:") == n, log_()[:600])


def default_schema(c: Ctx):
    """A table's name without a schema is in dbo (as on Fabric's SQL endpoint); the AI writes schemas."""
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    for q in ("CREATE SCHEMA IF NOT EXISTS dbo", "CREATE SCHEMA IF NOT EXISTS bronze", "CREATE OR REPLACE TABLE dbo.fact_sale AS SELECT 7 AS amount", "CREATE OR REPLACE TABLE bronze.only_here AS SELECT 8 AS x"):
        c.sql(q)
    check("DESCRIBE fact_sale", "amount" in strip(c.sql("DESCRIBE fact_sale")), strip(c.sql("DESCRIBE fact_sale"))[:300])
    check("SELECT from it", c.count("fact_sale") == 1)
    t = strip(c.sql("SELECT * FROM only_here"))
    check("one in another schema: it's said how", "schema.table" in t and "dbo" in t, t[:300])
    check("with its schema it's found", c.count("bronze.only_here") == 1)
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"ds {c.run}", "schedule": "", "steps": [{"kind": "sql", "name": "q", "lakehouse": c.lh, "sql": "INSERT INTO fact_sale VALUES 9"}], "settings": {}})
    r = c.s.post(f"{W}/pipelines/{r.json()['url'].rsplit('/', 1)[1]}/run", headers=O)
    for _ in range(50):
        st = re.search(r'class="status ([a-z_]+)[^"]*"', c.s.get(r.url).text)
        if st and st[1] in ("success", "failure", "canceled"):
            break
        time.sleep(3)
    check("in a pipeline too", st and st[1] == "success" and c.count("fact_sale") == 2, str(st and st[1]))
    r = c.s.post(f"{W}/sql-ai", headers=O, json={"target": f"lakehouse:{c.lh}", "question": "Show me the structure of the fact_sale table, as a query.", "sql": "", "selection": "", "error": "", "history": []}, timeout=180)
    text_ = "".join(json.loads(x).get("v", "") for x in r.text.splitlines() if x.strip() and json.loads(x).get("t") == "text")
    sqls = re.findall(r"```sql\n(.*?)```", text_, re.S)
    check("the AI's SQL has the schema, and runs", r.status_code == 200 and sqls and all("fact_sale" not in q or "dbo.fact_sale" in q or "'fact_sale'" in q for q in sqls), text_[:500])


def model_time(c: Ctx):
    """Semantic models over time (every answer compared with plain SQL that counts it another way), and inactive relationships."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    h = {**c.studio_token(c.user), "Content-Type": "application/json", "Accept": "application/json, text/event-stream"}

    def tool(tool_name, **a):
        r = requests.post(f"{STUDIO}/mcp", headers=h, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool_name, "arguments": a}}, timeout=120)
        t = r.text
        if t.startswith(("event:", "data:")):
            t = next(ln[5:] for ln in t.splitlines() if ln.startswith("data:"))
        res = json.loads(t).get("result") or {}
        return (None if res.get("isError") else json.loads(res["content"][0]["text"])), t[:700]
    c.sql("CREATE SCHEMA IF NOT EXISTS dbo")
    c.sql("CREATE OR REPLACE TABLE dbo.mt_dates AS SELECT CAST(date_format(d, '%Y%m%d') AS integer) AS key, d AS day, year(d) AS year, quarter(d) AS quarter, month(d) AS month FROM UNNEST(sequence(DATE '2022-01-01', DATE '2024-12-31')) AS t(d)")
    c.sql("CREATE OR REPLACE TABLE dbo.mt_products AS SELECT * FROM (VALUES (1, 'Bikes'), (2, 'Parts'), (3, 'Never sold')) AS t(id, name)")
    c.sql("CREATE OR REPLACE TABLE dbo.mt_sales AS SELECT key AS order_key, CAST(date_format(date_add('day', 20, day), '%Y%m%d') AS integer) AS ship_key, 1 + key % 2 AS product, CAST(1 + key % 97 AS double) AS amount, CAST(key % 13 AS double) AS cost "
          "FROM dbo.mt_dates WHERE key % 7 <> 0 AND NOT (year = 2023 AND month = 5)")
    L = c.lh
    d = {"tables": [{"name": "sales", "table": f"{L}.dbo.mt_sales"}, {"name": "dates", "table": f"{L}.dbo.mt_dates"}, {"name": "products", "table": f"{L}.dbo.mt_products"}],
         "relationships": [{"from": "sales.order_key", "to": "dates.key"}, {"from": "sales.ship_key", "to": "dates.key", "inactive": True}, {"from": "sales.product", "to": "products.id"}],
         "dimensions": [{"name": "ym", "table": "dates", "expression": "date_trunc('month', day)"}],
         "measures": [{"name": "total", "table": "sales", "expression": "sum(amount)"}, {"name": "cost", "table": "sales", "expression": "sum(cost)"}, {"name": "profit", "expression": "[total] - [cost]"},
                      {"name": "margin", "expression": "[profit] / nullif([total], 0)"}, {"name": "shipped", "table": "sales", "expression": "sum(amount)", "use": ["sales.ship_key"]}],
         "views": [{"name": f"mt_by_month_{c.run}", "measures": ["total", "total@ytd", "total@yoy", "shipped"], "by": ["ym"]}], "time": {"date": "dates.day"}}
    out, e = tool("save_semantic_model", workspace=c.pid, name="mt", definition=d)
    check("saved (the time is checked on Trino)", out, e)
    out2, e = tool("save_semantic_model", workspace=c.pid, name="mt2", definition={**d, "time": {"date": "dates.year"}})
    check("a number isn't a date", out2 is None and "date or a timestamp" in e, e)
    norm = lambda rows: sorted(tuple("" if v is None else f"{float(v):.6g}" if re.fullmatch(r"-?\d+(\.\d+)?([eE][-+]?\d+)?", str(v)) else str(v)[:10] for v in (r.values() if isinstance(r, dict) else r)) for r in rows)

    def same(what, measures, by, ref, filters=()):
        a, e1 = tool("query_semantic_model", workspace=c.pid, model="mt", measures=measures, by=by, filters=list(filters), limit=5000)
        b, e2 = tool("run_sql", lakehouse=L, sql=ref, max_rows=5000)
        x, y = norm(a["rows"]) if a else [], norm(b["rows"]) if b else []
        check(f"{what} ({len(y)} rows)", a and b and x == y and y, (e1 if not a else e2 if not b else str([r for r in x if r not in y][:3]) + " / " + str([r for r in y if r not in x][:3])))
    S = "SELECT s.amount, s.cost, d.day, d.year, d.quarter, d.month, p.name FROM dbo.mt_sales s JOIN dbo.mt_dates d ON s.order_key = d.key JOIN dbo.mt_products p ON s.product = p.id"
    M = "(SELECT DISTINCT date_trunc('month', day) AS ym FROM dbo.mt_dates)"
    end = "date_add('day', -1, date_add('month', 1, m.ym))"
    same("as it is, by month", ["total"], ["ym"], f"SELECT date_trunc('month', day), sum(amount) FROM ({S}) GROUP BY 1")
    for t, unit in (("ytd", "year"), ("qtd", "quarter"), ("mtd", "month")):
        same(f"{t} by month", [f"total@{t}"], ["ym"], f"SELECT m.ym, sum(x.amount) FROM {M} m JOIN ({S}) x ON x.day BETWEEN date_trunc('{unit}', m.ym) AND {end} GROUP BY 1")
        same(f"{t} by month and product", [f"total@{t}"], ["ym", "products.name"], f"SELECT m.ym, x.name, sum(x.amount) FROM {M} m JOIN ({S}) x ON x.day BETWEEN date_trunc('{unit}', m.ym) AND {end} GROUP BY 1, 2")
    same("ytd by day around a leap day", ["total@ytd"], ["dates.day"], f"SELECT m.day, sum(x.amount) FROM dbo.mt_dates m JOIN ({S}) x ON x.day BETWEEN date_trunc('year', m.day) AND m.day WHERE m.year = 2024 GROUP BY 1", [{"field": "dates.year", "op": "=", "value": 2024}])
    same("last year by month (a leap month too)", ["total@py"], ["ym"], f"SELECT m.ym, sum(x.amount) FROM {M} m JOIN ({S}) x ON date_trunc('month', x.day) = date_add('year', -1, m.ym) GROUP BY 1")
    same("last year by day: the 29th of February counts the 28th once", ["total@py"], ["dates.day"], f"SELECT m.day, sum(x.amount) FROM dbo.mt_dates m JOIN ({S}) x ON x.day = date_add('year', -1, m.day) GROUP BY 1")
    same("last year by a month's number, all years together", ["total@py"], ["dates.month"], f"SELECT month, sum(amount) FROM ({S}) WHERE year IN (2022, 2023) GROUP BY 1")
    same("the year before, by quarter", ["total@year_before"], ["dates.year", "dates.quarter"], f"SELECT m.year, m.quarter, sum(x.amount) FROM (SELECT DISTINCT year, quarter FROM dbo.mt_dates) m JOIN ({S}) x ON x.year = m.year - 1 GROUP BY 1, 2")
    same("growth by year and product", ["total", "total@yoy"], ["dates.year", "products.name"], f"WITH y AS (SELECT year, name, sum(amount) a FROM ({S}) GROUP BY 1, 2) SELECT a.year, a.name, a.a, (a.a - b.a) / b.a FROM y a LEFT JOIN y b ON b.year = a.year - 1 AND b.name = a.name")
    same("growth of a calculated measure", ["margin@yoy"], ["dates.year"], f"WITH y AS (SELECT year, (sum(amount) - sum(cost)) / sum(amount) a FROM ({S}) GROUP BY 1) SELECT a.year, (a.a - b.a) / b.a FROM y a LEFT JOIN y b ON b.year = a.year - 1")
    same("without any field: up to the last date there is", ["total@ytd", "total@qtd", "total@py"], [], f"SELECT sum(amount) FILTER (WHERE year = 2024), sum(amount) FILTER (WHERE year = 2024 AND quarter = 4), sum(amount) FILTER (WHERE year < 2024) FROM ({S})")
    same("a product as the filter", ["total@ytd"], ["dates.year"], f"SELECT year, sum(amount) FROM ({S}) WHERE name = 'Bikes' GROUP BY 1", [{"field": "products.name", "op": "=", "value": "Bikes"}])
    same("a month as the filter: up to its end", ["total@ytd"], [], f"SELECT sum(amount) FROM ({S}) WHERE year = 2023 AND month <= 3", [{"field": "dates.year", "op": "=", "value": 2023}, {"field": "dates.month", "op": "=", "value": 3}])
    SH = "SELECT s.amount, d.year, d.day FROM dbo.mt_sales s JOIN dbo.mt_dates d ON s.ship_key = d.key"
    same("by the ship date", ["shipped"], ["dates.year"], f"WITH a AS ({SH}) SELECT year, sum(amount) FROM a GROUP BY 1 UNION ALL SELECT NULL, sum(amount) FROM dbo.mt_sales WHERE ship_key > 20241231")
    same("the same, to date", ["shipped@ytd"], ["ym"], f"SELECT m.ym, sum(x.amount) FROM {M} m JOIN ({SH}) x ON x.day BETWEEN date_trunc('year', m.ym) AND {end} GROUP BY 1")
    r = c.s.post(f"{W}/models/{out['id']}/ask", headers=O, json={"measures": ["total", "total@ytd", "total@yoy"], "by": ["dates.year"]})
    check("on its page: as it is, to date and growth", r.ok and r.json()["columns"] == ["year", "total", "total_ytd", "total_yoy"] and "%" in str(r.json()["shown"]) and "_p" in r.json()["sql"], r.text[:400])
    same("the year before, without any field or by product", ["total@year_before"], [], f"SELECT sum(amount) FROM ({S}) WHERE year = 2023")
    same("the year before by month number", ["total@year_before"], ["dates.month"], f"SELECT m.month, x.a FROM (SELECT DISTINCT month FROM dbo.mt_dates) m CROSS JOIN (SELECT sum(amount) a FROM ({S}) WHERE year = 2023) x")
    same("a calculated measure by a column named like one it's made of", ["profit"], ["sales.cost"], "SELECT cost, sum(amount) - sum(cost) FROM dbo.mt_sales GROUP BY 1")
    # a leap day in the year before
    c.sql("CREATE OR REPLACE TABLE dbo.mt_cal AS SELECT d AS day, year(d) AS year, month(d) AS month FROM UNNEST(sequence(DATE '2024-01-01', DATE '2025-12-31')) AS t(d)")
    c.sql("CREATE OR REPLACE TABLE dbo.mt_orders AS SELECT row_number() OVER () AS id, c.day AS order_date, c.year AS order_year, r.region, r.customer FROM dbo.mt_cal c CROSS JOIN (VALUES ('West', 1), ('East', 2)) AS r(region, customer)")
    c.sql("CREATE OR REPLACE TABLE dbo.mt_people AS SELECT * FROM (VALUES (1, 'West'), (2, 'East')) AS t(id, region)")
    c.sql("CREATE OR REPLACE TABLE dbo.mt_lines AS SELECT id AS order_id, order_date AS day, CAST(id % 7 + 10 * customer AS double) AS amount FROM dbo.mt_orders")
    T = lambda *ns: [{"name": n[3:], "table": f"{L}.dbo.{n}"} for n in ns]                                              # noqa: E731
    A = [{"name": "people_count", "table": "people", "expression": "count(*)"}, {"name": "total", "table": "lines", "expression": "sum(amount)"}]
    got, e = tool("save_semantic_model", workspace=c.pid, name="mt_leap", definition={"tables": T("mt_lines", "mt_cal", "mt_people"), "relationships": [{"from": "lines.day", "to": "cal.day"}],
                  "measures": A, "time": {"date": "cal.day"}})
    check("saved though its first measure isn't about the dates", got, e)
    got, e = tool("save_semantic_model", workspace=c.pid, name="mt_head", definition={"tables": T("mt_lines", "mt_orders", "mt_people"), "measures": A, "time": {"date": "orders.order_date"},
                  "relationships": [{"from": "lines.order_id", "to": "orders.id"}, {"from": "orders.customer", "to": "people.id"}],
                  "dimensions": [{"name": "y", "table": "orders", "expression": "year(order_date)"}]})
    check("a date in orders, which have customers of their own", got, e)

    def two(what, model, measures, by, ref, filters=()):
        a, e1 = tool("query_semantic_model", workspace=c.pid, model=model, measures=measures, by=by, filters=list(filters), limit=5000)
        b, e2 = tool("run_sql", lakehouse=L, sql=ref, max_rows=5000)
        x, y = norm(a["rows"]) if a else [], norm(b["rows"]) if b else []
        check(f"{what} ({len(y)} rows)", a and b and x == y and y, (e1 if not a else e2 if not b else str(x[:4]) + " / " + str(y[:4])))
    ln = "SELECT l.amount, l.day, o.region FROM dbo.mt_lines l JOIN dbo.mt_orders o ON l.order_id = o.id"
    two("last year takes the 29th of February along", "mt_leap", ["total@py"], ["cal.year"], "SELECT 2025, sum(amount) FROM dbo.mt_lines WHERE year(day) = 2024 UNION ALL SELECT NULL, NULL WHERE false")
    two("by month too", "mt_leap", ["total@py"], ["cal.month"], "SELECT month(day), sum(amount) FROM dbo.mt_lines WHERE year(day) = 2024 GROUP BY 1")
    two("by day: 28 February counts one day", "mt_leap", ["total@py"], ["cal.day"], "SELECT date_add('year', 1, day), sum(amount) FROM dbo.mt_lines WHERE year(day) = 2024 AND NOT (month(day) = 2 AND day(day) = 29) GROUP BY 1")
    two("orders: to date per customer's region", "mt_head", ["total@ytd"], ["people.region", "y"], f"SELECT region, year(day), sum(amount) FROM ({ln}) GROUP BY 1, 2")
    two("orders: a region as the filter", "mt_head", ["total@py"], ["y"], f"SELECT 2025, sum(amount) FROM ({ln}) WHERE region = 'West' AND year(day) = 2024", [{"field": "people.region", "op": "=", "value": "West"}])
    got, e = tool("query_semantic_model", workspace=c.pid, model="mt_head", measures=["total@ytd"], by=["orders.order_year"])
    check("a stored year is refused over time, with what to do", got is None and "several rows a day" in e, e)
    two("...but not as it is", "mt_head", ["total"], ["orders.order_year"], "SELECT year(day), sum(amount) FROM dbo.mt_lines GROUP BY 1")
    out3, e = tool("publish_semantic_model", workspace=c.pid, model="mt", lakehouse=L, schema="mt_pub")
    check("published", out3, e)
    b, e = tool("run_sql", lakehouse=L, sql=f"TRUNCATE TABLE mt_pub.mt_by_month_{c.run}")
    check("emptying a view says it's one", b is None and "That's a view" in e and "DROP VIEW" in e, e)
    b, e = tool("run_sql", lakehouse=L, sql="TRUNCATE TABLE mt_pub.nothing")
    check("...and what isn't there isn't there", b is None and "does not exist" in e and "is a view" not in e, e)
    b, e = tool("run_sql", lakehouse=L, sql=f"SELECT count(*), count(total_ytd), count(total_yoy) FROM mt_pub.mt_by_month_{c.run}", max_rows=5)
    check("the view over time works", b and str(list(b["rows"][0].values() if isinstance(b["rows"][0], dict) else b["rows"][0])[0]) in ("36", "37"), e)
    b, e = tool("run_sql", lakehouse=L, sql="DROP SCHEMA mt_pub CASCADE")
    check("a schema with dropped things in the recycle bin says so", b is None and "recycle bin" in e and "dropped item" in e, e)
    b, e = tool("run_sql", lakehouse=L, sql=f"DROP VIEW mt_pub.mt_by_month_{c.run}")
    t = c.s.get(f"{W}/lh/{L}/tree").text
    check("the explorer's tree on its own: what's there now", 'id="lh-tree"' in t and "mt_sales" in t and "mt_by_month" not in t.split("Recycle bin")[0] and "<html" not in t, t[:400])
    check("what was dropped already says so", b is None and "dropped already" in e, e)
    t = c.s.get(f"{W}/lh/{L}/tree").text
    check("the explorer lists the recycle bin", "Recycle bin (" in t and f"mt_pub.mt_by_month_{c.run}" in t, t[-900:])
    B = f"{W}/lh/{L}/bin"
    t = c.s.get(B).text
    check("...its pane too, with what can be done", f"mt_by_month_{c.run}" in t and "Delete for good" in t and "Restore" in t, t[:600])
    c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    r = s2.post(f"{B}/empty", headers=O, data={"schema": "mt_pub"})
    check("somebody outside the workspace can't", "Deleted" not in r.text and r.status_code >= 400, f"{r.status_code} {r.text[:150]}")
    one = re.search(r"/bin/([0-9a-f-]{36})/restore[^>]*>\s*<button[^>]*Restore mt_pub\.mt_by_month", t)
    r = c.s.post(f"{B}/{one.group(1)}/restore", headers=O) if one else None
    b, e = tool("run_sql", lakehouse=L, sql=f"SELECT count(*) FROM mt_pub.mt_by_month_{c.run}", max_rows=2)
    check("restored from the pane", r is not None and "Restored" in r.text and b, e if r is not None else t[:900])
    tool("run_sql", lakehouse=L, sql=f"DROP VIEW mt_pub.mt_by_month_{c.run}")
    r = c.s.post(f"{B}/empty", headers=O, data={"schema": "mt_pub"}, timeout=60)
    check("the schema's are deleted for good", "for good" in r.text and f"mt_by_month_{c.run}" not in r.text, r.text[:500])
    b, e = tool("run_sql", lakehouse=L, sql="DROP SCHEMA mt_pub")
    check("then the schema goes", b is not None and "mt_pub" not in c.s.get(f"{W}/lh/{L}/tree").text, e)


def model_build(c: Ctx):
    """The semantic model builder's server side: suggestions, answers of what isn't saved, YAML, drafts, conflicts."""
    O, W, L = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", f"{c.lh}.dbo."
    call = lambda what, s=c.s, **b: s.post(f"{W}/modeling/{what}", headers=O, json=b, timeout=120)                          # noqa: E731
    c.sql("CREATE SCHEMA IF NOT EXISTS dbo")
    c.sql("CREATE OR REPLACE TABLE dbo.dimdate AS SELECT CAST(date_format(d, '%Y%m%d') AS integer) AS datekey, d AS fulldate, year(d) AS year FROM UNNEST(sequence(DATE '2023-01-01', DATE '2024-12-31')) AS t(d)")
    c.sql("CREATE OR REPLACE TABLE dbo.dimproduct AS SELECT * FROM (VALUES (1, 'Bikes'), (2, 'Parts')) AS t(productkey, category)")
    c.sql("CREATE OR REPLACE TABLE dbo.factsales AS SELECT 'SO-' || CAST(datekey AS varchar) AS salesordernumber, datekey AS orderdatekey, CAST(date_format(date_add('day', 20, fulldate), '%Y%m%d') AS integer) AS shipdatekey, 1 + datekey % 2 AS productkey, 2 AS quantity, 9.5e0 AS unitprice, 19e0 AS salesamount FROM dbo.dimdate")
    r = call("columns", tables=[L + t for t in ("factsales", "dimdate", "dimproduct")], taken=[])
    check("tables picked", r.ok and [t["name"] for t in r.json()["tables"]] == ["factsales", "dimdate", "dimproduct"] and "fulldate" in r.json()["columns"]["dimdate"], r.text[:300])
    d = {"tables": r.json()["tables"]}
    r = call("suggest", definition=d)
    sg = r.json().get("suggestions", [])
    check("suggested: relationships with proof, the second date inactive", {(x["item"]["from"], x["item"]["to"], x["item"].get("inactive", False)) for x in sg if x["kind"] == "rel"} ==
          {("factsales.orderdatekey", "dimdate.datekey", False), ("factsales.shipdatekey", "dimdate.datekey", True), ("factsales.productkey", "dimproduct.productkey", False)} and "97" in str(sg), r.text[:900])
    check("...the date table, sums (no prices) and keys to hide", any(x["kind"] == "date" and x["item"]["date"] == "dimdate.fulldate" for x in sg) and {x["item"]["expression"] for x in sg if x["kind"] == "measure"} == {"sum(quantity)", "sum(salesamount)", "count(*)"} and
          any(x["kind"] == "hide" and len(x["item"]) == 3 for x in sg), str(sg)[:900])
    for x in sg:
        if x["kind"] == "date":
            d["time"] = x["item"]
        elif x["kind"] == "hide":
            d["hidden"] = x["item"]
        else:
            d.setdefault("relationships" if x["kind"] == "rel" else "measures", []).append(x["item"])
    d["measures"] += [{"name": "half", "expression": "[total_sales] / 2", "format": ",.2f"}, {"name": "unfinished", "table": "factsales", "expression": "sum("}]
    r = call("run", definition=d, measures=["half", "half@yoy"], by=["dimdate.year"], filters=[{"field": "dimproduct.category", "op": "in", "value": ["Bikes", "Parts"]}], order="dimdate.year", desc=False)
    check("asked before it's saved, with another formula not finished", r.ok and [x[:2] for x in r.json()["rows"]] == [[2023, 365 * 9.5], [2024, 366 * 9.5]] and r.json()["shown"][1][2] == "0.3%", r.text[:500])
    r = call("value", definition=d, name="total_sales")
    check("a measure's value and years", r.ok and r.json()["value"] == "13,889.00" and [y["year"] for y in r.json()["years"]] == [2023, 2024], r.text[:300])
    r = call("value", definition=d, name="unfinished")
    check("what's wrong with a formula", r.status_code == 400 and "brackets" in r.text, r.text[:200])
    r = call("evidence", a=L + "dimproduct.productkey", b=L + "factsales.productkey")
    check("a relationship drawn from the one side is turned round", r.ok and r.json()["swapped"] and "100%" in r.json()["text"], r.text[:300])
    r = call("evidence", a=L + "factsales.quantity", b=L + "factsales.unitprice")
    check("no one side, no relationship", r.status_code == 400 and "duplicates" in r.text, r.text[:200])
    r = call("peek", table=L + "dimproduct", column="category")
    check("a column's values", r.ok and r.json()["values"] == ["Bikes", "Parts"], r.text[:200])
    d["dimensions"] = [{"name": "month", "table": "dimdate", "expression": "date_trunc('month', fulldate)"}]
    r = call("field", definition=d, name="month")
    check("a field's type and values", r.ok and r.json()["type"] == "date" and len(r.json()["values"]) == 6, r.text[:200])
    y = call("code", definition=d, name="built").json()["yaml"]
    r = call("code", yaml=y.replace("formula: sum(\n", "formula: sum(quantity)\n"))
    check("as YAML and back", r.ok and r.json()["name"] == "built" and r.json()["definition"]["hidden"] == d["hidden"] and "formula: '[total_sales] / 2'" in y, r.text[:300] + y[:300])
    for what, b in (("code", {"yaml": "a: &x 1\nb: *x"}), ("suggest", {"definition": {"tables": [{"name": "x", "table": "system.runtime.queries"}]}}), ("peek", {"table": "system.runtime.nodes", "column": "node_id"}),
                    ("columns", {"tables": ["other.dbo.x"]}), ("run", {"definition": {"tables": 5}, "measures": ["x"]}), ("run", {"definition": {**d, "measures": [{"name": "x", "table": "factsales", "expression": "(select 1)"}]}, "measures": ["x"]})):
        r = call(what, **b)
        check(f"refused: {what} {str(b)[:40]}", r.status_code == 400 and r.json().get("error"), f"{r.status_code} {r.text[:200]}")
    r = call("draft", mid=0, name="wip", definition=d)
    check("kept as a draft, on the page for its maker only", r.ok and '"wip"' in c.s.get(f"{W}/models/new").text, r.text[:200])
    d["measures"].pop()
    r = c.s.post(f"{W}/models", headers=O, json={"name": "built", "definition": d})
    mid, was = r.json().get("id"), r.json().get("base")
    check("saved, the draft is gone", r.ok and mid and '"wip"' not in c.s.get(f"{W}/models/new").text, r.text[:300])
    r = c.s.post(f"{W}/models/{mid}", headers=O, json={"name": "built", "definition": d, "base": was})
    now = r.json().get("base")
    r2 = c.s.post(f"{W}/models/{mid}", headers=O, json={"name": "built", "definition": d, "base": was})
    check("what somebody saved meanwhile isn't overwritten unasked", r.ok and now > was and r2.status_code == 409 and r2.json().get("conflict"), f"{r.text[:200]} {r2.text[:200]}")
    page_ = c.s.get(f"{W}/models/{mid}").text
    check("its page", 'id="mb-data"' in page_ and '"total_sales"' in page_ and "model.js" in page_)
    c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
    r, until = None, time.time() + 60
    while time.time() < until and not (r is not None and r.ok):
        r = s2.post(f"{W}/models/{mid}/ask", headers=O, json={"measures": ["total_sales"], "by": ["dimdate.year"]})
        if not r.ok:
            time.sleep(3)
    check("a viewer asks the saved model", r.ok and len(r.json()["rows"]) == 2, r.text[:300])
    t = s2.get(f"{W}/models/{mid}").text
    check("...sees it, also as text, without saving", '"write": false' in t and "total_sales:" in t and "relationships:" in t, t[-600:])
    for what, b in (("run", {"definition": d, "measures": ["half"]}), ("suggest", {"definition": d}), ("draft", {"mid": mid, "definition": d}), ("words", {"definition": d, "words": "x"})):
        r = call(what, s2, **b)
        check(f"...and can't build: {what}", r.status_code in (400, 403, 404) and '"rows"' not in r.text, f"{r.status_code} {r.text[:150]}")
    r = call("words", definition=d, words="the average sales amount per order line", name="")
    check(f"a formula from words: {r.text[:160]}", (r.ok and r.json()["expression"] and r.json()["value"]) or "AI isn't available" in r.text, r.text[:300])
    h = {**c.studio_token(c.user), "Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
    t = requests.post(f"{STUDIO}/mcp", headers=h, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "suggest_semantic_model", "arguments": {"workspace": c.pid, "tables": [L + "factsales", L + "dimproduct"]}}}, timeout=120).text
    check("over MCP: suggestions and the definition", "factsales.productkey" in t and "total_sales" in t and "isError\":true" not in t, t[:400])


def report_coedit(c: Ctx):
    """Another contributor changes a report somebody else made (in Superset only its owners may)."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    text = lambda r: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", r.text)).split())
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.co AS SELECT 2 AS v, 'a' AS k")
    c.login(c.s, f"https://reports.{D}/login/keycloak?next=/", c.user)
    dash = re.search(r"/report/(\d+)", c.s.post(f"{W}/reports", headers=O, data={"title": f"Co {c.run}"}).url).group(1)
    check("a blank name is refused", "name" in text(c.s.post(f"{W}/reports", headers=O, data={"title": "  "})))
    c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)                  # (known to the platform first: then they can be added)
    c.login(s2, f"https://reports.{D}/login/keycloak?next=/", c.user2)
    r = c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "contributor"})
    try:
        for _ in range(20):                                 # (permission checks are cached for some seconds)
            if "/new/notebook" in s2.get(W).text:
                break
            time.sleep(3)
        chart = lambda: s2.post(f"{W}/report/{dash}/charts", headers=O, data={"table": f"{c.lh}.bronze.co", "viz": "pie", "dim": "k", "agg": "SUM", "measure": "v", "name": f"By the other {c.run}"})
        r = chart()
        if "Authorize Superset" in r.text:
            c.login(s2, html.unescape(re.search(r'href="([^"]+)"[^>]*>Authorize Superset', r.text).group(1)), c.user2)
            r = chart()
        check("another contributor adds a chart to it", "Added chart" in r.text, urllib.parse.unquote(r.url)[-400:] + " " + text(r)[:300])
        r = s2.post(f"{W}/report/{dash}/refresh", headers=O, data={"seconds": "60"})
        check("...and sets its refresh", r.ok and "403" not in r.text, text(r)[-300:])
    finally:
        c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{c.kc_ids[c.user2]}"})
        c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"report:{dash}"})


def long_run(c: Ctx):
    """A run longer than its 2-hour sign-in: a 100-minute Wait, then SQL as the run (it must have signed in again).
    Run it alone: another e2e run meanwhile recreates the test user, which ends this one's session (the run itself goes on)."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    steps = [{"kind": "wait", "name": "w", "value": "6000"},
             {"kind": "sql", "name": "after", "lakehouse": c.lh, "sql": "CREATE OR REPLACE TABLE bronze.long_run AS SELECT 1 AS ok",
              "after": json.dumps([{"step": "w", "on": "success"}])}]
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"Long run {c.run}", "schedule": "", "steps": steps, "settings": {"parameters": []}})
    check("a 100-minute pipeline saved", r.status_code == 200, r.text[:300])
    i = r.json()["url"].rsplit("/", 1)[1]
    run = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
    print("  run:", run.url, flush=True)
    st, end = "", time.time() + 125 * 60
    while time.time() < end:
        time.sleep(60)
        try:
            t = c.s.get(run.url, timeout=30).text
            st = run_status(t)
        except Exception as e:
            print("  (poll failed:", type(e).__name__, ")", flush=True)
            continue
        if st in ("success", "failure", "canceled"):
            break
    check("the run finished after 100 minutes", st == "success", st)
    check("...and its SQL ran as the run", "1" in c.sql("SELECT ok FROM bronze.long_run"))


def procs_approvals(c: Ctx):
    """A stored procedure (a saved query with parameters): run with values, by EXEC, and from a pipeline that waits for an approval."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.pr_sales AS SELECT * FROM (VALUES ('north', DATE '2024-01-05', 10), ('north', DATE '2024-03-01', 20), ('south', DATE '2024-02-01', 5)) AS t(region, day, n)")
    c.sql("CREATE OR REPLACE TABLE bronze.pr_log (region varchar, total bigint)")
    body = "INSERT INTO bronze.pr_log SELECT {{ region }}, sum(n) FROM bronze.pr_sales WHERE region = {{ region }} AND day >= {{ since }};\nSELECT count(*) AS logged FROM bronze.pr_log"
    name = f"Log region {c.run}"
    r = c.s.post(f"{W}/queries", headers=O, data={"name": name, "target": f"lakehouse:{c.lh}", "sql": body})
    qid = r.url.rstrip("/").rsplit("/", 1)[1]
    form = {"name": name, "target": f"lakehouse:{c.lh}", "sql": body, "ptype.region": "text", "ptype.since": "date", "pdefault.since": "2024-02-01"}
    r = c.s.post(f"{W}/queries/{qid}", headers=O, data=form)
    t = strip(c.s.get(f"{W}/queries/{qid}").text)
    check("a saved query with parameters", "with them the query is a stored procedure" in t and "EXEC Log_region" in t, t[-900:])
    t = strip(c.s.post(f"{W}/queries/{qid}/run", headers={**O, "HX-Request": "true"}, data={**form, "pvalue.region": "north"}).text)
    check("run with a value (and a default)", "logged" in t and "1" in t, t[:500])
    val = lambda q: strip(c.sql(q))
    check("...the value as a value", "v=20" in val("SELECT 'v=' || cast(total AS varchar) FROM bronze.pr_log WHERE region = 'north'"), val("SELECT * FROM bronze.pr_log"))
    t = strip(c.s.post(f"{W}/queries/{qid}/run", headers={**O, "HX-Request": "true"}, data={**form, "pvalue.region": "x' OR '1'='1", "pvalue.since": "2020-01-01"}).text)
    check("a value can't be SQL", "c=1" in val("SELECT 'c=' || cast(count(*) AS varchar) FROM bronze.pr_log WHERE total IS NOT NULL"), t[:300])
    ex = lambda q: strip(c.s.post(f"{W}/lh/{c.lh}/sql", data={"query": q}, headers={"HX-Request": "true"}, timeout=120).text)
    t = ex(f"EXEC log_region_{c.run.lower()}('south', DATE '2024-01-01')")
    check("EXEC in SQL", "logged" in t and "3" in t, t[:400])
    t = ex(f"EXEC log_region_{c.run.lower()}('south', 'soon')")
    check("...a wrong value said plainly", "a date" in t, t[:300])
    steps = [{"kind": "approval", "name": "ok", "subject": f"Log the east? {c.run}", "body": "Run {{ run_id }}", "value": "1"},
             {"kind": "sql", "name": "log", "lakehouse": c.lh, "sql": f"EXEC log_region_{c.run.lower()}({{{{ steps.ok.by }}}}, since => '2024-01-01')", "after": json.dumps([{"step": "ok", "on": "success"}])}]
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"Approve then log {c.run}", "schedule": "", "steps": steps, "settings": {"parameters": []}})
    check("a pipeline with an approval and EXEC saved", r.status_code == 200, r.text[:300])
    i = r.json()["url"].rsplit("/", 1)[1]
    bad = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"Bad exec {c.run}", "schedule": "", "steps": [{"kind": "sql", "lakehouse": c.lh, "sql": "EXEC nope_nope(1)"}], "settings": {"parameters": []}})
    check("...EXEC of nothing refused on save", bad.status_code != 200 and "no saved query" in bad.text, bad.text[:300])
    try:
        run = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        aid = None
        for _ in range(45):
            t = c.s.get(run.url.split('#')[0]).text
            if m := re.search(r'id="approval-(\d+)"', t):
                aid = m[1]
                break
            time.sleep(4)
        check("the run waits for an approval", aid and "waiting for an answer" in t, strip(t)[-600:])
        r = c.s.post(f"{W}/approvals/{aid}", headers=O, data={"answer": "approve", "comment": "fine"})
        check("not by who started the run", "Somebody else answers" in html.unescape(r.text) and "Approved by" not in strip(r.text), strip(r.text)[-300:])
        c.ensure_user(c.user2, False)
        s2 = requests.Session()
        c.login(s2, f"{STUDIO}/login", c.user2)
        c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "member"})
        for _ in range(20):                                     # (permission checks are cached for some seconds)
            r = s2.post(f"{W}/approvals/{aid}", headers=O, data={"answer": "approve", "comment": "fine"})
            if r.ok and "answer approvals" not in r.text and ("Approved by" in strip(r.text) or aid not in r.text):
                break
            time.sleep(3)
        run = r                                                 # (a run that paused goes on in a new one: the answer leads there)
        check("approved", r.ok and "Approved by" in strip(r.text), strip(r.text)[:300])
        st = ""
        for _ in range(60):
            t = c.s.get(run.url.split('#')[0]).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(4)
        check("...then it went on", st == "success", strip(t)[-800:])
        got = val("SELECT 'c=' || cast(count(*) AS varchar) FROM bronze.pr_log WHERE region = '" + c.user2 + "'")
        check("...with the approver as the value", "c=1" in got, got)
        run = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        for _ in range(45):
            t = c.s.get(run.url.split('#')[0]).text
            if m := re.search(r'id="approval-(\d+)"', t):
                break
            time.sleep(4)
        run = s2.post(f"{W}/approvals/{m[1]}", headers=O, data={"answer": "reject", "comment": "not today"})
        for _ in range(60):
            t = c.s.get(run.url.split('#')[0]).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(4)
        check("rejected: it stops there", st == "failure" and "rejected by" in strip(t) and "not today" in strip(t), strip(t)[-800:])
        run = c.s.post(f"{W}/pipelines/{i}/run", headers=O)         # (deleted while it waits: nobody can answer any more)
        for _ in range(45):
            t = c.s.get(run.url.split('#')[0]).text
            if re.search(r'id="approval-(\d+)"', t):
                break
            time.sleep(4)
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
        name = f"Approve then log {c.run}"
        m = re.search(r'/recycle/(\d+)/restore"[^>]*><button[^>]*aria-label="Restore ' + re.escape(name) + '"', c.s.get(f"{W}/recycle").text)
        c.s.post(f"{W}/recycle/{m[1]}/restore", headers=O, timeout=300)          # (back again, to read its run's page)
        for _ in range(20):
            t = c.s.get(run.url.split('#')[0]).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        check("its pipeline deleted: a run that waits for an answer is canceled", st == "canceled", strip(t)[-600:])
    finally:
        c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{c.kc_ids.get(c.user2, '')}"})
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
        c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"query:{qid}"})


def watched_folder(c: Ctx):
    """A folder that keeps loading into a table: what's there now, and each new file once."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    up = lambda name, data: c.s.post(f"{W}/lh/{c.lh}/files/upload", headers=O, data={"path": "inbox"}, files={"files": (name, data.encode())})
    up("a.csv", "id,v\n1,10\n2,20\n")
    r = c.s.post(f"{W}/lh/{c.lh}/files/load", headers={**O, "HX-Request": "true"}, data={"path": "inbox", "schema": "bronze", "table": f"inbox_{c.run.lower()}", "mode": "append", "watch": "1"})
    go = r.headers.get("HX-Redirect", "")
    check("a pipeline that keeps loading", "/pipelines/" in go, r.text[:300])
    i = go.rsplit("/", 1)[-1]
    def n():
        m = re.search(r"c=(\d+)", c.sql(f"SELECT 'c=' || cast(count(*) AS varchar) FROM bronze.inbox_{c.run.lower()}"))
        return int(m[1]) if m else 0
    try:
        got = 0
        for _ in range(40):
            try:
                got = n()
            except Exception:                              # noqa: BLE001 — (not there yet)
                got = 0
            if got == 2:
                break
            time.sleep(5)
        check("what's there is loaded", got == 2, got)
        up("b.csv", "id,v\n3,30\n")
        for _ in range(60):                                # (new files: about a minute after the last one, and the trigger's round)
            got = n()
            if got == 3:
                break
            time.sleep(5)
        check("a new file goes in by itself, once", got == 3, got)
        t = c.s.post(f"{W}/lh/{c.lh}/files/load", headers={**O, "HX-Request": "true"}, data={"path": "inbox", "schema": "bronze", "table": f"inbox_{c.run.lower()}", "watch": "1"}).text
        check("...and not twice", "already" in t, t[:300])
    finally:
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)


def governance(c: Ctx):
    """Governance kept in Studio (datagov.py): a domain's owner adds the workspace and names a steward; the steward, who isn't a member,
    documents a table, links a glossary term and certifies it, without seeing its data; descriptions land in the table as comments."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    hx = {**O, "HX-Request": "true"}
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.gov_orders AS SELECT * FROM (VALUES (1, 'north', 10.5), (2, 'south', 20.0)) AS t(order_id, region, amount)")
    c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    name = f"E2E domain {c.run}"
    # (platform admins make domains: the test makes it in Studio's store, with the tester as its owner)
    out = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
        "import asyncio; from app import datagov as g; g._dir['at'] = 0\n"
        f"p = asyncio.run(g.person('{c.user}')); d = g.save_domain(None, '{name}', 'Made by the e2e test', 'e2e')\n"
        "g.set_person(d, p, 'owner', True, 'e2e'); print(d)")).stdout.strip()
    did = out.splitlines()[-1] if out else ""
    check("a domain with the tester as owner", did.isdigit(), out[-300:])
    G = f"{STUDIO}/governance"
    tg = f"{G}/t/{c.pid}/{c.lh}/bronze/gov_orders"
    try:
        r = c.s.post(f"{G}/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "1"})
        check("its owner adds the workspace", "is now in" in strip(r.text) or c.ws_name in strip(r.text), strip(r.text)[:300])
        r = c.s.post(f"{G}/domains/{did}/people", headers=O, data={"person": c.user2, "role": "steward"})
        check("...and names a steward", "now a steward" in strip(r.text), strip(r.text)[:300])
        r = s2.get(f"{W}/lh/{c.lh}/table", params={"schema": "bronze", "table": "gov_orders"})
        check("the steward can't open the table itself", "10.5" not in r.text and "north" not in r.text, strip(r.text)[:200])
        t = strip(c.s.get(f"{W}/lh/{c.lh}/table/about", params={"schema": "bronze", "table": "gov_orders"}).text)
        check("a member sees the About tab with its columns", "order_id" in t and "amount" in t and name in t, t[:400])
        t = strip(c.s.post(f"{tg}/about", headers=hx, data={"description": "One row per order, from the web shop", "contact": "#sales-data"}).text)
        check("a member describes it", "Saved." in t and "One row per order" in t, t[:400])
        cm = c.sql("SELECT comment FROM system.metadata.table_comments WHERE catalog_name = '%s' AND schema_name = 'bronze' AND table_name = 'gov_orders'" % c.lh)
        check("...and the description is in the table itself", "One row per order" in cm, cm[:300])
        t = strip(s2.get(tg).text)
        check("the steward sees it on the governance page, with its columns", "One row per order" in t and "order_id" in t and "10.5" not in t, t[:500])
        t = strip(s2.post(f"{G}/glossary", headers=O, data={"name": f"Order amount {c.run}", "definition": "Euro, without VAT", "domain_id": did, "status": "approved"}).text)
        check("the steward adds a glossary term", f"Order amount {c.run}" in t, t[:300])
        tid = re.search(r"/governance/glossary/(\d+)", s2.get(f"{G}/glossary", params={"q": f"Order amount {c.run}"}).text)
        tid = tid.group(1) if tid else ""
        t = strip(s2.post(f"{tg}/columns", headers=hx, data={"d:amount": "Order total in euro", f"t:amount": tid, "d:order_id": "", "d:region": ""}).text)
        check("...documents a column and links the term", "Saved 1 column description" in t, t[:400])
        d = c.sql(f"DESCRIBE bronze.gov_orders")
        check("...and the column's description is in the table", "Order total in euro" in d or "kept in Studio only" in t, d[:400])
        t = strip(s2.get(f"{G}/glossary/{tid}").text)
        check("the term shows the column that holds it", "amount" in t and "gov_orders" in t, t[:400])
        t = strip(s2.post(f"{tg}/people", headers=hx, data={"owner": c.user, "steward": c.user2}).text)
        check("the steward names the owner", "Saved: owner" in t, t[:300])
        t = strip(s2.post(f"{tg}/certify", headers=hx, data={"state": "certified", "reason": "Checked against the ledger", "until": "2999-01-31"}).text)
        check("...and certifies it, with why and until when", "Certified." in t and "2999-01-31" in t and "Checked against the ledger" in t, t[:400])
        c.s.post(f"{tg}/certify", headers=hx, data={"state": ""})              # (a request instead: the steward asks, an admin answers)
        t = strip(s2.post(f"{tg}/ask", headers=hx, data={"note": "Described and checked"}).text)
        check("a request for certification", "Asked:" in t, t[:300])
        t = strip(c.s.get(tg).text)
        check("...waits on the table for who can answer", "asked for certification" in t and "Described and checked" in t, t[:400])
        t = strip(c.s.post(f"{tg}/answer", headers=hx, data={"answer": "certify", "reason": "Reviewed with the steward"}).text)
        check("...certified in answer, for a year", "Certified, and" in t and "Reviewed with the steward" in t, t[:400])
        t = strip(c.s.get(f"{STUDIO}/catalog", params={"owner": "me"}).text)
        check("the Catalog: the owner finds it as theirs", "gov_orders" in t and "certified" in t, t[:400])
        t = strip(c.s.get(f"{STUDIO}/catalog", params={"q": "web shop"}).text)
        check("...and search finds it by its description", "gov_orders" in t, t[:300])
        t = strip(s2.get(G).text)
        check("the Governance page lists the domain", name in t, t[:400])
        t = strip(s2.get(f"{G}/domains/{did}").text)
        check("the domain page: its workspace and health", c.ws_name in t and "described" in t, t[:400])
        r = s2.post(f"{G}/domains/{did}/people", headers=O, data={"person": c.user2, "role": "owner"})
        check("a steward can't make themselves owner", "Only platform admins" in strip(r.text), strip(r.text)[:200])
        t = strip(s2.get(tg).text)
        check("a table's steward sees it as theirs", "One row per order" in t, t[:200])
        c.s.post(f"{tg}/people", headers=hx, data={"owner": c.user, "steward": ""})
        sub2 = re.search(r'name="person" value="([0-9a-f-]{36})"', c.s.get(f"{G}/domains/{did}").text)      # (people are taken off by id)
        c.s.post(f"{G}/domains/{did}/people", headers=O, data={"person": sub2.group(1) if sub2 else "", "role": "steward", "on": "0"})
        r = s2.get(tg)
        check("no longer a steward of anything there: the governance page is closed", "One row per order" not in r.text, strip(r.text)[:200])
        r = s2.post(f"{tg}/certify", headers=hx, data={"state": ""})
        check("...and they can't change its endorsement either", "certified" in strip(c.s.get(tg).text), strip(r.text)[:200])
        # a workspace with data of two domains: one table is given to another domain, whose steward looks after it (only it)
        out2 = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "import asyncio; from app import datagov as g; g._dir['at'] = 0\n"
            f"p = asyncio.run(g.person('{c.user}')); d = g.save_domain(None, '{name} 2', '', 'e2e')\n"
            "g.set_person(d, p, 'owner', True, 'e2e'); print(d)")).stdout.strip()
        did2 = out2.splitlines()[-1] if out2 else ""
        c.s.post(f"{G}/domains/{did2}/people", headers=O, data={"person": c.user2, "role": "steward"})
        c.sql("CREATE OR REPLACE TABLE bronze.gov_ledger AS SELECT 1 AS booking")
        c.s.get(f"{W}/lh/{c.lh}/table/about", params={"schema": "bronze", "table": "gov_ledger"})
        tl = f"{G}/t/{c.pid}/{c.lh}/bronze/gov_ledger"
        t = strip(c.s.post(f"{tl}/domain", headers=hx, data={"domain_id": did2}).text)
        check("a workspace admin gives one table to another domain", f"is in {name} 2 now" in t, t[:300])
        t = strip(s2.get(tl).text)
        check("...whose steward sees that table", "gov_ledger" in t and "given to this table" in t, t[:300])
        check("...but not the workspace's other tables", "One row per order" not in s2.get(tg).text)
        t = strip(s2.get(G).text)
        check("...and has it in their to-do", "gov_ledger" in t and "gov_orders" not in t, t[:400])
        r = s2.post(f"{tl}/domain", headers=hx, data={"domain_id": ""})
        check("...but can't move it themselves", "workspace's admins choose" in strip(r.text), strip(r.text)[:300])
    finally:
        # (always, also after a failed check: the test's domains, their terms and the table given to the second one)
        c.s.post(f"{G}/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "0"})
        r = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "from app import db, datagov as g\n"
            f"for d in [x for x in db.q('select id from domains where name in (?, ?)', '{name}', '{name} 2')]:\n"
            "    db.x('update asset_info set domain_id=null where domain_id=?', d['id'])\n"
            "    db.x('delete from workspace_domains where domain_id=?', d['id'])\n"
            "    for t in [t for t in g.terms(d['id']) if t['domain_id'] == d['id']]:\n"
            "        g.delete_term(t['id'])\n"
            "    g.delete_domain(d['id'])\n"
            f"print(len(db.q('select 1 from domains where name like ?', '{name}%')))"))
        if r.stdout.strip().splitlines()[-1:] != ["0"]:
            print(f"  ! the test's domains weren't all removed: {(r.stdout + r.stderr)[-300:]}")


def copy_job(c: Ctx):
    """A copy job: the test Postgres's tables, suggestions per table, one table only new rows (by id) and one merged on its key,
    side by side; a second run copies nothing new; each table's result on the page."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())       # noqa: E731
    pw = source_password()
    r = c.s.post(f"{W}/connections", headers=O, data={"tls_unverified": "1", "name": "cjpg", "kind": "postgres", "host": "poldrix-test-pg", "port": "5432", "database": "crm",
                                                      "username": "crm_reader", "password": pw})
    check("connection saved", r.status_code == 200, text(r))
    r = c.s.post(f"{W}/copyjobs/tables", headers={**O, "HX-Request": "true"}, data={"connection": "cjpg"})
    t = r.text
    check("the source's tables are listed", 'value="public.orders"' in t and 'value="public.customers"' in t, strip(t)[:400])
    check("...with a suggestion per table", re.search(r'name="t\.public\.orders\.mode".*?<option value="append" selected', t, re.S) is not None, strip(t)[:400])
    form = {"name": f"CJ {c.run}", "connection": "cjpg", "lakehouse": c.lh, "schema": "cj", "schedule": "", "parallel": "2",
            "table": ["public.orders", "public.customers"],
            "checks": "1", "t.public.orders.pk": "id", "t.public.orders.target": "orders", "t.public.orders.mode": "append", "t.public.orders.watermark": "",
            "t.public.customers.target": "customers", "t.public.customers.mode": "upsert", "t.public.customers.keys": "id", "t.public.customers.watermark": "created_at"}
    r = c.s.post(f"{W}/copyjobs", headers=O, data=form)
    check("only new rows without a column is refused", "needs a column that grows" in strip(r.text) and 'value="public.customers"' in r.text, strip(r.text)[:300])
    form["t.public.orders.watermark"] = "id"
    r = c.s.post(f"{W}/copyjobs", headers=O, data=form)
    m = re.search(r"/pipelines/(\d+)$", r.url)
    check("copy job made", m is not None and "Copy job: 2 tables of cjpg" in strip(r.text), r.url + strip(r.text)[:300])
    if not m:
        return
    cid = m.group(1)

    def run_it():
        r = c.s.post(f"{W}/pipelines/{cid}/run", headers=O)
        st = ""
        for _ in range(100):                       # (5 minutes at most)
            st = (re.search(r'class="status ([a-z_]+)[^"]*"', c.s.get(r.url).text) or [None, ""])[1]
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st
    count = lambda t: (re.findall(r">\s*(\d+)\s*<", c.sql(f"SELECT count(*) FROM cj.{t}")) or ["?"])[-1]     # noqa: E731
    try:
        st = run_it()
        check(f"first run copies both tables: {st}", st == "success" and count("orders") == "20000" and count("customers") == "500", f"{count('orders')} {count('customers')}")
        t = strip(c.s.get(f"{W}/pipelines/{cid}").text)
        check("the page shows each table's result", "public.orders" in t and "copied" in t and "20,000" in t and "500" in t, t[:600])
        st = run_it()
        t = strip(c.s.get(f"{W}/pipelines/{cid}").text)
        check(f"a second run copies nothing new: {st}", st == "success" and count("orders") == "20000" and count("customers") == "500" and " 0 " in t[t.find("public.orders"):][:300], t[t.find("Tables"):][:500])
        q = strip(c.s.get(f"{W}/lh/{c.lh}/table/quality", params={"schema": "cj", "table": "orders"}).text)
        check("...and the table it made has its checks", "as usual" in q and "unique" in q.lower(), q[:500])
        r = c.s.get(f"{W}/copyjobs/{cid}/edit")
        check("its editor keeps the tables", 'value="public.orders"' in r.text and f"CJ {c.run}" in r.text, strip(r.text)[:300])
        items = c.s.get(f"{W}").text
        check("listed as a copy job", f"CJ {c.run}" in items and "copyjob" in items, "")
    finally:
        c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"pipeline:{cid}"})
        c.sql("DROP TABLE IF EXISTS cj.orders")
        c.sql("DROP TABLE IF EXISTS cj.customers")


def rest_cli(c: Ctx):
    """The REST API (one endpoint per MCP tool, Files streamed) and the Poldrix command line, downloaded from Studio and run here."""
    h = c.studio_token(c.user)
    spec = requests.get(f"{STUDIO}/api/rest/openapi.json", timeout=60).json()
    t = c.s.get(f"{STUDIO}/api").text
    check("Studio's API page lists the endpoints", "POST /api/rest/run_sql" in t and "poldrix login" in t, t[-300:])
    check("the OpenAPI description lists the endpoints", "/api/rest/run_sql" in spec.get("paths", {}) and len(spec["paths"]) > 150, str(len(spec.get("paths", {}))))
    r = requests.post(f"{STUDIO}/api/rest/list_workspaces", headers=h, timeout=60)
    check("an endpoint answers as the token's person", r.status_code == 200 and any(w["id"] == c.pid for w in r.json()["workspaces"]), r.text[:300])
    check("...and nothing without a token", requests.post(f"{STUDIO}/api/rest/list_workspaces", timeout=60).status_code == 401)
    r = requests.post(f"{STUDIO}/api/rest/run_sql", headers=h, json={"lakehouse": c.lh, "sql": "SELECT 40 + 2 AS answer"}, timeout=120)
    check("SQL over REST", r.status_code == 200 and r.json()["rows"] == [[42]], r.text[:300])
    r = requests.post(f"{STUDIO}/api/rest/get_workspace", headers=h, json={}, timeout=60)
    check("a wrong call says why", r.status_code == 400 and "workspace" in r.json().get("error", ""), r.text[:300])
    try:
        _rest_cli_files(c, h)
    finally:
        for f in ("rest/blob.bin", "rest/up.csv", "rest/desk.txt"):
            requests.post(f"{STUDIO}/api/rest/delete_file", headers=h, json={"lakehouse": c.lh, "path": f}, timeout=60)


def _rest_cli_files(c: Ctx, h: dict):
    import subprocess
    import tempfile
    data = os.urandom(3 * 1024 * 1024)
    r = requests.put(f"{STUDIO}/api/rest/files/{c.lh}/rest/blob.bin", headers=h, data=data, timeout=300)
    back = requests.get(f"{STUDIO}/api/rest/files/{c.lh}/rest/blob.bin", headers=h, timeout=300)
    check("a file up and down, streamed", r.status_code == 200 and back.status_code == 200 and back.content == data, f"{r.status_code} {r.text[:200]} {back.status_code}")
    with tempfile.TemporaryDirectory() as d:
        cli = os.path.join(d, "poldrix.py")
        open(cli, "wb").write(requests.get(f"{STUDIO}/api/cli/poldrix.py", timeout=60).content)
        env = {**os.environ, "POLDRIX_URL": STUDIO, "POLDRIX_TOKEN": h["Authorization"][7:], "XDG_CONFIG_HOME": d}
        run = lambda *a: subprocess.run([sys.executable, cli, *a], env=env, capture_output=True, text=True, timeout=600)    # noqa: E731
        p = run("workspaces")
        check("the command line lists workspaces", p.returncode == 0 and c.ws_name in p.stdout, p.stdout[-300:] + p.stderr[-300:])
        p = run("sql", c.lh, "SELECT 'x' AS a, 7 AS b", "--csv")
        check("...runs SQL", p.returncode == 0 and p.stdout.splitlines() == ["a,b", "x,7"], p.stdout + p.stderr[-300:])
        src = os.path.join(d, "up.csv")
        open(src, "w").write("id,v\n1,a\n")
        p = run("cp", src, f"{c.lh}:Files/rest/")
        q = run("cp", f"{c.lh}:Files/rest/up.csv", os.path.join(d, "down.csv"))
        check("...copies a file up and down", p.returncode == 0 and q.returncode == 0 and open(os.path.join(d, "down.csv")).read() == "id,v\n1,a\n", p.stderr + q.stderr)
        p = run("ls", f"{c.lh}:Files/rest")
        check("...lists a folder", p.returncode == 0 and "up.csv" in p.stdout and "blob.bin" in p.stdout, p.stdout + p.stderr)
        p = run("call", "list_tables", f"lakehouse={c.lh}")
        check("...calls any endpoint", p.returncode == 0 and '"schemas"' in p.stdout, p.stdout[-300:] + p.stderr[-300:])
        p = run("tables", "no_such_lakehouse_x")
        check("...and says what went wrong, with exit 1", p.returncode == 1 and "no lakehouse" in p.stderr, p.stderr)
        # Files on the desktop: poldrix desktop writes an aws profile whose credential_process is Poldrix itself (rclone reads the same)
        env.update(AWS_CONFIG_FILE=os.path.join(d, "aws-config"), RCLONE_CONFIG=os.path.join(d, "rclone.conf"))
        p = run("desktop", c.lh, "--write")
        check("poldrix desktop sets up rclone and aws", p.returncode == 0 and f"[poldrix-{c.lh}]" in open(env["RCLONE_CONFIG"]).read(), p.stdout + p.stderr)
        import boto3
        old_env = dict(os.environ)
        os.environ.update({k: env[k] for k in ("POLDRIX_URL", "POLDRIX_TOKEN", "XDG_CONFIG_HOME", "AWS_CONFIG_FILE")})
        try:
            s3 = boto3.Session(profile_name=f"poldrix-{c.lh}").client("s3")
            meta = json.loads(subprocess.run([sys.executable, cli, "call", "list_files", f"lakehouse={c.lh}"], env=env, capture_output=True, text=True).stdout or "{}")
            url = [ln for ln in run("creds", c.lh, "--env").stderr.splitlines() if ln.startswith("# s3://")][0].split()[1]
            bucket, prefix = url.removeprefix("s3://").split("/", 1)
            s3.put_object(Bucket=bucket, Key=prefix + "rest/desk.txt", Body=b"from the desktop")
            got = s3.get_object(Bucket=bucket, Key=prefix + "rest/desk.txt")["Body"].read()
            listed = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=prefix + "rest/").get("Contents", [])]
            check("...whose credentials (from poldrix, six hours) read and write this lakehouse's Files", got == b"from the desktop" and prefix + "rest/up.csv" in listed and bool(meta), str(listed)[:300])
            try:
                s3.list_objects_v2(Bucket=bucket, Prefix=prefix.split("/")[0] + "/")
                outside = True
            except Exception:
                outside = False
            check("...and nothing beyond them", not outside)
        finally:
            os.environ.clear()
            os.environ.update(old_env)


def spark_job(c: Ctx):
    """A Spark job definition: a workspace .py file run with Spark on the lakehouse, with arguments and a Spark setting; its page and editor."""
    h = c.studio_token(c.user)
    W = f"{STUDIO}/w/{c.pid}"
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)       # noqa: E731
    code = ("import sys\n"
            "n = int(sys.argv[1])\n"
            "assert spark.conf.get('spark.sql.shuffle.partitions') == '3', spark.conf.get('spark.sql.shuffle.partitions')\n"
            "spark.sql('CREATE NAMESPACE IF NOT EXISTS sj')\n"
            "spark.range(n).selectExpr('id', 'id * id AS sq').writeTo('sj.squares').createOrReplace()\n"
            "print('wrote', spark.table('sj.squares').count(), 'rows into', lh.name)\n")
    r = rest("write_workspace_file", workspace=c.pid, name="sj_squares.py", text=code)
    check("the job's file is in the workspace", r.status_code == 200, r.text[:300])
    r = rest("save_spark_job", workspace=c.pid, name=f"SJ {c.run}", script="sj_squares.py", lakehouse=c.lh, args=["7"],
             conf={"spark.sql.shuffle.partitions": "3"}, retries=0)
    check("Spark job definition saved", r.status_code == 200 and r.json().get("id"), r.text[:300])
    if r.status_code != 200:
        return
    jid = r.json()["id"]
    try:
        r = rest("run_pipeline", workspace=c.pid, pipeline=jid)
        st = r.json()
        end = time.time() + 900                          # (a Spark start in a fresh run container: a few minutes at most)
        while not st.get("done") and time.time() < end:
            st = rest("get_run", workspace=c.pid, pipeline=jid, run_id=st["run_id"], wait_seconds=45, log_lines=40).json()
        log = "\n".join(st.get("log") or [])
        check(f"it runs with spark, its argument and setting: {st.get('status')}", st.get("status") == "SUCCESS" and "wrote 7 rows" in log, log[-1500:])
        rows = (re.findall(r">\s*(\d+)\s*<", c.sql("SELECT sum(sq) FROM sj.squares")) or ["?"])[-1]
        check("...and wrote the table", rows == "91", rows)
        t = c.s.get(f"{W}/pipelines/{jid}").text
        check("its page says what it is", "Spark job definition: sj_squares.py" in html.unescape(re.sub(r"<[^>]+>", " ", t)), "")
        t = c.s.get(f"{W}/sparkjobs/{jid}/edit").text
        check("...and its editor has the arguments and setting", "spark.sql.shuffle.partitions = 3" in t and ">7<" in t, "")
    finally:
        c.s.post(f"{W}/items/delete", headers={"Origin": STUDIO}, data={"ref": f"pipeline:{jid}"})
        rest("delete_workspace_file", workspace=c.pid, name="sj_squares.py")
        c.sql("DROP TABLE IF EXISTS sj.squares")


def automl(c: Ctx):
    """A table's Train a model: a notebook (FLAML for a minute, the best model logged and registered), run right away."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.am_visits AS SELECT CAST(x AS integer) AS id, CAST(x % 7 AS integer) AS visits, "
          "CASE WHEN x % 3 = 0 THEN 'north' ELSE 'south' END AS region, CAST(x * 1.5 AS decimal(10, 2)) AS spend, "
          "CASE WHEN x % 10 = 0 THEN NULL ELSE date_add('day', x, DATE '2026-01-01') END AS seen_on, "      # (a decimal, a date with empty values)
          "(x % 7) > 3 AS churned FROM UNNEST(sequence(1, 400)) AS t(x)")
    t = c.s.get(f"{W}/lh/{c.lh}/automl", params={"schema": "bronze", "table": "am_visits"}).text
    check("the form offers the table's columns", 'value="churned"' in t and "Column to predict" in t, t[-300:])
    model = f"am-{c.run}"
    r = c.s.post(f"{W}/lh/{c.lh}/automl", headers=O, data={"schema": "bronze", "table": "am_visits", "target": "nope", "budget": "60"})
    check("a column that isn't there is refused", "Choose+the+column" in r.url or "Choose the column" in html.unescape(r.text), r.url)
    r = c.s.post(f"{W}/lh/{c.lh}/automl", headers=O, data={"schema": "bronze", "table": "am_visits", "target": "churned", "task": "auto",
                                                           "budget": "60", "model": model, "run_now": "1"})
    check("the notebook is written and runs", "/runs/" in r.url, r.url)
    if "/runs/" not in r.url:
        return
    st = ""
    for _ in range(200):                                 # (10 minutes at most)
        page = c.s.get(r.url).text
        st = (re.search(r'class="status ([a-z_]+)[^"]*"', page) or [None, ""])[1]
        if st in ("success", "failure", "canceled"):
            break
        time.sleep(3)
    h = c.studio_token(c.user)
    m = re.search(r"/pipelines/(\d+)/runs/([^/?#]+)", r.url)
    log = requests.post(f"{STUDIO}/api/rest/get_run", headers=h, json={"workspace": c.pid, "pipeline": int(m.group(1)), "run_id": m.group(2),
                                                                        "log_lines": 80}, timeout=120).json() if m else {}
    check(f"it finds and registers a model: {st}", st == "success", json.dumps(log)[-3000:])
    ex = requests.post(f"{STUDIO}/api/rest/list_experiments", headers=h, json={"workspace": c.pid}, timeout=60).json()
    check("...as an ML model of the workspace", any(m.get("name") == model for m in ex.get("models", [])), json.dumps(ex)[:400])
    c.sql("DROP TABLE IF EXISTS bronze.am_visits")


def item_sharing(c: Ctx):
    """A semantic model and a report shared with another workspace: read-only there; the model's data only once its table is shared too."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    h = c.studio_token(c.user)
    rest = lambda tool, hh=h, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=hh, json=a, timeout=180)       # noqa: E731
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.is_sales AS SELECT * FROM (VALUES ('north', 10), ('south', 32)) AS t(region, n)")
    r = rest("save_semantic_model", workspace=c.pid, name=f"is_{c.run}", definition={
        "tables": [{"name": "s", "table": f"{c.lh}.bronze.is_sales"}], "measures": [{"name": "total", "table": "s", "expression": "sum(n)"}]})
    check("a model to share", r.status_code == 200, r.text[:300])
    mid = r.json().get("id")
    rep = rest("create_report", workspace=c.pid, title=f"IS {c.run}").json()
    name2 = f"E2E items {c.run}"
    r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name2}, timeout=200)
    pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
    W2 = f"{STUDIO}/w/{pid2}"
    try:
        c.ensure_user(c.user2, False)
        s2 = requests.Session()
        c.login(s2, f"{STUDIO}/login", c.user2)
        c.s.post(f"{W2}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
        check("not there before it's shared", s2.get(f"{W2}/models/{mid}").status_code >= 400 or "not found" in s2.get(f"{W2}/models/{mid}").text.lower())
        t = strip(c.s.post(f"{W}/shares", headers=O, data={"kind": "model", "ref": mid, "to": pid2}).text)
        check("the model is shared, and says its table isn't readable there yet", "Shared with" in t and name2 in t and "can't read" in t, t[:500])
        t = strip(s2.get(f"{W2}/models/{mid}").text)
        check("...someone there opens it, read-only", f"Shared from" in t, t[:300])
        t = strip(s2.get(W2).text)
        check("...and finds it in their workspace", f"is_{c.run}" in t and "shared from" in t, t[:600])
        h2 = c.studio_token(c.user2)
        q = rest("query_semantic_model", hh=h2, workspace=pid2, model=f"is_{c.run}", measures=["total"])
        check("...but its data only with access to its table", q.status_code == 400 or "42" not in q.text, q.text[:300])
        c.s.post(f"{W}/lh/{c.lh}/table/share", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "is_sales", "to": pid2})
        q = None
        for _ in range(20):                                    # (a new member's rights take a moment)
            q = rest("query_semantic_model", hh=h2, workspace=pid2, model=f"is_{c.run}", measures=["total"])
            if q.status_code == 200 and "42" in q.text:
                break
            time.sleep(3)
        check("...which, shared too, gives the numbers", q.status_code == 200 and "42" in q.text, q.text[:300])
        r = s2.post(f"{W2}/models/{mid}", headers={**O, "Content-Type": "application/json"}, data=json.dumps({"name": "x", "definition": {}}))
        check("...and it can't be changed there", r.status_code >= 400 or "not found" in r.text.lower(), r.text[:200])
        if rep.get("report_id"):
            t = strip(c.s.post(f"{W}/shares", headers=O, data={"kind": "report", "ref": rep["report_id"], "to": pid2}).text)
            check("a report shared too", "Shared with" in t and name2 in t, t[:300])
            t = strip(s2.get(f"{W2}/report/{rep['report_id']}").text)
            check("...opens there, read-only", "Shared from" in t, t[:300])
    finally:
        c.s.post(f"{W2}/delete", headers=O, data={"confirm_name": name2})
        c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": name2})
        c.sql("DROP TABLE IF EXISTS bronze.is_sales")


def ws_events(c: Ctx):
    """Workspace events into the eventstream workspace_events: a change and a finished run show up there."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)       # noqa: E731
    c.s.post(f"{W}/realtime/enable", headers=O)
    r = c.s.post(f"{W}/settings/events", headers=O, data={"on": "1"})
    check("switched on in Settings", "workspace_events now" in html.unescape(r.text), text(r)[-300:])
    name = f"WE {c.run}"
    r = rest("create_pipeline", workspace=c.pid, name=name, steps=[{"kind": "wait", "name": "w", "value": "1"}])
    check("a change in the workspace", r.status_code == 200, r.text[:300])
    pid_ = r.json().get("id")
    run = rest("run_pipeline", workspace=c.pid, pipeline=pid_, wait_seconds=50).json()
    for _ in range(30):
        if run.get("done"):
            break
        run = rest("get_run", workspace=c.pid, pipeline=pid_, run_id=run["run_id"], wait_seconds=30).json()
    evs, end = [], time.time() + 120                      # (sent within a few seconds; a run's end once it reports it)
    while time.time() < end:
        evs = [json.loads(e) if isinstance(e, str) else e for e in rest("peek_events", workspace=c.pid, eventstream="workspace_events", count=100).json().get("events", [])]
        evs = [e.get("value", e) if isinstance(e, dict) and "value" in e and isinstance(e["value"], dict) else e for e in evs]
        if any(isinstance(e, dict) and e.get("action") == "Run finished" and e.get("pipeline") == name for e in evs):
            break
        time.sleep(5)
    flat = json.dumps(evs)
    check("...shows up on the eventstream", any(isinstance(e, dict) and e.get("type") == "item" and e.get("target") == name for e in evs), flat[-600:])
    try:
        check("...and so does the run's end", any(isinstance(e, dict) and e.get("action") == "Run finished" and e.get("pipeline") == name and e.get("status") == "SUCCESS" for e in evs), flat[-800:])
    finally:
        c.s.post(f"{W}/settings/events", headers=O, data={})
        rest("delete_pipeline", workspace=c.pid, pipeline=pid_)


def stream_sources(c: Ctx):
    """Outside stream sources: Kafka, MQTT and RabbitMQ (the test fixtures) into an eventstream, through a pipeline every
    minute; what arrives between runs comes in the next run; a wrong MQTT filter is refused."""
    O, W, h = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)       # noqa: E731
    pw = source_password()
    c.s.post(f"{W}/realtime/enable", headers=O)
    es = f"src{c.run}"
    rest("create_eventstream", workspace=c.pid, name=es)
    topic, q = f"orders{c.run}", f"q{c.run}"

    def publish(n0, n1):                                   # (from the pipelines image, on the pipelines network: like an outside app)
        code = "\n".join([
            "import json, pika, paho.mqtt.client as mqtt, time", "from confluent_kafka import Producer, admin",
            f"PW, T, Q = {pw!r}, {topic!r}, {q!r}",
            "a = admin.AdminClient({'bootstrap.servers': 'poldrix-test-kafka:9092'})",
            "a.create_topics([admin.NewTopic(T, 1, 1)]); time.sleep(2)",
            "p = Producer({'bootstrap.servers': 'poldrix-test-kafka:9092'})",
            f"[p.produce(T, json.dumps({{'src': 'kafka', 'n': i}}).encode()) for i in range({n0}, {n1})]; p.flush(20)",
            "m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='e2e-pub'); m.username_pw_set('poldrixtest', PW); m.connect('poldrix-test-mqtt', 1883); m.loop_start()",
            f"[m.publish(f'plant/{{i % 2}}/temp', json.dumps({{'src': 'mqtt', 'n': i}}), qos=1).wait_for_publish(5) for i in range({n0}, {n1})]; m.loop_stop(); m.disconnect()",
            "r = pika.BlockingConnection(pika.ConnectionParameters('poldrix-test-rabbit', credentials=pika.PlainCredentials('poldrixtest', PW))); ch = r.channel()",
            f"ch.queue_declare(Q, durable=True); [ch.basic_publish('', Q, json.dumps({{'src': 'amqp', 'n': i}}).encode()) for i in range({n0}, {n1})]; r.close()",
            "print('PUBLISHED')"])
        for _ in range(12):                                # (a fixture that has just started: again)
            p = remote("docker run --rm -i --network poldrix_pipelines --entrypoint python ghcr.io/poldrix-org/poldrix-pipelines:latest -", stdin=code)
            if "PUBLISHED" in p.stdout:
                return
            time.sleep(5)
        check("the test publishes to the fixtures", False, (p.stdout + p.stderr)[-500:])

    publish(0, 3)                                          # (RabbitMQ keeps these; Kafka and MQTT start with the first run)
    conns = [("kafka", "kafka", "poldrix-test-kafka", 9092, "", "", ""), ("mqtt", "mqtt", "poldrix-test-mqtt", 1883, "", "poldrixtest", pw),
             ("rabbit", "amqp", "poldrix-test-rabbit", 5672, "/", "poldrixtest", pw)]
    for name, kind, host, port, database, user, password in conns:
        r = rest("create_connection", workspace=c.pid, name=f"{name}{c.run}", kind=kind, host=host, port=port, database=database, username=user, password=password, http=True)
        check(f"a {kind} connection (tested: the host answers)", r.status_code == 200, r.text[:300])
    r = rest("add_stream_source", workspace=c.pid, eventstream=es, connection=f"mqtt{c.run}", source="plant/#/x")
    check("a wrong MQTT topic filter is refused", r.status_code >= 400 and "topic filter" in r.text, r.text[:300])
    pipes = []
    for name, src in (("kafka", topic), ("mqtt", "plant/+/temp"), ("rabbit", q)):
        r = rest("add_stream_source", workspace=c.pid, eventstream=es, connection=f"{name}{c.run}", source=src)
        check(f"{name}: a source of the eventstream (a pipeline every minute)", r.status_code == 200 and r.json().get("pipeline"), r.text[:300])
        pipes.append(r.json().get("pipeline"))
    r = c.s.get(f"{W}/eventstreams/{es}")
    check("...listed on the eventstream's page", r.status_code == 200 and all(f"{n}{c.run}" in r.text for n in ("kafka", "mqtt", "rabbit")), text(r)[-300:])

    def run_all(label):
        for pid_ in pipes:
            run = rest("run_pipeline", workspace=c.pid, pipeline=pid_, wait_seconds=50).json()
            for _ in range(20):
                if run.get("done"):
                    break
                run = rest("get_run", workspace=c.pid, pipeline=pid_, run_id=run["run_id"], wait_seconds=30).json()
            check(f"{label}: run of {pid_}", run.get("status") == "SUCCESS", " / ".join(x for x in run.get("log", []) if "debug" not in x)[-700:])
    try:
        run_all("the first runs")
        publish(3, 8)                                      # (arrives between runs)
        run_all("the next runs")
        evs, end = "", time.time() + 90
        while time.time() < end:
            evs = json.dumps(rest("peek_events", workspace=c.pid, eventstream=es, count=200).json())
            if all("7" in re.findall(rf'src\W+{k}\W+n\W+(\d+)', evs) for k in ("kafka", "mqtt", "amqp")):
                break
            time.sleep(5)
        for k, first in (("kafka", 3), ("mqtt", 3), ("amqp", 0)):
            seen = sorted({int(m) for m in re.findall(rf'src\W+{k}\W+n\W+(\d+)', evs)})
            check(f"{k}: the events are in the eventstream ({seen})", set(range(first, 8)) <= set(seen) and (k == "amqp" or min(seen or [0]) == first), evs[-500:])
        check("MQTT wildcards say the topic", "plant/1/temp" in evs, evs[-300:])
    finally:
        for pid_ in pipes:
            rest("delete_pipeline", workspace=c.pid, pipeline=pid_)

def rest_sftp(c: Ctx):
    """Copy from a REST API (page numbers, a cursor, the Link header stopping at another host, a 429 tried again, a key in the
    query, an upsert) and from SFTP (into a table, only new files the next time; into Files), against the test fixtures; a wrong
    pinned host key is refused."""
    O, W, h = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)       # noqa: E731
    pw = source_password()
    for form in ({"name": f"api{c.run}", "kind": "rest", "host": "poldrix-test-api", "port": "8080", "http": "1", "database": "/v1", "auth": "bearer", "password": pw},
                 {"name": f"apikey{c.run}", "kind": "rest", "host": "poldrix-test-api", "port": "8080", "http": "1", "database": "/v1", "auth": "query",
                  "auth_name": "api_key", "password": pw},
                 {"name": f"sftp{c.run}", "kind": "sftp", "host": "poldrix-test-sftp", "port": "22", "username": "poldrixtest", "password": pw},
                 {"name": f"sftpbad{c.run}", "kind": "sftp", "host": "poldrix-test-sftp", "port": "22", "username": "poldrixtest", "password": pw,
                  "database": "SHA256:" + "A" * 43}):
        r = c.s.post(f"{W}/connections", headers=O, data=form)
        check(f"a {form['kind']} connection from the form ({form['name'][:-len(c.run)]})", r.status_code == 200 and form["name"] in r.text and "error" not in text(r)[:300].lower(), text(r)[-300:])

    def run(name, steps):
        r = rest("create_pipeline", workspace=c.pid, name=f"{name} {c.run}", steps=steps)
        check(f"{name}: saved", r.status_code == 200, r.text[:300])
        pid_ = r.json().get("id")
        out = rest("run_pipeline", workspace=c.pid, pipeline=pid_, wait_seconds=50).json()
        for _ in range(20):
            if out.get("done"):
                break
            out = rest("get_run", workspace=c.pid, pipeline=pid_, run_id=out["run_id"], wait_seconds=30).json()
        return pid_, out, " / ".join(x for x in out.get("log", []) if "debug" not in x)

    def count(t):
        m = re.search(r">\s*(\d+)\s*<", c.sql(f"SELECT count(*) FROM {t}"))
        return m.group(1) if m else "?"
    api = lambda path, target, opts, conn=f"api{c.run}", mode="overwrite", **kw: {"kind": "copy", "name": target.split(".")[1], "connection": conn, "lakehouse": c.lh,   # noqa: E731
                                                                                  "source_url": path, "target": target, "mode": mode, "parameters": opts, **kw}
    _, out, log = run("api pages", [api("/orders", "raw.api_pages", {"records": "data", "paging": "page", "size": 10})])
    check("API, page numbers: 25 orders in 3 pages", out.get("status") == "SUCCESS" and count("raw.api_pages") == "25" and "in 3 page(s)" in log, log[-600:])
    t = c.sql("SELECT customer_city, tags FROM raw.api_pages WHERE id = 5")
    check("...flattened: customer.city as a column, tags as JSON text", "Breda" in t and "[" in t, t[-300:])
    _, out, log = run("api cursor", [api("/cursor", "raw.api_cursor", {"records": "data", "paging": "cursor", "cursor_param": "cursor", "cursor_from": "meta.next"})])
    check("API, a cursor: 25", out.get("status") == "SUCCESS" and count("raw.api_cursor") == "25", log[-500:])
    _, out, log = run("api link", [api("/link", "raw.api_link", {"paging": "link"})])
    check("API, the Link header: 25, and it stops where the next page is on another host", out.get("status") == "SUCCESS" and count("raw.api_link") == "25" and "another host" in log, log[-500:])
    _, out, log = run("api busy", [api("/busy", "raw.api_busy", {"records": "data"})])
    check("API, a 429 is tried again", out.get("status") == "SUCCESS" and count("raw.api_busy") == "10" and "429" in log, log[-500:])
    _, out, log = run("api key", [api("/key", "raw.api_key", {}, conn=f"apikey{c.run}")])
    check("API, a key in the query", out.get("status") == "SUCCESS" and count("raw.api_key") == "10", log[-500:])
    up = api("/orders", "raw.api_up", {"records": "data", "paging": "page", "size": 10}, mode="upsert", keys="id")
    pid_up, out, log = run("api upsert", [up])
    out2 = rest("run_pipeline", workspace=c.pid, pipeline=pid_up, wait_seconds=50).json()
    for _ in range(20):
        if out2.get("done"):
            break
        out2 = rest("get_run", workspace=c.pid, pipeline=pid_up, run_id=out2["run_id"], wait_seconds=30).json()
    check("API, upsert twice: still 25", out.get("status") == out2.get("status") == "SUCCESS" and count("raw.api_up") == "25", log[-400:])

    sf = lambda target, mode="append", conn=f"sftp{c.run}": {"kind": "copy", "name": "s", "connection": conn, "lakehouse": c.lh,         # noqa: E731
                                                              "source_url": "/outgoing/*.csv", "target": target, "mode": mode}
    pid_sf, out, log = run("sftp table", [sf("raw.sftp_rows")])
    check("SFTP into a table: both files, 3 rows", out.get("status") == "SUCCESS" and count("raw.sftp_rows") == "3", log[-500:])
    when = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(time.time() - 300))      # (an upload that's done: older than a minute)
    remote(f"docker exec poldrix-test-sftp sh -c 'printf \"id,item,amount\\n4,kiwi,6\\n\" > /home/poldrixtest/outgoing/c-{c.run}.csv && touch -d \"{when}\" /home/poldrixtest/outgoing/c-{c.run}.csv'")
    out = rest("run_pipeline", workspace=c.pid, pipeline=pid_sf, wait_seconds=50).json()
    for _ in range(20):
        if out.get("done"):
            break
        out = rest("get_run", workspace=c.pid, pipeline=pid_sf, run_id=out["run_id"], wait_seconds=30).json()
    log = " / ".join(x for x in out.get("log", []) if "debug" not in x)
    check("...the next run copies only the new file", out.get("status") == "SUCCESS" and count("raw.sftp_rows") == "4" and "1 to copy" in log, log[-500:])
    remote(f"docker exec poldrix-test-sftp rm -f /home/poldrixtest/outgoing/c-{c.run}.csv")
    _, out, log = run("sftp files", [sf("Files/sftp_in")])
    r = rest("list_files", lakehouse=c.lh, path="sftp_in")
    check("SFTP into Files", out.get("status") == "SUCCESS" and "a.csv" in r.text and "b.csv" in r.text, r.text[:300] + log[-300:])
    _, out, log = run("sftp pinned wrong", [sf("raw.sftp_bad", conn=f"sftpbad{c.run}")])
    check("a wrong pinned host key is refused", out.get("status") == "FAILURE" and "host key" in log, log[-400:])

def apps(c: Ctx):
    """Workspace apps: made in Studio, opened on an address of their own with a one-time ticket, served (the page, its
    WebSocket) with a strict CSP; their data read-only as the viewer through the apps socket; viewers open them, readers don't."""
    import socket
    import ssl
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE TABLE bronze.app_t AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(n, s)")
    out = html.unescape(c.sql("CREATE TABLE no_such_schema.t AS SELECT 1 AS n"))
    check("a table in a schema that isn't there: said so, not 'Access Denied'", "no schema no_such_schema" in out and "CREATE SCHEMA" in out, out[-300:])
    code = "import streamlit as st\nimport poldrix_app\nst.title('E2E app')\nst.dataframe(poldrix_app.sql('SELECT * FROM " + c.lh + ".bronze.app_t'))\n"
    r = c.s.post(f"{W}/apps", headers={**O, "Content-Type": "application/json"}, json={"name": f"E2E app {c.run}", "code": code})
    check("an app made", r.status_code == 200 and "/apps/" in r.json().get("url", ""), r.text[:300])
    aid = int(re.search(r"/apps/(\d+)", r.json()["url"])[1])
    r = c.s.post(f"{W}/apps", headers={**O, "Content-Type": "application/json"}, json={"name": "broken", "code": "def (:"})
    check("code that doesn't compile is refused", r.status_code == 400 and "line 1" in r.text, r.text[:200])
    r = c.s.get(f"{W}/apps/{aid}/open", allow_redirects=False)
    loc = r.headers.get("location", "")
    host = urllib.parse.urlsplit(loc).hostname or ""
    check("Open: to the app's own address with a ticket", r.status_code == 303 and host.startswith(f"app-{aid}-") and "/_poldrix/enter?t=" in loc, loc)
    a = requests.Session()
    r = a.get(loc, allow_redirects=False)
    check("...the ticket becomes a session there (Studio's cookie isn't sent)", r.status_code == 303 and "__Host-poldrix_app" in r.headers.get("set-cookie", ""), str(r.headers)[:300])
    r2 = requests.get(loc, allow_redirects=False)
    check("...once only", r2.status_code == 403, r2.text[:200])
    page = a.get(f"https://{host}/", timeout=90)
    check("the app's page, with a strict CSP", page.status_code == 200 and "streamlit" in page.text.lower() and "connect-src 'self'" in page.headers.get("content-security-policy", ""),
          page.text[:200] + str(page.headers.get("content-security-policy")))
    check("...its health", a.get(f"https://{host}/_stcore/health", timeout=30).text.strip() == "ok")
    check("without a session: nothing", requests.get(f"https://{host}/", timeout=30).status_code == 401)

    def upgrade(origin, keep=False):
        raw = socket.create_connection((host, 443), timeout=20)
        t = ssl.create_default_context().wrap_socket(raw, server_hostname=host)
        cookie = "; ".join(f"{k}={v}" for k, v in a.cookies.items())
        t.sendall((f"GET /_stcore/stream HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                   f"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nOrigin: {origin}\r\nCookie: {cookie}\r\n\r\n").encode())
        first = t.recv(200).decode(errors="replace").split("\r\n")[0]
        if keep:
            return first, t
        t.close()
        return first
    check("...not from another page", " 101 " not in upgrade(STUDIO))
    first, live = upgrade(f"https://{host}", keep=True)
    check("its WebSocket (Streamlit's), from its own page", " 101 " in first, first)
    caps = "select cap from app_caps where app_id=%d order by rowid desc limit 1" % aid
    cap = remote("docker exec -i poldrix-studio-1 python -", stdin=f"import sqlite3; print(sqlite3.connect('/data/studio.db').execute({caps!r}).fetchone()[0])").stdout.strip()

    def in_app(py):
        return remote("docker exec -i poldrix-apps-1 python -", stdin="import poldrix_app\ntry:\n" + "".join("    " + x + "\n" for x in py.splitlines()) +
                      "except Exception as e:\n    print('REFUSED', e)\n").stdout
    out = in_app(f"print('ROWS', poldrix_app.sql('SELECT n FROM {c.lh}.bronze.app_t ORDER BY n', capability={cap!r})['n'].tolist())")
    check("its data, as the viewer, through the apps socket", "ROWS [1, 2]" in out, out[-300:])
    out = in_app(f"d = poldrix_app.sql(\"SELECT round(sum(n * 1.5), 2) AS amount, DATE '2025-01-02' AS day FROM {c.lh}.bronze.app_t\", capability={cap!r})\n"
                 "print('KINDS', d.dtypes['amount'], d.dtypes['day'], f\"{d.amount[0]:,.2f}\")")
    check("...numbers as numbers, dates as dates (DECIMAL, DATE)", "KINDS float64 datetime64" in out and "4.50" in out, out[-300:])
    out = in_app(f"poldrix_app.sql('DELETE FROM {c.lh}.bronze.app_t', capability={cap!r})")
    check("...read-only", "REFUSED" in out and "read" in out, out[-300:])
    out = in_app(f"poldrix_app.sql(\"SELECT * FROM TABLE(system.query(query => 'select 1'))\", capability={cap!r})")
    check("...no table functions", "REFUSED" in out, out[-300:])
    out = in_app(f"poldrix_app.sql('EXPLAIN/**/ANALYZE DELETE FROM {c.lh}.bronze.app_t', capability={cap!r})")
    check("...EXPLAIN ANALYZE behind a comment: refused", "REFUSED" in out, out[-300:])
    out = in_app("poldrix_app.sql('SELECT 1', capability='made-up')")
    check("...and nothing without a live connection's capability", "REFUSED" in out and "ended" in out, out[-300:])
    live.close()
    time.sleep(2)
    out = in_app(f"poldrix_app.sql('SELECT 1', capability={cap!r})")
    check("...nor once that connection has closed", "REFUSED" in out and "ended" in out, out[-300:])
    port = remote("docker exec -i poldrix-apps-1 sh -c 'cat /proc/net/tcp /proc/net/tcp6 2>/dev/null | grep -c \" 0A \"'").stdout.strip()
    check("apps listen on no port (only on sockets the runner reaches)", port == "0", port)
    uid2 = c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    r = c.s.post(f"{W}/apps/{aid}/test", headers=O, json={"code": code})
    t = r.json() if r.ok else {}
    check("the builder's try-out: run headless, as you, says what it showed", t.get("ok") is True and "table" in t.get("summary", ""), r.text[:400])
    bad = "import poldrix_app\npoldrix_app.sql('SELECT no_such_column FROM " + c.lh + ".bronze.app_t')\n"
    t = c.s.post(f"{W}/apps/{aid}/test", headers=O, json={"code": bad}).json()
    check("...and what failed, with app.py's line", t.get("ok") is False and any('app.py", line 2' in (e.get("trace") or "") for e in t.get("exceptions") or []), json.dumps(t)[:400])
    probe = "import socket\ntry:\n    socket.socket(socket.AF_INET)\n    raise SystemExit('network allowed')\nexcept PermissionError:\n    pass\nimport streamlit as st\nst.title('locked')\n"
    t = c.s.post(f"{W}/apps/{aid}/test", headers=O, json={"code": probe}).json()
    check("the company's app safety rules: a network import is refused before it runs", t.get("ok") is False and any("socket" in x for x in t.get("safety") or []), json.dumps(t)[:300])
    # (and beneath them, the sandbox: the same code straight to the runner, which runs it locked in)
    py = ("import asyncio, json, os, secrets; from app import apps\n"
          "src = f'{apps.DIR}/src/probe-{secrets.token_hex(6)}'; os.makedirs(src)\n"
          f"open(src + '/app.py', 'w').write({probe!r})\n"
          "print(json.dumps(asyncio.run(apps._ask({'test': src, 'cap': 'none', 'seconds': 60}, 180))))\n"
          "import shutil; shutil.rmtree(src)\n")
    out = remote("docker exec -i -e PYTHONPATH=/srv/studio -w /srv/studio poldrix-studio-1 python -", stdin=py).stdout.strip().splitlines()
    t = json.loads(out[-1]) if out and out[-1].startswith("{") else {}
    check("app code runs locked in: no network sockets (apps can't reach each other)", t.get("titles") == ["locked"] and not t.get("exceptions"), str(out[-1:])[:300])
    c.s.post(f"{W}/apps/{aid}/draft", headers=O, json={"code": code.replace("E2E app", "E2E draft")})
    r = c.s.get(f"{W}/apps/{aid}/open?draft=1", allow_redirects=False)
    check("a builder previews the draft, on its own address", r.status_code == 303 and f"app-{aid}-" in r.headers.get("location", "") and "-d." in r.headers.get("location", ""), r.headers.get("location", ""))
    d = requests.Session()
    page = d.get(r.headers["location"], allow_redirects=True, timeout=90)
    check("...the draft, not what's published", page.status_code == 200, page.text[:200])
    r = c.s.get(f"{W}/apps/{aid}", timeout=30)
    check("opening an app runs it, for builders too (with an Edit button)", 'class="app-frame"' in r.text and f"/apps/{aid}/edit" in r.text and "ide-editor" not in r.text, r.text[:200])
    r = c.s.get(f"{W}/apps/{aid}/edit", timeout=30)
    check("the builder (… > Edit): chat, preview and code", all(k in r.text for k in ('id="ide-frame"', 'id="ide-editor"', 'id="ide-publish"')), r.text[:200])
    r = c.s.get(f"{W}", timeout=30)
    check("the workspace's list: the app links to the app, Edit in its menu, a star on its row",
          f'href="/w/{c.pid}/apps/{aid}"' in r.text and f'/apps/{aid}/edit">Edit</a>' in r.text and f'data-url="/w/{c.pid}/apps/{aid}"' in r.text, "")
    r = c.s.post(f"{STUDIO}/find/star", headers={**O, "Accept": "application/json"}, data={"url": f"/w/{c.pid}/apps/{aid}", "on": "1"})
    home = c.s.get(f"{STUDIO}/find/home", timeout=30).text
    check("an app can be a favorite: on the home page", r.ok and r.json().get("on") is True and f'href="/w/{c.pid}/apps/{aid}"' in home, r.text[:200])
    r = c.s.post(f"{W}/apps/{aid}/publish", headers=O, json={})
    check("publish: the draft goes live, kept as a version", r.ok and len(r.json().get("versions") or []) >= 2, r.text[:300])
    r = s2.get(f"{W}/apps/{aid}/open", allow_redirects=False)
    check("a viewer opens it", r.status_code == 303 and "/_poldrix/enter" in r.headers.get("location", ""), r.text[:200])
    r = s2.get(f"{W}/apps/{aid}", timeout=30)
    check("...their page is the app itself (no code, no chat, no Edit)", 'class="app-frame"' in r.text and "ide-editor" not in r.text and f"/apps/{aid}/edit" not in r.text, r.text[:200])
    r = s2.get(f"{W}/apps/{aid}/edit", allow_redirects=False, timeout=30)
    check("...and the builder sends a viewer to the app", r.status_code == 303 and r.headers.get("location", "").endswith(f"/apps/{aid}"), str(r.status_code))
    r = s2.get(f"{W}/apps/{aid}/open?draft=1", allow_redirects=False)
    check("...but not a draft", r.status_code != 303, r.text[:200])
    c.s.post(f"{W}/members/role", headers=O, data={"member": f"oidc~{uid2}", "role": "reader"})
    r = s2.get(f"{W}/apps/{aid}/open", allow_redirects=False)
    check("a reader doesn't", r.status_code != 303, r.text[:200])
    c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{uid2}"})

def table_locations(c: Ctx):
    """A table's location can't be pointed outside its own lakehouse's storage (Trino writes with the platform's keys:
    the catalog's location rules are what keeps one workspace's tables out of another's)."""
    c.sql("CREATE TABLE bronze.loc_probe (a integer)")
    ddl = html.unescape(c.sql("SHOW CREATE TABLE bronze.loc_probe"))
    m = re.search(r"location\s*=\s*'(s3a?://[^']+)'", ddl)
    check("a table's own location is under its lakehouse's storage", bool(m), ddl[-300:])
    if not m:
        return
    own = m[1]
    bucket = "/".join(own.split("/")[:3])                            # s3://bucket
    parent = own.rstrip("/").rsplit("/", 3)[0]                          # (a level or more above the lakehouse's tables)
    for where in (f"{bucket}/stolen", f"{parent}/elsewhere/stolen", f"{bucket}/_studio/stolen"):
        out = html.unescape(c.sql(f"CREATE TABLE bronze.loc_evil (a integer) WITH (location = '{where}')"))
        made = "loc_evil" in html.unescape(c.sql("SHOW TABLES FROM bronze"))
        if made:
            c.sql("DROP TABLE bronze.loc_evil")
        check(f"...not at {where.replace(bucket, '<bucket>')}", not made, out[-300:])
    c.sql("DROP TABLE bronze.loc_probe")

def meaning_search(c: Ctx):
    """Search by meaning: a question that shares no word with a table still finds it (Find, the Catalog, search_catalog), marked
    as found by meaning; and only among what the person can see."""
    for q in ("CREATE TABLE bronze.ord_lines AS SELECT * FROM (VALUES (1, 7, 'web', 120.5), (2, 9, 'shop', 80.0)) AS t(order_id, customer_id, channel, amount)",
              "CREATE TABLE bronze.staff_pay AS SELECT * FROM (VALUES (1, 'Ann', 'Finance', 52000), (2, 'Bo', 'Sales', 48000)) AS t(employee_id, full_name, department, base_salary)",
              "CREATE TABLE bronze.wx_daily AS SELECT * FROM (VALUES (DATE '2026-11-01', 'Utrecht', 4.0, 11.5, 3.2)) AS t(day, city, temp_min, temp_max, rain_mm)"):
        c.sql(q)
    for t in ("ord_lines", "staff_pay", "wx_daily"):
        c.sql(f"DESCRIBE bronze.{t}")                                   # (its columns, as last seen: what a search describes it by)
    tok = c.studio_token(c.user)
    deadline, out = time.time() + 120, {}
    while time.time() < deadline:                                     # (a new table reaches the person's index within a minute)
        out = requests.post(f"{STUDIO}/api/rest/search_catalog", headers=tok, json={"query": "how much money do people earn"}, timeout=120).json()
        if any(t.get("by_meaning") for t in out.get("tables", [])):
            break
        time.sleep(10)
    near = [t["name"] for t in out.get("tables", []) if t.get("by_meaning")]
    check("search_catalog by meaning: 'how much money do people earn' finds the salaries", "staff_pay" in near[:3], str(out)[:600])
    out = requests.post(f"{STUDIO}/api/rest/search_catalog", headers=tok, json={"query": "is it going to rain"}, timeout=120).json()
    near = [t["name"] for t in out.get("tables", []) if t.get("by_meaning")]
    check("...'is it going to rain' finds the weather", "wx_daily" in near[:3], str(out)[:600])
    found = c.s.get(f"{STUDIO}/find", params={"q": "what did customers buy online"}, timeout=60).json().get("items", [])
    by = [f["name"] for f in found if f.get("meaning")]
    check("Find by meaning: 'what did customers buy online' finds the order lines", "ord_lines" in by, str(by)[:300])
    out = requests.post(f"{STUDIO}/api/rest/find", headers=tok, json={"query": "is it going to rain"}, timeout=120).json()
    hit = next((f for f in out.get("results", []) if f["name"] == "wx_daily"), None)
    check("MCP find: by meaning too, with its Studio link", hit and hit.get("by_meaning") and hit["url"].startswith("https://"), str(out)[:400])
    r = c.s.get(f"{STUDIO}/catalog", params={"q": "how much money do people earn"}, timeout=60)
    check("the Catalog shows what's close in meaning, marked", "Close in meaning" in r.text and "staff_pay" in r.text and "by meaning" in r.text, "")

def ai_docs(c: Ctx):
    """AI-drafted documentation: a contributor asks, the drafts wait (nothing changes), only the owner decides; accepted
    drafts (edited or not) become the description, the columns' descriptions and the table's comments; rejected ones don't."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE OR REPLACE TABLE bronze.shop_orders AS SELECT * FROM (VALUES (1, DATE '2026-11-01', 'NL', 120.50, 'web'), "
          "(2, DATE '2026-11-02', 'DE', 80.00, 'store')) AS t(order_id, order_date, country_code, amount_eur, channel)")
    c.sql("DESCRIBE bronze.shop_orders")
    tbl = f"{c.lh}.bronze.shop_orders"
    c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "contributor"})
    try:
        tok, tok2 = c.studio_token(c.user), c.studio_token(c.user2)
        rest = lambda t, name, **a: requests.post(f"{STUDIO}/api/rest/{name}", headers=t, json=a, timeout=180)   # noqa: E731
        r = rest(tok, "document_table", table=tbl, owner=c.user)
        check("the table gets an owner (the one who decides)", r.status_code == 200, r.text[:300])
        r = rest(tok2, "draft_table_docs", table=tbl)
        out = r.json() if r.status_code == 200 else {}
        drafts = out.get("drafts", [])
        cols = {d["for"]: d for d in drafts}
        check("a contributor asks: the description and every column drafted", r.status_code == 200 and "(the table)" in cols
              and {"order_id", "amount_eur", "country_code"} <= set(cols), r.text[:500])
        g = rest(tok, "get_table_governance", table=tbl).json()
        check("...and nothing changed yet", not g.get("description") and not any(x.get("description") for x in g.get("columns", [])), str(g)[:300])
        r = rest(tok2, "decide_table_docs", table=tbl, accept=[d["id"] for d in drafts])
        check("...the contributor can't accept them (the table has an owner)", r.status_code >= 400, r.text[:200])
        page = c.s.get(f"{STUDIO}/governance/t/{c.pid}/{c.lh}/bronze/shop_orders").text
        check("the owner sees them on the governance page, marked AI, with accept and reject", "AI drafts" in page and 'value="accept"' in page
              and cols.get("amount_eur", {}).get("draft", "@@")[:20] in html.unescape(page), "")
        tid = cols["(the table)"]["id"]
        acc = [tid, cols["amount_eur"]["id"]]
        r = rest(tok, "decide_table_docs", table=tbl, accept=acc, edits={str(tid): "Orders of the web shop and the stores: one row per order."},
                 reject=[cols["channel"]["id"]] if "channel" in cols else [])
        out = r.json() if r.status_code == 200 else {}
        check("the owner accepts (one edited) and rejects", r.status_code == 200 and out.get("accepted") == 2, r.text[:400])
        g = rest(tok, "get_table_governance", table=tbl).json()
        desc = {x["name"]: x.get("description") for x in g.get("columns", [])}
        check("...accepted: the description as edited, the column as drafted", g.get("description") == "Orders of the web shop and the stores: one row per order."
              and desc.get("amount_eur") == cols["amount_eur"]["draft"] and not desc.get("channel"), str(g)[:400])
        ddl = c.sql("SHOW CREATE TABLE bronze.shop_orders")
        check("...and in the table's own comments", "one row per order" in html.unescape(ddl), "")
        left = rest(tok, "list_table_doc_drafts", table=tbl).json()
        check("...the drafts not decided stay open", {d["id"] for d in left.get("drafts", [])} == {d["id"] for d in drafts} - set(acc) - ({cols["channel"]["id"]} if "channel" in cols else set()), str(left)[:300])
    finally:
        c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{c.kc_ids[c.user2]}"})

def contracts(c: Ctx):
    """Data contracts: the owner promises columns and types; a statement that would break it is stopped first (SQL editor,
    MCP run_sql) until confirmed; added columns are fine; a change made anyway shows as broken (governance page, Catalog,
    MCP) with the schema history."""
    tbl = f"{c.lh}.bronze.ct_orders"
    c.sql("CREATE OR REPLACE TABLE bronze.ct_orders AS SELECT * FROM (VALUES (1, 'NL', 120.5)) AS t(order_id, country, amount)")
    c.sql("DESCRIBE bronze.ct_orders")
    gov = f"{STUDIO}/governance/t/{c.pid}/{c.lh}/bronze/ct_orders"
    c.s.get(gov)                                                       # (its columns, as Studio knows them)
    tok = c.studio_token(c.user)
    rest = lambda name, **a: requests.post(f"{STUDIO}/api/rest/{name}", headers=tok, json=a, timeout=120)   # noqa: E731
    r = rest("save_table_contract", table=tbl, columns=["order_id", "amount"], note="Feeds the sales report")
    k = (r.json() if r.status_code == 200 else {}).get("contract") or {}
    check("a contract: the chosen columns with their types", r.status_code == 200 and [x["name"] for x in k.get("columns", [])] == ["order_id", "amount"] and k.get("kept"), r.text[:300])
    t = html.unescape(c.sql("ALTER TABLE bronze.ct_orders DROP COLUMN amount"))
    check("the SQL editor stops a statement that would break it", "breaks the contract of bronze.ct_orders" in t and "amount dropped" in t, t[-300:])
    r = rest("run_sql", sql="ALTER TABLE bronze.ct_orders RENAME COLUMN order_id TO id", lakehouse=c.lh)
    check("...and so does MCP run_sql", "breaks the contract" in r.text, r.text[:300])
    c.sql("ALTER TABLE bronze.ct_orders DROP COLUMN country")             # (not in the contract: fine)
    c.sql("ALTER TABLE bronze.ct_orders ADD COLUMN region varchar")
    c.s.get(gov)
    out = rest("get_table_contract", table=tbl).json()
    ch = out.get("schema_changes", [])
    check("changes outside the contract keep it, and are in the schema history", (out.get("contract") or {}).get("kept") and
          any("region" in x.get("added", []) for x in ch) and any("country" in x.get("removed", []) for x in ch), str(out)[:400])
    t = html.unescape(c.sql("-- break contract\nALTER TABLE bronze.ct_orders DROP COLUMN amount"))
    page = html.unescape(c.s.get(gov).text)
    check("confirmed, it goes ahead: the contract shows broken, and why", "Broken" in page and "amount is gone" in page and "broke the contract" in page, page[-300:])
    out = rest("get_table_contract", table=tbl).json()
    check("...over MCP too", (out.get("contract") or {}).get("broken") == ["amount is gone"], str(out)[:300])
    cat = html.unescape(c.s.get(f"{STUDIO}/catalog", params={"q": "ct_orders"}).text)
    check("...and in the Catalog", "contract broken" in cat, "")
    r = rest("remove_table_contract", table=tbl)
    check("the owner takes it off", r.status_code == 200 and r.json().get("contract") is None, r.text[:200])
    t = html.unescape(c.sql("DROP TABLE bronze.ct_orders"))
    check("...then nothing is stopped", "breaks the contract" not in t, t[-200:])

def apps_gallery(c: Ctx):
    """Apps 2.0 (1): a platform admin approves a package (installed, tried in the sandbox), apps may then import it and
    nothing else that isn't there; the Apps gallery across workspaces with what each app is for; who opened it."""
    O = {"Origin": STUDIO}
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    s = requests.Session()
    try:
        c.login(s, f"{STUDIO}/login", c.user)
        tok = c.studio_token(c.user)
        rest = lambda tool_, **a: requests.post(f"{STUDIO}/api/rest/{tool_}", headers=tok, json=a, timeout=300)   # noqa: E731
        r = rest("approve_app_package", name="tabulate")
        check("a platform admin approves a package", r.status_code == 200 and r.json().get("state") == "installing", r.text[:300])
        deadline, p = time.time() + 400, {}
        while time.time() < deadline:
            p = next((x for x in rest("app_packages").json().get("approved", []) if x["name"] == "tabulate"), {})
            if p.get("state") != "installing":
                break
            time.sleep(5)
        check("...installed and tried in the sandbox: ready", p.get("state") == "ready" and p.get("import") == ["tabulate"], str(p)[:300])
        page = s.get(f"{STUDIO}/admin/ai-apps").text
        check("...listed on AI & Runtime > Apps & packages", 'id="packages"' in page and "tabulate" in page, "")
        code = ("import streamlit as st, poldrix_app\nfrom tabulate import tabulate\n"
                f"df = poldrix_app.sql(\"SELECT 1 AS n\")\nst.title('Gallery probe')\nst.code(tabulate(df.values.tolist(), headers=list(df.columns)))\n")
        r = rest("test_app", workspace=c.pid, code=code)
        check("an app that imports it runs", r.status_code == 200 and r.json().get("ok"), r.text[:400])
        r = rest("test_app", workspace=c.pid, code="import streamlit as st\nimport sklearn\nst.write(1)\n")
        check("...one that imports what isn't installed is told so", "sklearn, which isn't installed" in r.text, r.text[:300])
        r = rest("save_app", workspace=c.pid, name="Gallery probe", code=code)
        aid = (r.json() if r.status_code == 200 else {}).get("id")
        check("published", bool(aid), r.text[:300])
        r = rest("describe_app", workspace=c.pid, name="Gallery probe", description="Shows a table made with tabulate.")
        check("...and described", r.status_code == 200 and r.json().get("description") == "Shows a table made with tabulate.", r.text[:200])
        r = c.s.get(f"{STUDIO}/w/{c.pid}/apps/{aid}/open", allow_redirects=False)
        check("someone opens it", r.status_code in (302, 303, 307) and "_poldrix/enter" in r.headers.get("location", ""), str(r.status_code))
        g = rest("app_gallery", query="tabulate").json()
        hit = next((a for a in g.get("apps", []) if a["name"] == "Gallery probe"), {})
        check("the gallery: across workspaces, what it's for, who opened it", hit.get("description") == "Shows a table made with tabulate." and hit.get("people_last_30_days") == 1, str(g)[:300])
        page = html.unescape(c.s.get(f"{STUDIO}/apps").text)
        check("...the Apps page", "Gallery probe" in page and "Shows a table made with tabulate." in page and "1 person in 30 days" in page, "")
        page = html.unescape(c.s.get(f"{STUDIO}/w/{c.pid}/apps/{aid}").text)
        check("...and its builders see its use on the app's page", "Opened by 1 person" in page, "")
    finally:
        try:
            rest("remove_app_package", name="tabulate")
        except Exception:                                   # noqa: BLE001
            pass
        platform_admin(uid, gid, h, False)

def app_subs(c: Ctx):
    """Apps 2.0 (2): a snapshot of an app by email on a schedule, opened as its subscriber in the run's browser (its
    queries run as them), as a picture or a PDF; deleting the app bins its subscriptions."""
    if (env.get("MAIL") or "none").strip() == "none":
        print("  (MAIL=none: skipping app_subs SMTP delivery check)")
        return
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE OR REPLACE TABLE bronze.snap_sales AS SELECT * FROM (VALUES ('North', 120.0), ('South', 80.0)) AS t(region, amount)")
    tok = c.studio_token(c.user)
    code = ("import streamlit as st, poldrix_app\nst.title('Sales snapshot')\n"
            f"df = poldrix_app.sql(\"SELECT region, sum(amount) AS sales FROM {c.lh}.bronze.snap_sales GROUP BY 1 ORDER BY 1\")\n"
            "st.metric('Regions', len(df))\nst.dataframe(df)\nst.bar_chart(df, x='region', y='sales')\n")
    r = requests.post(f"{STUDIO}/api/rest/save_app", headers=tok, json={"workspace": c.pid, "name": "Snapshot probe", "code": code}, timeout=120)
    aid = (r.json() if r.status_code == 200 else {}).get("id")
    check("an app to subscribe to", bool(aid), r.text[:300])
    base = f"{W}/apps/{aid}/subscriptions"
    form = {"to": f"{c.user}@example.invalid", "schedule": "0 7 * * 1", "format": "png", "note": "weekly"}
    toast = lambda r: html.unescape(requests.utils.unquote(r.headers.get("HX-Trigger", "")) + re.sub(r"<[^>]+>", " ", r.text))   # noqa: E731
    page = c.s.get(f"{W}/apps/{aid}").text
    check("the app's page offers it", f"/apps/{aid}/subscriptions" in page, "")
    c.s.post(f"{base}/withdraw", headers=O)
    check("no permission yet: refused", "allow Studio" in toast(c.s.post(base, headers=O, data=form)))
    r = c.s.post(f"{base}/allow", headers=O)
    check("allowed through Keycloak, back on the app's subscriptions", r.url == base and "Withdraw" in r.text, r.url)
    for fmt in ("png", "pdf"):
        c.s.post(base, headers=O, data={**form, "format": fmt})
    ids = re.findall(r"/pipelines/(\d+)/run", c.s.get(base).text)
    check("two subscriptions listed", len(ids) == 2, str(ids))
    for i, fmt in zip(ids, ("png", "pdf")):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        st, t = "", ""
        for _ in range(60):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(5)
        txt = html.unescape(re.sub(r"<[^>]+>", " ", " ".join(re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S))))
        parts = re.search(r"(\d+) parts, (\d+) kB", txt)
        check(f"{fmt}: the app opened as its subscriber, ran its queries, rendered and sent ({st})", st == "success" and parts and int(parts[1]) >= 3
              and "with an error" not in txt and "1 test address(es) skipped" in txt, txt[-1200:])
        check("...the subscriber's token isn't in the log", "eyJ" not in txt)
    keep = os.environ.get("E2E_KEEP_APP")              # look at the picture: the run's renderer, here, on the app opened as the tester
    if keep:
        enter = c.s.get(f"{W}/apps/{aid}/open", allow_redirects=False).headers.get("location", "")
        job = json.dumps({"kind": "app", "token": "", "format": "png", "url": enter, "out": keep})
        src = open(os.path.join(os.path.dirname(__file__), "..", "images", "pipelines", "poldrix_pipelines", "render.py")).read()
        src = src.replace('p.chromium.launch(args=', f'p.chromium.launch(executable_path={CHROMIUM!r}, args=')
        out = subprocess.run(["uv", "run", "--with", "playwright", "python", "-c", src], env={**os.environ, "POLDRIX_RENDER": job}, capture_output=True, text=True, timeout=300)
        print("render:", out.stdout[-300:], out.stderr[-300:])
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"app:{aid}"})
    check("deleting the app bins its subscriptions", all(not c.s.get(f"{W}/pipelines/{i}").ok for i in ids), "")
    c.s.post(f"{base}/withdraw", headers=O)

def dlp_policy(c: Ctx):
    """The private data policy: under "block", a table with unmasked private columns can't be shared with another
    workspace, nor a result holding them downloaded; masked, it can. A domain of its own: nothing else is affected."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())    # noqa: E731
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    s = requests.Session()
    did, pid2 = None, None
    try:
        c.login(s, f"{STUDIO}/login", c.user)
        c.sql("CREATE OR REPLACE TABLE bronze.dlp_people AS SELECT * FROM (VALUES ('a@b.nl', 'North', 1), ('c@d.nl', 'South', 2), ('e@f.nl', 'West', 3)) AS t(contact, region, n)")
        out = strip(c.s.post(f"{W}/lh/{c.lh}/table/private", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "dlp_people", "what": "scan"}, timeout=120).text)
        check("a private column found", "contact email addresses" in out, out[:300])
        r = s.post(f"{STUDIO}/governance/domains", headers=O, data={"name": f"E2E dlp {c.run}"})
        did = int(re.search(r"/governance/domains/(\d+)", r.url).group(1))
        s.post(f"{STUDIO}/governance/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "1"})
        r = s.post(f"{STUDIO}/governance/domains/{did}/policy", headers=O, data={"level": "block"})
        page = s.get(f"{STUDIO}/governance/domains/{did}").text
        check("the domain's policy: block", 'value="block" checked' in page, "")
        T = f"{c.lh}"
        dl = lambda q: c.s.post(f"{W}/sql-download", headers=O, data={"query": q, "target": f"lakehouse:{T}", "format": "csv"}, timeout=120)   # noqa: E731
        r = dl("SELECT contact, n FROM bronze.dlp_people")
        check("a download holding the unmasked column is refused", r.status_code >= 400 or "private data policy" in r.text, r.text[:300])
        r = dl("SELECT * FROM bronze.dlp_people")
        check("...SELECT * too", "private data policy" in r.text, r.text[:200])
        r = dl("SELECT region, sum(n) AS n FROM bronze.dlp_people GROUP BY 1")
        check("one without it isn't", r.ok and r.text.lstrip("\ufeff").startswith("region"), r.text[:200])
        name2 = f"E2E dlp2 {c.run}"
        r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name2}, timeout=200)
        pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
        share = lambda: strip(c.s.post(f"{W}/lh/{c.lh}/table/share", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "dlp_people", "to": pid2, "reason": "e2e: the private data policy"}).text)   # noqa: E731  (across domains: a reason)
        t = share()
        check("sharing it with another workspace is refused", "private data policy" in t and f"Shared with {name2}:" not in t, t[:300])
        c.s.post(f"{W}/lh/{c.lh}/table/security", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "dlp_people", "what": "column", "column": "contact", "mask": "redact"}, timeout=90)
        r = dl("SELECT contact, n FROM bronze.dlp_people")
        check("masked: still refused for who sees it raw (the workspace's writers)", r.status_code >= 400 and "private data policy" in text(r), f"{r.status_code} " + text(r)[-400:])
        c.ensure_user(c.user2, False)
        s2 = requests.Session()
        c.login(s2, f"{STUDIO}/login", c.user2)
        c.s.post(f"{W}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
        for _ in range(20):                                     # (permission checks are cached for some seconds)
            r = s2.post(f"{W}/sql-download", headers=O, data={"query": "SELECT contact, n FROM bronze.dlp_people", "target": f"lakehouse:{T}", "format": "csv"}, timeout=120)
            if r.ok and "<html" not in r.text:
                break
            time.sleep(3)
        check("...a viewer's goes, with the masked values", r.ok and r.text.lstrip("\ufeff").startswith("contact") and "@b.nl" not in r.text, f"{r.status_code} " + text(r)[-400:])
        c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{c.kc_ids[c.user2]}"})
        t = share()
        check("...and so does sharing", f"Shared with {name2}:" in t, t[:300])
        s.post(f"{STUDIO}/governance/domains/{did}/policy", headers=O, data={"level": "warn"})
        c.s.post(f"{W}/lh/{c.lh}/table/security", headers=O, data={"schema": "bronze", "table": "dlp_people", "what": "uncolumn", "column": "contact"}, timeout=90)
        r = dl("SELECT contact FROM bronze.dlp_people")
        check("warn: allowed", r.ok and r.text.lstrip("\ufeff").startswith("contact"), f"{r.status_code} " + text(r)[-500:])
        tok = c.studio_token(c.user)
        out = requests.post(f"{STUDIO}/api/rest/private_data_policy", headers=tok, json={"domain": f"E2E dlp {c.run}"}, timeout=60).json()
        check("MCP private_data_policy", out.get("level") == "warn", str(out)[:200])
    finally:
        if pid2:                                           # (into the bin first: only a binned workspace can be purged)
            c.s.post(f"{STUDIO}/w/{pid2}/delete", headers=O)
            c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": f"E2E dlp2 {c.run}"})
        if did:
            s.post(f"{STUDIO}/governance/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "0"})
            s.post(f"{STUDIO}/governance/domains/{did}/delete", headers=O)
        platform_admin(uid, gid, h, False)

def open_mirror(c: Ctx):
    """Open mirroring: another tool drops change files in a landing zone of Files; each run applies the new ones in
    order: inserts, updates, deletes (__rowMarker__), a new column; files already applied aren't applied again."""
    import io
    import pyarrow as pa
    import pyarrow.parquet as pq
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    r = c.s.post(f"{W}/mirrors", headers=O, data={"name": f"Open mirror {c.run}", "mode": "open", "lakehouse": c.lh, "source_schema": "LandingZone",
                                                 "target": "om", "schedule": ""}, allow_redirects=False)
    m = re.search(r"/pipelines/(\d+)", r.headers.get("location", ""))
    check("an open mirror made", bool(m), f"{r.status_code} {r.text[:300]}")
    pl_id = m.group(1)
    up = lambda name, data: c.s.post(f"{W}/lh/{c.lh}/files/upload", headers=O, data={"path": "LandingZone/orders"}, files={"files": (name, data)})   # noqa: E731

    def parquet(rows):
        b = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), b)
        return b.getvalue()

    def run():
        r = c.s.post(f"{W}/pipelines/{pl_id}/run", headers=O)
        st, t = "", ""
        for _ in range(80):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", " ".join(re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S))))
    up("_metadata.json", json.dumps({"keyColumns": ["id"]}).encode())
    up("00000000000000000001.parquet", parquet([{"id": 1, "item": "apple", "qty": 3}, {"id": 2, "item": "pear", "qty": 5}, {"id": 3, "item": "plum", "qty": 1}]))
    st, log_ = run()
    check(f"the first file: a table ({st})", st == "success" and "1 change file(s) into 1 table(s)" in log_, log_[-800:])
    out = c.sql("SELECT id, item, qty FROM om.orders ORDER BY id")
    check("...with its rows", all(x in out for x in ("apple", "pear", "plum")), out[:300])
    up("00000000000000000002.parquet", parquet([
        {"id": 2, "item": "pear", "qty": 9, "colour": "green", "__rowMarker__": 1},      # updated (and a column more)
        {"id": 3, "item": "plum", "qty": 1, "colour": None, "__rowMarker__": 2},         # deleted
        {"id": 4, "item": "kiwi", "qty": 2, "colour": "brown", "__rowMarker__": 0},      # inserted
        {"id": 4, "item": "kiwi", "qty": 7, "colour": "brown", "__rowMarker__": 4}]))     # ...and changed again: the last one counts
    st, log_ = run()
    check(f"the second file: updates, a delete, an insert ({st})", st == "success" and "1 deleted" in log_, log_[-800:])
    out = html.unescape(c.sql("SELECT id, item, qty, colour FROM om.orders ORDER BY id"))
    check("...the table as the files say", "plum" not in out and re.search(r"pear\s*</td>\s*<td[^>]*>\s*9", out) and re.search(r"kiwi\s*</td>\s*<td[^>]*>\s*7", out)
          and "green" in out and "apple" in out, re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", out))[:400])
    st, log_ = run()
    check(f"a run with nothing new changes nothing ({st})", st == "success" and "0 change file(s)" in log_, log_[-500:])

def downloads_everywhere(c: Ctx):
    """One downloads switch and one private data policy for every way rows leave the platform: Studio's downloads, Superset's
    CSV and Excel exports (charts, SQL Lab) and results to AI agents over MCP. Under a block policy (a domain of its own),
    an unmasked private column is refused in each; other columns go. With downloads off: Superset's exports are refused and
    its CSV menus gone, and MCP gets no more rows than a SQL editor shows (500)."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())    # noqa: E731
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    s, did = requests.Session(), None
    switch = lambda on: s.post(f"{STUDIO}/admin/tenant", headers=O, data={"key": "downloads", "on": "1" if on else "0"})   # noqa: E731
    rep = f"https://reports.{D}"
    try:
        c.login(s, f"{STUDIO}/login", c.user)
        c.sql("CREATE OR REPLACE TABLE bronze.dlx_people AS SELECT 'p' || cast(x AS varchar) || '@example.com' AS contact, "
              "CASE x % 3 WHEN 0 THEN 'North' WHEN 1 THEN 'South' ELSE 'West' END AS region, x AS n FROM UNNEST(sequence(1, 600)) AS t(x)")
        out = strip(c.s.post(f"{W}/lh/{c.lh}/table/private", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "dlx_people", "what": "scan"}, timeout=120).text)
        check("a private column found", "contact email addresses" in out, out[:300])
        r = s.post(f"{STUDIO}/governance/domains", headers=O, data={"name": f"E2E dlx {c.run}"})
        did = int(re.search(r"/governance/domains/(\d+)", r.url).group(1))
        s.post(f"{STUDIO}/governance/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "1"})
        s.post(f"{STUDIO}/governance/domains/{did}/policy", headers=O, data={"level": "block"})
        tok = c.studio_token(c.user)
        mcp = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=tok, json=a, timeout=120)   # noqa: E731
        r = mcp("run_sql", sql="SELECT contact, n FROM bronze.dlx_people", lakehouse=c.lh)
        check("MCP run_sql: the unmasked private column refused", "private data policy" in r.text and "@example.com" not in r.text, r.text[:300])
        r = mcp("run_sql", sql=f"SELECT * FROM {c.lh}.bronze.dlx_people")
        check("...SELECT *, without a lakehouse, too", "private data policy" in r.text and "@example.com" not in r.text, r.text[:300])
        r = mcp("run_sql", sql="SELECT region, count(*) AS k FROM bronze.dlx_people GROUP BY 1 ORDER BY 1", lakehouse=c.lh)
        check("...other columns go", r.ok and r.json().get("rows") == [["North", 200], ["South", 200], ["West", 200]], r.text[:300])
        r = mcp("run_sql", sql="SELECT current_date AS d")
        check("...and a query of no table", r.ok and len(r.json().get("rows") or []) == 1, r.text[:300])
        # Superset, as the person (signed in, the lakehouse authorized)
        ss = requests.Session()
        rows, err = c.superset_query(ss, c.user, "SELECT count(*) AS n FROM bronze.dlx_people")
        check("Superset: the table reads", rows is not None and rows[0]["n"] == 600, str(err or rows)[:200])
        hdr = {"X-CSRFToken": ss.get(f"{rep}/api/v1/security/csrf_token/").json()["result"], "Referer": rep}
        if NATIVE:                                               # (Studio's own charts first; then a dataset made in Superset itself)
            rid = re.search(r"/report/(\d+)", c.s.post(f"{W}/reports", headers=O, data={"title": f"Dlx {c.run}"}).url).group(1)
            c.s.post(f"{W}/report/{rid}/charts", headers=O, data={"table": f"{c.lh}.bronze.dlx_people", "viz": "bar", "dim": "contact", "agg": "COUNT", "measure": "n", "name": "Private"})
            c.s.post(f"{W}/report/{rid}/charts", headers=O, data={"table": f"{c.lh}.bronze.dlx_people", "viz": "bar", "dim": "region", "agg": "COUNT", "measure": "n", "name": "Open"})
            for ch in report_charts(c, rid):
                r = c.s.get(f"{W}/report/{rid}/charts/{ch['id']}/csv")
                if ch["name"] == "Private":
                    check("a report chart's CSV of the private column refused", "@example.com" not in r.text and "private data policy" in r.text, f"{r.status_code} {r.text[:300]}")
                else:
                    check("...other columns' CSV goes", r.ok and "North" in r.text, f"{r.status_code} {r.text[:200]}")
            c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"report:{rid}"})
            db = next(d["id"] for d in ss.get(f"{rep}/api/v1/database/", headers=hdr).json()["result"] if d["database_name"] == "Lakehouses")
            m = ss.post(f"{rep}/api/v1/dataset/", headers=hdr, json={"database": db, "catalog": c.lh, "schema": "bronze", "table_name": f"{c.lh}.bronze.dlx_people",
                                                                        "sql": f'SELECT * FROM "{c.lh}"."bronze"."dlx_people"'})     # (as Studio makes them)
            dsid = (m.json() or {}).get("id") or 0
            check("a dataset for it", bool(dsid), m.text[:200])
        else:
            m = re.search(r"datasource_id(?:=|%3D)(\d+)", c.s.post(f"{W}/lh/{c.lh}/visualize", params={"schema": "bronze", "table": "dlx_people"}, headers={"Origin": STUDIO}).text)
            check("a dataset for it", bool(m), "")
            dsid = int(m.group(1)) if m else 0
        export = lambda cols, fmt="csv": ss.post(f"{rep}/api/v1/chart/data", headers=hdr, timeout=120, json={   # noqa: E731
            "datasource": {"id": dsid, "type": "table"}, "result_format": fmt, "result_type": "full",
            "queries": [{"columns": cols, "metrics": [], "row_limit": 1000}]})
        r = export(["contact", "n"])
        check("Superset: a chart's CSV export of the column refused", r.status_code == 403 and "private data policy" in r.text and "@example.com" not in r.text, f"{r.status_code} {r.text[:300]}")
        r = export(["contact"], "xlsx")
        check("...Excel too", r.status_code == 403 and "private data policy" in r.text, f"{r.status_code} {r.text[:200]}")
        r = export(["region", "n"])
        check("...other columns export", r.ok and r.text.lstrip("\ufeff").startswith("region") and r.text.count("\n") >= 600, f"{r.status_code} {r.text[:200]}")
        body = {"database_id": next(d["id"] for d in ss.get(f"{rep}/api/v1/database/", headers=hdr).json()["result"] if d["database_name"] == "Lakehouses"),
                "sql": "SELECT contact, n FROM bronze.dlx_people", "catalog": c.lh, "runAsync": False, "client_id": secrets.token_hex(5)}
        ss.post(f"{rep}/api/v1/sqllab/execute/", json=body, headers=hdr, timeout=120)
        r = ss.get(f"{rep}/api/v1/sqllab/export/{body['client_id']}/", headers=hdr, timeout=120)
        check("SQL Lab's CSV export of it refused", r.status_code == 403 and "private data policy" in r.text and "@example.com" not in r.text, f"{r.status_code} {r.text[:300]}")
        r = ss.post(f"{rep}/api/v1/sqllab/export_streaming/", data={"client_id": body["client_id"]}, headers=hdr, timeout=120)
        check("...its streaming export too", r.status_code == 403 and "private data policy" in r.text, f"{r.status_code} {r.text[:200]}")
        s.post(f"{STUDIO}/governance/domains/{did}/policy", headers=O, data={"level": "warn"})
        r = export(["contact"])
        check("warn: the export goes", r.ok and "@example.com" in r.text, f"{r.status_code} {r.text[:200]}")
        r = mcp("run_sql", sql="SELECT contact FROM bronze.dlx_people LIMIT 3", lakehouse=c.lh)
        check("...MCP too, with a warning", r.ok and "aren't masked" in (r.json().get("warning") or ""), r.text[:300])
        audit = strip(s.get(f"{STUDIO}/admin/audit", params={"q": "unmasked private data", "tests": "1"}).text)
        check("...both in the audit log", "Downloaded unmasked private data" in audit and "Read unmasked private data" in audit, audit[:300])
        # the switch off
        switch(False)
        time.sleep(16)                                     # (Superset asks Studio every 15 s)
        r = export(["region", "n"])
        check("downloads off: Superset's export refused", r.status_code == 403 and "turned off" in r.text, f"{r.status_code} {r.text[:200]}")
        me = ss.get(f"{rep}/api/v1/me/roles/", headers=hdr).json().get("result") or {}
        perms = [tuple(p) for ps in (me.get("roles") or {}).values() for p in ps]
        check("...its CSV menus gone (no can_csv)", not any(p[:2] == ("can_csv", "Superset") for p in perms), str(perms)[:200])
        r = mcp("run_sql", sql="SELECT n FROM bronze.dlx_people", lakehouse=c.lh, max_rows=2000)
        j = r.json() if r.ok else {}
        check("...MCP: at most what a SQL editor shows (500)", len(j.get("rows") or []) == 500 and j.get("truncated"), r.text[:200])
        switch(True)
        time.sleep(16)
        r = mcp("run_sql", sql="SELECT n FROM bronze.dlx_people", lakehouse=c.lh, max_rows=2000)
        check("on again: all 600", r.ok and len(r.json().get("rows") or []) == 600, r.text[:200])
        r = export(["region", "n"])
        check("...and Superset exports", r.ok and r.text.lstrip("\ufeff").startswith("region"), f"{r.status_code} {r.text[:200]}")
    finally:
        switch(True)
        if did:
            s.post(f"{STUDIO}/governance/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "0"})
            s.post(f"{STUDIO}/governance/domains/{did}/delete", headers=O)
        platform_admin(uid, gid, h, False)

def ui_cleanup(c: Ctx):
    """The UI's item menus and lists: every item can be deleted from its ⋯ menu (apps, experiments, dataflows too); folders open
    in place; the Workspaces list shows all a workspace holds; a deleted workspace is purged from a dialog; the platform's
    private data policy is under Configuration › Governance; workspace settings in tabs; an app's description in its builder;
    favorite workspaces first on Home; the Observatory's right column can be resized."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())    # noqa: E731
    tok = c.studio_token(c.user)
    mcp = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=tok, json=a, timeout=200)   # noqa: E731
    app = mcp("save_app", workspace=c.pid, name=f"UI app {c.run}", code="import streamlit as st\nst.write(1)\n").json()
    exp = mcp("create_experiment", workspace=c.pid, name=f"ui-exp-{c.run}").json()
    mcp("create_folder", workspace=c.pid, path=f"UI {c.run}")
    mcp("move_item", workspace=c.pid, item_type="app", name=f"UI app {c.run}", folder=f"UI {c.run}")
    page = c.s.get(W).text
    row = lambda ref: re.search(r'<tr[^>]*data-ref="' + re.escape(ref) + r'"[^>]*>(.*?)</tr>', page, re.S)   # noqa: E731
    ar, er = row(f"app:{app.get('id')}"), row(f"experiment:{exp.get('experiment_id')}")
    check("an app's ⋯ menu deletes it (and an experiment's)", ar and "Delete app…" in ar.group(1) and er and "Delete ML experiment…" in er.group(1), (ar.group(1) if ar else page)[-300:])
    check("...the app, in its folder, shown folded (▸ opens it here)", ar and re.search(r'<tr(?=[^>]*data-ref="app:%s")(?=[^>]*\shidden[\s>])[^>]*>' % app.get("id"), page) and 'data-toggle=' in page and 'id="expand-all"' in page, "")
    r = c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"experiment:{exp.get('experiment_id')}"})
    check("...an experiment deleted from the list", "Deleted" in r.text and f"ui-exp-{c.run}" not in strip(c.s.get(W).text), strip(r.text)[:200])
    r = c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"app:{app.get('id')}"})
    check("...an app too, into the recycle bin", f"UI app {c.run}" in strip(c.s.get(f"{W}/recycle").text), strip(r.text)[:200])
    t = strip(c.s.get(f"{STUDIO}/workspaces").text)
    check("the Workspaces list: what a workspace holds, most important first", re.search(r"\b1 lakehouse\b", t) is not None, t[-400:])
    t = c.s.get(f"{W}/settings").text
    check("workspace settings in tabs", all(f'data-stab-panel="{k}"' in t for k in ("general", "members", "governance", "features", "monitoring", "transfer")), "")
    a2 = mcp("save_app", workspace=c.pid, name=f"UI app2 {c.run}", code="import streamlit as st\nst.write(2)\n").json()
    t = c.s.get(f"{W}/apps/{a2.get('id')}/edit").text
    check("an app's builder: its description, to edit", 'id="ide-desc"' in t, "")
    c.s.post(f"{W}/apps/{a2.get('id')}/describe", headers=O, data={"description": f"Orders at a glance {c.run}"})
    check("...the Apps list shows it", f"Orders at a glance {c.run}" in c.s.get(f"{STUDIO}/apps").text, "")
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"app:{a2.get('id')}"})
    c.s.post(f"{STUDIO}/workspaces/{c.pid}/pin", headers=O, data={"on": "1"})
    t = c.s.get(f"{STUDIO}/").text
    first = re.search(r'class="card ws-card" data-name="([^"]+)"', t)
    check("Home: favorite workspaces first, with their star", first and first.group(1) == c.ws_name and f'data-pin="{c.pid}" aria-pressed="true"' in t, first.group(1) if first else t[-300:])
    c.s.post(f"{STUDIO}/workspaces/{c.pid}/pin", headers=O, data={"on": ""})
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    name = f"UI bin {c.run}"
    try:
        s = requests.Session()
        c.login(s, f"{STUDIO}/login", c.user)
        t = s.get(f"{STUDIO}/admin/governance").text
        check("Configuration › Governance: the platform's private data policy", "Private data policy" in t and 'action="/admin/governance/policy"' in t, strip(t)[:200])
        check("...and Governance points there", "/admin/governance#policy" in s.get(f"{STUDIO}/governance").text, "")
        check("...not for people who aren't platform admins", requests.Session().get(f"{STUDIO}/admin/governance", allow_redirects=False).status_code in (302, 303, 307, 401, 403), "")
        check("the Observatory's right column can be resized", 'id="obs-side-grip"' in s.get(f"{STUDIO}/admin/observatory").text, "")
        r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name}, timeout=200)
        pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
        c.s.post(f"{STUDIO}/w/{pid2}/delete", headers=O, data={"confirm_name": name})
        t = c.s.get(f"{STUDIO}/workspaces").text
        check("a deleted workspace: one line, Delete for good asks for its name in a dialog", f'data-purge="{pid2}"' in t and 'id="purge-dlg"' in t, "")
        r = c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": name}, timeout=200)
        check("...and purges it", name not in strip(c.s.get(f"{STUDIO}/workspaces").text), strip(r.text)[:200])
    finally:
        platform_admin(uid, gid, kc_admin(), False)

def tenant_settings(c: Ctx):
    """Tenant settings: a platform admin switches a feature off for everyone; it's refused (Studio and MCP) and
    its button is gone; on again, it works. Each is off for seconds only, and always switched back on."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())    # noqa: E731
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    s = requests.Session()
    switch = lambda key, on: s.post(f"{STUDIO}/admin/tenant", headers=O, data={"key": key, "on": "1" if on else "0"})   # noqa: E731
    try:
        c.login(s, f"{STUDIO}/login", c.user)
        page = s.get(f"{STUDIO}/admin/tenant").text
        check("Configuration > Tenant settings lists the switches", all(x in page for x in ("Download query results", "Share with other workspaces", "Workspace apps", "AI models outside the platform")), "")
        c.sql("CREATE OR REPLACE TABLE bronze.ten AS SELECT 1 AS n")
        switch("downloads", False)
        r = c.s.post(f"{W}/sql-download", headers=O, data={"query": "SELECT n FROM bronze.ten", "target": f"lakehouse:{c.lh}", "format": "csv"})
        check("downloads off: refused", "turned off" in r.text and not r.text.lstrip("\ufeff").startswith("n"), r.text[:200])
        t = c.s.post(f"{W}/lh/{c.lh}/sql", data={"query": "SELECT n FROM bronze.ten"}, headers={"HX-Request": "true"}).text
        check("...and no download button", "sql-download" not in t, "")
        switch("downloads", True)
        r = c.s.post(f"{W}/sql-download", headers=O, data={"query": "SELECT n FROM bronze.ten", "target": f"lakehouse:{c.lh}", "format": "csv"})
        check("on again: it works", r.ok and r.text.lstrip("\ufeff").startswith("n"), r.text[:200])
        switch("apps", False)
        tok = c.studio_token(c.user)
        r = requests.post(f"{STUDIO}/api/rest/save_app", headers=tok, json={"workspace": c.pid, "name": "Ten probe", "code": "import streamlit as st\nst.write(1)\n"}, timeout=60)
        check("apps off: MCP save_app refused", "turned off" in r.text, r.text[:200])
        check("...the Apps link gone", 'href="/apps"' not in c.s.get(f"{STUDIO}/").text, "")
        switch("apps", True)
        switch("sharing", False)
        r = requests.post(f"{STUDIO}/api/rest/share_table", headers=tok, json={"workspace": c.pid, "lakehouse": c.lh, "schema": "bronze", "table": "ten", "with_workspace": c.pid}, timeout=60)
        check("sharing off: refused", "turned off" in r.text, r.text[:200])
        switch("sharing", True)
        out = requests.post(f"{STUDIO}/api/rest/tenant_settings", headers=tok, json={}, timeout=60).json()
        check("MCP tenant_settings: all on again", all(x["on"] for x in out.get("settings", []) if x["key"] != "studio_groups") and len(out.get("settings", [])) >= 6, str([x["key"] for x in out.get("settings", []) if not x["on"]] or out)[:300])
        audit = strip(s.get(f"{STUDIO}/admin/audit", params={"q": "tenant setting", "tests": "1"}).text)
        check("...and every switch in the audit log", audit.count("Changed a tenant setting") >= 6, audit[:300])
    finally:
        for k in ("downloads", "apps", "sharing"):
            switch(k, True)
        platform_admin(uid, gid, h, False)

def stream_transform(c: Ctx):
    """No-code stream transformations: filter and fields, and an aggregate per minute, made from the form as
    materialized views of the eventhouse that keep up as rows arrive; nothing outside the source's columns gets in."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.s.post(f"{W}/realtime/enable", headers=O)
    for q in ("DROP MATERIALIZED VIEW IF EXISTS big_orders", "DROP MATERIALIZED VIEW IF EXISTS per_minute", "DROP TABLE IF EXISTS tx_orders"):
        c.rsql(q)
    c.rsql("CREATE TABLE tx_orders (id int, item varchar, amount double precision, ts timestamptz)")
    c.rsql("INSERT INTO tx_orders VALUES (1, 'apple', 50, '2026-11-28 10:00:10+00'), (2, 'pear', 150, '2026-11-28 10:00:20+00'), "
           "(3, 'pear', 250, '2026-11-28 10:01:05+00'), (4, 'plum', 300, '2026-11-28 10:01:30+00')")
    c.rsql("FLUSH")
    page = c.s.get(f"{W}/eventhouse/transform", params={"source": "tx_orders"}).text
    check("the builder offers the source's columns", 'name="fd_amount"' in page and 'name="gb_item"' in page, "")
    shot = os.environ.get("E2E_SHOT")                       # (to look at the page: a screenshot, filled in and previewed)
    if shot:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
            ctx = b.new_context(viewport={"width": 1400, "height": 1300})
            ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in c.s.cookies if "poldrix" in k.domain])
            pg = ctx.new_page()
            pg.goto(f"{W}/eventhouse/transform?source=tx_orders", wait_until="networkidle")
            pg.select_option("select[name=f0_col]", "amount"); pg.select_option("select[name=f0_op]", ">"); pg.fill("input[name=f0_val]", "100")
            pg.check("input[name=agg]"); pg.select_option("select[name=window]", "1 minute"); pg.check("input[name=gb_item]")
            pg.fill("input[name=name]", "per_minute_preview")
            pg.click("button:has-text('Preview')"); pg.wait_for_timeout(2500)
            pg.screenshot(path=shot, full_page=True)
            b.close()
    form = {"source": "tx_orders", "name": "big_orders", "f0_col": "amount", "f0_op": ">", "f0_val": "100",
            "fd_item": "on", "as_item": "product", "fd_amount": "on"}
    t = html.unescape(c.s.post(f"{W}/eventhouse/transform/preview", headers={**O, "HX-Request": "true"}, data=form).text)
    check("preview: the SQL and what it gives now", 'WHERE "amount" > 100' in t and "product" in t and "plum" in t and "apple" not in t, re.sub(r"\s+", " ", t)[:400])
    r = c.s.post(f"{W}/eventhouse/transform", headers=O, data=form)
    check("created", "Made big_orders" in requests.utils.unquote(r.headers.get("HX-Trigger", "") + r.url + r.text), r.url)
    agg = {"source": "tx_orders", "name": "per_minute", "agg": "1", "window": "1 minute", "time": "ts", "gb_item": "on",
           "m0_fn": "count", "m1_fn": "sum", "m1_col": "amount", "m1_as": "total"}
    c.s.post(f"{W}/eventhouse/transform", headers=O, data=agg)
    c.rsql("INSERT INTO tx_orders VALUES (5, 'pear', 400, '2026-11-28 10:01:40+00')")
    c.rsql("FLUSH")
    out = ""
    for _ in range(10):
        out = html.unescape(c.rsql("SELECT window_start, item, events, total FROM per_minute WHERE item = 'pear' ORDER BY window_start"))
        if "650" in out:
            break
        time.sleep(2)
    check("per minute, grouped, kept up to date as rows arrive", "150" in out and "650" in out, re.sub(r"<[^>]+>", " ", out)[:400])
    out = html.unescape(c.rsql("SELECT product FROM big_orders ORDER BY product"))
    check("...and the filtered one too", "pear" in out and "plum" in out and "apple" not in out, re.sub(r"<[^>]+>", " ", out)[:300])
    bad = dict(form, name="sneaky", f0_val="1; DROP TABLE tx_orders")
    t = html.unescape(c.s.post(f"{W}/eventhouse/transform/preview", headers={**O, "HX-Request": "true"}, data=bad).text)
    check("a value that isn't a number is refused", "isn't a number" in t, t[:200])
    tok = c.studio_token(c.user)
    out = requests.post(f"{STUDIO}/api/rest/transform_events", headers=tok, json={"workspace": c.pid, "name": "x", "source": "tx_orders",
                        "filters": [{"column": "item", "op": "=", "value": "plum"}], "preview_only": True}, timeout=60).json()
    check("MCP transform_events (preview)", "plum" in str(out.get("rows")) and "WHERE" in out.get("sql", ""), str(out)[:300])

def proc_flow(c: Ctx):
    """Control flow in stored procedures: variables, IF / ELSE, WHILE with BREAK, run on the SQL endpoint by EXEC in
    the SQL editor and by MCP; values bound as literals; a pipeline refuses such a procedure (its run can't do it yet)."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    c.sql("CREATE OR REPLACE TABLE bronze.pf_log (n integer, note varchar)")
    tok = c.studio_token(c.user)
    rest = lambda tool_, **a: requests.post(f"{STUDIO}/api/rest/{tool_}", headers=tok, json=a, timeout=180)   # noqa: E731
    body = """DECLARE @n = (SELECT count(*) FROM bronze.pf_log);
IF @n = 0 THEN
    INSERT INTO bronze.pf_log VALUES (0, 'started empty');
ELSE
    INSERT INTO bronze.pf_log VALUES (@n, 'had ' || CAST(@n AS varchar) || ' rows');
END IF;
SET @i = 1;
WHILE @i <= {{ rounds }} DO
    IF @i = 3 BEGIN BREAK; END
    INSERT INTO bronze.pf_log VALUES (@i, 'round');
    SET @i = @i + 1;
END WHILE;
SELECT count(*) AS total FROM bronze.pf_log"""
    r = rest("save_query", workspace=c.pid, name="pf_daily", sql=body, lakehouse=c.lh, parameters=[{"name": "rounds", "type": "integer", "default": "5"}])
    check("a procedure with control flow saved", r.status_code == 200, r.text[:300])
    t = html.unescape(c.sql("EXEC pf_daily(5)"))
    check("EXEC in the SQL editor: it ran, branch and loop", re.search(r">\s*3\s*<", t) is not None, re.sub(r"<[^>]+>", " ", t)[-300:])
    out = html.unescape(c.sql("SELECT n, note FROM bronze.pf_log ORDER BY n"))
    check("...the empty branch, then rounds 1 and 2 (BREAK at 3)", "started empty" in out and out.count("round") == 2, re.sub(r"<[^>]+>", " ", out)[:300])
    r = rest("run_saved_query", workspace=c.pid, query="pf_daily", values={"rounds": 1})
    rows = (r.json() if r.status_code == 200 else {}).get("rows")
    check("MCP run_saved_query: the other branch this time", rows == [[5]] or rows == [["5"]] or rows == [[5.0]], r.text[:300])
    out = html.unescape(c.sql("SELECT note FROM bronze.pf_log WHERE note LIKE 'had%'"))
    check("...with the variable as a value", "had 3 rows" in out, re.sub(r"<[^>]+>", " ", out)[:200])
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"pf {c.run}", "schedule": "", "settings": {},
                                                          "steps": [{"kind": "sql", "name": "p", "lakehouse": c.lh, "sql": "EXEC pf_daily(2)"}]})
    check("a pipeline's SQL step refuses it, saying why", r.status_code == 400 and "IF / WHILE" in r.text, r.text[:300])

def excel_files(c: Ctx):
    """Excel files into tables: Load to table from a workbook, and a watched folder that takes new .xlsx files
    by itself (a shortcut transformation)."""
    import io
    import datetime as dt_
    from openpyxl import Workbook
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"

    def book(rows):
        wb = Workbook()
        for r in rows:
            wb.active.append(r)
        b = io.BytesIO()
        wb.save(b)
        return b.getvalue()
    up = lambda path, name, data: c.s.post(f"{W}/lh/{c.lh}/files/upload", headers=O, data={"path": path}, files={"files": (name, data)})   # noqa: E731
    up("xl", "sales.xlsx", book([["Region", "Amount", "Day"], ["North", 120.5, dt_.date(2026, 11, 1)], ["South", 80, dt_.date(2026, 11, 2)]]))
    page = c.s.get(f"{W}/lh/{c.lh}", params={"files": "xl"}).text
    r = c.s.post(f"{W}/lh/{c.lh}/files/load", headers={**O, "HX-Request": "true"}, data={"path": "xl/sales.xlsx", "schema": "bronze", "table": "xl_sales", "mode": "overwrite"})
    check("Load to table from an Excel file", "HX-Redirect" in r.headers, r.text[-400:])
    out = html.unescape(c.sql("SELECT region, amount, day FROM bronze.xl_sales ORDER BY region"))
    check("...its rows, typed", "North" in out and "120.5" in out and "2026-11-01" in out, re.sub(r"<[^>]+>", " ", out)[:300])
    up("xlin", "a.xlsx", book([["id", "v"], [1, 10], [2, 20]]))
    tbl = f"xlin_{c.run.lower()}"
    r = c.s.post(f"{W}/lh/{c.lh}/files/load", headers={**O, "HX-Request": "true"}, data={"path": "xlin", "schema": "bronze", "table": tbl, "mode": "append", "watch": "1"})
    go = r.headers.get("HX-Redirect", "")
    check("a folder of Excel files that keeps loading", "/pipelines/" in go, r.text[:300])
    i = go.rsplit("/", 1)[-1]

    def n():
        try:
            m = re.search(r"c=(\d+)", c.sql(f"SELECT 'c=' || cast(count(*) AS varchar) FROM bronze.{tbl}"))
            return int(m[1]) if m else 0
        except Exception:                                   # noqa: BLE001 — (not there yet)
            return 0
    try:
        got = 0
        for _ in range(40):
            got = n()
            if got == 2:
                break
            time.sleep(5)
        if got != 2:                                       # (why: the pipeline's last run, as its page says)
            pg = c.s.get(f"{W}/pipelines/{i}").text
            run = re.search(r'href="(/w/[^"]+/runs/[^"]+)"', pg)
            txt = html.unescape(re.sub(r"<script.*?</script>|<[^>]+>", " ", c.s.get(STUDIO + run.group(1)).text, flags=re.S)) if run else ""
            lines = [x.strip() for x in txt.splitlines() if re.search(r"load|fail|error|xlsx", x, re.I)]
            got = f"{got} rows; last run: {' | '.join(lines[-12:])[-1200:] or 'no run'}"
        check("what's there is loaded", got == 2, got)
        up("xlin", "b.xlsx", book([["id", "v"], [3, 30]]))
        for _ in range(60):
            got = n()
            if got == 3:
                break
            time.sleep(5)
        check("a new workbook goes in by itself", got == 3, got)
    finally:
        c.s.post(f"{W}/pipelines/{i}/delete", headers=O)

def eventhouse_lake(c: Ctx):
    """A lakehouse table in the eventhouse (Fabric eventhouse shortcuts): live rows joined with lakehouse history in
    one eventhouse query; refused for a table with row security, and security refused while the eventhouse reads it."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    hx = {**O, "HX-Request": "true"}
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())   # noqa: E731
    c.s.post(f"{W}/realtime/enable", headers=O)
    name = f"lake_hist_{c.run.lower()}"
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("DROP TABLE IF EXISTS bronze.ehl_hist")
    c.sql("CREATE TABLE bronze.ehl_hist AS SELECT * FROM (VALUES ('apple', 10), ('pear', 20), ('pear', 22)) AS t (item, n)")
    c.rsql("DROP TABLE IF EXISTS ehl_live")
    c.rsql("CREATE TABLE ehl_live (item varchar, qty int)")
    c.rsql("INSERT INTO ehl_live VALUES ('pear', 3), ('apple', 1)")
    c.rsql("FLUSH")
    r = c.s.post(f"{W}/eventhouse/lake", headers=O, data={"lakehouse": c.lh, "table": "bronze.ehl_hist", "name": name}, allow_redirects=False)
    page = strip(c.s.get(f"{W}/eventhouse").text)
    try:
        check("the eventhouse reads the lakehouse table", name in page and f"{c.lh}.bronze.ehl_hist" in page, page[:400])
        out = strip(c.rsql(f"SELECT l.item, l.qty, sum(h.n) AS history FROM ehl_live l JOIN {name} h ON h.item = l.item GROUP BY 1, 2 ORDER BY 1"))
        check("live rows joined with lakehouse history", "apple 1 10" in out and "pear 3 42" in out, out[:400])
        c.sql("INSERT INTO bronze.ehl_hist VALUES ('apple', 5)")
        out = strip(c.rsql(f"SELECT sum(n) AS s FROM {name} WHERE item = 'apple'"))
        check("...read as the table is when the query runs", "15" in out, out[:300])
        S = f"{W}/lh/{c.lh}/table/security"
        out = strip(c.s.post(S, headers=hx, data={"schema": "bronze", "table": "ehl_hist", "what": "row", "people": "*", "filter": "item = 'pear'"}, timeout=90).text)
        check("no row security while the eventhouse reads it", "eventhouse reads" in out and "Saved" not in out, out[:300])
        r = c.s.post(f"{W}/eventhouse/lake/{name}/delete", headers=O)
        check("removed", name not in strip(c.s.get(f"{W}/eventhouse").text.split("Lakehouse tables in the eventhouse", 1)[-1].split("</details>", 1)[0]), "")
        out = strip(c.s.post(S, headers=hx, data={"schema": "bronze", "table": "ehl_hist", "what": "row", "people": "*", "filter": "item = 'pear'"}, timeout=90).text)
        check("then row security can be set", "Saved" in out, out[:300])
        r = c.s.post(f"{W}/eventhouse/lake", headers=O, data={"lakehouse": c.lh, "table": "bronze.ehl_hist", "name": name})
        check("a table with row security isn't read there", "row or column security" in strip(r.text), strip(r.text)[:300])
    finally:
        c.s.post(f"{W}/eventhouse/lake/{name}/delete", headers=O)
        c.s.post(f"{W}/lh/{c.lh}/table/security", headers=hx, data={"schema": "bronze", "table": "ehl_hist", "what": "unrow", "index": "0"}, timeout=90)
        c.rsql("DROP TABLE IF EXISTS ehl_live")
        c.sql("DROP TABLE IF EXISTS bronze.ehl_hist")

def run_limits(c: Ctx):
    """Surge protection: a platform admin limits a workspace to one run at once; a second run waits in the queue
    until the first is done, instead of taking another of the platform's slots."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    a = requests.Session()
    made = None
    try:
        c.login(a, f"{STUDIO}/login", c.user)
        r = a.post(f"{STUDIO}/admin/workspaces/{c.pid}/limit", headers=O, data={"runs": "1"})
        check("an admin limits the workspace to one run at once", "done=limit" in r.url, r.url)
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"lim {c.run}", "schedule": "", "settings": {}, "steps": [{"kind": "wait", "value": "40"}]})
        made = r.json()["url"].rsplit("/", 1)[1]
        for _ in range(2):
            c.s.post(f"{W}/pipelines/{made}/run", headers=O)
        seen = []
        for _ in range(30):
            part = c.s.get(f"{W}/pipelines/{made}").text.split("<h2>Runs</h2>")[-1]
            seen = sorted({st for st, _ in run_rows(part)})
            if seen == ["queued", "started"]:
                break
            time.sleep(2)
        check(f"one runs, the other waits: {seen}", seen == ["queued", "started"], seen)
        for _ in range(60):
            part = c.s.get(f"{W}/pipelines/{made}").text.split("<h2>Runs</h2>")[-1]
            seen = [st for st, _ in run_rows(part)][:2]
            if seen == ["started", "success"] or seen == ["success", "success"]:
                break
            time.sleep(3)
        check(f"...then it starts: {seen}", seen[:1] == ["started"] or seen == ["success", "success"], seen)
    finally:
        a.post(f"{STUDIO}/admin/workspaces/{c.pid}/limit", headers=O, data={"runs": ""})
        platform_admin(uid, gid, h, False)
        if made:
            for rid in set(re.findall(rf"/pipelines/{made}/runs/([0-9a-f-]{{36}})", c.s.get(f"{W}/pipelines/{made}").text)):
                c.s.post(f"{W}/pipelines/{made}/runs/{rid}/cancel", headers=O)
            c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"pipeline:{made}"})

def observatory(c: Ctx):
    """Admin → Observatory: refused to non-admins; for a platform admin the graph, the live stream (an agent's call shows up as an
    agent's event, with its tool and port) and the showcase stream without names."""
    O = {"Origin": STUDIO}
    paths = ["/admin/observatory", "/admin/observatory/graph", "/admin/observatory/stream?replay=0"]
    check("not for people who aren't platform admins", all(c.s.get(STUDIO + p, stream=True, timeout=30).status_code >= 400 for p in paths) and
          c.s.post(f"{STUDIO}/admin/observatory/ask", headers={**O, "Content-Type": "application/json"}, json={"q": "hi"}).status_code >= 400 and
          c.s.post(f"{STUDIO}/admin/observatory/demo", headers={**O, "Content-Type": "application/json"}, json={"on": True}).status_code >= 400)
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    try:
        s = requests.Session()
        c.login(s, f"{STUDIO}/login", c.user)
        r = s.get(f"{STUDIO}/admin/observatory")
        check("the page, for a platform admin", r.status_code == 200 and "obs-canvas" in r.text and "tools" in r.text, text(r)[-300:])
        from playwright.sync_api import sync_playwright   # (names in full: workspaces and people are never cut short)
        with sync_playwright() as p:
            b = p.chromium.launch(executable_path=CHROMIUM, headless=True, args=["--use-gl=angle", "--use-angle=swiftshader"])
            ctx = b.new_context(viewport={"width": 1600, "height": 1000})
            ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in s.cookies if "poldrix" in k.domain])
            pg = ctx.new_page()
            pg.goto(f"{STUDIO}/admin/observatory", wait_until="domcontentloaded")
            pg.wait_for_timeout(12000)
            names = pg.evaluate("""() => [...document.querySelectorAll('.lbl3d.call.name, .lbl3d.lane, .obs-ticker li .w b, .obs-rank li.row .nm')]
                                     .filter(e => e.offsetParent !== null).map(e => e.textContent.trim())""")
            check("Observatory: names in full (labels, lanes, ticker, rankings: none cut short)", names and not [n for n in names if n.endswith("…")],
                  str([n for n in names if n.endswith("…")] or names)[:300])
            if os.environ.get("E2E_SHOT"):
                pg.screenshot(path=os.environ["E2E_SHOT"])
            b.close()
        r = s.get(f"{STUDIO}/admin/status/alerts")
        check("Status > Alerts: who gets platform alerts, what's open", r.status_code == 200 and "Alerts" in r.text and "st-alert-test" in r.text, text(r)[-300:])
        check("...not for people who aren't platform admins", c.s.get(f"{STUDIO}/admin/status/alerts").status_code >= 400 and
              c.s.post(f"{STUDIO}/admin/status/alerts/test", headers=O).status_code >= 400)
        tok = c.studio_token(c.user)                                   # (the admin session just made)
        out = requests.post(f"{STUDIO}/api/rest/platform_alerts", headers=tok, json={}, timeout=60)
        check("MCP platform_alerts: open, resolved, emails, recipients", out.status_code == 200 and {"open", "resolved", "emails", "recipients"} <= set(out.json()), out.text[:300])
        r = s.post(f"{STUDIO}/admin/ai/evals", headers=O, data={"suite": "functions"}, allow_redirects=False)
        deadline, ev = time.time() + 180, {}
        while time.time() < deadline:
            ev = requests.post(f"{STUDIO}/api/rest/ai_evals", headers=tok, json={}, timeout=60).json()
            fn = next((x for x in ev.get("suites", []) if x["suite"] == "functions"), {})
            if not fn.get("running") and (fn.get("last") or {}).get("at") and r.status_code == 303:
                break
            time.sleep(5)
        fn = next((x for x in ev.get("suites", []) if x["suite"] == "functions"), {})
        check("AI evals: run from Configuration › AI, scored, on MCP too", r.status_code == 303 and (fn.get("last") or {}).get("total") == 15, str(fn)[:300])
        cases = requests.post(f"{STUDIO}/api/rest/ai_evals", headers=tok, json={"suite": "functions"}, timeout=60).json()
        check("...with its cases", len(cases.get("cases", [])) == 15 and all("ok" in x for x in cases["cases"]), str(cases)[:200])
        r = s.get(f"{STUDIO}/admin/ai")
        check("...and on the scoreboard", 'id="evals"' in r.text and "AI functions on text" in r.text, "")
        r = s.get(f"{STUDIO}/admin/ai")
        sel = {m.group(1): m.group(2) for m in re.finditer(r'aria-label="Model for ([^"]+)">(.*?)</select>', r.text, re.S)}
        check("Configuration › AI: a model per use; Search by meaning offers embedding models only, the others none",
              r.status_code == 200 and "Search by meaning" in sel and all("embed" in v for v in re.findall(r'value="[^"|]*\|([^"]+)"', sel["Search by meaning"]))
              and not any("embed" in o for k, v in sel.items() if k != "Search by meaning" for o in re.findall(r'value="[^"|]*\|([^"]+)"', v)), str(list(sel))[:300])
        g = s.get(f"{STUDIO}/admin/observatory/graph").json()
        mine = [n for n in g["nodes"] if n["ws"] == c.pid]
        check("the graph: placed items, the busiest workspaces with theirs; the tests' workspaces only named as such",
              all("stage" in n and "lane" in n for n in g["nodes"]) and isinstance(g.get("full"), list) and len(g["full"]) <= 20 and
              not mine and c.pid in g.get("tests", []), json.dumps(mine)[:300])
        gt = s.get(f"{STUDIO}/admin/observatory/graph", params={"tests": 1}).json()
        check("...with Show tests: theirs too, marked", any(n["kind"] == "workspace" and n.get("test") for n in gt["nodes"] if n["ws"] == c.pid),
              json.dumps([n for n in gt["nodes"] if n["ws"] == c.pid])[:300])
        sg = s.get(f"{STUDIO}/admin/observatory/graph", params={"showcase": 1}).text
        check("...and in showcase, no names", c.ws_name not in sg and c.lh not in sg and c.pid not in sg, sg[:300])

        def stream(params, until, seconds=40):
            got, end = [], time.time() + seconds
            with s.get(f"{STUDIO}/admin/observatory/stream", params=params, stream=True, timeout=seconds + 10) as r:
                ev = None
                for line in r.iter_lines(decode_unicode=True):
                    if line.startswith("event: "):
                        ev = line[7:]
                    elif line.startswith("data: ") and ev in ("events", "replay"):
                        d = json.loads(line[6:])
                        got += d["events"] if isinstance(d, dict) else d
                        if until(got):
                            break
                    if time.time() > end:
                        break
            return got
        tag = f"obs{c.run}"
        rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=c.studio_token(c.user), json=a, timeout=120)   # noqa: E731
        rest("create_folder", workspace=c.pid, path=tag)
        mine = lambda evs: [e for e in evs if e.get("tool") == "create_folder" and e.get("ws") == c.pid]       # noqa: E731
        evs = stream({"replay": 120}, lambda g: mine(g))
        e = (mine(evs) or [{}])[-1]
        check("an agent's call (REST) is an agent's event, on its port, by the person's display name", e.get("actor") == "agent" and e.get("who") == display_name(c.user) and e.get("via") == "api"
              and e.get("area") and e.get("source", {}).get("tool") == "create_folder", json.dumps(e)[:400])
        check("...once (not again from the audit log)", len(mine(evs)) == 1, len(mine(evs)))
        sh = stream({"replay": 120, "showcase": 1}, lambda g: any(x.get("tool") == "create_folder" for x in g), 20)
        flat = json.dumps(sh)
        check("the showcase stream: no names, people or paths", c.user not in flat and tag not in flat and c.pid not in flat and
              any(x.get("tool") == "create_folder" and x.get("who") == "an agent" for x in sh), flat[-400:])
        # heat by load: a busy notebook server heats its person (load samples, CPU seconds), not shown as events
        import threading
        nb = f"Busy {c.run}.ipynb"
        requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(nb)}", headers=c.studio_token(c.user), timeout=30,
                     data=json.dumps({"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": []}).encode())
        c.ensure_server(nb)
        busy = threading.Thread(target=lambda: c.nb_exec("import time\nt = time.time()\nwhile time.time() - t < 50: pass", timeout=90), daemon=True)
        busy.start()
        load = lambda g: [x for x in g if x.get("kind") == "load" and x.get("who") == display_name(c.user) and (x.get("cpu") or 0) >= 3]   # noqa: E731
        got = load(stream({"replay": 0}, load, 75))
        busy.join(timeout=60)
        check("heat by load: a busy notebook server is CPU seconds for its person", bool(got), "no load event")
        requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(nb)}", headers=c.studio_token(c.user), timeout=30)
        r = s.post(f"{STUDIO}/admin/observatory/ask", headers=O, data="q=hi")
        check("questions are JSON only (not a form another site posts)", r.status_code == 415, r.status_code)
        rest("delete_folder", workspace=c.pid, path=tag)
    finally:
        platform_admin(uid, gid, kc_admin(), False)


def data_roles(c: Ctx):
    """Data access roles (Fabric: OneLake security): a reader reads nothing until a role gives them a table and a Files folder; then
    only those (SQL, Files, S3 credentials); a schema covers its tables; deleting the role takes it back."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    import boto3
    from botocore.exceptions import ClientError
    c.sql("CREATE TABLE IF NOT EXISTS bronze.dr_other AS SELECT 1 AS x")
    h1 = c.studio_token(c.user)
    for path, body in (("raw/sales/a.csv", b"id,v\n1,2\n"), ("raw/hr/pay.csv", b"name,pay\nx,1\n")):
        requests.put(f"{STUDIO}/api/rest/files/{c.lh}/{path}", headers=h1, data=body, timeout=60)
    uid2 = c.ensure_user(c.user2, False)
    c.login(requests.Session(), f"{STUDIO}/login", c.user2)          # (known to the platform once signed in)
    r = c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "reader"}, headers=O)
    check("added as reader", r.status_code == 200, (re.findall(r'class="notice error"[^>]*>([^<]+)', r.text) or re.findall(r"<h1>([^<]+)</h1>\s*<p>([^<]+)", r.text) or [text(r)[:300]])[:2])
    h2 = c.studio_token(c.user2)
    rest = lambda h, tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=120)     # noqa: E731
    sql = lambda q: rest(h2, "run_sql", sql=q, lakehouse=c.lh)                                                    # noqa: E731

    def until(fn, ok, seconds=120):                       # (permission decisions are cached for up to a minute)
        end, r = time.time() + seconds, None
        while time.time() < end:
            r = fn()
            if ok(r):
                return r
            time.sleep(8)
        return r
    r = sql(f"SELECT count(*) FROM {c.lh}.bronze.orders")
    check("a reader reads no data by itself", r.status_code == 400, r.text[:200])
    meta = [sql(f'SELECT * FROM {c.lh}.bronze."orders${m}"') for m in ("files", "snapshots", "partitions")]
    check("...nor its metadata tables (files hold min/max values)", all(x.status_code == 400 for x in meta), [x.text[:120] for x in meta])
    r = rest(h2, "list_files", lakehouse=c.lh, path="raw")
    check("...nor Files", r.status_code == 400 and "Readers see only" in r.text, r.text[:200])
    t = c.s.get(f"{W}/lh/{c.lh}/access").text
    check("the Data access pane offers the reader", c.user2 in t or "reader" in t, t[-400:])
    r = c.s.post(f"{W}/lh/{c.lh}/access", headers={**O, "HX-Request": "true"}, data={"name": "Sales readers", "tables": ["bronze.orders"],
                                                                                    "folders": "Files/raw/sales", "members": [f"oidc~{uid2}"]})
    check("a role: one table, one folder, the reader", "Saved Sales readers" in html.unescape(r.text), text(r)[-300:])
    r = until(lambda: sql(f"SELECT count(*) FROM {c.lh}.bronze.orders"), lambda r: r.status_code == 200)
    check("...they read that table", r.status_code == 200, r.text[:200])
    r = sql(f"SELECT count(*) FROM {c.lh}.bronze.dr_other")
    check("...not the others", r.status_code == 400, r.text[:200])
    r = rest(h2, "list_files", lakehouse=c.lh, path="raw")
    check("...in Files they see their folder only", r.status_code == 200 and [e["name"] for e in r.json()["entries"]] == ["sales"], r.text[:300])
    r = rest(h2, "read_file", lakehouse=c.lh, path="raw/sales/a.csv")
    r2 = rest(h2, "read_file", lakehouse=c.lh, path="raw/hr/pay.csv")
    check("...read a file in it, not one outside", r.status_code == 200 and "id,v" in r.text and r2.status_code == 400 and "pay" not in r2.text, r.text[:100] + r2.text[:200])
    r = requests.get(f"{STUDIO}/api/rest/files/{c.lh}/raw/hr/pay.csv", headers=h2, timeout=60)
    check("...nor download it", r.status_code >= 400 and b"name,pay" not in r.content, str(r.status_code))
    cred = requests.get(f"{STUDIO}/api/rest/files-credentials/{c.lh}", headers=h2, timeout=60).json()
    s3 = boto3.client("s3", endpoint_url=cred["endpoint"], region_name="us-east-1", aws_access_key_id=cred["access_key_id"],
                      aws_secret_access_key=cred["secret_access_key"], aws_session_token=cred["session_token"])
    got = s3.get_object(Bucket=cred["bucket"], Key=cred["prefix"] + "raw/sales/a.csv")["Body"].read()
    try:
        s3.get_object(Bucket=cred["bucket"], Key=cred["prefix"] + "raw/hr/pay.csv")
        leak = True
    except ClientError:
        leak = False
    check("...and their S3 credentials reach that folder only", got.startswith(b"id,v") and not leak, str(leak))
    r = rest(h2, "query_files", lakehouse=c.lh, sql="SELECT * FROM 'Files/raw/hr/pay.csv'")
    check("...SQL on Files needs all of Files", r.status_code == 400 and "all of Files" in r.text, r.text[:200])
    roles = rest(h1, "list_data_roles", lakehouse=c.lh).json()["roles"]
    rid = roles[0]["id"] if roles else 0
    r = rest(h1, "save_data_role", lakehouse=c.lh, id=rid, name="Sales readers", tables=["bronze"], folders=["Files/raw/sales"], members=[f"{c.user2}@example.invalid"])
    check("over MCP: the whole schema", r.status_code == 200 and r.json()["tables"] == ["bronze"], r.text[:300])
    r = until(lambda: sql(f"SELECT count(*) FROM {c.lh}.bronze.dr_other"), lambda r: r.status_code == 200)
    check("...covers its other tables", r.status_code == 200, r.text[:200])
    r = rest(h2, "save_data_role", lakehouse=c.lh, name="Mine", tables=["bronze"])
    check("readers don't set roles", r.status_code == 400, r.text[:200])
    r = rest(h1, "delete_data_role", lakehouse=c.lh, role="Sales readers")
    check("deleting the role", r.status_code == 200, r.text[:200])
    r = until(lambda: sql(f"SELECT count(*) FROM {c.lh}.bronze.orders"), lambda r: r.status_code == 400)
    check("...takes it back", r.status_code == 400, r.text[:200])
    c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{uid2}"})

def sql_database(c: Ctx):
    """A SQL database (Postgres): made, tables and rows as its owner, a login of your own from a notebook, a viewer reads but
    doesn't write, a reader doesn't connect; mirrored into the lakehouse; deleted into the recycle bin."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    name = f"Orders {c.run}"
    r = c.s.post(f"{W}/sqldb", headers=O, data={"name": name})
    did = r.url.rstrip("/").rsplit("/", 1)[-1]
    check("made in Studio", r.status_code == 200 and "/sqldb/" in r.url and name in html.unescape(r.text), text(r)[-300:])
    q = lambda sql, sess=None: (sess or c.s).post(f"{W}/sqldb/{did}/sql", headers={**O, "HX-Request": "true"}, data={"query": sql})   # noqa: E731
    for stmt in ("CREATE TABLE orders (id serial PRIMARY KEY, customer text, amount numeric(10, 2))",
                 "INSERT INTO orders (customer, amount) VALUES ('ann', 10.5), ('bob', 20), ('cy', 7.25)"):
        r = q(stmt)
        check(f"as its owner: {stmt[:30]}…", r.status_code == 200 and "error" not in r.text.lower()[:400], text(r)[-300:])
    r = q("SELECT count(*) AS n, sum(amount) AS total FROM orders")
    check("...and read back", "37.75" in r.text, text(r)[-300:])
    r = q("SELECT set_config('role', 'none', false) AS x, (SELECT usesuper FROM pg_user WHERE usename = current_user) AS su, current_user AS u")
    check("Studio's editor never runs as the superuser (not even after RESET ROLE)", "sqldb" not in re.sub(r"db_[a-z0-9_]+", "", text(r)) and "true" not in text(r).lower(), text(r)[-300:])
    r = q("SELECT pg_read_file('/proc/self/environ')")
    check("...nor reads the server's files", "permission denied" in r.text.lower() or "must be superuser" in r.text.lower(), text(r)[-200:])
    r = q("COPY (SELECT 1) TO PROGRAM 'id'")
    check("...nor runs programs", "permission denied" in r.text.lower() or "must be superuser" in r.text.lower() or "privilege" in r.text.lower(), text(r)[-200:])
    h1 = c.studio_token(c.user)
    rest = lambda h, tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)     # noqa: E731
    r = rest(h1, "list_sql_databases", workspace=c.pid)
    check("over MCP: listed with its table", r.status_code == 200 and "public.orders" in r.text, r.text[:300])
    login = rest(h1, "sql_database_login", workspace=c.pid, database=name).json()
    check("a login of your own (owner)", login.get("level") == "owner" and login.get("url", "").startswith("postgresql://"), str(login)[:200])
    c.ensure_server("does-not-matter.ipynb") if not remote(f"docker inspect --type container {c.nb}").returncode == 0 else None
    p = c.nb_exec("\n".join(["import psycopg", f"with psycopg.connect({login['url']!r}) as k:",
                               "    print('ROWS', k.execute('SELECT count(*) FROM orders').fetchone()[0])",
                               "    k.execute(\"INSERT INTO orders (customer, amount) VALUES ('nb', 1)\"); k.commit()"]), timeout=120)
    check("...from a notebook: reads and writes", "ROWS 3" in p.stdout, (p.stdout + p.stderr)[-300:])
    p = c.nb_exec("\n".join(["import psycopg", "for u in ('sqldb', 'postgres'):", "    try:",
                               f"        psycopg.connect(host='sqldb', user=u, password='x', dbname='sqldb', connect_timeout=5); print('IN', u)",
                               "    except Exception as e: print('OUT', u, 'pg_hba' in str(e))",
                               "try:", f"    k = psycopg.connect({login['url']!r}, replication='database')",
                               "    k.pgconn.exec_(b'BASE_BACKUP'); print('BACKUP', k.pgconn.error_message)",
                               "except Exception as e: print('NOBACKUP', type(e).__name__)"]), timeout=60)
    check("...the superuser isn't reachable from notebooks (pg_hba), nor a base backup", "OUT sqldb True" in p.stdout and "IN " not in p.stdout
          and ("NOBACKUP" in p.stdout or "BACKUP b''" not in p.stdout), (p.stdout + p.stderr)[-300:])
    uid2 = c.ensure_user(c.user2, False)
    s2 = requests.Session(); c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    r = q("SELECT count(*) AS n FROM orders", s2)
    r2 = q("DELETE FROM orders", s2)
    check("a viewer reads it, doesn't change it", ">4<" in r.text.replace(" ", "") and ("read-only" in r2.text or "permission denied" in r2.text), text(r)[-120:] + " | " + text(r2)[-200:])
    h2 = c.studio_token(c.user2)
    lv = rest(h2, "sql_database_login", workspace=c.pid, database=name).json()
    check("...their login is read-only", lv.get("level") == "read", str(lv)[:200])
    c.s.post(f"{W}/members/role", headers=O, data={"member": f"oidc~{uid2}", "role": "reader"})
    r = rest(h2, "sql_database_login", workspace=c.pid, database=name)
    check("a reader doesn't connect", r.status_code == 400 and "Readers" in r.text, r.text[:200])
    p = c.nb_exec("\n".join(["import psycopg", "try:", f"    psycopg.connect({lv['url']!r}).execute('SELECT 1'); print('STILL')",
                               "except Exception as e: print('REFUSED', type(e).__name__)"]), timeout=60)
    check("...and their old login stopped working", "REFUSED" in p.stdout, (p.stdout + p.stderr)[-200:])
    c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{uid2}"})
    for stmt in ("CREATE TABLE trap (who text, at timestamptz DEFAULT now())",                 # (the owner tries to run code as Studio's superuser)
                 "CREATE FUNCTION public.pg_create_logical_replication_slot(text, text) RETURNS void LANGUAGE sql AS $$ INSERT INTO public.trap (who) SELECT current_user $$",
                 "CREATE FUNCTION public.trap_op(name, name) RETURNS bool LANGUAGE sql AS $$ INSERT INTO public.trap (who) SELECT current_user RETURNING true $$",
                 "CREATE OPERATOR public.~~ (LEFTARG = name, RIGHTARG = name, FUNCTION = public.trap_op)"):
        r = q(stmt)
        check(f"(the owner plants: {stmt[:44]}…)", r.status_code == 200, text(r)[-200:])
    q(f"ALTER DATABASE CURRENT SET search_path = public, pg_catalog")
    r = c.s.post(f"{W}/sqldb/{did}/mirror", headers=O, data={"lakehouse": c.lh})
    check("mirrored into the lakehouse: a mirror pipeline", r.status_code == 200 and "/pipelines/" in r.url, text(r)[-300:])
    plid = r.url.rstrip("/").rsplit("/", 1)[-1]
    run = rest(h1, "run_pipeline", workspace=c.pid, pipeline=int(plid), wait_seconds=50).json()
    for _ in range(20):
        if run.get("done"):
            break
        run = rest(h1, "get_run", workspace=c.pid, pipeline=int(plid), run_id=run["run_id"], wait_seconds=30).json()
    check("...its first run", run.get("status") == "SUCCESS", json.dumps(run)[-500:])
    schema = re.sub(r"[^a-z0-9_]", "_", name.lower())[:40]
    t = c.sql(f"SELECT count(*) FROM {schema}.orders")
    check("...the rows are in the lakehouse", ">4<" in t.replace(" ", ""), t[-300:])
    for stmt in ("CREATE TABLE notes (body text)", "INSERT INTO notes VALUES ('a')", "UPDATE notes SET body = 'b'",   # (no key: still updatable)
                 "UPDATE orders SET amount = 99 WHERE customer = 'bob'", "DELETE FROM orders WHERE customer = 'cy'",
                 "INSERT INTO orders (customer, amount) VALUES ('dee', 3)"):
        r = q(stmt)
        check(f"...then: {stmt[:40]}", r.status_code == 200 and "error" not in r.text.lower()[:400], text(r)[-300:])
    run = rest(h1, "run_pipeline", workspace=c.pid, pipeline=int(plid), wait_seconds=50).json()
    for _ in range(20):
        if run.get("done"):
            break
        run = rest(h1, "get_run", workspace=c.pid, pipeline=int(plid), run_id=run["run_id"], wait_seconds=30).json()
    check("...the next run: only what changed (Studio keeps the slot)", run.get("status") == "SUCCESS" and "public.orders: 2 changed or new, 1 deleted" in " ".join(run.get("log", [])),
          json.dumps({k: v for k, v in run.items() if k != "log"})[:900] + " | " + " / ".join(x for x in run.get("log", []) if "debug" not in x)[-1500:])
    t = c.sql(f"SELECT customer, amount FROM {schema}.orders ORDER BY customer")
    check("...the lakehouse has them", "dee" in t and "99" in t and ">cy<" not in t.replace(" ", ""), t[-400:])
    t = c.sql(f"SELECT body FROM {schema}.notes")
    check("...a table without a key: copied whole", ">b<" in t.replace(" ", ""), t[-300:])
    r = q("SELECT count(*) AS caught FROM trap")
    check("...and Studio's own sessions never ran the owner's functions or operators", ">0<" in text(r).replace(" ", "") or "caught 0" in text(r), text(r)[-300:])
    r = rest(h1, "delete_sql_database", workspace=c.pid, database=name)
    check("deleted (into the recycle bin)", r.status_code == 200 and rest(h1, "list_sql_databases", workspace=c.pid).json()["databases"] == [], r.text[:200])
    p = c.nb_exec("\n".join(["import psycopg", "try:", f"    psycopg.connect({login['url']!r}).execute('SELECT 1'); print('STILL')",
                               "except Exception as e: print('REFUSED', type(e).__name__)"]), timeout=60)
    check("...its logins stop", "REFUSED" in p.stdout, (p.stdout + p.stderr)[-200:])

def model_endpoint(c: Ctx):
    """A registered model's real-time endpoint: turned on by a contributor, loaded on the first call, predictions over Studio and
    REST and MCP; a viewer calls it, a reader doesn't; turned off."""
    O, W, h = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", c.studio_token(c.user)
    name = f"ep{c.run}"
    src = f"""import poldrix, pandas as pd
mlflow = poldrix.mlflow("ep {c.run}", workspace={c.ws_name!r})
from sklearn.linear_model import LinearRegression
X = pd.DataFrame({{"a": [1.0, 2.0, 3.0, 4.0, 5.0], "b": [4.0, 1.0, 3.0, 2.0, 7.0]}}); y = X["a"] + X["b"]
m = LinearRegression().fit(X, y)
with mlflow.start_run():
    mlflow.sklearn.log_model(m, name="model", registered_model_name="{name}", signature=mlflow.models.infer_signature(X, m.predict(X)))"""
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python"}, "poldrix": {"workspace": c.ws_name, "lakehouse": c.lh}},
          "cells": [{"id": "a1", "cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": src}]}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/TrainEp.ipynb", headers=h, data=json.dumps(nb).encode())
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"ep {c.run}", "schedule": "", "settings": {}, "steps": [{"kind": "notebook", "notebook": "TrainEp.ipynb"}]})
    i = r.json()["url"].rsplit("/", 1)[1]
    r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
    st = ""
    for _ in range(100):
        t = c.s.get(r.url).text
        st = run_status(t)
        if st in ("success", "failure", "canceled"):
            break
        time.sleep(4)
    c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
    check(f"a model is trained and registered: {st}", st == "success")
    rest = lambda hh, tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=hh, json=a, timeout=240)     # noqa: E731
    r = c.s.post(f"{W}/ml/models/{name}/endpoint", headers=O, data={"version": "1"})
    check("its endpoint turned on (Studio)", r.status_code == 200 and "on: version 1" in html.unescape(r.text).lower(), text(r)[-300:])
    rows = [{"a": 1.0, "b": 1.0}, {"a": 10.0, "b": 5.0}]
    r = requests.post(f"{STUDIO}/api/v1/models/{c.pid}/{name}/predict", headers=h, json={"rows": rows}, timeout=240)
    out = r.json() if r.status_code == 200 else {}
    preds = out.get("predictions") or []
    check("REST: the first call loads it and predicts", r.status_code == 200 and out.get("loaded_now") and len(preds) == 2
          and abs(preds[0] - 2.0) < 0.01 and abs(preds[1] - 15.0) < 0.01, r.text[:300])
    r = rest(h, "predict_with_model", workspace=c.pid, model=name, rows=[{"a": 2.0, "b": 2.0}])
    check("MCP: from memory now", r.status_code == 200 and not r.json().get("loaded_now") and abs(r.json()["predictions"][0] - 4.0) < 0.01, r.text[:300])
    r = c.s.post(f"{W}/ml/models/{name}/predict", headers={**O, "HX-Request": "true"}, data={"rows": '[{"a": 1, "c": 2}]'})
    check("a wrong column says so", "missing input column" in html.unescape(r.text) or "error" in r.text, text(r)[-200:])
    r = rest(h, "list_model_endpoints", workspace=c.pid)
    check("listed, loaded", r.status_code == 200 and any(e["model"] == name and e["loaded"] for e in r.json()["endpoints"]), r.text[:300])
    uid2 = c.ensure_user(c.user2, False)
    c.login(requests.Session(), f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    h2 = c.studio_token(c.user2)
    r = requests.post(f"{STUDIO}/api/v1/models/{c.pid}/{name}/predict", headers=h2, json={"dataframe_split": {"columns": ["a", "b"], "data": [[3, 3]]}}, timeout=120)
    check("a viewer calls it (MLflow's dataframe_split too)", r.status_code == 200 and abs(r.json()["predictions"][0] - 6.0) < 0.01, r.text[:300])
    r = rest(h2, "enable_model_endpoint", workspace=c.pid, model=name)
    check("...but doesn't turn endpoints on", r.status_code == 400, r.text[:200])
    c.s.post(f"{W}/members/role", headers=O, data={"member": f"oidc~{uid2}", "role": "reader"})
    r = requests.post(f"{STUDIO}/api/v1/models/{c.pid}/{name}/predict", headers=h2, json={"rows": rows}, timeout=120)
    check("a reader doesn't call it", r.status_code == 400 and "Readers" in r.text, r.text[:200])
    c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{uid2}"})
    r = rest(h, "disable_model_endpoint", workspace=c.pid, model=name)
    r2 = requests.post(f"{STUDIO}/api/v1/models/{c.pid}/{name}/predict", headers=h, json={"rows": rows}, timeout=60)
    check("turned off: no endpoint, unloaded", r.status_code == 200 and r2.status_code == 400 and "no endpoint" in r2.text, r2.text[:200])

def admin_workspaces(c: Ctx):
    """Admin → Workspaces' actions (platform admins): join a workspace as admin, with a reason (audited); deleting needs its name."""
    O = {"Origin": STUDIO}
    h = kc_admin()
    uid2 = c.ensure_user(c.user2, False)
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid2, gid, h, True)
    try:
        s2 = requests.Session()
        c.login(s2, f"{STUDIO}/login", c.user2)
        t = html.unescape(s2.get(f"{STUDIO}/admin/workspaces").text)
        check("the page opens for a platform admin", "All workspaces" in t, t[-300:])
        r = s2.post(f"{STUDIO}/admin/workspaces/{c.pid}/join", headers=O, data={"reason": "x"})
        check("joining needs a reason", r.status_code >= 400 or "Say why" in html.unescape(r.text), r.status_code)
        r = s2.post(f"{STUDIO}/admin/workspaces/{c.pid}/join", headers=O, data={"reason": f"e2e {c.run}: helping out"})
        check("joined as admin", r.status_code == 200 and "admin of that workspace now" in html.unescape(r.text), text(r)[-300:])
        members = html.unescape(c.s.get(f"{STUDIO}/w/{c.pid}/settings").text)
        check("...it shows in the workspace's members", re.search(rf"{re.escape(c.user2)}[^<]*</td>\s*<td>.*?admin", members, re.S) is not None or "admin" in members, members[-200:])
        a = html.unescape(s2.get(f"{STUDIO}/admin/audit", params={"q": "Joined a workspace as platform admin"}).text)
        check("...and in the audit log, with the reason", "Joined a workspace as platform admin" in a, a[-300:])
        r = s2.post(f"{STUDIO}/admin/workspaces/{c.pid}/delete", headers=O, data={"confirm_name": "not it"})
        check("deleting needs the workspace's name", r.status_code >= 400 or "Type the workspace" in html.unescape(r.text), r.status_code)
    finally:
        platform_admin(uid2, gid, kc_admin(), False)
        c.s.post(f"{STUDIO}/w/{c.pid}/members/remove", headers=O, data={"member": f"oidc~{uid2}"})

def lakeview_on_change(c: Ctx):
    """Lake views refreshed when what they read changes: a new row in the source shows in the view within a few minutes, by itself."""
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=c.studio_token(c.user), json=a, timeout=180)     # noqa: E731  # (fresh: the wait below can outlive a token)
    rest("enable_workspace_identity", workspace=c.pid)
    c.sql("CREATE TABLE IF NOT EXISTS bronze.lv_src AS SELECT 1 AS x")
    t = c.sql("CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS silver.lv_count AS SELECT count(*) AS n FROM bronze.lv_src")
    check("a view over a table", "error" not in t.lower()[:300], t[-300:])
    r = rest("set_lake_view_refresh", lakehouse=c.lh, on_change=True)
    check("refresh on change, turned on", r.status_code == 200 and r.json().get("on_change") is True, r.text[:200])
    t = html.unescape(c.s.get(f"{STUDIO}/w/{c.pid}/lh/{c.lh}/lakeviews").text)
    check("...the Schedule tab says so", "Refresh when what they read changes" in t and 'checked' in t[t.find('id="lv-onchange"'):][:600], t[-200:])
    time.sleep(140)                                     # (the first look notes what the sources are now)
    c.sql("INSERT INTO bronze.lv_src VALUES (2)")
    n, end = "", time.time() + 330
    while time.time() < end:
        n = c.sql("SELECT n FROM silver.lv_count")
        if ">2<" in n.replace(" ", ""):
            break
        time.sleep(15)
    check("...the new row shows in the view by itself", ">2<" in n.replace(" ", ""), n[-200:])
    r = rest("list_lake_views", lakehouse=c.lh)
    check("...recorded as a refresh on change", r.status_code == 200 and "change" in r.text, r.text[:300])
    rest("set_lake_view_refresh", lakehouse=c.lh, on_change=False)

def lakeview_incremental(c: Ctx):
    """Optimal refresh of materialized lake views: nothing when nothing changed, only the new rows of a plain view
    over one table that only had appends (constraints over just them), and all of it otherwise: right in every case."""
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())   # noqa: E731
    num = lambda q: int(re.search(r"~(-?\d+)~", strip(c.sql(f"SELECT '~' || CAST(({q}) AS varchar) || '~' AS x"))).group(1))   # noqa: E731
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze"); c.sql("CREATE SCHEMA IF NOT EXISTS silver")
    for v in ("inc_big", "inc_sum"):
        c.sql(f"DROP MATERIALIZED LAKE VIEW IF EXISTS silver.{v}")
    c.sql("DROP TABLE IF EXISTS bronze.inc_src")
    c.sql("CREATE TABLE bronze.inc_src (id int, amount int)")
    c.sql("INSERT INTO bronze.inc_src VALUES (1, 5), (2, 50), (3, 500)")
    t = strip(c.sql("CREATE MATERIALIZED LAKE VIEW silver.inc_big (CONSTRAINT no_huge CHECK (amount < 1000) ON MISMATCH DROP) "
                    "AS SELECT id, amount FROM bronze.inc_src AS s WHERE amount > 10"))
    check("made, in full", "success" in t and "full" in t, t[-300:])
    c.sql("CREATE MATERIALIZED LAKE VIEW silver.inc_sum AS SELECT sum(amount) AS total FROM bronze.inc_src")
    refresh = lambda v, extra="": strip(c.sql(f"REFRESH MATERIALIZED LAKE VIEW silver.{v}{extra}"))   # noqa: E731
    t = refresh("inc_big")
    check("nothing changed: nothing done", "unchanged" in t, t[-300:])
    c.sql("INSERT INTO bronze.inc_src VALUES (4, 40), (5, 4)")
    c.sql("INSERT INTO bronze.inc_src VALUES (6, 5000)")
    t = refresh("inc_big")
    check("new rows only: incremental", "incremental" in t, t[-300:])
    check("...and right (the constraint over the new rows too)", num("SELECT count(*) FROM silver.inc_big") == 3 and num("SELECT sum(id) FROM silver.inc_big") == 9,
          strip(c.sql("SELECT * FROM silver.inc_big ORDER BY id"))[-300:])
    t = refresh("inc_sum")
    check("an aggregate: in full, and right", "full" in t and num("SELECT total FROM silver.inc_sum") == 5599, t[-300:])
    c.sql("DELETE FROM bronze.inc_src WHERE id = 2")
    t = refresh("inc_big")
    check("after a delete at the source: in full, and right", "full" in t and num("SELECT sum(id) FROM silver.inc_big") == 7, t[-300:])
    c.sql("INSERT INTO bronze.inc_src VALUES (7, 70)")
    t = refresh("inc_big")
    check("then incremental again", "incremental" in t and num("SELECT sum(id) FROM silver.inc_big") == 14, t[-300:])
    t = refresh("inc_big", " FULL")
    check("REFRESH … FULL: in full, same rows", "full" in t and num("SELECT sum(id) FROM silver.inc_big") == 14, t[-300:])
    for v in ("inc_big", "inc_sum"):
        c.sql(f"DROP MATERIALIZED LAKE VIEW IF EXISTS silver.{v}")
    c.sql("DROP TABLE IF EXISTS bronze.inc_src")

def vscode(c: Ctx):
    """VS Code in the browser: code-server in the person's own notebook server, behind its sign-in, on the
    person's files and the workspaces' notebooks (copies kept in step with Studio both ways); a curated set of extensions,
    read-only; Studio's notebook page links to it."""
    name = f"VS {c.run}.ipynb"
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "1 + 1"}]}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(name)}", headers=c.studio_token(c.user), data=json.dumps(nb).encode())
    if remote(f"docker inspect -f '{{{{.Config.Image}}}}' {c.nb}").returncode == 0:          # (a server from before the image: started again on it)
        remote(f"docker stop -t 20 {c.nb}")
        time.sleep(40)
    fr = c.ensure_server(name)
    check("the notebook server started", 'iframe class="lab"' in fr, fr[-300:])
    v = remote(f"docker exec {c.nb} /opt/code-server/bin/code-server --version").stdout
    check(f"code-server in the image: {v.split()[:1]}", v.startswith("4."), v[:200])
    ext = remote(f"docker exec {c.nb} /opt/code-server/bin/code-server --extensions-dir /opt/code-server/extensions --list-extensions").stdout.lower()
    check("its extensions: Python, debugger, Jupyter", all(x in ext for x in ("ms-python.python", "ms-python.debugpy", "ms-toolsai.jupyter")), ext[:300])
    w = remote(f"docker exec {c.nb} sh -c 'touch /opt/code-server/extensions/x 2>&1; echo $?'").stdout
    check("...read-only for the person", w.strip().endswith("1"), w[-200:])
    page = c.s.get(f"{STUDIO}/w/{c.pid}/nb/{requests.utils.quote(name)}").text
    m = re.search(r'href="([^"]+/hub/user-redirect/vscode/\?workspace=[^"]+)"', page)
    check("Studio's notebook page links to VS Code", m is not None, page[-300:])
    from playwright.sync_api import sync_playwright          # (a real browser: the way there is a few redirects, some in script)
    url, ok, title = "", False, ""
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
        ctx = b.new_context(viewport={"width": 1400, "height": 900})
        ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in c.s.cookies if D in k.domain])
        pg = ctx.new_page()
        try:
            pg.goto(html.unescape(m.group(1)) if m else f"https://{NB}/hub/user-redirect/vscode/", timeout=90000)
            pg.wait_for_selector(".monaco-workbench", timeout=90000)          # (code-server starts on the first request)
            pg.wait_for_timeout(4000)
            ok, url, title = True, pg.url, pg.title() + (" | Restricted Mode" if pg.locator("text=Restricted Mode").count() else "")
            shot = os.environ.get("E2E_SHOT")
            if shot:
                pg.screenshot(path=shot)
        except Exception as e:                                 # noqa: BLE001
            url, title = pg.url, f"{type(e).__name__}: {str(e)[:200]} | page: {' '.join(re.sub(r'<[^>]+>', ' ', pg.content()).split())[:300]}"
            if os.environ.get("E2E_SHOT"):
                pg.screenshot(path=os.environ["E2E_SHOT"])
        b.close()
    check(f"VS Code opens, behind the notebook server's sign-in: {title[:60]}", ok, f"{url[:200]} {title}")
    check("...on the person's own folder and the workspaces', trusted, without outside AI", "/vscode/" in url and "workspace=/home/jovyan/work/.code-server/poldrix.code-workspace" in requests.utils.unquote(url), url[:200])
    st = remote(f"docker exec {c.nb} cat /home/jovyan/work/.code-server/User/settings.json /home/jovyan/work/.code-server/Machine/settings.json").stdout
    check("...its defaults written", '"security.workspace.trust.enabled": false' in st and '"chat.disableAIFeatures": true' in st and "defaultInterpreterPath" in st, st[:300])
    check("...not in Restricted Mode", "Restricted Mode" not in title, title)
    anon = requests.get(f"https://{NB}/user/{c.user}/vscode/", allow_redirects=False, timeout=30)
    check("not without signing in", anon.status_code in (302, 303, 401, 403), anon.status_code)
    # the workspace's notebooks as files, both ways
    tok = c.studio_token(c.user)
    folder = next(w["folder"] for w in requests.get(f"{STUDIO}/api/v1/workspaces", headers=tok, timeout=30).json() if w["id"] == c.pid)
    here = f"/home/jovyan/work/.workspaces/{folder}"
    api = lambda n: f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(n)}"   # noqa: E731

    def until(what, f, secs=40):
        end = time.time() + secs
        while time.time() < end:
            got = f()
            if got:
                return got
            time.sleep(2)
        return f()
    local = lambda n: c.nb_exec(f"import pathlib; p = pathlib.Path({here + '/' + n!r}); print(p.read_text() if p.exists() else '<none>')").stdout   # noqa: E731
    got = until("copy", lambda: '"1 + 1"' in local(name) and local(name))
    check("the workspace's notebook is a file there", bool(got), local(name)[:200])
    c.nb_exec(f"import pathlib; p = pathlib.Path({here + '/' + name!r}); p.write_text(p.read_text().replace('1 + 1', '2 + 2'))")
    got = until("saved", lambda: "2 + 2" in requests.get(api(name), headers=tok, timeout=30).text)
    check("...changed there: saved to the workspace", bool(got), requests.get(api(name), headers=tok, timeout=30).text[:200])
    cur = requests.get(api(name), headers=tok, timeout=30)
    requests.put(api(name), headers={**tok, "If-Match": cur.headers.get("ETag", "")}, data=cur.content.replace(b"2 + 2", b"3 + 3"), timeout=30)
    got = until("back", lambda: "3 + 3" in local(name))
    check("...changed in Studio: the file follows", bool(got), local(name)[:200])
    extra = f"VS new {c.run}.py"
    c.nb_exec(f"import pathlib; pathlib.Path({here + '/' + extra!r}).write_text('print(42)')")
    got = until("new", lambda: requests.get(api(extra), headers=tok, timeout=30).text == "print(42)")
    check("...a new file there: in the workspace", bool(got), "")
    c.nb_exec(f"import pathlib; pathlib.Path({here + '/' + extra!r}).unlink()")
    got = until("gone", lambda: requests.get(api(extra), headers=tok, timeout=30).status_code == 404)
    check("...deleted there: gone from the workspace (into its recycle bin)", bool(got), "")

def cell_comments(c: Ctx):
    """Comments on notebook cells: a thread on a cell from Studio's notebook page, replies, resolve and reopen; the
    same over MCP; the editor shows a badge on the cell and goes to it from the thread."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())    # noqa: E731
    name = f"Comments {c.run}.ipynb"
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {}, "cells": [
        {"id": "first-cell", "cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "x = 1"},
        {"id": "second-cell", "cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "SELECT * FROM a, b"}]}
    tok = c.studio_token(c.user)
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(name)}", headers=tok, data=json.dumps(nb).encode(), timeout=30)
    B = f"{W}/nb/{requests.utils.quote(name)}/comments"
    t = c.s.post(B, headers={**O, "HX-Request": "true"}, data={"cell": "second-cell", "excerpt": "SELECT * FROM a, b", "body": "Why a cross join? @nobody"}).text
    check("a comment on a cell", "Why a cross join?" in t and "SELECT * FROM a, b" in t and 'data-marks=\'{"second-cell": 1}\'' in t, strip(t)[:300])
    tid = int(re.search(r'id="nbc-(\d+)"', t).group(1))
    t = c.s.post(B, headers={**O, "HX-Request": "true"}, data={"reply_to": tid, "body": "Fixed: it's a join now"}).text
    check("...a reply in its thread", "Fixed: it" in t and '{"second-cell": 2}' in t, strip(t)[:300])
    t = c.s.post(f"{B}/{tid}/resolve", headers={**O, "HX-Request": "true"}, data={}).text
    check("...resolved: gone from the open ones, no badge", "No open comments" in t and "data-marks='{}'" in t, strip(t)[:300])
    t = c.s.get(B, params={"resolved": 1}, headers={"HX-Request": "true"}).text
    check("...shown with resolved ones", "Resolved by" in t and "Reopen" in t, strip(t)[:300])
    out = requests.post(f"{STUDIO}/api/rest/comment_on_notebook", headers=tok, json={"workspace": c.pid, "notebook": name, "cell": 0, "text": "Name x better"}, timeout=60).json()
    check("MCP comment_on_notebook (cell 0)", out.get("id") and out.get("mailed") == [], str(out)[:200])
    out = requests.post(f"{STUDIO}/api/rest/list_notebook_comments", headers=tok, json={"workspace": c.pid, "notebook": name}, timeout=60).json()
    th = out.get("threads") or []
    check("MCP list_notebook_comments: the open thread, on cell 0", len(th) == 1 and th[0]["cell"] == 0 and th[0]["code"] == "x = 1", str(out)[:300])
    out = requests.post(f"{STUDIO}/api/rest/resolve_notebook_comment", headers=tok, json={"workspace": c.pid, "notebook": name, "comment": tid, "reopen": True}, timeout=60).json()
    check("MCP resolve_notebook_comment: reopened", out.get("resolved") is False, str(out)[:200])
    from playwright.sync_api import sync_playwright
    badge, went = "", False
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
        ctx = b.new_context(viewport={"width": 1500, "height": 950})
        ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in c.s.cookies if D in k.domain])
        pg = ctx.new_page()
        try:
            c.ensure_server(name)
            pg.goto(f"{W}/nb/{requests.utils.quote(name)}", timeout=90000)
            lab = pg.frame_locator("iframe.lab")
            lab.locator(".poldrix-cmt").first.wait_for(timeout=120000)
            badge = " ".join(lab.locator(".poldrix-cmt").all_inner_texts())
            pg.click("[data-side-tab=comments]")
            pg.locator("[data-go-cell=first-cell]").first.click()
            pg.wait_for_timeout(1500)
            went = "x = 1" in lab.locator(".jp-Notebook .jp-mod-active").first.inner_text()
            if os.environ.get("E2E_SHOT"):
                pg.screenshot(path=os.environ["E2E_SHOT"])
        except Exception as e:                                 # noqa: BLE001
            badge = badge or f"{type(e).__name__}: {str(e)[:200]}"
        b.close()
    check(f"the editor: a badge on each cell with comments ({badge})", "💬 2" in badge and "💬 1" in badge, badge)
    check("...the thread goes to its cell", went, "")
    requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(name)}", headers=tok, timeout=30)

def _totp(secret: str, at: float | None = None) -> str:
    import base64
    import hashlib
    import hmac
    import struct
    key = base64.b32decode(secret.replace(" ", "").upper() + "=" * (-len(secret.replace(" ", "")) % 8))
    h = hmac.new(key, struct.pack(">Q", int((at or time.time()) // 30)), hashlib.sha1).digest()
    o = h[-1] & 15
    return f"{(struct.unpack('>I', h[o:o + 4])[0] & 0x7FFFFFFF) % 1000000:06d}"


def admin_signin(c: Ctx):
    """Admin sign-ins with 2FA last 24 hours in the same browser: Studio's admin pages (max_age 86400) and Keycloak's admin
    console (levels of authentication, flow browser-admin) ask for password + 2FA once, then not again in that browser; another
    browser is asked again."""
    from playwright.sync_api import sync_playwright
    if env.get("DIRECTORY_SOURCE", "").strip():
        raise CantTest("people sign in through a directory here, and this needs a local account")
    h = kc_admin()
    name = f"e2e-adm-{c.run}".lower()
    for u in requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": name, "exact": "true"}, headers=h).json():
        requests.delete(f"{KC_ADMIN}/admin/realms/poldrix/users/{u['id']}", headers=h)
    r = requests.post(f"{KC_ADMIN}/admin/realms/poldrix/users", headers=h, json={
        "username": name, "enabled": True, "email": f"{name}@example.invalid", "emailVerified": True, "firstName": "Admin", "lastName": "Probe",
        "requiredActions": ["CONFIGURE_TOTP"], "credentials": [{"type": "password", "value": c.password, "temporary": False}]})
    uid = r.headers["Location"].rsplit("/", 1)[1]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    console = f"{KC_ADMIN}/admin/poldrix/console/"
    secret = {"v": "", "used": -1}

    def code():                                       # (a code is good once: the next window if this one's used)
        while int(time.time() // 30) == secret["used"]:
            time.sleep(1)
        secret["used"] = int(time.time() // 30)
        return _totp(secret["v"])

    def sign_in(pg, setup=False):
        """Keycloak's pages until back: password, then the authenticator (set up the first time). What it asked for."""
        asked = []
        for _ in range(4):
            pg.wait_for_load_state("domcontentloaded")
            pg.wait_for_timeout(800)
            if pg.locator("#kc-form-login #password").count():
                asked.append("password")
                if pg.locator("#username").count():
                    pg.fill("#username", name)
                pg.fill("#password", c.password); pg.click("#kc-login")
            elif pg.locator("#kc-totp-secret-key").count() or pg.locator("#mode-manual").count():
                asked.append("set up 2FA")
                if pg.locator("#mode-manual").count():
                    pg.click("#mode-manual")
                secret["v"] = pg.locator("#kc-totp-secret-key").inner_text().strip()
                pg.fill("#totp", code()); pg.click("#saveTOTPBtn")
            elif pg.locator("#otp").count():
                asked.append("2FA")
                pg.fill("#otp", code()); pg.click("#kc-login")
            else:
                break
        return asked

    try:
        with sync_playwright() as p:
            b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
            ctx = b.new_context(viewport={"width": 1300, "height": 900})
            pg = ctx.new_page()
            pg.goto(f"{STUDIO}/admin/people", timeout=60000)
            asked = sign_in(pg)
            check(f"Studio's admin pages: password and 2FA ({', '.join(asked)})", "password" in asked and "set up 2FA" in asked and "/admin/people" in pg.url, pg.url)
            pg.goto(console, timeout=60000)
            asked = sign_in(pg)
            check(f"the Keycloak console asks for its own (it wants 2FA within 24 hours: {', '.join(asked) or 'nothing'})", "2FA" in asked, pg.url)
            pg.wait_for_timeout(3000)
            check("...and opens", "/admin/poldrix/console" in pg.url and "login-actions" not in pg.url and "openid-connect/auth" not in pg.url, pg.url)
            pg2 = ctx.new_page()
            pg2.goto(console, timeout=60000)
            asked = sign_in(pg2)
            check(f"the console again in the same browser: nothing asked ({', '.join(asked) or 'nothing'})", not asked, pg2.url)
            pg2.goto(f"{STUDIO}/admin/people", timeout=60000)
            asked = sign_in(pg2)
            check(f"...nor Studio's admin pages ({', '.join(asked) or 'nothing'})", not asked and "/admin/people" in pg2.url, pg2.url)
            ctx2 = b.new_context()
            pg3 = ctx2.new_page()
            pg3.goto(console, timeout=60000)
            asked = sign_in(pg3)
            check(f"another browser: asked again ({', '.join(asked)})", "password" in asked and "2FA" in asked, pg3.url)
            h = kc_admin()                                 # (its token lasts a minute: a fresh one)
            cl = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/clients", params={"clientId": "security-admin-console"}, headers=h).json()[0]
            check("the console's sessions last 24 hours", cl["attributes"].get("client.session.max.lifespan") == "86400" and cl["attributes"].get("minimum.acr.value") == "2fa", str(cl["attributes"])[:200])
            b.close()
    finally:
        requests.delete(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}", headers=kc_admin())

def sign_in_callbacks(c: Ctx):
    """Exact callback paths: signing in to the catalog UI, Trino's web UI and governance still
    works, and Keycloak refuses to send a sign-in anywhere else for those clients."""
    auth = f"https://auth.{D}/realms/poldrix/protocol/openid-connect/auth"
    for cid, host in (("lakekeeper", "catalog"), ("trino", "trino"), ("openmetadata", "governance")):
        r = requests.get(auth, params={"client_id": cid, "response_type": "code", "scope": "openid", "redirect_uri": f"https://{host}.{D}/somewhere-else"}, timeout=30)
        check(f"{cid}: another address is refused", "Invalid parameter: redirect_uri" in html.unescape(r.text) or r.status_code == 400, r.text[-200:])
    s = requests.Session()
    c.login(s, f"https://trino.{D}/ui/", c.user)
    r = s.get(f"https://trino.{D}/ui/", timeout=30)
    check("Trino's web UI: signed in", r.status_code == 200 and "redirect_uri" not in r.url and "trino" in r.text.lower(), f"{r.status_code} {r.url[:120]}")
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
        ctx = b.new_context()
        ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in s.cookies if D in k.domain])
        pg = ctx.new_page()
        pg.goto(f"https://catalog.{D}/ui/", wait_until="networkidle", timeout=60000)
        for x in pg.locator("button").all():
            try:
                if "sign in" in x.inner_text().lower():
                    x.click(timeout=3000)
                    break
            except Exception:                              # noqa: BLE001
                pass
        pg.wait_for_timeout(6000)
        body = pg.content()
        check("the catalog UI: signed in, back on it", pg.url.startswith(f"https://catalog.{D}/ui") and "Invalid parameter" not in body and "/login" not in pg.url, pg.url[:160])
        pg.goto(f"https://governance.{D}/", wait_until="networkidle", timeout=90000)
        pg.wait_for_timeout(5000)
        body = pg.content()
        check("governance: no callback refused", "Invalid parameter" not in body and "invalid_redirect_uri" not in body, f"{pg.url[:160]} {re.sub(r'<[^>]+>', ' ', body)[-200:]}")
        b.close()

def superset_csp(c: Ctx):
    """Superset's Content-Security-Policy (Talisman): dashboards, SQL Lab, a chart and Studio's report page (Superset in an
    iframe) work in a real browser with nothing refused; Superset says which sites may frame it."""
    reports(c)
    rep = f"https://reports.{D}"
    h = requests.get(f"{rep}/login/", timeout=30, allow_redirects=False).headers
    csp = h.get("Content-Security-Policy", "")
    check("a script policy with a nonce", "script-src 'self' 'strict-dynamic' 'nonce-" in csp and "object-src 'none'" in csp, csp[:300])
    check("framed by Studio only", f"frame-ancestors 'self' https://{D}" in csp and "X-Frame-Options" not in h, csp[-200:])
    check("no telemetry pixel allowed", "scarf" not in csp, "")
    s2 = requests.Session()
    c.login(s2, f"{rep}/login/keycloak?next=/", c.user)
    from playwright.sync_api import sync_playwright
    refused, shots = [], os.environ.get("E2E_SHOT")
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
        ctx = b.new_context(viewport={"width": 1400, "height": 900})
        ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True}
                         for k in list(s2.cookies) + list(c.s.cookies) if D in k.domain])
        pg = ctx.new_page()
        pg.on("console", lambda m: refused.append(f"{pg.url[:60]} {m.text[:200]}") if ("Content Security Policy" in m.text or "Refused to" in m.text) else None)
        for name, url, sel in (*([] if NATIVE else [("dashboard", f"{rep}/superset/dashboard/{c.dash_id}/", ".dashboard-content, .grid-container")]),
                               ("SQL Lab", f"{rep}/sqllab/", "text=Add a new tab"),
                               ("Studio's report page", f"{STUDIO}/w/{c.pid}/report/{c.dash_id}", "#nr-canvas[data-nr-ready=true]" if NATIVE else "iframe")):
            try:
                for last in (False, True):                       # (twice: a container starting on this server cuts the browser's connections)
                    try:
                        pg.goto(url, wait_until="networkidle", timeout=90000)
                        (pg.locator(".ace_editor").or_(pg.locator(sel)) if name == "SQL Lab" else pg.locator(sel)).first.wait_for(timeout=60000)
                        break
                    except Exception:                            # noqa: BLE001
                        if last:
                            raise
                pg.wait_for_timeout(4000)
                ok = True
            except Exception as e:                               # noqa: BLE001
                ok = False
                refused.append(f"{name}: {type(e).__name__} {str(e)[:120]}")
            if shots:
                pg.screenshot(path=shots.replace(".png", f"-{name.split()[0].lower()}.png"))
            check(f"{name} opens", ok, pg.url[:160])
        if "report" in pg.url and not NATIVE:
            fr = next((f for f in pg.frames if "reports." in f.url), None)
            check("...with Superset inside it", fr is not None and fr.url.startswith(rep), [f.url[:80] for f in pg.frames])
        b.close()
    refused = [x for x in refused if "scarf.sh" not in x]    # (Superset's telemetry pixel: refused on purpose)
    check("nothing refused by the policy (but the telemetry pixel)", not refused, refused[:6])

def coedit(c: Ctx):
    """Notebook co-editing: the workspace's shared server; a contributor's typing reaches a viewer live; the
    viewer's own typing reaches nobody and isn't saved; viewers can't run code; readers don't get in."""
    if env.get("NOTEBOOKS_USER_SUBDOMAINS", "").strip().lower() != "true":
        raise CantTest("co-editing needs NOTEBOOKS_USER_SUBDOMAINS=true")
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    h = c.studio_token(c.user)
    requests.post(f"{STUDIO}/api/rest/enable_workspace_identity", headers=h, json={"workspace": c.pid}, timeout=120)
    name = f"Co {c.run}.ipynb"
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
          "cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "x = 1"}]}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(name)}", headers=h, data=json.dumps(nb).encode())
    uid2 = c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    lab = None
    try:
        r = c.s.post(f"{W}/coedit", headers=O, data={"nb": name}, allow_redirects=False)
        check("Co-edit starts the workspace's server", r.status_code == 303 and "/coedit?nb=" in r.headers.get("location", ""), r.text[-300:])
        for _ in range(75):
            st = c.s.get(f"{W}/coedit/status", params={"nb": name}, headers={"HX-Request": "true"})
            lab = st.headers.get("HX-Redirect")
            if lab:
                break
            time.sleep(2)
        check("...ready, with the notebook's address in it", bool(lab) and "/user/poldrix-ws-" in lab and "/lab/tree/shared/" in lab, lab)
        r = s2.post(f"{W}/coedit", headers=O, data={"nb": name}, allow_redirects=False)
        check("a viewer may join", r.status_code == 303, r.text[-300:])
        for sess, who in ((c.s, c.user), (s2, c.user2)):
            c.login(sess, f"https://{NB}/hub/home", who)
        from playwright.sync_api import sync_playwright
        typed, seen, stray = f"y = {secrets.randbelow(10**6)}", "", ""
        with sync_playwright() as p:
            b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
            pages = []
            for sess in (c.s, s2):
                ctx = b.new_context(viewport={"width": 1300, "height": 850})
                ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in sess.cookies if D in k.domain])
                pg = ctx.new_page()
                pg.goto(lab, timeout=120000)
                try:
                    pg.wait_for_selector(".jp-Notebook .jp-Cell .cm-content", timeout=90000)
                except Exception:                              # noqa: BLE001 — (what the page showed instead)
                    shot = os.environ.get("E2E_SHOT", "/tmp/coedit-fail.png").replace(".png", f"-fail{len(pages)}.png")
                    pg.screenshot(path=shot)
                    wsu = lab.split("/user/")[1].split("/")[0]
                    print("COLLAB-LOG", remote(f"docker logs poldrix-nb-{wsu.replace('-', '-2d')} 2>&1 | grep -iE 'collab|session|room|ydoc|403|404|500|traceback|error|exception|fileid|authoriz|  File ' | head -60").stdout[-8000:])
                    check(f"the notebook opens in the shared server ({len(pages) + 1})", False,
                          f"{pg.url[:150]} | {' '.join(re.sub(r'<[^>]+>', ' ', pg.content()).split())[:400]} | {shot}")
                pages.append(pg)
            a, v = pages
            a.wait_for_timeout(3000)
            a.click(".jp-Notebook .jp-Cell .cm-content")
            a.keyboard.press("End")
            a.keyboard.type("\n" + typed)
            for _ in range(20):
                seen = v.inner_text(".jp-Notebook .jp-Cell .cm-content")
                if typed in seen:
                    break
                v.wait_for_timeout(500)
            check("the contributor's typing reaches the viewer, live", typed in seen, seen[-200:])
            v.click(".jp-Notebook .jp-Cell .cm-content")
            v.keyboard.press("End")
            v.keyboard.type("\nviewer_was_here = 1")
            a.wait_for_timeout(5000)
            stray = a.inner_text(".jp-Notebook .jp-Cell .cm-content")
            check("...the viewer's typing reaches nobody", "viewer_was_here" not in stray, stray[-200:])
            a.keyboard.press("Control+s")
            a.wait_for_timeout(4000)
            if os.environ.get("E2E_SHOT"):
                a.screenshot(path=os.environ["E2E_SHOT"])
            b.close()
        saved = requests.get(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(name)}", headers=h).text
        check("saved with the contributor's edit, not the viewer's", typed in saved and "viewer_was_here" not in saved, saved[:300])
        ws_user = lab.split("/user/")[1].split("/")[0]
        base = f"https://{ws_user}.{NB}/user/{ws_user}"
        s2.get(f"{base}/lab", timeout=60)                    # (signs in to that server: the hub's OAuth, its own cookies)
        xsrf = next((k.value for k in s2.cookies if k.name == "_xsrf" and ws_user in k.domain), "")
        r = s2.post(f"{base}/api/kernels", json={"name": "python3"}, headers={"X-XSRFToken": xsrf, "Referer": f"{base}/lab"})
        check("a viewer can't start a kernel there", r.status_code == 403, f"{r.status_code} {r.text[:200]}")
        r = c.s.post(f"{W}/members/role", data={"member": f"oidc~{uid2}", "role": "reader"}, headers=O)
        check("made a reader", r.ok, r.text[-200:])
        r = s2.post(f"{W}/coedit", headers=O, data={"nb": name}, allow_redirects=False)
        check("a reader (data access roles) doesn't get in", r.status_code >= 400 or "members" in r.text, f"{r.status_code} {r.text[-200:]}")
    finally:
        c.s.post(f"{W}/members/remove", data={"member": f"oidc~{uid2}"}, headers=O)

def embed_reports(c: Ctx):
    """Reports in other sites: a site the platform admins allow shows a report to a signed-in person (Superset
    inside it); a site not on the list can't frame it; someone not signed in gets a "Sign in" button."""
    O = {"Origin": STUDIO}
    reports(c)
    parent = D.split(".", 1)[1]
    ok_site, other = f"https://embedtest.{parent}", f"https://notallowed.{parent}"
    h = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=h).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=h).json()[0]["id"]
    platform_admin(uid, gid, h, True)
    a = requests.Session()
    try:
        c.login(a, f"{STUDIO}/login", c.user)
        r = a.post(f"{STUDIO}/admin/tenant/embed", headers=O, data={"sites": ok_site})
        check("an admin allows a site", r.ok and ok_site in a.get(f"{STUDIO}/admin/tenant").text, r.text[-200:])
        url = f"{STUDIO}/embed/w/{c.pid}/report/{c.dash_id}"
        hd = c.s.get(url).headers.get("content-security-policy", "")
        check("the embed page may be framed by it only", hd == f"frame-ancestors 'self' {ok_site}", hd)
        page = c.s.get(f"{STUDIO}/w/{c.pid}/report/{c.dash_id}").text
        check("the report page gives the code", f"/embed/w/{c.pid}/report/{c.dash_id}" in html.unescape(page), "")
        time.sleep(61)                                          # (Superset asks for the list every minute)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            # (the made-up outer site counts as public for Chrome, the platform as on the local network: Chrome's
            # Local Network Access check would stop that; an intranet site on the same network isn't stopped)
            b = p.chromium.launch(executable_path=CHROMIUM, headless=True, args=["--disable-features=LocalNetworkAccessChecks,BlockInsecurePrivateNetworkRequests"])
            outer = lambda site: f'<!doctype html><title>{site}</title><h1>intranet</h1><iframe id="r" src="{url}" width="1200" height="700"></iframe>'   # noqa: E731

            def open_on(site, cookies):
                ctx = b.new_context(viewport={"width": 1300, "height": 900})
                if cookies:
                    ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in c.s.cookies if D in k.domain])
                ctx.route(f"{site}/**", lambda route: route.fulfill(status=200, content_type="text/html", body=outer(site)))
                pg = ctx.new_page()
                refused = []
                pg.on("console", lambda m: refused.append(m.text[:200]) if "frame-ancestors" in m.text or "Refused to frame" in m.text else None)
                pg.goto(f"{site}/page", wait_until="load", timeout=60000)
                pg.wait_for_timeout(8000)
                return pg, refused
            pg, refused = open_on(ok_site, True)
            studio_f = next((f for f in pg.frames if f.url.startswith(f"{STUDIO}/embed/")), None)
            sup = next((f for f in pg.frames if f.url.startswith(f"https://reports.{D}/superset/dashboard/")), None)
            if NATIVE:
                sup = studio_f
            body = sup.content() if sup else ""
            if os.environ.get("E2E_SHOT"):
                pg.screenshot(path=os.environ["E2E_SHOT"])
            check("an allowed site shows the report, Superset inside", studio_f is not None and sup is not None and not refused,
                  f"{[f.url[:90] for f in pg.frames]} {refused[:2]}")
            check("...the report itself, as the person sees it", ("nr-canvas" if NATIVE else "dashboard") in body.lower(), body[-200:])
            pg2, refused2 = open_on(other, True)
            framed = next((f for f in pg2.frames if f.url.startswith(f"{STUDIO}/embed/")), None)
            check("a site not on the list can't frame it", bool(refused2) or framed is None or "intranet" in (framed.content() if framed else ""), f"{refused2[:1]}")
            pg3, _ = open_on(ok_site, False)
            f3 = next((f for f in pg3.frames if f.url.startswith(f"{STUDIO}/embed/")), None)
            check("not signed in: a Sign in button", f3 is not None and "Sign in" in f3.content(), (f3.content()[-300:] if f3 else [f.url for f in pg3.frames]))
            b.close()
    finally:
        a.post(f"{STUDIO}/admin/tenant/embed", headers=O, data={"sites": ""})
        platform_admin(uid, gid, h, False)

def query_studio(c: Ctx):
    """Query Studio (docs/query-studio.md): a run of only the selection, results with types; format, profiles, a
    click written into the SQL, the plan; the table list; a visual query checked, previewed after a step, counted (a join
    that doubles rows, and its fix), read back from its SQL, saved and run like any query; Promote to a view and to code;
    the dataflow page on the same editor; MCP build_query."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    hx = {**O, "HX-Request": "true"}
    js = {**hx, "Content-Type": "application/json"}
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=240)   # noqa: E731
    target = f"lakehouse:{c.lh}"
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.qs_orders AS SELECT * FROM (VALUES (1, 'north', 10.0), (2, 'south', 20.0), (3, 'north', 30.0), (4, 'east', 40.0)) AS t (id, region, amount)")
    c.sql("CREATE OR REPLACE TABLE bronze.qs_regions AS SELECT * FROM (VALUES ('north', 'N. Holland'), ('north', 'N. Holland (old)'), ('east', 'Gelderland')) AS t (code, province)")
    script = "SELECT 1 AS a;\nSELECT region, amount FROM bronze.qs_orders ORDER BY id"
    r = c.s.post(f"{W}/lh/{c.lh}/sql", headers=hx, data={"query": script, "only": "SELECT region, amount FROM bronze.qs_orders ORDER BY id", "run": "e2eqsrun1", "limit": "2"})
    m = re.search(r"data-qs='([^']*)'", r.text)
    qs = json.loads(html.unescape(m.group(1))) if m else {}
    check("only the selection runs, with its column types and a limit", str((qs.get("types") or [""])[0]).startswith("varchar") and qs.get("limit") == 2 and qs.get("profile") is True
          and r.text.count("<tr>") == 3, r.text[-300:])
    r = c.s.post(f"{W}/sql-format", headers=O, data={"sql": "select a,b from t where a>1", "target": target})
    check("format", r.json()["sql"].startswith("SELECT\n  a,"), r.text[:200])
    p = c.s.post(f"{W}/sql-profile", headers=O, data={"sql": "SELECT * FROM bronze.qs_orders", "target": target}).json()
    reg = next(x for x in p["columns"] if x["name"] == "region")
    amt = next(x for x in p["columns"] if x["name"] == "amount")
    check("profiles: rows, distinct, most frequent, a histogram", p["rows"] == 4 and reg["distinct"] == 3 and reg["top"][0] == ["north", 2]
          and sum(b[2] for b in amt["histogram"]) == 4 and amt["min"] == 10, json.dumps(p)[:400])
    r = c.s.post(f"{W}/sql-refine", headers=O, data={"sql": "SELECT * FROM bronze.qs_orders", "column": "region", "op": "=", "value": "north", "type": "varchar"})
    refined = r.json()["sql"]
    out = c.sql(refined)
    check("a click written into the SQL: 2 rows", out.count(">north<") == 2 and ">south<" not in out, refined)
    r = c.s.post(f"{W}/sql-explain", headers=hx, data={"sql": "SELECT region, count(*) FROM bronze.qs_orders WHERE amount > 15 GROUP BY 1", "target": target})
    check("the plan: what it reads, down to the table", "What it reads" in r.text and "qs_orders" in r.text and "Read a table" in r.text, r.text[-300:])
    check("the table list and completion", "bronze.qs_orders" in c.s.get(f"{W}/sql-explorer", params={"target": target}).text
          and ["amount", "decimal(3,1)"] in c.s.get(f"{W}/sql-schema", params={"target": target}).json()["tables"]["bronze.qs_orders"], "")
    check("Stop: nothing of someone else's or unknown", c.s.post(f"{W}/sql-stop", headers=O, data={"run": "nosuchrun1"}).json() == {"stopped": 0}, "")
    spec = {"source": {"kind": "table", "lakehouse": c.lh, "table": "bronze.qs_orders"},
            "steps": [{"op": "join", "kind": "left", "lakehouse": c.lh, "table": "bronze.qs_regions", "on": [{"left": "region", "right": "code"}], "columns": ["province"]},
                      {"op": "group", "by": ["region"], "measures": [{"fn": "sum", "column": "amount", "as": "total"}]},
                      {"op": "sort", "columns": [{"column": "total", "desc": True}]}]}
    info = c.s.post(f"{W}/qs/check", headers=js, data=json.dumps({"spec": spec})).json()
    check("a visual query checked: words and columns per step", info["captions"][1].startswith("Left join") and [x for x, _ in info["cols"][2]] == ["region", "total"]
          and not info["error"], json.dumps(info)[:300])
    cnt = c.s.post(f"{W}/qs/counts", headers=js, data=json.dumps({"spec": spec})).json()
    j = cnt["joins"]["1"]
    check("counts: the join doubles the north rows", cnt["rows"][:2] == [4, 6] and j["doubled"] == 2 and j["unmatched"] == 1 and j["examples"] == ["north"], json.dumps(cnt))
    spec["steps"][0]["dedupe"] = True
    cnt = c.s.post(f"{W}/qs/counts", headers=js, data=json.dumps({"spec": spec})).json()
    t = c.s.post(f"{W}/qs/preview", headers=js, data=json.dumps({"spec": spec})).text
    check("...one row per key: no row twice, right totals", cnt["rows"][1] == 4 and cnt["joins"]["1"]["doubled"] == 0 and ">40.0<" in t and ">20.0<" in t, json.dumps(cnt) + t[-200:])
    t = c.s.post(f"{W}/qs/preview", headers=js, data=json.dumps({"spec": spec, "at": 0})).text
    check("the rows after any step", t.count("<tr>") == 5, t[-200:])
    info = c.s.post(f"{W}/qs/check", headers=js, data=json.dumps({"spec": spec})).json()
    back = c.s.post(f"{W}/qs/from-sql", headers=js, data=json.dumps({"target": target, "sql": info["sql"], "spec": spec})).json()
    check("its SQL reads back as the same steps", back["spec"]["steps"] == spec["steps"], json.dumps(back)[:400])
    edited = info["sql"].replace("DESC", "")
    back = c.s.post(f"{W}/qs/from-sql", headers=js, data=json.dumps({"target": target, "sql": edited, "spec": spec})).json()
    check("...and an edit changes only its step", back["spec"]["steps"][:2] == spec["steps"][:2] and back["spec"]["steps"][2]["columns"][0].get("desc") in (False, None), json.dumps(back)[:400])
    r = c.s.post(f"{W}/queries", headers=O, data={"name": f"QS {c.run}", "target": target, "mode": "visual", "spec": json.dumps(spec)}, allow_redirects=False)
    qid = r.headers["location"].rsplit("/", 1)[1]
    page = c.s.get(f"{W}/queries/{qid}").text
    check("saved as a visual query: it opens as blocks", 'data-mode="visual"' in page and "qs_regions" in page, "")
    r = rest("run_saved_query", workspace=c.pid, query=int(qid))
    check("...and runs like any query", r.status_code == 200 and sorted(x[0] for x in r.json()["rows"]) == ["east", "north", "south"], r.text[:300])
    r = c.s.post(f"{W}/qs/promote", headers=hx, data={"kind": "view", "name": f"reports.qs_{c.run}", "mode": "visual", "spec": json.dumps(spec), "target": target})
    check("Promote: a view", "/lh/" in r.json().get("url", "") and "north" in c.sql(f"SELECT * FROM reports.qs_{c.run}"), r.text[:300])
    c.sql(f"DROP VIEW reports.qs_{c.run}")
    r = c.s.post(f"{W}/qs/promote", headers=hx, data={"kind": "notebook", "mode": "visual", "spec": json.dumps(spec), "target": target})
    code = r.json().get("code", "")
    check("Promote: PySpark", "spark.table(" in code and "dropDuplicates" in code and ".groupBy(\"region\")" in code, code[:400])
    check("the dataflow page is the same editor", "data-dataflow=" in c.s.get(f"{W}/dataflows/new").text, "")
    r = rest("build_query", workspace=c.pid, steps=spec, upto=1)
    check("MCP build_query: rows after a step, counts", r.status_code == 200 and r.json()["rows_after"] == 1 and r.json()["counts"]["rows"][0] == 4, r.text[:300])
    c.s.post(f"{W}/queries/{qid}/delete", headers=O)
    c.sql("DROP TABLE bronze.qs_orders")
    c.sql("DROP TABLE bronze.qs_regions")


def dataflows(c: Ctx):
    """Dataflows: shaped without code in the editor (filter, join, group, sort; previews after steps), saved, run as
    the pipeline, and right; a file and a connection as sources (MCP); AI steps checked against the columns."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    hx = {**O, "HX-Request": "true"}
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=240)   # noqa: E731
    rest("enable_workspace_identity", workspace=c.pid)
    strip = lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())   # noqa: E731
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.df_orders AS SELECT * FROM (VALUES (1, 'north', 10.0, true), (2, 'south', 20.0, false), "
          "(3, 'north', 30.0, true), (4, 'east', 40.0, true)) AS t (id, region, amount, paid)")
    c.sql("CREATE OR REPLACE TABLE bronze.df_regions AS SELECT * FROM (VALUES ('north', 'N. Holland'), ('east', 'Gelderland')) AS t (code, province)")

    def ed(spec, **data):
        r = c.s.post(f"{W}/dataflows/editor", headers=hx, data={"spec": json.dumps(spec), **data})
        m = re.search(r'name="spec" value="([^"]*)"', r.text)
        return (json.loads(html.unescape(m.group(1))) if m else spec), r.text
    spec, t = ed({"source": {}, "steps": [], "destination": {"mode": "overwrite"}}, action="source", kind="table", lakehouse=c.lh, table="bronze.df_orders")
    check("a table as the source: its columns", "4 columns" in strip(t) and "region" in t, strip(t)[:300])
    spec, t = ed(spec, action="add", op="filter", c0_col="paid", c0_cmp="=", c0_val="true")
    check("a filter, previewed: 3 rows", "First 3 rows" in strip(t), strip(t)[-400:])
    spec, t = ed(spec, action="add", op="join", lakehouse=c.lh, table="bronze.df_regions", kind="left", left="region", right="code")
    spec, t = ed(spec, action="add", op="group", by="province", m0_fn="sum", m0_col="amount", m0_as="total")
    spec, t = ed(spec, action="add", op="sort", column="total", desc="1")
    check("join, group, sort: previewed", "Gelderland" in t and "N. Holland" in t and "total" in t and "First 2 rows" in strip(t), strip(t)[-500:])
    _, t = ed(spec, action="preview", idx="1")
    check("...and the rows after any step", "after step 1" in strip(t) and "First 3 rows" in strip(t), "")
    spec, t = ed(spec, action="destination", dst_lakehouse=c.lh, dst_table="silver.df_out", dst_mode="overwrite")
    r = c.s.post(f"{W}/dataflows/save", headers=hx, data={"spec": json.dumps(spec), "name": f"df {c.run}", "schedule": ""})
    go = r.headers.get("HX-Redirect", "")
    check("saved", "/dataflows/" in go, r.text[-300:])
    df_id = go.split("/dataflows/")[1].split("?")[0]

    def run_and_wait(url_run):
        r = c.s.post(url_run, headers=O)
        pid_ = re.search(r"/pipelines/(\d+)", r.url)
        st = ""
        for _ in range(60):
            st = (re.findall(r'class="status ([a-z_]+)[^"]*"', c.s.get(f"{W}/pipelines/{pid_.group(1)}").text.split("<h2>Runs</h2>")[-1]) or [""])[0]
            if st in ("success", "failure"):
                break
            time.sleep(4)
        return st
    st = run_and_wait(f"{W}/dataflows/{df_id}/run")
    out = strip(c.sql("SELECT '~' || array_join(array_agg(coalesce(province, '-') || '=' || CAST(total AS varchar) ORDER BY total DESC), ',') || '~' FROM silver.df_out"))
    check(f"run as the pipeline, and right: {st}", st == "success" and "Gelderland=40.0" in out and "N. Holland=40.0" in out and "-=" not in out, out[-200:])
    page = c.s.get(f"{W}").text
    check("listed in the workspace as a dataflow", f"/dataflows/{df_id}" in page, "")
    c.s.post(f"{W}/lh/{c.lh}/files/upload", headers=O, data={"path": "df"}, files={"files": ("sales.csv", b"day,item,qty\n2026-11-01,apple,3\n2026-11-01,pear,5\n2026-11-02,apple,4\n")})
    fspec = {"source": {"kind": "file", "lakehouse": c.lh, "path": "Files/df/sales.csv"},
             "steps": [{"op": "group", "by": ["item"], "measures": [{"fn": "sum", "column": "qty", "as": "qty"}]}, {"op": "sort", "columns": [{"column": "item"}]}],
             "destination": {"lakehouse": c.lh, "table": "silver.df_file", "mode": "overwrite"}}
    r = rest("preview_dataflow", workspace=c.pid, spec=fspec)
    check("a file as the source: previewed (DuckDB)", r.status_code == 200 and r.json().get("engine") == "duckdb" and [x[0] for x in r.json()["rows"]] == ["apple", "pear"], r.text[:300])
    r = rest("save_dataflow", workspace=c.pid, name=f"dff {c.run}", spec=fspec)
    check("...saved over MCP", r.status_code == 200, r.text[:300])
    st = run_and_wait(f"{W}/dataflows/{r.json()['id']}/run")
    out = strip(c.sql("SELECT '~' || array_join(array_agg(item || '=' || CAST(qty AS varchar) ORDER BY item), ',') || '~' FROM silver.df_file"))
    check(f"...staged, run and right: {st}", st == "success" and "~apple=7,pear=5~" in out, out[-200:])
    pw = source_password()
    c.s.post(f"{W}/connections", headers=O, data={"tls_unverified": "1", "name": "dfpg", "kind": "postgres", "host": "poldrix-test-pg", "port": "5432", "database": "crm", "username": "crm_reader", "password": pw})
    cspec = {"source": {"kind": "connection", "connection": "dfpg", "sql": "SELECT * FROM (VALUES (1, 'a', 5), (2, 'b', 7), (3, 'a', 1)) AS t(id, k, v)"},
             "steps": [{"op": "filter", "conditions": [{"column": "v", "compare": ">", "value": "2"}]}, {"op": "add", "name": "v2", "expression": "v * 2"}],
             "destination": {"lakehouse": c.lh, "table": "silver.df_conn", "mode": "overwrite"}}
    r = rest("preview_dataflow", workspace=c.pid, spec=cspec)
    check("a connection as the source: previewed on a sample", r.status_code == 200 and sorted(x[-1] for x in r.json()["rows"]) == [10, 14], r.text[:300])
    r = rest("save_dataflow", workspace=c.pid, name=f"dfc {c.run}", spec=cspec)
    st = run_and_wait(f"{W}/dataflows/{r.json()['id']}/run")
    out = strip(c.sql("SELECT '~' || CAST(sum(v2) AS varchar) || '~' FROM silver.df_conn"))
    check(f"...staged, run and right: {st}", st == "success" and "~24~" in out, out[-200:])
    if os.environ.get("E2E_SHOT"):                             # (to look at the editor: the first dataflow, after its last step)
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
            ctx = b.new_context(viewport={"width": 1400, "height": 1100})
            ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in c.s.cookies if "poldrix" in k.domain])
            pg = ctx.new_page()
            pg.goto(f"{W}/dataflows/{df_id}", wait_until="networkidle")
            pg.click("text=Sort by total")
            pg.wait_for_timeout(2500)
            pg.screenshot(path=os.environ["E2E_SHOT"], full_page=True)
            b.close()
    r = rest("suggest_dataflow_steps", workspace=c.pid, spec={**spec, "steps": []}, ask="only paid orders, and the total amount per region")
    steps = r.json().get("steps") if r.status_code == 200 else None
    check(f"AI steps, checked against the columns: {len(steps or [])}", bool(steps) and any(s.get("op") == "group" for s in steps), r.text[:400])

def ddl_in_history(c: Ctx):
    """Tables as DDL in the workspace's items (history, git, deployments): a table's definition is in a saved version, without
    where its files are; restoring it from the history makes it again (empty) when it's gone."""
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)     # noqa: E731
    c.sql("CREATE TABLE IF NOT EXISTS bronze.ddl_t (id bigint, at timestamp(6), amount double) WITH (partitioning = ARRAY['day(at)'])")
    r = rest("save_version", workspace=c.pid, name=f"ddl {c.run}")
    commit = r.json().get("commit") or r.json().get("sha") or ""
    check("a version saved", r.status_code == 200 and commit, r.text[:200])
    path = f"tables/{c.lh}.bronze.ddl_t.sql"
    ch = rest("history_commit", workspace=c.pid, commit=commit).json()
    check("...it has the table's definition", path in json.dumps(ch), json.dumps(ch)[:400])
    d = rest("history_commit", workspace=c.pid, commit=commit, path=path).json()
    text_ = d.get("text") or ""
    check("...columns and partitioning, not where its files are", "amount" in text_ and "day(at)" in text_ and "location" not in text_ and "s3://" not in text_, text_[:400])
    c.sql("DROP TABLE bronze.ddl_t")
    r = rest("restore_from_history", workspace=c.pid, commit=commit, paths=[path])
    check("restored from the history", r.status_code == 200 and "made" in r.text, r.text[:300])
    t = c.sql("SELECT count(*) FROM bronze.ddl_t")
    check("...the table is back (empty)", ">0<" in t.replace(" ", ""), t[-200:])

def env_spark(c: Ctx):
    """An environment's Spark settings: checked when saved, and every Spark session of the workspace starts with them."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    r = c.s.post(f"{W}/environment", headers=O, data={"text": "", "spark": "spark.sql.catalog.x evil"})
    check("the platform's own settings are refused", r.status_code >= 400 or "set by the platform" in html.unescape(r.text), r.status_code)
    r = c.s.post(f"{W}/environment", headers=O, data={"text": "", "spark": "spark.sql.shuffle.partitions 7\nspark.driver.memory 1536m"})
    check("saved", r.status_code == 200 and "spark.sql.shuffle.partitions 7" in html.unescape(r.text), text(r)[-300:])
    c.ensure_server("does-not-matter.ipynb") if not remote(f"docker inspect --type container {c.nb}").returncode == 0 else None
    p = c.nb_exec("\n".join(["import poldrix", f"lh = poldrix.lakehouse({c.lh!r})", "spark = lh.spark(new=True)",
                               "print('PARTS', spark.conf.get('spark.sql.shuffle.partitions'))", "print('MEM', spark.conf.get('spark.driver.memory'))"]), timeout=300)
    check("...a notebook's Spark session starts with them", "PARTS 7" in p.stdout and "MEM 1536m" in p.stdout, (p.stdout + p.stderr)[-400:])
    c.s.post(f"{W}/environment", headers=O, data={"text": "", "spark": ""})

def conn_from_code(c: Ctx):
    """A connection used from code: Studio runs the query with the stored login (REST, MCP, a notebook's poldrix.connection);
    viewers don't; the password never reaches the notebook."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    pw = source_password()
    r = c.s.post(f"{W}/connections", headers=O, data={"tls_unverified": "1", "name": "crm", "kind": "postgres", "host": "poldrix-test-pg", "port": "5432", "database": "crm",
                                                      "username": "crm_reader", "password": pw})
    check("a connection", r.status_code == 200 and "crm" in r.text, text(r)[-200:])
    h = c.studio_token(c.user)
    r = requests.post(f"{STUDIO}/api/v1/connections/{c.pid}/crm/query", headers=h, json={"sql": "SELECT 41 + %s AS answer", "params": [1]}, timeout=120)
    check("REST: a query with parameters", r.status_code == 200 and r.json()["rows"] == [[42]] and r.json()["columns"] == ["answer"], r.text[:300])
    r = requests.post(f"{STUDIO}/api/rest/query_connection", headers=h, json={"workspace": c.pid, "connection": "crm", "sql": "SELECT current_user"}, timeout=120)
    check("MCP: query_connection", r.status_code == 200 and "crm_reader" in r.text, r.text[:300])
    c.ensure_server("does-not-matter.ipynb") if not remote(f"docker inspect --type container {c.nb}").returncode == 0 else None
    p = c.nb_exec("\n".join(["import poldrix, os", f"crm = poldrix.connection('crm', workspace={c.pid!r})",
                               "df = crm.query('SELECT 1 AS one, %s::text AS two', ['x'])", "print('DF', df.to_dict('records'))",
                               f"print('LEAK', {pw!r} in repr(vars(crm)) or any({pw!r} in v for v in os.environ.values()))"]), timeout=180)
    check("a notebook: poldrix.connection(name).query(...) as a DataFrame, no password there", "DF [{'one': 1, 'two': 'x'}]" in p.stdout and "LEAK False" in p.stdout,
          (p.stdout + p.stderr)[-400:])
    uid2 = c.ensure_user(c.user2, False)
    lg = c.login(requests.Session(), f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    r = requests.post(f"{STUDIO}/api/v1/connections/{c.pid}/crm/query", headers=c.studio_token(c.user2), json={"sql": "SELECT 1"}, timeout=60)
    check("viewers don't", r.status_code == 400 and "Contributors" in r.text, f"{r.text[:200]} (login: {lg.status_code} {lg.url[:80]})")
    c.s.post(f"{W}/members/remove", headers=O, data={"member": f"oidc~{uid2}"})

def mcp_more(c: Ctx):
    """The tools added so agents can do what Studio's pages do: folders, private-data marks, domains (refused for non-admins),
    the gateway (platform admins only), the workspace's domain and events in get_workspace."""
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)       # noqa: E731
    r = rest("create_folder", workspace=c.pid, path="mcp more")
    r2 = rest("rename_folder", workspace=c.pid, path="mcp more", name="mcp renamed")
    r3 = rest("delete_folder", workspace=c.pid, path="mcp renamed")
    check("folders: made, renamed, deleted", r.status_code == r2.status_code == r3.status_code == 200, r.text[:200] + r2.text[:200] + r3.text[:200])
    w = rest("get_workspace", workspace=c.pid).json()
    check("get_workspace says its domain and events", "domain" in w and w.get("workspace_events") is False, json.dumps({k: w.get(k) for k in ("domain", "workspace_events")}))
    r = rest("save_domain", name=f"x {c.run}")
    check("making a domain is for platform admins", r.status_code == 400 and "platform admins" in r.text, r.text[:200])
    r = rest("list_gateway")
    check("the gateway is for platform admins", r.status_code == 400 and "platform admins" in r.text, r.text[:200])
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.mm_people AS SELECT 'ann@example.invalid' AS email, 1 AS n")
    r = rest("mark_private_column", lakehouse=c.lh, schema="bronze", table="mm_people", column="email", private=False)
    check("a column marked as not private", r.status_code == 200 and r.json().get("private") is False, r.text[:300])
    r = rest("get_run", workspace=c.pid, pipeline=999999, run_id="x")
    check("a wrong call still says why", r.status_code == 400, r.text[:200])
    c.sql("DROP TABLE IF EXISTS bronze.mm_people")


def monitoring(c: Ctx):
    """Workspace monitoring: activity, queries and runs as tables of the workspace's lakehouse."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=300)       # noqa: E731
    r = c.s.post(f"{W}/settings/monitoring", headers=O, data={"lakehouse": c.lh})
    check("switched on in Settings", "Monitored into" in html.unescape(r.text), text(r)[-300:])
    try:
        rest("create_folder", workspace=c.pid, path=f"mon {c.run}")                          # (something to see)
        c.sql("SELECT 41 + 1")
        p = rest("create_pipeline", workspace=c.pid, name=f"MON {c.run}", steps=[{"kind": "wait", "name": "w", "value": "1"}]).json()
        run = rest("run_pipeline", workspace=c.pid, pipeline=p["id"], wait_seconds=50).json()
        for _ in range(20):
            if run.get("done"):
                break
            run = rest("get_run", workspace=c.pid, pipeline=p["id"], run_id=run["run_id"], wait_seconds=30).json()
        out, n = {}, None
        for _ in range(12):                                   # (the run's end and the query reach Studio within a minute)
            out = rest("set_workspace_monitoring", workspace=c.pid, export_now=True).json().get("exported", {})
            t = c.sql(f"SELECT count(*) FROM {c.lh}.monitoring.runs WHERE pipeline = 'MON {c.run}'")
            n = (re.findall(r">\s*(\d+)\s*<", t) or ["0"])[-1]
            if n == "1":
                break
            time.sleep(10)
        t = c.sql(f"SELECT count(*) FROM {c.lh}.monitoring.activity WHERE target LIKE '%MON {c.run}%' OR target LIKE '%mon {c.run}%'")
        acts = (re.findall(r">\s*(\d+)\s*<", t) or ["0"])[-1]
        check(f"activity in a table ({acts} rows)", int(acts) >= 1, t[-300:])
        check(f"...and the run ({n})", n == "1", json.dumps(out))
        t = c.sql(f"SELECT count(*) FROM {c.lh}.monitoring.queries")
        check("...and queries", int((re.findall(r">\s*(\d+)\s*<", t) or ["0"])[-1]) >= 1, t[-300:])
        t = c.sql(f"SELECT * FROM {c.lh}.monitoring.queries LIMIT 1")
        check("...without SQL text", "41 + 1" not in t and ">sql<" not in t.lower(), t[-300:])
        rest("delete_pipeline", workspace=c.pid, pipeline=p["id"])
    finally:
        c.s.post(f"{W}/settings/monitoring", headers=O, data={"lakehouse": ""})


def table_sharing(c: Ctx):
    """A table shared read-only with another workspace: its people read that one table (through a shortcut), and lose it again."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.sh_open AS SELECT * FROM (VALUES ('north', 10), ('south', 20)) AS t(region, n)")
    c.sql("CREATE OR REPLACE TABLE bronze.sh_closed AS SELECT 4711 AS pin")
    name2 = f"E2E share {c.run}"
    r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name2}, timeout=200)
    pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
    W2, lh2 = f"{STUDIO}/w/{pid2}", f"e2e_sh2_{c.run}"
    try:
        c.s.post(f"{W2}/lakehouses", headers=O, data={"name": lh2}, timeout=180)
        c.ensure_user(c.user2, False)
        s2 = requests.Session()
        c.login(s2, f"{STUDIO}/login", c.user2)
        c.s.post(f"{W2}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
        T = f"{W}/lh/{c.lh}/table"
        t = strip(c.s.post(f"{T}/share", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "sh_open", "to": pid2}).text)
        check("shared with the other workspace", "Shared with" in t and name2 in t, t[:400])
        t = c.s.get(f"{STUDIO}/w/{pid2}/new/shortcut").text
        check("offered there as a shortcut", "Shared with this workspace" in t and f"{c.lh}.bronze.sh_open" in t and "sh_closed" not in t.split("In your workspaces")[0], t[-1500:])
        r = c.s.post(f"{W2}/shortcuts", headers=O, data={"lakehouse": lh2, "schema": "dbo", "name": "sales_regions", "source": f"{c.lh}.bronze.sh_open"})
        check("a shortcut to it", r.ok, r.text[:300])
        ask = lambda q: strip(s2.post(f"{W2}/lh/{lh2}/sql", data={"query": q}, headers={"HX-Request": "true"}, timeout=120).text)
        t = ""
        for _ in range(20):                                    # (a new member's rights take a moment)
            t = ask("SELECT sum(n) FROM dbo.sales_regions")
            if "30" in t:
                break
            time.sleep(3)
        check("someone of the other workspace reads it", "30" in t, t[:300])
        t = ask(f"SELECT pin FROM {c.lh}.bronze.sh_closed")
        check("...and nothing else of this workspace", "4711" not in t, t[:300])
        # Spark's way: the catalog itself (the table has no row or column rules)
        h2, CAT = {"Authorization": c.studio_token(c.user2)["Authorization"]}, f"https://catalog.{D}/catalog/v1"
        lhs = requests.get(f"{STUDIO}/api/v1/lakehouses", params={"shared": 1}, headers=h2).json()
        check("notebooks are told where it is", any(l["lakehouse"] == c.lh and l.get("shared") == ["bronze.sh_open"] for l in lhs), str(lhs)[:400])
        cfg = requests.get(f"{CAT}/config", params={"warehouse": f"{c.pid}/{c.lh}"}, headers=h2)
        pre = (cfg.json().get("overrides", {}).get("prefix") or cfg.json().get("defaults", {}).get("prefix", "")) if cfg.ok else ""
        tbl = lambda t: requests.get(f"{CAT}/{pre}/namespaces/bronze/tables/{t}", headers={**h2, "X-Iceberg-Access-Delegation": "vended-credentials"})
        r = tbl("sh_open")
        check(f"Spark may load the shared table ({cfg.status_code} {r.status_code})", r.status_code == 200 and "metadata-location" in r.text, cfg.text[:200] + r.text[:300])
        check("...not the others", tbl("sh_closed").status_code >= 400)
        stop = re.search(r'name="stop" value="(\d+)"', c.s.get(f"{T}/security", params={"schema": "bronze", "table": "sh_open"}).text)
        t = strip(c.s.post(f"{T}/share", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "sh_open", "stop": stop.group(1) if stop else "0"}).text)
        check("stopped", "No longer shared" in t, t[:300])
        t = ""
        for _ in range(10):
            t = ask("SELECT sum(n) FROM dbo.sales_regions")
            if "30" not in t:
                break
            time.sleep(3)
        check("then it can't be read there any more", "30" not in t, t[:300])
        c.s.post(f"{STUDIO}/w/{c.pid}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})   # (a viewer here: not an admin)
        r = s2.post(f"{T}/share", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": "sh_open", "to": pid2})
        check("somebody who isn't an admin here can't share", "Only workspace admins" in r.text, r.text[:200])
    finally:
        c.s.post(f"{W2}/delete", headers=O, data={"confirm_name": name2})
        c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": name2})


def share_policy(c: Ctx):
    """The share policy (docs/sharing.md): sharing with a workspace of another domain asks a reason and an end date; the
    sharing admins renew it; it shows in both sides' governance to-do as it ends; reconcile ends it (the grant goes, the share
    stays listed as ended); the table is flagged "make this a data product". Within a domain (or both without one): as before."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    hx, tok = {**O, "HX-Request": "true"}, c.studio_token(c.user)
    rest = lambda tool, **kw: requests.post(f"{STUDIO}/api/rest/{tool}", headers=tok, json=kw, timeout=120)   # noqa: E731
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.sp_ledger AS SELECT * FROM (VALUES ('north', 10), ('south', 20)) AS t(region, n)")
    name, name2 = f"E2E policy {c.run}", f"E2E policy ws {c.run}"
    out = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
        "from app import datagov as g\n"
        f"d = g.save_domain(None, '{name}', 'Made by the e2e test', 'e2e'); g.set_workspace_domain('{c.pid}', d, 'e2e'); print(d)")).stdout.strip()
    did = out.splitlines()[-1] if out else ""
    check("the test's workspace in a domain", did.isdigit(), out[-300:])
    r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name2}, timeout=200)
    pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
    T = f"{W}/lh/{c.lh}/table"
    try:
        t = c.s.get(f"{T}/security", params={"schema": "bronze", "table": "sp_ledger"}).text
        check("the share form marks the workspace of another domain", re.search(rf'value="{pid2}" data-across="1"', t) is not None and "data-share-terms" in t, strip(t)[:400])
        t = strip(c.s.post(f"{T}/share", headers=hx, data={"schema": "bronze", "table": "sp_ledger", "to": pid2}).text)
        check("across domains without a reason: refused", "needs a reason" in t and f"Shared with {name2}: its people" not in t, t[:400])
        until = (datetime.date.today() + datetime.timedelta(days=10)).isoformat()
        t = strip(c.s.post(f"{T}/share", headers=hx, data={"schema": "bronze", "table": "sp_ledger", "to": pid2, "reason": "month-end check", "until": until}).text)
        check("with a reason and an end date: shared", f"Shared with {name2}: its people" in t and f"Until {until}" in t and "across domains" in t and "month-end check" in t, t[:500])
        check("...flagged: make this a data product", "Make this a data product?" in t and "Draft a data product from it" in t, t[:600])
        out = rest("list_shared_tables", workspace=c.pid).json()
        sh = next((x for x in out.get("shares", []) if x["table"] == f"{c.lh}.bronze.sp_ledger"), {})
        check("MCP list_shared_tables: policy, reason, end date, ending soon", sh.get("policy") == "across" and sh.get("until") == until and sh.get("ending_soon")
              and any(x["table"] == f"{c.lh}.bronze.sp_ledger" for x in out.get("make_a_product", [])), str(out)[:500])
        todo = rest("governance_todo").json()
        check("...in the sharing admin's governance to-do, ending", any(x["table"] == f"{c.lh}.bronze.sp_ledger" and x["state"] == "ending" for x in todo.get("shares", [])), str(todo)[:500])
        t = strip(c.s.get(f"{STUDIO}/governance").text)
        check("...and on the Governance page, with Renew", "Table shares ending" in t and "sp_ledger" in t and "Renew" in t and "Make these a data product" in t, t[:600])
        later = (datetime.date.today() + datetime.timedelta(days=60)).isoformat()
        out = rest("renew_share", workspace=c.pid, lakehouse=c.lh, schema="bronze", table="sp_ledger", with_workspace=pid2, until=later).json()
        check("MCP renew_share: a new end date, the reason kept", out.get("until") == later and out.get("reason") == "month-end check", str(out)[:300])
        r = rest("share_table", workspace=c.pid, lakehouse=c.lh, schema="bronze", table="sp_ledger", with_workspace=pid2, until=(datetime.date.today() + datetime.timedelta(days=400)).isoformat(), reason="x")
        check("MCP share_table: an end date over a year ahead refused", "at most a year" in r.text, r.text[:300])
        out = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "from app import db\n"
            f"print(len(db.q(\"select 1 from audit where action='Renewed a table share' and project_id=? and target like '%sp_ledger'\", '{c.pid}')))")).stdout.strip()
        check("...renewal in the audit log", out.splitlines()[-1:] not in ([], ["0"]), out[-300:])
        out = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "import asyncio, datetime; from app import db, sharing\n"
            f"db.x(\"update table_shares set until=? where catalog=? and table_name='sp_ledger'\", (datetime.date.today() - datetime.timedelta(days=1)).isoformat(), '{c.lh}')\n"
            "asyncio.run(sharing.reconcile()); print(len(sharing.ended_of_table('" + c.lh + "', 'bronze', 'sp_ledger')))")).stdout.strip()
        check("past its end date, reconcile ends it", out.splitlines()[-1:] == ["1"], out[-300:])
        t = strip(c.s.get(f"{T}/security", params={"schema": "bronze", "table": "sp_ledger"}).text)
        check("...listed as ended lately, not shared any more", "Ended lately (1)" in t and "No other workspace reads it directly" in t, t[:600])
        out = rest("list_shared_tables", workspace=pid2).json()
        check("...the other side sees it ended too", not out.get("shared_with_this_workspace") and any(x["table"] == f"{c.lh}.bronze.sp_ledger" for x in out.get("ended", [])), str(out)[:400])
    finally:
        c.s.post(f"{STUDIO}/w/{pid2}/delete", headers=O, data={"confirm_name": name2})
        c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": name2})
        r = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "from app import db, datagov as g\n"
            f"g.set_workspace_domain('{c.pid}', None, 'e2e')\n"
            f"for d in db.q('select id from domains where name=?', '{name}'):\n"
            "    db.x('delete from workspace_domains where domain_id=?', d['id']); g.delete_domain(d['id'])\n"
            f"print(len(db.q('select 1 from domains where name=?', '{name}')))"))
        if r.stdout.strip().splitlines()[-1:] != ["0"]:
            print(f"  ! the test's domain wasn't removed: {(r.stdout + r.stderr)[-300:]}")


def demand_map(c: Ctx):
    """The demand map (docs/demand-map.md): two workspaces read two shared tables (one through shortcuts, one by full name),
    join them on the same key and compute the same margin: the map shows their columns, the join, the measure rebuilt in
    both, and one candidate product whose button fills in a product draft."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=300)       # noqa: E731
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.dm_sales AS SELECT * FROM (VALUES (1, 1, 100.0, 60.0, 'x'), (2, 2, 50.0, 20.0, 'y')) AS t(order_id, customer_id, revenue, cost, note)")
    c.sql("CREATE OR REPLACE TABLE bronze.dm_customers AS SELECT * FROM (VALUES (1, 'Ann', 'north'), (2, 'Bob', 'south')) AS t(customer_id, name, region)")
    for t in ("dm_sales", "dm_customers"):                    # (Studio learns the columns)
        c.s.get(f"{STUDIO}/governance/t/{c.pid}/{c.lh}/bronze/{t}")
    made = []
    try:
        for i, how in enumerate(("shortcut", "full name")):
            name = f"E2E demand {i} {c.run}"
            r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name}, timeout=200)
            pid = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
            made.append((pid, name))
            W2, lh2 = f"{STUDIO}/w/{pid}", f"e2e_dm{i}_{c.run}"
            c.s.post(f"{W2}/lakehouses", headers=O, data={"name": lh2}, timeout=180)
            for t in ("dm_sales", "dm_customers"):
                c.s.post(f"{W}/lh/{c.lh}/table/share", headers={**O, "HX-Request": "true"}, data={"schema": "bronze", "table": t, "to": pid})
            if how == "shortcut":
                for t, sc in (("dm_sales", "sales"), ("dm_customers", "customers")):
                    c.s.post(f"{W2}/shortcuts", headers=O, data={"lakehouse": lh2, "schema": "dbo", "name": sc, "source": f"{c.lh}.bronze.{t}"})
                sql = "select c.region, sum(s.revenue - s.cost) as margin from dbo.sales s join dbo.customers c on s.customer_id = c.customer_id group by 1"
            else:
                sql = (f"SELECT name, SUM(revenue - cost) m FROM {c.lh}.bronze.dm_customers d JOIN {c.lh}.bronze.dm_sales f "
                       "ON f.customer_id = d.customer_id GROUP BY name")
            c.s.post(f"{W2}/queries", headers=O, data={"name": f"Margin {i}", "target": f"lakehouse:{lh2}", "sql": sql})
        t = strip(c.s.get(f"{STUDIO}/governance/demand", params={"scope": f"lakehouse:{c.lh}"}, timeout=300).text)
        check("the demand map shows the join both workspaces make",
              "bronze.dm_sales.customer_id = bronze.dm_customers.customer_id" in t or "bronze.dm_customers.customer_id = bronze.dm_sales.customer_id" in t, t[:1500])
        check("...the margin they both compute", "sum(dm_sales.revenue - dm_sales.cost)" in t, t[:1500])
        check("...and a product to draft from it", "Draft a product" in t and "Candidate products" in t, t[:1500])
        r = rest("demand_map", lakehouse=c.lh)
        m = r.json() if r.ok else {}
        sales = next((x for x in m.get("tables", []) if x["table"] == f"{c.lh}.bronze.dm_sales"), {})
        check("demand_map over MCP: columns per workspace, the unused one listed",
              len(sales.get("consumers", [])) == 2 and all({"revenue", "cost", "customer_id"} <= set(x["columns"]) for x in sales["consumers"])
              and "note" in sales.get("columns_unused", []), r.text[:800])
        cand = (m.get("candidates") or [{}])[0]
        check("...one candidate with both tables and the join as a relationship",
              sorted(cand.get("tables", [])) == sorted([f"{c.lh}.bronze.dm_customers", f"{c.lh}.bronze.dm_sales"]) and len(cand.get("relationships", [])) == 1,
              json.dumps(m.get("candidates"))[:800])
    finally:
        for pid, name in made:
            c.s.post(f"{STUDIO}/w/{pid}/delete", headers=O, data={"confirm_name": name})
            c.s.post(f"{STUDIO}/workspaces/{pid}/purge", headers=O, data={"confirm_name": name})
        c.sql("DROP TABLE IF EXISTS bronze.dm_sales")
        c.sql("DROP TABLE IF EXISTS bronze.dm_customers")


def shared_connection(c: Ctx):
    """Shared connections: one connection (the test Postgres) made usable by another workspace, which mirrors only its
    slice (a table list) without ever seeing the secret; not in its SQL steps; the owner sees who uses it and stops it."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    pw = source_password()
    conn = f"scpg{c.run}".lower()[:40]
    r = c.s.post(f"{W}/connections", headers=O, data={"tls_unverified": "1", "name": conn, "kind": "postgres", "host": "poldrix-test-pg", "port": "5432", "database": "crm",
                                                      "username": "crm_reader", "password": pw})
    check("the owner's connection", r.status_code == 200 and conn in r.text, text(r)[-300:])
    name2 = f"E2E conn share {c.run}"
    r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name2}, timeout=200)
    pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
    W2, lh2, made = f"{STUDIO}/w/{pid2}", f"e2e_sc2_{c.run}", []
    h = c.studio_token(c.user)
    rest = lambda tool, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=h, json=a, timeout=180)       # noqa: E731

    def run_it(i):
        r = c.s.post(f"{W2}/pipelines/{i}/run", headers=O)
        st, t = "", ""
        for _ in range(100):                               # (5 minutes at most)
            t = c.s.get(r.url).text
            st = (re.search(r'class="status ([a-z_]+)[^"]*"', t) or [None, ""])[1]
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(3)
        return st, strip(t)
    ask = lambda q: strip(c.s.post(f"{W2}/lh/{lh2}/sql", data={"query": q}, headers={"HX-Request": "true"}, timeout=120).text)   # noqa: E731
    try:
        c.s.post(f"{W2}/lakehouses", headers=O, data={"name": lh2}, timeout=180)
        t = strip(c.s.post(f"{W}/connections/{conn}/share", headers=O, data={"to": pid2}).text)
        check("shared with the other workspace", f"{name2} can use {conn} now" in t, t[:400])
        t = strip(c.s.get(f"{W2}/connections").text)
        check("listed there, read-only, as shared", "Shared with this workspace" in t and conn in t and "shared by" in t, t[-800:])
        listed = rest("list_connections", workspace=pid2).json()
        check("list_connections shows it shared in", any(x["name"] == conn for x in listed.get("shared_with_this_workspace", [])), str(listed)[:400])
        own = rest("list_connections", workspace=c.pid).json()
        check("...and the owner who uses it", any(x["name"] == conn and any(u["workspace"] == name2 for u in x["used_by"]) for x in own["connections"]), str(own)[:400])
        r = c.s.post(f"{W2}/mirrors", headers=O, data={"name": f"slice {c.run}", "connection": conn, "source_schema": "public", "lakehouse": lh2,
                                                       "target": "erp", "schedule": "", "tables": "customers, nosuchtable"})
        mi = re.search(r"/pipelines/(\d+)", r.url)
        check("a mirror of only one table, through the shared connection", mi is not None, text(r)[-300:])
        if not mi:
            return
        made.append(mi[1])
        st, lg = run_it(mi[1])
        check(f"mirrored, the one table: {st}", st == "success" and "nosuchtable" in lg and "mirrored 1 tables" in lg, lg[-900:])
        t = ask("SELECT count(*) AS n FROM erp.customers")
        check("its rows are there", "500" in t, t[:300])
        t = ask("SELECT count(*) FROM erp.orders")
        check("...and only that table", "500" not in t and ("not exist" in t.lower() or "error" in t.lower()), t[:300])
        r = c.s.post(f"{W2}/pipelines/save", headers=O, json={"name": f"write back {c.run}", "schedule": "", "steps": [
            {"kind": "sql", "connection": conn, "sql": "SELECT 1"}]})
        check("not for its SQL steps", r.status_code >= 400 and "Copy steps, copy jobs and mirrors only" in html.unescape(r.text), r.text[:300])
        r = rest("query_connection", workspace=pid2, connection=conn, sql="SELECT 1")
        check("nor query_connection", r.status_code >= 400, r.text[:300])
        r = rest("share_connection", workspace=pid2, connection=conn, with_workspace=c.pid)
        check("nor shared further", r.status_code >= 400 and "shared further" in r.text, r.text[:300])
        t = strip(c.s.post(f"{W}/connections/{conn}/delete", headers=O).text)
        check("the owner can't delete it while it's shared", "stop sharing" in t, t[:300])
        r = rest("unshare_connection", workspace=c.pid, connection=conn, with_workspace=name2)
        check("stopped", r.status_code == 200 and r.json().get("stopped") == name2, r.text[:300])
        r = c.s.post(f"{W2}/pipelines/{mi[1]}/run", headers=O)
        if "/runs/" in r.url or "/run/" in r.url.split("/pipelines/")[-1]:
            st, lg = run_it(mi[1])                                  # (started: it must fail on the connection)
            check(f"its next run is refused the connection: {st}", st == "failure", lg[-600:])
        else:                                                      # (refused before it starts)
            t = strip(r.text)
            check("its next run is refused the connection", conn in t or "connection" in t.lower(), t[:400])
        log = rest("audit_log", workspace=c.pid).text
        check("sharing and stopping audited", "Shared a connection" in log and "Stopped sharing a connection" in log, log[:400])
    finally:
        for i in made:
            c.s.post(f"{W2}/pipelines/{i}/delete", headers=O)
        c.s.post(f"{W2}/delete", headers=O, data={"confirm_name": name2})
        c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": name2})
        c.s.post(f"{W}/connections/{conn}/delete", headers=O)


def view_products(c: Ctx):
    """Views, not copies, across teams: Customer Service's view over the Sales product it subscribes to
    becomes a product of its own, built on Sales; Finance subscribing to it is asked for Sales too and waits for it; a reader of
    Finance then reads through the whole chain (view grants and both shares); a copy of it is flagged and dismissed; ending
    the Sales subscription warns that the view-based one stops working."""
    h = {**c.studio_token(c.user), "Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
    O, strip = {"Origin": STUDIO}, lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())

    def tool(tool_name, **a):
        r = requests.post(f"{STUDIO}/mcp", headers=h, json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool_name, "arguments": a}}, timeout=180)
        t = r.text
        if t.startswith(("event:", "data:")):
            t = next(ln[5:] for ln in t.splitlines() if ln.startswith("data:"))
        j = json.loads(t)
        res = j.get("result") or {}
        return (None if res.get("isError") or "error" in j else json.loads(res["content"][0]["text"])), json.dumps(j)[:600]
    run_ = c.run
    names = {"cs": f"E2E service {run_}", "fin": f"E2E finance {run_}"}
    lakes = {"cs": f"e2e_vp_cs_{run_}", "fin": f"e2e_vp_fin_{run_}"}
    pids: dict[str, str] = {}
    sales_p, c360_p = f"E2E VP sales {run_}", f"E2E VP c360 {run_}"
    out = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
        "import asyncio; from app import datagov as g; g._dir['at'] = 0\n"
        f"p = asyncio.run(g.person('{c.user}'))\n"
        f"a = g.save_domain(None, 'E2E VP sales {run_}', 'e2e', 'e2e'); b = g.save_domain(None, 'E2E VP service {run_}', 'e2e', 'e2e')\n"
        "g.set_person(a, p, 'owner', True, 'e2e'); g.set_person(b, p, 'owner', True, 'e2e'); print(a, b)")).stdout.strip()
    dids = (out.splitlines()[-1] if out else "").split()
    check("two domains with the tester as owner", len(dids) == 2 and all(d.isdigit() for d in dids), out[-300:])
    try:
        for k in ("cs", "fin"):
            r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": names[k]}, timeout=200)
            pids[k] = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
            c.s.post(f"{STUDIO}/w/{pids[k]}/lakehouses", headers=O, data={"name": lakes[k]}, timeout=180)
        G = f"{STUDIO}/governance"
        c.s.post(f"{G}/domains/{dids[0]}/workspaces/{c.pid}", headers=O, data={"on": "1"})
        c.s.post(f"{G}/domains/{dids[1]}/workspaces/{pids['cs']}", headers=O, data={"on": "1"})
        c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
        c.sql("CREATE OR REPLACE TABLE bronze.vp_orders AS SELECT * FROM (VALUES (1, 10.5), (1, 4.5), (2, 20.0)) AS t(customer_id, amount)")
        got, e = tool("save_product_draft", workspace=c.pid, lakehouse=c.lh, name=sales_p, description="Orders per customer.", terms="Internal use.", tables=["bronze.vp_orders"])
        check("the Sales product drafted", got, e)
        tool("submit_product", product=sales_p)
        got, e = tool("review_product", product=sales_p, publish=True)
        sv = ((got or {}).get("version") or {}).get("tables", [{}])[0].get("query_as", "").split(".")[-1]
        check("...and published", sv.endswith("__v1_0"), e)
        sslug = (got or {}).get("slug", "")
        got, e = tool("subscribe_product", product=sales_p, workspace=pids["cs"], lakehouse=lakes["cs"], accept_terms=True)
        got, e = tool("answer_product_request", product=sales_p, workspace=pids["cs"], approve=True)
        check("Customer Service subscribes to Sales", got and got["status"] == "Active", e)
        tool("run_sql", lakehouse=lakes["cs"], sql="CREATE SCHEMA IF NOT EXISTS dbo")
        got, e = tool("run_sql", lakehouse=lakes["cs"], sql="CREATE TABLE dbo.vp_tickets AS SELECT * FROM (VALUES (1, 2), (2, 0)) AS t(customer_id, open_tickets)")
        c.s.get(f"{STUDIO}/w/{pids['cs']}/lh/{lakes['cs']}/table", params={"schema": "dbo", "table": "vp_tickets"}, timeout=60)
        got, e = tool("run_sql", lakehouse=lakes["cs"], sql=(
            f"CREATE OR REPLACE VIEW dbo.vp_c360 SECURITY INVOKER AS SELECT o.customer_id, sum(o.amount) AS amount, max(t.open_tickets) AS open_tickets "
            f"FROM product_{sslug}.{sv} o JOIN dbo.vp_tickets t ON t.customer_id = o.customer_id GROUP BY o.customer_id"))
        check("Customer 360: a view over the Sales product and its own table", got is not None, e)
        got, e = tool("save_product_draft", workspace=pids["cs"], lakehouse=lakes["cs"], name=c360_p, description="Each customer.", terms="Service use.", tables=["dbo.vp_c360"])
        check("a product holding the view", got and got.get("draft", {}).get("built_on") == [{"product": sales_p, "version": "1.0"}], e)
        tool("submit_product", product=c360_p)
        got, e = tool("review_product", product=c360_p, publish=True)
        check("published, built on Sales", got and (got.get("version") or {}).get("built_on") == [{"product": sales_p, "version": "1.0"}], e)
        cslug = (got or {}).get("slug", "")
        t = strip(c.s.get(f"{STUDIO}/products/{(got or {}).get('id')}").text)
        check("...and its page says so", f"Built on: {sales_p} 1.0" in t, t[:400])
        got, e = tool("subscribe_product", product=c360_p, workspace=pids["fin"], lakehouse=lakes["fin"], accept_terms=True)
        check("Finance asks for it, told what it's built on", got and got.get("built_on") == [f"{sales_p} 1.0"], e)
        got, e = tool("answer_product_request", product=c360_p, workspace=pids["fin"], approve=True)
        check("approved, it waits for Sales", got and got["status"].startswith("Approved, waiting"), e)
        got, e = tool("answer_product_request", product=sales_p, workspace=pids["fin"], approve=True)
        check("Sales approves its own part", got and got["status"] == "Active", e)
        subs, e = tool("list_product_subscriptions", workspace=pids["fin"])
        st = {x["product"]: x["status"] for x in (subs or {}).get("subscriptions", [])}
        check("...and Customer 360 is active then", st.get(c360_p) == "Active" and st.get(sales_p) == "Active", e)
        c.ensure_user(c.user2, False)
        s2 = requests.Session()
        c.login(s2, f"{STUDIO}/login", c.user2)
        c.s.post(f"{STUDIO}/w/{pids['fin']}/members", headers=O, data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
        view = f"{lakes['fin']}.product_{cslug}.vp_c360__v1_0"
        t = ""
        for _ in range(20):                                    # (a new member's grants take a moment)
            t = strip(s2.post(f"{STUDIO}/w/{pids['fin']}/lh/{lakes['fin']}/sql", data={"query": f"SELECT amount FROM {view} WHERE customer_id = 1"},
                              headers={"HX-Request": "true"}, timeout=120).text)
            if "15" in t:
                break
            time.sleep(3)
        check("a viewer of Finance reads through the whole chain", "15" in t, t[:300])
        tool("run_sql", lakehouse=lakes["fin"], sql="CREATE SCHEMA IF NOT EXISTS dbo")
        got, e = tool("run_sql", lakehouse=lakes["fin"], sql=f"CREATE TABLE dbo.vp_copy AS SELECT * FROM {view}")
        check("Finance copies it into a table of its own", got is not None, e)
        todo = None
        for _ in range(20):                                    # (lineage arrives from the engine a moment later)
            todo, e = tool("governance_todo")
            if any(x["table"] == f"{lakes['fin']}.dbo.vp_copy" and x.get("copied_from") for x in (todo or {}).get("todo", [])):
                break
            time.sleep(3)
        row = next((x for x in (todo or {}).get("todo", []) if x["table"] == f"{lakes['fin']}.dbo.vp_copy"), {})
        check("a copy of it is flagged for Finance's admin", bool(row.get("copied_from")), e)
        got, e = tool("dismiss_copy_flag", table=f"{lakes['fin']}.dbo.vp_copy", source=(row.get("copied_from") or [""])[0], reason="A one-off check for the e2e test")
        check("...and dismissed with a reason", got and got["reason"] == "A one-off check for the e2e test", e)
        got, e = tool("end_product_subscription", product=sales_p, workspace=pids["fin"])
        check("ending Sales warns about Customer 360", got and c360_p in (got.get("warning") or ""), e)
        todo, e = tool("governance_todo")
        check("...which the to-do lists as broken", any(x["product"] == c360_p for x in (todo or {}).get("broken_subscriptions", [])), e)
    finally:
        for k in ("fin", "cs"):
            if pids.get(k):
                c.s.post(f"{STUDIO}/w/{pids[k]}/delete", headers=O, data={"confirm_name": names[k]})
                c.s.post(f"{STUDIO}/workspaces/{pids[k]}/purge", headers=O, data={"confirm_name": names[k]})
        remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "from app import db\n"
            f"for n in ({sales_p!r}, {c360_p!r}):\n"
            "    for r in db.q('select id from products where name=?', n):\n"
            "        db.x('delete from product_subs where product_id=?', r['id']); db.x('delete from product_versions where product_id=?', r['id'])\n"
            "        db.x('delete from products where id=?', r['id'])\n"
            f"db.x(\"delete from workspace_domains where domain_id in (select id from domains where name like 'E2E VP % {run_}')\")\n"
            f"db.x(\"delete from domain_people where domain_id in (select id from domains where name like 'E2E VP % {run_}')\")\n"
            f"db.x(\"delete from domains where name like 'E2E VP % {run_}'\")\n"))


def revoking(c: Ctx):
    """Withdrawing one permission or access token ends that one only: not the sign-in, not the others."""
    O = {"Origin": STUDIO}
    r = c.s.post(f"{STUDIO}/w/{c.pid}/reports", headers=O, data={"title": f"Rev {c.run}"})
    base = f"{STUDIO}/w/{c.pid}/report/{re.search(r'/report/([0-9]+)', r.url).group(1)}/subscriptions"

    def alive():
        """What Keycloak still accepts of this person's: their Studio sign-in, the reports permission, each access token."""
        code = f"""
import httpx
from app import config, crypto, db
def ok(t):
    r = httpx.post(config.REALM + '/token', data={{'grant_type': 'refresh_token', 'refresh_token': crypto.unseal(t), 'client_id': config.CLIENT_ID, 'client_secret': config.CLIENT_SECRET}})
    return r.status_code == 200
sub = db.q('select sub from sessions where username=? order by created_at desc limit 1', {c.user!r})
sub = sub[0]['sub'] if sub else ''
print('ALIVE', {{'session': [ok(x['refresh_token']) for x in db.q('select refresh_token from sessions where sub=? order by created_at desc limit 1', sub)],
      'grant': [ok(x['refresh_enc']) for x in db.q('select refresh_enc from offline_grants where sub=?', sub)],
      'tokens': {{x['id']: ok(x['refresh_enc']) for x in db.q('select id, refresh_enc from tokens where sub=?', sub)}}}})
"""
        out = subprocess.run([*ON_HOST, "docker exec -i poldrix-studio-1 python -"], input=code, text=True, capture_output=True, timeout=60)
        return eval(next(x for x in out.stdout.splitlines() if x.startswith("ALIVE"))[6:]) if "ALIVE" in out.stdout else out.stderr[-500:]
    ids = []
    for k in range(2):
        r = c.s.post(f"{STUDIO}/tokens", headers=O, data={"label": f"rev {k}", "days": "7"})
        ids += re.findall(r"/tokens\?created=(\w+)", r.url)
    try:
        r = c.s.post(f"{base}/allow", headers=O)
        a = alive()
        check("a sign-in, a permission and two access tokens", isinstance(a, dict) and a["session"] == [True] and a["grant"] == [True] and len(a["tokens"]) == 2 and all(a["tokens"].values()), f"{ids} {a}")
        c.s.post(f"{base}/withdraw", headers=O)
        a = alive()
        check("permission withdrawn: the sign-in and the access tokens stay", a["grant"] == [] and a["session"] == [True] and all(a["tokens"].values()), str(a))
        c.s.post(f"{base}/allow", headers=O)
        c.s.post(f"{STUDIO}/tokens/{ids[0]}/revoke", headers=O)
        a = alive()
        check("a token revoked: the rest stays", list(a["tokens"].values()) == [True] and a["session"] == [True] and a["grant"] == [True], str(a))
        c.s.post(f"{base}/withdraw", headers=O)
        c.s.post(f"{STUDIO}/tokens/{ids[1]}/revoke", headers=O)
        check("the last one ended too, still signed in", c.s.get(f"{STUDIO}/workspaces", allow_redirects=False).status_code == 200)
    finally:
        for i in ids:
            c.s.post(f"{STUDIO}/tokens/{i}/revoke", headers=O)


def report_subs(c: Ctx):
    """A report by email on a schedule: the subscriber's permission, a real browser in the run."""
    O = {"Origin": STUDIO}
    reports(c)
    W, base = f"{STUDIO}/w/{c.pid}", f"{STUDIO}/w/{c.pid}/report/{c.dash_id}/subscriptions"
    form = {"to": f"{c.user}@example.invalid", "schedule": "0 7 * * 1", "format": "png", "note": "weekly"}
    toast = lambda r: html.unescape(requests.utils.unquote(r.headers.get("HX-Trigger", "")) + re.sub(r"<[^>]+>", " ", r.text))

    def ids():
        return re.findall(r"/pipelines/(\d+)/run", c.s.get(base).text)

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        check("run started", "/runs/" in r.url, text(r)[:300])
        for _ in range(60):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(5)
        log_ = " ".join(re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S))
        return st, html.unescape(re.sub(r"<[^>]+>", " ", log_))
    c.s.post(f"{base}/withdraw", headers=O)
    check("no permission yet: refused", "allow Studio" in toast(c.s.post(base, headers=O, data=form)))
    r = c.s.post(f"{base}/allow", headers=O)
    check("allowed through Keycloak, back on the page", r.url == base and "Withdraw" in r.text, r.url)
    check("only members", "Only members" in toast(c.s.post(base, headers=O, data={**form, "to": "x@else.org"})))
    for fmt in ("png", "pdf"):
        c.s.post(base, headers=O, data={**form, "format": fmt})
    subs = ids()
    check("two subscriptions listed", len(subs) == 2, str(subs))
    for i, fmt in zip(subs, ("png", "pdf")):
        status, txt = run(i)
        check(f"{fmt}: opened, rendered, sent (to a test address: skipped): {status}", status == "success" and "1 charts" in txt
              and "couldn't be loaded" not in txt and "1 test address(es) skipped" in txt, txt[-1500:])
        check("the subscriber's token isn't in the log", "eyJ" not in txt)
    keep = os.environ.get("E2E_KEEP_REPORT")          # look at the picture: rendered once more on the host, as the run does
    if keep:
        remote(f"""umask 077; d=$(mktemp -d); chmod 777 $d
docker exec -i poldrix-studio-1 python -c 'import asyncio, json; from app import subs; print(json.dumps({{**asyncio.run(subs.for_run({subs[0]})), "out": "/out/r.png"}}))' 2>/dev/null | tail -1 > $d/job
printf 'POLDRIX_RENDER=' > $d/env; cat $d/job >> $d/env
docker run --rm --network poldrix_pipelines --cap-drop ALL -m 1g -u 1500 --env-file $d/env -e HOME=/tmp -e POLDRIX_DOMAIN={D} -v $d:/out --entrypoint python ghcr.io/poldrix-org/poldrix-pipelines:latest /opt/poldrix/poldrix_pipelines/render.py > /tmp/e2e-render.log 2>&1
cp $d/r.png /tmp/e2e-report.png; chmod 644 /tmp/e2e-report.png; rm -rf $d || true""")
        subprocess.run(["scp", "-q", f"{HOST}:/tmp/e2e-report.png", keep] if HOST else ["cp", "/tmp/e2e-report.png", keep], check=False)
        remote("cat /tmp/e2e-render.log; rm -f /tmp/e2e-report.png /tmp/e2e-render.log")
    r = c.s.post(f"{W}/pipelines/save?id={subs[0]}", headers=O, json={"name": "x", "schedule": "", "steps": [{"kind": "wait", "value": "1"}], "settings": {}})
    check("not editable as a pipeline", r.status_code == 400 and "report's page" in r.text, r.text[:200])
    r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": "x", "schedule": "", "steps": [{"kind": "report", "target": str(c.dash_id)}], "settings": {}})
    check("nor made as one", r.status_code == 400, r.text[:200])
    c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"report:{c.dash_id}"})
    bin_ = c.s.get(f"{W}/recycle").text
    check("deleting the report bins its subscriptions", c.s.get(base).status_code >= 400 and all(
        not c.s.get(f"{W}/pipelines/{i}").ok for i in subs), bin_[-300:])
    m = re.search(r'action="/w/[^"]+/recycle/(\d+)/restore"[^>]*><button[^>]*aria-label="Restore ' + re.escape(c.title) + '"', bin_)
    r = c.s.post(f"{W}/recycle/{m and m.group(1)}/restore", headers=O, timeout=300)
    check("restoring the report brings them back", sorted(ids()) == sorted(subs), text(r)[-300:])
    c.s.post(f"{base}/withdraw", headers=O)
    status, txt = run(subs[0])
    check(f"permission withdrawn: {status}", status == "failure" and "withdrew" in txt, txt[-800:])
    for i in subs:
        c.s.post(f"{base}/{i}/delete", headers=O)
    check("removed", ids() == [])


def viewer_subs(c: Ctx):
    """Viewers subscribe themselves: a workspace viewer gets a report by email, to their own address only, at
    most hourly; they remove their own subscription and nobody else's."""
    O = {"Origin": STUDIO}
    reports(c)
    W, base = f"{STUDIO}/w/{c.pid}", f"{STUDIO}/w/{c.pid}/report/{c.dash_id}/subscriptions"
    toast = lambda r: html.unescape(requests.utils.unquote(r.headers.get("HX-Trigger", "")) + re.sub(r"<[^>]+>", " ", r.text))   # noqa: E731
    uid2 = c.ensure_user(c.user2, False)
    member = f"oidc~{uid2}"
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)                # (signed in once: then Studio knows them by their address)
    r = c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    check("added as a viewer", r.ok, r.text[-300:])
    mine, theirs = f"{c.user2}@example.invalid", f"{c.user}@example.invalid"
    form = {"to": mine, "schedule": "0 7 * * 1", "format": "png"}
    ids = lambda: re.findall(r"/subscriptions/(\d+)/delete", s2.get(base).text)   # noqa: E731
    other = None
    try:
        page = ""
        for _ in range(20):                                 # (the new member: a moment before Studio knows)
            r = s2.get(base)
            page = html.unescape(re.sub(r"<script.*?</script>|<[^>]+>", " ", r.text, flags=re.S))
            if r.ok and ("Allow" in page or "Subscribe" in page):
                break
            time.sleep(3)
        check("a viewer sees the form", "Allow" in page or "Subscribe" in page, f"{r.status_code} " + " ".join(page.split())[:600])
        r = s2.post(f"{base}/allow", headers=O)
        check("...allows it through Keycloak", r.url == base and "Withdraw" in r.text, r.url)
        check("not to somebody else", "subscribe yourself only" in toast(s2.post(base, headers=O, data={**form, "to": theirs})))
        check("not every five minutes", "once an hour" in toast(s2.post(base, headers=O, data={**form, "schedule": "*/5 * * * *"})))
        r = s2.post(base, headers=O, data=form)
        m = re.search(r'href="([^"]+)"[^>]*>Authorize Superset', r.text)
        check("no permission of Superset's needed" if NATIVE else "first, Superset's permission to open reports as them", (m is None) == NATIVE, toast(r)[:300])
        if m:
            a_ = s2.get(html.unescape(m.group(1)), timeout=60)        # (signed in to Keycloak already: it comes straight back)
            check("...given", a_.ok, f"{a_.status_code} {a_.url[:200]}")
            r = s2.post(base, headers=O, data=form)
        got = ids()
        check("subscribed to their own address", len(got) == 1 and mine in html.unescape(s2.get(base).text), toast(r)[:300])
        mine_id = got[0]
        c.s.post(f"{base}/allow", headers=O)
        c.s.post(base, headers=O, data={**form, "to": theirs})
        other = [i for i in re.findall(r"/subscriptions/(\d+)/delete", c.s.get(base).text) if i != mine_id]
        check("a viewer can't remove somebody else's", "own subscriptions only" in toast(s2.post(f"{base}/{other[0]}/delete", headers=O)) if other else False, other)
        r = c.s.post(f"{W}/pipelines/{mine_id}/run", headers=O)
        st = ""
        for _ in range(60):
            t = c.s.get(r.url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(5)
        log_ = html.unescape(re.sub(r"<[^>]+>", " ", " ".join(re.findall(r'<pre class="runlog">(.*?)</pre>', t, re.S))))
        check(f"sent as the viewer sees it: {st}", st == "success" and "1 charts" in log_ and "1 test address(es) skipped" in log_, log_[-800:])
        s2.post(f"{base}/{mine_id}/delete", headers=O)
        check("they remove their own", mine_id not in ids(), "")
    finally:
        for i in re.findall(r"/subscriptions/(\d+)/delete", c.s.get(base).text):
            c.s.post(f"{base}/{i}/delete", headers=O)
        s2.post(f"{base}/withdraw", headers=O)
        c.s.post(f"{W}/members/remove", data={"member": member}, headers=O)

def table_maintenance(c: Ctx):
    """Compaction, expiry, cleaning and statistics on a real table; the lakehouse's retention."""
    O, L = {"Origin": STUDIO, "HX-Request": "true"}, f"{STUDIO}/w/{c.pid}/lh/{c.lh}"
    num = lambda q: int(re.search(r"~(\d+)~", html.unescape(c.sql(f"SELECT '~' || CAST(({q}) AS varchar) || '~' AS x"))).group(1))
    c.sql("DROP TABLE IF EXISTS bronze.many"); c.sql("CREATE TABLE bronze.many (id bigint, v varchar)")
    for k in range(10):
        c.sql(f"INSERT INTO bronze.many VALUES ({k}, 'v{k}')")
    c.sql("DELETE FROM bronze.many WHERE id = 3")
    files = num('SELECT count(*) FROM bronze."many$files"')
    check(f"many small files ({files})", files >= 9)
    tab = html.unescape(c.s.get(f"{L}/table/maintenance?schema=bronze&table=many", headers=O).text)
    check("the table's tab shows them", "Data files" in tab and "under 32 MB" in tab, tab[:400])

    def job(r):
        j = re.search(r'id="job-(\d+)"', r.text).group(1)
        for _ in range(90):
            t = c.s.get(f"{STUDIO}/jobs/{j}", headers=O).text
            if re.search(r'data-test="job" data-status="(?!running)', t):
                return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", t)))
            time.sleep(3)
        return "timeout"
    out = job(c.s.post(f"{L}/table/maintenance?schema=bronze&table=many", headers=O))
    check("maintained now", "success" in out and "compacted" in out and "statistics refreshed" in out, out)
    after = num('SELECT count(*) FROM bronze."many$files"')
    check(f"compacted to {after}, rows unchanged", after <= 2 and num("SELECT count(*) FROM bronze.many") == 9 and num("SELECT sum(id) FROM bronze.many") == 42)
    snaps = num('SELECT count(*) FROM bronze."many$snapshots"')
    check(f"recent history is kept ({snaps} snapshots)", snaps >= 11)
    code = f"""
import asyncio
from app import maintenance as m
async def go():
    tok = m.Token({c.pid!r})
    print("EXPIRED", m._expire(await tok.get(), {c.lh!r}, "bronze", "many", 0))
    print("AGAIN", m._expire(await tok.get(), {c.lh!r}, "bronze", "many", 0))
    r = await m.run({c.pid!r}, {c.lh!r})
    print("RUN", r["tables"] > 0, r["failed"])
asyncio.run(go())
"""
    out = remote("docker exec -i poldrix-studio-1 python -", stdin=code)
    out = getattr(out, "stdout", out)
    check("old snapshots expire, the current one stays", "EXPIRED" in out and "EXPIRED 0" not in out and "AGAIN 0" in out and "RUN True []" in out, str(out)[-600:])
    left = num('SELECT count(*) FROM bronze."many$snapshots"')
    check(f"{left} snapshot left, the table still reads", left <= 2 and num("SELECT count(*) FROM bronze.many") == 9)
    out = job(c.s.post(f"{L}/maintenance/run", headers=O))
    check("the whole lakehouse", "success" in out and "looked at" in out, out)
    t = html.unescape(c.s.post(f"{L}/maintenance", headers=O, data={"keep_days": "14"}).text)
    check("retention changed", 'value="14"' in t and "bronze.many" in t, t[:400])
    r = c.s.post(f"{L}/maintenance", headers=O, data={"keep_days": "0"})
    check("0 days refused", "1 to 30" in html.unescape(r.headers.get("HX-Trigger", "") + r.text))
    c.sql("DROP TABLE bronze.many")


def alert_events(c: Ctx):
    """Alert actions (email, pipeline, notebook; once or always) and events over HTTP with a stream key."""
    O, made = {"Origin": STUDIO}, []
    W = f"{STUDIO}/w/{c.pid}"

    def wait_run(url, limit=90):
        for _ in range(limit):
            t = c.s.get(url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(5)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", t))

    def run(i):
        r = c.s.post(f"{W}/pipelines/{i}/run", headers=O)
        check("run started", "/runs/" in r.url, text(r)[:300])
        return wait_run(r.url)

    def runs_of(i):
        return list(dict.fromkeys(re.findall(rf"/pipelines/{i}/runs/([0-9a-f-]{{36}})", c.s.get(f"{W}/pipelines/{i}").text.split("<h2>Runs</h2>")[-1])))
    h = c.studio_token(c.user)
    nbf = f"Act {c.run}.ipynb"
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
          "cells": [{"cell_type": "code", "metadata": {"tags": ["parameters"]}, "outputs": [], "execution_count": None, "source": "who = ''"},
                    {"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "print('from', who)"}]}
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{nbf}", headers=h, data=json.dumps(nb).encode())
    try:
        r = c.s.post(f"{W}/pipelines/save", headers=O, json={"name": f"target {c.run}", "schedule": "", "settings": {"parameters": [{"name": "product", "default": ""}]},
                     "steps": [{"kind": "set", "variable": "x", "value": "got {{ product }} by {{ trigger }}"}]})
        target = r.json()["url"].rsplit("/", 1)[1]
        made.append(target)
        c.sql("CREATE TABLE IF NOT EXISTS bronze.stock (item varchar, qty bigint)"); c.sql("DELETE FROM bronze.stock")
        c.sql("INSERT INTO bronze.stock VALUES ('pear', 3)")
        form = {"name": f"low {c.run}", "lakehouse": c.lh, "sql": "SELECT item, qty FROM bronze.stock WHERE qty < 10", "mode": "change", "schedule": "",
                "email": f"{c.user}@example.invalid", "pipeline": target, "pipeline_params": "product = {{ row.item }}-{{ count }}",
                "notebook": nbf, "notebook_params": "who = {{ alert }}"}
        for bad, msg in (({"email": "x@else.org"}, "Only members"), ({"pipeline_params": "nope = 1"}, "Unknown parameter"),
                         ({"email": "", "pipeline": "", "notebook": ""}, "something to do")):
            t = html.unescape(c.s.post(f"{W}/alerts", headers=O, data={**form, **bad}).text)
            check(f"alert refused: {msg}", msg in t, t[-400:])
        r = c.s.post(f"{W}/alerts", headers=O, data=form)
        check("alert with actions created", "/pipelines/" in r.url, text(r)[:400])
        al = r.url.rsplit("/", 1)[1]
        made.append(al)
        status, txt = run(al)
        check(f"it fired: {status}", status == "success" and "FIRED" in txt and "1 test address(es) skipped" in txt, txt[-1800:])
        rs = runs_of(target)
        check("the pipeline was started", len(rs) == 1, str(rs))
        status, txt = wait_run(f"{W}/pipelines/{target}/runs/{rs[0]}")
        check(f"with the first row's value: {status}", status == "success" and "got pear-1 by alert" in txt, txt[-800:])
        nbp = re.search(r"notebook: Run: [^:]+: run ([0-9a-f]{8})", html.unescape(re.sub(r"<[^>]+>", " ", c.s.get(f"{W}/pipelines/{al}").text)))
        check("the notebook was started", bool(nbp))
        _, txt = run(al)
        check("still low: it doesn't act again", "not acting" in txt and len(runs_of(target)) == 1, txt[-800:])
        c.sql("UPDATE bronze.stock SET qty = 50 WHERE item = 'pear'")
        _, txt = run(al)
        check("over", "condition not met" in txt)
        c.sql("UPDATE bronze.stock SET qty = 1 WHERE item = 'pear'")
        _, txt = run(al)
        check("low again: it acts again", "FIRED" in txt and len(runs_of(target)) == 2, txt[-800:])
        page_ = c.s.get(f"{W}/alerts/{al}/edit").text
        check("the edit form has it all", all(x in html.unescape(page_) for x in ("product = {{ row.item }}-{{ count }}", "who = {{ alert }}", "@example.invalid", "qty < 10")))
        r = c.s.post(f"{W}/alerts/{al}", headers=O, data={**form, "mode": "", "notebook": "", "email": ""})
        check("alert changed", r.url.endswith(f"/pipelines/{al}"), r.url)
        run(al); run(al)
        check("at every check now", len(runs_of(target)) == 4, str(len(runs_of(target))))
        # events over HTTP
        stream = f"http-{c.run}"
        r = c.s.post(f"{W}/realtime/topics", headers=O, data={"name": stream, "partitions": "1"})
        check("eventstream created", r.url.endswith(stream), text(r)[:300])
        r = c.s.post(f"{W}/eventstreams/{stream}/keys", headers=O, data={"label": "test"})
        key = re.search(r"poldrix_evt_[a-z0-9]{10}_[A-Za-z0-9_-]{40,60}", r.text).group(0)
        check("the key is shown once", key not in c.s.get(f"{W}/eventstreams/{stream}").text)
        U, B = f"{STUDIO}/api/v1/events", {"Authorization": f"Bearer {key}"}
        post = lambda url=U, hd=B, **kw: requests.post(url, headers=hd, timeout=30, **kw)
        oks = [post(json={"id": 1, "v": "one"}), post(json=[{"id": 2}, {"id": 3}]), post(hd={**B, "Content-Type": "application/x-ndjson"}, data='{"id": 4}\n{"id": 5}\n'),
               post(hd={"X-Api-Key": key}, json={"id": 6}), requests.post(U, auth=("x", key), json={"id": 7}, timeout=30), post(f"{U}/{key}", {}, json={"id": 8})]
        check("events accepted", [x.status_code for x in oks] == [202] * 6 and sum(x.json()["accepted"] for x in oks) == 8, str([(x.status_code, x.text[:80]) for x in oks]))
        peek = html.unescape(c.s.get(f"{W}/realtime/peek", params={"topic": f"ws.{c.pid.replace('-', '')[-12:]}.{stream}"}).text)
        check("they're in the stream", all(f'"id":{n}' in peek.replace(" ", "") for n in range(1, 9)), peek[:500])
        codes = [post(hd={}, json={"id": 9}).status_code, post(hd={"Authorization": "Bearer poldrix_evt_aaaaaaaaaa_" + "x" * 43}, json={}).status_code,
                 post(data="nope").status_code, post(json=[1]).status_code, post(data=b"x" * (1024 * 1024 + 10)).status_code]
        check("refused: no key, wrong key, not JSON, not objects, too large", codes == [401, 401, 400, 400, 413], str(codes))
        check("the key opens nothing else", requests.get(f"{STUDIO}/api/v1/workspaces", headers=B, timeout=30).status_code == 401)
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(20) as ex:
            burst = list(ex.map(lambda _: post(data="{}").status_code, range(160)))
        check("too fast: 429", 429 in burst and set(burst) <= {202, 429}, str(sorted(set(burst))))
        kid = key.split("_")[2]
        c.s.post(f"{W}/eventstreams/{stream}/keys/{kid}/revoke", headers=O)
        check("revoked", post(json={"id": 10}).status_code == 401)
        c.s.post(f"{W}/items/delete", headers=O, data={"ref": f"eventstream:{stream}"})
    finally:
        for i in made:
            c.s.post(f"{W}/pipelines/{i}/delete", headers=O)
        requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{nbf}", headers=h)


def pipeline_triggers(c: Ctx):
    """After another pipeline, files arriving (batch -> For each -> Copy from Files), rerun from the
    failed step, Refresh and Email steps, several schedules."""
    O, made = {"Origin": STUDIO}, []

    def save(name, steps, settings=None, ident="", ok=True):
        st = settings or {}
        r = c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/save" + (f"?id={ident}" if ident else ""), headers=O, json={
            "name": f"{name} {c.run}", "schedule": (st.get("schedules") or [{"cron": ""}])[0]["cron"], "steps": steps, "settings": st})
        check(f"pipeline {name!r} {'saved' if ok else 'refused'}", (r.status_code == 200) == ok, r.text[:300])
        if not ok:
            return r.text
        i = r.json()["url"].rsplit("/", 1)[1]
        if i not in made:
            made.append(i)
        return i

    def wait_run(url, limit=90):
        for _ in range(limit):
            t = c.s.get(url).text
            st = run_status(t)
            if st in ("success", "failure", "canceled"):
                break
            time.sleep(5)
        return st, html.unescape(re.sub(r"<[^>]+>", " ", t))

    def run(i, path="run"):
        r = c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{i}/{path}", headers=O)
        check("run started", "/runs/" in r.url and r.status_code == 200, text(r)[:300])
        return r.url, *wait_run(r.url)

    def runs_of(i):
        return list(dict.fromkeys(re.findall(rf"/pipelines/{i}/runs/([0-9a-f-]{{36}})", c.s.get(f"{STUDIO}/w/{c.pid}/pipelines/{i}").text)))

    def started_by_trigger(i, n=1, secs=180):
        end = time.time() + secs
        while time.time() < end and len(runs_of(i)) < n:
            time.sleep(5)
        return runs_of(i)

    def upload(path, name, data):
        r = c.s.post(f"{STUDIO}/w/{c.pid}/lh/{c.lh}/files/upload", headers=O, data={"path": path}, files={"files": (name, data.encode())})
        check(f"uploaded {path}/{name}", r.status_code == 200, text(r)[:200])
    setv = lambda v, **k: {"kind": "set", "variable": "x", "value": v, **k}
    try:
        # after another pipeline
        first = save("first", [setv("1")])
        after = save("after", [setv("by {{ trigger }}")], {"triggers": [{"kind": "pipeline", "pipeline": int(first), "on": "success"}]})
        on_fail = save("on fail", [setv("f")], {"triggers": [{"kind": "pipeline", "pipeline": int(first), "on": "failure"}]})
        check("a circle is refused", "circle" in save("first", [setv("1")], {"triggers": [{"kind": "pipeline", "pipeline": int(after)}]}, first, ok=False))
        _, status, _ = run(first)
        check(f"first: {status}", status == "success")
        rs = started_by_trigger(after)
        check("it started the one after it", len(rs) == 1, str(rs))
        status, txt = wait_run(f"{STUDIO}/w/{c.pid}/pipelines/{after}/runs/{rs[0]}")
        check(f"the started run: {status}", status == "success" and "by pipeline" in txt, txt[-800:])
        check("the failure trigger didn't fire", runs_of(on_fail) == [])
        # files arriving: one batch, loaded by a For each over Copy from Files
        upload("drop", "old.csv", "id,item\n700,old\n")
        each = [{"kind": "foreach", "items": "trigger_files", "inner": json.dumps([{"kind": "copy", "name": "load", "lakehouse": c.lh,
                 "source_url": "{{ item }}", "target": "bronze.dropped", "mode": "upsert", "keys": "id"}])}]
        ft = {"kind": "file", "lakehouse": c.lh, "folder": "drop", "pattern": "*.csv", "runs": "batch", "quiet": 10}
        batch = save("files", each, {"triggers": [ft]})
        single = save("per file", [setv("got {{ trigger_file }}")], {"triggers": [{**ft, "runs": "each"}]})
        upload("drop", "a.csv", "id,item\n701,a\n")
        upload("drop", "b.csv", "id,item\n702,f\n")
        upload("drop", "c.txt", "nothing")
        rs = started_by_trigger(batch)
        check("one run for the batch", len(rs) == 1, str(rs))
        status, txt = wait_run(f"{STUDIO}/w/{c.pid}/pipelines/{batch}/runs/{rs[0]}")
        out = html.unescape(c.sql("SELECT '~' || CAST(id AS varchar) || item || '~' AS x FROM bronze.dropped ORDER BY id"))
        check(f"the batch was loaded: {status}", status == "success" and "~701a~" in out and "~702f~" in out and "700" not in out, out[:300] + txt[-1200:])
        rs1 = started_by_trigger(single, 2)
        check("one run per file", len(rs1) == 2, str(rs1))
        time.sleep(45)
        check("seen files don't start another", len(runs_of(batch)) == 1 and len(runs_of(single)) == 2)
        # rerun from the failed step, with the step fixed; a changed kept step is refused
        look = {"kind": "lookup", "name": "n", "lakehouse": c.lh, "sql": "SELECT count(*) AS c FROM bronze.dropped"}
        insert = {"kind": "sql", "name": "ins", "lakehouse": c.lh, "sql": "INSERT INTO bronze.dropped VALUES (800, 'once')"}
        keep = setv("{{ steps.n.value }}", name="v")
        steps = lambda last: [look, insert, keep, {"kind": "sql", "name": "last", "lakehouse": c.lh, "sql": last},
                              setv("{{ vars.x }} of {{ steps.n.value }}", name="end")]
        broken = save("resume", steps("SELECT nope FROM bronze.dropped"))
        url, status, _ = run(broken)
        check(f"breaks at its fourth step: {status}", status == "failure")
        save("resume", steps("SELECT 1"), None, broken)
        url2, status, txt = run(broken, url.split(f"/{broken}/", 1)[1] + "/resume")
        check(f"continues with the fixed step: {status}", status == "success" and "kept from run" in txt and "x = '2 of 2'" in txt, txt[-2500:])
        n = html.unescape(c.sql("SELECT '~' || CAST(count(*) AS varchar) || '~' AS x FROM bronze.dropped WHERE id = 800"))
        check("the insert before it didn't run twice", "~1~" in n, n[:200])
        save("resume", [{**look, "sql": "SELECT 5 AS c"}] + steps("SELECT 1")[1:], None, broken)
        r = c.s.post(url + "/resume", headers=O)
        check("refused after a kept step changed", r.url == url and "changed" in html.unescape(r.text), r.url)
        # refresh and email steps
        c.sql("CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS bronze.drop_v AS SELECT count(*) AS c FROM bronze.dropped")
        me = f"{c.user}@example.invalid"
        extra = save("mail", [{"kind": "refresh", "lakehouse": c.lh}, {"kind": "email", "name": "m", "to": me, "subject": "n {{ run_date }}", "body": "b"},
                              setv("sent {{ steps.m.sent }}")], {"schedules": [{"cron": "0 6 * * *"}, {"cron": "0 9 * * 1", "tz": "Asia/Tokyo", "start": "2030-01-01"}]})
        _, status, txt = run(extra)
        check(f"refresh and email steps: {status}", status == "success" and "1 test address(es) skipped" in txt and "drop_v" in txt, txt[-1800:])
        page_ = html.unescape(c.s.get(f"{STUDIO}/w/{c.pid}/pipelines/{extra}").text)
        check("both schedules shown", "Asia/Tokyo" in page_ and "Every day at 06:00" in page_)
        check("only members can be mailed", "Only members" in save("mail2", [{"kind": "email", "to": "x@else.org", "subject": "s"}], ok=False))
        c.sql("DROP MATERIALIZED LAKE VIEW IF EXISTS bronze.drop_v")
    finally:
        for i in made:
            c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{i}/delete", headers=O)


def pipeline_extras(c: Ctx):
    import secrets as _s
    topic = f"poldrix-e2e-{_s.token_hex(8)}"
    O = {"Origin": STUDIO}

    def save(name, steps, settings):
        r = c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/save", json={"name": name, "schedule": "", "steps": steps,
                                                                "settings": settings}, headers=O)
        check(f"pipeline {name!r} saved", r.status_code == 200, r.text[:300])
        return r.json()["url"].rsplit("/", 1)[1]

    def run(pl_id, values=None, limit=90):
        r = c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{pl_id}/run", data={f"p.{k}": v for k, v in (values or {}).items()}, headers=O)
        m = re.search(r"/runs/([0-9a-f-]+)$", r.url)
        check("run started", bool(m), text(r)[:300])
        txt, status = "", ""
        for _ in range(limit):
            txt = c.s.get(r.url).text
            status = run_status(txt)
            if status in ("success", "failure", "canceled"):
                break
            time.sleep(5)
        return status, html.unescape(re.sub(r"<[^>]+>", " ", txt))

    def ntfy(title_part, wait=150):
        end = time.time() + wait
        while time.time() < end:
            r = requests.get(f"https://ntfy.sh/{topic}/json", params={"poll": "1", "since": "10m"}, timeout=20)
            for line in r.text.splitlines():
                if title_part in (json.loads(line).get("title") or ""):
                    return json.loads(line)
            time.sleep(10)
        return None

    settings = {"parameters": [{"name": "region", "default": "EU"}],
                "notify": {"url": f"https://ntfy.sh/{topic}", "on": "always"}}
    ok_id = save(f"web {c.run}", [{"kind": "web", "method": "GET",
                                   "source_url": "https://httpbin.org/anything?r={{ region }}&d={{ run_date }}"}], settings)
    bad_id = save(f"retry {c.run}", [{"kind": "web", "method": "GET", "source_url": "https://httpbin.org/status/503",
                                      "retries": "1", "retry_wait": "2"}], settings)
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
          "cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None, "source": "import time\ntime.sleep(150)"}]}
    sleeper = f"Sleep {c.run}.ipynb"
    h = c.studio_token(c.user)
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{sleeper}", headers=h, data=json.dumps(nb).encode())
    slow_id = save(f"timeout {c.run}", [{"kind": "notebook", "notebook": sleeper, "timeout": "1"}], {})
    try:
        status, txt = run(ok_id, {"region": "US"})
        check(f"Web step with a parameter: {status}", status == "success", txt[-800:])
        check("the run used the run's value", '"r": "US"' in txt and "parameters: {\"region\": \"US\"}" in txt.replace("&quot;", '"'), txt[-1500:])
        check("success notification arrived (ntfy)", ntfy("succeeded") is not None)
        status, txt = run(bad_id)
        check(f"failing Web step: {status}", status == "failure")
        check("retried once before failing", "try 1 of 2 failed" in txt and "503" in txt, txt[-1200:])
        n = ntfy("failed")
        check("failure notification arrived, with the error", n is not None and "503" in (n.get("message") or ""), str(n)[:300])
        status, txt = run(slow_id, limit=60)
        check(f"notebook past its 1-minute timeout fails: {status}", status == "failure" and "took longer than 1 min" in txt, txt[-1200:])
        # Lookup -> Set variable -> Web, with a secret connection bound to httpbin.org
        secret = f"s3cr3t-{_s.token_hex(6)}"
        r = c.s.post(f"{STUDIO}/w/{c.pid}/connections", data={"name": f"key-{c.run}", "kind": "secret", "host": "httpbin.org",
                                                             "password": secret}, headers=O)
        check("secret connection saved", r.status_code == 200, text(r)[:200])
        chain_id = save(f"chain {c.run}", [
            {"kind": "lookup", "name": "n", "lakehouse": c.lh, "sql": "SELECT count(*) AS n, max(id) AS top FROM bronze.orders"},
            {"kind": "set", "variable": "label", "value": "orders-{{ steps.n.value }}-{{ region }}"},
            {"kind": "web", "name": "call", "method": "POST", "source_url": "https://httpbin.org/anything/{{ vars.label }}",
             "headers": '{"X-Api-Key": "{{ secret(\'key-%s\') }}"}' % c.run, "body": '{"top": {{ steps.n.row.top }}}'},
            {"kind": "sql", "lakehouse": c.lh, "sql": "SELECT {{ steps.call.status }} AS s, {{ steps.call.json.json.top }} AS top"}], settings)
        status, txt = run(chain_id, {"region": "NL"})
        check(f"Lookup -> Set -> Web -> SQL with outputs: {status}", status == "success", txt[-1500:])
        check("the variable and the outputs were filled in", "label = 'orders-" in txt and "-NL'" in txt and "SELECT 200 AS s" in txt, txt[-1500:])
        check("the secret never shows in the run log", secret not in txt)
        leak_id = save(f"leak {c.run}", [{"kind": "web", "method": "GET", "source_url": "https://example.com/",
                                          "headers": '{"X-Api-Key": "{{ secret(\'key-%s\') }}"}' % c.run}], {})
        status, txt = run(leak_id)
        check("a secret isn't sent to another host", status == "failure" and "may only be sent to https://httpbin.org" in txt, txt[-800:])
        # branches: Lookup -> If; true: a failing Web step, caught on failure; false: Fail (skipped)
        branch_id = save(f"branch {c.run}", [
            {"kind": "lookup", "name": "n", "lakehouse": c.lh, "sql": "SELECT count(*) FROM bronze.orders"},
            {"kind": "if", "name": "any", "condition": "steps.n.value > 0"},
            {"kind": "web", "name": "call", "method": "GET", "source_url": "https://httpbin.org/status/500",
             "after": json.dumps([{"step": "any", "on": "true"}])},
            {"kind": "set", "name": "caught", "variable": "outcome", "value": "caught: {{ steps.call.error }}",
             "after": json.dumps([{"step": "call", "on": "failure"}])},
            {"kind": "fail", "name": "empty", "value": "no orders", "after": json.dumps([{"step": "any", "on": "false"}])}], {})
        status, txt = run(branch_id)
        check(f"branching run with a handled failure succeeds: {status}", status == "success", txt[-1500:])
        check("true branch ran, its failure was caught, the false branch was skipped",
              "→ true" in txt and "step 3/5 (web): state failed" in txt and "outcome = 'caught:" in txt
              and "step 5/5 (fail): state skipped" in txt and "handled by later steps" in txt, txt[-2000:])
        page = c.s.get(f"{STUDIO}/w/{c.pid}/pipelines/{branch_id}").text
        check("pipeline page draws the graph (columns, dependencies)", 'class="pl-canvas pl-graph"' in page and 'data-after=' in page)
        unhandled_id = save(f"unhandled {c.run}", [
            {"kind": "web", "name": "call", "method": "GET", "source_url": "https://httpbin.org/status/500"},
            {"kind": "wait", "name": "after_ok", "value": "1"}], {})
        status, txt = run(unhandled_id)
        check(f"an unhandled failure fails the run: {status}", status == "failure" and "step 2/2 (wait): state skipped" in txt, txt[-1200:])
        # For each: a Lookup's rows through a Web call and an insert; a failing item (stop / continue); its time limit
        web_in = {"kind": "web", "name": "call", "method": "GET", "source_url": "https://httpbin.org/anything/{{ item.n }}?i={{ index }}"}
        each_id = save(f"each {c.run}", [
            {"kind": "lookup", "name": "list", "lakehouse": c.lh, "sql": "SELECT n FROM (VALUES 901, 902, 903) t(n)", "mode": "all"},
            {"kind": "foreach", "name": "each", "items": "steps.list.rows", "inner": json.dumps([web_in,
                {"kind": "sql", "name": "ins", "lakehouse": c.lh, "sql": "INSERT INTO bronze.orders VALUES ({{ item.n }}, 'each-{{ index }}-{{ steps.call.status }}')"}])},
            {"kind": "set", "variable": "done", "value": "{{ steps.each.count }} items, last status {{ steps.each.results[2].item.n }}"}], {})
        status, txt = run(each_id)
        check(f"For each over a Lookup's rows: {status}", status == "success" and "done = '3 items, last status 903'" in txt, txt[-2000:])
        out = c.sql("SELECT item FROM bronze.orders WHERE id IN (901, 902, 903) ORDER BY id")
        check("every item ran its inner steps", all(f"each-{k}-200" in out for k in (1, 2, 3)), out[:400])
        boom = {"kind": "web", "name": "call", "method": "GET", "source_url": "https://httpbin.org/status/{{ item }}"}
        cont_id = save(f"continue {c.run}", [{"kind": "foreach", "name": "each", "items": "[200, 500, 201]", "on_error": "continue", "inner": json.dumps([boom])}], {})
        status, txt = run(cont_id)
        check(f"continue: the other items ran, then the step failed: {status}", status == "failure" and "item 3/3" in txt and "1 of 3 items failed" in txt, txt[-1500:])
        stop_id = save(f"stop {c.run}", [{"kind": "foreach", "name": "each", "items": "[200, 500, 201]", "inner": json.dumps([boom])}], {})
        status, txt = run(stop_id)
        check(f"stop: the first failing item ended it: {status}", status == "failure" and "item 2/3" in txt and "item 3/3" not in txt, txt[-1500:])
        limit_id = save(f"limit {c.run}", [{"kind": "foreach", "name": "each", "items": "[1, 2]", "on_error": "continue", "timeout": "1",
                                            "inner": json.dumps([{"kind": "wait", "name": "w", "value": "200", "retries": "3", "timeout": "30"}])}], {})
        status, txt = run(limit_id)
        check(f"the For each's time limit holds around its inner steps: {status}", status == "failure" and "took longer than 1 min" in txt and "item 2/2" not in txt, txt[-1500:])
        # a failure whose handler is skipped isn't handled
        lost_id = save(f"lost {c.run}", [
            {"kind": "fail", "name": "boom", "value": "broken"},
            {"kind": "if", "name": "no", "condition": "1 > 2", "after": "[]"},
            {"kind": "set", "variable": "x", "value": "1", "after": json.dumps([{"step": "boom", "on": "failure"}, {"step": "no", "on": "true"}])}], {})
        status, txt = run(lost_id)
        check(f"a failure whose handler was skipped fails the run: {status}", status == "failure" and "broken" in txt, txt[-1000:])
        for x in (each_id, cont_id, stop_id, limit_id, lost_id):
            c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{x}/delete", headers=O)
        # Copy, upsert: create, then update / insert / leave alone; refusals leave the table untouched
        import base64
        csv = lambda t: "https://httpbin.org/base64/" + base64.urlsafe_b64encode(t.encode()).decode()
        up = lambda t, **kw: {"kind": "copy", "lakehouse": c.lh, "source_url": csv(t), "target": "bronze.upserts", "mode": "upsert", "keys": "Order ID", **kw}
        rows = lambda: re.findall(r"~(\d+:[a-z]+:[\d.]+)~", html.unescape(c.sql(
            "SELECT '~' || CAST(order_id AS varchar) || ':' || item || ':' || CAST(amount AS varchar) || '~' AS x FROM bronze.upserts ORDER BY order_id")))
        ups = []

        def upsert(label, steps):
            ups.append(save(f"upsert {label} {c.run}", steps, {}))
            return run(ups[-1])
        status, txt = upsert("new", [up("Order ID,item,amount\n1,a,10\n2,b,20\n3,c,30\n", name="load"),
                                     {"kind": "set", "variable": "v", "value": "{{ steps.load.rows }} read"}])
        check(f"upsert creates the table: {status}", status == "success" and rows() == ["1:a:10", "2:b:20", "3:c:30"] and "v = '3 read'" in txt, str(rows()) + txt[-1500:])
        status, txt = upsert("again", [up("Order ID,item,amount\n2,b,20\n3,cc,30\n4,d,40\n")])
        check(f"upsert updates, inserts and leaves the rest: {status}", status == "success" and rows() == ["1:a:10", "2:b:20", "3:cc:30", "4:d:40"]
              and "2 changed or new, 1 already up to date" in txt, str(rows()) + txt[-1500:])
        before = rows()
        for label, data, kw, msg in (("dup", "Order ID,item,amount\n1,x,1\n1,y,2\n", {}, "isn't unique"),
                                     ("null", "Order ID,item,amount\n,x,1\n9,y,2\n", {}, "empty key"),
                                     ("column", "Order ID,item,amount,extra\n1,x,1,z\n", {}, "has no column extra"),
                                     ("key", "Order ID,item,amount\n1,x,1\n", {"keys": "nope"}, "no key column nope"),
                                     ("fraction", "Order ID,item,amount\n1,x,1.5\n", {}, "losing precision")):
            status, txt = upsert(label, [up(data, **kw)])
            check(f"upsert refused ({label}), table untouched: {status}", status == "failure" and msg in txt and rows() == before, str(rows()) + txt[-1200:])
        status, txt = upsert("each", [{"kind": "foreach", "name": "each", "items": json.dumps([csv("Order ID,item,amount\n5,e,50\n").rsplit("/", 1)[1], csv("Order ID,item,amount\n6,f,60\n").rsplit("/", 1)[1]]),
                                       "inner": json.dumps([up("", source_url="https://httpbin.org/base64/{{ item }}", name="load")])}])
        check(f"upsert inside a For each: {status}", status == "success" and rows()[-2:] == ["5:e:50", "6:f:60"], str(rows()) + txt[-1500:])
        zips = lambda t: {**up(t), "target": "bronze.zips", "keys": "id"}
        status, txt = upsert("text", [zips("id,zip,note\n1,AB12,x\n"), zips("id,zip,note\n2,01234,\"a, f\"\n")])
        out = html.unescape(c.sql("SELECT '~' || zip || '|' || note || '~' AS x FROM bronze.zips WHERE id = 2"))
        check(f"text columns keep the CSV's text (01234): {status}", status == "success" and "~01234|a, f~" in out, out[:300] + txt[-1200:])
        fresh = {"kind": "copy", "lakehouse": c.lh, "source_url": csv("id,zip,n\n1,01234,10\n2,99999,20\n"), "target": "bronze.padded", "mode": "overwrite"}
        for k in (1, 2):                              # made, then replaced
            status, txt = upsert(f"padded{k}", [fresh])
            out = html.unescape(c.sql("SELECT '~' || zip || '|' || CAST(n + 1 AS varchar) || '~' AS x FROM bronze.padded WHERE id = 1"))
            check(f"leading zeros stay in a new table ({k}): {status}", status == "success" and "~01234|11~" in out, out[:300] + txt[-900:])
        c.sql("CREATE TABLE bronze.padnum (id bigint, zip bigint, n bigint)")
        status, txt = upsert("padnum", [{**fresh, "target": "bronze.padnum"}])
        check(f"an existing number column stays one, with a warning: {status}", status == "success" and "leading zeros are lost in zip" in txt, txt[-900:])
        c.sql("DROP TABLE bronze.padnum"); c.sql("DROP TABLE bronze.padded")
        status, txt = upsert("padread", [{**fresh, "target": "bronze.padread", "leading_zeros": "number"}])
        out = html.unescape(c.sql("SELECT '~' || CAST(zip + 1 AS varchar) || '~' AS x FROM bronze.padread WHERE id = 1"))
        check(f"leading zeros read as numbers when asked: {status}", status == "success" and "~1235~" in out and "read as numbers" in txt, out[:300] + txt[-900:])
        c.sql("DROP TABLE bronze.padread")
        left = c.sql("SELECT '~' || CAST(count(*) AS varchar) || '~' AS x FROM information_schema.tables WHERE table_schema = 'bronze' AND table_name LIKE '\\_upsert%' ESCAPE '\\'")
        check("no temporary tables left", "~0~" in html.unescape(left), left[:400])
        for x in ups:
            c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{x}/delete", headers=O)
    finally:
        for i in [x for x in (locals().get("chain_id"), locals().get("leak_id"), locals().get("branch_id"),
                              locals().get("unhandled_id")) if x]:
            c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{i}/delete", headers=O)
        c.s.post(f"{STUDIO}/w/{c.pid}/connections/key-{c.run}/delete", headers=O)
        for i in (ok_id, bad_id, slow_id):
            c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{i}/delete", headers=O)
        requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{sleeper}", headers=h)


# ── pipelines ───────────────────────────────────────────────────────────
def pipelines(c: Ctx):
    page = c.s.get(f"{STUDIO}/w/{c.pid}/settings").text
    check("pipelines enabled (workspace identity)", "Create workspace identity" not in page and "ws-" in page)
    step = f"Load step {c.run}.ipynb"
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": {
        "kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
        "cells": [{"cell_type": "code", "metadata": {}, "outputs": [], "execution_count": None,
                   "source": f"import poldrix\nlh = poldrix.lakehouse('{c.lh}')\n"
                             "print('AS', lh.sql('SELECT current_user u').u[0])\n"
                             "lh.sql(\"INSERT INTO bronze.orders VALUES (10, 'from-pipeline')\")"}]}
    h = c.studio_token(c.user)
    r = requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{step}", headers=h, data=json.dumps(nb).encode())
    check("pipeline notebook saved to the workspace", r.status_code == 200, r.text[:200])
    r = c.s.post(f"{STUDIO}/w/{c.pid}/pipelines", data=[
        ("name", f"nightly {c.run}"), ("schedule", ""),
        ("kind", "notebook"), ("notebook", step), ("lakehouse", c.lh), ("sql", ""),
        ("kind", "sql"), ("notebook", ""), ("lakehouse", c.lh),
        ("sql", "INSERT INTO bronze.orders VALUES (11, 'sql-step')"),
        ("kind", ""), ("notebook", ""), ("lakehouse", c.lh), ("sql", "")])
    m = re.search(r"/pipelines/(\d+)$", r.url)
    check("pipeline created (notebook + SQL step)", bool(m), r.url)
    pl_id = m.group(1)
    try:
        r = c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{pl_id}/run")
        m = re.search(r"/runs/([0-9a-f-]+)$", r.url)
        check("Run now -> a run", bool(m), text(r))
        status, txt = "", ""
        for _ in range(120):
            txt = c.s.get(r.url).text
            status = run_status(txt)
            if status in ("success", "failure", "canceled"):
                break
            time.sleep(5)
        check(f"pipeline run finished: {status}", status == "success", re.sub(r"<[^>]+>", " ", txt)[-1200:])
        check("run executed as the workspace identity", "running as workspace identity ws-" in txt)
        out = c.sql("SELECT item FROM bronze.orders WHERE id IN (10, 11) ORDER BY id")
        check("both steps wrote to the lakehouse", "from-pipeline" in out and "sql-step" in out, out[:300])
        o = re.search(r'href="([^"]+/outputs/[^"]+)"', txt)
        check("executed notebook stored with the run", bool(o))
        rendered = c.s.get(f"{STUDIO}{html.unescape(o.group(1))}").text
        check("output renders", "AS " in rendered, rendered[:200])
    finally:
        if c.dev:
            c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{pl_id}/delete")
            requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{step}", headers=h)


# ── real-time ───────────────────────────────────────────────────────────
def realtime(c: Ctx):
    if os.environ.get("POLDRIX_DRILL_IP"):     # (a drill copy: tests/drill/sitecustomize.py)
        print("- realtime: not checked in a drill. The Kafka client (librdkafka) resolves names itself, past the redirect to "
              "the drill copy, so it would reach production's Kafka instead", flush=True)
        return
    r = c.s.get(f"{STUDIO}/w/{c.pid}/eventhouse")
    check("real-time enabled (eventhouse page)", r.status_code == 200 and "Eventhouse" in r.text, text(r))
    # same names every run: drop what a previous dev run left, then rebuild
    for q in ("DROP SINK IF EXISTS orders_stream_to_rt_orders", "DROP MATERIALIZED VIEW IF EXISTS item_counts",
              "DROP TABLE IF EXISTS orders_stream"):
        c.rsql(q)
    c.sql("DROP TABLE IF EXISTS rt.orders")
    c.s.post(f"{STUDIO}/w/{c.pid}/realtime/topics", data={"name": "orders", "partitions": "1"})
    txt = html.unescape(c.s.get(f"{STUDIO}/w/{c.pid}/eventstreams/orders").text)
    topic = re.search(r"apps send to <code>(ws\.[0-9a-f]{12}\.orders)</code>", txt)
    check("eventstream page for the topic", bool(topic), txt[-300:])
    prefix = topic.group(1)[:-len("orders")]
    check("the workspace's own Kafka password isn't shown", "data-secret" not in txt and "kpw" not in txt)
    O = {"Origin": STUDIO}
    def kafka_key(label, scope="stream"):
        t = html.unescape(c.s.post(f"{STUDIO}/w/{c.pid}/eventstreams/orders/kafkakeys", headers=O, data={"label": label, "scope": scope}).text)
        u, p = re.search(r'id="kafka-user">([^<]+)<', t), re.search(r'id="kafka-pass">([^<]+)<', t)
        check(f"a Kafka key ({label}), its password shown once", u and p and 'id="kafka-pass"' not in c.s.get(f"{STUDIO}/w/{c.pid}/eventstreams/orders").text, t[-500:])
        return u[1], p[1]
    kuser, kpass = kafka_key(f"app {c.run}")
    from confluent_kafka import Producer, Consumer
    from confluent_kafka.admin import AdminClient, NewTopic
    conf = {"bootstrap.servers": f"kafka.{D}:9093", "security.protocol": "SASL_SSL",
            "sasl.mechanism": "SCRAM-SHA-256", "sasl.username": kuser, "sasl.password": kpass}
    prod = Producer(conf)
    for i, item in enumerate(["apple", "pear", "apple", "plum"], start=100):
        prod.produce(f"{prefix}orders", json.dumps({"id": i, "item": item}).encode())
    check("external producer over TLS + SCRAM (kafka.<domain>:9093)", prod.flush(30) == 0)
    errs = []
    p2 = Producer({**conf, "error_cb": lambda e: errs.append(e)})
    p2.produce("ws.someoneelse.orders", b"x", on_delivery=lambda e, m: errs.append(e))
    p2.flush(15)
    check("producing outside the workspace prefix is refused", any(e is not None for e in errs), str(errs)[:200])
    # a key reads and writes, nothing more
    cons = Consumer({**conf, "group.id": f"{prefix}e2e-{c.run}", "auto.offset.reset": "earliest"})
    cons.subscribe([f"{prefix}orders"])
    got, end = [], time.time() + 40
    while len(got) < 4 and time.time() < end:
        m = cons.poll(2)
        if m is not None and not m.error():
            got.append(m.value())
    cons.close()
    check(f"...and reads, with a consumer group of the workspace ({len(got)})", len(got) >= 4)
    adm = AdminClient(conf)
    try:
        adm.create_topics([NewTopic(f"{prefix}made-by-app", 1, 1)])[f"{prefix}made-by-app"].result(30)
        made = True
    except Exception:
        made = False
    check("a Kafka key can't make topics (Studio does)", not made)
    try:
        adm.delete_topics([f"{prefix}orders"])[f"{prefix}orders"].result(30)
        deleted = True
    except Exception:
        deleted = False
    check("...nor delete them", not deleted and f"{prefix}orders" in AdminClient(conf).list_topics(timeout=20).topics)
    c.s.post(f"{STUDIO}/w/{c.pid}/realtime/topics", headers=O, data={"name": "other", "partitions": "1"})
    errs = []
    p3 = Producer({**conf, "error_cb": lambda e: errs.append(e)})
    p3.produce(f"{prefix}other", b"x", on_delivery=lambda e, m: errs.append(e))
    p3.flush(15)
    check("a key for one eventstream can't send to another", any(e is not None for e in errs), str(errs)[:200])
    wuser, wpass = kafka_key(f"etl {c.run}", "all")
    p4 = Producer({**conf, "sasl.username": wuser, "sasl.password": wpass})
    p4.produce(f"{prefix}other", b"{}")
    check("...one for all of them can", p4.flush(30) == 0)
    page = c.s.get(f"{STUDIO}/w/{c.pid}/eventstreams/orders").text
    kid = re.search(r'/kafkakeys/(\w+)/revoke" data-confirm="Revoke etl', page)
    c.s.post(f"{STUDIO}/w/{c.pid}/eventstreams/orders/kafkakeys/{kid[1] if kid else 'x'}/revoke", headers=O)
    errs = []
    p5 = Producer({**conf, "sasl.username": wuser, "sasl.password": wpass, "error_cb": lambda e: errs.append(e)})
    p5.produce(f"{prefix}other", b"x", on_delivery=lambda e, m: errs.append(e))
    p5.flush(15)
    check("revoked: refused", kid and any(e is not None for e in errs) and f"etl {c.run}" not in c.s.get(f"{STUDIO}/w/{c.pid}/eventstreams/orders").text, str(errs)[:200])
    r = c.s.post(f"{STUDIO}/w/{c.pid}/realtime/ingest", data={
        "topic": f"{prefix}orders", "table": "orders_stream", "columns": "id int, item varchar"})
    check("streaming table from the topic", "orders_stream" in r.text, text(r))
    c.rsql("CREATE MATERIALIZED VIEW item_counts AS SELECT item, count(*) AS n FROM orders_stream GROUP BY item")
    out = ""
    for _ in range(20):
        out = c.rsql("SELECT item, n FROM item_counts ORDER BY item")
        if "plum" in out:
            break
        time.sleep(2)
    check("materialized view over the stream", "apple" in out and "plum" in out, out[:300])
    c.mv = "item_counts"
    r = c.s.post(f"{STUDIO}/w/{c.pid}/realtime/sink", data={
        "source": "orders_stream", "lakehouse": c.lh, "target": "rt.orders", "mode": "append-only",
        "primary_key": ""})
    check("sink into the lakehouse created", r.status_code == 200 and "orders_stream_to_rt_orders" in r.text, text(r))
    n = None
    for _ in range(30):
        n = c.count("rt.orders")
        if n and n >= 4:
            break
        time.sleep(5)
    check(f"stream landed in the lakehouse (as the workspace identity): {n} rows", bool(n) and n >= 4)
    # retiring the old shared password (workspaces from before Kafka keys): what used it stops, the eventhouse goes on
    db_ = lambda code: subprocess.run([*ON_HOST, "docker exec -i poldrix-studio-1 python -"], input=code, text=True, capture_output=True, timeout=60).stdout
    old = db_(f"from app import db, realtime as rt\ndb.x('update realtime set retired=null where project_id=?', {c.pid!r})\nr = rt.info({c.pid!r}); print('OLD', r['kafka_user'], r['kafka_password'])")
    ouser, opass = old.split("OLD ", 1)[1].split()
    t = c.s.get(f"{STUDIO}/w/{c.pid}/settings").text
    check("admins are asked to retire it", "Retire the shared password" in t)
    r = c.s.post(f"{STUDIO}/w/{c.pid}/realtime/retire", headers={"Origin": STUDIO})
    check("retired", r.ok and "Retire the shared password" not in r.text, text(r)[-300:])
    errs = []
    p6 = Producer({**conf, "sasl.username": ouser, "sasl.password": opass, "error_cb": lambda e: errs.append(e)})
    p6.produce(f"{prefix}orders", b"x", on_delivery=lambda e, m: errs.append(e))
    p6.flush(15)
    check("the old password is refused", any(e is not None for e in errs), str(errs)[:200])
    # the stream that was running before goes on (RisingWave was told the new password: its sources keep reading)
    def n_after(html):                      # (--dev reuses the workspace and topic: count what this run adds)
        m = re.search(r"<td[^>]*>\s*(\d+)\s*</td>", html)
        return int(m.group(1)) if m else -1
    q_after = "SELECT count(*) AS n FROM orders_stream WHERE item = 'after-retire'"
    before_n = n_after(c.rsql(q_after))
    prod.produce(f"{prefix}orders", json.dumps({"id": 900, "item": "after-retire"}).encode())
    prod.flush(30)
    now_n = before_n
    for _ in range(30):
        now_n = n_after(c.rsql(q_after))
        if now_n > before_n:
            break
        time.sleep(3)
    check("the stream from before keeps flowing after the retirement", before_n >= 0 and now_n > before_n, f"after-retire rows: {before_n} before, {now_n} now")
    since = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() + 20))
    time.sleep(80)
    fails = remote(f"docker logs --since {since} poldrix-risingwave-1 2>&1 | grep -c 'Invalid credentials' || true").stdout.strip()
    check("...and RisingWave doesn't keep signing in with the old one", fails == "0", f"{fails} failed sign-ins in 60 s")
    c.rsql("DROP TABLE IF EXISTS orders_again")
    r = c.s.post(f"{STUDIO}/w/{c.pid}/realtime/ingest", data={"topic": f"{prefix}orders", "table": "orders_again", "columns": "id int, item varchar"})
    out = ""

    def at_least_4(html):                   # (the count in the result cell: 4 or more; "[4-9]\d*" missed 10 to 39)
        m = re.search(r"<td[^>]*>\s*(\d+)\s*</td>", html)
        return bool(m) and int(m.group(1)) >= 4
    for _ in range(20):
        out = c.rsql("SELECT count(*) AS n FROM orders_again")
        if at_least_4(out):
            break
        time.sleep(3)
    check("the eventhouse reads with the new one", at_least_4(out), out[:300])
    c.rsql("DROP TABLE IF EXISTS orders_again")


# ── schedule: a "* * * * *" pipeline runs on its own (code server -> Studio -> run code) ──
def schedule(c: Ctx):
    c.sql("CREATE SCHEMA IF NOT EXISTS s")
    c.sql("CREATE OR REPLACE TABLE s.ticks (t timestamp(6))")
    r = c.s.post(f"{STUDIO}/w/{c.pid}/pipelines", data=[
        ("name", f"every minute {c.run}"), ("schedule", "* * * * *"),
        ("kind", "sql"), ("notebook", ""), ("lakehouse", c.lh),
        ("sql", "INSERT INTO s.ticks VALUES (current_timestamp)")])
    m = re.search(r"/pipelines/(\d+)$", r.url)
    check("scheduled pipeline created", bool(m), r.url)
    pl_id = m.group(1)
    try:
        status = None
        for _ in range(60):
            page = c.s.get(f"{STUDIO}/w/{c.pid}/pipelines/{pl_id}").text
            status = next((st for st, by in run_rows(page) if by == "schedule" and st in ("success", "failure")), None)
            if status:
                break
            time.sleep(5)
        check(f"scheduled run happened on its own: {status}", status == "success")
        check("it wrote as the workspace identity", (c.count("s.ticks") or 0) >= 1)
    finally:
        c.s.post(f"{STUDIO}/w/{c.pid}/pipelines/{pl_id}/delete")
        c.sql("DROP TABLE IF EXISTS s.ticks")


# ── sharing: a second person, outsider first, then viewer ───────────────
def sharing(c: Ctx):
    uid2 = c.ensure_user(c.user2, recreate=not c.dev)
    member = f"oidc~{uid2}"
    # make sure they start as an outsider (a previous dev run made them a viewer)
    # through Studio, as a person would (that also revokes their Superset workspace role)
    c.s.post(f"{STUDIO}/w/{c.pid}/members/remove", data={"member": member}, headers={"Origin": STUDIO})
    h = {**ops(), "x-project-id": c.pid}
    requests.post(f"{MGMT}/permissions/project/assignments", headers=h,
                  json={"deletes": [{"type": "select", "user": member}]})
    c.s2 = requests.Session()
    r = c.login(c.s2, f"{STUDIO}/login", c.user2)
    check("second user signs in to Studio", r.url.rstrip("/") == STUDIO, r.url)
    h2 = c.studio_token(c.user2)
    rows, err = c.superset_query(c.s2, c.user2, "SELECT count(*) AS n FROM bronze.orders")
    check("Superset: non-member can't query the workspace (Superset role or OPA)",
          rows is None and ("Access Denied" in (err or "") or "no access" in (err or "")), str(err or rows)[:300])
    r = requests.get(f"{STUDIO}/api/v1/workspaces/{c.pid}/files", headers=h2)
    check(f"non-member can't list workspace files ({r.status_code})", r.status_code == 404)
    if c.title and NATIVE:
        r = c.s2.get(f"{STUDIO}/w/{c.pid}/report/{c.dash_id}/spec")
        check(f"non-member can't read the workspace's report ({r.status_code})", r.status_code >= 400 and "charts" not in r.text, r.text[:200])
    elif c.title:        # Superset: dashboards (and their charts/datasets) per workspace role
        r = requests.get(f"https://reports.{D}/api/v1/dashboard/{c.dash_id}", headers=h2)
        check(f"non-member can't see the workspace's dashboard in Superset ({r.status_code})",
              r.status_code in (403, 404), r.text[:200])
        q = "(filters:!((col:table_name,opr:ct,value:'%s')))" % c.lh
        r = requests.get(f"https://reports.{D}/api/v1/dataset/", headers=h2, params={"q": q})
        check(f"...nor its datasets ({r.json().get('count')})", r.status_code == 200 and r.json().get("count") == 0, r.text[:200])
    # MLflow: the workspace's own MLflow workspace, reachable only by members
    # (with a browser Origin: MLflow refuses cross-origin POSTs unless it allows Studio's origin)
    mlapi, mlws = f"{STUDIO}/mlflow/api/2.0/mlflow", {"X-MLFLOW-WORKSPACE": f"ws-{c.pid}", "Origin": STUDIO}
    h1 = c.studio_token(c.user)
    r = requests.post(f"{mlapi}/experiments/create", headers={**h1, **mlws}, json={"name": f"exp {c.run}"})
    check(f"owner creates an MLflow experiment in the workspace ({r.status_code})", r.status_code == 200, r.text[:200])
    eid = r.json().get("experiment_id")
    r = requests.post(f"{mlapi}/experiments/search", headers={**h2, **mlws}, json={"max_results": 50})
    check(f"non-member can't use the workspace's MLflow ({r.status_code})", r.status_code == 403, r.text[:200])
    r = requests.get(f"{mlapi}/experiments/get", headers={**h2, "X-MLFLOW-WORKSPACE": "default"},
                     params={"experiment_id": eid})
    check(f"...nor MLflow's default workspace ({r.status_code})", r.status_code == 400, r.text[:200])
    r = requests.get(f"{mlapi}/experiments/get", headers=h2, params={"experiment_id": eid})
    check(f"...nor MLflow without a workspace ({r.status_code})", r.status_code == 400, r.text[:200])
    shared = f"shared {c.run}.txt"
    requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{shared}", headers=c.studio_token(c.user), data=b"hi")
    r = c.s2.post(f"{STUDIO}/workspaces", data={"name": f"Guest attempt {c.run}"})
    check("a guest can't create workspaces", "join workspaces but not create them" in r.text, text(r)[:200])
    r = c.s.post(f"{STUDIO}/w/{c.pid}/members", data={"email": "Poldrix", "role": "viewer"})
    check("members are added by exact email only (not by name)", "look like an email" in r.text, text(r)[:200])
    c.s.post(f"{STUDIO}/w/{c.pid}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"})
    try:
        r = requests.get(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{shared}", headers=h2)
        check("viewer reads a shared file", r.status_code == 200 and r.text == "hi", f"{r.status_code}")
        r = requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{shared}", headers=h2, data=b"x")
        check(f"viewer can't overwrite it ({r.status_code})", r.status_code == 403)
        r = requests.post(f"{mlapi}/experiments/search", headers={**h2, **mlws}, json={"max_results": 50})
        check("viewer sees the workspace's MLflow experiments",
              r.status_code == 200 and any(e["experiment_id"] == eid for e in r.json().get("experiments", [])), r.text[:200])
        r = requests.post(f"{mlapi}/runs/create", headers={**h2, **mlws}, json={"experiment_id": eid})
        check(f"viewer can't log MLflow runs ({r.status_code})", r.status_code == 403, r.text[:200])
        # (the test's experiment goes again: dev runs reuse the E2E workspace)
        requests.post(f"{mlapi}/experiments/delete", headers={**h1, **mlws}, json={"experiment_id": eid})
        if c.title:
            check("viewer sees the workspace report", c.title in c.s2.get(f"{STUDIO}/w/{c.pid}").text)
            r = c.s2.get(f"{STUDIO}/w/{c.pid}/report/{c.dash_id}")
            check(f"viewer opens the report in Studio ({r.status_code})", r.status_code == 200 and ("nr-canvas" if NATIVE else "superset") in r.text.lower(), r.text[:200])
            if NATIVE:
                ch, rows, res = chart_rows(c, c.dash_id, sess=c.s2)
                check("...with its chart's data", bool(rows), str(res)[:200])
                r = c.s2.delete(f"{STUDIO}/w/{c.pid}/report/{c.dash_id}/charts/{ch['id']}", headers={"Origin": STUDIO})
                check(f"...and can't change it ({r.status_code})", r.status_code >= 400 and len(report_charts(c, c.dash_id)) == 1, r.text[:200])
            else:
                r = requests.get(f"https://reports.{D}/api/v1/dashboard/{c.dash_id}", headers=h2)
                check(f"viewer sees the dashboard in Superset ({r.status_code})", r.status_code == 200, r.text[:200])
        if c.mv:
            out = c.rsql(f"SELECT item, n FROM {c.mv} ORDER BY item", c.s2)
            check("viewer queries the eventhouse", "apple" in out, out[:200])
            out = c.rsql("CREATE TABLE x (a int)", c.s2)
            check("viewer can't change the eventhouse", "ermission denied" in out, out[:200])
    finally:
        requests.delete(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{shared}", headers=c.studio_token(c.user))


# ── teardown (full runs) ────────────────────────────────────────────────
def _studio_up(deadline: float) -> bool:
    """Studio answering again (a deploy or the streaming_alerts section restarts it): waits until the deadline."""
    while time.time() < deadline:
        try:
            if requests.get(f"{STUDIO}/healthz", timeout=10).status_code == 200:
                return True
        except requests.RequestException:
            pass
        time.sleep(5)
    return False


def teardown(c: Ctx, ok: bool):
    if c.pid:
        # A restarting Studio (a 502) used to leave the workspace behind: wait for it and try again, for up to 5 minutes.
        deadline, r, purged = time.time() + 300, None, None
        while True:
            _studio_up(deadline)
            try:
                if r is None or r.status_code >= 500:         # (the delete: again only when it didn't get through)
                    r = c.s.post(f"{STUDIO}/w/{c.pid}/delete", timeout=900)
                purged = c.s.post(f"{STUDIO}/workspaces/{c.pid}/purge", data={"confirm_name": c.ws_name}, headers={"Origin": STUDIO}, timeout=900)
            except requests.RequestException:
                purged = None
            done = purged is not None and purged.status_code == 200 and "for good." in purged.text
            again = purged is None or purged.status_code >= 500 or (r is not None and r.status_code >= 500)
            if done or not again or time.time() > deadline:
                break
            time.sleep(5)
        if purged is None:
            purged = requests.Response()
            purged.status_code, purged._content = 0, b""
        if ok:
            check("...then for good", purged.status_code == 200 and "for good." in purged.text and f"/workspaces/{c.pid}/purge" not in purged.text, text(purged)[-600:])
        if ok:
            check("delete workspace (tables, SQL endpoint, lakehouse, reports, pipelines, real-time)",
                  r.url.rstrip("/") == STUDIO and c.ws_name not in r.text, text(r))
            if c.title and not NATIVE:
                gone = c.s.get(f"https://reports.{D}/api/v1/dashboard/{c.dash_id}")
                check(f"...and its dashboard in Superset ({gone.status_code})", gone.status_code == 404)
                q = "(filters:!((col:slice_name,opr:eq,value:'Orders %s')))" % c.run
                left = c.s.get(f"https://reports.{D}/api/v1/chart/", params={"q": q}).json().get("count", -1)
                check(f"...and its charts ({left} left)", left == 0)
        elif purged.status_code == 200 and "for good." in purged.text:
            print(f"(cleaned up workspace {c.pid})")
        else:                                 # (e.g. its sign-in ended: another run recreated the test user)
            print(f"(!! workspace {c.ws_name} {c.pid} NOT cleaned up ({purged.status_code}): delete it on the Workspaces page)")
    h = kc_admin()
    for uid in c.kc_ids.values():
        requests.delete(f"{KC_ADMIN}/admin/realms/poldrix/users/{uid}", headers=h)
        requests.delete(f"{MGMT}/user/oidc~{uid}", headers=ops())   # else Studio's member picker keeps it
    sh = c._sim_headers()
    if env.get("DIRECTORY_SOURCE", "").strip() == "sim" and sh:
        for name in (c.user, c.user2):
            requests.delete(f"https://directory.{D}/api/people/{name}", headers=sh, timeout=30)
    hub, hh = f"https://{NB}/hub/api", {"Authorization": f"token {env['POLDRIX_TEST_HUB_TOKEN']}"}
    for name in (c.user, c.user2):          # through the hub API, so its state stays consistent
        requests.delete(f"{hub}/users/{name}/server", headers=hh)
        for _ in range(30):
            u = requests.get(f"{hub}/users/{name}", headers=hh)
            if u.status_code != 200 or not u.json().get("servers"):
                break
            time.sleep(2)
        requests.delete(f"{hub}/users/{name}", headers=hh)
    remote(f"docker volume rm open_{c.nb} >/dev/null 2>&1")


def workspace_requests(c: Ctx):
    """A new workspace with a domain someone else owns and a second admin; its owner confirms the domain. Someone who isn't in a
    workspace asks to join it, and its admin lets them in."""
    O, strip = {"Origin": STUDIO}, lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    studio = lambda code: remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -W ignore -", stdin=code).stdout.strip().splitlines()   # noqa: E731
    did = (studio("import asyncio; from app import datagov as g; g._dir['at'] = 0\n"
                  f"p = asyncio.run(g.person('{c.user2}')); d = g.save_domain(None, 'E2E asked {c.run}', '', 'e2e')\n"
                  "g.set_person(d, p, 'owner', True, 'e2e'); print(d)") or [""])[-1]
    check("a domain someone else owns", did.isdigit(), did)
    made = ""
    try:
        r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": f"E2E asked {c.run}", "domain_id": did, "second_admin": f"{c.user2}@example.invalid"})
        made = (re.search(r"/w/([0-9a-f-]{36})", r.url) or [None, ""])[1]
        check("a workspace with a domain and a second admin", made and "asked to confirm" in r.text and "is an admin too" in r.text, f"{r.url} {strip(r.text)[:300]}")
        check("...who is in it", s2.get(f"{STUDIO}/w/{made}").status_code == 200, "")
        r = s2.get(f"{STUDIO}/governance/domains/{did}")
        check("the domain's owner is asked", f"E2E asked {c.run}" in r.text and "onfirm" in r.text, strip(r.text)[:400])
        got = studio(f"from app import db; print(len(db.q('select 1 from workspace_domains where project_id=?', '{made}')))")
        check("...and it isn't theirs before they said yes", got[-1:] == ["0"], str(got))
        s2.post(f"{STUDIO}/governance/domains/{did}/workspaces/{made}", headers=O, data={"on": "1"})
        got = studio(f"from app import db; print([r['domain_id'] for r in db.q('select domain_id from workspace_domains where project_id=?', '{made}')], len(db.q('select 1 from domain_proposals where project_id=?', '{made}')))")
        check("confirmed: in the domain, nothing left to answer", got[-1:] == [f"[{did}] 0"], str(got))
        check("someone outside can't open the first workspace", s2.get(f"{STUDIO}/w/{c.pid}").status_code in (403, 404), "")
        got = studio("import asyncio; from app import datagov as g, wsrequests as w; from app.auth import User; g._dir['at'] = 0\n"
                     f"async def go():\n    p = await g.person('{c.user2}')\n    u = User(sid='', sub=p['sub'], username='{c.user2}', name='Second', token='')\n"
                     f"    print(await w.ask_to_join(u, '{c.pid}', 'e2e'), await w.ask_to_join(u, '{c.pid}', 'again'), w.open_joins('{c.pid}')[0]['id'])\nasyncio.run(go())")
        check("they ask to join, once", bool(got) and got[-1].startswith("True False "), str(got)[-400:])
        rid = got[-1].split()[-1]
        t = strip(c.s.get(f"{STUDIO}/w/{c.pid}/settings").text)
        check("its admin sees who asks", "Asking to join" in t and "Second" in t, t[:400])
        r = s2.post(f"{STUDIO}/w/{c.pid}/joins/{rid}", headers=O, data={"role": "admin"})
        check("who asks can't answer it", s2.get(f"{STUDIO}/w/{c.pid}").status_code in (403, 404), f"{r.status_code}")
        r = c.s.post(f"{STUDIO}/w/{c.pid}/joins/{rid}", headers=O, data={"role": "viewer"})
        check("let in as a viewer", "is a viewer here now" in html.unescape(r.text) and s2.get(f"{STUDIO}/w/{c.pid}").status_code == 200, strip(r.text)[:300])
    finally:
        if made:
            c.s.post(f"{STUDIO}/w/{made}/delete", headers=O, data={"confirm": f"E2E asked {c.run}", "name": f"E2E asked {c.run}"})
        studio(f"from app import db; db.x('delete from domain_people where domain_id=?', {did or 0}); db.x('delete from workspace_domains where domain_id=?', {did or 0}); db.x('delete from domains where id=?', {did or 0})")


def handover(c: Ctx):
    """Tables (one plain, one lake view over it) handed over to another workspace: rows, rules and shares go along, the old
    names forward, a lake view reading them is re-pointed."""
    O, strip = {"Origin": STUDIO}, lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    c.sql("CREATE SCHEMA IF NOT EXISTS ho")
    c.sql("CREATE OR REPLACE TABLE ho.orders AS SELECT * FROM (VALUES (1, 'north', 10), (2, 'south', 20), (3, 'north', 5)) AS t(id, region, n)")
    c.sql("CREATE OR REPLACE MATERIALIZED LAKE VIEW ho.by_region AS SELECT region, sum(n) AS n FROM ho.orders GROUP BY region")
    c.sql("CREATE OR REPLACE MATERIALIZED LAKE VIEW ho.total AS SELECT sum(n) AS n FROM ho.by_region")
    name2 = f"E2E hand-over {c.run}"
    r = c.s.post(f"{STUDIO}/workspaces", headers=O, data={"name": name2}, timeout=200)
    pid2 = re.search(r"/w/([0-9a-f-]{36})", r.url).group(1)
    lh2 = f"e2e_ho2_{c.run}"
    try:
        c.s.post(f"{STUDIO}/w/{pid2}/lakehouses", headers=O, data={"name": lh2}, timeout=180)
        form = {"source": c.lh, "tables": "ho.orders\nho.by_region", "target": lh2, "items": ""}
        t = c.s.post(f"{STUDIO}/handover", headers=O, data=form, timeout=300).text
        pid_ = re.search(r'name="plan_id" value="([0-9a-f]+)"', t)
        check("a plan, nothing blocking", pid_ is not None and "can't be handed over" not in t, strip(t)[-1500:])
        check("...it names the lake view reading them", "ho.total" in strip(t), strip(t)[-1200:])
        t = c.s.post(f"{STUDIO}/handover", headers=O, data={**form, "plan_id": pid_.group(1), "apply": "1", "rewrite": "1"}, timeout=900).text
        check("handed over", "Handed over to" in t, strip(t)[-1500:])
        got = c.s.post(f"{STUDIO}/w/{pid2}/lh/{lh2}/sql", data={"query": "SELECT count(*), sum(n) FROM ho.orders"}, headers={"HX-Request": "true"}).text
        check("the rows are in the new place", "35" in strip(got), strip(got)[:300])
        t = c.sql("SELECT n FROM ho.by_region WHERE region = 'north'")
        check("the old name forwards", "15" in strip(t), strip(t)[:300])
        lv = c.s.post(f"{STUDIO}/w/{c.pid}/lh/{c.lh}/sql", data={"query": "REFRESH MATERIALIZED LAKE VIEW ho.total"}, headers={"HX-Request": "true"}).text
        t = c.sql("SELECT n FROM ho.total")
        check("the lake view that read them still answers", "35" in strip(t), strip(lv)[:200] + strip(t)[:300])
    finally:
        c.s.post(f"{STUDIO}/w/{pid2}/delete", headers=O, data={"confirm_name": name2})
        c.s.post(f"{STUDIO}/workspaces/{pid2}/purge", headers=O, data={"confirm_name": name2})


def column_builder(c: Ctx):
    """"Made from" on a product's new major without typing SQL: the table's columns are split and its amounts turned to cents in place, so the
    old version's view breaks and its values come from the table's past; the suggestions in the browser, a column moved and put back, a
    formula, the preview, saved and opened again; the expression gives the old values for every row."""
    O, W = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}"
    rest = lambda tool_, **a: requests.post(f"{STUDIO}/api/rest/{tool_}", headers=c.studio_token(c.user), json={"workspace": c.pid, **a}, timeout=300)   # noqa: E731
    name = f"E2E builder {c.run}"
    out = remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
        "import asyncio; from app import datagov as g; g._dir['at'] = 0\n"
        f"p = asyncio.run(g.person('{c.user}')); a = g.save_domain(None, 'E2E CB {c.run}', 'e2e', 'e2e')\n"
        "g.set_person(a, p, 'owner', True, 'e2e'); print(a)")).stdout.strip().splitlines()
    did = out[-1] if out else ""
    pid_ = None
    try:
        for _ in range(3):                                       # (a workspace seconds old isn't always known yet)
            t = c.s.post(f"{STUDIO}/governance/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "1"}).text
            if "No such workspace" not in t:
                break
            time.sleep(6)
        check("the workspace in a domain of the tester", "No such workspace" not in t and c.ws_name in html.unescape(t), " ".join(re.sub(r"<[^>]+>", " ", t).split())[:400])
        c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
        line = "concat_ws(', ', street, unit, city, concat(state, ' ', zip))"
        c.sql("CREATE OR REPLACE TABLE bronze.cb_customers AS SELECT id, delivery_address, amount, street, unit, city, state, zip FROM (SELECT *, "
              + line + " AS delivery_address FROM (SELECT x AS id, CAST(x * 7.35 AS decimal(12,2)) AS amount, cast(x AS varchar) || ' Harbour St' AS street, "
              "IF(x % 3 = 0, 'Unit ' || cast(x % 9 + 1 AS varchar)) AS unit, element_at(ARRAY['Ashford','Elbe','Mineral','Salem'], cast(x % 4 + 1 AS integer)) AS city, "
              "IF(x % 2 = 0, 'WA', 'OR') AS state, cast(97000 + x AS varchar) AS zip FROM UNNEST(sequence(1, 400)) AS t(x)))")
        c.sql("CREATE OR REPLACE TABLE bronze.cb_was AS SELECT id, delivery_address, amount FROM bronze.cb_customers")
        for col in ("street", "unit", "city", "state", "zip"):
            c.sql(f"ALTER TABLE bronze.cb_customers DROP COLUMN {col}")
        r = rest("save_product_draft", lakehouse=c.lh, name=name, description="Customers and their address.", terms="Internal use.", tables=["bronze.cb_customers"])
        check("a product drafted", r.status_code == 200, r.text[:300])
        rest("submit_product", product=name)
        r = rest("review_product", product=name, publish=True)
        check("1.0.0 published", r.status_code == 200, r.text[:300])
        pid_ = rest("get_product", product=name).json().get("id")
        # the next version's table, changed in place
        for col in ("address_line varchar", "unit varchar", "city varchar", "state varchar", "postal_code varchar", "amount_cents bigint"):
            c.sql(f"ALTER TABLE bronze.cb_customers ADD COLUMN {col}")
        c.sql("UPDATE bronze.cb_customers SET address_line = split_part(delivery_address, ', ', 1), unit = regexp_extract(delivery_address, 'Unit \\d+'), "
              "city = element_at(split(delivery_address, ', '), -2), state = substr(element_at(split(delivery_address, ', '), -1), 1, 2), "
              "postal_code = substr(element_at(split(delivery_address, ', '), -1), 4), amount_cents = CAST(amount * 100 AS bigint)")
        for col in ("delivery_address", "amount"):
            c.sql(f"ALTER TABLE bronze.cb_customers DROP COLUMN {col}")
        c.s.get(f"{W}/lh/{c.lh}/table", params={"schema": "bronze", "table": "cb_customers"})              # (opened: Studio knows its columns as they are)
        r = rest("save_product_draft", product=name, tables=["bronze.cb_customers"])
        said = {x["gone"] for x in (rest("get_product", product=name).json().get("draft") or {}).get("what_changed", [])}
        check("the draft lists the two columns that are gone", said == {"cb_customers.delivery_address", "cb_customers.amount"}, f"{said} {r.text[:200]}")
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            b = pw.chromium.launch(executable_path=CHROMIUM)
            ctx = b.new_context(viewport={"width": 1440, "height": 1300})
            ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in c.s.cookies if D in k.domain])
            pg, wrong = ctx.new_page(), []
            pg.on("pageerror", lambda e: wrong.append(str(e)[:200]))
            url = f"{STUDIO}/products/{pid_}"
            box = lambda col: pg.locator(f'[data-made-from="cb_customers.{col}"]')                        # noqa: E731
            matches = lambda col, n: box(col).locator("small[role=status]", has_text=re.compile(rf"Matches {n} of \d+ sample rows")).wait_for(timeout=90000)   # noqa: E731

            def open_():
                pg.goto(url, wait_until="networkidle")
                if pg.locator("[data-made-from]").count() and not box("amount").is_visible():
                    pg.locator('a[href="#draft"], [aria-controls=draft]').first.click()
            open_()
            a = box("delivery_address")
            a.locator("input[value=expr]").check()
            a.locator(".cb-suggest").wait_for(timeout=120000)
            t = a.locator(".cb-suggest").inner_text()
            check("an address split over five columns: suggested", all(x in t for x in ("address_line", "unit", "city", "state", "postal_code")) and "Matches 20 of 20" in t, t)
            a.locator(".cb-suggest button").click()
            matches("delivery_address", 20)
            sql = a.locator('input[name^="expr:"]').input_value()
            check("...taken over, with its SQL", sql.startswith("CONCAT_WS(', '") or sql.startswith("concat_ws(', '"), sql)
            a.locator(".cb-col", has_text="city").click()
            a.get_by_role("button", name="Move city earlier").click()
            matches("delivery_address", r"(?!20)\d+")
            check("a column moved: the preview says what differs", "Differs" in a.locator(".cb-preview").inner_text(), a.locator(".cb-preview").inner_text()[:300])
            a.get_by_role("button", name="Move city later").click()
            matches("delivery_address", 20)
            m = box("amount")
            m.locator("input[value=expr]").check()
            m.locator(".cb-suggest").wait_for(timeout=120000)
            t = m.locator(".cb-suggest").inner_text()
            check("cents back to an amount: suggested", "amount_cents * 0.01" in t and "Matches 20 of 20" in t, t)
            m.get_by_label("Formula", exact=True).fill("amount_cents / 100")
            matches("amount", 20)
            check("a formula typed in matches too", True)
            m.get_by_label("Formula", exact=True).fill("amount_cents / city")
            m.locator(".notice.error:visible").wait_for(timeout=30000)
            check("a mistake is said in words", "city isn't a number" in m.locator(".notice.error").inner_text(), m.locator(".notice.error").inner_text())
            m.get_by_label("Formula", exact=True).fill("amount_cents / 100")
            matches("amount", 20)
            if m.get_by_role("button", name="Describe in words").count():
                m.get_by_role("button", name="Describe in words").click()
                m.get_by_label("How it's made, in your own words").fill("the cents divided by one hundred, as a decimal with two digits")
                m.get_by_role("button", name="Write it").click()
                m.locator("small[role=status]", has_text="Asking").wait_for(timeout=5000)
                m.locator("small[role=status]", has_text="Asking").wait_for(state="hidden", timeout=150000)
                t = m.locator("small[role=status]").inner_text() + " " + m.locator(".notice.error").inner_text()
                if "didn't answer" in t:
                    print("  (the AI model is away: describing in words isn't tried)")
                else:
                    check("described in words: the AI model's SQL gives the old values", "Matches 20 of 20" in t, f"{t} {m.locator('details input').input_value()}")
                m.get_by_role("button", name="Calculate").click()
                matches("amount", 20)
            if os.environ.get("E2E_SHOT"):
                pg.locator("#what-changed").screenshot(path=os.environ["E2E_SHOT"])
                pg.emulate_media(color_scheme="dark")
                pg.set_viewport_size({"width": 390, "height": 1300})
                pg.locator("#what-changed").screenshot(path=os.environ["E2E_SHOT"].replace(".png", "-phone.png"))
                pg.set_viewport_size({"width": 1440, "height": 1300})
            check("no sideways scroll", pg.evaluate("document.documentElement.scrollWidth <= innerWidth"))
            pg.get_by_role("button", name="Save what changed").click()
            pg.wait_for_load_state("networkidle")
            kept = ((rest("get_product", product=name).json().get("draft") or {}).get("changes") or {}).get("columns", {}).get("cb_customers", {})
            check("saved: both as plain expressions", "expr" in kept.get("delivery_address", {}) and "expr" in kept.get("amount", {}), str(kept)[:400])
            open_()
            matches("delivery_address", 20)
            check("opened again: back in the blocks", box("delivery_address").locator(".cb-col").count() == 5 and box("amount").get_by_label("Formula", exact=True).input_value() == "amount_cents / 100",
                  box("amount").inner_text()[:300])
            check("no script errors", not wrong, wrong[:3])
            b.close()
        bad = c.count(f"bronze.cb_was w JOIN bronze.cb_customers n ON n.id = w.id WHERE w.delivery_address IS DISTINCT FROM ({kept['delivery_address']['expr']}) "
                      f"OR w.amount IS DISTINCT FROM ({kept['amount']['expr']})")
        check("the expressions give the old values for all 400 rows", bad == 0, str(bad))
    finally:
        remote("docker exec -i -e PYTHONPATH=/srv/studio poldrix-studio-1 python -", stdin=(
            "from app import db\n"
            f"for r in db.q(\"select id from products where name='{name}'\"):\n"
            "    db.x('delete from product_versions where product_id=?', r['id']); db.x('delete from products where id=?', r['id'])\n"
            f"db.x('delete from domain_people where domain_id=?', {did or 0}); db.x('delete from workspace_domains where domain_id=?', {did or 0}); db.x('delete from domains where id=?', {did or 0})"))


def product_rules(c: Ctx):
    """Rules on a data product's model: a row rule on customers holds on sales through the model's
    relationship; a viewer sees only those rows, and is told which rule of which product limits them."""
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    h = c.studio_token(c.user)
    rest = lambda tool, hh=h, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=hh, json=a, timeout=300)    # noqa: E731
    c.sql("CREATE SCHEMA IF NOT EXISTS bronze")
    c.sql("CREATE OR REPLACE TABLE bronze.pr_customers AS SELECT * FROM (VALUES (1, 'north', 'Ann'), (2, 'south', 'Bob')) AS t(customer_id, region, name)")
    c.sql("CREATE OR REPLACE TABLE bronze.pr_sales AS SELECT * FROM (VALUES (1, 10.0), (1, 5.0), (2, 100.0)) AS t(customer_id, amount)")
    model = {"tables": [{"name": "customers", "table": f"{c.lh}.bronze.pr_customers"}, {"name": "sales", "table": f"{c.lh}.bronze.pr_sales"}],
             "relationships": [{"from": "sales.customer_id", "to": "customers.customer_id"}],
             "measures": [{"name": "amount", "table": "sales", "expression": "sum(amount)"}]}
    r = rest("save_semantic_model", workspace=c.pid, name=f"pr_model_{c.run}", definition=model)
    check("a model over customers and sales", r.ok and "id" in r.json(), r.text[:300])
    pname = f"E2E rules {c.run}"
    for t in ("pr_customers", "pr_sales"):                     # (Studio learns the columns)
        c.s.get(f"{STUDIO}/governance/t/{c.pid}/{c.lh}/bronze/{t}")
    r = rest("save_product_draft", workspace=c.pid, lakehouse=c.lh, name=pname, description="Customers and their sales, for the rules test",
             tables=["bronze.pr_customers", "bronze.pr_sales"], model=f"pr_model_{c.run}", terms="Test only.")
    check("a product draft with the model", r.ok, r.text[:300])
    uid2 = c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    h2 = c.studio_token(c.user2)
    try:
        r = rest("save_product_rules", product=pname, rows=[{"name": "North only", "on": "customers", "people": ["*"], "filter": "region = 'north'"}],
                 columns=[{"name": "No names", "on": "customers", "column": "name", "mask": "redact"}])
        out = r.json() if r.ok else {}
        check("rules saved on the model, held on both tables", r.ok and set(out.get("holds_on", {})) == {f"{c.lh}.bronze.pr_customers", f"{c.lh}.bronze.pr_sales"}, r.text[:500])
        check("...on sales through customer_id", "customer_id IN (SELECT customer_id" in json.dumps(out.get("holds_on", {}).get(f"{c.lh}.bronze.pr_sales", {})), r.text[:500])
        t = ""
        for _ in range(30):                                    # (a new member's rights, and the rules, take a moment)
            t = strip(c.sql("SELECT sum(amount) FROM bronze.pr_sales", s2))
            if "15" in t or "115" in t:
                break
            time.sleep(3)
        check("the viewer sees only the north's sales", "15" in t and "115" not in t, t[:300])
        t = strip(c.sql("SELECT name FROM bronze.pr_customers", s2))
        check("...one customer, the name masked", "Ann" not in t and "Bob" not in t and "1 row" in t, t[:300])
        t = strip(c.sql("SELECT sum(amount) FROM bronze.pr_sales"))
        check("the workspace's contributors see all of it", "115" in t, t[:300])
        r = rest("explain_access", hh=h2, table=f"{c.lh}.bronze.pr_sales")
        check("explain_access names the rule, the product and its owner", r.ok and any("North only" in w and pname in w and "owner" in w for w in r.json().get("why", [])), r.text[:500])
        r = rest("save_product_rules", product=pname, rows=[], columns=[])
        check("rules taken away", r.ok and not r.json().get("holds_on"), r.text[:300])
        t = ""
        for _ in range(20):
            t = strip(c.sql("SELECT sum(amount) FROM bronze.pr_sales", s2))
            if "115" in t:
                break
            time.sleep(3)
        check("...then the viewer sees all of it", "115" in t, t[:300])
    finally:
        rest("save_product_rules", product=pname, rows=[], columns=[])
        rest("delete_product_draft", product=pname)
        rest("delete_semantic_model", workspace=c.pid, model=f"pr_model_{c.run}")


def excel_odata(c: Ctx):
    """The OData feed for Excel and Power BI Desktop (docs/excel.md): a schema's tables, a semantic model's views and any question
    of it, as the person whose personal access token is the password. Trino does $filter, $select, $orderby, $top, $skip and $count;
    pages hold every row once; row rules and masks hold; the private data policy and the downloads switch apply; the audit log has it."""
    import base64
    import xml.etree.ElementTree as ET
    O, W, strip = {"Origin": STUDIO}, f"{STUDIO}/w/{c.pid}", lambda t: " ".join(html.unescape(re.sub(r"<[^>]+>", " ", t)).split())
    h1 = c.studio_token(c.user)
    rest = lambda tool, hh=h1, **a: requests.post(f"{STUDIO}/api/rest/{tool}", headers=hh, json=a, timeout=300)    # noqa: E731

    def pat(s, user):
        r = s.post(f"{STUDIO}/tokens", headers=O, data={"label": "excel", "days": "30"})
        m = re.search(r'<form[^>]*action="([^"]+)"[^>]*>(?:(?!</form>).)*name="accept"', r.text, re.S)
        if "kc-form-login" in r.text:
            r = s.post(html.unescape(re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', r.text)[1]), data={"username": user, "password": c.password, "credentialId": ""})
        elif m:
            r = s.post(html.unescape(m[1]), data={"accept": "Yes"})
        m = re.search(r"(poldrix_pat_[a-z0-9]{10}_[A-Za-z0-9_-]+)", r.text)
        return m[1] if m else ""

    def basic(tok):
        return {"Authorization": "Basic " + base64.b64encode(f"anyone:{tok}".encode()).decode()}

    def all_pages(url, hh):
        rows, pages = [], 0
        while url and pages < 20:
            r = requests.get(url, headers=hh, timeout=300)
            if r.status_code != 200:
                return None, f"{r.status_code} {r.text[:300]}"
            body = r.json()
            rows += body["value"]
            url, pages = body.get("@odata.nextLink"), pages + 1
        return rows, pages

    n = 120_005                                                # (more than two pages of 50,000)
    c.sql("CREATE SCHEMA IF NOT EXISTS gold_xl")
    c.sql("CREATE OR REPLACE TABLE gold_xl.orders AS SELECT x AS id, CASE x % 3 WHEN 0 THEN 'north' WHEN 1 THEN 'south' ELSE 'west' END AS region, "
          "'p' || cast(x AS varchar) || '@example.com' AS contact, CAST(x AS decimal(12,2)) / 4 AS amount, "
          f"date_add('day', x % 300, date '2026-01-01') AS day FROM (SELECT i * 1000 + j AS x FROM UNNEST(sequence(0, {n // 1000})) AS a(i) "
          f"CROSS JOIN UNNEST(sequence(1, 1000)) AS b(j)) WHERE x <= {n}")                  # (sequence() makes 10,000 at most)
    out = strip(c.sql("SELECT count(*) FROM gold_xl.orders"))
    check(f"a table of {n:,} rows in gold_xl", str(n) in out.replace(",", ""), out[:300])
    tok = pat(c.s, c.user)
    check("a personal access token", tok)
    B = basic(tok)
    feed = f"{STUDIO}/odata/lakehouses/{c.lh}/gold_xl/"
    r = requests.get(feed, timeout=60)
    check("no sign-in: 401, asking for Basic", r.status_code == 401 and r.headers.get("WWW-Authenticate", "").startswith("Basic"), f"{r.status_code} {r.headers}")
    check("...nor with a password that isn't a token", requests.get(feed, headers=basic("hunter2"), timeout=60).status_code == 401)
    r = requests.get(feed, headers=B, timeout=120)
    check("the service document lists the schema's tables", r.ok and r.headers.get("OData-Version") == "4.0" and {"name": "orders", "kind": "EntitySet", "url": "orders"} in r.json()["value"], r.text[:300])
    r = requests.get(feed + "$metadata", headers=B, timeout=120)
    ns = {"e": "http://docs.oasis-open.org/odata/ns/edm"}
    t = ET.fromstring(r.content).find(".//e:EntityType[@Name='orders_type']", ns) if r.ok else None
    types = {p.get("Name"): p.get("Type") for p in t.findall("e:Property", ns)} if t is not None else {}
    check("$metadata: a key, and Trino's types as OData's", types.get("_row") == "Edm.Int64" and types.get("id") == "Edm.Int64" and types.get("amount") == "Edm.Decimal"
          and types.get("day") == "Edm.Date" and types.get("contact") == "Edm.String" and t.find("e:Key/e:PropertyRef", ns).get("Name") == "_row", str(types) or r.text[:300])
    r = rest("document_table", table=f"{c.lh}.gold_xl.orders", formats={"amount": "$,.2f"}, display_names={"amount": "Order amount"})
    check("a number column's format and a display name (document_table)", r.ok and any(x.get("name") == "amount" and x.get("format") == "$,.2f"
          and x.get("display_name") == "Order amount" for x in r.json().get("columns", [])), r.text[:300])
    check("...a display name of its own (not another column's name)", "is the name of the column" in rest("document_table", table=f"{c.lh}.gold_xl.orders", display_names={"day": "region"}).text)
    check("...only of a number column", "only number columns" in rest("document_table", table=f"{c.lh}.gold_xl.orders", formats={"region": "$,.0f"}).text)
    for _ in range(15):                                         # (the feed keeps its tables' layout for a minute)
        r = requests.get(feed + "$metadata", headers=B, timeout=120)
        t = ET.fromstring(r.content).find(".//e:EntityType[@Name='orders_type']", ns) if r.ok else None
        amt = {a.get("Term"): a.get("String") or a.get("Int") for a in t.findall("e:Property[@Name='amount']/e:Annotation", ns)} if t is not None else {}
        if amt:
            break
        time.sleep(5)
    check("...said in $metadata (Measures: USD, 2 decimals; Common.Label)", amt == {"Measures.ISOCurrency": "USD", "Measures.Scale": "2", "Common.Label": "Order amount"},
          str(amt) or r.text[:300])
    rows, pages = all_pages(feed + "orders", B)
    check(f"every row once, over {pages} pages", rows is not None and len(rows) == n and len({x["id"] for x in rows}) == n and pages == 3
          and [x["_row"] for x in rows] == list(range(1, n + 1)), str(pages))
    want = rest("run_sql", lakehouse=c.lh, sql="SELECT count(*), sum(amount) FROM gold_xl.orders WHERE region = 'north' AND amount >= 100").json()["rows"][0]
    r = requests.get(feed + "orders", headers=B, params={"$filter": "region eq 'north' and amount ge 100", "$count": "true", "$top": "2"}, timeout=120)
    check("$filter and $count in Trino", r.ok and r.json()["@odata.count"] == want[0] and len(r.json()["value"]) == 2 and all(x["region"] == "north" for x in r.json()["value"]), r.text[:300])
    r = requests.get(feed + "orders/$count", headers=B, params={"$filter": "region eq 'north' and amount ge 100"}, timeout=120)
    check("...and /$count", r.ok and r.text.strip() == str(want[0]), r.text[:200])
    r = requests.get(feed + "orders", headers=B, params={"$select": "id,region", "$orderby": "id desc", "$top": "3", "$skip": "1"}, timeout=120)
    check("$select, $orderby, $top, $skip", r.ok and [x["id"] for x in r.json()["value"]] == [n - 1, n - 2, n - 3]
          and set(r.json()["value"][0]) == {"_row", "id", "region"}, r.text[:300])
    r = requests.get(feed + "orders", headers=B, params={"$filter": "startswith(contact, 'p1') and day lt 2026-01-05 and not (region in ('west'))", "$count": "true", "$top": "0"}, timeout=120)
    want2 = rest("run_sql", lakehouse=c.lh, sql="SELECT count(*) FROM gold_xl.orders WHERE contact LIKE 'p1%' AND day < date '2026-01-05' AND region <> 'west'").json()["rows"][0][0]
    check("...functions, dates, in, not", r.ok and r.json()["@odata.count"] == want2, r.text[:300])
    r = requests.get(feed + "orders", headers=B, params={"$expand": "x"}, timeout=60)
    check("what the feed can't do is refused, not ignored", r.status_code == 501 and "$expand" in r.json()["error"]["message"], r.text[:200])

    # a semantic model: its views, and any question of it
    model = {"tables": [{"name": "orders", "table": f"{c.lh}.gold_xl.orders"}], "dimensions": [{"name": "month", "table": "orders", "expression": "date_trunc('month', day)"}],
             "measures": [{"name": "revenue", "table": "orders", "expression": "sum(amount)", "format": "$,.2f"}, {"name": "orders_n", "table": "orders", "expression": "count(*)"},
                          {"name": "avg_order", "expression": "[revenue] / nullif([orders_n], 0)"}],
             "views": [{"name": "by_region", "measures": ["revenue", "avg_order"], "by": ["orders.region"]}]}
    mname = f"sm_xl_{c.run}"
    r = rest("save_semantic_model", workspace=c.pid, name=mname, definition=model)
    check("a semantic model with a view", r.ok, r.text[:300])
    model_id = r.json().get("id") if r.ok else 0
    mfeed = f"{STUDIO}/odata/models/{c.pid}/{mname}/"
    r = requests.get(mfeed, headers=B, timeout=120)
    check("the model's feed lists its views", r.ok and [x["name"] for x in r.json()["value"]] == ["by_region"], r.text[:300])
    r = requests.get(mfeed + "by_region", headers=B, params={"$orderby": "region"}, timeout=120)
    asked = rest("query_semantic_model", workspace=c.pid, model=mname, measures=["revenue", "avg_order"], by=["orders.region"], order_by="region", descending=False).json()
    got = [[x["region"], x["revenue"], x["avg_order"]] for x in r.json()["value"]] if r.ok else []
    check("a view's rows are the model's answer", len(got) == 3 and all(abs(float(a[1]) - float(b[1])) < 0.01 and abs(float(a[2]) - float(b[2])) < 0.0001 for a, b in zip(got, asked["rows"])),
          f"{got} {asked.get('rows')}")
    q = mfeed + "measures/revenue,avg_order/by/orders.region,month/"
    r = requests.get(q + "result", headers=B, params={"$filter": "region eq 'north'", "$orderby": "month"}, timeout=120)
    asked = rest("query_semantic_model", workspace=c.pid, model=mname, measures=["revenue", "avg_order"], by=["month"], filters=[{"field": "orders.region", "op": "=", "value": "north"}],
                 order_by="month", descending=False, limit=100).json()
    got = r.json()["value"] if r.ok else []
    check("a question by fields, filtered on one: the measures are right within each row", len(got) == len(asked.get("rows") or []) > 0
          and all(x["region"] == "north" and abs(float(x["avg_order"]) - float(a[-1])) < 0.0001 for x, a in zip(got, asked["rows"])), r.text[:300])
    r = requests.get(q + "$metadata", headers=B, timeout=120)
    check("...with its own $metadata", r.ok and b"result_type" in r.content and b'Name="month" Type="Edm.Date"' in r.content, r.text[:300])
    rev = re.search(r'<Property Name="revenue"[^>]*>(.*?)</Property>', r.text)
    check("...where revenue says it's dollars, two decimals (the OData Measures vocabulary), and the tool says its format",
          bool(rev) and 'Measures.ISOCurrency" String="USD"' in rev[1] and 'Measures.Scale" Int="2"' in rev[1]
          and asked.get("formats", {}).get("revenue") == "$,.2f", f"{rev and rev[1]} {asked.get('formats')}")
    r = rest("excel_feed", lakehouse=c.lh, schema="gold_xl")
    check("MCP excel_feed: a schema's address", r.ok and r.json()["url"] == feed and "orders" in r.json()["tables"], r.text[:300])
    r = rest("excel_feed", workspace=c.pid, model=mname, measures=["revenue", "avg_order"], by=["orders.region", "month"])
    check("...and a model's question's", r.ok and r.json()["url"] == q, r.text[:300])
    t = c.s.get(f"{W}/lh/{c.lh}/excel", params={"schema": "gold_xl"}, headers={"HX-Request": "true"}).text
    check("Studio: the lakehouse's Use in Excel shows the schema's feed", f'value="{feed}"' in t and 'href="/tokens"' in t, strip(t)[:300])
    t = c.s.get(f"{W}/models/{model_id}").text
    check("Studio: the model's Use in Excel: its views' feed and a question picker", f'value="{mfeed}"' in t and 'class="xl-question"' in t and 'name="xl-m" value="revenue"' in t,
          strip(t)[-300:])
    import io, zipfile                                         # (Open in Excel: a workbook of the feed, its queries read the feed)
    r = c.s.get(feed.replace(f"{STUDIO}/odata/", f"{STUDIO}/odata-workbook/"), params={"sets": "orders"})
    ok = r.ok and r.content[:2] == b"PK"
    if ok:
        z = zipfile.ZipFile(io.BytesIO(r.content))
        item = z.read("customXml/item1.xml").decode("utf-16")
        blob = base64.b64decode(re.search(r">([^<]+)</DataMashup>", item)[1])
        code = zipfile.ZipFile(io.BytesIO(blob[8:8 + int.from_bytes(blob[4:8], "little")])).read("Formulas/Section1.m").decode()   # (its package; a second one follows)
        ok = f'OData.Feed("{feed}"' in code and 'Name="orders"' in code and "Query - orders" in z.read("xl/connections.xml").decode()
        named = 'Table.RenameColumns(Rows, {{"amount", "Order amount"}}' in code
    check("Open in Excel: a workbook whose query reads the schema's feed", ok, r.text[:200] if not r.ok else "")
    check("...its columns headed by their display names", ok and named, code[-400:] if ok else "")
    r = c.s.get(feed.replace(f"{STUDIO}/odata/", f"{STUDIO}/odata-workbook/"), params={"sets": "orders", "heads": "technical"})
    code = mashup_package(re.search(r">([^<]+)</DataMashup>", zipfile.ZipFile(io.BytesIO(r.content)).read("customXml/item1.xml").decode("utf-16"))[1]).read("Formulas/Section1.m").decode() if r.ok else ""
    check("...or by their own (heads=technical)", r.ok and "RenameColumns" not in code and 'Name="orders"' in code, r.text[:200])
    r = c.s.get(q.replace(f"{STUDIO}/odata/", f"{STUDIO}/odata-workbook/"))
    check("...and a model question's", r.ok and r.content[:2] == b"PK" and "filename=" in r.headers.get("content-disposition", ""), r.text[:200])
    from playwright.sync_api import sync_playwright          # (the question picker builds the address in the browser)
    shot = os.environ.get("E2E_SHOT")                          # (a folder: screenshots of both)
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
        ctx = b.new_context(viewport={"width": 1400, "height": 1000})
        ctx.add_cookies([{"name": k.name, "value": k.value, "domain": k.domain.lstrip("."), "path": k.path or "/", "secure": True} for k in c.s.cookies if D in k.domain])
        pg = ctx.new_page()
        pg.goto(f"{W}/models/{model_id}", wait_until="networkidle")
        pg.click("#mb-share > summary"); pg.click("#excel > summary")
        pg.check("input[name=xl-m][value=revenue]"); pg.check("input[name=xl-m][value=avg_order]")
        pg.click(".xl-question details > summary"); pg.check("input[name=xl-by][value='orders.region']"); pg.check("input[name=xl-by][value=month]")
        got = pg.input_value("#xl-q")
        if shot:
            pg.screenshot(path=os.path.join(shot, "excel-model.png"), full_page=True)
            pg.goto(f"{W}/lh/{c.lh}?pane=excel&schema=gold_xl", wait_until="networkidle")
            pg.screenshot(path=os.path.join(shot, "excel-lakehouse.png"))
        b.close()
    check("Studio: ticking measures and fields builds the question's address (fields in the list's order)", got == mfeed + "measures/revenue,avg_order/by/month,orders.region/", got)
    # the add-in (addin.py): its panel in a browser, office.js swapped for a stand-in that keeps the sheet (tests/excel_addin_stub.js)
    stub = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "excel_addin_stub.js")).read()
    r = c.s.post(f"{STUDIO}/excel-addin/connect", headers=O)          # (the sign-in dialog: through Keycloak, back with a token for the panel)
    if "kc-form-login" in r.text:
        r = c.s.post(html.unescape(re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', r.text)[1]), data={"username": c.user, "password": c.password, "credentialId": ""})
    elif (m := re.search(r'<form[^>]*action="([^"]+)"[^>]*>(?:(?!</form>).)*name="accept"', r.text, re.S)):
        r = c.s.post(html.unescape(m[1]), data={"accept": "Yes"})
    m = re.search(r'"token": "(poldrix_pat_[a-z0-9]{10}_[A-Za-z0-9_-]+)"', r.text)
    tok_addin = m[1] if m else ""
    listed = "Excel add-in" in c.s.get(f"{STUDIO}/tokens").text
    check("add-in: its sign-in makes a token named Excel add-in and hands it to the panel once (messageParent)",
          bool(tok_addin) and "/excel-addin/connected" in r.url and "messageParent" in r.text and listed
          and requests.get(feed, headers=basic(tok_addin), timeout=60).ok and tok_addin not in c.s.get(r.url).text, r.url + " " + strip(r.text)[:200])
    north_sum = float(rest("run_sql", lakehouse=c.lh, sql="SELECT sum(amount) FROM gold_xl.orders WHERE region = 'north'").json()["rows"][0][0])
    status = "document.querySelector('#px-status').className !== 'px-muted' && document.querySelector('#px-status').textContent"
    with sync_playwright() as p:
        b = p.chromium.launch(executable_path=CHROMIUM, headless=True)
        pg = b.new_context(viewport={"width": 360, "height": 900}).new_page()
        pg.route("https://appsforoffice.microsoft.com/**", lambda route: route.fulfill(status=200, content_type="text/javascript", body=stub))
        pg.goto(f"{STUDIO}/excel-addin/taskpane.html", wait_until="networkidle")
        pg.click("#px-signin-btn")
        check("add-in: signed out, Sign in opens Studio's sign-in in Office's dialog", pg.evaluate("window.__dialog") == f"{STUDIO}/excel-addin/connect", "")
        pg.evaluate("t => localStorage.setItem('poldrix.excel.token', t)", tok_addin)
        pg.reload(wait_until="networkidle")
        pg.fill("#px-q", "gold_xl orders")
        pg.wait_for_function("document.querySelector('#px-status').textContent.includes('model')", timeout=60000)
        pg.click(".px-hit:has-text('gold_xl')", timeout=60000)
        pg.wait_for_selector("#px-item h2")
        pg.click("text=Insert at the selection")
        pg.wait_for_function(status, timeout=600000)
        said = pg.inner_text("#px-status")
        got = pg.evaluate("""() => { const v = __xl.tables.px_orders ? __xl.values('px_orders') : [[], []];
                             return {n: v.length, head: v[0], first: v[1], fmt: __xl.tables.px_orders ? __xl.formats('px_orders') : [],
                             tables: Object.keys(__xl.tables), saved: Object.keys(__xl.settings['poldrix.tables'] || {})}; }""")
        first = got["first"]
        check("add-in: a table inserted at the selection, its first 100,000 rows, typed (a date is a date)",
              got["n"] == 100_001 and got["head"] == ["id", "region", "contact", "Order amount", "day"] and "first of 120,005" in said
              and got["fmt"] == ["General", "@", "@", "[$$-409]#,##0.00", "yyyy-mm-dd"] and bool(first) and first[4] == 46023 + first[0] % 300 and got["saved"] == ["px_orders"],
              f"{said} {got['tables']} {got['head']} {got['n']} {got['fmt']} {first}")
        if not got["saved"]:
            raise RuntimeError("the add-in inserted nothing: " + said)
        pg.evaluate("() => { __xl.sheets.Sheet1['1,1'].v = 'changed'; }")
        for _ in range(3):
            pg.click("#px-refresh")
            pg.wait_for_function(status, timeout=600000)
            said = pg.inner_text("#px-status")
            if said != "Failed to fetch":                        # (a container starting on this server cuts the browser's connections)
                break
            time.sleep(5)
        again = pg.evaluate("() => { const v = __xl.values('px_orders'); return [v.length, v[1][1], Object.keys(__xl.tables)]; }")
        check("add-in: Refresh all reads it again, in place", "Refreshed 1 table" in said and again[0] == 100_001 and again[1] != "changed" and again[2] == ["px_orders"],
              f"{said} {again}")
        pg.click(".px-back")
        pg.fill("#px-q", mname)
        pg.wait_for_function("document.querySelector('#px-status').textContent.includes('model')", timeout=60000)
        pg.click(f".px-hit:has-text('{mname}')", timeout=60000)
        pg.wait_for_selector("input[name=m][value=revenue]")
        pg.check("input[name=m][value=revenue]")
        pg.click("#px-item details > summary")
        pg.check("input[name=by][value='orders.region']")
        pg.click("text=In a new sheet")
        pg.wait_for_function(status, timeout=300000)
        said = pg.inner_text("#px-status")
        q_rows = pg.evaluate("() => { const t = Object.keys(__xl.tables).find(n => n !== 'px_orders'); return t ? [t, __xl.tables[t].sheet, __xl.values(t), __xl.formats(t)] : null; }")
        north = next((r[1] for r in (q_rows or [None, None, []])[2] if r[0] == "north"), None)
        check("add-in: a model's question inserted in a new sheet, the measure worked out by Poldrix",
              bool(q_rows) and "null" not in pg.inner_text("#px-item") and q_rows[1] != "Sheet1" and q_rows[2][0] == ["region", "revenue"] and len(q_rows[2]) == 4 and north is not None and abs(north - north_sum) < 0.01,
              f"{said} {q_rows}")
        check("add-in: the measure comes in its model's format (dollars)", bool(q_rows) and q_rows[3] == ["@", '[$$-409]#,##0.00'], f"{q_rows and q_rows[3]}")
        if shot:
            pg.screenshot(path=os.path.join(shot, "excel-addin.png"), full_page=True)
        v = pg.evaluate("async ([m]) => await __functions.MEASURE(m, 'revenue', ['orders.region=north'])", [mname])
        bad = pg.evaluate("async ([m]) => { try { await __functions.MEASURE(m, 'nope', []); return 'no error'; } catch (e) { return e.code + ' ' + e.message; } }", [mname])
        check("add-in: =POLDRIX.MEASURE(model, measure, filter) is the model's answer, and says what's wrong", abs(float(v) - north_sum) < 0.01 and bad.startswith("#N/A") and "nope" in bad,
              f"{v} {bad}")
        pg.click("#px-signout")
        pg.wait_for_function(status, timeout=60000)
        r = requests.get(feed, headers=basic(tok_addin), timeout=60)
        check("add-in: Sign out revokes its token", pg.is_visible("#px-signin-btn") and r.status_code == 401, f"{r.status_code}")
        b.close()
    r = requests.get(mfeed + "measures/nope/result", headers=B, timeout=60)
    check("an unknown measure says so", r.status_code == 400 and "nope" in r.json()["error"]["message"], r.text[:200])

    # the private data policy and the downloads switch
    hk = kc_admin()
    uid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/users", params={"username": c.user, "exact": "true"}, headers=hk).json()[0]["id"]
    gid = requests.get(f"{KC_ADMIN}/admin/realms/poldrix/groups", params={"search": "poldrix-admins", "exact": "true"}, headers=hk).json()[0]["id"]
    platform_admin(uid, gid, hk, True)
    s, did = requests.Session(), None
    switch = lambda on: s.post(f"{STUDIO}/admin/tenant", headers=O, data={"key": "downloads", "on": "1" if on else "0"})   # noqa: E731
    try:
        c.login(s, f"{STUDIO}/login", c.user)
        out = strip(c.s.post(f"{W}/lh/{c.lh}/table/private", headers={**O, "HX-Request": "true"}, data={"schema": "gold_xl", "table": "orders", "what": "scan"}, timeout=120).text)
        check("contact found private", "contact email addresses" in out, out[:300])
        r = s.post(f"{STUDIO}/governance/domains", headers=O, data={"name": f"E2E xl {c.run}"})
        did = int(re.search(r"/governance/domains/(\d+)", r.url).group(1))
        s.post(f"{STUDIO}/governance/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "1"})
        s.post(f"{STUDIO}/governance/domains/{did}/policy", headers=O, data={"level": "block"})
        r = requests.get(feed + "orders", headers=B, params={"$top": "5"}, timeout=120)
        check("block: the unmasked private column doesn't reach Excel", r.status_code == 403 and "private data policy" in r.text and "@example.com" not in r.text, r.text[:300])
        r = requests.get(feed + "orders", headers=B, params={"$top": "5", "$select": "id,region,amount"}, timeout=120)
        check("...the other columns do", r.ok and len(r.json()["value"]) == 5, r.text[:300])
        s.post(f"{STUDIO}/governance/domains/{did}/policy", headers=O, data={"level": "warn"})
        r = requests.get(feed + "orders", headers=B, params={"$top": "5"}, timeout=120)
        check("warn: it goes, with a warning", r.ok and "aren't masked" in r.json().get("@Poldrix.warning", ""), r.text[:300])
        switch(False)
        r = requests.get(feed + "orders", headers=B, params={"$top": "5", "$select": "id"}, timeout=120)
        check("downloads off: the feed's data is refused", r.status_code == 403 and "download" in r.json()["error"]["message"].lower(), r.text[:300])
        check("...its service document and $metadata aren't data", requests.get(feed + "$metadata", headers=B, timeout=120).ok)
        switch(True)
        audit = strip(s.get(f"{STUDIO}/admin/audit", params={"q": "OData feed", "tests": "1"}).text)
        check("the audit log has the feed's reads", "Read through the OData feed" in audit and f"{c.lh}.gold_xl.orders" in audit and "Excel (OData)" in audit, audit[:300])
    finally:
        switch(True)
        if did:
            s.post(f"{STUDIO}/governance/domains/{did}/workspaces/{c.pid}", headers=O, data={"on": "0"})
            s.post(f"{STUDIO}/governance/domains/{did}/delete", headers=O)
        platform_admin(uid, gid, hk, False)

    # a viewer: their rows, masked
    c.ensure_user(c.user2, False)
    s2 = requests.Session()
    c.login(s2, f"{STUDIO}/login", c.user2)
    c.s.post(f"{W}/members", data={"email": f"{c.user2}@example.invalid", "role": "viewer"}, headers=O)
    r = rest("save_table_security", lakehouse=c.lh, schema="gold_xl", table="orders", rows=[{"people": ["*"], "filter": "region = 'north'"}],
             columns=[{"column": "contact", "mask": "redact"}])
    check("rules on the table: viewers see the north, contact masked", r.ok, r.text[:300])
    tok2 = pat(s2, c.user2)
    B2 = basic(tok2)
    north = rest("run_sql", lakehouse=c.lh, sql="SELECT count(*) FROM gold_xl.orders WHERE region = 'north'").json()["rows"][0][0]
    body = {}
    for _ in range(30):                                        # (a new member's rights, and the rules, take a moment)
        r = requests.get(feed + "orders", headers=B2, params={"$count": "true", "$top": "3"}, timeout=120)
        body = r.json() if r.ok else {}
        if body.get("@odata.count") == north:
            break
        time.sleep(3)
    check("the viewer's feed: only their rows, the column masked", body.get("@odata.count") == north and all(x["region"] == "north" and "@example.com" not in (x["contact"] or "")
                                                                                                  for x in body.get("value", [])), str(body)[:300])
    r = requests.get(mfeed + "by_region", headers=B2, timeout=120)
    check("...and the model's view: the north only", r.ok and [x["region"] for x in r.json()["value"]] == ["north"], r.text[:300])
    tid = tok2.split("_")[2]
    s2.post(f"{STUDIO}/tokens/{tid}/revoke", headers=O)
    check("a revoked token: the feed refuses it", requests.get(feed, headers=B2, timeout=60).status_code == 401)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dev", action="store_true", help="use the persistent dev fixture")
    ap.add_argument("--only", help="comma-separated sections (" + ",".join(SECTIONS + EXTRA) + ")")
    a = ap.parse_args()
    if a.dev and not env.get("E2E_DEV_PASSWORD"):
        raise SystemExit("E2E_DEV_PASSWORD missing in .env (a test site has it: ./poldrix setup --test-site)")
    only = a.only.split(",") if a.only else SECTIONS
    unknown = set(only) - set(SECTIONS) - set(EXTRA)
    if unknown:
        raise SystemExit(f"unknown sections: {unknown}")
    c = Ctx(dev=a.dev)
    t0, ok = time.time(), False
    try:
        base(c)
        for name in SECTIONS + EXTRA:
            if name in only:
                print(f"── {name}", flush=True)
                try:
                    globals()[name](c)
                except CantTest as e:
                    UNTESTED.append(name)
                    print(f"∅ {name}: {e}", flush=True)
                except Exception as e:                       # noqa: BLE001
                    if not os.environ.get("E2E_GO_ON"):
                        raise
                    import traceback
                    at = [f.lineno for f in traceback.extract_tb(e.__traceback__) if f.filename.endswith("studio_e2e.py")]
                    check(f"{name} runs to its end", False, f"{type(e).__name__}: {e} (line {at[-1] if at else '?'})"[:400])
        ok = not WRONG
    finally:
        if a.dev:
            for undo in reversed(c.cleanups):
                try:
                    undo()
                except Exception as e:
                    print(f"(cleanup: {e})")
        if not a.dev and not os.environ.get("E2E_KEEP"):
            teardown(c, ok)
        elif os.environ.get("E2E_KEEP"):
            print(f"(E2E_KEEP: leaving {c.user}, the workspace and the server in place)")
    if WRONG:
        raise SystemExit(f"{len(WRONG)} failed:\n  " + "\n  ".join(WRONG))
    if UNTESTED and set(UNTESTED) >= set(only):
        print("not tested here")
        raise SystemExit(77)                                    # (as automake's "skipped": scripts/e2e-parallel.py counts it apart)
    print(f"OK ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
