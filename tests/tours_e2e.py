# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "confluent-kafka>=2.6"]
# ///
"""Every guided tour, end to end, through Studio's own tour endpoints (as the dev user): start the
tour (a fresh workspace), then for each step press "Do this step for me" and wait until its check
passes. That proves the tutorials work on the platform and the tours can finish.

    uv run tests/tours_e2e.py                    # all eight (~1 h: the WWI and DW loads are big)
    uv run tests/tours_e2e.py medallion fraud    # some
    uv run tests/tours_e2e.py --keep             # leave the tour workspaces (default: delete them)
"""
import html
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from studio_e2e import STUDIO, Ctx, check  # noqa: E402

ALL = ["lakehouse", "medallion", "warehouse", "realtime", "datascience", "fraud", "semanticmodel", "apps"]
STEP_MINUTES = 30
T0 = time.time()


def say(msg):
    print(f"   [{int(time.time() - T0)}s] {msg}", flush=True)


def plain(h):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def panel_state(t: str) -> tuple[bool, str, str]:
    """(done?, result text, step title) from a panel response."""
    title = plain((re.search(r'<h3 class="tour-title">(.*?)</h3>', t, re.S) or [None, ""])[1])
    res = re.search(r'<div class="tour-result ?([^"]*)"[^>]*>(.*?)<div class="tour-nav">', t, re.S)
    if not res:
        return False, "", title
    cls = res.group(1).split()
    return "ok" in cls, plain(res.group(2)) + (" …" if "wait" in cls else ""), title


def main():
    names = [a for a in sys.argv[1:] if not a.startswith("--")] or ALL
    keep = "--keep" in sys.argv
    c = Ctx(dev=True)
    c.login(c.s, f"{STUDIO}/login", c.user)
    hx = {"HX-Request": "true", "Origin": STUDIO}
    made = []
    try:
        run_tours(c, names, hx, made)
    finally:
        if not keep:
            for pid in made:
                t = re.search(r"<title>(.*?)</title>", c.s.get(f"{STUDIO}/w/{pid}").text, re.S)
                name = html.unescape(t.group(1)).rsplit(" · ", 1)[0].strip() if t else ""
                r = c.s.post(f"{STUDIO}/w/{pid}/delete", headers={"Origin": STUDIO})
                r2 = c.s.post(f"{STUDIO}/workspaces/{pid}/purge", headers={"Origin": STUDIO}, data={"confirm_name": name})   # (for good: not 7 days in the bin)
                say(f"deleted tour workspace {pid[:8]}: {r.status_code}, purged: {r2.status_code}")
    print(f"\nAll {len(names)} tour(s) done in {int(time.time() - T0)}s.")


def run_tours(c, names, hx, made):
    authorized = False
    for slug in names:
        print(f"\n== tour {slug}")
        t0 = time.time()
        r = c.s.post(f"{STUDIO}/tours/{slug}/start", headers={"Origin": STUDIO})
        m = re.search(r"/w/([0-9a-f-]{36})", r.url)
        check(f"tour {slug} started: workspace {m and m.group(1)[:8]}", bool(m), plain(r.text)[:300])
        pid = m.group(1)
        made.append(pid)
        page = c.s.get(f"{STUDIO}/w/{pid}").text
        rid = re.search(r'/tours/run/(\d+)/panel', page)
        check("the workspace page carries the tour panel", bool(rid))
        rid = rid.group(1)
        R = f"{STUDIO}/tours/run/{rid}"
        n = len(re.findall(r"<span class=\"[^\"]*\" title=\"", c.s.get(f"{R}/panel").text.split('class="tour-progress"')[1].split("</div>")[0]))
        for i in range(n):
            p = c.s.post(f"{R}/step", data={"step": i}, headers={**hx, "HX-Current-URL": f"{STUDIO}/nowhere"})
            p = c.s.get(f"{R}/panel", headers=hx).text
            ok, detail, title = panel_state(p)
            lh = re.search(r"/lh/(\w+)", c.s.get(f"{STUDIO}/w/{pid}").text)
            if lh and not authorized:        # reports: authorize once (Superset shows the database to people with a lakehouse)
                c.lh, until, rows, err = lh.group(1), time.time() + 60, None, ""
                while rows is None and time.time() < until:
                    rows, err = c.superset_query(c.s, c.user, "SELECT 1 AS ok")
                    if rows is None:
                        time.sleep(5)        # (a new workspace's roles take some seconds)
                check("Superset authorized for the dev user", rows is not None, str(err))
                authorized = True
            has_do = "/do\"" in p
            if not ok and has_do:
                d = c.s.post(f"{R}/do", headers=hx).text
                ok, detail, _ = panel_state(d)
                say(f"step {i + 1} {title!r}: did it → {detail[:160]}")
            deadline = time.time() + STEP_MINUTES * 60
            idle = 0                         # checks in a row with nothing running: the step failed
            while not ok and has_do and time.time() < deadline and idle < 3:
                time.sleep(15)
                ok, detail, _ = panel_state(c.s.post(f"{R}/check", headers=hx).text)
                idle = 0 if detail.endswith("…") else idle + 1
            if "/check\"" not in p:          # a step without a check (reading only)
                ok = True
            check(f"step {i + 1}/{n} {title}: {detail[:200]}", ok, detail)
        c.s.post(f"{R}/exit", data={"finished": "1"}, headers=hx)
        say(f"tour {slug} done in {int(time.time() - t0)}s")


if __name__ == "__main__":
    main()
