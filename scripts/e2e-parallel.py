#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run e2e sections side by side: each in its own process, with its own pair of test users and its own workspace
(tests/studio_e2e.py claims a free pair: at most 4 runs at once).

    scripts/e2e-parallel.py copy_job governance rest_cli automl            # 3 at a time (default)
    scripts/e2e-parallel.py -j 4 --log-dir /tmp/e2e copy_job,governance
    scripts/e2e-parallel.py --all --retry --json /tmp/e2e/results.json     # every section but long_run

Sections that change the platform for everyone, or wait for the clock, run on their own after the others (ALONE).
Prints one line per section as it ends ("<section> <result> <passed checks> <first failure>"), then exits 1 if any
failed. A result is passed, failed, untested (this server lacks what it needs: exit 77) or, with --retry, flaky (failed, then
passed on its own). --json writes them to a file, with the commit they ran from (scripts/release-check.py reads it). Every section has a hard time limit (--timeout minutes, default 25)."""
import argparse
import ast
import concurrent.futures as cf
import json
import os
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ALONE = {"run_limits", "schedule", "long_run", "schedules_fire", "table_maintenance", "query_limits", "history_admin",
         "cdc", "streaming_alerts", "tenant_settings", "downloads_everywhere", "pages"}  # (pages: it times them; cdc: drops every replication slot of the test sources; streaming_alerts restarts Studio; tenant_settings and downloads_everywhere switch features off for everyone)


LEFT_OUT = {"long_run"}                     # --all without these (100 minutes)
RESULTS = {0: "passed", 77: "untested"}


def every_section() -> list[str]:
    """The suite's own lists, read without importing it (it needs the packages uv brings)."""
    tree = ast.parse(open(os.path.join(ROOT, "tests", "studio_e2e.py")).read())
    lists = {t.id: ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign) for t in n.targets
             if isinstance(t, ast.Name) and t.id in ("SECTIONS", "EXTRA")}
    return [s for s in dict.fromkeys(lists["SECTIONS"] + lists["EXTRA"]) if s not in LEFT_OUT]


def run(section: str, log_dir: str, timeout: int, again: bool = False) -> dict:
    t0 = time.time()
    log = os.path.join(log_dir, f"e2e-{section}{'-again' if again else ''}.log")
    with open(log, "w") as f:
        try:
            code = subprocess.run(["uv", "run", "--quiet", "tests/studio_e2e.py", "--only", section], cwd=ROOT,
                                  stdout=f, stderr=subprocess.STDOUT, timeout=timeout * 60).returncode
        except subprocess.TimeoutExpired:
            code = 124
    lines = open(log, errors="replace").read().splitlines()
    fails = [ln for ln in lines if ln.startswith("✗")]
    why = [ln for ln in lines if ln.startswith("∅")]
    first = fails[0] if fails else "timed out" if code == 124 else why[0] if why else (lines[-1] if code and lines else "")
    times = {m[1]: int(m[2]) for ln in lines if (m := re.match(r"⏱ (.+) (\d+)$", ln))}
    return {**({"ms": times} if times else {}), "section": section, "result": RESULTS.get(code, "failed"), "passed": sum(ln.startswith("✓") for ln in lines),
            "first": re.sub(r"\s+", " ", first)[:300], "minutes": round((time.time() - t0) / 60, 1)}


def git(*a: str) -> str:
    return subprocess.run(["git", *a], cwd=ROOT, capture_output=True, text=True).stdout.strip()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("sections", nargs="*", help="section names (spaces or commas)")
    ap.add_argument("--all", action="store_true", help=f"every section but {', '.join(sorted(LEFT_OUT))}")
    ap.add_argument("-j", type=int, default=3, help="sections at the same time (1-4)")
    ap.add_argument("--log-dir", default=os.environ.get("E2E_LOG_DIR", "/tmp"), help="where each section's log goes")
    ap.add_argument("--timeout", type=int, default=25, help="minutes a section may take")
    ap.add_argument("--retry", action="store_true", help="run what failed once more, one at a time")
    ap.add_argument("--json", help="write the results to this file")
    a = ap.parse_args()
    sections = every_section() if a.all else [s for x in a.sections for s in x.split(",") if s]
    if not sections:
        ap.error("name sections, or --all")
    os.makedirs(a.log_dir, exist_ok=True)
    together, alone = [s for s in sections if s not in ALONE], [s for s in sections if s in ALONE]
    done: dict[str, dict] = {}
    t0 = time.time()

    def show(r: dict) -> None:
        done[r["section"]] = r
        print(f"{r['section']} {r['result']} {r['passed']} ({r['minutes']} min) {r['first']}".rstrip(), flush=True)
    with cf.ThreadPoolExecutor(max(1, min(a.j, 4))) as ex:
        for fut in cf.as_completed([ex.submit(run, s, a.log_dir, a.timeout) for s in together]):
            show(fut.result())
    for s in alone:
        show(run(s, a.log_dir, a.timeout))
    if a.retry:
        for s in [s for s, r in done.items() if r["result"] == "failed"]:
            r, before = run(s, a.log_dir, a.timeout, again=True), done[s]
            show({**r, "result": "flaky", "first": before["first"]} if r["result"] == "passed" else r)
    count = {k: sum(r["result"] == k for r in done.values()) for k in ("passed", "flaky", "untested", "failed")}
    print(f"{len(done)} section(s) in {(time.time() - t0) / 60:.1f} min: " + ", ".join(f"{n} {k}" for k, n in count.items() if n or k == "failed"), flush=True)
    if a.json:
        out = {"commit": git("rev-parse", "HEAD"), "changed": bool(git("status", "--porcelain", "--untracked-files=no")), "complete": bool(a.all),
               "started": int(t0), "minutes": round((time.time() - t0) / 60, 1), "sections": done}
        with open(a.json + ".part", "w") as f:
            json.dump(out, f, indent=1, ensure_ascii=False)
        os.replace(a.json + ".part", a.json)
    return 1 if count["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
