#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Run e2e sections side by side: each in its own process, with its own pair of test users and its own workspace
(tests/studio_e2e.py claims a free pair: at most 4 runs at once).

    scripts/e2e-parallel.py copy_job governance rest_cli automl            # 3 at a time (default)
    scripts/e2e-parallel.py -j 4 --log-dir /tmp/e2e copy_job,governance

Sections that change the platform for everyone, or wait for the clock, run on their own after the others (ALONE).
Prints one line per section as it ends ("<section> exit <code> <passed checks> <first failure>"), then exits 1 if any
failed. Every section has a hard time limit (--timeout minutes, default 25)."""
import argparse
import concurrent.futures as cf
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ALONE = {"run_limits", "schedule", "long_run", "schedules_fire", "table_maintenance", "query_limits", "history_admin",
         "cdc", "streaming_alerts", "tenant_settings", "downloads_everywhere"}  # (cdc: drops every replication slot of the test sources; streaming_alerts restarts Studio; tenant_settings and downloads_everywhere switch features off for everyone)


def run(section: str, log_dir: str, timeout: int) -> tuple[str, int, int, str, float]:
    t0 = time.time()
    log = os.path.join(log_dir, f"e2e-{section}.log")
    with open(log, "w") as f:
        try:
            code = subprocess.run(["uv", "run", "--quiet", "tests/studio_e2e.py", "--only", section], cwd=ROOT,
                                  stdout=f, stderr=subprocess.STDOUT, timeout=timeout * 60).returncode
        except subprocess.TimeoutExpired:
            code = 124
    text = open(log, errors="replace").read()
    fails = [ln for ln in text.splitlines() if ln.startswith("✗")]
    return section, code, text.count("✓"), (fails[0][:300] if fails else ("timed out" if code == 124 else "")), time.time() - t0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("sections", nargs="+", help="section names (spaces or commas)")
    ap.add_argument("-j", type=int, default=3, help="sections at the same time (1-4)")
    ap.add_argument("--log-dir", default=os.environ.get("E2E_LOG_DIR", "/tmp"), help="where each section's log goes")
    ap.add_argument("--timeout", type=int, default=25, help="minutes a section may take")
    a = ap.parse_args()
    sections = [s for x in a.sections for s in x.split(",") if s]
    os.makedirs(a.log_dir, exist_ok=True)
    together, alone = [s for s in sections if s not in ALONE], [s for s in sections if s in ALONE]
    bad, t0 = 0, time.time()

    def show(r):
        nonlocal bad
        s, code, ok, fail, took = r
        bad += code != 0
        print(f"{s} exit {code} {ok} ({took / 60:.1f} min) {fail}".rstrip(), flush=True)
    with cf.ThreadPoolExecutor(max(1, min(a.j, 4))) as ex:
        for fut in cf.as_completed([ex.submit(run, s, a.log_dir, a.timeout) for s in together]):
            show(fut.result())
    for s in alone:
        show(run(s, a.log_dir, a.timeout))
    print(f"{len(sections)} section(s) in {(time.time() - t0) / 60:.1f} min, {bad} failed", flush=True)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
