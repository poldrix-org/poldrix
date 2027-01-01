#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""May this version be released? Only with a full end-to-end pass of exactly this commit.

    scripts/release-check.py results.json                       # written by scripts/nightly-e2e.py or e2e-parallel.py --all --json
    scripts/release-check.py results.json --accept mssql_cdc,sql_server    # sections that couldn't be tested, looked at and accepted

Refuses when the run was of another commit or of changed files, left sections out, ran against a Studio that isn't this
commit's, is older than --max-days, or has a failed section; and when sections couldn't be tested that --accept doesn't name."""
import argparse
import json
import subprocess
import sys
import time


def problems(run: dict, commit: str, accept: set[str], max_days: float = 7, now: float | None = None) -> list[str]:
    out = []
    if run.get("commit") != commit:
        out.append(f"the run was of {str(run.get('commit'))[:8]}, this is {commit[:8]}")
    if run.get("changed"):
        out.append("the run's checkout had changes that aren't committed")
    if not run.get("complete"):
        out.append("the run didn't include every section (--all)")
    if run.get("same_studio") is not True:
        out.append("the run doesn't say that the Studio it tested was this commit's (scripts/nightly-e2e.py checks that)")
    if (now or time.time()) - run.get("started", 0) > max_days * 86400:
        out.append(f"the run is older than {max_days:g} days")
    parts = {**run.get("sections", {}), **run.get("more", {})}
    if not parts:
        out.append("the run has no results")
    failed = sorted(k for k, r in parts.items() if r["result"] == "failed")
    if failed:
        out.append("failed: " + ", ".join(failed))
    untested = sorted(k for k, r in parts.items() if r["result"] == "untested" and k not in accept)
    if untested:
        out.append("not tested: " + ", ".join(untested) + " (test them elsewhere, or name them in --accept)")
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results")
    ap.add_argument("--accept", default="", help="comma-separated sections that may stay untested")
    ap.add_argument("--max-days", type=float, default=7)
    ap.add_argument("--commit", default="HEAD", help="what is to be released (default: HEAD)")
    a = ap.parse_args()
    commit = subprocess.run(["git", "rev-parse", "--verify", a.commit + "^{commit}"], capture_output=True, text=True, check=True).stdout.strip()
    with open(a.results) as f:
        run = json.load(f)
    bad = problems(run, commit, {s.strip() for s in a.accept.split(",") if s.strip()}, a.max_days)
    for b in bad:
        print("✗ " + b)
    flaky = sorted(k for k, r in run.get("sections", {}).items() if r["result"] == "flaky")
    if flaky:
        print("· passed only the second time: " + ", ".join(flaky))
    print("✗ not ready to release" if bad else f"✓ {commit[:8]} passed every end-to-end test: ready to release")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
