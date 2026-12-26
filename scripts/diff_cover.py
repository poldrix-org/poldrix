#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-only
"""Enforce minimum line coverage on changed Python lines (default >= 80%).

Compares a coverage.py JSON report (`pytest --cov=... --cov-report=json:coverage.json`)
against `git diff --unified=0 <base>...HEAD`. Zero third-party dependencies.
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")


def parse_diff_added_lines(diff_text: str) -> dict[str, set[int]]:
    """Return {repo_rel_path: {1-based added/modified line numbers}} from a unified=0 git diff."""
    changed: dict[str, set[int]] = {}
    cur_file: str | None = None
    for line in diff_text.splitlines():
        if line.startswith("+++ b/"):
            cur_file = line[6:].strip()
            continue
        if line.startswith("+++ "):
            cur_file = None
            continue
        if cur_file and line.startswith("@@ "):
            m = HUNK_RE.match(line)
            if not m:
                continue
            start = int(m.group(1))
            count = int(m.group(2)) if m.group(2) is not None else 1
            if count > 0:
                changed.setdefault(cur_file, set()).update(range(start, start + count))
    return changed


def evaluate_diff_coverage(
    cov_data: dict,
    changed_lines: dict[str, set[int]],
    prefixes: tuple[str, ...] = ("studio/app/", "images/", "scripts/", "deploy/host/"),
) -> tuple[int, int, dict[str, tuple[int, int, list[int]]]]:
    """Compute (covered_changed, total_executable_changed, per_file_details)."""
    files = cov_data.get("files") or {}
    # Normalize coverage keys (strip leading /srv/ or absolute repo prefix)
    norm_cov: dict[str, dict] = {}
    for k, v in files.items():
        nk = k.replace("\\", "/")
        for marker in ("/srv/studio/", "/srv/", "./"):
            if nk.startswith(marker):
                if marker == "/srv/studio/" and not nk[len(marker):].startswith("studio/"):
                    nk = "studio/" + nk[len(marker):]
                else:
                    nk = nk[len(marker):]
        if nk.startswith("app/"):
            nk = "studio/" + nk
        norm_cov[nk] = v

    covered = 0
    total = 0
    details: dict[str, tuple[int, int, list[int]]] = {}
    for rel, lines in sorted(changed_lines.items()):
        if not rel.endswith(".py") or not rel.startswith(prefixes):
            continue
        entry = norm_cov.get(rel)
        if not entry:
            continue
        executed = set(entry.get("executed_lines") or [])
        missing = set(entry.get("missing_lines") or [])
        executable = executed | missing
        hit_exec = sorted(lines & executable)
        if not hit_exec:
            continue
        f_cov = sum(1 for ln in hit_exec if ln in executed)
        f_miss = [ln for ln in hit_exec if ln not in executed]
        covered += f_cov
        total += len(hit_exec)
        details[rel] = (f_cov, len(hit_exec), f_miss)
    return covered, total, details


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--coverage-json", required=True, help="Path to coverage.py JSON output")
    ap.add_argument("--base", default="main", help="Git base ref (default: main)")
    ap.add_argument("--min-pct", type=float, default=80.0, help="Minimum changed-line coverage %% (default: 80)")
    args = ap.parse_args()

    diff_text = subprocess.check_output(
        ["git", "diff", "--unified=0", f"{args.base}...HEAD", "--", "*.py"],
        text=True,
    )
    changed = parse_diff_added_lines(diff_text)
    cov_data = json.loads(Path(args.coverage_json).read_text(encoding="utf-8"))
    covered, total, details = evaluate_diff_coverage(cov_data, changed)
    if total == 0:
        print("diff-cover: 0 executable changed lines in tracked Python paths (PASS)")
        return 0
    pct = (covered / total) * 100.0
    print(f"diff-cover: {covered}/{total} changed executable lines covered ({pct:.1f}%, min {args.min_pct:.1f}%)")
    for rel, (fc, ft, fmiss) in details.items():
        fpct = (fc / ft) * 100.0
        miss_str = f" missed={fmiss[:10]}" if fmiss else ""
        print(f"  {rel}: {fc}/{ft} ({fpct:.1f}%){miss_str}")
    if pct < args.min_pct:
        print(f"✗ diff-cover {pct:.1f}% is below {args.min_pct:.1f}%", file=sys.stderr)
        return 1
    print("✓ diff-cover gate passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
