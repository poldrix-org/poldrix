#!/usr/bin/env python3
"""Migrate legacy Superset reports in Studio's database to Poldrix Native Reports.

Uses the exact same strict validation (`nativereports._validate_convertible`) and atomic
conversion (`nativereports.convert_definition_atomic`) as the Studio web UI so nothing is
silently dropped or partially written.

Usage (from repo root, or with Studio's venv / container):
    python3 scripts/migrate_reports_to_native.py --dry-run
    python3 scripts/migrate_reports_to_native.py --keep-superset
    python3 scripts/migrate_reports_to_native.py --replace
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

for _p in ("/srv/studio", str(Path(__file__).resolve().parent.parent / "studio")):
    if Path(_p).is_dir() and _p not in sys.path:
        sys.path.insert(0, _p)

from app import db, nativereports as nr, reportdefs as rd, reports as rpt


async def run(dry_run: bool, replace: bool, only_ids: set[int] | None):
    nr._ensure_tables()
    rows = db.q("select project_id, dashboard_id, title, created_by, created_at from reports order by dashboard_id")
    legacy = [r for r in rows if not nr.is_native(r["dashboard_id"]) and (not only_ids or r["dashboard_id"] in only_ids)]
    if not legacy:
        print("No legacy Superset reports to migrate.")
        return 0
    ids = [r["dashboard_id"] for r in legacy]
    got = await rpt._sync_answer({"report_export": ids})
    reps = (got or {}).get("reports") or {}
    ok_reports, ok_charts, failures = 0, 0, []
    for r in legacy:
        did = r["dashboard_id"]
        raw = reps.get(str(did))
        if not raw:
            failures.append((did, r["title"], "Missing in Superset export"))
            continue
        try:
            defn = rd.text_of(raw)
            nr._validate_convertible(defn)
        except Exception as e:
            failures.append((did, r["title"], str(e)))
            continue
        n_charts = len(defn.get("charts") or {})
        if dry_run:
            print(f"[DRY-RUN OK] #{did:4d} {r['title']:32s} ({n_charts:2d} charts)")
        else:
            res = nr.convert_definition_atomic(
                r["project_id"], did, r["title"], r["created_by"] or "migrator", r["created_at"], defn, replace=replace,
            )
            mode = "IN-PLACE" if replace else f"COPIED -> #{res['dashboard_id']}"
            print(f"[MIGRATED {mode}] #{did:4d} {r['title']:32s} ({n_charts:2d} charts)")
        ok_reports += 1
        ok_charts += n_charts

    print(f"\nSUMMARY: {ok_reports}/{len(legacy)} reports ({ok_charts} charts) OK, {len(failures)} failed")
    for f in failures:
        print("  FAIL:", f)
    return 1 if failures else 0


def main():
    ap = argparse.ArgumentParser(description="Migrate legacy Superset reports to Poldrix Native Reports")
    ap.add_argument("--dry-run", action="store_true", help="Export and validate convertibility without modifying Studio DB")
    ap.add_argument("--replace", action="store_true", help="Convert each report ID in-place (cannot be undone; preserves URLs/shares/subs)")
    ap.add_argument("--keep-superset", action="store_true", help="Create native copies alongside legacy Superset reports")
    ap.add_argument("--ids", default="", help="Optional comma-separated dashboard IDs to migrate")
    args = ap.parse_args()
    if not args.dry_run and not args.replace and not args.keep_superset:
        ap.error("Specify --dry-run, --replace, or --keep-superset")
    only = {int(x) for x in args.ids.split(",") if x.strip()} if args.ids else None
    sys.exit(asyncio.run(run(args.dry_run, args.replace, only)))


if __name__ == "__main__":
    main()
