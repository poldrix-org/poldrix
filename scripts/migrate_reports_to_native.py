#!/usr/bin/env python3
"""Migrate legacy Superset reports in Studio's database to Poldrix Native Reports.

Preserves workspace ownership, titles, charts, 12-column layouts, refresh schedules,
filters, brands, folders, marks, shares, and subscriptions. Supports --dry-run to
validate SQL compilation of every chart before writing anything.

Usage (inside Studio container):
    python3 /srv/scripts/migrate_reports_to_native.py --dry-run
    python3 /srv/scripts/migrate_reports_to_native.py --replace
    python3 /srv/scripts/migrate_reports_to_native.py --keep-superset
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

for _p in ("/srv/studio", str(Path(__file__).resolve().parent.parent / "studio")):
    if Path(_p).is_dir() and _p not in sys.path:
        sys.path.insert(0, _p)

from app import db, nativereports as nr, reportdefs as rd, reports as rpt


def _migrate_one_in_place(pid: str, old_dash_id: int, title: str, created_by: str, created_at: float,
                          defn: dict, replace: bool) -> dict:
    """Convert a single exported Superset report definition into a Native Report.

    If `replace=True`, updates the existing report ID in-place (preserving existing URLs,
    folders, marks, item shares, and report subscriptions!). If `replace=False`, creates a
    new native report alongside the legacy Superset report with "(Native)" suffix.
    """
    nr._ensure_tables()
    if replace:
        dash_id = int(old_dash_id)
    else:
        with db.conn() as c:
            dash_id = nr._next_dashboard_id(c)
        title = f"{title} (Native)"

    now = db.now()
    with db.conn() as c:
        c.execute(
            "insert or replace into native_reports "
            "(dashboard_id, project_id, title, settings_json, layout_json, css, created_by, created_at, updated_at) "
            "values (?,?,?,?,?,?,?,?,?)",
            (dash_id, pid, title, "{}", "{}", "", created_by or "migrator", created_at or now, now),
        )
        if not replace:
            c.execute(
                "insert or ignore into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
                (pid, dash_id, title, created_by or "migrator", now),
            )

    # Clear any prior native_charts on this id (makes re-running idempotent!)
    db.x("delete from native_charts where dashboard_id=?", dash_id)
    chart_ids_by_name: dict[str, int] = {}
    for cname, spec in (defn.get("charts") or {}).items():
        viz = str(spec.get("type") or "table")
        table_ref = str(spec.get("table") or "")
        params = nr._clean_params(viz, spec.get("params") or {})
        cid = int(db.x(
            "insert into native_charts (dashboard_id, name, viz_type, table_ref, params_json, created_at, updated_at) "
            "values (?,?,?,?,?,?,?)",
            dash_id, cname, viz, table_ref, json.dumps(params), now, now,
        ))
        chart_ids_by_name[cname] = cid

    raw_layout = json.loads(json.dumps(defn.get("layout") or {}))
    for k, n in list(raw_layout.items()):
        if not isinstance(n, dict):
            continue
        if n.get("type") == "CHART":
            m = n.get("meta") or {}
            cname = m.pop("chart", None)
            if cname in chart_ids_by_name:
                m["chartId"] = chart_ids_by_name[cname]
                m["sliceName"] = cname
                n["meta"] = m
            else:
                del raw_layout[k]
        elif n.get("type") == "HEADER":
            n.setdefault("meta", {})["text"] = title

    settings = dict(defn.get("settings") or {})
    css = str(settings.pop("css", "") or "")
    db.x("update native_reports set settings_json=?, layout_json=?, css=?, updated_at=? where dashboard_id=?",
         json.dumps(settings), json.dumps(raw_layout), css, db.now(), dash_id)
    nr.place_charts(dash_id)
    return {"old_id": old_dash_id, "new_id": dash_id, "title": title, "charts": len(chart_ids_by_name)}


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
        except Exception as e:
            failures.append((did, r["title"], f"Export error: {e}"))
            continue
        # Validate every single chart compiles cleanly to SQL
        chart_errs = []
        for cname, spec in (defn.get("charts") or {}).items():
            try:
                nr.compile_chart_sql(spec.get("table") or "", spec.get("type") or "table", spec.get("params") or {})
            except Exception as e:
                chart_errs.append(f"{cname} ({spec.get('type')}): {e}")
        if chart_errs:
            failures.append((did, r["title"], "; ".join(chart_errs)))
            continue
        n_charts = len(defn.get("charts") or {})
        if dry_run:
            print(f"[DRY-RUN OK] #{did:4d} {r['title']:32s} ({n_charts:2d} charts)")
        else:
            res = _migrate_one_in_place(r["project_id"], did, r["title"], r["created_by"], r["created_at"], defn, replace=replace)
            mode = "IN-PLACE" if replace else f"COPIED -> #{res['new_id']}"
            print(f"[MIGRATED {mode}] #{did:4d} {r['title']:32s} ({n_charts:2d} charts)")
        ok_reports += 1
        ok_charts += n_charts

    print(f"\nSUMMARY: {ok_reports}/{len(legacy)} reports ({ok_charts} charts) OK, {len(failures)} failed")
    for f in failures:
        print("  FAIL:", f)
    return 1 if failures else 0


def main():
    ap = argparse.ArgumentParser(description="Migrate legacy Superset reports to Poldrix Native Reports")
    ap.add_argument("--dry-run", action="store_true", help="Export and validate SQL compilation without modifying Studio DB")
    ap.add_argument("--replace", action="store_true", help="Convert each report ID in-place (preserves URLs, shares, folders, subscriptions)")
    ap.add_argument("--keep-superset", action="store_true", help="Create native copies alongside legacy Superset reports")
    ap.add_argument("--ids", default="", help="Optional comma-separated dashboard IDs to migrate")
    args = ap.parse_args()
    if not args.dry_run and not args.replace and not args.keep_superset:
        ap.error("Specify --dry-run, --replace, or --keep-superset")
    only = {int(x) for x in args.ids.split(",") if x.strip()} if args.ids else None
    sys.exit(asyncio.run(run(args.dry_run, args.replace, only)))


if __name__ == "__main__":
    main()
