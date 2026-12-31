"""Native Poldrix Reports: Studio-owned reports stored in SQLite and rendered directly in Studio
with Apache ECharts, querying Trino (as the signed-in viewer, under Lakekeeper/OPA RLS & CLS)
and RisingWave (live eventhouse views) with zero iframes and zero Superset dependency.

Coexists cleanly with legacy Superset dashboards (`is_native(dash_id)`): native report IDs
start at 100001 so they share the exact same `reports` table, URLs, folders, marks, shares,
subscriptions, alerts, usage tracking, recycle bin, and MCP tools without ID collisions."""
from __future__ import annotations

import csv
import datetime as _dt
import decimal
import io
import json
import re
import sqlite3
import time
from typing import Any

from . import config, db, lakefiles, realtime as rt, semantic, services as svc
from .auth import User
from .services import ApiError

NATIVE_ID_START = 100001
MAX_ROWS = 10000
MAX_CHARTS = 100

GRAIN_TO_UNIT = {
    "PT1S": "second",
    "PT1M": "minute",
    "PT1H": "hour",
    "P1D": "day",
    "P1W": "week",
    "P1M": "month",
    "P3M": "quarter",
    "P1Y": "year",
}

ALLOWED_AGGS = {"SUM", "AVG", "COUNT", "MIN", "MAX", "COUNT_DISTINCT"}
SIMPLE_OPS = {"==", "=", "!=", "<>", ">", ">=", "<", "<=", "IN", "NOT IN", "IS NULL", "IS NOT NULL", "LIKE", "ILIKE"}

NATIVE_CHART_TYPES = {
    "big_number_total": "Big number (KPI)",
    "bar": "Bar chart",
    "line": "Line over time",
    "area": "Area over time",
    "combo": "Combo (Bar + Line)",
    "pie": "Pie / Donut",
    "funnel": "Funnel",
    "gauge": "Gauge / Target meter",
    "treemap": "Treemap",
    "scatter": "Scatter / Bubble plot",
    "heatmap_v2": "Heatmap",
    "table": "Table",
    "pivot_table_v2": "Pivot matrix",
    "markdown": "Note / Section header",
}


def use_native() -> bool:
    return config.REPORTS_ENGINE != "superset"


def _ensure_tables():
    with db.conn() as c:
        c.execute("""create table if not exists native_reports (
          dashboard_id integer primary key, project_id text not null, title text not null,
          settings_json text not null default '{}', layout_json text not null default '{}',
          css text not null default '', created_by text, created_at real, updated_at real)""")
        c.execute("""create table if not exists native_charts (
          id integer primary key autoincrement, dashboard_id integer not null, name text not null,
          viz_type text not null, table_ref text not null default '',
          params_json text not null default '{}', created_at real, updated_at real)""")
        c.execute("create index if not exists ix_native_charts_dash on native_charts(dashboard_id)")


def is_native(dash_id: int) -> bool:
    _ensure_tables()
    return bool(db.q("select 1 from native_reports where dashboard_id=?", int(dash_id)))


def _next_dashboard_id(c) -> int:
    """Allocate a positive dashboard_id >= NATIVE_ID_START that collides with neither active nor recycled reports."""
    hi = NATIVE_ID_START - 1
    for sql in (
        "select coalesce(max(dashboard_id), 0) from reports",
        "select coalesce(max(dashboard_id), 0) from native_reports",
    ):
        row = c.execute(sql).fetchone()
        if row and row[0]:
            hi = max(hi, int(row[0]))
    try:
        for r in c.execute("select payload from recycle where kind='report'").fetchall():
            try:
                p = json.loads(r[0] or "{}")
                for x in (p.get("rows") or {}).get("reports") or []:
                    hi = max(hi, int(x.get("dashboard_id") or 0))
            except (ValueError, TypeError):
                pass
    except Exception:
        pass
    return hi + 1


def _jload(raw: str | None, default: Any):
    try:
        v = json.loads(raw or "")
    except (ValueError, TypeError):
        return default
    return v if isinstance(v, type(default)) else default


# ── Report CRUD ───────────────────────────────────────────────────────────

def create_report(pid: str, title: str, user: User, settings: dict | None = None,
                  layout: dict | None = None, css: str = "") -> int:
    _ensure_tables()
    title = title.strip()
    if not title or len(title) > 250:
        raise ApiError("Give the report a name (up to 250 characters).")
    now = db.now()
    with db.conn() as c:
        dash_id = _next_dashboard_id(c)
        c.execute(
            "insert into native_reports (dashboard_id, project_id, title, settings_json, layout_json, css, created_by, created_at, updated_at) "
            "values (?,?,?,?,?,?,?,?,?)",
            (dash_id, pid, title, json.dumps(settings or {}), json.dumps(layout or {}), css or "", user.username, now, now),
        )
        c.execute(
            "insert or ignore into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
            (pid, dash_id, title, user.username, now),
        )
    return dash_id


def get_report(dash_id: int) -> dict | None:
    _ensure_tables()
    rows = db.q("select * from native_reports where dashboard_id=?", int(dash_id))
    if not rows:
        return None
    r = rows[0]
    settings = _jload(r["settings_json"], {})
    layout = _jload(r["layout_json"], {})
    charts = list_charts(int(dash_id))
    return {
        "id": r["dashboard_id"],
        "dashboard_id": r["dashboard_id"],
        "project_id": r["project_id"],
        "title": r["title"],
        "dashboard_title": r["title"],
        "settings": settings,
        "layout": layout,
        "position_json": json.dumps(layout),
        "json_metadata": json.dumps(settings),
        "css": r["css"] or "",
        "refresh_frequency": int(settings.get("refresh_frequency") or 0),
        "charts": charts,
        "created_by": r["created_by"],
        "created_at": r["created_at"],
        "updated_at": r["updated_at"],
        "native": True,
    }


def rename_report(dash_id: int, title: str):
    _ensure_tables()
    title = title.strip()
    r = get_report(dash_id)
    if not r:
        return
    layout = r["layout"]
    if isinstance(layout.get("HEADER_ID"), dict):
        layout["HEADER_ID"].setdefault("meta", {})["text"] = title
    db.x("update native_reports set title=?, layout_json=?, updated_at=? where dashboard_id=?",
         title, json.dumps(layout), db.now(), int(dash_id))


def delete_reports(dash_ids: list[int]):
    _ensure_tables()
    for did in dash_ids:
        db.x("delete from native_charts where dashboard_id=?", int(did))
        db.x("delete from native_reports where dashboard_id=?", int(did))


def set_settings(dash_id: int, patch: dict) -> dict:
    r = get_report(dash_id)
    if r is None:
        raise ApiError("Report not found.")
    settings = {**r["settings"], **patch}
    db.x("update native_reports set settings_json=?, updated_at=? where dashboard_id=?",
         json.dumps(settings), db.now(), int(dash_id))
    return settings


def set_refresh(dash_id: int, seconds: int) -> int:
    sec = max(0, min(int(seconds), 86400))
    set_settings(dash_id, {"refresh_frequency": sec})
    return sec


def set_layout(dash_id: int, layout: dict) -> dict:
    if not isinstance(layout, dict):
        raise ApiError("Layout must be a JSON object.")
    r = get_report(dash_id)
    if r is None:
        raise ApiError("Report not found.")
    db.x("update native_reports set layout_json=?, updated_at=? where dashboard_id=?",
         json.dumps(layout), db.now(), int(dash_id))
    return layout


# ── Chart CRUD & Layout ───────────────────────────────────────────────────

def _chart_row(row: dict) -> dict:
    params = _jload(row["params_json"], {})
    return {
        "id": row["id"],
        "dashboard_id": row["dashboard_id"],
        "name": row["name"],
        "slice_name": row["name"],
        "viz_type": row["viz_type"],
        "table_ref": row["table_ref"] or "",
        "params": params,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def list_charts(dash_id: int) -> list[dict]:
    _ensure_tables()
    return [_chart_row(r) for r in db.q("select * from native_charts where dashboard_id=? order by id", int(dash_id))]


def get_chart(dash_id: int, chart_id: int) -> dict | None:
    _ensure_tables()
    rows = db.q("select * from native_charts where dashboard_id=? and id=?", int(dash_id), int(chart_id))
    return _chart_row(rows[0]) if rows else None


def _clean_params(viz_type: str, params: dict) -> dict:
    from . import reports as rpt
    p = dict(params or {})
    if rpt.is_kpi(viz_type):
        p = {"show_metric_name": False, **p}
    p = rpt.monthly_tooltip(p)
    return p


def create_chart(dash_id: int, name: str, viz_type: str, table_ref: str, params: dict) -> int:
    _ensure_tables()
    r = get_report(dash_id)
    if r is None:
        raise ApiError("Report not found.")
    if len(r["charts"]) >= MAX_CHARTS:
        raise ApiError(f"A report can have at most {MAX_CHARTS} charts.")
    name = (name or "Chart").strip()[:250] or "Chart"
    p = _clean_params(viz_type, params)
    now = db.now()
    cid = db.x(
        "insert into native_charts (dashboard_id, name, viz_type, table_ref, params_json, created_at, updated_at) "
        "values (?,?,?,?,?,?,?)",
        int(dash_id), name, viz_type, table_ref or "", json.dumps(p), now, now,
    )
    place_charts(dash_id)
    return int(cid)


def update_chart(dash_id: int, chart_id: int, *, name: str | None = None, viz_type: str | None = None,
                 table_ref: str | None = None, params: dict | None = None,
                 width: int | None = None, height: int | None = None) -> dict:
    c = get_chart(dash_id, chart_id)
    if c is None:
        raise ApiError("That chart isn't on this report.")
    new_name = (name.strip()[:250] if name is not None else c["name"]) or c["name"]
    new_viz = viz_type if viz_type is not None else c["viz_type"]
    new_table = table_ref if table_ref is not None else c["table_ref"]
    new_params = _clean_params(new_viz, params if params is not None else c["params"])
    db.x(
        "update native_charts set name=?, viz_type=?, table_ref=?, params_json=?, updated_at=? where dashboard_id=? and id=?",
        new_name, new_viz, new_table, json.dumps(new_params), db.now(), int(dash_id), int(chart_id),
    )
    # Keep sliceName in layout in sync
    r = get_report(dash_id)
    if r and r["layout"]:
        layout = r["layout"]
        for node in layout.values():
            if isinstance(node, dict) and node.get("type") == "CHART" and (node.get("meta") or {}).get("chartId") == int(chart_id):
                node["meta"]["sliceName"] = new_name
        set_layout(dash_id, layout)
    if width is not None or height is not None:
        resize_chart(dash_id, chart_id, width or _chart_width(dash_id, chart_id), height or 0)
    return get_chart(dash_id, chart_id)


def _chart_width(dash_id: int, chart_id: int) -> int:
    from . import reports as rpt
    r = get_report(dash_id)
    if r:
        for node in (r["layout"] or {}).values():
            if isinstance(node, dict) and node.get("type") == "CHART" and (node.get("meta") or {}).get("chartId") == int(chart_id):
                return int((node.get("meta") or {}).get("width") or rpt.CHART_WIDTH)
    return rpt.CHART_WIDTH


def duplicate_chart(dash_id: int, chart_id: int) -> dict:
    c = get_chart(dash_id, chart_id)
    if c is None:
        raise ApiError("That chart isn't on this report.")
    new_id = create_chart(dash_id, f"{c['name']} (copy)", c["viz_type"], c["table_ref"], dict(c["params"]))
    return get_chart(dash_id, new_id)


def delete_chart(dash_id: int, chart_id: int) -> bool:
    c = get_chart(dash_id, chart_id)
    if c is None:
        return False
    db.x("delete from native_charts where dashboard_id=? and id=?", int(dash_id), int(chart_id))
    place_charts(dash_id)
    return True


def place_charts(dash_id: int) -> dict:
    from . import reports as rpt
    r = get_report(dash_id)
    if r is None:
        return {}
    charts = {c["id"]: c["name"] for c in r["charts"]}
    kpis = {c["id"] for c in r["charts"] if rpt.is_kpi(c["viz_type"])}
    pos = rpt.layout_with(r["layout"], charts, r["title"], kpis)
    if pos is not None:
        # Keep non-KPI charts out of top KPI-only rows so KPI tiles stay sleek and compact
        grid = (pos.get("GRID_ID") or {}).get("children") or []
        for idx, rk in enumerate(list(grid)):
            row = pos.get(rk)
            if not isinstance(row, dict) or row.get("type") != "ROW":
                continue
            kids = row.get("children") or []
            kpi_kids = [c for c in kids if (pos.get(c, {}).get("meta") or {}).get("chartId") in kpis]
            other_kids = [c for c in kids if c not in kpi_kids]
            if kpi_kids and other_kids:
                row["children"] = kpi_kids
                rid = "ROW-" + rpt.secrets_token()
                parents = row.get("parents") or ["ROOT_ID", "GRID_ID"]
                pos[rid] = {"type": "ROW", "id": rid, "children": other_kids, "parents": parents,
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
                for c in other_kids:
                    pos[c]["parents"] = parents + [rid]
                grid.insert(idx + 1, rid)
        set_layout(dash_id, pos)
        return pos
    return r["layout"]


def move_chart(dash_id: int, chart_id: int, row: int, position: int = 0) -> dict:
    from . import reports as rpt
    place_charts(dash_id)
    r = get_report(dash_id)
    if r is None:
        raise ApiError("Report not found.")
    pos = rpt.moved(r["layout"], int(chart_id), int(row), int(position))
    set_layout(dash_id, pos)
    return pos


def resize_chart(dash_id: int, chart_id: int, width: int, height: int = 0) -> dict:
    from . import reports as rpt
    place_charts(dash_id)
    r = get_report(dash_id)
    if r is None:
        raise ApiError("Report not found.")
    pos = rpt.resized(r["layout"], int(chart_id), int(width), int(height))
    set_layout(dash_id, pos)
    return pos


def layout_rows(dash_id: int) -> list[list[dict]]:
    """Ordered grid rows for rendering: [[{"chart_id": int, "width": int, "height": int}, ...], ...]."""
    from . import reports as rpt
    pos = place_charts(dash_id)
    r = get_report(dash_id)
    if not r:
        return []
    by_id = {c["id"]: c for c in r["charts"]}
    rows = []
    seen = set()
    grid_kids = (pos.get("GRID_ID") or {}).get("children") or []
    for rk in grid_kids:
        node = pos.get(rk)
        if not isinstance(node, dict):
            continue
        if node.get("type") == "ROW":
            row_items = []
            for ck in node.get("children") or []:
                cn = pos.get(ck)
                if not isinstance(cn, dict) or cn.get("type") != "CHART":
                    continue
                meta = cn.get("meta") or {}
                cid = meta.get("chartId")
                if cid in by_id:
                    seen.add(cid)
                    row_items.append({
                        "chart_id": cid,
                        "width": max(1, min(int(meta.get("width") or rpt.CHART_WIDTH), rpt.GRID_COLUMNS)),
                        "height": max(12, min(int(meta.get("height") or (rpt.KPI_HEIGHT if rpt.is_kpi(by_id[cid]["viz_type"]) else rpt.CHART_HEIGHT)), 200)),
                    })
            if row_items:
                rows.append(row_items)
        elif node.get("type") == "CHART":
            meta = node.get("meta") or {}
            cid = meta.get("chartId")
            if cid in by_id:
                seen.add(cid)
                rows.append([{
                    "chart_id": cid,
                    "width": max(1, min(int(meta.get("width") or rpt.GRID_COLUMNS), rpt.GRID_COLUMNS)),
                    "height": max(12, min(int(meta.get("height") or rpt.CHART_HEIGHT), 200)),
                }])
    # Safety net for any unplaced charts
    leftover = [cid for cid in by_id if cid not in seen]
    for cid in leftover:
        rows.append([{"chart_id": cid, "width": rpt.CHART_WIDTH,
                      "height": rpt.KPI_HEIGHT if rpt.is_kpi(by_id[cid]["viz_type"]) else rpt.CHART_HEIGHT}])
    return rows


# ── Governance / Metadata / Definitions Bridges ───────────────────────────

def tables_of(dash_id: int) -> list[str]:
    return sorted({c["table_ref"] for c in list_charts(dash_id) if c["table_ref"] and c["table_ref"].count(".") == 2})


def forms_and_tables(dash_id: int) -> tuple[list[dict], dict[int, str]]:
    """Return (charts_with_forms, {synthetic_ds_id: table_ref}) matching reportnumbers.of()."""
    charts = list_charts(dash_id)
    tbl_ids: dict[str, int] = {}
    id_tbls: dict[int, str] = {}
    out = []
    for c in charts:
        t = c["table_ref"]
        ds_id = 0
        if t and t.count(".") == 2:
            if t not in tbl_ids:
                ds_id = len(tbl_ids) + 1
                tbl_ids[t] = ds_id
                id_tbls[ds_id] = t
            else:
                ds_id = tbl_ids[t]
        form = {"viz_type": c["viz_type"], "datasource": f"{ds_id}__table" if ds_id else "", **c["params"]}
        out.append({"id": c["id"], "name": c["name"], "form": form})
    return out, id_tbls


def report_spec_for_ui(dash_id: int, pid: str) -> dict:
    """Full client-side spec for report_native.html, following the exact same brand cascade as Apps:
    workspace domain brand (brands.of_workspace) -> platform company theme (appguides.theme)."""
    from . import appguides, brands
    r = get_report(dash_id)
    if r is None:
        raise ApiError("Report not found.")
    rows = layout_rows(dash_id)
    b = brands.of_workspace(pid)
    if b is not None:
        brand_info = {
            "name": b.get("name") or "",
            "primary": b.get("primary") or "",
            "background": b.get("background") or "",
            "secondary_background": b.get("secondary_background") or "",
            "text": b.get("text") or "",
            "base": b.get("base") or "",
            "font": brands.CSS_FONTS.get(b.get("font") or "", "") if b.get("font") else "",
            "palette": b.get("palette") or [],
            "rules": (b.get("rules") or "").strip(),
        }
    else:
        t = appguides.theme()
        brand_info = {
            "name": "",
            "primary": t.get("primaryColor") or "",
            "background": "",
            "secondary_background": "",
            "text": "",
            "base": t.get("base") or "",
            "font": brands.CSS_FONTS.get(t.get("font") or "", "") if t.get("font") else "",
            "palette": [],
            "rules": "",
        }
    return {
        "id": r["dashboard_id"],
        "project_id": r["project_id"],
        "title": r["title"],
        "refresh_frequency": r["refresh_frequency"],
        "settings": r["settings"],
        "brand": brand_info,
        "rows": rows,
        "charts": {str(c["id"]): c for c in r["charts"]},
    }


def export_definition(dash_id: int) -> dict:
    """Serialize a native report to reportdefs.py's ID-free text definition."""
    from . import reportdefs
    r = get_report(dash_id)
    if r is None:
        raise ApiError("Report not found.")
    called = reportdefs.names(r["charts"])
    charts_out = {}
    for c in sorted(r["charts"], key=lambda x: x["id"]):
        entry = {
            "type": c["viz_type"],
            "table": c["table_ref"],
            "params": {k: v for k, v in c["params"].items() if k not in reportdefs.NOT_PARAMS},
        }
        charts_out[called[c["id"]]] = entry
    layout = {}
    for k, n in (r["layout"] or {}).items():
        if not isinstance(n, dict):
            continue
        n = json.loads(json.dumps(n))
        if n.get("type") == "CHART":
            m = n.get("meta") or {}
            if m.get("chartId") not in called:
                continue
            n["meta"] = {x: v for x, v in m.items() if x not in ("chartId", "uuid", "sliceName")} | {"chart": called[m["chartId"]]}
        if n.get("type") == "HEADER":
            n["meta"] = {x: v for x, v in (n.get("meta") or {}).items() if x != "text"}
        layout[k] = n
    for n in layout.values():
        if isinstance(n.get("children"), list):
            n["children"] = [x for x in n["children"] if x in layout]
    settings = {k: r["settings"][k] for k in reportdefs.SETTINGS if r["settings"].get(k) not in (None, "", {}, [])}
    for extra_k in ("filters", "pages", "label_colors"):
        if r["settings"].get(extra_k):
            settings[extra_k] = r["settings"][extra_k]
    if r["css"].strip():
        settings["css"] = r["css"].strip()
    return {"charts": charts_out, "layout": layout, "settings": settings, "columns": {}}


def apply_definition(user: User, pid: str, title: str, d: dict) -> int:
    """Create or update-in-place a native report from a reportdefs definition (preserving dashboard_id & chart IDs by name)."""
    from . import reports as rpt
    have = [r for r in rpt.linked(pid) if r["title"] == title]
    if len(have) > 1:
        raise ApiError("there are two of that name here: rename one first")
    if have:
        dash_id = have[0]["dashboard_id"]
        if not is_native(dash_id):
            raise ApiError("cannot apply native report over a legacy Superset report directly")
        existing = {c["name"]: c["id"] for c in list_charts(dash_id)}
    else:
        dash_id = create_report(pid, title, user)
        existing = {}

    chart_ids_by_name: dict[str, int] = {}
    keep_ids: set[int] = set()
    now = db.now()
    for cname, spec in (d.get("charts") or {}).items():
        viz = str(spec.get("type") or "table")
        table_ref = str(spec.get("table") or "")
        params = _clean_params(viz, spec.get("params") or {})
        if cname in existing:
            cid = existing[cname]
            db.x(
                "update native_charts set name=?, viz_type=?, table_ref=?, params_json=?, updated_at=? where dashboard_id=? and id=?",
                cname, viz, table_ref, json.dumps(params), now, dash_id, cid,
            )
        else:
            cid = int(db.x(
                "insert into native_charts (dashboard_id, name, viz_type, table_ref, params_json, created_at, updated_at) "
                "values (?,?,?,?,?,?,?)",
                dash_id, cname, viz, table_ref, json.dumps(params), now, now,
            ))
        chart_ids_by_name[cname] = cid
        keep_ids.add(cid)

    # Remove charts no longer in definition
    for old_name, old_id in existing.items():
        if old_id not in keep_ids:
            db.x("delete from native_charts where dashboard_id=? and id=?", dash_id, old_id)

    # Rebuild layout referencing the new/preserved chart IDs
    raw_layout = json.loads(json.dumps(d.get("layout") or {}))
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

    settings = dict(d.get("settings") or {})
    css = str(settings.pop("css", "") or "")
    db.x("update native_reports set settings_json=?, layout_json=?, css=?, updated_at=? where dashboard_id=?",
         json.dumps(settings), json.dumps(raw_layout), css, db.now(), dash_id)
    place_charts(dash_id)
    return dash_id


# ── SQL Compiler & Execution Engine ───────────────────────────────────────

def _q(ident: str) -> str:
    """Safely double-quote a SQL identifier."""
    s = str(ident or "").strip()
    if not s or "\x00" in s:
        raise ApiError("Invalid column or table name.")
    return '"' + s.replace('"', '""') + '"'


def _lit(val: Any) -> str:
    """Safely render a SQL literal value for filters."""
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "TRUE" if val else "FALSE"
    if isinstance(val, (int, float, decimal.Decimal)):
        return str(val)
    s = str(val)
    return "'" + s.replace("'", "''") + "'"


def _parse_table_ref(table_ref: str) -> tuple[str, str, str, bool]:
    """Return (from_sql, catalog, table_name, is_live)."""
    from . import reports as rpt
    parts = (table_ref or "").split(".")
    if len(parts) != 3 or not all(p.strip() for p in parts):
        raise ApiError(f"Invalid table reference {table_ref!r}: expected lakehouse.schema.table.")
    lh, schema, tbl = parts
    if lh == rpt.LIVE:
        return f"{_q(schema)}.{_q(tbl)}", rpt.LIVE, tbl, True
    return f"{_q(lh)}.{_q(schema)}.{_q(tbl)}", lh, tbl, False


def _measures_map(table_ref: str) -> dict[str, dict]:
    from . import reports as rpt
    parts = (table_ref or "").split(".")
    if len(parts) != 3 or parts[0] == rpt.LIVE:
        return {}
    try:
        return {m["name"].lower(): m for m in semantic.measures_of(*parts)}
    except sqlite3.OperationalError:
        return {}


def _compile_metric(m: Any, measures: dict[str, dict]) -> tuple[str, str, str | None]:
    """Return (sql_expr, label, optional_format)."""
    from . import reports as rpt
    if isinstance(m, str):
        s = m.strip()
        if s.lower() in ("count", "count(*)"):
            return "COUNT(*)", "count", None
        hit = measures.get(s.lower())
        if hit:
            expr = str(hit["expression"]).strip()
            if rpt.subquery_in({"sqlExpression": expr}):
                raise ApiError(rpt.SUBQUERY_HINT)
            return expr, hit["name"], hit.get("format") or None
        # Fallback: treat bare string as COUNT(*) if count-like else error
        raise ApiError(f"Unknown saved measure {s!r} on this table.")
    if isinstance(m, dict):
        etype = (m.get("expressionType") or "").upper()
        if etype == "SQL" or (m.get("sqlExpression") and etype != "SIMPLE"):
            expr = str(m.get("sqlExpression") or "").strip()
            if not expr:
                raise ApiError("Empty SQL metric expression.")
            if rpt.subquery_in({"sqlExpression": expr}):
                raise ApiError(rpt.SUBQUERY_HINT)
            label = str(m.get("label") or expr).strip()
            return expr, label, None
        col = ((m.get("column") or {}).get("column_name") if isinstance(m.get("column"), dict) else m.get("column")) or ""
        agg = str(m.get("aggregate") or "SUM").upper()
        if agg not in ALLOWED_AGGS:
            raise ApiError(f"Unsupported aggregate {agg!r}.")
        if agg == "COUNT" and not col:
            expr = "COUNT(*)"
            default_lbl = "Count"
        else:
            if not col:
                raise ApiError(f"{agg} needs a column.")
            expr = f"COUNT(DISTINCT {_q(col)})" if agg == "COUNT_DISTINCT" else f"{agg}({_q(col)})"
            default_lbl = f"{agg}({col})"
        label = str(m.get("label") or default_lbl).strip()
        return expr, label, None
    raise ApiError("Invalid metric definition.")


def _compile_dim(col: Any, grain: str | None = None) -> tuple[str, str]:
    """Return (sql_expr, alias)."""
    from . import reports as rpt
    if isinstance(col, dict):
        if col.get("sqlExpression"):
            expr = str(col["sqlExpression"]).strip()
            if rpt.subquery_in({"sqlExpression": expr}):
                raise ApiError(rpt.SUBQUERY_HINT)
            lbl = str(col.get("label") or expr).strip()
            g = col.get("timeGrain") or grain
            if g and g in GRAIN_TO_UNIT:
                return f"date_trunc('{GRAIN_TO_UNIT[g]}', {expr})", lbl
            return expr, lbl
        col = col.get("column_name") or col.get("label") or ""
    name = str(col or "").strip()
    if not name:
        raise ApiError("Empty dimension column.")
    if grain and grain in GRAIN_TO_UNIT:
        return f"date_trunc('{GRAIN_TO_UNIT[grain]}', {_q(name)})", name
    return _q(name), name


def _compile_where(adhoc_filters: list | None, extra_filters: list | None, table_ref: str,
                   known_cols: set[str] | None = None) -> str:
    from . import reports as rpt
    clauses: list[str] = []
    for f in adhoc_filters or []:
        if not isinstance(f, dict):
            continue
        if (f.get("clause") or "WHERE").upper() != "WHERE":
            continue
        etype = (f.get("expressionType") or "").upper()
        if etype == "SQL" or (f.get("sqlExpression") and etype != "SIMPLE"):
            expr = str(f.get("sqlExpression") or "").strip()
            if not expr:
                continue
            if rpt.subquery_in({"sqlExpression": expr}):
                raise ApiError(rpt.SUBQUERY_HINT)
            clauses.append(f"({expr})")
        elif etype == "SIMPLE":
            subj = str(f.get("subject") or "").strip()
            op = str(f.get("operator") or "==").upper()
            comp = f.get("comparator")
            if not subj or op == "TEMPORAL_RANGE":
                continue
            if op not in SIMPLE_OPS:
                continue
            if op in ("IS NULL", "IS NOT NULL"):
                clauses.append(f"{_q(subj)} {op}")
            elif op in ("IN", "NOT IN"):
                if isinstance(comp, list):
                    vals = comp
                elif isinstance(comp, str):
                    vals = [x.strip() for x in comp.split(",") if x.strip()]
                else:
                    vals = [comp]
                vals = [v for v in vals if v is not None and v != ""]
                if vals:
                    clauses.append(f"{_q(subj)} {op} ({', '.join(_lit(v) for v in vals)})")
            elif op == "ILIKE":
                clauses.append(f"LOWER(CAST({_q(subj)} AS VARCHAR)) LIKE LOWER({_lit(comp)})")
            else:
                sql_op = "=" if op == "==" else op
                clauses.append(f"{_q(subj)} {sql_op} {_lit(comp)}")

    # Interactive dashboard slicers & click-to-cross-filters
    for ef in extra_filters or []:
        if not isinstance(ef, dict):
            continue
        ftable = str(ef.get("table") or "").strip()
        if ftable and ftable != table_ref:
            # Allow cross-table filtering when column name matches a known column of this chart's table
            if not (known_cols and str(ef.get("column") or "").lower() in known_cols):
                continue
        col = str(ef.get("column") or "").strip()
        if not col:
            continue
        if known_cols is not None and col.lower() not in known_cols:
            continue
        op = str(ef.get("op") or "=").upper()
        val = ef.get("value")
        grain = str(ef.get("grain") or "").strip()
        lhs = f"date_trunc('{GRAIN_TO_UNIT[grain]}', {_q(col)})" if grain in GRAIN_TO_UNIT else _q(col)
        if op in ("IN", "NOT IN"):
            vals = val if isinstance(val, list) else [val]
            vals = [v for v in vals if v is not None and v != ""]
            if vals:
                clauses.append(f"{lhs} {op} ({', '.join(_lit(v) for v in vals)})")
        elif op in ("IS NULL", "IS NOT NULL"):
            clauses.append(f"{lhs} {op}")
        elif op in SIMPLE_OPS:
            sql_op = "=" if op == "==" else op
            if val is None:
                clauses.append(f"{lhs} IS NULL" if sql_op == "=" else f"{lhs} IS NOT NULL")
            elif ef.get("value_type") == "date" and isinstance(val, str) and re.match(r"^\d{4}-\d{2}-\d{2}$", val.strip()):
                clauses.append(f"CAST({lhs} AS DATE) {sql_op} DATE '{val.strip()}'")
            elif grain in GRAIN_TO_UNIT and isinstance(val, str):
                # Compare truncated timestamp/date cleanly via CAST
                clauses.append(f"CAST({lhs} AS VARCHAR) LIKE {_lit(val[:19] + '%')}")
            elif op == "ILIKE":
                clauses.append(f"LOWER(CAST({lhs} AS VARCHAR)) LIKE LOWER({_lit(val)})")
            else:
                clauses.append(f"{lhs} {sql_op} {_lit(val)}")

    return (" WHERE " + " AND ".join(clauses)) if clauses else ""


def _parse_order_by_col(o: Any) -> tuple[str, bool] | None:
    try:
        col, asc = json.loads(o) if isinstance(o, str) else o
    except (ValueError, TypeError):
        return None
    if isinstance(col, str) and col.strip():
        return col.strip(), bool(asc)
    return None


def compile_chart_sql(table_ref: str, viz_type: str, params: dict,
                      extra_filters: list | None = None,
                      known_cols: set[str] | None = None) -> dict:
    """Compile a chart definition into executable Trino or RisingWave SQL.

    Returns:
      {"sql": str | None, "catalog": str, "live": bool, "limit": int,
       "dimensions": [str], "metrics": [str], "measure_formats": {label: fmt}}
    """
    from . import reports as rpt
    params = params or {}
    if viz_type in ("markdown", "note") or not table_ref:
        return {"sql": None, "catalog": "", "live": False, "limit": 0, "dimensions": [], "metrics": [], "measure_formats": {}}
    if (sub := rpt.subquery_in(params)) is not None:
        raise ApiError(f"{sub[:160]!r}: {rpt.SUBQUERY_HINT}")

    from_sql, catalog, _tbl, is_live = _parse_table_ref(table_ref)
    measures = _measures_map(table_ref)
    where_sql = _compile_where(params.get("adhoc_filters"), extra_filters, table_ref, known_cols)
    limit = max(1, min(int(params.get("row_limit") or (10000 if params.get("time_grain_sqla") else 1000)), MAX_ROWS))

    # 1. Raw Table mode
    if viz_type == "table" and params.get("query_mode") == "raw":
        cols = [str(c).strip() for c in (params.get("all_columns") or []) if str(c).strip()]
        sel = ", ".join(_q(c) for c in cols) if cols else "*"
        orders = []
        for o in params.get("order_by_cols") or []:
            parsed = _parse_order_by_col(o)
            if parsed:
                orders.append(f"{_q(parsed[0])} {'ASC' if parsed[1] else 'DESC'}")
        order_sql = (" ORDER BY " + ", ".join(orders)) if orders else ""
        sql = f"SELECT {sel} FROM {from_sql}{where_sql}{order_sql} LIMIT {limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                "dimensions": cols, "metrics": [], "measure_formats": {}}

    # 2. Big Number / KPI (scalar OR trendline sparkline when x_axis / granularity_sqla present)
    if rpt.is_kpi(viz_type):
        raw_m = params.get("metric") or (params.get("metrics") or [None])[0]
        if not raw_m:
            raw_m = "count"
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        x_col = params.get("x_axis") or params.get("granularity_sqla")
        if viz_type == "big_number" and x_col:
            grain = params.get("time_grain_sqla") or None
            x_expr, x_lbl = _compile_dim(x_col, grain=grain)
            sql = (f"SELECT {x_expr} AS {_q(x_lbl)}, {m_expr} AS {_q(m_lbl)} "
                   f"FROM {from_sql}{where_sql} GROUP BY 1 ORDER BY 1 ASC LIMIT {limit}")
            return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                    "dimensions": [x_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {}}
        sql = f"SELECT {m_expr} AS {_q(m_lbl)} FROM {from_sql}{where_sql} LIMIT 1"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": 1,
                "dimensions": [], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {}}

    # 3. Heatmap (2 dimensions + 1 metric; supports both all_columns_x/y and x_axis + groupby[0])
    if viz_type == "heatmap_v2":
        gb = list(params.get("groupby") or [])
        x_col = params.get("all_columns_x") or params.get("x_axis") or (gb[0] if gb else None)
        if params.get("all_columns_y"):
            y_col = params["all_columns_y"]
        elif params.get("y_axis"):
            y_col = params["y_axis"]
        elif (params.get("all_columns_x") or params.get("x_axis")) and gb:
            y_col = gb[0]
        elif len(gb) > 1:
            y_col = gb[1]
        else:
            y_col = None
        if not x_col or not y_col:
            raise ApiError("Heatmap needs both an X column and a Y column.")
        raw_m = params.get("metric") or (params.get("metrics") or [None])[0] or "count"
        x_expr, x_lbl = _compile_dim(x_col)
        y_expr, y_lbl = _compile_dim(y_col)
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        sql = (f"SELECT {x_expr} AS {_q(x_lbl)}, {y_expr} AS {_q(y_lbl)}, {m_expr} AS {_q(m_lbl)} "
               f"FROM {from_sql}{where_sql} GROUP BY 1, 2 ORDER BY 1 ASC, 2 ASC LIMIT {limit}")
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                "dimensions": [x_lbl, y_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {}}

    # 3b. Pivot Table (groupbyRows x groupbyColumns + metrics)
    if viz_type == "pivot_table_v2":
        raw_rows = list(params.get("groupbyRows") or [])
        if not raw_rows and params.get("x_axis"):
            raw_rows = [params["x_axis"]]
        raw_cols = list(params.get("groupbyColumns") or [])
        if not raw_cols and params.get("groupby"):
            raw_cols = [g for g in params["groupby"] if g not in raw_rows]
        row_dims = [_compile_dim(c) for c in raw_rows]
        col_dims = [_compile_dim(c) for c in raw_cols]
        dims = row_dims + [d for d in col_dims if all(d[1] != r[1] for r in row_dims)]
        raw_metrics = list(params.get("metrics") or []) or ([params["metric"]] if params.get("metric") else ["count"])
        compiled_metrics = [_compile_metric(m, measures) for m in raw_metrics]
        measure_formats = {lbl: fmt for _, lbl, fmt in compiled_metrics if fmt}
        sel_parts = [f"{e} AS {_q(lbl)}" for e, lbl in dims] + [f"{e} AS {_q(lbl)}" for e, lbl, _ in compiled_metrics]
        group_sql = (" GROUP BY " + ", ".join(str(i) for i in range(1, len(dims) + 1))) if dims else ""
        order_sql = (" ORDER BY " + ", ".join(f"{i} ASC" for i in range(1, len(dims) + 1))) if dims else ""
        sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql}{order_sql} LIMIT {limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                "dimensions": [lbl for _, lbl in dims], "metrics": [lbl for _, lbl, _ in compiled_metrics],
                "measure_formats": measure_formats}

    # 3c. Gauge / Target Meter (single scalar metric)
    if viz_type == "gauge":
        raw_m = params.get("metric") or (params.get("metrics") or [None])[0] or "count"
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        sql = f"SELECT {m_expr} AS {_q(m_lbl)} FROM {from_sql}{where_sql} LIMIT 1"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": 1,
                "dimensions": [], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {}}

    # 3d. Funnel (1 stage dimension + 1 metric)
    if viz_type == "funnel":
        gb = params.get("groupby") or ([params["x_axis"]] if params.get("x_axis") else [])
        if not gb:
            raise ApiError("Funnel chart needs a stage / group-by column.")
        d_expr, d_lbl = _compile_dim(gb[0])
        raw_m = params.get("metric") or (params.get("metrics") or [None])[0] or "count"
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        order_sql = " ORDER BY 1 ASC" if params.get("x_axis_sort_asc") else " ORDER BY 2 DESC"
        sql = (f"SELECT {d_expr} AS {_q(d_lbl)}, {m_expr} AS {_q(m_lbl)} "
               f"FROM {from_sql}{where_sql} GROUP BY 1{order_sql} LIMIT {limit}")
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                "dimensions": [d_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {}}

    # 3e. Treemap (1 or 2 hierarchy levels + 1 metric)
    if viz_type == "treemap":
        raw_dims = []
        if params.get("x_axis"):
            raw_dims.append(params["x_axis"])
        for g in params.get("groupby") or []:
            if g not in raw_dims:
                raw_dims.append(g)
        if not raw_dims:
            raise ApiError("Treemap needs at least one category column.")
        dims = [_compile_dim(c) for c in raw_dims[:2]]
        raw_m = params.get("metric") or (params.get("metrics") or [None])[0] or "count"
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        sel_parts = [f"{e} AS {_q(lbl)}" for e, lbl in dims] + [f"{m_expr} AS {_q(m_lbl)}"]
        group_sql = " GROUP BY " + ", ".join(str(i) for i in range(1, len(dims) + 1))
        sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql} ORDER BY {len(dims) + 1} DESC LIMIT {limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                "dimensions": [lbl for _, lbl in dims], "metrics": [m_lbl],
                "measure_formats": {m_lbl: m_fmt} if m_fmt else {}}

    # 3f. True Numeric X-vs-Y & Bubble Scatter
    if viz_type in ("scatter", "echarts_timeseries_scatter") and (
        params.get("scatter_mode") == "xy" or (params.get("x_metric") and params.get("y_metric"))
    ):
        dims: list[tuple[str, str]] = []
        entity = params.get("entity") or params.get("x_axis")
        if entity:
            dims.append(_compile_dim(entity))
        for g in params.get("groupby") or []:
            g_name = g.get("column_name") if isinstance(g, dict) else str(g)
            if any(lbl == g_name for _, lbl in dims):
                continue
            dims.append(_compile_dim(g))
        xm = params.get("x_metric") or (params.get("metrics") or [None])[0] or "count"
        ym = params.get("y_metric") or (params.get("metrics")[1] if len(params.get("metrics") or []) > 1 else xm)
        raw_ms = [xm, ym]
        if params.get("size_metric"):
            raw_ms.append(params["size_metric"])
        compiled_ms = [_compile_metric(m, measures) for m in raw_ms]
        measure_formats = {lbl: fmt for _, lbl, fmt in compiled_ms if fmt}
        sel_parts = [f"{e} AS {_q(lbl)}" for e, lbl in dims] + [f"{e} AS {_q(lbl)}" for e, lbl, _ in compiled_ms]
        group_sql = (" GROUP BY " + ", ".join(str(i) for i in range(1, len(dims) + 1))) if dims else ""
        order_idx = len(dims) + 2  # order by Y metric DESC
        sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql} ORDER BY {order_idx} DESC LIMIT {limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                "dimensions": [lbl for _, lbl in dims], "metrics": [lbl for _, lbl, _ in compiled_ms],
                "measure_formats": measure_formats}

    # 4. Pie / Donut
    if viz_type == "pie":
        gb = params.get("groupby") or ([params["x_axis"]] if params.get("x_axis") else [])
        if not gb:
            raise ApiError("Pie chart needs a group-by column.")
        d_expr, d_lbl = _compile_dim(gb[0])
        raw_m = params.get("metric") or (params.get("metrics") or [None])[0] or "count"
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        sql_lim = max(limit, 500) if params.get("other_bucket") else limit
        sql = (f"SELECT {d_expr} AS {_q(d_lbl)}, {m_expr} AS {_q(m_lbl)} "
               f"FROM {from_sql}{where_sql} GROUP BY 1 ORDER BY 2 DESC LIMIT {sql_lim}")
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": sql_lim,
                "dimensions": [d_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {}}

    # 5. Bar, Line, Area, Scatter, Aggregate Table
    raw_metrics = list(params.get("metrics") or [])
    if not raw_metrics and params.get("metric"):
        raw_metrics = [params["metric"]]
    if not raw_metrics:
        raw_metrics = ["count"]

    grain = params.get("time_grain_sqla") or None
    dims: list[tuple[str, str]] = []
    if params.get("x_axis"):
        dims.append(_compile_dim(params["x_axis"], grain=grain))
    elif viz_type == "table" and not params.get("groupby") and params.get("all_columns"):
        # Legacy Superset table saved with all_columns but query_mode omitted
        cols = [str(c).strip() for c in params["all_columns"] if str(c).strip()]
        sel = ", ".join(_q(c) for c in cols) if cols else "*"
        orders = []
        for o in params.get("order_by_cols") or []:
            parsed = _parse_order_by_col(o)
            if parsed:
                orders.append(f"{_q(parsed[0])} {'ASC' if parsed[1] else 'DESC'}")
        order_sql = (" ORDER BY " + ", ".join(orders)) if orders else ""
        sql = f"SELECT {sel} FROM {from_sql}{where_sql}{order_sql} LIMIT {limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit,
                "dimensions": cols, "metrics": [], "measure_formats": {}}
    for g in params.get("groupby") or []:
        g_name = g.get("column_name") if isinstance(g, dict) else str(g)
        if any(lbl == g_name for _, lbl in dims):
            continue
        dims.append(_compile_dim(g))

    compiled_metrics = [_compile_metric(m, measures) for m in raw_metrics]
    measure_formats = {lbl: fmt for _, lbl, fmt in compiled_metrics if fmt}

    sel_parts = [f"{e} AS {_q(lbl)}" for e, lbl in dims] + [f"{e} AS {_q(lbl)}" for e, lbl, _ in compiled_metrics]
    group_sql = (" GROUP BY " + ", ".join(str(i) for i in range(1, len(dims) + 1))) if dims else ""

    # Ordering logic:
    # - Timed line/area/bar/scatter charts order chronologically by X ASC (so time flows left-to-right and isn't truncated).
    # - Explicit x_axis_sort honors the named column/metric.
    # - Categorical bars & aggregate tables with order_desc order by first metric DESC.
    is_line_like = viz_type in ("echarts_timeseries_line", "echarts_area", "echarts_timeseries_scatter", "scatter")
    x_sort = params.get("x_axis_sort")
    if grain or (is_line_like and dims and not params.get("order_desc")):
        order_sql = " ORDER BY 1 ASC" if dims else ""
    elif x_sort:
        all_labels = [lbl for _, lbl in dims] + [lbl for _, lbl, _ in compiled_metrics]
        asc = bool(params.get("x_axis_sort_asc"))
        if x_sort in all_labels:
            idx = all_labels.index(x_sort) + 1
            order_sql = f" ORDER BY {idx} {'ASC' if asc else 'DESC'}"
        else:
            order_sql = f" ORDER BY {len(dims) + 1} {'ASC' if asc else 'DESC'}"
    elif params.get("x_axis_sort_asc") and dims:
        order_sql = " ORDER BY 1 ASC"
    elif params.get("order_desc", True) and compiled_metrics:
        order_sql = f" ORDER BY {len(dims) + 1} DESC"
    elif dims:
        order_sql = " ORDER BY 1 ASC"
    else:
        order_sql = ""

    sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql}{order_sql} LIMIT {limit}"
    return {
        "sql": sql,
        "catalog": catalog,
        "live": is_live,
        "limit": limit,
        "dimensions": [lbl for _, lbl in dims],
        "metrics": [lbl for _, lbl, _ in compiled_metrics],
        "measure_formats": measure_formats,
    }


def _json_val(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (_dt.datetime, _dt.date)):
        return v.isoformat()
    if isinstance(v, bytes):
        try:
            return v.decode("utf-8")
        except UnicodeDecodeError:
            return v.hex()
    return str(v)


async def _table_columns(user: User, pid: str, table_ref: str) -> set[str] | None:
    from . import reports as rpt
    parts = (table_ref or "").split(".")
    if len(parts) != 3:
        return None
    try:
        cols = await (rt.columns(pid, parts[2]) if parts[0] == rpt.LIVE else svc.describe(user, *parts))
        return {c["name"].lower() for c in cols}
    except Exception:
        return None


async def run_chart_query(user: User, pid: str, chart: dict,
                          extra_filters: list | None = None) -> dict:
    """Execute a native chart's query as the signed-in user (Trino/OPA or RisingWave)."""
    t0 = time.monotonic()
    viz = chart["viz_type"]
    table_ref = chart["table_ref"]
    params = chart["params"]
    if viz in ("markdown", "note"):
        return {
            "columns": [], "rows": [], "rowcount": 0, "sql": None,
            "dimensions": [], "metrics": [], "measure_formats": {},
            "elapsed_ms": 0, "error": None,
        }
    known_cols = await _table_columns(user, pid, table_ref) if extra_filters else None
    compiled = compile_chart_sql(table_ref, viz, params, extra_filters=extra_filters, known_cols=known_cols)
    sql = compiled["sql"]
    if not sql:
        return {"columns": [], "rows": [], "rowcount": 0, "sql": None, "dimensions": [], "metrics": [],
                "measure_formats": {}, "elapsed_ms": 0, "error": None}
    try:
        if compiled["live"]:
            cols, rows = await rt.sql(pid, False, sql, limit=compiled["limit"])
        else:
            cols, rows = await svc.run_sql(user, sql, catalog=compiled["catalog"], limit=compiled["limit"])
    except ApiError as e:
        return {
            "columns": [], "rows": [], "rowcount": 0, "sql": sql,
            "dimensions": compiled["dimensions"], "metrics": compiled["metrics"],
            "measure_formats": compiled["measure_formats"],
            "elapsed_ms": int((time.monotonic() - t0) * 1000),
            "error": str(e),
        }
    clean_rows = [[_json_val(cell) for cell in row] for row in rows]
    return {
        "columns": list(cols),
        "rows": clean_rows,
        "rowcount": len(clean_rows),
        "sql": sql,
        "dimensions": compiled["dimensions"],
        "metrics": compiled["metrics"],
        "measure_formats": compiled["measure_formats"],
        "elapsed_ms": int((time.monotonic() - t0) * 1000),
        "error": None,
    }


async def filter_values(user: User, pid: str, table_ref: str, column: str, limit: int = 200) -> list[Any]:
    """Distinct sorted values of a column for dashboard slicer dropdowns (respects per-user RLS/CLS)."""
    from_sql, catalog, _tbl, is_live = _parse_table_ref(table_ref)
    col = _q(column)
    lim = max(1, min(int(limit), 500))
    sql = f"SELECT DISTINCT {col} FROM {from_sql} WHERE {col} IS NOT NULL ORDER BY 1 ASC LIMIT {lim}"
    if is_live:
        _, rows = await rt.sql(pid, False, sql, limit=lim)
    else:
        _, rows = await svc.run_sql(user, sql, catalog=catalog, limit=lim)
    return [_json_val(r[0]) for r in rows]


async def chart_csv(user: User, pid: str, dash_id: int, chart_id: int,
                    extra_filters: list | None = None) -> tuple[str, bytes]:
    """Export a native chart's data as CSV, enforcing tenant downloads & DLP policies."""
    from . import dlp, reports as rpt, tenant
    from .services import Forbidden
    if not tenant.on("downloads"):
        raise Forbidden("Downloads are turned off on this platform (Configuration › Platform policy).")
    chart = get_chart(dash_id, chart_id)
    if chart is None:
        raise ApiError("That chart isn't on this report.")
    res = await run_chart_query(user, pid, chart, extra_filters=extra_filters)
    if res.get("error"):
        raise ApiError(res["error"])
    # DLP check for lakehouse tables (exact compiled SQL, per signed-in user)
    t = chart["table_ref"]
    if t and t.count(".") == 2 and not t.startswith(rpt.LIVE + ".") and res.get("sql"):
        lh, schema, _tbl = t.split(".")
        warn = await dlp.check_download_now(pid, res["sql"], lh, schema, sub=user.sub)
        if warn:
            from . import audit
            audit.record(user, "download.warn", f"report:{dash_id}:chart:{chart_id}", warn)
    col_cfg = (chart.get("params") or {}).get("column_config") or {}
    keep_idxs = [i for i, col in enumerate(res["columns"]) if (col_cfg.get(col) or {}).get("visible") is not False]
    headers = [str((col_cfg.get(res["columns"][i]) or {}).get("label") or res["columns"][i]) for i in keep_idxs]
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(headers)
    for row in res["rows"]:
        w.writerow(["" if row[i] is None else row[i] for i in keep_idxs])
    safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", chart["name"]).strip("_") or f"chart_{chart_id}"
    return f"{safe_name}.csv", buf.getvalue().encode("utf-8")


async def convert_from_superset(user: User, pid: str, dash_id: int, replace: bool = False) -> dict:
    """Convert a legacy Superset report in this workspace to a Native Report.

    - `replace=False` (default): creates a side-by-side "<Title> (Native)" copy so users can compare safely.
    - `replace=True`: converts `dash_id` in-place (preserving exact URL, shares, folders, marks & subscriptions).
    """
    from . import reportdefs as rd, reports as rpt
    row = next((r for r in rpt.linked(pid) if r["dashboard_id"] == int(dash_id)), None)
    if row is None:
        raise ApiError("This report isn't part of the workspace.")
    if is_native(dash_id):
        raise ApiError("This report is already a Native Report.")
    got = await rpt._sync_answer({"report_export": [int(dash_id)]})
    raw = ((got or {}).get("reports") or {}).get(str(dash_id))
    if not raw:
        raise ApiError("Could not read this report from Superset right now.")
    defn = rd.text_of(raw)
    for cname, spec in (defn.get("charts") or {}).items():
        compile_chart_sql(spec.get("table") or "", spec.get("type") or "table", spec.get("params") or {})

    _ensure_tables()
    now = db.now()
    base_title = row["title"]
    if replace:
        new_id = int(dash_id)
        new_title = base_title
    else:
        with db.conn() as c:
            new_id = _next_dashboard_id(c)
        # Avoid colliding titles if converted more than once
        existing_titles = {r["title"].lower() for r in rpt.linked(pid)}
        cand = f"{base_title} (Native)"
        k = 2
        while cand.lower() in existing_titles:
            cand = f"{base_title} (Native {k})"
            k += 1
        new_title = cand

    with db.conn() as c:
        c.execute(
            "insert or replace into native_reports "
            "(dashboard_id, project_id, title, settings_json, layout_json, css, created_by, created_at, updated_at) "
            "values (?,?,?,?,?,?,?,?,?)",
            (new_id, pid, new_title, "{}", "{}", "", user.username, row.get("created_at") or now, now),
        )
        if not replace:
            c.execute(
                "insert or ignore into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
                (pid, new_id, new_title, user.username, now),
            )

    db.x("delete from native_charts where dashboard_id=?", new_id)
    chart_ids_by_name: dict[str, int] = {}
    for cname, spec in (defn.get("charts") or {}).items():
        viz = str(spec.get("type") or "table")
        table_ref = str(spec.get("table") or "")
        params = _clean_params(viz, spec.get("params") or {})
        cid = int(db.x(
            "insert into native_charts (dashboard_id, name, viz_type, table_ref, params_json, created_at, updated_at) "
            "values (?,?,?,?,?,?,?)",
            new_id, cname, viz, table_ref, json.dumps(params), now, now,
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
            n.setdefault("meta", {})["text"] = new_title

    settings = dict(defn.get("settings") or {})
    css = str(settings.pop("css", "") or "")
    db.x("update native_reports set settings_json=?, layout_json=?, css=?, updated_at=? where dashboard_id=?",
         json.dumps(settings), json.dumps(raw_layout), css, db.now(), new_id)
    place_charts(new_id)
    return {"dashboard_id": new_id, "title": new_title, "charts": len(chart_ids_by_name), "replaced": replace}


async def validate_chart_query(user: User, pid: str, table_ref: str, viz_type: str, params: dict) -> dict:
    """Run a chart's query once before keeping it (matches add_chart validation contract)."""
    dummy = {"viz_type": viz_type, "table_ref": table_ref, "params": params}
    res = await run_chart_query(user, pid, dummy)
    if res.get("error"):
        return {"rows": 0, "sample": [], "error": res["error"]}
    cols = res["columns"]
    sample = [dict(zip(cols, row)) for row in res["rows"][:5]]
    return {"rows": res["rowcount"], "sample": sample, "error": None}
