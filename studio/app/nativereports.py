"""Native Poldrix Reports: Studio-owned reports stored in SQLite and rendered directly in Studio
with Apache ECharts, querying Trino (as the signed-in viewer, under Lakekeeper/OPA RLS & CLS)
and RisingWave (live eventhouse views) with zero iframes and zero Superset dependency.

Coexists cleanly with legacy Superset dashboards (`is_native(dash_id)`): native report IDs
start at 100001 so they share the exact same `reports` table, URLs, folders, marks, shares,
subscriptions, alerts, usage tracking, recycle bin, and MCP tools without ID collisions."""
from __future__ import annotations

import asyncio
import datetime as _dt
import contextvars
import decimal
import json
import math
import re
import secrets
import sqlite3
import time
import urllib.parse
from typing import Any

import sqlglot
from sqlglot import exp

from . import config, db, realtime as rt, results, semantic, services as svc
from .auth import User
from .services import ApiError

NATIVE_ID_START = 100001
MAX_ROWS = 10000
MAX_SCATTER_ROWS = 50000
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


SUPPORTED_VIZ_TYPES = {
    "big_number_total", "big_number",
    "bar", "echarts_timeseries_bar",
    "line", "echarts_timeseries_line",
    "area", "echarts_area",
    "combo",
    "pie", "funnel", "gauge", "treemap",
    "scatter", "echarts_timeseries_scatter",
    "heatmap_v2",
    "table", "pivot_table_v2",
    "markdown", "note",
}

_TABLES_ENSURED_FOR: str | None = None


def use_native() -> bool:
    return config.REPORTS_ENGINE != "superset"


def _ensure_tables():
    global _TABLES_ENSURED_FOR
    cur_db = str(config.DB_PATH)
    if _TABLES_ENSURED_FOR == cur_db:
        return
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
        c.execute("create table if not exists native_report_seq (k integer primary key check (k = 1), last_id integer not null)")
    _TABLES_ENSURED_FOR = cur_db


def is_native(dash_id: int) -> bool:
    _ensure_tables()
    return bool(db.q("select 1 from native_reports where dashboard_id=?", int(dash_id)))


def _next_dashboard_id(c) -> int:
    """Allocate a monotonically increasing dashboard_id >= NATIVE_ID_START that is never reused after deletion."""
    hi = NATIVE_ID_START - 1
    for sql in (
        "select coalesce(max(dashboard_id), 0) from reports",
        "select coalesce(max(dashboard_id), 0) from native_reports",
        "select coalesce(max(last_id), 0) from native_report_seq",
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
    nxt = hi + 1
    c.execute("insert or replace into native_report_seq (k, last_id) values (1, ?)", (nxt,))
    return nxt


# ── Security & Access Scope Helpers (B1) + Subscriber Tickets (B2) ────────

def configured_filter_pairs(dash_id: int) -> set[tuple[str, str]]:
    """Allowed (table_ref, column_lower) pairs explicitly configured as slicers on this report."""
    r = get_report(dash_id)
    if not r:
        return set()
    out: set[tuple[str, str]] = set()
    for f in (r["settings"].get("filters") or []):
        if isinstance(f, dict) and f.get("table") and f.get("column"):
            out.add((str(f["table"]).strip(), str(f["column"]).strip().lower()))
    return out


def allowed_filter_columns(dash_id: int) -> set[str]:
    """Column names (lowercase) a viewer/shared reader may filter on: configured slicers + dimensions shown by charts."""
    r = get_report(dash_id)
    if not r:
        return set()
    cols = {col for _, col in configured_filter_pairs(dash_id)}
    for c in r["charts"]:
        p = c.get("params") or {}
        for k in ("x_axis", "granularity_sqla", "all_columns_x", "all_columns_y", "entity"):
            v = p.get(k)
            if isinstance(v, str) and v.strip():
                cols.add(v.strip().lower())
            elif isinstance(v, dict) and v.get("column_name"):
                cols.add(str(v["column_name"]).strip().lower())
        for k in ("groupby", "groupbyRows", "groupbyColumns", "all_columns"):
            for item in (p.get(k) or []):
                if isinstance(item, str) and item.strip():
                    cols.add(item.strip().lower())
                elif isinstance(item, dict) and item.get("column_name"):
                    cols.add(str(item["column_name"]).strip().lower())
    return cols


SUB_COOKIE = "poldrix_nr_sub"
_sub_tickets: dict[str, tuple[str, str, int, float]] = {}   # token -> (sub, pid, dash_id, expires)
_sub_sessions: dict[str, tuple[str, str, int, float]] = {}  # sub_sid -> (sub, pid, dash_id, expires)
_sub_user_cache: dict[str, tuple[User, float]] = {}         # sub -> (User, expires)
_sub_lock = asyncio.Lock()


async def _subscriber_user(sub: str) -> User:
    hit = _sub_user_cache.get(sub)
    if hit and hit[1] > time.time():
        return hit[0]
    async with _sub_lock:
        hit = _sub_user_cache.get(sub)
        if hit and hit[1] > time.time():
            return hit[0]
        from . import auth, subs
        if not subs.granted(sub):
            raise ApiError("the subscriber withdrew their permission to open reports while they're away")
        tok = await subs.token_of(sub)
        claims = auth.User(sid="", sub="", username="", name="", token=tok).claims
        u = auth.User(sid="", sub=claims["sub"], username=claims.get("preferred_username", claims["sub"]),
                      name=claims.get("name", ""), token=tok)
        if u.sub != sub:
            raise ApiError("not the subscriber")
        _sub_user_cache[sub] = (u, time.time() + 30)
        return u


async def subscriber_ticket(sub: str, pid: str, dash_id: int) -> str:
    """One-time URL ticket opening a native report as its subscriber for email renders (mirrors apps.subscriber_ticket)."""
    from . import reports as rpt, subs
    if not subs.granted(sub):
        raise ApiError("the subscriber withdrew their permission to open reports while they're away")
    if not is_native(dash_id) or not any(r["dashboard_id"] == int(dash_id) for r in rpt.linked(pid)):
        raise ApiError("This report isn't part of the workspace.")
    await subs.token_of(sub)  # verify offline permission still holds now
    now = time.time()
    for k in [k for k, v in _sub_tickets.items() if v[3] < now]:
        _sub_tickets.pop(k, None)
    t = secrets.token_urlsafe(24)
    _sub_tickets[t] = (sub, pid, int(dash_id), now + 180)
    return f"{config.PUBLIC_URL}/embed/w/{pid}/report/{int(dash_id)}?t={urllib.parse.quote(t)}&all_pages=1"


async def redeem_subscriber_ticket(token: str, pid: str, dash_id: int) -> tuple[User, str]:
    """Redeem a one-time subscriber ticket and return (User, report-scoped sub_sid)."""
    now = time.time()
    v = _sub_tickets.pop(token, None)
    if not v or v[3] < now or v[1] != pid or v[2] != int(dash_id):
        raise ApiError("This report link expired.")
    sub = v[0]
    u = await _subscriber_user(sub)
    for k in [k for k, sv in _sub_sessions.items() if sv[3] < now]:
        _sub_sessions.pop(k, None)
    sub_sid = secrets.token_urlsafe(24)
    _sub_sessions[sub_sid] = (sub, pid, int(dash_id), now + 900)
    return u, sub_sid


async def subscriber_user_from_cookie(sub_sid: str | None, pid: str, dash_id: int) -> User | None:
    """Resolve a report-scoped subscriber cookie (only valid for this exact (pid, dash_id) read)."""
    if not sub_sid:
        return None
    v = _sub_sessions.get(sub_sid)
    if not v or v[3] < time.time() or v[1] != pid or v[2] != int(dash_id):
        return None
    try:
        return await _subscriber_user(v[0])
    except Exception:
        return None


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


def _next_ts(prev: float | None) -> float:
    """Monotonic timestamp bump so back-to-back saves within the same millisecond still advance updated_at."""
    now = db.now()
    if prev is not None and (now - float(prev)) < 0.002:
        return round(float(prev) + 0.002, 6)
    return now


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
         title, json.dumps(layout), _next_ts(r.get("updated_at")), int(dash_id))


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
         json.dumps(settings), _next_ts(r.get("updated_at")), int(dash_id))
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
         json.dumps(layout), _next_ts(r.get("updated_at")), int(dash_id))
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
    # Keep sliceName in layout in sync and always advance report updated_at (M6)
    r = get_report(dash_id)
    if r and r["layout"]:
        layout = r["layout"]
        for node in layout.values():
            if isinstance(node, dict) and node.get("type") == "CHART" and (node.get("meta") or {}).get("chartId") == int(chart_id):
                node["meta"]["sliceName"] = new_name
        set_layout(dash_id, layout)
    elif r:
        db.x("update native_reports set updated_at=? where dashboard_id=?",
             _next_ts(r.get("updated_at")), int(dash_id))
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
    before = {(n.get("meta") or {}).get("chartId") for n in (r["layout"] or {}).values() if isinstance(n, dict) and n.get("type") == "CHART"}
    pos = rpt.layout_with(r["layout"], charts, r["title"], kpis)
    if pos is not None:
        # A chart placed just now stays out of a row of KPI tiles, so they stay compact; rows laid out by hand stay as they are
        grid = (pos.get("GRID_ID") or {}).get("children") or []
        for rk in list(grid):
            row = pos.get(rk)
            if not isinstance(row, dict) or row.get("type") != "ROW":
                continue
            kids = row.get("children") or []
            kpi_kids = [c for c in kids if (pos.get(c, {}).get("meta") or {}).get("chartId") in kpis]
            other_kids = [c for c in kids if c not in kpi_kids and (pos.get(c, {}).get("meta") or {}).get("chartId") not in before]
            if kpi_kids and other_kids:
                row["children"] = [c for c in kids if c not in other_kids]
                rid = "ROW-" + rpt.secrets_token()
                parents = row.get("parents") or ["ROOT_ID", "GRID_ID"]
                pos[rid] = {"type": "ROW", "id": rid, "children": other_kids, "parents": parents,
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
                for c in other_kids:
                    pos[c]["parents"] = parents + [rid]
                grid.insert(grid.index(rk) + 1, rid)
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
        chosen = (t.get("primaryColor") or "").lower()
        if chosen in (appguides.THEME_DEFAULT["primaryColor"], "#0f7b6c"):      # (nobody chose one; the second: the default before 2027.01.1)
            chosen = ""                                                         # Studio's own accent, which has a step for dark pages
        brand_info = {
            "name": "",
            "primary": chosen,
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
        "updated_at": r["updated_at"],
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
    for extra_k in ("filters", "label_colors"):
        if r["settings"].get(extra_k):
            settings[extra_k] = r["settings"][extra_k]
    if r["settings"].get("pages"):
        # H3: serialize pages using portable chart names (not workspace-specific chart IDs)
        pages_out = []
        for pg in r["settings"]["pages"]:
            if not isinstance(pg, dict):
                continue
            cnames = [called[int(cid)] for cid in (pg.get("chart_ids") or []) if int(cid) in called]
            pages_out.append({"id": str(pg.get("id") or ""), "title": str(pg.get("title") or "Page"), "chart_names": cnames})
        if pages_out:
            settings["pages"] = pages_out
    if r["css"].strip():
        settings["css"] = r["css"].strip()
    # (without charts nothing in it tells that it's a native one: said)
    return {"charts": charts_out, "layout": layout, "settings": settings, "columns": {}, **({} if charts_out else {"engine": "native"})}


def apply_definition(user: User, pid: str, title: str, d: dict) -> int:
    """Create or update-in-place a native report from a reportdefs definition (preserving dashboard_id & chart IDs by name)."""
    from . import reportdefs, reports as rpt
    have = [r for r in rpt.linked(pid) if r["title"] == title]
    if len(have) > 1:
        raise ApiError("there are two of that name here: rename one first")
    if have:
        dash_id = have[0]["dashboard_id"]
        if not is_native(dash_id):
            raise ApiError("cannot apply native report over a legacy Superset report directly")
        existing = {n: cid for cid, n in reportdefs.names(list_charts(dash_id)).items()}        # (two of a name: "Sales" and "Sales (2)", as in the text)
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

    settings = json.loads(json.dumps(d.get("settings") or {}))
    if isinstance(settings.get("pages"), list):
        remapped_pages = []
        for idx, pg in enumerate(settings["pages"]):
            if not isinstance(pg, dict):
                continue
            if "chart_names" in pg:
                cids = [chart_ids_by_name[cn] for cn in (pg.get("chart_names") or []) if cn in chart_ids_by_name]
            else:
                valid = set(chart_ids_by_name.values())
                cids = [int(x) for x in (pg.get("chart_ids") or []) if int(x) in valid]
            remapped_pages.append({"id": str(pg.get("id") or f"p{idx + 1}"), "title": str(pg.get("title") or f"Page {idx + 1}"), "chart_ids": cids})
        settings["pages"] = remapped_pages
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


_EXPR_HINT = "Subqueries and references to other tables aren't allowed in chart expressions; use a view or table instead."


# what a text is made of up to the next string, name in quotes or comment, as Trino reads it
_QUOTED = re.compile(r"""(?P<e>(?<!\w)[eE]')|'(?:[^']|'')*'|"(?:[^"]|"")*"|(?P<block>/\*.*?(?:\*/|\Z))|(?P<line>--[^\n]*)|(?P<dollar>\$\w*\$)""", re.S)


def _reads_two_ways(s: str) -> bool:
    """Whether the eventhouse could read it as something else than Trino (and the check below) does: comments within
    comments or never closed, E'…' and $$…$$ strings, a line that ends with a bare carriage return."""
    return any(m["e"] or m["dollar"] or (m["block"] and ("/*" in m["block"][2:] or not m["block"][2:].endswith("*/"))) or (m["line"] and "\r" in m["line"].rstrip("\r")) for m in _QUOTED.finditer(s))


MAX_EXPRESSIONS, MAX_VALUES = 100_000, 20_000                # characters of a chart's expressions; values its filters compare with
_sofar: contextvars.ContextVar = contextvars.ContextVar("nativereports_sofar", default=None)


def _values(filters: list | None, key: str) -> int:
    got = [f.get(key) for f in filters or [] if isinstance(f, dict)]
    return sum(len(v) if isinstance(v, list) else v.count(",") + 1 if isinstance(v, str) else 1 for v in got)


def _assert_safe_expr(expr: str, kind: str = "expression"):
    """M1: Validate SQL metric/dim/WHERE expressions via sqlglot AST so subqueries, (TABLE x),
    comment-injected FROM clauses, and multi-statements cannot bypass lineage/table scope."""
    from . import reports as rpt
    s = str(expr or "").strip()
    if not s:
        raise ApiError(f"Empty SQL {kind}.")
    if (sofar := _sofar.get()) is not None:
        sofar[0] += len(s)
    if max(len(s), sofar[0] if sofar else 0) > MAX_EXPRESSIONS:
        raise ApiError(f"A chart's SQL expressions are at most {MAX_EXPRESSIONS:,} characters together: put the work in a view.")
    if rpt.subquery_in({"sqlExpression": s}):
        raise ApiError(_EXPR_HINT)
    if _reads_two_ways(s):
        raise ApiError(f"This SQL {kind} has a comment within a comment, an E'…' or a $$…$$ string: write it without.")
    wrapper = f"SELECT 1 FROM __poldrix_t WHERE ({s})" if kind == "filter" else f"SELECT ({s}) FROM __poldrix_t"
    try:
        parsed = sqlglot.parse(wrapper, read="trino")
    except Exception as e:
        raise ApiError(f"Invalid SQL {kind}: {str(e)[:140]}")
    if len(parsed) != 1 or not isinstance(parsed[0], exp.Select):
        raise ApiError(f"Only a single SQL {kind} is allowed.")
    root = parsed[0]
    # Ensure no extra SELECT/Subquery/Union/Values/Table outside our single sentinel FROM __poldrix_t
    tables = list(root.find_all(exp.Table))
    if len(tables) != 1 or tables[0].name != "__poldrix_t" or tables[0].db or tables[0].catalog:
        raise ApiError(_EXPR_HINT)
    if any(True for _ in root.find_all(exp.Subquery)) or len(list(root.find_all(exp.Select))) != 1:
        raise ApiError(_EXPR_HINT)
    if any(True for _ in root.find_all((exp.Union, exp.Command, exp.CTE))):
        raise ApiError(_EXPR_HINT)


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


_ISO_DATE_ONLY = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_ISO_TS_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(?:\s*(Z|[+-]\d{2}:?\d{2}))?$"
)
_NUM_STR_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d+)?|\.\d+)$")
_NUM_TYPES = ("int", "bigint", "smallint", "tinyint", "double", "real", "float", "decimal", "numeric")


def _is_numeric_type(t: str) -> bool:
    tl = (t or "").lower()
    return any(k in tl for k in _NUM_TYPES)


def _is_temporal_type(t: str) -> bool:
    tl = (t or "").lower()
    return tl == "date" or tl.startswith("date") or "timestamp" in tl


def _typed_lit(val: Any, col_type: str = "") -> str:
    """B3: Emit a properly typed Trino/RisingWave SQL literal matching the target column's SQL type,
    preserving fractional seconds and timezone offsets on timestamps."""
    if val is None:
        return "NULL"
    tl = (col_type or "").lower()
    if tl.startswith("bool"):
        if isinstance(val, bool):
            return "TRUE" if val else "FALSE"
        s = str(val).strip().lower()
        if s in ("true", "1", "yes"):
            return "TRUE"
        if s in ("false", "0", "no"):
            return "FALSE"
    if _is_numeric_type(tl):
        if isinstance(val, (int, float, decimal.Decimal)) and not isinstance(val, bool):
            return str(val)
        s = str(val).strip()
        if _NUM_STR_RE.match(s):
            return s
    if tl == "date" or (tl.startswith("date") and "time" not in tl):
        s = str(val).strip()
        m = _ISO_DATE_ONLY.match(s) or _ISO_TS_RE.match(s)
        if m:
            return f"DATE '{m.group(1)}-{m.group(2)}-{m.group(3)}'"
    if "timestamp" in tl:
        s = str(val).strip()
        mt = _ISO_TS_RE.match(s)
        if mt:
            sec = mt.group(6) or "00"
            frac = f".{mt.group(7)}" if mt.group(7) else ""
            tz_raw = mt.group(8) or ""
            tz = ""
            if tz_raw:
                if tz_raw.upper() == "Z":
                    tz = "+00:00"
                elif len(tz_raw) == 5 and ":" not in tz_raw:
                    tz = f"{tz_raw[:3]}:{tz_raw[3:]}"
                else:
                    tz = tz_raw
            return f"TIMESTAMP '{mt.group(1)}-{mt.group(2)}-{mt.group(3)} {mt.group(4)}:{mt.group(5)}:{sec}{frac}{tz}'"
        md = _ISO_DATE_ONLY.match(s)
        if md:
            return f"TIMESTAMP '{md.group(1)}-{md.group(2)}-{md.group(3)} 00:00:00'"
    return _lit(val)


def _period_bounds(val: str, grain: str) -> tuple[_dt.datetime, _dt.datetime] | None:
    """Compute [start, end) UTC bounds for clicking a time-grain period (B3: sargable & partition-pruning)."""
    s = str(val or "").strip()
    mt = _ISO_TS_RE.match(s)
    md = _ISO_DATE_ONLY.match(s) if not mt else None
    if mt:
        y, mo, dy = int(mt.group(1)), int(mt.group(2)), int(mt.group(3))
        hh, mm, ss = int(mt.group(4)), int(mt.group(5)), int(mt.group(6) or 0)
    elif md:
        y, mo, dy = int(md.group(1)), int(md.group(2)), int(md.group(3))
        hh = mm = ss = 0
    else:
        return None
    try:
        if grain == "P1Y":
            return _dt.datetime(y, 1, 1), _dt.datetime(y + 1, 1, 1)
        if grain == "P3M":
            q_mo = ((mo - 1) // 3) * 3 + 1
            ny, nmo = (y + 1, 1) if q_mo == 10 else (y, q_mo + 3)
            return _dt.datetime(y, q_mo, 1), _dt.datetime(ny, nmo, 1)
        if grain == "P1M":
            ny, nmo = (y + 1, 1) if mo == 12 else (y, mo + 1)
            return _dt.datetime(y, mo, 1), _dt.datetime(ny, nmo, 1)
        if grain == "P1W":
            start = _dt.datetime(y, mo, dy)
            return start, start + _dt.timedelta(days=7)
        if grain == "P1D":
            start = _dt.datetime(y, mo, dy)
            return start, start + _dt.timedelta(days=1)
        if grain == "PT1H":
            start = _dt.datetime(y, mo, dy, hh, 0, 0)
            return start, start + _dt.timedelta(hours=1)
        if grain == "PT1M":
            start = _dt.datetime(y, mo, dy, hh, mm, 0)
            return start, start + _dt.timedelta(minutes=1)
        if grain == "PT1S":
            start = _dt.datetime(y, mo, dy, hh, mm, ss)
            return start, start + _dt.timedelta(seconds=1)
    except ValueError:
        return None
    return None


def _period_range_clause(col_sql: str, val: str, grain: str, col_type: str = "") -> str | None:
    bounds = _period_bounds(val, grain)
    if not bounds:
        return None
    start, end = bounds
    tl = (col_type or "").lower()
    if tl == "date" or (tl.startswith("date") and "time" not in tl):
        return f"{col_sql} >= DATE '{start.strftime('%Y-%m-%d')}' AND {col_sql} < DATE '{end.strftime('%Y-%m-%d')}'"
    return (f"{col_sql} >= TIMESTAMP '{start.strftime('%Y-%m-%d %H:%M:%S')}' "
            f"AND {col_sql} < TIMESTAMP '{end.strftime('%Y-%m-%d %H:%M:%S')}'")


TIME_DRILL_CHAIN = ("P1Y", "P3M", "P1M", "P1D")


def apply_drill(chart: dict, drill: list | None) -> tuple[dict, list[dict]]:
    """H2 + B1: Safely apply viewer click-to-drill-down steps on the server.
    NEVER trusts arbitrary column names from the request — derives the target column strictly
    from the chart's own time axis or dim1->dim2 hierarchy."""
    if not drill or not isinstance(drill, list):
        return chart, []
    p = dict(chart.get("params") or {})
    if not p.get("drill_down"):
        raise ApiError("Drill-down is not enabled on this chart.")
    drilled = {**chart, "params": p}
    extra: list[dict] = []
    for step in drill[:4]:
        if not isinstance(step, dict):
            continue
        val = step.get("val")
        cur_grain = str(p.get("time_grain_sqla") or "").strip()
        if cur_grain in TIME_DRILL_CHAIN and step.get("nextGrain") in TIME_DRILL_CHAIN:
            idx = TIME_DRILL_CHAIN.index(cur_grain)
            expected_next = TIME_DRILL_CHAIN[min(idx + 1, len(TIME_DRILL_CHAIN) - 1)]
            if step.get("nextGrain") != expected_next:
                continue
            # B1: ALWAYS take the time column from the chart's own definition, ignoring step["col"]!
            chart_time_col = p.get("x_axis") or p.get("granularity_sqla") or ((p.get("groupby") or [None])[0])
            if isinstance(chart_time_col, dict):
                chart_time_col = chart_time_col.get("column_name")
            chart_time_col = str(chart_time_col or "").strip()
            if not chart_time_col:
                continue
            bounds = _period_bounds(str(val or ""), cur_grain)
            if not bounds:
                continue
            extra.append({"table": chart["table_ref"], "column": chart_time_col, "op": "=", "value": str(val), "grain": cur_grain})
            p["time_grain_sqla"] = expected_next
        else:
            # Category 2-level hierarchy: only allow drilling from chart's own dim1 -> dim2
            dim1 = p.get("x_axis") or ((p.get("groupby") or [None])[0])
            gb = list(p.get("groupby") or [])
            dim2 = gb[0] if (p.get("x_axis") and gb) else (gb[1] if len(gb) >= 2 else None)
            if isinstance(dim1, dict):
                dim1 = dim1.get("column_name")
            if isinstance(dim2, dict):
                dim2 = dim2.get("column_name")
            req_col = str(step.get("col") or "").strip()
            if not dim1 or not dim2 or (req_col and req_col != str(dim1)):
                continue
            extra.append({"table": chart["table_ref"], "column": str(dim1), "op": "=", "value": val})
            if p.get("x_axis"):
                p["x_axis"] = str(dim2)
                p.pop("groupby", None)
            else:
                p["groupby"] = [str(dim2)]
    return drilled, extra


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
    if isinstance(m, str):
        s = m.strip()
        if s.lower() in ("count", "count(*)"):
            return "COUNT(*)", "count", None
        hit = measures.get(s.lower())
        if hit:
            expr = str(hit["expression"]).strip()
            _assert_safe_expr(expr, "metric")
            return expr, hit["name"], hit.get("format") or None
        raise ApiError(f"Unknown saved measure {s!r} on this table.")
    if isinstance(m, dict):
        etype = (m.get("expressionType") or "").upper()
        if etype == "SQL" or (m.get("sqlExpression") and etype != "SIMPLE"):
            expr = str(m.get("sqlExpression") or "").strip()
            _assert_safe_expr(expr, "metric")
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
    if isinstance(col, dict):
        if col.get("sqlExpression"):
            expr = str(col["sqlExpression"]).strip()
            _assert_safe_expr(expr, "dimension")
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


def _grain_of(col: Any, params: dict, known_cols: Any, main: bool = False) -> str | None:
    """The chart's time grain if `col`, a heatmap's or pivot table's dimension, is a date or time; None for other columns.
    `main`: the time axis, when the column types aren't known."""
    grain = params.get("time_grain_sqla") or None
    if not grain or isinstance(col, dict):                                  # (a dict: its own timeGrain, or an expression)
        return None
    if isinstance(known_cols, dict):
        return grain if _is_temporal_type(str({k.lower(): v for k, v in known_cols.items()}.get(str(col).lower()) or "").lower()) else None
    return grain if main or col in (params.get("x_axis"), params.get("granularity_sqla")) else None


def _compile_where(adhoc_filters: list | None, extra_filters: list | None, table_ref: str,
                   known_cols: set[str] | dict[str, str] | None = None) -> tuple[str, list[str]]:
    """Compile WHERE clauses with column-type awareness (B3) and track skipped extra filters (M5)."""
    col_types: dict[str, str] = {}
    col_names: set[str] | None = None
    if isinstance(known_cols, dict):
        col_types = {k.lower(): str(v or "").lower() for k, v in known_cols.items()}
        col_names = set(col_types.keys())
    elif known_cols is not None:
        col_names = {c.lower() for c in known_cols}

    clauses: list[str] = []
    skipped: list[str] = []

    for f in adhoc_filters or []:
        if not isinstance(f, dict):
            continue
        if (f.get("clause") or "WHERE").upper() != "WHERE":
            raise ApiError(f"a {str(f['clause']).upper()} filter isn't supported in a native chart: filter on a column, or chart a view that has the filter in it.")
        etype = (f.get("expressionType") or "").upper()
        if etype == "SQL" or (f.get("sqlExpression") and etype != "SIMPLE"):
            expr = str(f.get("sqlExpression") or "").strip()
            if not expr:
                continue
            _assert_safe_expr(expr, "filter")
            clauses.append(f"({expr})")
        elif etype == "SIMPLE":
            subj = str(f.get("subject") or "").strip()
            op = str(f.get("operator") or "==").upper()
            comp = f.get("comparator")
            if op == "TEMPORAL_RANGE" and str(comp or "").strip().lower() not in ("", "no filter"):
                raise ApiError(f"the time range {comp!r} on {subj or 'a column'} isn't supported in a native chart: use a WHERE filter, such as "
                               "order_date >= current_date - interval '30' day.")
            if not subj or op == "TEMPORAL_RANGE":
                continue
            if op not in SIMPLE_OPS:
                raise ApiError(f"Unsupported filter operator {op!r}.")
            ctype = col_types.get(subj.lower(), "")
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
                    clauses.append(f"{_q(subj)} {op} ({', '.join(_typed_lit(v, ctype) for v in vals)})")
            elif op == "ILIKE":
                clauses.append(f"LOWER(CAST({_q(subj)} AS VARCHAR)) LIKE LOWER({_lit(comp)})")
            else:
                sql_op = "=" if op == "==" else op
                clauses.append(f"{_q(subj)} {sql_op} {_typed_lit(comp, ctype)}")

    # Interactive dashboard slicers & click-to-cross-filters
    for ef in extra_filters or []:
        if not isinstance(ef, dict):
            continue
        col = str(ef.get("column") or "").strip()
        if not col:
            continue
        ftable = str(ef.get("table") or "").strip()
        is_cross_table = bool(ftable and ftable != table_ref)
        if is_cross_table:
            # Allow cross-table filtering when column name matches a known column of this chart's table
            if not (col_names is not None and col.lower() in col_names):
                if col not in skipped:
                    skipped.append(col)
                continue
        if col_names is not None and col.lower() not in col_names:
            if col not in skipped:
                skipped.append(col)
            continue
        op = str(ef.get("op") or "=").upper()
        val = ef.get("value")
        grain = str(ef.get("grain") or "").strip()
        ctype = col_types.get(col.lower(), "")
        # Skip ONLY cross-table temporal filters when target table has same column name with a non-temporal type
        # (a date filter on a text column of its OWN table continues to work via CAST(col AS DATE))
        if is_cross_table and (grain in GRAIN_TO_UNIT or ef.get("value_type") == "date") and ctype and not _is_temporal_type(ctype):
            if col not in skipped:
                skipped.append(col)
            continue
        col_sql = _q(col)
        if op in ("IN", "NOT IN"):
            vals = val if isinstance(val, list) else [val]
            vals = [v for v in vals if v is not None and v != ""]
            if vals:
                clauses.append(f"{col_sql} {op} ({', '.join(_typed_lit(v, ctype) for v in vals)})")
        elif op in ("IS NULL", "IS NOT NULL"):
            clauses.append(f"{col_sql} {op}")
        elif op in SIMPLE_OPS:
            sql_op = "=" if op == "==" else op
            if val is None:
                clauses.append(f"{col_sql} IS NULL" if sql_op == "=" else f"{col_sql} IS NOT NULL")
            elif ef.get("value_type") == "date" and isinstance(val, str) and _ISO_DATE_ONLY.match(val.strip()):
                ds = val.strip()
                if "timestamp" in ctype:
                    if sql_op == "<=":
                        # Inclusive end date on timestamp: < next day 00:00:00
                        b = _period_bounds(ds, "P1D")
                        if b:
                            clauses.append(f"{col_sql} < TIMESTAMP '{b[1].strftime('%Y-%m-%d %H:%M:%S')}'")
                        else:
                            clauses.append(f"CAST({col_sql} AS DATE) <= DATE '{ds}'")
                    elif sql_op == ">=":
                        clauses.append(f"{col_sql} >= TIMESTAMP '{ds} 00:00:00'")
                    else:
                        clauses.append(f"CAST({col_sql} AS DATE) {sql_op} DATE '{ds}'")
                else:
                    clauses.append(f"CAST({col_sql} AS DATE) {sql_op} DATE '{ds}'")
            elif grain in GRAIN_TO_UNIT and sql_op == "=" and isinstance(val, str):
                # B3: sargable half-open range (works on Trino date/timestamp AND RisingWave, enables partition pruning)
                rng = _period_range_clause(col_sql, val, grain, ctype)
                if rng:
                    clauses.append(f"({rng})")
                else:
                    lhs = f"date_trunc('{GRAIN_TO_UNIT[grain]}', {col_sql})"
                    clauses.append(f"{lhs} = {_typed_lit(val, ctype)}")
            elif op == "ILIKE":
                clauses.append(f"LOWER(CAST({col_sql} AS VARCHAR)) LIKE LOWER({_lit(val)})")
            else:
                clauses.append(f"{col_sql} {sql_op} {_typed_lit(val, ctype)}")

    return ((" WHERE " + " AND ".join(clauses)) if clauses else ""), skipped


def _parse_order_by_col(o: Any) -> tuple[str, bool] | None:
    try:
        col, asc = json.loads(o) if isinstance(o, str) else o
    except (ValueError, TypeError):
        return None
    if isinstance(col, str) and col.strip():
        return col.strip(), bool(asc)
    return None


MAX_PARTS = 1_000                     # columns, measures or filters of a chart


def compile_chart_sql(table_ref: str, viz_type: str, params: dict,
                      extra_filters: list | None = None,
                      known_cols: set[str] | dict[str, str] | None = None) -> dict:
    """_compile_chart_sql, with its expressions' lengths added up."""
    token = _sofar.set([0])
    try:
        return _compile_chart_sql(table_ref, viz_type, params, extra_filters, known_cols)
    finally:
        _sofar.reset(token)


def _compile_chart_sql(table_ref: str, viz_type: str, params: dict, extra_filters: list | None, known_cols) -> dict:
    """Compile a chart definition into executable Trino or RisingWave SQL.

    Returns:
      {"sql": str | None, "catalog": str, "live": bool, "limit": int, "reverse_rows": bool,
       "dimensions": [str], "metrics": [str], "measure_formats": {label: fmt}, "skipped_filters": [str]}
    """
    from . import reports as rpt
    params = params or {}
    if viz_type in ("markdown", "note") or not table_ref:
        return {"sql": None, "catalog": "", "live": False, "limit": 0, "reverse_rows": False,
                "dimensions": [], "metrics": [], "measure_formats": {}, "skipped_filters": []}
    if viz_type not in SUPPORTED_VIZ_TYPES:
        raise ApiError(f"Unsupported chart type {viz_type!r}.")
    if (sub := rpt.subquery_in(params)) is not None:
        raise ApiError(f"{sub[:160]!r}: {rpt.SUBQUERY_HINT}")

    from_sql, catalog, _tbl, is_live = _parse_table_ref(table_ref)
    measures = _measures_map(table_ref)
    for k in ("groupby", "groupbyRows", "groupbyColumns", "metrics", "all_columns", "columns", "order_by_cols", "adhoc_filters"):
        if isinstance(params.get(k), list) and len(params[k]) > MAX_PARTS:
            raise ApiError(f"A chart has at most {MAX_PARTS:,} {k}.")
    if len(extra_filters or []) > MAX_PARTS:
        raise ApiError(f"A chart takes at most {MAX_PARTS:,} filters.")
    if _values(params.get("adhoc_filters"), "comparator") + _values(extra_filters, "value") > MAX_VALUES:
        raise ApiError(f"A chart's filters compare with at most {MAX_VALUES:,} values together.")
    where_sql, skipped_filters = _compile_where(params.get("adhoc_filters"), extra_filters, table_ref, known_cols)
    raw_lim = params.get("row_limit")
    if raw_lim in (None, ""):
        parsed_lim = 10000 if params.get("time_grain_sqla") else 1000
    else:
        try:
            parsed_lim = int(raw_lim)
        except (ValueError, TypeError):
            raise ApiError("row_limit must be a whole number.")
    max_lim = MAX_SCATTER_ROWS if viz_type in ("scatter", "echarts_timeseries_scatter") else MAX_ROWS
    limit = max(1, min(parsed_lim, max_lim))
    fetch_limit = limit + 1  # H9: request +1 row to detect truncation honestly

    # 1. Raw Table mode
    if viz_type == "table" and params.get("query_mode") == "raw":
        sel_parts: list[str] = []
        cols: list[str] = []
        for raw_c in (params.get("all_columns") or []):
            if isinstance(raw_c, dict):
                expr, lbl = _compile_dim(raw_c)
                sel_parts.append(f"{expr} AS {_q(lbl)}")
                cols.append(lbl)
            elif str(raw_c).strip():
                cname = str(raw_c).strip()
                sel_parts.append(_q(cname))
                cols.append(cname)
        sel = ", ".join(sel_parts) if sel_parts else "*"
        orders = []
        for o in params.get("order_by_cols") or []:
            parsed = _parse_order_by_col(o)
            if parsed:
                orders.append(f"{_q(parsed[0])} {'ASC' if parsed[1] else 'DESC'}")
        order_sql = (" ORDER BY " + ", ".join(orders)) if orders else ""
        sql = f"SELECT {sel} FROM {from_sql}{where_sql}{order_sql} LIMIT {fetch_limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": False,
                "dimensions": cols, "metrics": [], "measure_formats": {}, "skipped_filters": skipped_filters}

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
            # H9: keep newest periods when trendline exceeds limit, then reverse chronologically
            sql = (f"SELECT {x_expr} AS {_q(x_lbl)}, {m_expr} AS {_q(m_lbl)} "
                   f"FROM {from_sql}{where_sql} GROUP BY 1 ORDER BY 1 DESC LIMIT {fetch_limit}")
            return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": True,
                    "dimensions": [x_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {},
                    "skipped_filters": skipped_filters}
        sql = f"SELECT {m_expr} AS {_q(m_lbl)} FROM {from_sql}{where_sql} LIMIT 1"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": 1, "reverse_rows": False,
                "dimensions": [], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {},
                "skipped_filters": skipped_filters}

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
        x_expr, x_lbl = _compile_dim(x_col, _grain_of(x_col, params, known_cols, main=True))
        y_expr, y_lbl = _compile_dim(y_col, _grain_of(y_col, params, known_cols))
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        sql = (f"SELECT {x_expr} AS {_q(x_lbl)}, {y_expr} AS {_q(y_lbl)}, {m_expr} AS {_q(m_lbl)} "
               f"FROM {from_sql}{where_sql} GROUP BY 1, 2 ORDER BY 1 ASC, 2 ASC LIMIT {fetch_limit}")
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": False,
                "dimensions": [x_lbl, y_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {},
                "grained": [lbl for lbl, expr in ((x_lbl, x_expr), (y_lbl, y_expr)) if expr.startswith("date_trunc(")],
                "skipped_filters": skipped_filters}

    # 3b. Pivot Table (groupbyRows x groupbyColumns + metrics)
    if viz_type == "pivot_table_v2":
        raw_rows = list(params.get("groupbyRows") or [])
        if not raw_rows and params.get("x_axis"):
            raw_rows = [params["x_axis"]]
        raw_cols = list(params.get("groupbyColumns") or [])
        if not raw_cols and params.get("groupby"):
            raw_cols = [g for g in params["groupby"] if g not in raw_rows]
        row_dims = [_compile_dim(c, _grain_of(c, params, known_cols)) for c in raw_rows]
        col_dims = [_compile_dim(c, _grain_of(c, params, known_cols)) for c in raw_cols]
        rows_called = {r[1] for r in row_dims}
        dims = row_dims + [d for d in col_dims if d[1] not in rows_called]
        raw_metrics = list(params.get("metrics") or []) or ([params["metric"]] if params.get("metric") else ["count"])
        compiled_metrics = [_compile_metric(m, measures) for m in raw_metrics]
        measure_formats = {lbl: fmt for _, lbl, fmt in compiled_metrics if fmt}
        sel_parts = [f"{e} AS {_q(lbl)}" for e, lbl in dims] + [f"{e} AS {_q(lbl)}" for e, lbl, _ in compiled_metrics]
        group_sql = (" GROUP BY " + ", ".join(str(i) for i in range(1, len(dims) + 1))) if dims else ""
        order_sql = (" ORDER BY " + ", ".join(f"{i} ASC" for i in range(1, len(dims) + 1))) if dims else ""
        sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql}{order_sql} LIMIT {fetch_limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": False,
                "dimensions": [lbl for _, lbl in dims], "metrics": [lbl for _, lbl, _ in compiled_metrics],
                "measure_formats": measure_formats, "skipped_filters": skipped_filters,
                "grained": [lbl for e, lbl in dims if e.startswith("date_trunc(")]}

    # 3c. Gauge / Target Meter (single scalar metric)
    if viz_type == "gauge":
        raw_m = params.get("metric") or (params.get("metrics") or [None])[0] or "count"
        m_expr, m_lbl, m_fmt = _compile_metric(raw_m, measures)
        sql = f"SELECT {m_expr} AS {_q(m_lbl)} FROM {from_sql}{where_sql} LIMIT 1"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": 1, "reverse_rows": False,
                "dimensions": [], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {},
                "skipped_filters": skipped_filters}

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
               f"FROM {from_sql}{where_sql} GROUP BY 1{order_sql} LIMIT {fetch_limit}")
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": False,
                "dimensions": [d_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {},
                "skipped_filters": skipped_filters}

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
        sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql} ORDER BY {len(dims) + 1} DESC LIMIT {fetch_limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": False,
                "dimensions": [lbl for _, lbl in dims], "metrics": [m_lbl],
                "measure_formats": {m_lbl: m_fmt} if m_fmt else {}, "skipped_filters": skipped_filters}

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
        if params.get("scatter_raw"):
            # Row-level high-density scatter: select raw numeric columns without GROUP BY
            raw_cols = [xm, ym]
            if params.get("size_metric"):
                raw_cols.append(params["size_metric"])
            compiled_raw = [_compile_dim(c) for c in raw_cols]
            sel_parts = [f"{e} AS {_q(lbl)}" for e, lbl in dims] + [f"{e} AS {_q(lbl)}" for e, lbl in compiled_raw]
            order_idx = len(dims) + 1  # order by X ASC for deterministic chronological plots
            sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql} ORDER BY {order_idx} ASC LIMIT {fetch_limit}"
            return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": False,
                    "dimensions": [lbl for _, lbl in dims], "metrics": [lbl for _, lbl in compiled_raw],
                    "measure_formats": {}, "skipped_filters": skipped_filters}
        raw_ms = [xm, ym]
        if params.get("size_metric"):
            raw_ms.append(params["size_metric"])
        compiled_ms = [_compile_metric(m, measures) for m in raw_ms]
        measure_formats = {lbl: fmt for _, lbl, fmt in compiled_ms if fmt}
        sel_parts = [f"{e} AS {_q(lbl)}" for e, lbl in dims] + [f"{e} AS {_q(lbl)}" for e, lbl, _ in compiled_ms]
        group_sql = (" GROUP BY " + ", ".join(str(i) for i in range(1, len(dims) + 1))) if dims else ""
        order_idx = len(dims) + 2  # order by Y metric DESC
        sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql} ORDER BY {order_idx} DESC LIMIT {fetch_limit}"
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": limit, "reverse_rows": False,
                "dimensions": [lbl for _, lbl in dims], "metrics": [lbl for _, lbl, _ in compiled_ms],
                "measure_formats": measure_formats, "skipped_filters": skipped_filters}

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
               f"FROM {from_sql}{where_sql} GROUP BY 1 ORDER BY 2 DESC LIMIT {sql_lim + 1}")
        return {"sql": sql, "catalog": catalog, "live": is_live, "limit": sql_lim, "reverse_rows": False,
                "dimensions": [d_lbl], "metrics": [m_lbl], "measure_formats": {m_lbl: m_fmt} if m_fmt else {},
                "skipped_filters": skipped_filters}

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
    # - Timed line/area/bar/scatter charts keep the NEWEST rows (H9: ORDER BY 1 DESC LIMIT limit+1, reversed in Python).
    # - Explicit x_axis_sort honors the named column/metric.
    # - Categorical bars & aggregate tables with order_desc order by first metric DESC.
    is_line_like = viz_type in ("echarts_timeseries_line", "echarts_area", "echarts_timeseries_scatter", "scatter")
    x_sort = params.get("x_axis_sort")
    reverse_rows = False
    if grain or (is_line_like and dims and not params.get("order_desc")):
        if dims:
            order_sql = " ORDER BY 1 DESC"
            reverse_rows = True
        else:
            order_sql = ""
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

    sql = f"SELECT {', '.join(sel_parts)} FROM {from_sql}{where_sql}{group_sql}{order_sql} LIMIT {fetch_limit}"
    return {
        "sql": sql,
        "catalog": catalog,
        "live": is_live,
        "limit": limit,
        "reverse_rows": reverse_rows,
        "dimensions": [lbl for _, lbl in dims],
        "metrics": [lbl for _, lbl, _ in compiled_metrics],
        "measure_formats": measure_formats,
        "skipped_filters": skipped_filters,
    }


def _json_val(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        # H7: NaN / Infinity cannot serialize to RFC-8259 JSON -> return None
        return None if (math.isnan(v) or math.isinf(v)) else v
    if isinstance(v, decimal.Decimal):
        if not v.is_finite():
            return None
        return float(v)
    if isinstance(v, (_dt.datetime, _dt.date)):
        return v.isoformat()
    if isinstance(v, bytes):
        try:
            return v.decode("utf-8")
        except UnicodeDecodeError:
            return v.hex()
    return str(v)


def _csv_val(v: Any) -> Any:
    """M3: Preserve exact Decimal / large-int precision in CSV exports without float64 rounding."""
    if v is None:
        return ""
    if isinstance(v, float):
        return "" if (math.isnan(v) or math.isinf(v)) else v
    if isinstance(v, decimal.Decimal):
        return "" if not v.is_finite() else format(v, "f")
    if isinstance(v, (_dt.datetime, _dt.date)):
        return v.isoformat()
    if isinstance(v, bytes):
        try:
            return v.decode("utf-8")
        except UnicodeDecodeError:
            return v.hex()
    return v


async def _table_columns(user: User, pid: str, table_ref: str) -> dict[str, str] | None:
    """B3: Return {col_lower: sql_type_lower} so filter literals match Trino/RisingWave column types."""
    from . import reports as rpt
    parts = (table_ref or "").split(".")
    if len(parts) != 3:
        return None
    try:
        cols = await (rt.columns(pid, parts[2]) if parts[0] == rpt.LIVE else svc.describe(user, *parts))
        return {c["name"].lower(): str(c.get("type") or "").lower() for c in cols}
    except Exception:
        return None


async def run_chart_query(user: User, pid: str, chart: dict,
                          extra_filters: list | None = None,
                          drill: list | None = None,
                          keep_raw: bool = False) -> dict:
    """Execute a native chart's query as the signed-in user (Trino/OPA or RisingWave)."""
    t0 = time.monotonic()
    active_chart, drill_filters = apply_drill(chart, drill) if drill else (chart, [])
    all_extra = list(extra_filters or []) + drill_filters
    viz = active_chart["viz_type"]
    table_ref = active_chart["table_ref"]
    params = active_chart["params"]
    if viz in ("markdown", "note"):
        return {
            "columns": [], "rows": [], "rowcount": 0, "truncated": False, "sql": None,
            "dimensions": [], "metrics": [], "measure_formats": {}, "skipped_filters": [],
            "elapsed_ms": 0, "error": None,
        }
    needs_types = bool(all_extra or (params or {}).get("adhoc_filters")
                       or (viz in ("heatmap_v2", "pivot_table_v2") and (params or {}).get("time_grain_sqla")))
    known_cols = await _table_columns(user, pid, table_ref) if needs_types else None
    compiled = compile_chart_sql(table_ref, viz, params, extra_filters=all_extra, known_cols=known_cols)
    sql = compiled["sql"]
    if not sql:
        return {"columns": [], "rows": [], "rowcount": 0, "truncated": False, "sql": None,
                "dimensions": [], "metrics": [], "measure_formats": {}, "skipped_filters": [],
                "elapsed_ms": 0, "error": None}
    fetch_cap = compiled["limit"] + 1
    try:
        if compiled["live"]:
            cols, rows = await rt.sql(pid, False, sql, limit=fetch_cap)
        else:
            cols, rows = await svc.run_sql(user, sql, catalog=compiled["catalog"], limit=fetch_cap)
    except ApiError as e:
        return {
            "columns": [], "rows": [], "rowcount": 0, "truncated": False, "sql": sql,
            "dimensions": compiled["dimensions"], "metrics": compiled["metrics"],
            "measure_formats": compiled["measure_formats"],
            "skipped_filters": compiled.get("skipped_filters") or [],
            "elapsed_ms": int((time.monotonic() - t0) * 1000),
            "error": str(e),
        }
    truncated = len(rows) > compiled["limit"]
    rows = list(rows[:compiled["limit"]])
    if compiled.get("reverse_rows"):
        rows.reverse()
    clean_rows = [[_json_val(cell) for cell in row] for row in rows]
    out = {
        "columns": list(cols),
        "rows": clean_rows,
        "rowcount": len(clean_rows),
        "truncated": truncated,
        "sql": sql,
        "dimensions": compiled["dimensions"],
        "metrics": compiled["metrics"],
        "measure_formats": compiled["measure_formats"],
        "skipped_filters": compiled.get("skipped_filters") or [],
        "grained": compiled.get("grained") or [],
        "elapsed_ms": int((time.monotonic() - t0) * 1000),
        "error": None,
    }
    if keep_raw:
        out["_raw_rows"] = rows
    return out


async def filter_values_info(user: User, pid: str, table_ref: str, column: str, limit: int = 200) -> tuple[list[Any], bool]:
    """Distinct sorted values + truncated flag (M4) for dashboard slicer dropdowns (respects per-user RLS/CLS)."""
    from_sql, catalog, _tbl, is_live = _parse_table_ref(table_ref)
    col = _q(column)
    lim = max(1, min(int(limit), 500))
    fetch_lim = lim + 1
    sql = f"SELECT DISTINCT {col} FROM {from_sql} WHERE {col} IS NOT NULL ORDER BY 1 ASC LIMIT {fetch_lim}"
    if is_live:
        _, rows = await rt.sql(pid, False, sql, limit=fetch_lim)
    else:
        _, rows = await svc.run_sql(user, sql, catalog=catalog, limit=fetch_lim)
    truncated = len(rows) > lim
    return [_json_val(r[0]) for r in rows[:lim]], truncated


async def filter_values(user: User, pid: str, table_ref: str, column: str, limit: int = 200) -> list[Any]:
    vals, _ = await filter_values_info(user, pid, table_ref, column, limit=limit)
    return vals


async def chart_csv(user: User, pid: str, dash_id: int, chart_id: int,
                    extra_filters: list | None = None,
                    drill: list | None = None) -> tuple[str, bytes]:
    """Export a native chart's data as CSV (M2 formula-safe + UTF-8 BOM via results.as_csv, M3 exact Decimals, drilled)."""
    from . import dlp, reports as rpt, tenant
    from .services import Forbidden
    if not tenant.on("downloads"):
        raise Forbidden("Downloads are turned off on this platform (Configuration › Platform policy).")
    chart = get_chart(dash_id, chart_id)
    if chart is None:
        raise ApiError("That chart isn't on this report.")
    res = await run_chart_query(user, pid, chart, extra_filters=extra_filters, drill=drill, keep_raw=True)
    if res.get("error"):
        raise ApiError(res["error"])
    # DLP check for lakehouse tables (exact compiled SQL, per signed-in user)
    t = chart["table_ref"]
    if t and t.count(".") == 2 and not t.startswith(rpt.LIVE + ".") and res.get("sql"):
        lh, schema, _tbl = t.split(".")
        warn = await dlp.check_download_now(pid, res["sql"], lh, schema, sub=user.sub)
        if warn:
            from . import audit
            audit.record(user.username, getattr(user, "sub", ""), "studio", "Downloaded unmasked private data", pid=pid, target=f"report {dash_id}", detail={"chart": chart_id, "why": warn})
    col_cfg = (chart.get("params") or {}).get("column_config") or {}
    keep_idxs = [i for i, col in enumerate(res["columns"]) if (col_cfg.get(col) or {}).get("visible") is not False]
    headers = [str((col_cfg.get(res["columns"][i]) or {}).get("label") or res["columns"][i]) for i in keep_idxs]
    raw_rows = res.get("_raw_rows") if res.get("_raw_rows") is not None else res["rows"]
    csv_rows = [[_csv_val(row[i]) for i in keep_idxs] for row in raw_rows]
    safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", chart["name"]).strip("_") or f"chart_{chart_id}"
    return f"{safe_name}.csv", results.as_csv(headers, csv_rows)


CONVERTIBLE_LAYOUT_TYPES = {"ROOT", "GRID", "ROW", "COLUMN", "HEADER", "CHART", "DIVIDER"}

# H5: Explicit allowlist of Superset/Native chart param keys the native engine supports (or harmless display options).
# Any other param key with a non-empty value (e.g. time_compare, rolling_type, contributionMode, percent_metrics,
# resample_rule, timeseries_limit_metric) is refused explicitly so conversion NEVER silently alters numbers.
CONVERTIBLE_PARAM_KEYS = {
    # Query & data definition
    "query_mode", "x_axis", "y_axis", "granularity_sqla", "time_grain_sqla",
    "groupby", "groupbyRows", "groupbyColumns", "all_columns", "all_columns_x", "all_columns_y",
    "metric", "metrics", "adhoc_filters", "row_limit", "series_limit",
    "order_desc", "order_by_cols", "x_axis_sort", "x_axis_sort_asc",
    "time_range", "aggregateFunction",
    # Visual & formatting (supported by report-native.js)
    "orientation", "stack", "stack_percent", "donut", "label_type", "other_bucket",
    "logAxis", "log_axis", "truncateYAxis", "truncate_y_axis",
    "y_axis_bounds", "y_min", "y_max", "x_min", "x_max", "y_axis_title", "x_axis_title", "x_axis_format", "y_axis_suffix",
    "y_axis_2_title", "y_axis_2_format", "y2_min", "y2_max",
    "y_axis_format", "number_format", "valueFormat", "currency_format",
    "show_legend", "legendOrientation", "show_value", "show_values", "show_labels",
    "show_cell_bars", "show_totals", "show_header", "show_metric_name",
    "subheader", "subtitle", "source_note", "canvas_theme", "conditional_formatting", "column_config",
    "series_config", "series_order", "label_colors", "reference_lines", "annotations",
    "heatmap_ramp", "heatmap_center", "heatmap_min", "heatmap_max", "heatmap_suffix", "heatmap_decimals",
    "x_order", "y_order", "dumbbell_mode", "dumbbell_labels", "end_labels",
    "compare_lag", "compare_suffix", "invert_delta_color", "kpi_target", "kpi_target_label",
    "ignore_cross_filters", "ignore_slicers", "drill_down", "pivot_heatmap",
    "gauge_min", "gauge_max", "gauge_target",
    "scatter_mode", "scatter_raw", "point_size", "point_opacity", "entity", "x_metric", "y_metric", "size_metric",
    "markdown", "section_header",
    # Harmless Superset display-only metadata (does not change data values)
    "color_scheme", "linear_color_scheme", "rich_tooltip", "tooltip_time_format",
    "x_axis_time_format", "x_axis_force_categorical", "markerEnabled", "markerSize",
    "allow_render_html", "colOrder", "rowOrder", "sort_x_axis", "sort_y_axis",
    "show_empty_columns", "table_timestamp_format", "header_font_size", "subheader_font_size",
    "outerRadius", "innerRadius", "labels_outside", "show_labels_threshold",
    "x_ticks_layout", "bottom_margin", "left_margin", "normalize_across", "xscale_interval", "yscale_interval",
    "include_search", "page_length", "server_page_length", "order_bars", "show_controls", "only_total",
    "zoomable", "minorTicks", "minorSplitLine", "y_axis_title_margin", "y_axis_title_position",
    "x_axis_title_margin", "x_axis_title_position", "legendType", "legendMargin", "color_pn", "show_timestamp",
    "opacity", "truncateXAxis", "truncate_metric", "tooltipSortByMetric", "show_extra_controls",
}

# Known harmless Superset editor defaults that do nothing when left at their default value
_HARMLESS_PARAM_DEFAULTS = {
    "rolling_type": {"none"},
    "comparison_type": {"values"},
    "contributionMode": {"none"},
    "resample_method": {"none"},
    "resample_rule": {"none"},
}


def _is_active_param(k: str, v: Any, params: dict | None = None) -> bool:
    if v is None or v is False or v == "" or v == [] or v == {}:
        return False
    # Forecast period/interval are stored by Superset's UI even when forecasting is turned off
    if k in ("forecastPeriods", "forecastInterval") and not (params or {}).get("forecastEnabled"):
        return False
    if k in _HARMLESS_PARAM_DEFAULTS and isinstance(v, str) and v.strip().lower() in _HARMLESS_PARAM_DEFAULTS[k]:
        return False
    if k == "time_compare" and isinstance(v, list) and all(str(x).strip().lower() in ("", "no comparison") for x in v):
        return False
    return True


class NotConvertible(ApiError):
    """A Superset report that would lose something, or show other numbers, as a native one."""


def _validate_convertible(defn: dict) -> list[dict]:
    """H5: Strict allowlist check — refuse unsupported layout nodes, chart types, time grains,
    or analytical transforms explicitly instead of silently changing numbers or dropping content."""
    issues: list[str] = []

    # 1. Check layout for unsupported content blocks (e.g. Superset MARKDOWN text blocks, TABS, extra HEADERs)
    for k, node in (defn.get("layout") or {}).items():
        if not isinstance(node, dict):
            continue
        ntype = str(node.get("type") or "").upper()
        if ntype and ntype not in CONVERTIBLE_LAYOUT_TYPES:
            issues.append(f'layout uses unsupported {ntype} block "{k}"')
        elif ntype == "HEADER" and k != "HEADER_ID":
            issues.append(f'layout uses extra HEADER block "{k}"')

    # 2. Check each chart against supported viz types, grains, filters, and param allowlist
    for cname, spec in (defn.get("charts") or {}).items():
        viz = str(spec.get("type") or "")
        params = spec.get("params") or {}
        had = len(issues)
        if viz not in SUPPORTED_VIZ_TYPES:
            issues.append(f'chart "{cname}" uses unsupported visual type "{viz}"')
            continue
        tr = str(params.get("time_range") or "").strip()
        if tr and tr.lower() != "no filter":
            issues.append(f'chart "{cname}" uses Superset time range "{tr}" (set to "No filter" or a WHERE filter first)')
        grain = str(params.get("time_grain_sqla") or "").strip()
        if grain and grain not in GRAIN_TO_UNIT:
            issues.append(f'chart "{cname}" uses unsupported time grain "{grain}"')
        agg_fn = str(params.get("aggregateFunction") or "").strip()
        if agg_fn and agg_fn.lower() not in ("sum", ""):
            issues.append(f'chart "{cname}" uses pivot aggregateFunction "{agg_fn}"')
        stack_val = params.get("stack")
        if isinstance(stack_val, str) and stack_val.strip().lower() not in ("", "false", "true", "stack"):
            issues.append(f'chart "{cname}" uses unsupported stack mode "{stack_val}"')
        # Strict allowlist check: refuse any active param key not in CONVERTIBLE_PARAM_KEYS
        unknown_keys = sorted(k for k, v in params.items() if k not in CONVERTIBLE_PARAM_KEYS and _is_active_param(k, v, params))
        if unknown_keys:
            issues.append(f'chart "{cname}" uses unsupported setting(s): {", ".join(unknown_keys)}')
        for f in (params.get("adhoc_filters") or []):
            if not isinstance(f, dict):
                continue
            clause = str(f.get("clause") or "WHERE").upper()
            if clause != "WHERE":
                issues.append(f'chart "{cname}" uses a {clause} filter')
            etype = str(f.get("expressionType") or "").upper()
            op = str(f.get("operator") or "==").upper()
            if etype == "SIMPLE":
                if op == "TEMPORAL_RANGE":
                    comp = str(f.get("comparator") or "").strip()
                    if comp and comp.lower() != "no filter":
                        issues.append(f'chart "{cname}" uses a TEMPORAL_RANGE filter "{comp}"')
                elif op not in SIMPLE_OPS:
                    issues.append(f'chart "{cname}" uses unsupported filter operator "{op}"')
        try:
            compile_chart_sql(spec.get("table") or "", viz, params)
        except ApiError as e:
            if len(issues) == had:                                          # (else it's said already)
                issues.append(f'chart "{cname}": {e}')

    # 3. Map Superset native_filter_configuration -> Native slicer shape (or refuse incompatible ones)
    converted_filters: list[dict] = []
    for nf in ((defn.get("settings") or {}).get("filters") or []):
        if not isinstance(nf, dict):
            continue
        if nf.get("table") and nf.get("column"):
            converted_filters.append(nf)
            continue
        ftype = str(nf.get("filterType") or "")
        targets = nf.get("targets") or []
        t0 = targets[0] if targets and isinstance(targets[0], dict) else {}
        tbl = t0.get("table") or ""
        col = (t0.get("column") or {}).get("name") if isinstance(t0.get("column"), dict) else ""
        if ftype in ("filter_select", "filter_time") and tbl and col:
            if (nf.get("defaultDataMask") or {}).get("filterState", {}).get("value"):
                issues.append(f'filter "{nf.get("name") or col}" has a default value not yet supported on conversion')
            converted_filters.append({
                "table": tbl,
                "column": col,
                "label": str(nf.get("name") or col),
                "type": "date_range" if ftype == "filter_time" else "multi_select",
            })
        else:
            issues.append(f'dashboard filter "{nf.get("name") or ftype or "unknown"}" cannot be converted automatically')

    if issues:
        raise NotConvertible("Cannot convert cleanly without losing fidelity: " + "; ".join(issues[:5]) + (" …" if len(issues) > 5 else ""))
    return converted_filters


def convert_definition_atomic(pid: str, old_dash_id: int, base_title: str, created_by: str,
                              created_at: float | None, defn: dict, replace: bool = False) -> dict:
    """Shared atomic Superset-definition -> Native Report writer (used by web endpoint & CLI script)."""
    from . import reports as rpt
    converted_filters = _validate_convertible(defn)
    _ensure_tables()
    now = db.now()
    existing_titles = {r["title"].lower() for r in rpt.linked(pid)}
    if replace:
        new_id = int(old_dash_id)
        new_title = base_title
    else:
        cand = f"{base_title} (Native)"
        k = 2
        while cand.lower() in existing_titles:
            cand = f"{base_title} (Native {k})"
            k += 1
        new_title = cand

    chart_ids_by_name: dict[str, int] = {}
    with db.conn() as c:
        if not replace:
            new_id = _next_dashboard_id(c)
        c.execute(
            "insert or replace into native_reports "
            "(dashboard_id, project_id, title, settings_json, layout_json, css, created_by, created_at, updated_at) "
            "values (?,?,?,?,?,?,?,?,?)",
            (new_id, pid, new_title, "{}", "{}", "", created_by or "migrator", created_at or now, now),
        )
        if not replace:
            c.execute(
                "insert or ignore into reports (project_id, dashboard_id, title, created_by, created_at) values (?,?,?,?,?)",
                (pid, new_id, new_title, created_by or "migrator", now),
            )
        c.execute("delete from native_charts where dashboard_id=?", (new_id,))
        for cname, spec in (defn.get("charts") or {}).items():
            viz = str(spec.get("type") or "table")
            table_ref = str(spec.get("table") or "")
            params = _clean_params(viz, spec.get("params") or {})
            cur = c.execute(
                "insert into native_charts (dashboard_id, name, viz_type, table_ref, params_json, created_at, updated_at) "
                "values (?,?,?,?,?,?,?)",
                (new_id, cname, viz, table_ref, json.dumps(params), now, now),
            )
            chart_ids_by_name[cname] = int(cur.lastrowid)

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
        if converted_filters:
            settings["filters"] = converted_filters
        else:
            settings.pop("filters", None)
        css = str(settings.pop("css", "") or "")
        c.execute(
            "update native_reports set settings_json=?, layout_json=?, css=?, updated_at=? where dashboard_id=?",
            (json.dumps(settings), json.dumps(raw_layout), css, now, new_id),
        )
    place_charts(new_id)
    return {"dashboard_id": new_id, "title": new_title, "charts": len(chart_ids_by_name), "replaced": replace}


async def convert_from_superset(user: User, pid: str, dash_id: int, replace: bool = False) -> dict:
    """Convert a legacy Superset report in this workspace to a Native Report atomically (H5 + M9).

    - `replace=False` (default): creates a side-by-side "<Title> (Native)" copy so users can compare safely.
    - `replace=True`: converts `dash_id` in-place inside one transaction (cannot be undone; preserves URL/shares/subs).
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
    return convert_definition_atomic(pid, int(dash_id), row["title"], user.username, row.get("created_at"), defn, replace=replace)


HEAT_RAMPS = ("teal", "magma", "amber_crimson", "diverging", "viridis")
_NUMBERS = {"heatmap_min": None, "heatmap_max": None, "heatmap_center": None, "heatmap_decimals": (0, 6), "point_size": (0.5, 60),
            "point_opacity": (0.01, 1), "x_min": None, "x_max": None}


_COLOR = re.compile(r"#[0-9a-fA-F]{3,8}|[a-zA-Z]{3,30}|(?:rgb|hsl)a?\([\d\s.,%/deg]{3,60}\)|var\(--[\w-]{1,40}\)")


def look_problem(params: dict) -> str:
    """What's wrong with how a chart is to look, in words ("" = nothing): the page leaves out what it doesn't understand
    without a word, so whoever sends it (an agent, mostly) hears it here."""
    def number(v):
        return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
    p = {k: v for k, v in params.items() if v is not None}
    for k, span in _NUMBERS.items():
        if k in p and not (number(p[k]) and (span is None or span[0] <= p[k] <= span[1])):
            return f"{k} is a number" + (f" from {span[0]} to {span[1]}" if span else "") + f", not {p[k]!r}"
    if p.get("heatmap_ramp", "teal") not in HEAT_RAMPS:
        return f"heatmap_ramp is one of {', '.join(HEAT_RAMPS)}, not {p['heatmap_ramp']!r}"
    if p.get("canvas_theme", "") not in ("", "auto", "obsidian"):
        return f"canvas_theme is obsidian, or left out, not {p['canvas_theme']!r}"
    for k in ("show_header", "scatter_raw", "dumbbell_mode"):
        if k in p and not isinstance(p[k], bool):
            return f"{k} is true or false, not {p[k]!r}"
    for k in ("x_order", "y_order", "dumbbell_labels"):
        if k in p and not (isinstance(p[k], list) and all(isinstance(x, (str, int, float)) for x in p[k])):
            return f"{k} is a list of values"
    if "dumbbell_labels" in p and len(p["dumbbell_labels"]) != 2:
        return "dumbbell_labels are two: of the first and the second metric"
    if p.get("dumbbell_mode") and "metrics" in p and len(p["metrics"] or []) < 2:
        return "dumbbell_mode needs two metrics: where a line starts and where it ends"
    if p.get("scatter_raw") and any(isinstance(p.get(k), dict) and p[k].get("aggregate") for k in ("x_metric", "y_metric", "size_metric")):
        return "with scatter_raw every row is a point: x_metric, y_metric and size_metric are column names, not aggregates"
    for rule in p.get("conditional_formatting") or []:
        color = rule.get("colorScheme") if isinstance(rule, dict) else None
        if color and not _COLOR.fullmatch(str(color)):
            return f"colorScheme is a color (#dc2626, rgb(…), hsl(…) or a name), not {color!r}"
    for k in ("reference_lines", "annotations"):
        if k in p and not (isinstance(p[k], list) and all(isinstance(x, dict) for x in p[k])):
            return f"{k} is a list of objects"
    for rl in p.get("reference_lines", []):
        if rl.get("value") in (None, "") or rl.get("axis", "y") not in ("x", "y") or rl.get("style", "dashed") not in ("dashed", "solid", "dotted"):
            return f"a reference line has a value (a number, avg, median, or with axis x a date or category), axis x or y, and style dashed, solid or dotted: {rl!r}"
    for a in p.get("annotations", []):
        if a.get("x") in (None, "") or not number(a.get("y")):
            return f"an annotation has x (a date, category or number) and y (a number): {a!r}"
        if ("label_x" in a) != ("label_y" in a) or ("label_y" in a and not number(a["label_y"])):
            return f"an annotation's label_x and label_y go together (label_y a number): {a!r}"
    return ""


async def validate_chart_query(user: User, pid: str, table_ref: str, viz_type: str, params: dict) -> dict:
    """Run a chart's query once before keeping it (matches add_chart validation contract)."""
    dummy = {"viz_type": viz_type, "table_ref": table_ref, "params": params}
    res = await run_chart_query(user, pid, dummy)
    if res.get("error"):
        return {"rows": 0, "sample": [], "error": res["error"], "query": res.get("sql")}
    cols = res["columns"]
    sample = [dict(zip(cols, row)) for row in res["rows"][:5]]
    return {"rows": res["rowcount"], "sample": sample, "error": None, "query": res.get("sql")}
