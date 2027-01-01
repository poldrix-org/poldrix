"""Reports as text (for definitions.py): a dashboard with its charts, where everything is named instead of
numbered, so the same report gives the same bytes in every workspace.

    {"title", "charts": {<name>: {"type", "table": "lh.schema.table", "params", "query"}}, "layout", "settings",
     "columns": {"lh.schema.table": {<column the charts use>: type}}}

Read and written through the reports service as Studio (superset_config, /poldrix/internal/sync): the caller
checked that the person may see, or write in, the workspace, and only its own dashboards are touched.
Datasets are the person's own doing (reports.ensure_dataset). Not in here: datasets of one's own SQL (a report
with one is left out), email subscriptions, who looked at it."""
import json

from . import db, lakefiles, realtime as rt, reports as rpt
from .services import ApiError

NOT_PARAMS = {"datasource", "slice_id", "dashboards", "dashboardId", "url_params", "viz_type", "slice_name", "datasource_name", "datasource_type", "extra_form_data", "force", "label_colors",
              "shared_label_colors", "map_label_colors", "standalone", "uuid"}
SETTINGS = ("refresh_frequency", "color_scheme", "label_colors", "cross_filters_enabled", "filter_bar_orientation")
MAX_CHARTS, MAX_LAYOUT = 100, 2000


def _load(text, default):
    try:
        v = json.loads(text or "")
    except (ValueError, TypeError):
        return default
    return v if isinstance(v, type(default)) else default


def names(charts: list[dict]) -> dict[int, str]:
    """{chart id: what it's called in the text}: its name; the second of a name is "name (2)"."""
    out, taken = {}, set()
    for c in sorted(charts, key=lambda c: c["id"]):
        base = (c["name"] or "Chart").strip() or "Chart"
        n, k = base, 2
        while n in taken:
            n, k = f"{base} ({k})", k + 1
        taken.add(n)
        out[c["id"]] = n
    return out


def table_of(dataset: dict) -> str | None:
    """"lh.schema.table" (or "~eventhouse.public.t") of a dataset that Studio made; None for another."""
    name, parts = dataset.get("name") or "", (dataset.get("name") or "").split(".")
    if dataset.get("database") == "Lakehouses" and len(parts) == 3 and (dataset.get("sql") or "").strip() == "SELECT * FROM " + ".".join('"' + p.replace('"', '""') + '"' for p in parts):
        return name
    if (dataset.get("database") or "").startswith("Eventhouse ") and len(parts) == 2 and parts[0] == "eventhouse" and (dataset.get("sql") or "").strip() == f'SELECT * FROM "public"."{parts[1]}"':
        return f"{rpt.LIVE}.public.{parts[1]}"
    return None


# ── out ───────────────────────────────────────────────────────────────────
def text_of(d: dict) -> dict:
    """A dashboard as the reports service gives it → its definition. ApiError: it can't be told as text."""
    charts, called, tables = {}, names(d["charts"]), {}
    for ds in d["datasets"]:
        tables[ds["id"]] = table_of(ds)
    for c in sorted(d["charts"], key=lambda c: c["id"]):
        table = tables.get(c["dataset"])
        if table is None:
            raise ApiError(f"chart {called[c['id']]} is on a dataset that isn't a table or view of a lakehouse")
        out = {"type": c["type"], "table": table, "params": {k: v for k, v in _load(c["params"], {}).items() if k not in NOT_PARAMS}}
        q = _load(c.get("query_context"), {}).get("queries")
        if isinstance(q, list):
            out["query"] = q
        charts[called[c["id"]]] = out
    layout = {}
    nodes = _load(d["position"], {})
    for k, n in nodes.items():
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
    from . import brands                               # (a brand's look is the workspace's, not the report's: left out)
    meta = brands.dashboard_metadata(_load(d["metadata"], {}), None)
    settings = {k: meta[k] for k in SETTINGS if meta.get(k) not in (None, "", {}, [])}
    filters = []
    for f in meta.get("native_filter_configuration") or []:
        if not isinstance(f, dict):
            continue
        f = json.loads(json.dumps(f))
        for k in ("chartsInScope", "tabsInScope"):
            f.pop(k, None)
        for t in f.get("targets") or []:
            if isinstance(t, dict) and "datasetId" in t:
                table = tables.get(t.pop("datasetId"))
                t.pop("datasetUuid", None)
                if table is None:
                    raise ApiError(f"filter {f.get('name')} is on a dataset that isn't a table or view of a lakehouse")
                t["table"] = table
        if isinstance((f.get("scope") or {}).get("excluded"), list):
            f["scope"]["excluded"] = sorted(called[x] for x in f["scope"]["excluded"] if x in called)
        filters.append(f)
    if filters:
        settings["filters"] = filters
    if (css := brands.own_css(d.get("css") or "")).strip():
        settings["css"] = css
    cols: dict[str, dict[str, str]] = {}
    for ds in d["datasets"]:
        if (t := tables[ds["id"]]) is not None:
            used = set(_strings([c for c in charts.values() if c["table"] == t] + [f for f in filters if any(isinstance(x, dict) and x.get("table") == t for x in f.get("targets") or [])]))
            cols[t] = {n: typ for n, typ in (ds.get("columns") or {}).items() if n in used}
    out = {"charts": charts, "layout": layout, "settings": settings, "columns": {t: c for t, c in cols.items() if c}}
    return out if from_superset(out) or not charts else {**out, "engine": "superset"}      # (nothing in it tells: said, or it reads as a native one)


def _strings(x):
    if isinstance(x, str):
        yield x
    elif isinstance(x, (list, dict)):
        for v in (x.values() if isinstance(x, dict) else x):
            yield from _strings(v)


async def _read(ids: list[int]) -> dict[int, dict]:
    out = await rpt._sync_answer({"report_export": ids})
    if out is None or not isinstance(out.get("reports"), dict):
        raise ApiError("The reports service didn't answer, so the reports can't be compared; try again later.")       # (they'd look deleted)
    return {int(k): v for k, v in out["reports"].items()}


async def export(pid: str) -> tuple[dict[str, dict], list[tuple[str, str]]]:
    """({title: definition}, [(title, why it isn't in there)]) of a workspace's reports."""
    from . import nativereports as nr
    mine = rpt.linked(pid)
    if not mine:
        return {}, []
    superset_rows = [r for r in mine if not nr.is_native(r["dashboard_id"])]
    got = await _read([r["dashboard_id"] for r in superset_rows]) if superset_rows else {}
    out, notes = {}, []
    for r in mine:
        if r["title"] in out:
            notes.append((r["title"], f"Report {r['title']}: there are two of that name; only one is included"))
            continue
        if nr.is_native(r["dashboard_id"]):
            try:
                out[r["title"]] = nr.export_definition(r["dashboard_id"])
            except ApiError as e:
                notes.append((r["title"], str(e)))
            continue
        if r["dashboard_id"] not in got:
            continue
        try:
            out[r["title"]] = text_of(got[r["dashboard_id"]])
        except ApiError as e:
            notes.append((r["title"], str(e)))
    return out, notes


# ── in ────────────────────────────────────────────────────────────────────
def check(d: dict):
    if not isinstance(d.get("charts"), dict) or not isinstance(d.get("layout", {}), dict) or not isinstance(d.get("settings", {}), dict):
        raise ApiError("not a report: charts, layout and settings")
    if not isinstance(d.get("columns", {}), dict) or any(not isinstance(c, dict) or not all(isinstance(v, str) for v in c.values()) for c in (d.get("columns") or {}).values()):
        raise ApiError("columns: names and types per table")
    if len(d["charts"]) > MAX_CHARTS or len(d.get("layout") or {}) > MAX_LAYOUT:
        raise ApiError(f"a report has at most {MAX_CHARTS} charts here")
    for n, c in d["charts"].items():
        if not n.strip() or len(n) > 250 or not isinstance(c, dict) or not isinstance(c.get("type"), str) or not isinstance(c.get("params", {}), dict) or not isinstance(c.get("query", []), list):
            raise ApiError(f"chart {n}: type, table, params and query")
        if c.get("type") not in ("markdown", "note") and len(str(c.get("table") or "").split(".")) != 3:
            raise ApiError(f"chart {n}: a table as lakehouse.schema.table")


def from_superset(d: dict) -> bool:
    """Whether a definition was read from a Superset dashboard (text_of), not from a native report."""
    filters = (d.get("settings") or {}).get("filters") or []
    return d.get("engine") == "superset" or bool(d.get("columns")) or any("query" in c for c in d["charts"].values()) or any(isinstance(f, dict) and ("targets" in f or "filterType" in f) for f in filters)


def from_native(d: dict) -> bool:
    """Whether a definition was read from a native report (nativereports.export_definition): it always has "columns", empty."""
    if d.get("engine") == "native":
        return True
    if not d["charts"]:                             # (nothing tells an older text without charts)
        return False
    return not from_superset(d) and (
        "columns" in d or bool((d.get("settings") or {}).get("pages")) or any(c["type"] in ("combo", "note") for c in d["charts"].values()))


async def apply(user, pid: str, title: str, d: dict) -> str:
    from . import nativereports as nr
    check(d)
    have = [r for r in rpt.linked(pid) if r["title"] == title]
    if len(have) > 1:
        raise ApiError("there are two of that name here: rename one first")
    native = bool(have) and nr.is_native(have[0]["dashboard_id"])
    if have and not native and from_native(d):      # (Superset would take it without its slicers and pages, and draw other charts)
        raise ApiError(f"{title} is a Superset report here, and what's sent is a native report. Convert the one here first "
                       "(its ⋯ menu, Convert to Native Report (in place)), then try again")
    if native or (not have and (nr.use_native() or from_native(d))):
        try:
            if from_superset(d):                    # (native charts can't do everything Superset's can: never other numbers without a word)
                d = {**d, "settings": {**(d.get("settings") or {}), "filters": nr._validate_convertible(d)}}
            nr.apply_definition(user, pid, title, d)
            return "updated" if native else "added"
        except nr.NotConvertible:
            if native:
                raise
            # (a report that isn't here yet stays what it was: a Superset report)
    if have:
        old = (await _read([have[0]["dashboard_id"]])).get(have[0]["dashboard_id"])
        if old is None:
            raise ApiError("the report's dashboard is gone: delete the report first")
        text_of(old)                                # (one that can't be told as text isn't replaced)
    filters = (d.get("settings") or {}).get("filters") or []
    wanted = {c["table"] for c in d["charts"].values()} | {t["table"] for f in filters if isinstance(f, dict) for t in f.get("targets") or [] if isinstance(t, dict) and t.get("table")}
    from . import semantic
    ids: dict[str, int] = {}
    async with rpt.Superset(user) as sc:
        for t in sorted(wanted):
            lh, schema, table = t.split(".")
            if lh == rpt.LIVE:
                if rt.info(pid) is None or schema != "public" or table not in await rt.relations(pid):
                    raise ApiError(f"there's no {table} in this workspace's eventhouse")
            elif lakefiles.project_of(lh) is None:
                raise ApiError(f"there's no lakehouse {lh}")
            ids[t] = await sc.ensure_dataset(f"{rpt.LIVE}:{pid}" if lh == rpt.LIVE else lh, schema, table)
            rpt.remember_dataset(pid, ids[t], lh, schema, table)
            if lh != rpt.LIVE and semantic.measures_of(lh, schema, table):
                await semantic.give(user, ids[t], lh, schema, table)
        dash = have[0]["dashboard_id"] if have else await sc.create_dashboard(title)
    if not have:
        rpt.link(pid, dash, title, user)
    out = await rpt._sync_answer({"report_apply": {"dashboard": dash, "sub": user.sub, **payload(d, ids)}})
    if not out or out.get("applied") != dash:
        if not have:                                # (nothing half-made is left)
            db.x("delete from reports where project_id=? and dashboard_id=?", pid, dash)
            await rpt._sync({"purge": {"dashboards": [dash], "datasets": []}})
        raise ApiError("The reports service didn't take it; try again later.")
    from . import brands                               # (a definition carries its own look: the workspace's brand comes on top)
    await brands.brand_new_report(pid, dash)
    return "replaced" if have else "added"


def payload(d: dict, ids: dict[str, int]) -> dict:
    """What the reports service writes: charts with their datasets' ids; layout and filters name charts (the
    service knows their ids)."""
    charts = []
    for n, c in d["charts"].items():
        ds, params = ids[c["table"]], {k: v for k, v in (c.get("params") or {}).items() if k not in NOT_PARAMS}
        params = {"viz_type": c["type"], "datasource": f"{ds}__table", **params}
        ctx = rpt.query_context(ds, c["type"], params)
        if c.get("query"):
            ctx["queries"] = c["query"]
        charts.append({"name": n, "type": c["type"], "dataset": ds, "params": json.dumps(params), "query_context": json.dumps(ctx)})
    s = d.get("settings") or {}
    filters = json.loads(json.dumps(s.get("filters") or []))
    for f in filters:
        for t in f.get("targets") or []:
            if isinstance(t, dict) and t.get("table"):
                t["datasetId"] = ids[t.pop("table")]
    meta = {k: s[k] for k in SETTINGS if k in s} | ({"native_filter_configuration": filters} if filters else {})
    return {"charts": charts, "layout": d.get("layout") or {}, "metadata": meta, "columns": {str(ids[t]): c for t, c in (d.get("columns") or {}).items() if t in ids}, "css": s.get("css") or ""}
