"""An alert from a report's chart (Fabric: "Set alert" on a visual): the chart's own query, with a condition on one
of its numbers, becomes the SQL of an ordinary alert, which the person can still change before saving it.

The query comes from Superset as the person, so it's one they may run; the alert runs it as the workspace identity.
Filters set on the dashboard aren't part of it, and a relative period ("Last week") is fixed dates by then."""
import json
import re

from . import lakefiles, reports as rpt, services as svc
from .services import ApiError

OPS = {">": "is above", ">=": "is at least", "<": "is below", "<=": "is at most", "=": "is", "<>": "is not"}
NUMERIC = re.compile(r"^(tinyint|smallint|integer|bigint|real|double|decimal)\b", re.I)


async def query(user, pid: str, dash_id: int, chart_id: int) -> dict:
    try:
        return await _query(user, pid, dash_id, chart_id)
    except rpt.OAuth2Needed:
        raise ApiError("Open the report first: Superset asks once whether it may query as you.") from None


async def _query(user, pid: str, dash_id: int, chart_id: int) -> dict:
    """{"name", "sql", "lakehouse", "note"} of a chart on one of the workspace's reports."""
    from . import nativereports as nr
    if not any(r["dashboard_id"] == dash_id for r in rpt.linked(pid)):
        raise ApiError("This dashboard isn't part of the workspace.")
    if nr.is_native(dash_id):
        chart = nr.get_chart(dash_id, chart_id)
        if chart is None:
            raise ApiError("That chart isn't on this report.")
        if chart["viz_type"] in ("markdown", "note") or not chart["table_ref"]:
            raise ApiError("This chart has no query an alert could run.")
        known = await nr._table_columns(user, pid, chart["table_ref"])          # (a date filter is compared as a date, as on the report)
        compiled = nr.compile_chart_sql(chart["table_ref"], chart["viz_type"], chart["params"], known_cols=known)
        if compiled["live"]:
            raise ApiError("This chart is live (the eventhouse): make an alert on its stream instead.")
        sql = str(compiled["sql"] or "").strip().rstrip(";").strip()
        if not sql or len(svc.split_sql(sql)) != 1:
            raise ApiError("This chart has no single query an alert could run.")
        cat = compiled["catalog"]
        if lakefiles.project_of(cat) is None:
            raise ApiError("This chart's table isn't in a lakehouse any more.")
        if lakefiles.project_of(cat) != pid:
            raise ApiError(f"This chart is about {cat}, a lakehouse of another workspace: make the alert there.")
        return {"name": chart["name"] or "Chart", "sql": sql, "lakehouse": cat, "note": ""}
    async with rpt.Superset(user) as sc:
        c = next((x for x in await sc.charts(dash_id) if x["id"] == chart_id), None)
        if c is None:
            raise ApiError("That chart isn't on this report.")
        full = ((await sc.call("GET", f"/api/v1/chart/{chart_id}")) or {}).get("result") or {}
        try:
            params = json.loads(full.get("params") or "{}")
            context = json.loads(full.get("query_context") or "null")
        except ValueError:
            params, context = {}, None
        ds = int(str(params.get("datasource") or "").partition("__")[0] or (context or {}).get("datasource", {}).get("id") or 0)
        if not ds:
            raise ApiError("What this chart queries can't be told: open it in Superset and save it once.")
        d = ((await sc.call("GET", f"/api/v1/dataset/{ds}")) or {}).get("result") or {}
        if (d.get("database") or {}).get("id") != await sc.database_id():
            raise ApiError("This chart is live (the eventhouse): make an alert on its stream instead.")
        if not context:
            context = rpt.query_context(ds, params.get("viz_type") or c.get("viz_type") or "table", params)
        context = {**context, "result_type": "query", "result_format": "json", "force": False}
        try:
            r = await sc.call("POST", "/api/v1/chart/data", json=context)
        except ApiError as e:
            raise ApiError(f"Superset can't write this chart's query: {str(e)[:300]}") from None
    sql = str(((r or {}).get("result") or [{}])[0].get("query") or "").strip().rstrip(";").strip()
    if not sql or len(svc.split_sql(sql)) != 1:
        raise ApiError("This chart has no single query an alert could run.")
    cat = str(d.get("catalog") or "") or str(d.get("table_name") or "").partition(".")[0]
    if lakefiles.project_of(cat) is None:
        raise ApiError("This chart's table isn't in a lakehouse any more.")
    if lakefiles.project_of(cat) != pid:
        raise ApiError(f"This chart is about {cat}, a lakehouse of another workspace: make the alert there.")
    note = ""
    if any(str(f.get("comparator") or "No filter") != "No filter" for f in params.get("adhoc_filters") or [] if f.get("operator") == "TEMPORAL_RANGE") or \
            str(params.get("time_range") or "No filter") != "No filter":
        note = "The chart has a period: the condition below has it as fixed dates. Write it with current_date if it should move along."
    return {"name": c["name"] or full.get("slice_name") or "Chart", "sql": sql, "lakehouse": cat, "note": note}


async def columns(user, q: dict) -> list[dict]:
    """The chart's columns: [{name, number}], without running all of it."""
    conn_rows = await svc.run_sql(user, f"SELECT * FROM (\n{q['sql']}\n) AS chart LIMIT 1", catalog=q["lakehouse"], limit=1)
    names, row = conn_rows
    import decimal
    v = row[0] if row else [None] * len(names)
    return [{"name": n, "number": isinstance(x, (int, float, decimal.Decimal)) and not isinstance(x, bool)} for n, x in zip(names, v)]


def condition(sql: str, column: str, op: str, value: str) -> str:
    """The alert's SQL: the chart's rows for which it holds."""
    if op not in OPS:
        raise ApiError(f"Compare with {', '.join(OPS)}.")
    value = str(value).strip().replace(" ", "")
    if not re.fullmatch(r"-?\d{1,30}(\.\d{1,15})?", value):
        raise ApiError("Compare with a number, like 1000 or 0.5.")
    if not column:
        raise ApiError("Pick the column to look at.")
    col = '"' + column.replace('"', '""') + '"'
    return f"SELECT *\nFROM (\n{sql}\n) AS chart\nWHERE {col} {op} {value}"


async def prefill(user, pid: str, dash_id: int, chart_id: int, column: str, op: str, value: str) -> dict:
    """The fields of a new alert for a chart."""
    q = await query(user, pid, dash_id, chart_id)
    cols = await columns(user, q)
    if column not in {c["name"] for c in cols}:
        raise ApiError(f"The chart has no column {column}; it has {', '.join(c['name'] for c in cols)[:300]}.")
    return {"mode": "change", "lakehouse": q["lakehouse"], "sql": condition(q["sql"], column, op, value), "schedule": "*/15 * * * *",
            "name_hint": f"{q['name']}: {column} {OPS[op]} {value.strip()}"[:200], "note": q["note"]}
