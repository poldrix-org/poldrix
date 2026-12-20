"""Dataflows (dataflow.py compiles, dataflows.py keeps and runs)."""
import json
from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse
from html import escape
from .. import connections as cn, pipelines as pl, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _file_new, _writer, flash_redirect, page, tpl

router = APIRouter()


# ── dataflows (dataflow.py compiles, dataflows.py keeps and runs) ──
def _df_spec(form) -> dict:
    try:
        spec = json.loads(str(form.get("spec") or "{}"))
    except ValueError:
        spec = {}
    if not isinstance(spec, dict):
        spec = {}
    spec.setdefault("source", {})
    spec.setdefault("steps", [])
    spec.setdefault("destination", {})
    return spec


def _df_step(form, op: str) -> dict:
    g = lambda k: str(form.get(k) or "").strip()                       # noqa: E731
    many = lambda k: [x for x in form.getlist(k) if str(x).strip()]    # noqa: E731
    if op == "filter":
        return {"op": "filter", "match": g("match") or "all",
                "conditions": [{"column": g(f"c{i}_col"), "compare": g(f"c{i}_cmp") or "=", "value": g(f"c{i}_val")} for i in range(3) if g(f"c{i}_col")]}
    if op in ("select", "remove", "distinct"):
        return {"op": op, "columns": many("columns")}
    if op == "rename":
        return {"op": "rename", "columns": {g("from"): g("to")}}
    if op == "type":
        return {"op": "type", "column": g("column"), "to": g("to")}
    if op == "add":
        return {"op": "add", "name": g("name"), "expression": g("expression")}
    if op == "fill":
        return {"op": "fill", "column": g("column"), "value": g("value")}
    if op == "replace":
        return {"op": "replace", "column": g("column"), "find": g("find"), "with": g("with")}
    if op == "sort":
        return {"op": "sort", "columns": [{"column": g("column"), "desc": g("desc") == "1"}]}
    if op == "top":
        return {"op": "top", "n": g("n")}
    if op == "group":
        return {"op": "group", "by": many("by"), "measures": [{"fn": g(f"m{i}_fn"), "column": g(f"m{i}_col"), "as": g(f"m{i}_as")}
                                                              for i in range(3) if g(f"m{i}_fn")]}
    if op in ("join", "append"):
        other = g("other") or "table"                                   # (a lakehouse table, a file, a connection's query)
        st = {"op": op, **({"source": "file", "lakehouse": g("lakehouse"), "path": g("path")} if other == "file" else
                           {"source": "connection", "connection": g("connection"), "sql": g("sql")} if other == "connection" else
                           {"lakehouse": g("lakehouse"), "table": g("table")})}
        if op == "join":
            st.update({"kind": g("kind") or "inner", "on": [{"left": g("left"), "right": g("right")}]})
        return st
    if op == "pivot":
        return {"op": "pivot", "column": g("pv_col"), "values": g("pv_values"), "fn": g("pv_fn") or "sum", "value": g("pv_value")}
    if op == "unpivot":
        key = "keep" if g("up_mode") == "keep" else "columns"
        return {"op": "unpivot", key: many("up_cols"), "name": g("up_name") or "attribute", "value_name": g("up_value") or "value"}
    if op == "split":
        st = {"op": "split", "column": g("sp_col"), "delimiter": str(form.get("sp_delim") or ""), "into": g("sp_into") or "columns",
              "trim": g("sp_trim") == "1"}
        if st["into"] == "columns":
            st["n"] = g("sp_n") or "2"
        return st
    raise ApiError("Not a step.")


def _df_describe(st: dict) -> str:
    op = st.get("op")
    other = (st.get("path") or f"{st.get('connection')} (query)") if (st.get("path") or st.get("connection")) else f"{st.get('lakehouse')}.{st.get('table')}"
    if op == "filter":
        conds = st.get("conditions") or [st]
        return "Keep rows where " + (" or " if st.get("match") == "any" else " and ").join(
            f"{c.get('column')} {c.get('compare') or '='} {c.get('value') or ''}".strip() for c in conds)
    return {"select": lambda: "Keep columns " + ", ".join(st.get("columns") or []), "remove": lambda: "Remove columns " + ", ".join(st.get("columns") or []),
            "rename": lambda: "Rename " + ", ".join(f"{a} → {b}" for a, b in (st.get("columns") or {}).items()),
            "type": lambda: f"{st.get('column')} as {st.get('to')}", "add": lambda: f"New column {st.get('name')} = {st.get('expression')}",
            "fill": lambda: f"Fill empty {st.get('column')} with {st.get('value')}", "replace": lambda: f"In {st.get('column')}: {st.get('find')} → {st.get('with')}",
            "sort": lambda: "Sort by " + ", ".join(k.get("column", "") + (" (descending)" if k.get("desc") else "") for k in st.get("columns") or []),
            "top": lambda: f"Keep the first {st.get('n')} rows", "distinct": lambda: "Remove duplicates" + (f" of {', '.join(st['columns'])}" if st.get("columns") else ""),
            "group": lambda: "Group by " + (", ".join(st.get("by") or []) or "everything") + ": " + ", ".join(
                f"{m.get('fn')}({m.get('column') or '*'})" for m in st.get("measures") or []),
            "join": lambda: f"{(st.get('kind') or 'inner').title()} join {other}",
            "append": lambda: f"Append {other}",
            "pivot": lambda: f"Pivot {st.get('column')} ({', '.join(st['values']) if isinstance(st.get('values'), list) else st.get('values')}): "
                             f"{st.get('fn') or 'sum'}({st.get('value') or '*'})",
            "unpivot": lambda: ("Unpivot " + ", ".join(st.get("columns") or [])) if st.get("columns") else
                               ("Unpivot all but " + ", ".join(st.get("keep") or [])),
            "split": lambda: f"Split {st.get('column')} by {st.get('delimiter')!r} into " + (
                "rows" if st.get("into") == "rows" else f"{st.get('n') or 2} columns")}.get(op, lambda: op or "?")()


async def _df_render(request, user, pid, spec, df_id=None, name="", schedule="", at=None, preview=None, message="", suggested=None):
    from .. import dataflow, dataflows
    cols, err = [], ""
    if spec.get("source", {}).get("kind"):
        try:
            cols = await dataflows.columns_after(user, pid, spec, df_id)
        except ApiError as e:
            err = str(e)
    lhs = [lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint")]
    conns = [c["name"] for c in cn.list_for(pid) if c["kind"] in cn.QUERY_KINDS + ("rest",)]
    return tpl.TemplateResponse(request, "_dataflow_editor.html", {
        "P": pid, "spec": spec, "spec_json": json.dumps(spec), "df_id": df_id, "name": name, "schedule": schedule, "steps": spec.get("steps") or [],
        "describe": _df_describe, "cols_after": cols, "source_error": err, "at": at, "preview": preview, "message": message,
        "suggested": suggested, "suggested_json": json.dumps(suggested or []), "lakehouses": lhs, "connections": conns,
        "ops": ["filter", "select", "remove", "rename", "type", "add", "fill", "replace", "sort", "top", "distinct", "group", "pivot", "unpivot", "split", "join", "append"],
        "compares": list(dataflow.COND_OPS), "types": list(dataflow.TYPES), "fns": list(dataflow.FNS)})


@router.get("/w/{pid}/dataflows/new", response_class=HTMLResponse)
async def dataflow_new(request: Request, pid: str, user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    return await page(request, "dataflow.html", user, ws=ws, df_id=None, name="", schedule="",
                      spec={"source": {}, "steps": [], "destination": {"mode": "overwrite"}}, **await _df_lists(user, pid))


async def _df_lists(user, pid: str) -> dict:
    """What a dataflow's editor offers: the workspace's lakehouses and the connections a dataflow can read."""
    return {"lakehouses": [lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint")],
            "connections": [c["name"] for c in cn.list_for(pid) if c["kind"] in cn.QUERY_KINDS + ("rest",)]}


@router.get("/w/{pid}/dataflows/{df_id}", response_class=HTMLResponse)
async def dataflow_page(request: Request, pid: str, df_id: int, user: User = Depends(current_user)):
    from .. import dataflows
    ws = await _writer(user, pid)
    d = dataflows.get(pid, df_id)
    p = pl.get(pid, d["pipeline_id"]) if d["pipeline_id"] else None
    spec = {"source": {}, "steps": [], **d["spec"]}
    spec["destination"] = {"mode": "overwrite", **(spec.get("destination") or {})}
    return await page(request, "dataflow.html", user, ws=ws, df_id=df_id, name=d["name"], pipeline=p, spec=spec,
                      schedule=(p or {}).get("schedule") or "", **await _df_lists(user, pid))


@router.post("/w/{pid}/dataflows/editor", response_class=HTMLResponse)
async def dataflow_editor(request: Request, pid: str, user: User = Depends(current_user)):
    """Every change in the editor: the dataflow as it is now (a hidden field) and what to do; the editor again."""
    from .. import dataflows
    await _writer(user, pid)
    form = await request.form()
    spec, action = _df_spec(form), str(form.get("action") or "")
    df_id = int(form.get("df_id") or 0) or None
    name, schedule = str(form.get("name") or ""), str(form.get("schedule") or "")
    at, preview, message, suggested = None, None, "", None
    g = lambda k: str(form.get(k) or "").strip()                       # noqa: E731
    try:
        idx = int(form.get("idx") or -1)
    except ValueError:
        idx = -1
    try:
        if action == "source":
            kind = g("kind")
            spec["source"] = {"kind": kind, **({"lakehouse": g("lakehouse"), "table": g("table")} if kind == "table" else
                                               {"lakehouse": g("lakehouse"), "path": g("path")} if kind == "file" else
                                               {"connection": g("connection"), "sql": g("sql")})}
            if not spec["destination"].get("lakehouse"):
                spec["destination"]["lakehouse"] = g("lakehouse") or ""
        elif action == "destination":
            spec["destination"] = {"lakehouse": g("dst_lakehouse"), "table": g("dst_table"), "mode": g("dst_mode") or "overwrite"}
        elif action == "add":
            spec["steps"].append(_df_step(form, g("op")))
            at = len(spec["steps"])
        elif action == "add_many":
            more = json.loads(g("suggested") or "[]")
            spec["steps"] += [s for s in more if isinstance(s, dict)][:20]
            at = len(spec["steps"])
        elif action in ("remove", "up", "down") and 0 <= idx < len(spec["steps"]):
            st = spec["steps"].pop(idx)
            if action != "remove":
                spec["steps"].insert(max(0, min(len(spec["steps"]), idx + (-1 if action == "up" else 1))), st)
        elif action == "suggest":
            suggested = await dataflows.suggest(user, pid, spec, g("ask"), df_id)
        if action in ("preview", "add", "add_many", "source") or (action == "remove" and spec["steps"]):
            if action == "preview":
                at = idx if 0 <= idx <= len(spec["steps"]) else len(spec["steps"])
            if spec["source"].get("kind") and spec["destination"].get("lakehouse"):
                dst = spec["destination"]
                tmp = {**spec, "destination": {**dst, "table": dst.get("table") or "dataflow_preview.x"}}
                preview = await dataflows.preview(user, pid, tmp, at, df_id)
    except ApiError as e:
        message = str(e)
    return await _df_render(request, user, pid, spec, df_id, name, schedule, at, preview, message, suggested)


@router.post("/w/{pid}/dataflows/save")
async def dataflow_save(request: Request, pid: str, user: User = Depends(current_user)):
    from .. import dataflows
    await _writer(user, pid)
    form = await request.form()
    df_id = int(form.get("df_id") or 0) or None
    try:
        df_id = await dataflows.save(user, pid, str(form.get("name") or ""), _df_spec(form), str(form.get("schedule") or ""), df_id)
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error" role="alert">{escape(str(e))}</p>', status_code=200)
    _file_new(request, pid, f"dataflow:{df_id}")
    return HTMLResponse("", headers={"HX-Redirect": f"/w/{pid}/dataflows/{df_id}?saved=1"})


@router.post("/w/{pid}/dataflows/{df_id}/run")
async def dataflow_run(pid: str, df_id: int, user: User = Depends(current_user)):
    from .. import dataflows
    await _writer(user, pid)
    d = dataflows.get(pid, df_id)
    if not d["pipeline_id"]:
        raise ApiError("Save it first.")
    await pl.launch(pl.get(pid, d["pipeline_id"]), user, trigger="manual", by=user.username)
    return flash_redirect(f"/w/{pid}/pipelines/{d['pipeline_id']}", "Running: its run is below.")


@router.post("/w/{pid}/dataflows/{df_id}/delete")
async def dataflow_delete(pid: str, df_id: int, user: User = Depends(current_user)):
    from .. import dataflows
    await _writer(user, pid)
    await dataflows.delete(pid, df_id, user)
    return flash_redirect(f"/w/{pid}", "Dataflow deleted (its pipeline is in the recycle bin).")
