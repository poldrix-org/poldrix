"""A saved query on a schedule: the workspace's pipeline "Query: <name>" runs it (as the workspace identity, like a
dataflow), so Monitor, run history and failure notifications work. Each run either runs the query as it is (EXEC by
name: always its SQL of the moment; for queries and procedures that change data) or writes its result to a table
(replace it or add to it; its SELECT is in the step, made again whenever the query is saved or renamed). No schedule:
no pipeline."""
from . import dataflow as df, items, lakefiles, pipelines as pl, procedures, results, services as svc
from .services import ApiError

MODES = ("run", "table")


def pipeline_of(pid: str, qid: int) -> dict | None:
    return next((p for p in pl.list_for(pid) if (p["settings"].get("query") or {}).get("id") == qid), None)


def of(pid: str, qid: int) -> dict:
    """{"schedule", "mode", "table", "write", "pipeline_id", "entry"} of a query (no schedule: schedule "", entry None)."""
    p = pipeline_of(pid, qid)
    how = (p or {}).get("settings", {}).get("query") or {}
    return {"schedule": (p or {}).get("schedule") or "", "mode": how.get("mode") or "run", "table": how.get("table") or "",
            "write": how.get("write") or "overwrite", "pipeline_id": p["id"] if p else None,
            "entry": next(iter(pl.schedules_of(p)), None) if p else None}


def steps_for(pid: str, q: dict, how: dict) -> list[dict]:
    if not q["target"].startswith("lakehouse:"):
        raise ApiError("Queries on a lakehouse can run on a schedule.")
    lh = q["target"].split(":", 1)[1]
    if how.get("mode") == "table":
        parts = svc.split_sql(q["sql"] or "")
        if len(parts) != 1 or not results.reads(parts[0]) or procedures.placeholders(parts[0]):
            raise ApiError("Writing the result to a table takes one SELECT without parameters: choose “run it as it is” for anything else.")
        tbl = str(how.get("table") or "").strip().lower()
        sch, _, name = tbl.partition(".")
        if not (lakefiles.IDENT.match(sch or "") and lakefiles.IDENT.match(name or "")) or sch == df.STAGING_SCHEMA:
            raise ApiError("The table it writes: <schema>.<table>, lowercase letters, digits and _.")
        dst = {"destination": {"lakehouse": lh, "table": tbl, "mode": "append" if how.get("write") == "append" else "overwrite"}}
        return [{"kind": "sql", "name": "write_table", "lakehouse": lh, "sql": df.write_sql(dst, parts[0])}]
    if '"' in q["name"]:
        raise ApiError('A query whose name has a " can\'t run on a schedule: rename it.')
    return [{"kind": "sql", "name": "run_query", "lakehouse": lh, "sql": f'EXEC "{q["name"]}"'}]


async def save(user, pid: str, qid: int, schedule: str, how: dict):
    """Give a query its schedule (or take it away: "" removes the pipeline)."""
    q = items.get_query(pid, qid)
    p = pipeline_of(pid, qid)
    schedule = (schedule or "").strip()
    if not schedule:
        if p:
            from . import recycle
            await recycle.pipeline(pid, p["id"], user)
        return None
    if pl.identity(pid) is None:
        raise ApiError("Scheduled queries run as the workspace identity: turn pipelines on first (Settings).")
    how = {"id": qid, "mode": how.get("mode") if how.get("mode") in MODES else "run",
           "table": str(how.get("table") or "").strip().lower(), "write": "append" if how.get("write") == "append" else "overwrite"}
    steps = steps_for(pid, q, how)
    name = f"Query: {q['name']}"[:120]
    if p:
        pl.update(pid, p["id"], name, steps, schedule, {**p["settings"], "query": how}, user=user)
        pid_ = p["id"]
    else:
        pid_ = pl.create(pid, name, steps, schedule, user, {"query": how})
    return pid_


async def resync(pid: str, qid: int):
    """After the query was saved or renamed: its pipeline's name and step follow (a step that no longer fits is left as it
    was: its runs say why)."""
    p = pipeline_of(pid, qid)
    if not p:
        return
    q = items.get_query(pid, qid)
    try:
        steps = steps_for(pid, q, p["settings"]["query"])
    except ApiError:
        return
    if steps != p["steps"] or p["name"] != f"Query: {q['name']}"[:120]:
        pl.update(pid, p["id"], f"Query: {q['name']}"[:120], steps, p.get("schedule") or "", p["settings"])
