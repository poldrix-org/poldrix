"""Spark job definitions and copy jobs."""
import json
from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from html import escape
from .. import copyjobs, audit, connections as cn, nbstore, pipelines as pl
from ..auth import User, current_user
from ..services import ApiError
from .common import _endpoints, _file_new, _writer, page, tpl

router = APIRouter()


# ── Spark job definitions: a .py file run with Spark on a lakehouse, with arguments and Spark settings ──
def _spark_form_values(form) -> dict:
    f = lambda k: str(form.get(k) or "")                                   # noqa: E731
    conf = {}
    for line in f("conf").splitlines():
        if line.strip() and not line.strip().startswith("#"):
            k, sep, v = line.partition("=")
            if not sep:
                raise ApiError(f"Spark settings are one per line, name = value (e.g. spark.sql.shuffle.partitions = 8); got {line.strip()[:60]!r}.")
            conf[k.strip()] = v.strip()
    return {"name": f("name").strip(), "script": f("script").strip(), "lakehouse": f("lakehouse").strip(),
            "args": [a for a in f("args").splitlines() if a.strip()], "conf": conf, "retries": f("retries") or "0",
            "timeout": f("timeout") or "0", "schedule": f("schedule").strip(),
            "mode": "streaming" if f("mode") == "streaming" else "batch",
            "eventstreams": [x.strip() for x in f("eventstreams").replace(",", "\n").splitlines() if x.strip()],
            "max_failures": f("max_failures") or "5", "failure_window": f("failure_window") or "30"}


def _spark_job_params(v: dict) -> str:
    job = {"args": v["args"], "conf": v["conf"]}
    if v.get("mode") == "streaming":
        job.update(mode="streaming", eventstreams=v.get("eventstreams") or [], max_failures=v.get("max_failures"), failure_window=v.get("failure_window"))
    return pl.spark_job_json(job)


async def _sparkjob_form(request, user, pid, p=None, error="", v=None):
    ws = await _writer(user, pid)
    scripts = sorted(f["name"] for f in await nbstore.list_files(pid) if f["name"].endswith(".py"))
    if v is None and p:
        st = p["steps"][0]
        job = json.loads(st.get("parameters") or "{}")
        v = {"name": p["name"], "script": st.get("script"), "lakehouse": st.get("lakehouse"), "args": job.get("args") or [],
             "conf": job.get("conf") or {}, "retries": st.get("retries") or "0", "timeout": st.get("timeout") or "0", "schedule": p["schedule"] or "",
             "mode": job.get("mode") or "batch", "eventstreams": job.get("eventstreams") or [],
             "max_failures": str(job.get("max_failures") or 5), "failure_window": str(job.get("failure_window") or 30)}
    v = v or {"name": "", "script": scripts[0] if scripts else "", "lakehouse": "", "args": [], "conf": {}, "retries": "1", "timeout": "0", "schedule": "",
              "mode": request.query_params.get("mode") or "batch", "eventstreams": [], "max_failures": "5", "failure_window": "30"}
    if v.get("mode") == "streaming" and not p:
        v.update(retries="0", timeout="0")
    return await page(request, "sparkjob_edit.html", user, ws=ws, p=p, v=v, scripts=scripts, endpoints=await _endpoints(user, pid), error=error)


@router.get("/w/{pid}/sparkjobs/new", response_class=HTMLResponse)
async def sparkjob_new(request: Request, pid: str, user: User = Depends(current_user)):
    return await _sparkjob_form(request, user, pid)


@router.get("/w/{pid}/sparkjobs/{pipeline_id:int}/edit", response_class=HTMLResponse)
async def sparkjob_edit(request: Request, pid: str, pipeline_id: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    if not pl.is_spark_job(p):
        raise ApiError("Not a Spark job definition.")
    return await _sparkjob_form(request, user, pid, p)


@router.post("/w/{pid}/sparkjobs")
@router.post("/w/{pid}/sparkjobs/{pipeline_id:int}")
async def sparkjob_save(request: Request, pid: str, pipeline_id: int = 0, user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    p = pl.get(pid, pipeline_id) if pipeline_id else None
    if p is not None and not pl.is_spark_job(p):
        raise ApiError("Not a Spark job definition.")
    form = await request.form()
    v = None
    try:
        v = _spark_form_values(form)
        if not v["name"]:
            raise ApiError("Give the Spark job a name.")
        if not v["script"].endswith(".py"):
            raise ApiError("Choose the .py file it runs (a workspace file).")
        if v["lakehouse"] not in await _endpoints(user, pid):
            raise ApiError("Choose one of this workspace's lakehouses.")
        if v["mode"] == "streaming":                 # (always on once started: no schedule, it restarts itself)
            v.update(retries="0", timeout="0", schedule="")
        step = {"kind": "script", "name": "job", "script": v["script"], "lakehouse": v["lakehouse"],
                "parameters": _spark_job_params(v), "retries": v["retries"], "timeout": v["timeout"]}
        settings = {**(p["settings"] if p else {}), "spark_job": True}
        if v["script"] not in {f["name"] for f in await nbstore.list_files(pid)}:
            raise ApiError(f"There's no file {v['script']} in this workspace (renamed or deleted?).")
        if p:
            pl.update(pid, pipeline_id, v["name"], [step], v["schedule"], settings, user=user)
        else:
            if pl.same_name(pid, v["name"], None):
                raise ApiError(f"There's a pipeline called {v['name']} already.")
            pipeline_id = pl.create(pid, v["name"], [step], v["schedule"], user, settings)
            _file_new(request, pid, f"pipeline:{pipeline_id}")
        if pl.identity(pid) is None:                  # (once it's saved: runs need the workspace identity)
            await pl.enable(user, pid, ws["project-name"])
    except ApiError as e:
        audit.failed(str(e))
        return await _sparkjob_form(request, user, pid, p, error=str(e), v=v or {"name": str(form.get("name") or ""), "script": str(form.get("script") or ""),
                                    "lakehouse": str(form.get("lakehouse") or ""), "args": str(form.get("args") or "").splitlines(), "conf": {},
                                    "conf_text": str(form.get("conf") or ""), "retries": str(form.get("retries") or "0"),
                                    "timeout": str(form.get("timeout") or "0"), "schedule": str(form.get("schedule") or ""),
                                    "mode": str(form.get("mode") or "batch"), "eventstreams": str(form.get("eventstreams") or "").splitlines(),
                                    "max_failures": str(form.get("max_failures") or "5"), "failure_window": str(form.get("failure_window") or "30")})
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)


# ── copy jobs (copyjobs.py): many tables of one database, each copied its own way ──
async def _copyjob_form(request, user, pid, p=None, error="", job=None, schedule=None, parallel=None, checks=None, taken=()):
    ws = await _writer(user, pid)
    conns = await cn.owner_names([c for c in cn.usable(pid) if c["kind"] in copyjobs.KINDS])     # (shared ones too: "shared by …")
    names = {} if p else {c["name"]: copyjobs.named(pid, c["name"]) for c in conns}
    if not job:
        first = conns[0]["name"] if conns else ""
        job = p["settings"]["copy_job"] if p else {"connection": first, "lakehouse": "", "tables": [], **names.get(first, {"name": "", "schema": ""})}
    return await page(request, "copyjob_edit.html", user, ws=ws, p=p, job=job, connections=conns, endpoints=await _endpoints(user, pid),
                      error=error, modes=copyjobs.MODES, deleted_opts=copyjobs.DELETED, identity=pl.identity(pid), names=names, taken=taken,
                      checks=checks if checks is not None else bool(job.get("checks")) if p else True,
                      schedule=schedule if schedule is not None else ((p["schedule"] if p else "0 * * * *") or ""),
                      parallel=parallel or (p["settings"]["parallel"] if p else pl.PARALLEL),
                      max_parallel=pl.MAX_PARALLEL)


@router.get("/w/{pid}/copyjobs/new", response_class=HTMLResponse)
async def copyjob_new(request: Request, pid: str, user: User = Depends(current_user)):
    return await _copyjob_form(request, user, pid)


@router.get("/w/{pid}/copyjobs/{pipeline_id:int}/edit", response_class=HTMLResponse)
async def copyjob_edit(request: Request, pid: str, pipeline_id: int, user: User = Depends(current_user)):
    await _writer(user, pid)
    p = pl.get(pid, pipeline_id)
    if not copyjobs.is_copy_job(p):
        raise ApiError("Not a copy job.")
    return await _copyjob_form(request, user, pid, p)


@router.post("/w/{pid}/copyjobs/tables", response_class=HTMLResponse)
async def copyjob_tables(request: Request, pid: str, user: User = Depends(current_user)):
    """The source's tables to choose from (htmx), with what the form has chosen so far (for_connection: the connection those
    choices are for; another one starts afresh)."""
    await _writer(user, pid)
    form = await request.form()
    connection = str(form.get("connection") or "")
    have = {t["source"]: t for t in _copyjob_from_form(form)["tables"]} if str(form.get("for_connection") or "") == connection else {}
    try:
        found = await copyjobs.tables(pid, connection) if connection else {"tables": [], "more": False, "total": 0}
        tabs = found["tables"]
    except ApiError as e:                         # (what was chosen stays in the form: saving keeps it; Try again asks once more)
        keep = f'<input type="hidden" name="for_connection" value="{escape(connection)}">' + "".join(
            f'<input type="hidden" name="table" value="{escape(src)}">' + "".join(
                f'<input type="hidden" name="t.{escape(src)}.{k}" value="{escape(str(t.get(k) or ""))}">' for k in ("target", "mode", "watermark", "keys", "deleted", "columns", "where", "sql"))
            for src, t in have.items())
        return HTMLResponse(f'<p class="notice error" role="alert">{escape(str(e))} '
                            f'<button type="button" class="small secondary" hx-post="/w/{escape(pid)}/copyjobs/tables" hx-target="#copyjob-tables" '
                            f'hx-include="#copyjob-form">Try again</button></p>{keep}')
    return tpl.TemplateResponse(request, "_copyjob_tables.html", {"tables": tabs, "have": have, "modes": copyjobs.MODES, "connection": connection,
                                                                  "more": found["more"], "total": found["total"], "max_tables": copyjobs.MAX_TABLES,
                                                                  "deleted_opts": copyjobs.DELETED, "target_name": copyjobs.target_name,
                                                                  "missing": [s for s in have if s not in {t["source"] for t in tabs}]})


def _copyjob_from_form(form) -> dict:
    f = lambda k: str(form.get(k) or "").strip()                           # noqa: E731
    tables = []
    for src in form.getlist("table"):
        k = "t." + str(src)
        tables.append({"source": str(src), "target": f(k + ".target"), "mode": f(k + ".mode"), "watermark": f(k + ".watermark"),
                       "keys": f(k + ".keys"), "deleted": f(k + ".deleted"), "columns": f(k + ".columns"), "where": f(k + ".where"),
                       "sql": f(k + ".sql")})
    return {"connection": f("connection"), "lakehouse": f("lakehouse"), "schema": f("schema"), "tables": tables}


@router.post("/w/{pid}/copyjobs")
@router.post("/w/{pid}/copyjobs/{pipeline_id:int}")
async def copyjob_save(request: Request, pid: str, pipeline_id: int = 0, user: User = Depends(current_user)):
    ws = await _writer(user, pid)
    form = await request.form()
    p = pl.get(pid, pipeline_id) if pipeline_id else None
    if p is not None and not copyjobs.is_copy_job(p):
        raise ApiError("Not a copy job.")
    raw = _copyjob_from_form(form)
    name = str(form.get("name") or "").strip()
    schedule = str(form.get("schedule") or "").strip()
    checks, taken = bool(form.get("checks")), []
    try:
        if not name:
            raise ApiError("Give the copy job a name.")
        if raw["lakehouse"] not in await _endpoints(user, pid):
            raise ApiError("Choose one of this workspace's lakehouses.")
        job = copyjobs.clean(pid, raw)
        kind = cn.get_usable(pid, job["connection"])["kind"]
        by_default = not p and job["schema"] == copyjobs.named(pid, job["connection"])["schema"]
        if checks or by_default:
            there = await copyjobs.there(user, job["lakehouse"], job["schema"])
            taken = [t["target"] for t in job["tables"] if t["target"] in there] if by_default and not form.get("into_existing") else []
            if taken:                                 # (the schema was filled in for them: what's there isn't overwritten unasked)
                raise ApiError(f"{job['schema']} has {', '.join(taken[:5])}{f' and {len(taken) - 5} more' if len(taken) > 5 else ''} already. "
                               "Choose another schema or table name, or say below that the copies go into the tables that are there.")
            if checks:
                old = p["settings"]["copy_job"] if p else None
                keys = {t["source"]: str(form.get(f"t.{t['source']}.pk") or "") for t in job["tables"]}
                job = copyjobs.clean(pid, {**job, "checks": copyjobs.to_check(job, old, there, keys)})
        try:
            parallel = int(form.get("parallel") or pl.PARALLEL)
        except ValueError:
            parallel = pl.PARALLEL
        settings = {**(p["settings"] if p else {}), "copy_job": job, "parallel": parallel}
        steps = copyjobs.steps_of(job, kind)
        if pl.identity(pid) is None:
            await pl.enable(user, pid, ws["project-name"])
        if p:
            pl.update(pid, pipeline_id, name, steps, schedule, settings, user=user)
        else:
            if pl.same_name(pid, name, None):
                raise ApiError(f"There's a pipeline called {name} already.")
            pipeline_id = pl.create(pid, name, steps, schedule, user, settings)
            _file_new(request, pid, f"pipeline:{pipeline_id}")
    except ApiError as e:
        audit.failed(str(e))
        return await _copyjob_form(request, user, pid, p, error=str(e), job={**raw, "name": name}, schedule=schedule, checks=checks, taken=taken,
                                   parallel=str(form.get("parallel") or ""))
    return RedirectResponse(f"/w/{pid}/pipelines/{pipeline_id}", status_code=303)
