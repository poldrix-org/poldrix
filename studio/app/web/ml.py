"""Machine learning: experiments, models, their endpoints, AutoML and scoring (ml.py, automl.py)."""
import json
import urllib.parse
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from html import escape
from .. import endpoints, audit, scoring, mcp_server, ml, lakefiles, nbstore, pipelines as pl, services as svc
from ..auth import User, current_user
from ..services import ApiError
from .common import _endpoints, _file_new, _workspace, _writer, flash_redirect, page

router = APIRouter()
TRAINING = "?workflowType=machine_learning"            # (MLflow opens under "Model training", not its menu for chat models)


@router.post("/w/{pid}/ml/experiments")
async def new_experiment(request: Request, pid: str, name: str = Form(...), user: User = Depends(current_user)):
    await _writer(user, pid)
    eid = await ml.create_experiment(pid, name.strip())
    _file_new(request, pid, f"experiment:{eid}")
    return RedirectResponse(f"/w/{pid}/ml/experiments/{eid}", status_code=303)


@router.get("/w/{pid}/ml/experiments/{eid}", response_class=HTMLResponse)
async def experiment_page(request: Request, pid: str, eid: str, user: User = Depends(current_user)):
    ws = await _workspace(user, pid)
    exp = next((e for e in await ml.experiments(pid) if e["experiment_id"] == eid), None)
    if exp is None:
        raise ApiError("Experiment not found in this workspace.")
    return await page(request, "ml.html", user, ws=ws, kind="experiment", item_ref=f"experiment:{eid}",
                      title=exp["name"], full_name=exp["name"], mlflow_ws=ml.workspace_name(pid),
                      src=f"/mlflow/#/experiments/{eid}/runs{TRAINING}")


@router.get("/w/{pid}/ml/models/{name}", response_class=HTMLResponse)
async def model_page(request: Request, pid: str, name: str, user: User = Depends(current_user)):
    return await _ml_model_page(request, user, pid, name)


async def _ml_model_page(request, user, pid, name, endpoint_error=""):
    ws = await _workspace(user, pid)
    from urllib.parse import quote
    if not any(m["name"] == name for m in await ml.models(pid)):
        raise ApiError("Model not found in this workspace.")
    try:
        made, away = await ml.versions(pid, name), False
    except Exception:                                      # noqa: BLE001 — (MLflow away or slow: what's known of the versions, without their runs)
        made, away = [], True
    return await page(request, "ml.html", user, ws=ws, kind="model", item_ref=f"model:{name}", title=name, full_name=name,
                      mlflow_ws=ml.workspace_name(pid), src=f"/mlflow/#/models/{quote(name, safe='')}{TRAINING}", made=made, away=away, training=TRAINING, can_write=(await nbstore.access(user, pid))[1],
                      versions=[v["version"] for v in made] or (await scoring.model(pid, name))["versions"], endpoints=await _endpoints(user, pid),
                      endpoint=endpoints.get(pid, name),
                      endpoint_loaded=bool(endpoints.get(pid, name)) and f"{pid}:{name}:{endpoints.get(pid, name)['version']}" in await endpoints.status(),
                      endpoint_error=endpoint_error)


@router.post("/w/{pid}/ml/models/{name}/endpoint")
async def model_endpoint(request: Request, pid: str, name: str, version: str = Form(""), off: str = Form(""), user: User = Depends(current_user)):
    await _workspace(user, pid)
    from urllib.parse import quote
    try:
        if off:
            await endpoints.disable(user, pid, name)
        else:
            e = await endpoints.enable(user, pid, name, version)
        audit.record(user.username, user.sub, "studio", "Turned off a model endpoint" if off else "Turned on a model endpoint", pid, name,
                     detail={} if off else {"version": e["version"]})
    except ApiError as e:
        return await _ml_model_page(request, user, pid, name, endpoint_error=str(e))      # (not in the address: nobody can link a made-up error)
    return RedirectResponse(f"/w/{pid}/ml/models/{quote(name, safe='')}#endpoint", status_code=303)


@router.post("/w/{pid}/ml/models/{name}/predict", response_class=HTMLResponse)
async def model_predict_try(request: Request, pid: str, name: str, rows: str = Form(...), user: User = Depends(current_user)):
    await _workspace(user, pid)
    try:
        data = json.loads(rows)
        if isinstance(data, dict) and "rows" in data:
            data = data["rows"]
        out = await endpoints.predict(user, pid, name, data)
    except ValueError:
        return HTMLResponse('<p class="notice error">Rows as JSON: [{"column": "value"}, …]</p>')
    except ApiError as e:
        return HTMLResponse(f'<p class="notice error">{escape(str(e))}</p>')
    return HTMLResponse(f'<pre class="code"><code>{escape(json.dumps(out["predictions"], indent=1, default=str)[:20000])}</code></pre>'
                        f'<small class="muted">{out["ms"]} ms{" (loaded it first)" if out["loaded_now"] else ""}</small>')


@router.get("/w/{pid}/lh/{catalog}/automl", response_class=HTMLResponse)
async def automl_form(request: Request, pid: str, catalog: str, schema: str, table: str, user: User = Depends(current_user)):
    """A table's Train a model (automl.py): what to predict, how long it may try."""
    from .. import automl
    ws = await _writer(user, pid)
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    cols = await svc.describe(user, catalog, schema, table)
    return await page(request, "automl.html", user, ws=ws, catalog=catalog, schema=schema, table=table, columns=cols,
                      tasks=automl.TASKS, budgets=automl.BUDGETS, guess={c["name"]: automl.guess_task(c.get("type", "")) for c in cols},
                      off=(off := {c["name"]: automl.left_out(c["name"], c.get("type", "")) for c in cols}), ids=[n for n, why in off.items() if why == automl.AN_ID],
                      max_rows=automl.MAX_ROWS, models=sorted(m["name"] for m in await _models_or_none(pid)))


async def _models_or_none(pid):
    try:
        return await ml.models(pid)
    except Exception:                                # noqa: BLE001 — MLflow away: the form works without the list
        return []


@router.post("/w/{pid}/lh/{catalog}/automl")
async def automl_create(request: Request, pid: str, catalog: str, schema: str = Form(...), table: str = Form(...), target: str = Form(""),
                        task: str = Form("auto"), budget: str = Form("300"), features: str = Form(""), feature: list[str] = Form([]), picked: str = Form(""),
                        offered: str = Form(""), model: str = Form(""),
                        run_now: str = Form(""), user: User = Depends(current_user)):
    from .. import automl
    ws = await _writer(user, pid)
    if lakefiles.project_of(catalog) != pid:
        raise ApiError("Not a lakehouse of this workspace.")
    back = f"/w/{pid}/lh/{catalog}/automl?schema={urllib.parse.quote(schema)}&table={urllib.parse.quote(table)}"
    try:
        cols = [c["name"] for c in await svc.describe(user, catalog, schema, table)]
        d = automl.clean(catalog, f"{schema}.{table}", target, task, budget, feature if picked else features, model, cols)
        if picked and not d["features"]:                     # (none would mean all)
            raise ApiError("Tick at least one column to learn from.")
        d["offered"] = bool(picked and offered)
        nb = await automl.free_name(pid, table, d["target"])
        with mcp_server.acting_as(user):
            await mcp_server.write_notebook(pid, nb, automl.cells(ws["project-name"], d), lakehouse=catalog, attach_lakehouse=False)
        _file_new(request, pid, f"notebook:{nb}")
        if run_now:
            if pl.identity(pid) is None:
                await pl.enable(user, pid, ws["project-name"])
            p, run_id = await pl.run_notebook_now(user, pid, ws["project-name"], nb, None)
            return RedirectResponse(f"/w/{pid}/pipelines/{p['id']}/runs/{run_id}", status_code=303)
    except ApiError as e:
        return flash_redirect(back, str(e), "error")
    return RedirectResponse(f"/w/{pid}/nb/{urllib.parse.quote(nb)}", status_code=303)


@router.post("/w/{pid}/ml/models/{name}/score")
async def score_model(request: Request, pid: str, name: str, lakehouse: str = Form(...), source: str = Form(...), target: str = Form(...), version: str = Form("latest"), mode: str = Form("overwrite"),
                      columns: str = Form(""), output: str = Form("prediction"), user: User = Depends(current_user)):
    """A notebook that scores a table with the model (scoring.py)."""
    ws = await _writer(user, pid)
    m = await scoring.model(pid, name)
    if lakefiles.project_of(lakehouse) != pid:
        raise ApiError("Pick a lakehouse of this workspace.")
    d = scoring.clean(lakehouse, source, target, mode, columns, output, version, m["versions"])
    schema, table = d["source"].split(".")
    have = {c["name"] for c in await svc.describe(user, lakehouse, schema, table)}
    if missing := [c for c in d["columns"] if c.lower() not in have]:
        raise ApiError(f"{d['source']} has no column {', '.join(missing)[:200]}.")
    nb = await scoring.free_name(pid, table, name)
    with mcp_server.acting_as(user):
        await mcp_server.write_notebook(pid, nb, scoring.cells(ws["project-name"], name, d["version"], lakehouse, d["source"], d["target"], d["mode"], d["columns"], d["output"]), lakehouse=lakehouse, attach_lakehouse=False)
    _file_new(request, pid, f"notebook:{nb}")
    return RedirectResponse(f"/w/{pid}/nb/{urllib.parse.quote(nb)}", status_code=303)
