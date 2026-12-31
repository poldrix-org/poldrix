"""Tour: Fabric's Data Science tutorial (bank customer churn).

https://learn.microsoft.com/fabric/data-science/customer-churn
Environment (libraries), ML experiment, four notebooks (ingest, clean, train with SMOTE +
RandomForest/LightGBM tracked in MLflow, score), a pipeline running them, the registered model,
and a report on the predictions.
"""
from . import (Ctx, Step, Tour, add_charts, call, chart_calls, has_item, in_order, last_run_ok, metric, nb_cells, notebook_exists,
               notebook_has, pipeline_by_name, report_has_charts, run_calls, table_rows, workspace_calls, write_notebook)
from .churn_content import notebooks

EXP, MODEL = "bank-churn-experiment", "churn-model"
REQ = "lightgbm>=4.5\nimbalanced-learn>=0.13\n"
PIPELINE, REPORT = "Churn model", "Bank churn predictions"


def _nbs(ctx):
    return notebooks(ctx.vars["lh"], ctx.ws, EXP, MODEL)


async def lakehouse_check(ctx: Ctx):
    ok = await has_item(ctx, "lakehouse", ctx.vars["lh"])
    return ok, f"lakehouse {ctx.vars['lh']} {'exists' if ok else 'not created yet'}"


async def lakehouse_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_lakehouse(ctx.pid, ctx.vars["lh"])
    return f"Created {ctx.vars['lh']}."


async def env_check(ctx: Ctx):
    from .. import mcp_server as m
    req = (await m.get_environment(ctx.pid)).get("requirements", "")
    ok = "lightgbm" in req and ("imbalanced-learn" in req or "imblearn" in req)
    return ok, "the Environment installs lightgbm and imbalanced-learn" if ok else "the Environment doesn't list lightgbm and imbalanced-learn yet"


async def env_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.set_environment(ctx.pid, REQ)
    return "Environment: lightgbm, imbalanced-learn."


async def exp_check(ctx: Ctx):
    from .. import mcp_server as m
    e = (await m.list_experiments(ctx.pid))["experiments"]
    ok = any(x["name"] == EXP for x in e)
    return ok, f"experiment {EXP} exists" if ok else f"no experiment {EXP} yet"


async def exp_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.create_experiment(ctx.pid, EXP)
    return f"Created experiment {EXP}."


async def nb_check(ctx: Ctx):
    names = list(_nbs(ctx))
    have = [n for n in names if await notebook_exists(ctx, n)]
    if len(have) < len(names):
        return False, f"{len(have)} of {len(names)} notebooks in the workspace (missing {', '.join(n.removesuffix('.ipynb') for n in names if n not in have)})"
    empty = [n.removesuffix(".ipynb") for n, code in zip(names, ("churn.csv", "df_clean", "smote", "spark_udf")) if not await notebook_has(ctx, n, code)]
    return not empty, f"code still to paste (and save) in {', '.join(empty)}" if empty else "the four notebooks have their code"


async def nb_do(ctx: Ctx):
    for name, cells in _nbs(ctx).items():
        await write_notebook(ctx, name, cells, ctx.vars["lh"])
    return "Wrote the four notebooks."


async def pipeline_check(ctx: Ctx):
    from .. import pipelines as pl
    order = [lambda s, n=n: s.get("kind") == "notebook" and s.get("notebook") == n for n in _nbs(ctx)]
    unordered = False
    for p in pl.list_for(ctx.pid):
        unordered = unordered or all(any(f(s) for s in p["steps"]) for f in order)
        if in_order(p["steps"], order):
            ctx.state["pipeline"] = p["id"]
            ctx.save()
            return True, f"pipeline “{p['name']}” runs the four notebooks in order"
    if unordered:
        return False, "the pipeline has all four notebooks, but they don't run one after another as 1, 2, 3, 4"
    return False, "no pipeline running all four notebooks yet"


def pipeline_steps(ctx):
    return [{"kind": "notebook", "notebook": n} for n in _nbs(ctx)]


async def pipeline_do(ctx: Ctx):
    from .. import mcp_server as m
    steps = pipeline_steps(ctx)
    p = await pipeline_by_name(ctx, PIPELINE)
    p = await (m.update_pipeline(ctx.pid, p["id"], steps=steps) if p else m.create_pipeline(ctx.pid, PIPELINE, steps))
    ctx.state["pipeline"] = p["id"]
    ctx.save()
    return f"Pipeline “{PIPELINE}”: ingest → clean → train → score."


async def run_check(ctx: Ctx):
    if not ctx.state.get("pipeline") and not (await pipeline_check(ctx))[0]:
        return False, "build the pipeline first"
    ok, txt = await last_run_ok(ctx.state["pipeline"], ctx)
    n = await table_rows(ctx.vars["lh"], "dbo.df_pred_results") if ok else None
    return ok and bool(n), txt + (f"; {n:,} predictions" if n else " (about 3 minutes)")


async def run_do(ctx: Ctx):
    from .. import mcp_server as m
    if not ctx.state.get("pipeline"):
        await pipeline_do(ctx)
    r = await m.run_pipeline(ctx.pid, ctx.state["pipeline"], wait_seconds=0)
    return f'Started: <a href="/w/{ctx.pid}/pipelines/{r["pipeline_id"]}/runs/{r["run_id"]}">follow the run</a>.'


async def model_check(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.list_experiments(ctx.pid)
    mod = next((x for x in r["models"] if x["name"] == MODEL), None)
    if not mod:
        return False, f"no registered model {MODEL} yet"
    runs = (await m.list_ml_runs(ctx.pid, EXP))["runs"]
    best = max((x["metrics"].get("test_f1", 0) for x in runs), default=0)
    return True, f"{MODEL} is registered; best test F1 {best:.2f} across {len(runs)} runs"


async def report_check(ctx: Ctx):
    return await report_has_charts(ctx, REPORT, 2)


async def report_do(ctx: Ctx):
    return await add_charts(ctx, REPORT, ctx.vars["lh"], charts())


def charts():
    return [
        ("Predicted churners", "dbo", "df_pred_results", "big_number_total", {"metric": metric("predictions", "Predicted churn")}),
        ("Churn by age", "dbo", "df_pred_results", "echarts_timeseries_bar",
         {"x_axis": "age", "metrics": [metric("exited", "Actual"), metric("predictions", "Predicted")], "row_limit": 100}),
        ("Products vs churn", "dbo", "df_pred_results", "echarts_timeseries_bar",
         {"x_axis": "numofproducts", "metrics": [metric("exited", "Actual"), metric("predictions", "Predicted")]}),
    ]


# ── each step over MCP ──────────────────────────────────────────────────
MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "env": lambda ctx: [call("set_environment", workspace=ctx.ws, requirements=REQ)],
    "experiment": lambda ctx: [call("create_experiment", workspace=ctx.ws, name=EXP)],
    "notebooks": lambda ctx: [call("write_notebook", workspace=ctx.ws, notebook=name, cells=nb_cells(cells),
                                   lakehouse=ctx.vars["lh"]) for name, cells in _nbs(ctx).items()],
    "pipeline": lambda ctx: [call("create_pipeline", workspace=ctx.ws, name=PIPELINE, steps=pipeline_steps(ctx))],
    "run": lambda ctx: run_calls(ctx, PIPELINE),
    "model": lambda ctx: [call("list_experiments", workspace=ctx.ws),
                          call("list_ml_runs", workspace=ctx.ws, experiment=EXP)],
    "report": lambda ctx: chart_calls(ctx, REPORT, ctx.vars["lh"], charts()),
}


def _first_code(ctx, idx):
    name = list(_nbs(ctx))[idx]
    return "\n\n# ── next cell ──\n".join(s for k, s in _nbs(ctx)[name] if k == "code")


TOUR = Tour(
    slug="datascience", order=5, level="Core", minutes=20,
    title="Data science: customer churn",
    summary="Predict which bank customers leave: an Environment with the libraries, an ML experiment, notebooks "
            "that ingest, clean, train (SMOTE + random forest + LightGBM, tracked in MLflow) and score, run by a "
            "pipeline, the registered model and a report on the predictions.",
    fabric_url="https://learn.microsoft.com/fabric/data-science/customer-churn",
    tools=["Lakehouse", "Environment", "ML experiment (MLflow)", "Notebooks", "Pipeline", "ML model", "Report"],
    lakehouses={"lh": "churnlakehouse"}, mcp=MCP,
    intro="A small machine learning project the way Fabric does it: data in the lakehouse, libraries from an "
          "<b>Environment</b>, training tracked in an <b>ML experiment</b>, the best model <b>registered</b>, scored "
          "in Spark and reported on.",
    outro="Data science across the platform: <b>lakehouse</b> (raw file and tables) → <b>Environment</b> (libraries "
          "for every run) → <b>notebooks</b> chained by a <b>pipeline</b> → <b>MLflow</b> experiment and <b>model "
          "registry</b> (workspace-scoped) → batch scoring in Spark → a <b>report</b> on the predictions.",
    steps=[
        Step("workspace", "Your tour workspace", "We made the workspace <b>{ws}</b> for this tour.", where="/w/{pid}",
             fabric="Create a workspace"),
        Step("lakehouse", "Create the lakehouse", "Create a lakehouse named <code>{lh}</code>.",
             where="/w/{pid}/new/lakehouse", highlight='form[action$="/lakehouses"]', snippet="{lh}", snippet_label="Name",
             check=lakehouse_check, do=lakehouse_do, fabric="New item → Lakehouse"),
        Step("env", "An Environment for the libraries",
             "Training needs <code>lightgbm</code> and <code>imbalanced-learn</code>. Put them in the workspace's "
             "<b>Environment</b>: on the row <b>The workspace's own</b> (not + New environment), paste them under <b>Python "
             "libraries</b> and press <b>Save</b>. Every pipeline run installs them; in a notebook you run yourself, "
             "<code>poldrix.environment(\"{ws}\")</code> does.",
             where="/w/{pid}/environment#env-own", highlight='[data-form="env-own"], form[action$="/environment"]', snippet=REQ, snippet_label="requirements.txt",
             check=env_check, do=env_do, fabric="Environment → Public libraries"),
        Step("experiment", "An ML experiment",
             "Create the ML experiment <code>" + EXP + "</code> (+ New item → ML experiment). Each training run "
             "lands in it with its parameters, metrics and model.",
             where="/w/{pid}/new/experiment", highlight='form[action$="/ml/experiments"]', snippet=EXP, snippet_label="Name",
             check=exp_check, do=exp_do, fabric="New item → Experiment"),
        Step("notebooks", "Four notebooks",
             "The tutorial's code, split in four: <b>1 - Ingest churn data</b> (download to Files), <b>2 - Clean churn data</b> (Spark → "
             "<code>df_clean</code>), <b>3 - Train churn models</b> (SMOTE, random forest + LightGBM, MLflow, register the best), "
             "<b>4 - Score churn</b> (the registered model as a Spark UDF). Let the tour write all four, or create them "
             "(+ New item → Notebook) with exactly the names below and paste the code of each.",
             where="/w/{pid}/new/notebook", highlight='form[action$="/notebooks"]',
             snippet=lambda ctx: [part for i, name in enumerate(_nbs(ctx)) for part in
                                  ((f"Notebook {i + 1}: name", name.removesuffix(".ipynb")), (f"Notebook {i + 1}: code", _first_code(ctx, i)))],
             check=nb_check, do=nb_do, fabric="Notebooks (the tutorial's one notebook, in four parts)"),
        Step("pipeline", "Chain them in a pipeline",
             "Create a pipeline called <code>Churn model</code> : click <b>+ Add step</b> and pick <b>Notebook</b>, four times, for "
             "notebooks 1, 2, 3 and 4 in that order, and press <b>Create pipeline</b>. "
             "It runs as the workspace identity with the Environment installed.",
             where="/w/{pid}/pipelines/new", highlight=".pl-add, #pe-name", snippet=PIPELINE, snippet_label="Pipeline name", check=pipeline_check, do=pipeline_do,
             fabric="Data pipeline with Notebook activities"),
        Step("run", "Train and score",
             "<b>Run now</b>. It takes three to five minutes. Click a step for its log; the training step logs to MLflow as it goes.",
             where=lambda ctx: f"/w/{{pid}}/pipelines/{ctx.state['pipeline']}" if ctx.state.get("pipeline") else "/w/{pid}",
             highlight='form[action$="/run"] button', check=run_check, do=run_do, fabric="Run all"),
        Step("model", "Experiment runs and the model",
             "Once the run is done, open the experiment <b>" + EXP + "</b> from the workspace: compare the runs <code>rfc1_sm</code> (random forest) "
             "and <code>lgbm_sm</code> (LightGBM) by <code>test_f1</code> (the chart button above the list shows it for both). The better one is registered as the ML model <b>" + MODEL + "</b>, "
             "an item in the workspace too.",
             where="/w/{pid}", highlight="#items", check=model_check, fabric="Experiment → compare runs; ML model"),
        Step("report", "Report on the predictions",
             "Create a report called <code>Bank churn predictions</code>, then press <b>+ Add chart</b> (top bar) for at least "
             "<b>2 charts</b> on <code>dbo.df_pred_results</code>: a <b>big number</b> with <b>SUM</b> of <code>predictions</code> (customers "
             "expected to leave), and a <b>bar</b> by <code>age</code> with <b>SUM</b> of <code>predictions</code>. <b>Do this step for me</b> also "
             "puts the customers who really left beside them.",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#nr-open-add, #nr-empty-add, #add-chart > summary, form[action$="/reports"]', snippet=REPORT, snippet_label="Report title", check=report_check, do=report_do, fabric="Power BI report"),
    ],
)
