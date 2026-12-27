"""Tour: Fabric's "Create, evaluate, and score a fraud detection model" (Data Science).

https://learn.microsoft.com/fabric/data-science/fraud-detection
Fabric's notebook almost unchanged (see fraud_content): 284,807 card transactions, LightGBM on raw
and SMOTE-balanced data, MLflow tracking + registry, PREDICT batch scoring; then a scheduled
re-scoring pipeline, an alert on suspicious transactions and a report.
"""
from urllib.parse import quote

from . import (Ctx, Step, Tour, add_charts, call, chart_calls, files_in, has_item, items, metric, nb_cells,
               notebook_exists, report_has_charts, run_notebook_bg, run_state, table_rows, workspace_calls, write_notebook)
from . import fraud_content as fc

REPORT, ALERT = "Fraud detection", "Likely fraud"
ALERT_SQL = ("SELECT Time, Amount, prediction FROM dbo.fraud_predictions\nWHERE prediction = 1 AND Amount > 500")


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
    return ok, "the Environment installs lightgbm and imbalanced-learn" if ok else "add lightgbm and imbalanced-learn to the Environment"


async def env_do(ctx: Ctx):
    from .. import mcp_server as m
    await m.set_environment(ctx.pid, fc.REQUIREMENTS)
    return "Environment: lightgbm, imbalanced-learn."


async def nb_check(ctx: Ctx):
    ok = await notebook_exists(ctx, fc.NOTEBOOK)
    return ok, f"notebook {fc.NOTEBOOK[:-6]} is in the workspace" if ok else f"no notebook {fc.NOTEBOOK[:-6]} yet"


async def nb_do(ctx: Ctx):
    await write_notebook(ctx, fc.NOTEBOOK, fc.cells(ctx.vars["lh"], ctx.ws), ctx.vars["lh"])
    return f"Wrote {fc.NOTEBOOK[:-6]} with Fabric's code (and the first cell that attaches the lakehouse)."


async def data_check(ctx: Ctx):
    have = {e["name"] for e in await files_in(ctx.vars["lh"], "fraud-detection/raw")}
    st, txt = await run_state(ctx, "nbrun")
    if "creditcard.csv" in have:
        return True, "Files/fraud-detection/raw/creditcard.csv is there (150 MB)"
    return False, "no creditcard.csv in Files/fraud-detection/raw yet" + (f"; {txt}" if txt else "")


async def train_check(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.list_experiments(ctx.pid)
    mod = next((x for x in r["models"] if x["name"] == fc.MODEL), None)
    st, txt = await run_state(ctx, "nbrun")
    if mod and st not in (None, "SUCCESS", "FAILURE", "CANCELED"):
        return False, f"{fc.MODEL} registered; {txt} (scoring comes next)"
    if mod:
        runs = (await m.list_ml_runs(ctx.pid, fc.EXPERIMENT))["runs"]
        auc = {x["name"]: x["metrics"].get("AUROC") for x in runs if x.get("metrics", {}).get("AUROC") is not None}
        txt2 = ", ".join(f"{k} AUROC {v:.3f}" for k, v in sorted(auc.items()))
        return True, f"{fc.MODEL} registered" + (f"; {txt2}" if txt2 else "")
    if st == "FAILURE":
        return False, txt
    return False, "no registered model yet" + (f"; {txt}" if txt else "")


async def train_do(ctx: Ctx):
    return await run_notebook_bg(ctx, "nbrun", fc.NOTEBOOK)


async def score_check(ctx: Ctx):
    n = await table_rows(ctx.vars["lh"], "dbo.fraud_predictions")
    preds = await files_in(ctx.vars["lh"], "fraud-detection/predictions")
    if n:
        return True, f"dbo.fraud_predictions: {n:,} scored transactions" + (" (and the Parquet folder in Files)" if preds else "")
    st, txt = await run_state(ctx, "nbrun")
    return False, "no predictions yet" + (f"; {txt}" if txt else "")


async def schedule_check(ctx: Ctx):
    from .. import pipelines as pl
    for p in pl.list_for(ctx.pid):
        if p.get("schedule") and any(s.get("kind") == "notebook" and s.get("notebook") == fc.NOTEBOOK for s in p["steps"]):
            ctx.state["sched"] = p["id"]
            ctx.save()
            return True, f"“{p['name']}” runs the notebook on schedule {p['schedule']}"
    return False, "the notebook has no schedule yet"


async def schedule_do(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.schedule_notebook(ctx.pid, fc.NOTEBOOK, "0 5 * * 1")
    name = r.get("name", "the schedule") if isinstance(r, dict) else "the schedule"
    return f"Scheduled: “{name}” runs the notebook every Monday at 05:00."


async def alert_check(ctx: Ctx):
    al = await items(ctx, "alert")
    return bool(al), f"alert “{al[0]['name']}”" if al else "no alert yet"


async def alert_do(ctx: Ctx):
    from .. import mcp_server as m
    if not await has_item(ctx, "alert"):
        await m.create_alert(ctx.pid, ALERT, ctx.vars["lh"], ALERT_SQL.replace("\n", " "),
                             f"https://ntfy.sh/{ctx.vars['topic']}", schedule="")
    return f"Alert “{ALERT}” created (runs when you run it)."


async def report_check(ctx: Ctx):
    return await report_has_charts(ctx, REPORT, 2)


async def report_do(ctx: Ctx):
    return await add_charts(ctx, REPORT, ctx.vars["lh"], charts())


def charts():
    cnt = {"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "Transactions"}
    return [
        ("Flagged as fraud", "dbo", "fraud_predictions", "big_number_total",
         {"metric": {"expressionType": "SQL", "sqlExpression": "SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END)",
                     "label": "Flagged"}, "subheader": "test transactions the SMOTE model calls fraud"}),
        ("Actual vs predicted", "dbo", "fraud_predictions", "table",
         {"query_mode": "aggregate", "groupby": ["class", "prediction"], "metrics": [cnt], "row_limit": 10}),
        ("Amount of flagged transactions", "dbo", "fraud_predictions", "echarts_timeseries_bar",
         {"x_axis": "prediction", "metrics": [metric("amount", "Amount")], "row_limit": 5}),
    ]


# ── each step over MCP ──────────────────────────────────────────────────
NB_RUN = "Run: " + fc.NOTEBOOK[:-6]              # the pipeline run_notebook makes for it

MCP = {
    "workspace": workspace_calls,
    "lakehouse": lambda ctx: [call("create_lakehouse", workspace=ctx.ws, name=ctx.vars["lh"])],
    "env": lambda ctx: [call("set_environment", workspace=ctx.ws, requirements=fc.REQUIREMENTS)],
    "notebook": lambda ctx: [call("write_notebook", workspace=ctx.ws, notebook=fc.NOTEBOOK,
                                  cells=nb_cells(fc.cells(ctx.vars["lh"], ctx.ws)), lakehouse=ctx.vars["lh"])],
    "train": lambda ctx: [call("run_notebook", workspace=ctx.ws, notebook=fc.NOTEBOOK, wait_seconds=45),
                          call("get_run", workspace=ctx.ws, pipeline=NB_RUN, run_id="<run_id from run_notebook>", wait_seconds=50)],
    "compare": lambda ctx: [call("list_ml_runs", workspace=ctx.ws, experiment=fc.EXPERIMENT),
                            call("list_experiments", workspace=ctx.ws)],
    "score": lambda ctx: [call("describe_table", lakehouse=ctx.vars["lh"], schema="dbo", table="fraud_predictions", preview_rows=10),
                          call("list_files", lakehouse=ctx.vars["lh"], path="fraud-detection/predictions")],
    "schedule": lambda ctx: [call("schedule_notebook", workspace=ctx.ws, notebook=fc.NOTEBOOK, schedule="0 5 * * 1")],
    "alert": lambda ctx: [call("create_alert", workspace=ctx.ws, name=ALERT, lakehouse=ctx.vars["lh"],
                               sql=ALERT_SQL.replace("\n", " "), webhook=f"https://ntfy.sh/{ctx.vars['topic']}", schedule=""),
                          call("run_pipeline", workspace=ctx.ws, pipeline=ALERT)],
    "report": lambda ctx: chart_calls(ctx, REPORT, ctx.vars["lh"], charts()),
}


def nb_url(ctx):
    return f"/w/{{pid}}/nb/{quote(fc.NOTEBOOK)}"


TOUR = Tour(
    slug="fraud", order=6, level="Advanced", minutes=25,
    title="Fraud detection",
    summary="Card fraud on 284,807 real (anonymized) transactions: Fabric's notebook trains LightGBM on raw and "
            "SMOTE-balanced data, tracks both in MLflow, registers them and scores with PREDICT; then a schedule, "
            "an alert on likely fraud and a report.",
    fabric_url="https://learn.microsoft.com/fabric/data-science/fraud-detection",
    tools=["Lakehouse Files", "Environment", "Notebook (PySpark + pandas)", "MLflow", "ML model", "PREDICT",
           "Pipeline schedule", "Alert", "Report"],
    lakehouses={"lh": "frauddetection"}, mcp=MCP, extra_vars=lambda s: {"topic": f"poldrix-tour-fraud-{s}"},
    intro="Only 0.17% of these transactions are fraud, so a model that always says “fine” is 99.8% accurate and "
          "useless. The tutorial shows how oversampling the rare class (SMOTE) changes what LightGBM learns, how "
          "MLflow keeps both attempts comparable, and how the chosen model scores new data.",
    outro="From raw file to action: <b>Files</b> (the CSV) → a <b>notebook</b> with Fabric's code (Spark for the "
          "data, pandas + LightGBM for training) → <b>MLflow</b> runs you can compare → the <b>model registry</b> → "
          "<b>PREDICT</b> into a table → a <b>schedule</b> to re-score, an <b>alert</b> when large transactions look "
          "fraudulent, and a <b>report</b>.",
    steps=[
        Step("workspace", "Your tour workspace", "We made the workspace <b>{ws}</b> for this tour.", where="/w/{pid}",
             fabric="Create a workspace"),
        Step("lakehouse", "Create the lakehouse",
             "Create a lakehouse named <code>{lh}</code>; the notebook downloads the data into its Files.",
             where="/w/{pid}/new/lakehouse", highlight='form[action$="/lakehouses"]', snippet="{lh}", snippet_label="Name",
             check=lakehouse_check, do=lakehouse_do, fabric="Add a lakehouse to the notebook"),
        Step("env", "Libraries: the Environment",
             "Fabric's notebook starts with <code>%pip install imblearn</code>. Here libraries live in the workspace "
             "<b>Environment</b>, installed for every run: add <code>lightgbm</code> and <code>imbalanced-learn</code>.",
             where="/w/{pid}/environment", highlight='[data-form="env-own"], form[action$="/environment"]', snippet=fc.REQUIREMENTS,
             snippet_label="requirements.txt", check=env_check, do=env_do, fabric="%pip install imblearn"),
        Step("notebook", "The notebook",
             "Create a notebook called <code>Fraud detection</code> on <code>{lh}</code>. The tutorial is one long "
             "notebook (about 30 cells): let the tour write it with Fabric's code, then open it and read along. Two "
             "cells differ: the first attaches the lakehouse and MLflow (built in on Fabric), and the download writes "
             "through the lakehouse's Files instead of Fabric's <code>/lakehouse/default</code> mount. SynapseML's "
             "<code>ComputeModelStatistics</code> and <code>MLFlowTransformer</code> work as on Fabric.",
             where="/w/{pid}/new/notebook", highlight='form[action$="/notebooks"]', check=nb_check, do=nb_do,
             fabric="Open the AIsample - Fraud Detection notebook"),
        Step("train", "Run it: data, training, registration",
             "Let the tour run it headless (≈5 minutes, as a pipeline run with 3.5 GB of memory), or open it and "
             "<b>Run all</b> in JupyterLab after setting <code>IS_SAMPLE = True</code> and <code>SAMPLE_ROWS = 50000</code> (your notebook server has 2 GB; "
             "the full dataset in pandas plus SMOTE needs more). It downloads "
             "<code>creditcard.csv</code> (150 MB) into <code>Files/fraud-detection/raw</code>, explores it, splits it, "
             "applies SMOTE to the training part, trains two LightGBM models in MLflow runs <code>raw_data</code> and "
             "<code>smote_data</code>, logs AUROC/AUPRC and confusion matrices, and registers both as "
             "<code>" + fc.MODEL + "</code> (versions 1 and 2).",
             where=nb_url, check=train_check, do=train_do, fabric="Steps 2–5: load, EDA, train and evaluate, register"),
        Step("compare", "Compare the runs in MLflow",
             "Open the experiment <code>" + fc.EXPERIMENT + "</code> from the workspace: both runs side by side. "
             "SMOTE trades a few false alarms for catching more fraud; look at AUPRC, the metric that matters when "
             "positives are rare.",
             where="/w/{pid}", highlight="#items", check=train_check, fabric="Experiment → compare runs"),
        Step("score", "Batch scoring (PREDICT)",
             "The notebook's last cells score the test set with version 2 (SMOTE) through "
             "<code>MLFlowTransformer</code> and save it: as Parquet in <code>Files/fraud-detection/predictions</code> "
             "(Fabric: a Delta folder) and, added for the report, as the table <code>dbo.fraud_predictions</code>.",
             where="/w/{pid}/lh/{lh}", check=score_check, fabric="Step 6: PREDICT, save to the lakehouse"),
        Step("schedule", "Re-score on a schedule",
             "New transactions arrive every day. Open the notebook page and <b>Schedule…</b> it, e.g. every Monday at "
             "05:00: a pipeline runs it as the workspace identity.",
             where=nb_url, highlight='form[action$="/schedule"]', snippet="0 5 * * 1", snippet_label="Schedule (cron)",
             check=schedule_check, do=schedule_do, fabric="Notebook → Schedule"),
        Step("alert", "Alert on likely fraud",
             "Create an <b>Alert</b> on <code>{lh}</code> with this condition: large transactions the model flags. "
             "<b>Test condition</b> shows how many would be sent now. A webhook such as an "
             "<a href=\"https://ntfy.sh/{topic}\" target=\"_blank\" rel=\"noopener\">ntfy.sh topic</a> shows them "
             "in your browser (that sends the rows to ntfy.sh, a public service).",
             where="/w/{pid}/new/alert", highlight='form[action$="/alerts"]', snippet=ALERT_SQL, snippet_label="Condition (SQL)",
             check=alert_check, do=alert_do, fabric="Activator on the predictions"),
        Step("report", "Report",
             "Create a report called <code>Fraud detection</code> with charts on <code>dbo.fraud_predictions</code>: "
             "how many were flagged, actual vs predicted.",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#add-chart, form[action$="/reports"]', check=report_check, do=report_do, fabric="Power BI report"),
    ],
)
