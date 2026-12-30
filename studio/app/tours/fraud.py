"""Tour: Fabric's "Create, evaluate, and score a fraud detection model" (Data Science).

https://learn.microsoft.com/fabric/data-science/fraud-detection
Fabric's notebook almost unchanged (see fraud_content): 284,807 card transactions, LightGBM on raw
and SMOTE-balanced data, MLflow tracking + registry, PREDICT batch scoring; then a scheduled
re-scoring pipeline, an alert on suspicious transactions and a report.
"""
import json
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
    if ok:                                       # (an empty one made by hand has nothing to run in the next step)
        from .. import nbstore
        n = len(json.loads((await nbstore.read(ctx.pid, fc.NOTEBOOK))[0]).get("cells", []))
        if n < 10:
            return False, f"{fc.NOTEBOOK[:-6]} has only {n} cell(s): let the tour write the tutorial's code into it"
    return ok, f"notebook {fc.NOTEBOOK[:-6]} is in the workspace" if ok else f"no notebook {fc.NOTEBOOK[:-6]} yet"


async def nb_do(ctx: Ctx):
    await write_notebook(ctx, fc.NOTEBOOK, fc.cells(ctx.vars["lh"], ctx.ws), ctx.vars["lh"])
    return f"Wrote {fc.NOTEBOOK[:-6]} with Fabric's code (and the first cell that attaches the lakehouse)."


async def train_check(ctx: Ctx):
    from .. import mcp_server as m
    r = await m.list_experiments(ctx.pid)
    mod = next((x for x in r["models"] if x["name"] == fc.MODEL), None)
    st, txt = await run_state(ctx, "nbrun")
    if mod and st not in (None, "SUCCESS", "FAILURE", "CANCELED"):
        return False, f"{fc.MODEL} registered; {txt} (scoring comes next)"
    if mod:
        runs = (await m.list_ml_runs(ctx.pid, fc.EXPERIMENT))["runs"]
        best = {x["name"]: x["metrics"] for x in reversed(runs) if x.get("metrics", {}).get("AUROC") is not None}     # (the latest of each name)
        txt2 = "; ".join(f"{k}: AUPRC {v.get('AUPRC', 0):.3f}, AUROC {v['AUROC']:.3f}" for k, v in sorted(best.items()))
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
             "<b>Environment</b>, installed for every run: on the row <b>The workspace's own</b> (not + New environment), paste "
             "<code>lightgbm</code> and <code>imbalanced-learn</code> under <b>Python libraries</b> and press <b>Save</b>.",
             where="/w/{pid}/environment#env-own", highlight='[data-form="env-own"], form[action$="/environment"]', snippet=fc.REQUIREMENTS,
             snippet_label="requirements.txt", check=env_check, do=env_do, fabric="%pip install imblearn"),
        Step("notebook", "The notebook",
             "The tutorial is one long notebook (about 30 cells), so there's nothing to paste: press <b>Do this step for me</b> and "
             "the tour writes <code>Fraud detection</code> on <code>{lh}</code> with Fabric's code. Then open it and read along. "
             "A few lines differ: the first cell attaches the lakehouse and MLflow (built in on Fabric), the download writes "
             "through the lakehouse's Files instead of Fabric's <code>/lakehouse/default</code> mount, and scoring uses the model "
             "the same run registered. SynapseML's "
             "<code>ComputeModelStatistics</code> and <code>MLFlowTransformer</code> work as on Fabric.",
             where="/w/{pid}", check=nb_check, do=nb_do,
             fabric="Open the AIsample - Fraud Detection notebook"),
        Step("train", "Run it: data, training, registration",
             "<b>All the data</b> (recommended, about 5 minutes): press <b>Run as a job</b>, or <b>Do this step for me</b>. It runs on the platform with 3.5 GB of memory.<br>"
             "<b>A sample, cell by cell</b>: set <code>IS_SAMPLE = True</code> under Step 2, save, and press <b>▶ Run all</b>. That uses 50,000 rows, "
             "as your own notebook server has 2 GB.<br>The notebook downloads "
             "<code>creditcard.csv</code> (150 MB) into <code>Files/fraud-detection/raw</code>, explores it, splits it, "
             "applies SMOTE to the training part, trains two LightGBM models in MLflow runs <code>raw_data</code> and "
             "<code>smote_data</code>, logs AUROC/AUPRC and confusion matrices, and registers both as "
             "<code>" + fc.MODEL + "</code> (versions 1 and 2; a later run adds two more).",
             where=nb_url, highlight='#nb-run-now button, [data-nb="run-all"]', check=train_check, do=train_do, fabric="Steps 2–5: load, EDA, train and evaluate, register"),
        Step("compare", "Compare the runs in MLflow",
             "When the run of the previous step is done, open the experiment <code>" + fc.EXPERIMENT + "</code> from the workspace: both runs side "
             "by side, each with its <code>ConfusionMatrix.png</code>. The ML model <code>" + fc.MODEL + "</code> has a version from each. "
             "SMOTE trades a few false alarms for catching more fraud; look at AUPRC, the metric that matters when "
             "positives are rare.",
             where="/w/{pid}", highlight="#items", check=train_check, fabric="Experiment → compare runs"),
        Step("score", "Look at the batch scoring (PREDICT)",
             "Nothing to run here: the notebook's last cells scored the test set with the SMOTE model through "
             "<code>MLFlowTransformer</code> and saved it twice: as the table <b>Tables → dbo → fraud_predictions</b> (added for the "
             "report) and as Parquet in <b>Files → fraud-detection → predictions → batch_predictions</b> (Fabric: a Delta folder).",
             where="/w/{pid}/lh/{lh}", highlight="#lh-tree", check=score_check, fabric="Step 6: PREDICT, save to the lakehouse"),
        Step("schedule", "Re-score on a schedule",
             "New transactions arrive every day. On the notebook's page click <b>Schedule…</b>, choose <b>every week</b>, <b>Mon</b>, at "
             "<b>05:00</b>, and press <b>Create schedule</b>: a pipeline runs it as the workspace identity.",
             where=nb_url, highlight="#nb-schedule > summary",
             check=schedule_check, do=schedule_do, fabric="Notebook → Schedule"),
        Step("alert", "Alert on likely fraud",
             "Create an <b>Alert</b> on <code>{lh}</code> for large transactions the model flags. Paste the name and the condition; "
             "<b>Test condition</b> shows what it finds now. Set <b>Check</b> to <b>only when I run it</b>. An alert needs something to do: under "
             "<b>When it fires</b>, click <b>+ Call a webhook</b> and paste the link, an "
             "<a href=\"https://ntfy.sh/{topic}\" target=\"_blank\" rel=\"noopener\">ntfy.sh topic</a> you can open in your browser. "
             "Mind that ntfy.sh is a public service: the rows go there when the alert runs. Then <b>Create alert</b>.",
             where="/w/{pid}/new/alert", highlight='button[hx-post$="/alerts/test"], [data-adds="#al-webhook"]',
             snippet=[("Alert name", ALERT), ("Condition (SQL)", ALERT_SQL), ("Webhook", "https://ntfy.sh/{topic}")],
             check=alert_check, do=alert_do, fabric="Activator on the predictions"),
        Step("report", "Report",
             "Create a report called <code>Fraud detection</code>, then press <b>+ Add chart</b> (top bar) for at least <b>2 charts</b> on "
             "<code>dbo.fraud_predictions</code>: a <b>big number</b> with <b>SUM</b> of <code>prediction</code> (how many were flagged), and a "
             "<b>table</b> grouped by <code>class</code>, then by <code>prediction</code>, with <b>COUNT</b> of rows (actual against predicted).",
             where=lambda ctx: f"/w/{{pid}}/report/{ctx.state['report_id']}" if ctx.state.get("report_id") else "/w/{pid}/new/report",
             highlight='#add-chart > summary, form[action$="/reports"]', snippet=REPORT, snippet_label="Report title", check=report_check, do=report_do, fabric="Power BI report"),
    ],
)
