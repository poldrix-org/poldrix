# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "confluent-kafka>=2.6"]
# ///
"""Microsoft Fabric's Data Science tutorial (bank customer churn), replayed on Poldrix.

https://learn.microsoft.com/fabric/data-science/customer-churn
The tutorial's blob source is no longer public; the same 10,000-row dataset (14 columns) comes
from a public Hugging Face copy. Fabric's PREDICT/MLFlowTransformer becomes mlflow.pyfunc.spark_udf.

  1. workspace "Fabric DS tutorial", lakehouse "churnlakehouse", an Environment (lightgbm, imbalanced-learn)
  2. ML experiment "bank-churn-experiment"
  3. a pipeline running four notebooks as the workspace identity:
       ingest (Files/churn/raw), clean (table df_clean), train (RandomForest + LightGBM with SMOTE,
       MLflow autolog, register "churn-model"), score (table df_pred_results)
  4. model + experiment visible in the workspace, a report on the predictions

    uv run tests/tutorial_ds.py
"""
import html
import json
import re
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent))
from studio_e2e import STUDIO, Ctx, check  # noqa: E402

WS, LH, EXP, MODEL = "Fabric DS tutorial", "churnlakehouse", "bank-churn-experiment", "churn-model"
DATA_URL = "https://huggingface.co/joyjitroy/Bank_Churn_Prediction/resolve/main/Churn.csv"
ATTACH = f'import poldrix\nspark = poldrix.lakehouse("{LH}").spark()   # Fabric: the attached default lakehouse'

NOTEBOOKS = {
    "1 - Ingest churn data.ipynb": [
        ("md", "# Ingest\nDownload the bank churn dataset into `Files/churn/raw` (Fabric: `/lakehouse/default/Files`)."),
        ("code", ATTACH),
        ("code", f'import requests\nfrom requests.adapters import HTTPAdapter, Retry\nDATA_FOLDER, DATA_FILE = "churn/raw", "churn.csv"\n'
                 f'lh = poldrix.lakehouse("{LH}")\n'
                 'web = requests.Session()             # tries again when the internet is away for a moment\n'
                 'web.mount("https://", HTTPAdapter(max_retries=Retry(total=5, backoff_factor=2)))\n'
                 f'r = web.get("{DATA_URL}", timeout=120)\nr.raise_for_status()\ndata = r.content\n'
                 'with lh.fs.open(lh.files_root + f"{DATA_FOLDER}/{DATA_FILE}", "wb") as f:\n'
                 '    f.write(data)\nprint(len(data), "bytes")'),
    ],
    "2 - Clean churn data.ipynb": [
        ("md", "# Explore and clean"),
        ("code", ATTACH),
        ("code", 'df = (spark.read.option("header", True).option("inferSchema", True)\n'
                 '      .csv("Files/churn/raw/churn.csv").cache())\n'
                 'df_clean = (df.dropDuplicates(["RowNumber", "CustomerId"]).dropna(how="all")\n'
                 '              .drop("RowNumber", "CustomerId", "Surname"))\n'
                 'df_clean.groupBy("Exited").count().show()'),
        ("code", 'df_clean.write.mode("overwrite").format("delta").save("Tables/df_clean")'),
    ],
    "3 - Train churn models.ipynb": [
        ("md", "# Train\nRandom forest and LightGBM on SMOTE-balanced data, tracked with MLflow autologging."),
        ("code", ATTACH + '\ntry:                       # a pipeline run installs the Environment by itself; a notebook you run yourself does it here\n'
                 f'    import imblearn\nexcept ImportError:\n    poldrix.environment("{WS}")\n'
                 f'mlflow = poldrix.mlflow("{EXP}", workspace="{WS}")'),
        ("code", "import pandas as pd\nfrom sklearn.model_selection import train_test_split\n"
                 "from imblearn.over_sampling import SMOTE\n\n"
                 'df = spark.read.format("delta").load("Tables/df_clean").toPandas()\n'
                 "df = pd.get_dummies(df, columns=['Geography', 'Gender'], dtype=int)\n"
                 "df.columns = [c.lower() for c in df.columns]\n"
                 "y = df['exited']; X = df.drop('exited', axis=1).astype('float64')\n"
                 "X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.20, random_state=42)\n"
                 "X_res, y_res = SMOTE(random_state=0).fit_resample(X_train, y_train)\n"
                 "print(y_train.value_counts().to_dict(), '->', y_res.value_counts().to_dict())"),
        ("code", "from sklearn.ensemble import RandomForestClassifier\nfrom lightgbm import LGBMClassifier\n"
                 "from sklearn.metrics import f1_score, accuracy_score\n\n"
                 "mlflow.autolog(exclusive=False, log_models=False)   # models logged explicitly below (MLflow 3)\nresults = {}\n"
                 "for name, model in [('rfc1_sm', RandomForestClassifier(max_depth=4, max_features=4, n_estimators=50, random_state=1)),\n"
                 "                    ('lgbm_sm', LGBMClassifier(learning_rate=0.07, max_delta_step=2, n_estimators=100,\n"
                 "                                               max_depth=10, eval_metric='logloss', objective='binary',\n"
                 "                                               random_state=42, verbose=-1))]:\n"
                 "    with mlflow.start_run(run_name=name) as run:\n"
                 "        model.fit(X_res, y_res)\n"
                 "        pred = model.predict(X_test)\n"
                 "        f1 = f1_score(y_test, pred)\n"
                 "        mlflow.log_metric('test_f1', f1)\n"
                 "        mlflow.log_metric('test_accuracy', accuracy_score(y_test, pred))\n"
                 "        info = mlflow.sklearn.log_model(model, name='model', input_example=X_test.head(3), serialization_format='cloudpickle')\n"
                 "        results[name] = (f1, info.model_uri)\n"
                 "print(results)"),
        ("code", "best = max(results, key=lambda k: results[k][0])\n"
                 f"mv = mlflow.register_model(results[best][1], '{MODEL}')\n"
                 "print('registered', best, 'as version', mv.version)\n"
                 "spark.createDataFrame(X_test.assign(exited=y_test.values)).write.mode('overwrite')"
                 ".format('delta').save('Tables/df_test')"),
    ],
    "4 - Score churn.ipynb": [
        ("md", "# Batch scoring\nFabric: PREDICT / MLFlowTransformer. Here: the registered model as a Spark UDF."),
        ("code", ATTACH + f'\nmlflow = poldrix.mlflow(workspace="{WS}")'),
        ("code", "from pyspark.sql import functions as F\n"
                 'df_test = spark.read.format("delta").load("Tables/df_test")\n'
                 f"predict = mlflow.pyfunc.spark_udf(spark, 'models:/{MODEL}/latest', result_type='double')\n"
                 "features = [c for c in df_test.columns if c != 'exited']\n"
                 "df_pred = df_test.withColumn('predictions', predict(F.struct(*[F.col(c).cast('double').alias(c) for c in features])).cast('int'))\n"
                 'df_pred.write.mode("overwrite").format("delta").save("Tables/df_pred_results")\n'
                 "df_pred.groupBy('exited', 'predictions').count().show()"),
    ],
}


def notebook(cells):
    def cell(kind, src):
        if kind == "md":
            return {"cell_type": "markdown", "metadata": {}, "source": src}
        return {"cell_type": "code", "metadata": {}, "source": src, "outputs": [], "execution_count": None}
    return {"nbformat": 4, "nbformat_minor": 5,
            "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}},
            "cells": [cell(k, s) for k, s in cells]}


def plain(h):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", h))).strip()


def main():
    t0 = time.time()
    c = Ctx(dev=True)
    c.lh = LH
    c.login(c.s, f"{STUDIO}/login", c.user)

    def find_ws():
        m = re.search(r'href="/w/([0-9a-f-]{36})"[^>]*>(?:(?!</a>).)*?' + re.escape(WS) + "<",
                      c.s.get(f"{STUDIO}/workspaces").text, re.S)
        return m.group(1) if m else None
    c.pid = find_ws()
    if not c.pid:
        c.s.post(f"{STUDIO}/workspaces", data={"name": WS})
        c.pid = find_ws()
    check(f"workspace {WS!r}", bool(c.pid))
    W = f"{STUDIO}/w/{c.pid}"
    if f"/lh/{LH}" not in c.s.get(W).text:
        c.s.post(f"{W}/lakehouses", data={"name": LH})
    c.s.post(f"{W}/pipelines/enable")
    r = c.s.post(f"{W}/environment", data={"text": "lightgbm>=4.5\nimbalanced-learn>=0.13\n"})
    check("Environment (lightgbm, imbalanced-learn)", r.ok and "lightgbm" in r.text, plain(r.text)[:300])
    if EXP not in c.s.get(W).text:
        r = c.s.post(f"{W}/ml/experiments", data={"name": EXP})
        check("ML experiment created", "/ml/experiments/" in r.url, plain(r.text)[:300])

    tok = c.studio_token(c.user)
    for name, cells in NOTEBOOKS.items():
        r = requests.put(f"{STUDIO}/api/v1/workspaces/{c.pid}/files/{requests.utils.quote(name)}",
                         headers=tok, data=json.dumps(notebook(cells), indent=1))
        check(f"notebook {name!r}", r.status_code in (200, 201, 204), r.text[:200])

    m = re.search(r'href="/w/[^"]+/pipelines/(\d+)">(?:(?!</a>).)*?Churn model<', c.s.get(W).text, re.S)
    if m:
        pl_id = m.group(1)
    else:
        form = [("name", "Churn model")]
        for name in NOTEBOOKS:
            form += [("kind", "notebook"), ("notebook", name), ("script", ""), ("lakehouse", LH),
                     ("source_url", ""), ("target", ""), ("mode", ""), ("sql", ""), ("connection", "")]
        r = c.s.post(f"{W}/pipelines", data=form + [("schedule", "")])
        m = re.search(r"/pipelines/(\d+)$", r.url)
        check("pipeline (4 notebooks)", bool(m), plain(r.text)[:300])
        pl_id = m.group(1)
    r = c.s.post(f"{W}/pipelines/{pl_id}/run")
    m = re.search(r"/runs/([0-9a-f-]{36})", r.url)
    check("pipeline run launched", bool(m), plain(r.text)[-400:])
    run = m.group(1)
    last, st, lines = "", "", []
    for _ in range(120):
        t = html.unescape(c.s.get(f"{W}/pipelines/{pl_id}/runs/{run}").text)
        st = (re.search(r'class="status (\w+)"', t) or [None, ""])[1]
        lines = re.findall(r"(?m)^(?:info|error|warning)\s+(.+)$", t)
        if lines and lines[-1] != last:
            last = lines[-1]
            print(f"   [{int(time.time() - t0)}s] {st}: {last[:150]}", flush=True)
        if st in ("success", "failure", "canceled"):
            break
        time.sleep(10)
    check(f"pipeline run {st}", st == "success", "\n".join(lines[-12:]))

    for tb in ("df_clean", "df_test", "df_pred_results"):
        n = c.count(f"dbo.{tb}")
        check(f"table dbo.{tb}: {n} rows", bool(n))
    acc = plain(c.sql("SELECT round(avg(CASE WHEN exited = predictions THEN 1.0 ELSE 0 END), 3) AS accuracy, "
                      "count(*) AS n FROM dbo.df_pred_results"))
    print("   scoring:", acc[:120])
    page = c.s.get(W).text
    check("experiment listed as an item", EXP in page)
    check("registered model listed as an item", MODEL in page)
    mm = re.search(r'href="(/w/[^"]+/ml/experiments/\d+)"', page)
    check("experiment page (MLflow embedded, workspace selected)", mm and all(x in c.s.get(STUDIO + mm.group(1)).text for x in ('/mlflow/#/experiments/', 'mlflow.activeWorkspace')))
    r = c.s.post(f"{STUDIO}/mlflow/api/2.0/mlflow/runs/search", json={"experiment_ids": [mm.group(1).rsplit("/", 1)[1]]})
    runs = r.json().get("runs", [])
    check(f"MLflow API via Studio session: {len(runs)} runs", r.ok and len(runs) >= 2, r.text[:200])
    for rn in runs:
        print("   run", rn["info"]["run_name"], {k["key"]: round(k["value"], 3) for k in rn["data"].get("metrics", [])
                                                 if k["key"] in ("test_f1", "test_accuracy")})

    title = "Bank churn predictions"
    rows, err = c.superset_query(c.s, c.user, "SELECT 1 AS ok")
    check("Superset authorized", rows is not None, str(err))
    if title not in c.s.get(W).text:
        r = c.s.post(f"{W}/lh/{LH}/visualize", params={"schema": "dbo", "table": "df_pred_results"}, headers={"Origin": STUDIO})
        ds = int(re.search(r"datasource_id(?:=|%3D)(\d+)", r.text).group(1))
        dash = int(re.search(r"/report/(\d+)", c.s.post(f"{W}/reports", data={"title": title}).url).group(1))

        def metric(col, label, agg="SUM"):
            return {"expressionType": "SIMPLE", "column": {"column_name": col}, "aggregate": agg, "label": label}
        for name, viz, params in [
            ("Predicted churners", "big_number_total", {"metric": metric("predictions", "Predicted churn")}),
            ("Churn by age", "echarts_timeseries_bar",
             {"x_axis": "age", "metrics": [metric("exited", "Actual"), metric("predictions", "Predicted")],
              "row_limit": 100}),
            ("Products vs churn", "echarts_timeseries_bar",
             {"x_axis": "numofproducts", "metrics": [metric("exited", "Actual"), metric("predictions", "Predicted")]}),
        ]:
            r = c.superset_api("POST", "/api/v1/chart/", json={
                "slice_name": name, "viz_type": viz, "datasource_id": ds, "datasource_type": "table",
                "dashboards": [dash], "params": json.dumps({"viz_type": viz, **params})})
            check(f"chart {name!r}", r.status_code == 201, r.text[:300])
    check("report listed", title in c.s.get(W).text)
    print(f"\nDone in {int(time.time() - t0)}s: {W}")


if __name__ == "__main__":
    main()
