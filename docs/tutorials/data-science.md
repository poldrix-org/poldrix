# Data Science (bank customer churn)

Fabric tutorial: <https://learn.microsoft.com/fabric/data-science/customer-churn>
Guided tour: **Tours → Data science: customer churn** (a workspace of your own, lakehouse `churnlakehouse_<suffix>`).

> Adapted from Microsoft's tutorial <https://learn.microsoft.com/fabric/data-science/customer-churn>: Microsoft Learn text © Microsoft, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); code from it and from [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples) © Microsoft Corporation, MIT License. Changed for Poldrix.

**You build:** an Environment (LightGBM, imbalanced-learn), an ML experiment, four notebooks
(ingest, clean, train, score) run as one pipeline, MLflow runs with metrics, a registered model,
batch predictions in a lakehouse table, and a report on them.

**Agent prompt:**

> Replicate Microsoft Fabric's Data Science tutorial (bank customer churn) on Poldrix in a new
> workspace "Data Science tutorial" with lakehouse "churnlakehouse": environment with lightgbm and
> imbalanced-learn, an experiment "bank-churn-experiment", notebooks to ingest, clean, train
> (RandomForest + LightGBM on SMOTE data, tracked in MLflow, register the best as "churn-model") and
> score, a pipeline running them, and a report on the predictions. Use
> https://huggingface.co/joyjitroy/Bank_Churn_Prediction/resolve/main/Churn.csv as the data.

## Steps

| # | Fabric | In Studio |
|---|---|---|
| 1 | Workspace + lakehouse | New workspace · **+ New item → Lakehouse** |
| 2 | Environment with libraries | **+ New item → Environment** → *The workspace's own* → **Edit**: `lightgbm>=4.5`, `imbalanced-learn>=0.13` |
| 3 | ML experiment | **+ New item → ML experiment** `bank-churn-experiment` |
| 4 | Notebook 1: ingest to `Files/churn/raw` | **+ New item → Notebook** |
| 5 | Notebook 2: explore + clean → `Tables/df_clean` | same |
| 6 | Notebook 3: SMOTE, RF + LightGBM, MLflow autolog, register model | same |
| 7 | Notebook 4: batch scoring (PREDICT) → `Tables/df_pred_results` | same |
| 8 | Run them in order | **+ New item → Pipeline**: **+ Add step → Notebook** ×4 → **Create pipeline** → **Run now** (about 90 seconds) |
| 9 | Look at runs and the model | the experiment and model items open MLflow inside Studio |
| 10 | Power BI report | **+ New item → Report**, **+ Add chart** ×3 on `dbo.df_pred_results` |

## Notes

The data: the tutorial's original download is no longer public. The same 10,000-row file (14
columns) comes from a public copy on Hugging Face,
`https://huggingface.co/joyjitroy/Bank_Churn_Prediction/resolve/main/Churn.csv`. That repository is
marked MIT-licensed and doesn't name where the data comes from.

Notebook specifics (the rest is the tutorial's code):

```python
import poldrix
spark = poldrix.lakehouse("churnlakehouse").spark()
mlflow = poldrix.mlflow("bank-churn-experiment", workspace="Data Science tutorial")   # tracking as you
```

- Ingest writes the CSV with `lh = poldrix.lakehouse("churnlakehouse")` and
  `lh.fs.open(lh.files_root + "churn/raw/churn.csv", "wb")` (Fabric: `/lakehouse/default/Files`).
- Train casts the features to `float64` (MLflow model signatures), calls
  `mlflow.sklearn.log_model(model, name="model", input_example=…, serialization_format="cloudpickle")`
  explicitly (MLflow 3), and `mlflow.register_model(uri, "churn-model")`.
- Score: `predict = mlflow.pyfunc.spark_udf(spark, "models:/churn-model/latest", result_type="double")`,
  features cast to double (Fabric: `MLFlowTransformer` / `PREDICT`).

## Check it

- `dbo.df_clean` 10,000 rows · `dbo.df_test` 2,000 · `dbo.df_pred_results` 2,000.
- Accuracy of the predictions ≈ 0.85–0.90 (`avg(CASE WHEN exited = predictions THEN 1.0 ELSE 0 END)`).
- The experiment's runs: `rfc1_sm` (F1 ≈ 0.55) and `lgbm_sm` (F1 ≈ 0.60), in line with the tutorial.

## Differences from Fabric

- MLflow 3 (explicit `log_model`; `cloudpickle` because skops rejects LightGBM's types).
- Scoring is `mlflow.pyfunc.spark_udf`, not `PREDICT`.
- Each workspace has its own MLflow workspace: experiment and model names are per workspace, and
  only its members can see or change them (viewers read only).

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/data-science.md](mcp/data-science.md).
