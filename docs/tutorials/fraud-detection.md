# Fraud detection (Data Science)

Fabric tutorial: <https://learn.microsoft.com/fabric/data-science/fraud-detection>
Guided tour: **Tours → Fraud detection** (a workspace of your own, lakehouse `frauddetection_<suffix>`).

> Adapted from Microsoft's tutorial <https://learn.microsoft.com/fabric/data-science/fraud-detection>: Microsoft Learn text © Microsoft, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); code from it and from [microsoft/fabric-samples](https://github.com/microsoft/fabric-samples) © Microsoft Corporation, MIT License. Changed for Poldrix.

**You build:** an Environment (LightGBM, imbalanced-learn), one notebook with Fabric's code: it
downloads 284,807 credit card transactions (September 2013, 492 frauds, 150 MB) into the
lakehouse's Files, explores them, trains LightGBM on the raw and on SMOTE-balanced data in two
MLflow runs, logs AUROC/AUPRC, feature importance and confusion matrices, registers both models
as `aisample-fraud-lightgbm` (versions 1 and 2) and scores the test set with the SMOTE
model it just registered (PREDICT). The tour adds a weekly schedule, an alert on large transactions the model flags and a
report.

**Agent prompt:**

> Replicate Microsoft Fabric's fraud detection tutorial (Data Science) on Poldrix in a new workspace
> "Fraud detection tutorial" with lakehouse "frauddetection": an Environment with lightgbm and
> imbalanced-learn, then one notebook with the tutorial's code (attach the lakehouse and
> poldrix.mlflow in the first cell; download creditcard.csv through the lakehouse's Files), run it,
> compare the two MLflow runs, and build a report on the predictions saved as a table.

## Steps

| # | Fabric | In Studio |
|---|---|---|
| 1 | Workspace, lakehouse attached to the notebook | **+ New item → Lakehouse** |
| 2 | `%pip install imblearn` | **+ New item → Environment** → *The workspace's own* → **Edit**: `lightgbm>=4.5`, `imbalanced-learn>=0.13` |
| 3 | Open the *AIsample - Fraud Detection* notebook | **+ New item → Notebook** (the tour writes it) |
| 4 | Steps 2–5: load, EDA, train (raw + SMOTE), evaluate, register | the notebook page's **Run as a job** (all the data, about 5 minutes) |
| 5 | Experiment → compare runs | the experiment item opens MLflow inside Studio |
| 6 | Step 6: PREDICT, save to the lakehouse | the notebook's last cells |
| 7 | (schedule) | notebook page → **Schedule…** |
| 8 | (Activator) | **+ New item → Alert** on `dbo.fraud_predictions` |
| 9 | (Power BI) | **+ New item → Report**, **+ Add chart** ×3 |

## Notes

What differs from Fabric's notebook (everything else is its code, cell for cell):

```python
import poldrix
spark = poldrix.lakehouse("frauddetection").spark()     # Fabric: the attached default lakehouse
mlflow = poldrix.mlflow(workspace="Fraud detection tutorial")   # Fabric: MLflow is built in
```

- The download writes through the lakehouse's Files (`lh.fs.open(lh.files_root + …)`) instead of
  Fabric's `/lakehouse/default` mount; Spark then reads `Files/fraud-detection/raw/creditcard.csv`
  as in Fabric.
- `%pip install imblearn` is replaced by the workspace Environment (the first cell installs it when you run the notebook yourself).
- Scoring uses the version the run registered (`smote_version.version`; Fabric: a fixed 2), so a scheduled run scores with its own model.
- `synapse.ml.train.ComputeModelStatistics` and `synapse.ml.predict.MLFlowTransformer` are
  poldrix's own small stand-ins for SynapseML, written on PySpark and MLflow; `display(df)` prints
  the DataFrame.
- MLflow 3 details (how LightGBM models are saved and registered) are handled by the notebook image
  and `poldrix.mlflow()`: both registered versions are real models.
- `write.format("delta").save("Files/…/batch_predictions")` writes Parquet (no Delta here). One
  cell is added so the report has a table: `save("Tables/fraud_predictions")` → `dbo.fraud_predictions`.
- The run needs about 3 GB of memory (the whole dataset in pandas, and SMOTE doubles the training
  set). **Run as a job** gives it 3.5 GB. Your own notebook
  server has 2 GB on a 16 GB installation: too little, also for a sample (measured: Spark is stopped partway).
  With `NOTEBOOK_MEM_LIMIT=4G` or more, `IS_SAMPLE = True` under "Step 2: Load the data" runs 50,000 rows
  cell by cell (about 85 frauds: enough for SMOTE; Fabric's 5,000 has too few).

## Check it

- `records read: 284807`; classes 99.83 % / 0.17 %; SMOTE: 241,660 + 241,660 training rows.
- AUROC / AUPRC vary with the random split: raw about 0.69–0.87 / 0.12–0.32, SMOTE about
  0.88–0.96 / 0.55–0.66. SMOTE is better on both, as the tutorial says (it gives no numbers).
- `aisample-fraud-lightgbm` versions 1 and 2; `dbo.fraud_predictions` 42,722 rows (the 15 % test split).

## Differences from Fabric

- No SynapseML: two small stand-ins cover the classes the notebook uses.
- No Delta: Delta writes to Files become Parquet; to `Tables/` they become Iceberg tables.
- Libraries come from the workspace Environment, not `%pip install` in the notebook.
- The schedule, alert and report are the tour's additions; Fabric's tutorial ends at PREDICT.

## Every step over MCP

The exact tool calls for every step, as the tour's **Show the MCP calls** shows them:
[mcp/fraud-detection.md](mcp/fraud-detection.md).
