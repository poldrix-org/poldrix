"""Fabric's fraud detection tutorial (Data Science), as notebook cells for Poldrix.

https://learn.microsoft.com/fabric/data-science/fraud-detection — the code is Fabric's, unchanged,
except: the first cell attaches the lakehouse and MLflow (built in on Fabric), the libraries come
from the workspace Environment (Fabric: %pip install imblearn), and the download writes through
the lakehouse's Files (Fabric: the /lakehouse/default mount). The sample is 50,000 rows (Fabric's
5,000 has 3 frauds, too few for SMOTE), and scoring uses the version the run registered (Fabric: 2, also
in later runs). One cell is added at the end: the predictions as a table too, for the report. Pure data: no imports from the app.
"""
DATA_URL = "https://synapseaisolutionsa.z13.web.core.windows.net/data/Credit_Card_Fraud_Detection/creditcard.csv"
EXPERIMENT = "aisample-fraud"
MODEL = f"{EXPERIMENT}-lightgbm"
REQUIREMENTS = "lightgbm>=4.5\nimbalanced-learn>=0.13\n"
NOTEBOOK = "Fraud detection.ipynb"


def cells(lh: str, ws: str) -> list[tuple[str, str]]:
    """(kind, source) pairs: kind is md or code."""
    return [
        ("md", "# Fraud detection\nFabric's *Create, evaluate, and score a fraud detection model* tutorial: "
               "credit card transactions from September 2013 (284,807 rows, 492 frauds), LightGBM on the raw "
               "and on SMOTE-balanced data, tracked in MLflow, registered, then used for batch scoring."),
        ("code", f'import poldrix\nspark = poldrix.lakehouse("{lh}").spark()   # Fabric: the attached default lakehouse\n'
                 "# Fabric: %pip install imblearn  ->  here the workspace Environment has lightgbm + imbalanced-learn: a pipeline\n"
                 "# run installs it by itself, a notebook you run yourself does it here\n"
                 f"try:\n    import imblearn\nexcept ImportError:\n    poldrix.environment({ws!r})\n"
                 f'mlflow = poldrix.mlflow(workspace="{ws}")         # Fabric: MLflow is built in'),
        ("md", "## Step 2: Load the data"),
        ("code", 'IS_CUSTOM_DATA = False  # If True, the dataset has to be uploaded manually\n\n'
                 'TARGET_COL = "Class"  # Target column name\n'
                 'IS_SAMPLE = False  # If True, use only <SAMPLE_ROWS> rows of data for training; otherwise, use all data\n'
                 'SAMPLE_ROWS = 50000  # If IS_SAMPLE is True, use only this number of rows (Fabric: 5000, with too few frauds for SMOTE)\n\n'
                 'DATA_FOLDER = "Files/fraud-detection/"  # Folder with data files\n'
                 'DATA_FILE = "creditcard.csv"  # Data file name\n\n'
                 'EXPERIMENT_NAME = "aisample-fraud"  # MLflow experiment name'),
        ("code", "if not IS_CUSTOM_DATA:\n"
                 "    # Download data files into the lakehouse if they're not already there\n"
                 "    # (Fabric writes to the /lakehouse/default mount; here: the lakehouse's Files through Poldrix)\n"
                 "    import requests\n    from requests.adapters import HTTPAdapter, Retry\n\n"
                 f'    lh = poldrix.lakehouse("{lh}")\n'
                 '    remote_url = "https://synapseaisolutionsa.z13.web.core.windows.net/data/Credit_Card_Fraud_Detection"\n'
                 '    fname = "creditcard.csv"\n'
                 '    download_path = lh.files_root + DATA_FOLDER.removeprefix("Files/") + "raw"\n\n'
                 '    if not lh.fs.exists(f"{download_path}/{fname}"):\n'
                 '        web = requests.Session()             # tries again when the internet is away for a moment\n'
                 '        web.mount("https://", HTTPAdapter(max_retries=Retry(total=5, backoff_factor=2)))\n'
                 '        r = web.get(f"{remote_url}/{fname}", timeout=600)\n'
                 '        r.raise_for_status()\n'
                 '        with lh.fs.open(f"{download_path}/{fname}", "wb") as f:\n'
                 '            f.write(r.content)\n'
                 '    print("Downloaded demo data files into lakehouse.")'),
        ("code", "# Set up MLflow for experiment tracking\nimport mlflow\n\n"
                 "mlflow.set_experiment(EXPERIMENT_NAME)\nmlflow.autolog(disable=True)  # Disable MLflow autologging"),
        ("code", 'df = (\n    spark.read.format("csv")\n    .option("header", "true")\n    .option("inferSchema", True)\n'
                 '    .load(f"{DATA_FOLDER}/raw/{DATA_FILE}")\n    .cache()\n)'),
        ("md", "## Step 3: Exploratory data analysis"),
        ("code", "display(df)"),
        ("code", '# Print dataset basic information\nprint("records read: " + str(df.count()))\n'
                 'print("Schema: ")\ndf.printSchema()'),
        ("code", "import pyspark.sql.functions as F\n\ndf_columns = df.columns\ndf_columns.remove(TARGET_COL)\n\n"
                 "# Ensure that TARGET_COL is the last column\n"
                 "df = df.select(df_columns + [TARGET_COL]).withColumn(TARGET_COL, F.col(TARGET_COL).cast(\"int\"))\n\n"
                 "if IS_SAMPLE:\n    df = df.limit(SAMPLE_ROWS)"),
        ("code", "df_pd = df.toPandas()"),
        ("code", "# The distribution of classes in the dataset\n"
                 "print('No Frauds', round(df_pd['Class'].value_counts()[0]/len(df_pd) * 100,2), '% of the dataset')\n"
                 "print('Frauds', round(df_pd['Class'].value_counts()[1]/len(df_pd) * 100,2), '% of the dataset')"),
        ("code", "import seaborn as sns\nimport matplotlib.pyplot as plt\n\n"
                 'colors = ["#0101DF", "#DF0101"]\n'
                 "sns.countplot(x='Class', data=df_pd, palette=colors) \n"
                 "plt.title('Class Distributions \\n (0: No Fraud || 1: Fraud)', fontsize=10)"),
        ("code", "fig, (ax1, ax2) = plt.subplots(ncols=2, figsize=(12,5))\n"
                 's = sns.boxplot(ax = ax1, x="Class", y="Amount", hue="Class",data=df_pd, palette="PRGn", showfliers=True) # Remove outliers from the plot\n'
                 's = sns.boxplot(ax = ax2, x="Class", y="Amount", hue="Class",data=df_pd, palette="PRGn", showfliers=False) # Keep outliers from the plot\n'
                 "plt.show()"),
        ("md", "## Step 4: Train and evaluate the models"),
        ("code", "# Split the dataset into training and testing sets\nfrom sklearn.model_selection import train_test_split\n\n"
                 "train, test = train_test_split(df_pd, test_size=0.15)\n"
                 "feature_cols = [c for c in df_pd.columns.tolist() if c not in [TARGET_COL]]"),
        ("code", "# Apply SMOTE to the training data\nimport pandas as pd\nfrom collections import Counter\n"
                 "from imblearn.over_sampling import SMOTE\n\nX = train[feature_cols]\ny = train[TARGET_COL]\n"
                 'print("Original dataset shape %s" % Counter(y))\n\nsm = SMOTE(random_state=42)\n'
                 "X_res, y_res = sm.fit_resample(X, y)\n"
                 'print("Resampled dataset shape %s" % Counter(y_res))\n\n'
                 "new_train = pd.concat([X_res, y_res], axis=1)"),
        ("code", "mlflow.autolog(exclusive=False)"),
        ("code", "import lightgbm as lgb\n\n"
                 'model = lgb.LGBMClassifier(objective="binary") # Imbalanced dataset\n'
                 'smote_model = lgb.LGBMClassifier(objective="binary") # Balanced dataset'),
        ("code", "# Train LightGBM for both imbalanced and balanced datasets and define the evaluation metrics\n"
                 'print("Start training with imbalanced data:\\n")\n'
                 'with mlflow.start_run(run_name="raw_data") as raw_run:\n'
                 "    model = model.fit(\n        train[feature_cols],\n        train[TARGET_COL],\n"
                 "        eval_set=[(test[feature_cols], test[TARGET_COL])],\n        eval_metric=\"auc\",\n"
                 "        callbacks=[\n            lgb.log_evaluation(10),\n        ],\n    )\n\n"
                 'print(f"\\n\\nStart training with balanced data:\\n")\n'
                 'with mlflow.start_run(run_name="smote_data") as smote_run:\n'
                 "    smote_model = smote_model.fit(\n        new_train[feature_cols],\n        new_train[TARGET_COL],\n"
                 "        eval_set=[(test[feature_cols], test[TARGET_COL])],\n        eval_metric=\"auc\",\n"
                 "        callbacks=[\n            lgb.log_evaluation(10),\n        ],\n    )"),
        ("code", "with mlflow.start_run(run_id=raw_run.info.run_id):\n    importance = lgb.plot_importance(\n"
                 '        model, title="Feature importance for imbalanced data"\n    )\n'
                 '    importance.figure.savefig("feauture_importance.png")\n'
                 '    mlflow.log_figure(importance.figure, "feature_importance.png")'),
        ("code", "with mlflow.start_run(run_id=smote_run.info.run_id):\n    smote_importance = lgb.plot_importance(\n"
                 '        smote_model, title="Feature importance for balanced (via SMOTE) data"\n    )\n'
                 '    smote_importance.figure.savefig("feauture_importance_smote.png")\n'
                 '    mlflow.log_figure(smote_importance.figure, "feauture_importance_smote.png")'),
        ("code", "from pyspark.sql.functions import col\nfrom pyspark.sql.types import IntegerType, DoubleType\n\n"
                 "def prediction_to_spark(model, test):\n"
                 "    predictions = model.predict(test[feature_cols], num_iteration=model.best_iteration_)\n"
                 "    predictions = tuple(zip(test[TARGET_COL].tolist(), predictions.tolist()))\n"
                 '    dataColumns = [TARGET_COL, "prediction"]\n    predictions = (\n'
                 "        spark.createDataFrame(data=predictions, schema=dataColumns)\n"
                 "        .withColumn(TARGET_COL, col(TARGET_COL).cast(IntegerType()))\n"
                 '        .withColumn("prediction", col("prediction").cast(DoubleType()))\n    )\n\n    return predictions'),
        ("code", "predictions = prediction_to_spark(model, test)\nsmote_predictions = prediction_to_spark(smote_model, test)\n"
                 "predictions.limit(10).toPandas()"),
        ("code", "from synapse.ml.train import ComputeModelStatistics\n\nmetrics = ComputeModelStatistics(\n"
                 '    evaluationMetric="classification", labelCol=TARGET_COL, scoredLabelsCol="prediction"\n'
                 ").transform(predictions)\n\nsmote_metrics = ComputeModelStatistics(\n"
                 '    evaluationMetric="classification", labelCol=TARGET_COL, scoredLabelsCol="prediction"\n'
                 ").transform(smote_predictions)\ndisplay(metrics)"),
        ("code", "# Collect confusion matrix values\n"
                 'cm = metrics.select("confusion_matrix").collect()[0][0].toArray()\n'
                 'smote_cm = smote_metrics.select("confusion_matrix").collect()[0][0].toArray()\nprint(cm)'),
        ("code", "# Plot the confusion matrix\nimport seaborn as sns\n\ndef plot(cm):\n    \"\"\"\n    Plot the confusion matrix.\n    \"\"\"\n"
                 '    sns.set(rc={"figure.figsize": (5, 3.5)})\n    ax = sns.heatmap(cm, annot=True, fmt=".20g")\n'
                 '    ax.set_title("Confusion Matrix")\n    ax.set_xlabel("Predicted label")\n    ax.set_ylabel("True label")\n'
                 "    return ax\n\nwith mlflow.start_run(run_id=smote_run.info.run_id):\n    ax = plot(smote_cm)\n"
                 '    mlflow.log_figure(ax.figure, "ConfusionMatrix.png")'),
        ("code", 'with mlflow.start_run(run_id=raw_run.info.run_id):\n    ax = plot(cm)\n    mlflow.log_figure(ax.figure, "ConfusionMatrix.png")'),
        ("code", "from pyspark.ml.evaluation import BinaryClassificationEvaluator\n\ndef evaluate(predictions):\n"
                 '    """\n    Evaluate the model by computing AUROC and AUPRC with the predictions.\n    """\n\n'
                 "    # Initialize the binary evaluator\n"
                 '    evaluator = BinaryClassificationEvaluator(rawPredictionCol="prediction", labelCol=TARGET_COL)\n\n'
                 "    _evaluator = lambda metric: evaluator.setMetricName(metric).evaluate(predictions)\n\n"
                 "    # Calculate AUROC, baseline 0.5\n    auroc = _evaluator(\"areaUnderROC\")\n"
                 '    print(f"The AUROC is: {auroc:.4f}")\n\n'
                 "    # Calculate AUPRC, baseline positive rate (0.172% in the data)\n    auprc = _evaluator(\"areaUnderPR\")\n"
                 '    print(f"The AUPRC is: {auprc:.4f}")\n\n    return auroc, auprc    '),
        ("code", "with mlflow.start_run(run_id=raw_run.info.run_id):\n    auroc, auprc = evaluate(predictions)\n"
                 '    mlflow.log_metrics({"AUPRC": auprc, "AUROC": auroc})\n'
                 '    mlflow.log_params({"Data_Enhancement": "None", "DATA_FILE": DATA_FILE})'),
        ("code", "with mlflow.start_run(run_id=smote_run.info.run_id):\n    auroc, auprc = evaluate(smote_predictions)\n"
                 '    mlflow.log_metrics({"AUPRC": auprc, "AUROC": auroc})\n'
                 '    mlflow.log_params({"Data_Enhancement": "SMOTE", "DATA_FILE": DATA_FILE})'),
        ("md", "## Step 5: Register the models"),
        ("code", "# Register the model\nregistered_model_name = f\"{EXPERIMENT_NAME}-lightgbm\"\n\n"
                 'raw_model_uri = "runs:/{}/model".format(raw_run.info.run_id)\n'
                 "mlflow.register_model(raw_model_uri, registered_model_name)\n\n"
                 'smote_model_uri = "runs:/{}/model".format(smote_run.info.run_id)\n'
                 "smote_version = mlflow.register_model(smote_model_uri, registered_model_name)"),
        ("md", "## Step 6: Save the prediction results (batch scoring with PREDICT)"),
        ("code", "from synapse.ml.predict import MLFlowTransformer\n\n"
                 'spark.conf.set("spark.synapse.ml.predict.enabled", "true")\n\nmodel = MLFlowTransformer(\n'
                 "    inputCols=feature_cols,\n    outputCol=\"prediction\",\n"
                 '    modelName=f"{EXPERIMENT_NAME}-lightgbm",\n    modelVersion=smote_version.version,  # Fabric: 2; a scheduled run scores with the model it just trained\n)\n\n'
                 "test_spark = spark.createDataFrame(data=test, schema=test.columns.to_list())\n\n"
                 "batch_predictions = model.transform(test_spark)"),
        ("code", "# Save the predictions to the lakehouse\n"
                 'batch_predictions.write.format("delta").mode("overwrite").save(f"{DATA_FOLDER}/predictions/batch_predictions")'),
        ("md", "## Added for the report\nThe same predictions as a table (Fabric would point Power BI at the Delta folder)."),
        ("code", 'batch_predictions.write.format("delta").mode("overwrite").save("Tables/fraud_predictions")\n'
                 'spark.sql("SELECT Class, prediction, count(*) AS n FROM dbo.fraud_predictions GROUP BY 1, 2 ORDER BY 1, 2").show()'),
    ]
