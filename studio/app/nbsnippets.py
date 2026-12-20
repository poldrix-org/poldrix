"""Code snippets for the notebook shell's Snippets menu: Fabric notebook idioms as they run here
(`spark`, `lh`, %%sql and notebookutils are predefined in every kernel). {lh} is the notebook's
default lakehouse."""

SNIPPETS = [
    ("Read data", [
        ("CSV from Files", 'df = spark.read.option("header", True).option("inferSchema", True).csv("Files/raw/data.csv")\ndf.limit(100).toPandas()'),
        ("Parquet folder from Files", 'df = spark.read.parquet("Files/raw/")\ndf.printSchema()'),
        ("A table (PySpark)", 'df = spark.read.table("{lh}.dbo.my_table")\ndf.limit(100).toPandas()'),
        ("A table as pandas (no Spark)", 'pdf = lh.table("dbo.my_table").scan(limit=10_000).to_pandas()\npdf.head()'),
        ("SQL endpoint (Trino) to pandas", 'lh.sql("SELECT * FROM dbo.my_table LIMIT 100")'),
    ]),
    ("Write data", [
        ("Save a DataFrame as a table", 'df.write.mode("overwrite").format("delta").saveAsTable("dbo.my_table")'),
        ("Append to a table", 'df.write.mode("append").format("delta").saveAsTable("dbo.my_table")'),
        ("Upsert (MERGE)", '%%sql\nMERGE INTO dbo.target t\nUSING dbo.updates u ON t.id = u.id\nWHEN MATCHED THEN UPDATE SET *\nWHEN NOT MATCHED THEN INSERT *'),
        ("Write a file to Files", 'notebookutils.fs.put("Files/out/notes.txt", "hello", overwrite=True)'),
    ]),
    ("Copy in from outside", [          # (decision 0004: outside Delta / Iceberg tables come in as copies; the SQL endpoint doesn't reach out)
        ("A Delta table from a bucket (deltalake)", '%pip install --quiet deltalake\n'
         'import deltalake, pyarrow as pa\n'
         'src = deltalake.DeltaTable("s3://their-bucket/path/to/table", storage_options={\n'
         '    "AWS_REGION": "eu-west-1", "AWS_ACCESS_KEY_ID": "...", "AWS_SECRET_ACCESS_KEY": "..."})   # (public data: {"AWS_SKIP_SIGNATURE": "true"})\n'
         'first = True\n'
         'for batch in src.to_pyarrow_dataset().to_batches(batch_size=200_000):      # (in batches: a big table doesn\'t need the memory)\n'
         '    df = spark.createDataFrame(pa.Table.from_batches([batch]).to_pandas())\n'
         '    df.write.mode("overwrite" if first else "append").format("delta").saveAsTable("dbo.copied_table")\n'
         '    first = False\n'
         'print("copied", src.version(), "rows:", spark.table("dbo.copied_table").count())'),
        ("A table from an Iceberg REST catalog (PyIceberg)", 'from pyiceberg.catalog import load_catalog\n'
         'outside = load_catalog("outside", type="rest", uri="https://their-catalog.example.com/api/catalog",\n'
         '                       warehouse="their_warehouse", credential="client_id:client_secret")   # (or token="...")\n'
         'src = outside.load_table("their_schema.their_table")\n'
         'data = src.scan().to_arrow()                       # (filters: src.scan(row_filter="day >= \'2026-01-01\'"))\n'
         'spark.createDataFrame(data.to_pandas()).write.mode("overwrite").format("delta").saveAsTable("dbo.copied_table")\n'
         'print("copied snapshot", src.current_snapshot().snapshot_id if src.current_snapshot() else None)'),
    ]),
    ("SQL", [
        ("Spark SQL cell", '%%sql\nSELECT * FROM dbo.my_table LIMIT 100'),
        ("Materialized lake view", '%%sql\nCREATE MATERIALIZED LAKE VIEW IF NOT EXISTS dbo.daily_sales AS\nSELECT order_date, sum(amount) AS amount\nFROM dbo.sales GROUP BY order_date'),
        ("Time travel (an earlier version)", 'lh.sql("SELECT * FROM dbo.my_table FOR TIMESTAMP AS OF current_timestamp - INTERVAL \'1\' HOUR LIMIT 100")'),
    ]),
    ("Notebooks and runs", [
        ("Parameters cell (then mark it: Parameters cell)", 'run_date = "2026-01-01"\nlimit = 100'),
        ("Run another notebook", 'value = notebookutils.notebook.run("Other notebook", 600, {"run_date": run_date})\nvalue'),
        ("Run another notebook's cells here", '%run Other notebook'),
        ("End with a value", 'notebookutils.notebook.exit("done")'),
        ("Where am I", 'notebookutils.runtime.context'),
    ]),
    ("Files", [
        ("List Files", '[f.name for f in notebookutils.fs.ls("Files/")]'),
        ("Copy between lakehouses", 'notebookutils.fs.cp("Files/raw/a.csv", "other_lakehouse/Files/raw/a.csv")'),
        ("Open a file with pandas", 'import pandas as pd\npdf = pd.read_csv(lh.fs.open(lh.file_key("raw/data.csv")))\npdf.head()'),
    ]),
    ("AI functions", [
        ("Summarize, classify (pandas)", 'pdf["summary"] = pdf["text"].ai.summarize()\npdf["kind"] = pdf["text"].ai.classify("question", "complaint", "praise")\npdf["feeling"] = pdf["text"].ai.analyze_sentiment()'),
        ("Extract fields, translate (pandas)", 'pdf[["city", "product"]] = pdf["text"].ai.extract("city", "product")\npdf["nl"] = pdf["text"].ai.translate("Dutch")'),
        ("Classify a column (Spark)", 'df = df.ai.classify(labels=["question", "complaint", "praise"], input_col="text", output_col="kind")'),
        ("Your own instruction per text", 'pdf["reply"] = pdf["text"].ai.generate_response("Write a friendly one-sentence reply.")'),
    ]),
    ("Machine learning", [
        ("Track a run with MLflow", 'import poldrix\nmlflow = poldrix.mlflow("my-experiment")\nwith mlflow.start_run():\n    mlflow.log_param("alpha", 0.5)\n    mlflow.log_metric("rmse", 0.78)'),
        ("Autolog scikit-learn", 'import poldrix\nmlflow = poldrix.mlflow("my-experiment")\nmlflow.autolog()'),
    ]),
]


def for_lakehouse(lh: str | None) -> list:
    name = lh or "my_lakehouse"
    return [(group, [(title, code.replace("{lh}", name)) for title, code in items]) for group, items in SNIPPETS]
