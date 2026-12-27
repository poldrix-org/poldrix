"""AutoML from a table (Fabric: AutoML with FLAML): a table's Train a model writes a notebook that reads the table,
lets FLAML try models within a time budget, logs the best one to the workspace's MLflow (an experiment of its own) and
registers it as a model, ready for the table's Score (scoring.py) or a scoring notebook. The person runs it, changes
it, or gives it a schedule."""
import json
import re

from . import lakefiles
from .services import ApiError

TASKS = {"auto": "Let it decide from the column", "classification": "Sort into groups (classification)", "regression": "Predict a number (regression)"}
BUDGETS = {60: "1 minute", 300: "5 minutes", 900: "15 minutes", 1800: "30 minutes", 3600: "1 hour"}
MAX_ROWS = 500_000
COL = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
MODEL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 _.\-]{0,99}$")
NUMERIC = ("int", "bigint", "smallint", "tinyint", "double", "float", "real", "decimal")


def guess_task(type_: str, distinct: int | None = None) -> str:
    """Numbers predict a number, unless they're a handful of codes; anything else sorts into groups."""
    t = (type_ or "").lower()
    if t.startswith(("boolean", "varchar", "char", "string")):
        return "classification"
    if t.startswith(NUMERIC):
        return "classification" if distinct is not None and distinct <= 10 else "regression"
    return "classification"


AN_ID = "An id teaches a model nothing"


def left_out(name: str, type_: str) -> str:
    """Why a column isn't ticked to learn from when the form opens ("" when it is): ids, what the models can't read, and names
    the notebook can't use."""
    t = (type_ or "").lower()
    if t.startswith("uuid") or re.search(r"(^|_)(id|uuid|guid)$", name, re.I) or re.search(r"[a-z]I[Dd]$", name):
        return AN_ID
    if t.startswith(("array", "row", "map", "varbinary", "json", "time(", "time ")) or t == "time":
        return "The models can't read this type"
    return "" if COL.match(name) else "Its name has spaces or other signs: rename it first"


def clean(catalog: str, source: str, target: str, task: str, budget, features, model: str, columns: list[str]) -> dict:
    p = source.strip().lower().split(".")
    if len(p) != 2 or not all(lakefiles.IDENT.match(y) for y in p):
        raise ApiError("Table: <schema>.<table>.")
    have = {c.lower(): c for c in columns}
    target = (target or "").strip()
    if target.lower() not in have:
        raise ApiError("Choose the column to predict.")
    if task not in TASKS:
        raise ApiError("Let it decide, sort into groups, or predict a number.")
    try:
        budget = int(budget)
    except (TypeError, ValueError):
        budget = 0
    if budget not in BUDGETS:
        raise ApiError("How long it may try: 1 minute to 1 hour.")
    feats = [f.strip() for f in (features.split(",") if isinstance(features, str) else features or []) if f.strip()]
    if any(f.lower() not in have for f in feats):
        raise ApiError(f"The table has no column {next(f for f in feats if f.lower() not in have)!r}.")
    feats = [have[f.lower()] for f in feats if f.lower() != target.lower()]
    if any(not COL.match(c) for c in [target, *feats]):
        raise ApiError("Column names with spaces or other signs: rename them first (or list the ones to use).")
    model = (model or "").strip() or f"{p[1]}-{target.lower()}"
    if not MODEL.match(model):
        raise ApiError("The model's name: letters, digits, spaces, _ . and -.")
    return {"catalog": catalog, "source": ".".join(p), "target": have[target.lower()], "task": task, "budget": budget,
            "features": feats, "model": model}


def cells(workspace: str, d: dict) -> list[dict]:
    feats = json.dumps(d["features"]) if d["features"] else "None          # None: every other column"
    task = d["task"]
    return [
        {"type": "md", "source": f"# Train a model on {d['source']}\n"
                                 f"Made by Studio: FLAML tries models for **{d['target']}** for {BUDGETS[d['budget']]}, logs the best to the "
                                 f"experiment *{d['model']}* and registers it as the model **{d['model']}**. Change what you like, then run all cells."},
        {"type": "code", "source": f"""import poldrix
lh = poldrix.lakehouse({json.dumps(d['catalog'])})
spark = lh.spark()
mlflow = poldrix.mlflow({json.dumps(d['model'])}, workspace={json.dumps(workspace)})

TABLE = {json.dumps(d['catalog'] + '.' + d['source'])}
TARGET = {json.dumps(d['target'])}
FEATURES = {feats}
SKIP_UNIQUE = {not d["features"] or bool(d.get("offered"))}          # leave out columns with a different value on nearly every row
TASK = {json.dumps(task)}          # "auto", "classification" or "regression"
TIME_BUDGET = {d['budget']}         # seconds FLAML may try
MODEL = {json.dumps(d['model'])}
MAX_ROWS = {MAX_ROWS}"""},
        {"type": "code", "source": """import pandas as pd
from pyspark.sql import functions as F, types as T
spark.conf.set("spark.sql.session.timeZone", "UTC")     # (times as the scoring notebook reads them)
df = spark.table(TABLE)
have = {c.lower(): c for c in df.columns}
target = have[TARGET.lower()]
features = [have[f.lower()] for f in FEATURES] if FEATURES else [c for c in df.columns if c != target]
kinds = {f.name: f.dataType for f in df.schema.fields}
cols = []                                                # decimals as numbers, dates as times: what the models can use
for c in features + [target]:
    t = kinds[c]
    cols.append(F.col(f"`{c}`").cast("double").alias(c) if isinstance(t, T.DecimalType)
                else F.col(f"`{c}`").cast("timestamp").alias(c) if isinstance(t, T.DateType) else F.col(f"`{c}`"))
data = df.select(*cols).where(F.col(f"`{target}`").isNotNull())
rows = min(MAX_ROWS, max(10_000, 50_000_000 // (len(features) + 1)))   # (a wide table: fewer rows, so it fits in memory)
total = data.count()
if total > rows:                                         # a random sample, not just the first rows
    data = data.sample(fraction=min(1.0, rows * 1.2 / total), seed=1).limit(rows)
pdf = data.toPandas()
for c in pdf.columns:
    if str(pdf[c].dtype).startswith("datetime"):         # times: seconds since 1970 (empty ones stay empty)
        pdf[c] = (pdf[c] - pd.Timestamp(0)).dt.total_seconds()
if SKIP_UNIQUE:                                          # ids and other columns with a different value on every row teach nothing
    unique = [c for c in features if pdf[c].nunique() > 0.95 * len(pdf) and not str(pdf[c].dtype).startswith("float")]
    features = [c for c in features if c not in unique]
    if unique:
        print("Left out (a different value on nearly every row):", ", ".join(unique))
X, y = pdf[features], pdf[target]
numeric_target = isinstance(kinds[target], T.NumericType)
if TASK == "auto":
    TASK = "regression" if numeric_target and y.nunique() > 10 else "classification"
print(f"{len(pdf):,} of {total:,} rows, {len(features)} columns to learn from; {TASK} of {target}")"""},
        {"type": "code", "source": """import sklearn
from flaml import AutoML
from mlflow.models import infer_signature


class Model(mlflow.pyfunc.PythonModel):
    \"\"\"FLAML's best model with its own preparation of the columns (what predict() needs).\"\"\"
    def __init__(self, automl):
        self.automl = automl

    def predict(self, context, model_input, params=None):
        return self.automl.predict(model_input)


automl = AutoML()
with mlflow.start_run(run_name=f"AutoML {target}") as run:
    automl.fit(X_train=X, y_train=y, task=TASK, time_budget=TIME_BUDGET, metric="auto",
               estimator_list=["lgbm", "rf", "extra_tree"] + (["lrl1"] if TASK == "classification" else []),
               mlflow_logging=False, verbose=1, seed=1)
    mlflow.log_params({"task": TASK, "target": target, "best_estimator": automl.best_estimator, "rows": len(pdf),
                       **{f"best.{k}": v for k, v in (automl.best_config or {}).items()}})
    mlflow.log_metric("best_loss", automl.best_loss)
    sample = X.head(20)
    info = mlflow.pyfunc.log_model(name="model", python_model=Model(automl), registered_model_name=MODEL,
                                   signature=infer_signature(sample, automl.predict(sample)), input_example=sample.head(3),
                                   pip_requirements=["flaml==2.7.0", "lightgbm==4.6.0", "xgboost-cpu==3.4.0", f"scikit-learn=={sklearn.__version__}"])
print(f"Best: {automl.best_estimator} (loss {automl.best_loss:.4f}); registered as {MODEL}, version {info.registered_model_version}")"""},
        {"type": "code", "source": """import pandas as pd
est = automl.model.estimator if automl.model is not None else None
imp = getattr(est, "feature_importances_", None)
if imp is not None and len(imp) == len(automl.feature_names_in_ if hasattr(automl, "feature_names_in_") else features):
    names = list(getattr(automl, "feature_names_in_", features))
    display(pd.DataFrame({"column": names, "importance": imp}).sort_values("importance", ascending=False).head(15))
else:
    print("This kind of model doesn't say which columns mattered most.")"""},
        {"type": "md", "source": f"Next: score a table with it, from the model's page (ML model **{d['model']}** in this workspace) or a table's **Score**."},
    ]


async def free_name(pid: str, table: str, target: str) -> str:
    from . import nbstore
    title, taken = f"Train {target} on {table}"[:90].replace("/", "-"), {f["name"] for f in await nbstore.list_files(pid)}
    nb, k = f"{title}.ipynb", 2
    while nb in taken:
        nb, k = f"{title} {k}.ipynb", k + 1
    return nb
