"""Score a table with a registered model (Fabric: PREDICT's wizard): writes a notebook that reads the table, predicts with the
model and writes the result as a table; the person runs it, or it gets a schedule."""
import json
import re

from . import lakefiles, ml
from .services import ApiError

COL = re.compile(r"^[A-Za-z_][A-Za-z0-9_ ]{0,127}$")


async def model(pid: str, name: str) -> dict:
    """{"name", "versions": [newest first]} of a model of this workspace."""
    m = next((m for m in await ml.models(pid) if m["name"] == name), None)
    if m is None:
        raise ApiError("Model not found in this workspace.")
    vs = sorted({int(v["version"]) for v in m.get("latest_versions") or [] if str(v.get("version", "")).isdigit()}, reverse=True)
    return {"name": name, "versions": vs}


def cells(workspace: str, name: str, version: str, catalog: str, source: str, target: str, mode: str, columns: list[str], output: str) -> list[dict]:
    cols = ", ".join(json.dumps(c) for c in columns)
    read = f'df = spark.table({json.dumps(f"{catalog}.{source}")})'
    pick = '''info = mlflow.models.get_model_info(MODEL)
inputs = info.signature.inputs.inputs if info.signature and info.signature.inputs else []
SPARK = {"long": "bigint", "integer": "int", "datetime": "timestamp", "double": "double", "float": "float", "boolean": "boolean", "string": "string", "binary": "binary"}
types = {c.name: SPARK[c.type.name] for c in inputs if getattr(getattr(c, "type", None), "name", None) in SPARK}
outs = info.signature.outputs.inputs if info.signature and info.signature.outputs else []      # what it predicts
kind = getattr(getattr(outs[0], "type", None), "name", "") if len(outs) == 1 else ""
result = {"long": "long", "integer": "int", "float": "float", "boolean": "boolean", "string": "string"}.get(kind) or "double"
if len(outs) == 1 and getattr(getattr(outs[0], "type", None), "kind", "") in "OUS":        # (an array of texts)
    result = "string"
''' + (f"features = [{cols}]" if columns else '''features = info.signature.inputs.input_names() if info.signature and info.signature.inputs else []
assert features, "This model doesn't say which columns it takes (it has no signature): list them here, e.g. features = ['age', 'income']"
have = {c.lower(): c for c in df.columns}                 # lakehouse columns are lowercase
missing = [f for f in features if f.lower() not in have]
assert not missing, f"The table has no column(s) {missing}; it has {df.columns}"''')
    return [
        {"type": "md", "source": f"# Score {source} with {name}\nMade by Studio: the model's predictions for each row, written to `{catalog}.{target}`. Change what you like."},
        {"type": "code", "source": f"import poldrix\nlh = poldrix.lakehouse({json.dumps(catalog)})\nspark = lh.spark()\nmlflow = poldrix.mlflow(workspace={json.dumps(workspace)})\nMODEL = {json.dumps(f'models:/{name}/{version}')}"},
        {"type": "code", "source": f"{read}\n{pick}"},
        {"type": "code", "source": f'''from pyspark.sql import functions as F
have = {{c.lower(): c for c in df.columns}}
predict = mlflow.pyfunc.spark_udf(spark, MODEL, result_type=result, env_manager="local")
out = df.withColumn({json.dumps(output)}, predict(F.struct(*[(F.col(f"`{{have[f.lower()]}}`").cast(types[f]) if f in types else F.col(f"`{{have[f.lower()]}}`")).alias(f) for f in features])))
out.write.mode({json.dumps(mode)}).format("iceberg").saveAsTable({json.dumps(f"{catalog}.{target}")})
print(out.count(), "rows scored into {catalog}.{target}")'''},
        {"type": "code", "source": f'out.groupBy({json.dumps(output)}).count().orderBy("count", ascending=False).show(10)'},
    ]


def clean(catalog: str, source: str, target: str, mode: str, columns, output: str, version: str, versions: list[int]) -> dict:
    for what, x in (("Table to score", source), ("Table to write", target)):
        p = x.strip().lower().split(".")
        if len(p) != 2 or not all(lakefiles.IDENT.match(y) for y in p):
            raise ApiError(f"{what}: <schema>.<table>.")
    if source.strip().lower() == target.strip().lower():
        raise ApiError("Write to another table than the one that's read.")
    if mode not in ("overwrite", "append"):
        raise ApiError("overwrite or append")
    cols = [c.strip() for c in (columns.split(",") if isinstance(columns, str) else columns or []) if c.strip()]
    if any(not COL.match(c) for c in cols) or len(cols) > 500:
        raise ApiError("Columns as names separated by commas.")
    output = (output or "prediction").strip().lower()
    if not lakefiles.IDENT.match(output):
        raise ApiError("The prediction's column: lowercase letters, digits and _.")
    version = str(version or "latest")
    if version != "latest" and (not version.isdigit() or (versions and int(version) > max(versions))):
        raise ApiError("Which version of the model?")
    return {"source": source.strip().lower(), "target": target.strip().lower(), "mode": mode, "columns": cols, "output": output, "version": version}


async def free_name(pid: str, table: str, name: str) -> str:
    """A name for the notebook that's not taken."""
    from . import nbstore
    title, taken = f"Score {table} with {name}"[:90].replace("/", "-"), {f["name"] for f in await nbstore.list_files(pid)}
    nb, k = f"{title}.ipynb", 2
    while nb in taken:
        nb, k = f"{title} {k}.ipynb", k + 1
    return nb
