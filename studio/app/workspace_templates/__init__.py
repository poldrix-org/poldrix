"""Workspace templates: the four tutorials as workspace bundles (bundle.py), offered when
someone creates a workspace. A template brings lakehouses (renamed with a suffix: names are
global), notebooks, pipelines, queries and eventstreams; its pipeline loads the data."""
from pathlib import Path

HERE = Path(__file__).parent
TEMPLATES = {
    "lakehouse": ("Lakehouse end to end", "Wide World Importers: load CSV/Parquet into Delta-style tables, transform with notebooks, report on sales.", "docs/tutorials/lakehouse.md"),
    "data-warehouse": ("Data warehouse", "Load a star schema with a pipeline, query it with SQL, time travel and cross-lakehouse joins.", "docs/tutorials/data-warehouse.md"),
    "data-science": ("Data science", "Bank churn: environment, MLflow experiment, train and register a model, score with Spark.", "docs/tutorials/data-science.md"),
    "real-time": ("Real-time intelligence", "London bikes: an eventstream, the eventhouse, a live view streamed into the lakehouse, an alert.", "docs/tutorials/real-time.md"),
}


def all_templates() -> list[dict]:
    return [{"slug": k, "title": t, "description": d, "doc": doc} for k, (t, d, doc) in TEMPLATES.items()
            if (HERE / f"{k}.poldrix.zip").exists()]


def bundle(slug: str) -> bytes:
    if slug not in TEMPLATES:
        raise KeyError(slug)
    return (HERE / f"{slug}.poldrix.zip").read_bytes()
