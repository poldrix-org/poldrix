# Guided tours

## Showcases

**Tours** also has six finished examples on public data ([examples/showcases](../examples/showcases/README.md)). **Import** makes a workspace
of your own with the example's tables, pipeline, quality checks and report, and starts the pipeline, which downloads the data, in
full, from its public source. Each tile says how large it is, where the data comes from and under which license; the gallery
warns when the server has less memory than an example likes. With `POLDRIX_EXTERNAL_LINKS=off` there's no gallery.
Over MCP: `list_showcases`, `import_showcase`. The files are in `studio/app/showcase_files/`, the code in `showcases.py`.

## Tours

Studio › **Tours** (left menu; the home page links to it too) lists seven of Microsoft Fabric's
tutorials, and one of our own, as guided tours:

| Tour | Level | Builds | Guide |
|---|---|---|---|
| Lakehouse end-to-end | Core | Files, Load to table, pipeline Copy from Azure Blob, two Spark notebooks, SQL, report | [lakehouse.md](tutorials/lakehouse.md) |
| Medallion lakehouse | Advanced | bronze tables from CSV folders, silver/gold materialized lake views with constraints, lineage, data quality report, scheduled refresh, report | [medallion.md](tutorials/medallion.md) |
| Data warehouse | Core | Copy steps (COPY INTO) + SQL step, time travel, clone, saved query, report | [data-warehouse.md](tutorials/data-warehouse.md) |
| Real-time intelligence | Core | eventstream + sample, eventhouse table, streaming SQL, materialized view, sink into the lakehouse, auto-refreshing report, alert | [real-time.md](tutorials/real-time.md) |
| Data science: customer churn | Core | Environment, ML experiment, four notebooks in a pipeline, MLflow runs, registered model, report | [data-science.md](tutorials/data-science.md) |
| Fraud detection | Advanced | Environment, Fabric's notebook (LightGBM raw vs SMOTE, MLflow, registry, PREDICT), schedule, alert, report | [fraud-detection.md](tutorials/fraud-detection.md) |
| Semantic model | Core | notebook-made star schema, relationships (one inactive), measures, time calculations, ask the model, views, report | [semantic-model.md](tutorials/semantic-model.md) |
| Data apps | Core | a table from SQL, an app described in words that AI builds and tries out, changed by asking, published, a row rule that changes what each viewer sees in it | [data-apps.md](tutorials/data-apps.md) |

## Taking a tour

**Start tour** creates a workspace of your own, named after the tour (it counts against your
workspace quota; delete it from its Settings when you're done). Lakehouse names are global, so the
tour's lakehouses get a suffix (`saleslakehouse_6db0ae`).

A panel then stays in the bottom-right corner of every Studio page:

- **what to do and why**: the step, how it connects to the previous ones, and what Fabric calls it;
- **Go there** opens the page the step happens on and **highlights** what to click (pulsing outline);
- a **Copy** box with the names, links, code or SQL to paste;
- **Check** looks at the real platform state (the lakehouse exists, the table has rows, the run
  succeeded, the report has charts…). Checks run by themselves whenever a page loads, so a step you
  did by hand turns green on its own;
- **Do this step for me** does the step as you, through the same code the MCP tools use (create
  the lakehouse, fetch the files, write the notebook, start the run…). Long work (notebook and
  pipeline runs) keeps being checked every few seconds until it's done;
- **Next** / **Back**, **All steps** to jump, **–** to shrink the panel to a pill, **×** to leave the
  tour. **Tours › Your tours** resumes any tour where you left it.

Only one tour is active at a time: starting or resuming one pauses the others.

## How it works

- `studio/app/tours/__init__.py` — the engine: `Tour` and `Step` definitions, per-person runs in
  Studio's database (`tour_runs`: workspace, step, steps done, state such as the ids of pipelines a
  step created), `check` / `do` wrappers that run as the person (`mcp_server.acting_as`) and never
  break the page.
- One module per tour (`lakehouse.py`, `medallion.py`, `warehouse.py`, `realtime.py`,
  `datascience.py`, `fraud.py`, `semanticmodel.py`, `apps.py`); notebook contents in `churn_content.py` / `fraud_content.py` and
  inside the modules.
- Routes in `web/signin.py` (`/tours`, `/tours/{slug}/start`, `/tours/run/{id}/panel|check|do|step|exit|resume`),
  the panel `templates/_tour_panel.html` (loaded by htmx into `#tour-dock` from `base.html`) and
  `static/tour.js` (highlighting, copy buttons).

### Adding a tour

1. A module in `studio/app/tours/` with `TOUR = Tour(slug, title, summary, fabric_url, minutes,
   tools, lakehouses={"lh": "basename"}, steps=[Step(...), ...])`; add it to `all_tours()`.
2. Each `Step` has a `body` (HTML; `{lh}`, `{ws}`, `{pid}` and string/int state keys are filled
   in), `where` (a page, may be a function of the run), `highlight` (CSS selectors on that page),
   an optional `snippet`, and async `check(ctx) -> (done, text)` / `do(ctx) -> text`. Use the helpers
   in `__init__.py` (`has_item`, `table_rows`, `files_in`, `write_notebook`, `run_notebook_bg` +
   `run_state`, `add_charts`, `report_has_charts`, …) and the MCP tool functions (`from .. import
   mcp_server as m`), which already run as the person.
3. `tests/unit/test_tours.py` renders every step; `uv run tests/tours_e2e.py <slug>` runs the tour
   end to end on the platform.
