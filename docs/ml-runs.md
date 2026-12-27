# ML runs: what they record, and the packages they use

## Every run says where it came from

`mlflow = poldrix.mlflow("churn")` is all it takes. Every run made after that, by `mlflow.start_run()`, autologging or
`mlflow.genai.evaluate()`, in a notebook or a pipeline, gets these tags:

| Tag | What it says |
|---|---|
| `poldrix.tables` | Each table read in this session before or during the run, with the Iceberg snapshot it had at that moment |
| `poldrix.notebook` | The notebook and its version in Studio: in a pipeline the version that ran, in JupyterLab the last one saved |
| `poldrix.git` | The workspace's last synced commit, and whether the notebook changed since |
| `poldrix.environment` | The Python environment |
| `poldrix.packages` | A digest of the installed packages, equal for equal sets; the list is the run's file `poldrix/packages.txt` |
| `poldrix.pipeline_run` | The pipeline run, if it was one |
| `poldrix.prompts` | Prompts loaded from MLflow's prompt registry, with their versions |
| `poldrix.ai` | If AI functions were used: the model, their instructions, and how that feature's last check went (Admin, AI evals) |

What can't be found out says `not known`: the snapshot of a view, for example, or everything Studio knows while it's
restarting. A part that's missing prints one line and never stops the training. The scores of `mlflow.genai.evaluate()` are
the run's own metrics, as MLflow keeps them.

Two things to know when reading `poldrix.tables`:

- It lists what the *session* read, so a table you only looked at earlier is there too. Pipeline runs start clean.
- Spark reads are noticed when a DataFrame comes into Python (`toPandas()`, `collect()`, …), not when Spark ML trains on it directly.

To see the data as the run saw it, use the snapshot: `SELECT * FROM sales.gold.orders FOR VERSION AS OF <snapshot>`. That works
for as long as the snapshot is kept; lock a period (table history) to keep one longer.

MCP: `list_ml_runs` returns all this as `record`.

## Named environments

`requirements.txt` belongs to the whole workspace. Pipeline runs install it afresh, and keep one copy of what they installed: they use that when the package
index can't be reached. When a model needs its own versions, give it a named environment (Environment
page, **+ New environment**, or MCP `set_environment` with a `name`) and pick it in the notebook's first cell:

```python
import poldrix
poldrix.environment(name="churn-lgbm")
```

The same line counts when a pipeline runs the notebook. A pipeline's notebook or script step can also name one itself; that wins.

- **Locked.** The first use resolves the packages and stores the exact versions next to them. Everybody gets those until the
  requirements change or somebody asks for newer versions. A new Python version in the platform resolves them again.
- **Kept ready.** The first pipeline run stores the installed environment and later runs unpack it (up to 2 GB packed; larger ones
  are installed each time). A notebook keeps its copy in the home folder.
- **Everything it needs is listed in it.** The workspace's `requirements.txt` isn't added. Packages of the platform's image stay
  importable, but the environment's own versions come first.
- Notebooks and scripts without a choice work as before.

The files are `env-<name>.txt` and `env-<name>.lock` in the workspace, so they move with Git, exports and deployment stages.
