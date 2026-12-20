"""Fabric's notebookutils (and mssparkutils, the same module), on Poldrix.

Predefined in every kernel as `notebookutils` and `mssparkutils`, like in Fabric:

    notebookutils.fs.ls("Files/raw")                      # the default lakehouse's Files
    notebookutils.fs.cp("Files/a.csv", "Files/archive/a.csv")
    notebookutils.fs.head("abfss://ws@onelake.dfs.fabric.microsoft.com/sales.Lakehouse/Files/x.csv")
    value = notebookutils.notebook.run("Child notebook", 600, {"run_date": "2026-11-23"})
    notebookutils.notebook.exit("done")                   # ends this notebook (a pipeline run: success)
    notebookutils.credentials.getToken("storage")         # your access token
    notebookutils.lakehouse.list(); notebookutils.runtime.context
    notebookutils.variableLibrary.getLibrary("settings").api_host      # a value of a variable library
    notebookutils.udf.getFunctions("pricing").discount(100, percent=20)                # a user data function

Paths: "Files/…" (the default lakehouse), "/lakehouse/default/Files/…", "<lakehouse>/Files/…",
"abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<lakehouse>.Lakehouse/Files/…".
Not available here: mounts (fs.mount), Key Vault secrets, creating lakehouses from code (use Studio
or MCP), notebook.run of another workspace's notebook into a different Spark session.
"""
from . import credentials, fs, lakehouse, notebook, runtime, udf, variableLibrary  # noqa: F401


def help(module: str = "") -> None:            # noqa: A001  (Fabric's name)
    import sys
    mod = sys.modules.get(f"{__name__}.{module}") if module else sys.modules[__name__]
    print((mod.__doc__ or "").strip())
