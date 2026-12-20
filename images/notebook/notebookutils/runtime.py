"""notebookutils.runtime.context: where this notebook runs.

    {"currentNotebookName", "currentWorkspaceId", "currentWorkspaceName", "defaultLakehouseName",
     "defaultLakehouseWorkspaceName", "userName", "isForPipeline", "currentRunId"}
"""
import os

import poldrix


def _context() -> dict:
    ws = poldrix.current_workspace() or {}
    try:
        d = poldrix.default_lakehouse()
    except Exception:          # noqa: BLE001
        d = None
    try:
        user = poldrix.whoami().get("name") or poldrix.whoami().get("id", "")
    except Exception:          # noqa: BLE001
        user = os.environ.get("JUPYTERHUB_USER", "")
    return {"currentNotebookName": poldrix.current_notebook().removesuffix(".ipynb"),
            "currentWorkspaceId": ws.get("id", ""), "currentWorkspaceName": ws.get("name", ""),
            "defaultLakehouseName": d[0] if d else None, "defaultLakehouseWorkspaceName": d[1] if d else None,
            "userName": user or os.environ.get("JUPYTERHUB_USER", ""),
            "isForPipeline": bool(os.environ.get("POLDRIX_SANDBOX_DIR") or os.environ.get("POLDRIX_WORKSPACE_ID")),
            "currentRunId": os.environ.get("POLDRIX_RUN_ID", "")}


def __getattr__(name):
    if name == "context":
        return _context()
    raise AttributeError(name)
