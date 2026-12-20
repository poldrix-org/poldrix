"""notebookutils.lakehouse

    list(workspaceId="")              the lakehouses you can see (of one workspace: its id or name)
    get(name, workspaceId="")         one of them
    getWithProperties(name, …)        plus its SQL endpoint and paths
Creating, updating or deleting lakehouses is done in Studio (or over MCP), not from code here.
"""
import poldrix


def _shape(l: dict) -> dict:
    return {"displayName": l["lakehouse"], "id": l.get("warehouse_id") or l["lakehouse"],
            "type": "Lakehouse", "workspaceId": l["project_id"], "workspaceName": l["workspace"]}


def list(workspaceId: str = "") -> list:      # noqa: A001  (Fabric's name)
    out = poldrix.lakehouses()
    if workspaceId:
        ids = poldrix._workspace_ids(workspaceId) or {workspaceId}
        out = [l for l in out if l["project_id"] in ids]
    return [_shape(l) for l in out]


def get(name: str, workspaceId: str = "") -> dict:
    hits = [l for l in list(workspaceId) if l["displayName"] == name]
    if not hits:
        raise LookupError(f"lakehouse {name!r} not found (or no access)")
    return hits[0]


def getWithProperties(name: str, workspaceId: str = "") -> dict:
    l = get(name, workspaceId)
    return {**l, "properties": {"sqlEndpointProperties": {"connectionString": f"trino.{poldrix.DOMAIN}:443",
                                                          "catalog": name},
                                "filesPath": f"{name}/Files", "tablesCatalog": name}}


def _not_here(*_a, **_k):
    raise NotImplementedError("Create, update and delete lakehouses in Studio (or over MCP)")


create = update = delete = _not_here
