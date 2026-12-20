"""User data functions of this notebook's workspace (Studio: User data functions), called as you.

    pricing = notebookutils.udf.getFunctions("pricing")
    pricing.discount(100, percent=20)
    pricing.functionDetails                                 # what there is
"""


class FunctionError(Exception):
    pass


def _workspace(workspace):
    import poldrix
    if workspace:
        return next(iter(poldrix._workspace_ids(workspace) or {workspace}))
    w = poldrix.current_workspace()
    if not w:
        raise LookupError("this notebook isn't in a workspace: pass the workspace's name")
    return w["id"]


class Functions:
    def __init__(self, wid: str, name: str, functions: list):
        self._wid, self._name, self.functionDetails = wid, name, functions

    def __getattr__(self, fn):
        if fn.startswith("_"):
            raise AttributeError(fn)
        d = next((f for f in self.functionDetails if f["name"] == fn), None)
        if d is None:
            raise AttributeError(f"{self._name} has no function {fn} (it has: {', '.join(f['name'] for f in self.functionDetails)})")

        def call(*args, **kwargs):
            names = [p["name"] for p in d["params"]]
            if len(args) > len(names):
                raise TypeError(f"{fn} takes {len(names)} arguments ({', '.join(names)})")
            twice = [n for n in names[:len(args)] if n in kwargs]
            if twice:
                raise TypeError(f"{fn} got {', '.join(twice)} twice")
            return _call(self._wid, self._name, fn, {**dict(zip(names, args)), **kwargs})
        call.__name__, call.__doc__ = fn, d.get("doc") or ""
        return call

    def __dir__(self):
        return [f["name"] for f in self.functionDetails]

    def __repr__(self):
        return f"<Functions {self._name}: " + ", ".join(f"{f['name']}({', '.join(p['name'] for p in f['params'])})" for f in self.functionDetails) + ">"


def _json(v):
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if hasattr(v, "to_dict") and hasattr(v, "columns"):     # a DataFrame
        return v.to_dict("records")
    if hasattr(v, "tolist"):
        return v.tolist()
    return str(v)


def _call(wid, name, fn, args):
    import json
    from urllib.parse import quote

    import poldrix
    import requests
    r = requests.post(f"{poldrix.STUDIO_URL}/api/v1/workspaces/{wid}/functions/{quote(name)}/{quote(fn)}", timeout=300,
                      data=json.dumps({"parameters": args}, default=_json),
                      headers={"Authorization": f"Bearer {poldrix.token()}", "Content-Type": "application/json"})
    try:
        out = r.json()
    except ValueError:
        out = {"detail": r.text[:300]}
    if out.get("log"):
        print(out["log"], end="" if out["log"].endswith("\n") else "\n")
    if r.status_code != 200 or "error" in out:
        raise FunctionError(out.get("error") or out.get("detail") or f"Studio answered {r.status_code}")
    return out.get("result")


def getFunctions(name: str, workspace: str | None = None) -> Functions:      # noqa: N802  (Fabric's name)
    import poldrix
    wid = _workspace(workspace)
    every = {x["name"]: x["functions"] for x in poldrix._get(f"{poldrix.STUDIO_URL}/api/v1/workspaces/{wid}/functions")}
    if name not in every:
        raise LookupError(f"no functions called {name!r} here (there are: {', '.join(every) or 'none'})")
    return Functions(wid, name, every[name])


def run(name: str, function: str, parameters: dict | None = None, workspace: str | None = None):
    """One call by name."""
    return _call(_workspace(workspace), name, function, parameters or {})
