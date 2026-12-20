"""Variable libraries of this notebook's workspace (Studio: Variable library), in the active value set.

    lib = notebookutils.variableLibrary.getLibrary("settings")
    lib.api_host                                            # a value, as its type
    notebookutils.variableLibrary.get("$(/**/settings/api_host)")
"""


def _all(workspace: str | None = None) -> dict:
    import poldrix
    if workspace:
        wid = next(iter(poldrix._workspace_ids(workspace) or {workspace}))
    else:
        w = poldrix.current_workspace()
        if not w:
            raise LookupError("this notebook isn't in a workspace: pass the workspace's name")
        wid = w["id"]
    return poldrix._get(f"{poldrix.STUDIO_URL}/api/v1/workspaces/{wid}/variables")


class Library:
    def __init__(self, name: str, values: dict):
        self._name, self._values = name, values

    def __getattr__(self, key):
        if key.startswith("_"):
            raise AttributeError(key)
        if key not in self._values:
            raise AttributeError(f"library {self._name} has no variable {key} (it has: {', '.join(self._values) or 'none'})")
        return self._values[key]

    def getVariable(self, key):                              # noqa: N802  (Fabric's name)
        return getattr(self, key)

    def __dir__(self):
        return list(self._values)

    def __repr__(self):
        return f"<Library {self._name}: {', '.join(f'{k}={v!r}' for k, v in self._values.items())}>"


def getLibrary(name: str, workspace: str | None = None) -> Library:      # noqa: N802
    every = _all(workspace)
    if name not in every:
        raise LookupError(f"no variable library {name!r} here (there are: {', '.join(every) or 'none'})")
    return Library(name, every[name])


def get(reference: str, workspace: str | None = None):
    """A value by Fabric's reference: $(/**/<library>/<variable>)."""
    import re
    m = re.fullmatch(r"\$\(/\*\*/([^/]+)/([^/)]+)\)", reference.strip())
    if not m:
        raise ValueError("a reference looks like $(/**/library/variable)")
    return getattr(getLibrary(m[1], workspace), m[2])
