"""notebookutils.notebook: run other notebooks of this workspace, and exit with a value.

    value = run("Child", timeout_seconds=90, arguments={"run_date": "2026-11-23"})
    exit("done")                         # ends this notebook; its caller (run, a pipeline) gets "done"
    runMultiple(["A", "B"])              # one after the other: {"A": {"exitVal": …, "exception": None}, …}

run executes the child's code cells in this kernel (the same Spark session, as in Fabric) in a
namespace of its own; `arguments` replace its parameters cell's values. In a pipeline run, exit()
ends the notebook as a success and the run log shows the value.
"""
import signal
import threading

import poldrix


class NotebookExit(Exception):
    """Raised by exit(): stops the notebook; a caller takes `.value`."""
    def __init__(self, value: str):
        super().__init__(value)
        self.value = value


def exit(value="") -> None:                    # noqa: A001  (Fabric's name)
    v = "" if value is None else str(value)
    print(f"Notebook exited: {v!r}")
    raise NotebookExit(v)


def _transform(src: str) -> str:
    try:
        from IPython import get_ipython
        ip = get_ipython()
    except ImportError:
        ip = None
    return ip.transform_cell(src) if ip is not None else src


def run(path: str, timeout_seconds: int = 90, arguments: dict | None = None, workspace: str = "") -> str:
    name = str(path).strip().rsplit("/", 1)[-1]
    cells = poldrix.notebook_cells(name, workspace or None)
    import notebookutils
    ns = {"__name__": "__notebook__", "notebookutils": notebookutils, "mssparkutils": notebookutils}
    try:
        from IPython import get_ipython
        ip = get_ipython()
        if ip is not None:
            ns.update(get_ipython=get_ipython, spark=ip.user_ns.get("spark"), lh=ip.user_ns.get("lh"))
    except ImportError:
        pass

    def on_timeout(*_):
        raise TimeoutError(f"notebook {name} ran longer than {timeout_seconds} s")
    timed = timeout_seconds and threading.current_thread() is threading.main_thread()
    old = signal.signal(signal.SIGALRM, on_timeout) if timed else None
    if timed:
        signal.alarm(int(timeout_seconds))
    try:
        for i, c in enumerate(cells, start=1):
            if c["type"] != "code" or not c["source"].strip():
                continue
            try:
                exec(compile(_transform(c["source"]), f"<{name} cell {i}>", "exec"), ns)
                if "parameters" in c["tags"] and arguments:
                    exec(poldrix._parameter_code(arguments), ns)
            except NotebookExit as e:
                return e.value
            except TimeoutError:
                raise
            except Exception as e:
                raise RuntimeError(f"notebook {name}, cell {i}: {type(e).__name__}: {e}") from e
        return ""
    finally:
        if timed:
            signal.alarm(0)
            signal.signal(signal.SIGALRM, old)


def runMultiple(dag, timeout_in_seconds: int = 43200, **_) -> dict:
    """Run notebooks one after the other: a list of names, or Fabric's DAG
    {"activities": [{"name": …, "path": …, "args": {…}, "timeoutPerCellInSeconds": …}, …]}."""
    acts = dag.get("activities", []) if isinstance(dag, dict) else [{"name": n, "path": n} for n in dag]
    out = {}
    for a in acts:
        key = a.get("name") or a.get("path")
        try:
            out[key] = {"exitVal": run(a.get("path") or key, a.get("timeoutPerCellInSeconds") or timeout_in_seconds,
                                       a.get("args")), "exception": None}
        except Exception as e:             # noqa: BLE001 — reported per notebook, like Fabric
            out[key] = {"exitVal": None, "exception": f"{type(e).__name__}: {e}"}
    return out


def validateDAG(dag) -> bool:
    return isinstance(dag, (list, dict))
