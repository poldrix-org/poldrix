"""One step of a run in its own process (poldrix_pipelines._Run starts it when steps run side by side):
the job comes on stdin, log lines and the result go back as JSON lines on the pipe given as argv[1].
Being the process's main thread, the step keeps its time limit."""
import json
import os
import sys
import types

import poldrix_pipelines as cp


class _Log:
    def __init__(self, send):
        for level in ("debug", "info", "warning", "error"):
            setattr(self, level, lambda text, level=level: send(log=level, text=str(text)))


def _with_parent():
    """End when the process that started this one does: a killed step takes its items' processes along."""
    import ctypes
    import signal
    parent = os.getppid()
    ctypes.CDLL(None).prctl(1, signal.SIGKILL)           # PR_SET_PDEATHSIG
    if os.getppid() != parent:
        os._exit(1)


def main():
    out = os.fdopen(int(sys.argv[1]), "w", buffering=1)
    os.set_inheritable(out.fileno(), False)              # (kernels and scripts don't get the pipe)

    def send(**m):
        out.write(json.dumps(m, default=str) + "\n")
        out.flush()
    _with_parent()
    job = json.loads(sys.stdin.read())
    cp._CONNECTION_KEY, cp._WS_ENV = job["key"], job["env"]
    cp._ENVS.update(job.get("envs") or {})
    cp._SECRETS.update(job["secrets"])
    context = types.SimpleNamespace(log=_Log(send), run_id=job["run_id"], run=types.SimpleNamespace(tags=job["tags"]))
    config = types.SimpleNamespace(pipeline_id=job["pipeline_id"], workspace_id=job["workspace_id"])
    ctx = job["ctx"]
    before = dict(ctx["vars"])
    if "item" in job:                                    # one item of a For each
        try:
            result = cp._one_item(context, config, job["token"], job["i"], job["inner"], ctx, *job["item"], job["label"])
        except Exception as e:                           # noqa: BLE001
            return send(error=str(e) if isinstance(e, cp._ItemFailed) else cp._short(e), secrets=sorted(cp._SECRETS))
        return send(result=result, secrets=sorted(cp._SECRETS))
    cp._PAUSABLE = bool(job.get("pausable"))             # (a top-level Approval step: it may pause the run)
    try:
        _, result = cp._attempts(context, config, job["token"], job["i"], job["raw"], cp.StepConfig(**job["raw"]), ctx, job["label"])
    except cp._Paused as e:                              # (no answer yet: the run ends to free its slot)
        send(paused=str(e), secrets=sorted(cp._SECRETS))
        return
    except Exception as e:                               # noqa: BLE001 — the run decides what a failure means
        send(error=cp._short(e), secrets=sorted(cp._SECRETS), **({"rerun": e.rerun} if getattr(e, "rerun", None) else {}))
        return
    send(result=result, vars={k: v for k, v in ctx["vars"].items() if before.get(k) != v}, secrets=sorted(cp._SECRETS))


if __name__ == "__main__":
    main()
