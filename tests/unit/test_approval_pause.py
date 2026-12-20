"""A run whose Approval step has no answer yet pauses: it ends without the step counting as failed (no retries, no failure
branch, nothing recorded for it), steps running beside it finish first (and are kept), and only a top-level step pauses."""
import ast
import contextlib
import json
import os
import types

import pytest
from support import repo_path

PKG = repo_path("images/pipelines/poldrix_pipelines")


class _Failure(Exception):
    def __init__(self, description=None, **k):
        super().__init__(description)


class _Worker:
    """A step 'in a worker': its answer comes through a pipe, as worker.py's does."""
    def __init__(self, msg):
        r, w = os.pipe()
        self.out = os.fdopen(r)
        with os.fdopen(w, "w") as f:
            f.write(json.dumps(msg) + "\n")

    def messages(self):
        line = self.out.readline()
        return [json.loads(line)] if line else []

    def close(self):
        self.out.close()
        return 0

    def kill(self):
        self.out.close()


def runner(steps, limit=1, worker_says=None):
    src = (PKG / "__init__.py").read_text()
    want = {"_Run", "_Paused", "_attempts", "_met", "_waits_for", "_leads"}
    body = [n for n in ast.parse(src).body if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in want
            or isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "_PAUSABLE" for t in n.targets)]
    ran, logs, records = [], [], []
    ns = {"Failure": _Failure, "json": json, "re": __import__("re"), "time": __import__("time"),
          "_redact": lambda s: s, "_short": str, "_fresh": lambda c, t: t, "_SECRETS": set(),
          "_recorded": lambda out, v: {"state": "success"}, "_save_record": lambda c, t, r: records.append(dict(r)),
          "SENSITIVE": "_sensitive",
          "_recorded_items": lambda *a: {}, "_render": lambda c, t, raw, ctx, label: (types.SimpleNamespace(**raw), None)}

    class _limit:
        check = staticmethod(lambda: None)

        def __init__(self, *a):
            pass

        __enter__ = lambda self: self
        __exit__ = lambda self, *a: False
    ns["_time_limit"] = _limit
    exec(compile(ast.Module(body=body, type_ignores=[]), "runner", "exec"), ns)

    def run_step(context, config, token, i, step, label, guard=None, ctx=None, raw=None):
        ran.append(step.name)
        if step.kind == "approval" and ns["_PAUSABLE"]:
            raise ns["_Paused"](f"{label}: paused until somebody answers")
        return {}
    ns["_run_step"] = run_step

    def start(self, i):                                       # (a worker: says what worker_says gives for this step)
        ran.append(self.names[i] + "@worker")
        self.running[i] = _Worker(worker_says(self.names[i], self.config.steps[i].kind == "approval" and not self.prefix))
    if worker_says:
        ns["_Run"]._start = start
    cfg = types.SimpleNamespace(pipeline_id=1, workspace_id="w", steps=[types.SimpleNamespace(
        **{"name": "", "after": "", "retries": 0, "retry_wait": 0, "timeout": 0, "inner": "", "at_once": "", **s}) for s in steps])
    log = types.SimpleNamespace(info=logs.append, error=logs.append, warning=logs.append)
    ctx = types.SimpleNamespace(log=log, run_id="r1", run=types.SimpleNamespace(tags={}))
    run = ns["_Run"](ctx, cfg, "tok", {"parallel": limit}, [dict(s) for s in steps], {"steps": {}, "vars": {}})
    return run, ran, logs, records, ns


AFTER_FAIL = json.dumps([{"step": "approve", "on": "failure"}])
AFTER_DONE = json.dumps([{"step": "approve", "on": "completion"}])


def test_a_paused_step_ends_the_run_without_its_failure_branch():
    run, ran, logs, records, ns = runner([{"kind": "sql", "name": "load"}, {"kind": "approval", "name": "approve", "retries": 3},
                                          {"kind": "sql", "name": "apply"}, {"kind": "email", "name": "rejected", "after": AFTER_FAIL},
                                          {"kind": "sql", "name": "always", "after": AFTER_DONE}])
    with pytest.raises(ns["_Paused"]):
        run.go()
    assert ran == ["load", "approve"]                                   # (not tried again; nothing after it ran)
    assert set(records[-1]) == {"load"} and "approve" not in run.state     # (kept for the continuation; the step not failed)
    assert not ns["_PAUSABLE"]                                          # (reset: a later worker doesn't inherit it)


def test_a_step_beside_it_finishes_first_and_nothing_new_starts():
    says = lambda name, pausable: {"paused": "approve: paused"} if pausable else {"result": {}, "vars": {}}
    run, ran, logs, records, ns = runner([{"kind": "approval", "name": "approve"}, {"kind": "copy", "name": "copy", "after": "[]"},
                                          {"kind": "copy", "name": "later", "after": json.dumps([{"step": "copy", "on": "success"}])},
                                          {"kind": "email", "name": "rejected", "after": AFTER_FAIL}], limit=2, worker_says=says)
    with pytest.raises(ns["_Paused"]):
        run.go()
    assert ran == ["approve@worker", "copy@worker"] and run.state == {"copy": "success"}   # (copy kept; 'later' waits for the answer)
    assert any("paused; steps running beside it finish first" in m for m in logs)


def test_only_a_top_level_step_pauses():
    run, ran, logs, records, ns = runner([{"kind": "approval", "name": "approve"}])
    run.prefix = "child > x"                                            # (inside a Run pipeline step: waits in the run, as before)
    with contextlib.suppress(Exception):
        run.go()
    assert run.state == {"approve": "success"}
