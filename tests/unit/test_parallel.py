import ast
import json
import re

import pytest

from app import pipelines as pl
from app.services import ApiError
from support import repo_path

SRC = repo_path("images/pipelines/poldrix_pipelines/__init__.py").read_text()
NS = {"json": json, "re": re}
exec(compile(ast.Module(body=[n for n in ast.parse(SRC).body if isinstance(n, ast.FunctionDef) and n.name in ("_waits_for", "_leads")],
                        type_ignores=[]), "m", "exec"), NS)
waits_for, leads = NS["_waits_for"], NS["_leads"]


def waits(*steps):
    names = [s.get("name") or f"step{i}" for i, s in enumerate(steps, 1)]
    after = [json.loads(s["after"]) if s.get("after") else ([{"step": names[i - 1], "on": "success"}] if i else []) for i, s in enumerate(steps)]
    return [waits_for(i, list(steps), names, after) for i in range(len(steps))]


def test_what_a_step_waits_for():
    w = waits({"kind": "copy", "name": "a"}, {"kind": "copy", "name": "b", "after": "[]"},
              {"kind": "sql", "name": "c", "after": json.dumps([{"step": "a", "on": "success"}, {"step": "b", "on": "success"}])})
    assert w == [set(), set(), {0, 1}]
    assert not leads(w, 0, 1) and leads(w, 0, 2) and leads(w, 1, 2)
    # a value used without being "run after" still orders the two
    w = waits({"kind": "lookup", "name": "n"}, {"kind": "set", "name": "s", "variable": "v", "after": "[]"},
              {"kind": "sql", "sql": "{{ steps.n.value }} {{ vars.v }}", "after": "[]"},
              {"kind": "sql", "sql": "{{ vars.other }} steps.later", "after": "[]"})
    assert w[2] == {0, 1} and w[3] == set()
    inner = json.dumps([{"kind": "set", "name": "in", "variable": "x"}])
    w = waits({"kind": "foreach", "name": "e", "inner": inner}, {"kind": "sql", "sql": "{{ vars.x }}", "after": "[]"}, {"kind": "sql", "sql": "{{ steps.in.value }}", "after": "[]"})
    assert w[1] == {0} and w[2] == {0}
    assert waits({"kind": "sql"}, {"kind": "sql"}, {"kind": "sql"}) == [set(), {0}, {1}]        # by default: one after the other


def test_setting():
    assert pl.settings_clean({})["parallel"] == 2 and pl.settings_clean({"parallel": "3"})["parallel"] == 3
    assert pl._settings(None)["parallel"] == 2
    for bad in (5, -1, "x"):
        with pytest.raises(ApiError):
            pl.settings_clean({"parallel": bad})


def test_states_of_steps_running_side_by_side():
    ev = [{"level": "INFO", "message": m} for m in (
        "step 1/3 (copy): state running", "step 2/3 (copy): state running", "step 1/3 (copy): 5 rows", "step 2/3 (copy) some line",
        "step 1/3 (copy): state success")]
    st = lambda status: [s["state"] for s in pl.step_states([{"kind": "copy"}] * 3, status, ev, [])]
    assert st("STARTED") == ["success", "running", "pending"]
    assert st("FAILURE") == ["success", "failed", "skipped"] and st("CANCELED")[:2] == ["success", "canceled"]
    assert [ln["message"] for ln in pl.step_states([{}] * 3, "STARTED", ev, [])[1]["lines"]][-1] == "step 2/3 (copy) some line"
