"""Runs: a run doesn't start while one of its pipeline is
going (skipped or waiting), a pipeline may ask for more memory within the runs' budget, a dead kernel says it ran out of memory
and where, notebook parameters keep their type, new pipelines email their creator on failure (once a day while failing), schedules
say their time zone, and run_notebook's "Run: …" pipelines stay out of the pipeline list."""
import ast
import importlib
import json
import re
import time

import pytest

from app import db, launcher, mailer, notify, pipelines as pl, runs, schedules, sparkadvice
from app.services import ApiError
from support import repo_path

PIPES = repo_path("images/pipelines/poldrix_pipelines")
NB = repo_path("images/notebook")


@pytest.fixture(autouse=True)
def clean():
    runs.init()
    pl.init()
    db.x("delete from runs")
    db.x("delete from run_notified")
    yield
    db.x("delete from runs")
    db.x("delete from run_notified")


def add(rid, status="QUEUED", pipeline_id=1, created=None, ended=None, **tags):
    tags = {"poldrix/workspace": "W", "poldrix/pipeline": str(pipeline_id), **tags}
    db.x("insert into runs (id, pipeline_id, workspace_id, status, tags, created, nonce, ended) values (?,?,?,?,?,?,?,?)",
         rid, pipeline_id, "W", status, json.dumps(tags), created or time.time(), f"n-{rid}", ended)


# ── one run at a time ─────────────────────────────────────────────────────────────────────────────────────────────────
def test_overlap_is_skip_unless_set_and_only_known_values():
    assert pl.settings_clean({})["overlap"] == "skip"
    assert pl.settings_clean({"overlap": "queue"})["overlap"] == "queue"
    assert pl._settings(json.dumps({}))["overlap"] == "skip"
    with pytest.raises(ApiError, match="skip, queue or allow"):
        pl.settings_clean({"overlap": "twice"})


def test_a_run_going_holds_the_next_of_its_pipeline_but_not_others():
    going = {"poldrix/pipeline": "7", "poldrix/batch": "1", "poldrix/one-at-a-time": "1"}
    assert "still going" in runs.blocked({"poldrix/pipeline": "7", "poldrix/batch": "1", "poldrix/one-at-a-time": "1"}, [going])
    assert runs.blocked({"poldrix/pipeline": "8", "poldrix/batch": "1", "poldrix/one-at-a-time": "1"}, [going]) == ""
    assert runs.blocked({"poldrix/pipeline": "7", "poldrix/batch": "1"}, [going]) == ""          # (allow: side by side)


def test_going_finds_a_queued_or_running_run_of_the_pipeline():
    assert runs.going(3) == ""
    add("r1", "SUCCESS", pipeline_id=3)
    assert runs.going(3) == ""
    add("r2", "STARTED", pipeline_id=3)
    assert runs.going(3) == "r2"


def test_unattended_triggers_are_skipped_while_a_run_is_going(monkeypatch):
    add("busy-run", "STARTED", pipeline_id=5)
    p = {"id": 5, "project_id": "W", "name": "pl_hourly", "steps": [], "settings": {"overlap": "skip"}}
    monkeypatch.setattr(pl, "launch_spec", lambda *a, **k: pytest.fail("a skipped run isn't prepared"))
    import asyncio
    for trigger in pl.SKIPPED_TRIGGERS:
        with pytest.raises(pl.RunSkipped, match="busy-ru.*still going"):
            asyncio.run(pl.launch(p, None, trigger=trigger))


def test_tags_say_one_at_a_time_and_memory():
    assert pl.overlap({"overlap": "allow"}) == "allow" and pl.memory_mb({"memory_gb": 6}) == 6144 and pl.memory_mb({}) is None


# ── memory per pipeline ───────────────────────────────────────────────────────────────────────────────────────────────
def test_memory_within_the_platforms_bounds():
    assert pl.settings_clean({"memory_gb": 6})["memory_gb"] == 6
    assert pl.settings_clean({"memory_gb": 5.3})["memory_gb"] == 5.5
    assert "memory_gb" not in pl.settings_clean({})
    with pytest.raises(ApiError, match="1 to"):
        pl.settings_clean({"memory_gb": launcher.MAX_MEMORY / 2**30 + 1})


def test_runs_share_a_memory_budget(monkeypatch):
    monkeypatch.setattr(runs, "MEMORY_BUDGET", 10 * 2**30)
    monkeypatch.setattr(launcher, "MAX_MEMORY", 8 * 2**30)
    big = {"poldrix/batch": "1", "poldrix/memory-mb": str(6 * 1024)}
    assert runs.run_memory(big) == 6 * 2**30 and runs.run_memory({"poldrix/batch": "1"}) == launcher.MEMORY
    assert "asks 6 GB" in runs.blocked({**big, "poldrix/pipeline": "2"}, [{"poldrix/batch": "1", "poldrix/memory-mb": "6144", "poldrix/pipeline": "1"}])
    assert runs.blocked({"poldrix/batch": "1", "poldrix/pipeline": "2"}, [{"poldrix/batch": "1", "poldrix/pipeline": "1"}]) == ""
    assert runs.run_memory({"poldrix/memory-mb": "999999"}) == launcher.MAX_MEMORY       # (never above the most a run may have)


def test_the_container_gets_the_runs_memory():
    assert launcher.create_body("r", "n")["HostConfig"]["Memory"] == launcher.MEMORY
    assert launcher.create_body("r", "n", 5 * 2**30)["HostConfig"]["Memory"] == min(5 * 2**30, launcher.MAX_MEMORY)


def test_update_keeps_overlap_and_memory_from_a_caller_that_doesnt_know_them(monkeypatch):
    old = {"settings": {"overlap": "allow", "memory_gb": 6, "schedules": [], "triggers": []}}
    seen = {}
    monkeypatch.setattr(pl, "get", lambda pid, i: old)
    monkeypatch.setattr(pl, "settings_clean", lambda raw: seen.setdefault("raw", raw) and (_ for _ in ()).throw(ApiError("stop")))
    with pytest.raises(ApiError):
        pl.update("W", 1, "p", [], "", {"parameters": []})
    assert seen["raw"]["overlap"] == "allow" and seen["raw"]["memory_gb"] == 6


# ── the runner: a dead kernel, typed parameters ───────────────────────────────────────────────────────────────────────
def _runner(*names):
    tree = ast.parse((PIPES / "__init__.py").read_text())
    code = ast.Module([n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names], [])
    ns = {"json": json, "re": re}
    exec(compile(code, "poldrix_pipelines", "exec"), ns)
    return ns


def test_parameters_take_the_type_of_the_notebooks_default():
    typed = _runner("typed_parameters")["typed_parameters"]
    got = typed({"max_minutes": "45", "rate": "0.5", "full": "true", "days": "[1, 2]", "name": "45", "empty": ""},
                {"max_minutes": "int", "rate": "float", "full": "bool", "days": "list", "name": "str", "empty": "int"})
    assert got == {"max_minutes": 45, "rate": 0.5, "full": True, "days": [1, 2], "name": "45", "empty": ""}
    for value, kind in (("x", "int"), ("maybe", "bool"), ('{"a": 1}', "list"), ("1,2", "float")):
        with pytest.raises(ValueError, match=f"parameter p: '{re.escape(value)}' isn't"):
            typed({"p": value}, {"p": kind})
    assert typed({"n": 3}, {"n": "int"}) == {"n": 3}                     # (a step's own JSON keeps its type)


def _dead_nb():
    return json.dumps({"cells": [
        {"cell_type": "code", "source": "import numpy as np\n", "metadata": {"papermill": {"status": "completed"}}, "outputs": []},
        {"cell_type": "markdown", "source": "x", "metadata": {}},
        {"cell_type": "code", "source": ["# write it\n", "spark.createDataFrame(df).writeTo('t').append()\n"],
         "metadata": {"papermill": {"status": "running"}}, "outputs": []}]}).encode()


def test_a_kernel_killed_for_memory_says_so_and_where():
    ns = _runner("kernel_died", "_running_cell", "with_cell_error")
    msg = ns["kernel_died"](_dead_nb(), {"limit": int(3.5 * 2**30), "peak": int(3.5 * 2**30), "oom_kills": 1})
    assert msg.startswith("out of memory in code cell 2 (spark.createDataFrame") and "limit 3.5 GB, peak 3.5 GB" in msg
    assert "PyIceberg" in msg and "more memory" in msg
    assert ns["kernel_died"](_dead_nb(), {}).startswith("the notebook's kernel died in code cell 2")
    nb = json.loads(ns["with_cell_error"](_dead_nb(), msg))
    last = nb["cells"][2]
    assert last["outputs"][-1]["output_type"] == "error" and last["outputs"][-1]["evalue"] == msg
    assert last["metadata"]["papermill"]["status"] == "failed"


# ── the advisor: memory per cell ──────────────────────────────────────────────────────────────────────────────────────
def test_memory_lines_are_kept_and_the_peak_found(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(NB))
    adv = importlib.import_module("poldrix_advisor")
    f = tmp_path / "advice.jsonl"
    adv.write(str(f), {}, "cell 4", {"memory_peak_bytes": 3 * 2**30, "memory_limit_bytes": 4 * 2**30})
    line = json.loads(f.read_text())
    kept = sparkadvice._clean(line)
    assert kept["measure"] == {"memory_peak_bytes": 3 * 2**30, "memory_limit_bytes": 4 * 2**30}
    lines = [{"step": "nb", "label": "cell 2", "measure": {"memory_peak_bytes": 2**30}, "hints": []},
             {"step": "nb", "label": "cell 4", "measure": kept["measure"], "hints": []}]
    assert sparkadvice.memory_peak(lines) == {"bytes": 3 * 2**30, "limit": 4 * 2**30, "where": "nb · cell 4"}
    assert sparkadvice.totals(lines)["memory_peak_bytes"] == 3 * 2**30          # (the highest, not a sum)


# ── email on failure ──────────────────────────────────────────────────────────────────────────────────────────────────
class _U:
    def __init__(self, email):
        self.claims = {"email": email}


def test_a_new_pipeline_emails_its_creator_on_failure():
    assert pl.failure_mail(_U("Grace@Example.com")) == {"on": "failure", "emails": ["grace@example.com"]}
    assert pl.failure_mail(_U("")) == {} and pl.failure_mail(None) == {}


def test_without_email_set_up_saving_says_so(monkeypatch):
    monkeypatch.setattr(mailer, "enabled", lambda: False)
    assert "no email set up" in pl.mail_note({"notify": {"emails": ["a@b.example.com"]}})
    assert pl.mail_note({"notify": {}}) == ""
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    assert pl.mail_note({"notify": {"emails": ["a@b.example.com"]}}) == ""


def test_a_pipeline_failing_run_after_run_is_emailed_once_a_day():
    now = time.time()
    add("a", "FAILURE", pipeline_id=9, created=now - 300, ended=now - 200)
    add("b", "FAILURE", pipeline_id=9, created=now - 100, ended=now - 50)
    assert notify._failing_still(9, "a") is False                                # (the first failure: emailed)
    db.x("insert into run_notified (run_id, status, at) values ('a','FAILURE',?)", now - 200)
    assert notify._failing_still(9, "b") is True                                 # (still failing, emailed today: quiet)
    db.x("update run_notified set at=? where run_id='a'", now - notify.QUIET_FAILURES - 10)
    assert notify._failing_still(9, "b") is False                                # (a day later: again)
    add("c", "SUCCESS", pipeline_id=9, created=now - 40, ended=now - 30)
    add("d", "FAILURE", pipeline_id=9, created=now - 20, ended=now - 10)
    assert notify._failing_still(9, "d") is False                                # (failing after a success: emailed)


# ── schedules say their time zone; run_notebook's pipelines stay out of the list ──────────────────────────────────────
def test_a_schedule_says_its_time_zone():
    assert schedules.describe_entry({"cron": "0 6 * * *", "tz": ""}) == f"Every day at 06:00 {schedules.TZ}"
    assert schedules.describe_entry({"cron": "0 6 * * *", "tz": "UTC"}) == "Every day at 06:00 UTC"
    assert schedules.describe_entry({"cron": "*/5 * * * *", "tz": ""}) == "Every 5 minutes"


def test_notebook_runs_are_told_apart_by_their_mark_not_their_name():
    nb = [{"kind": "notebook", "notebook": "nb_x.ipynb"}]
    assert pl.is_notebook_run({"name": "Run: nb_x", "steps": nb, "schedule": None, "settings": {"notebook_run": True}})
    assert not pl.is_notebook_run({"name": "Run: nb_x", "steps": nb, "schedule": None, "settings": {}})      # (named so by a person)
    assert pl._settings(json.dumps({"notebook_run": True}))["notebook_run"] is True
    assert pl.settings_clean({"notebook_run": True})["notebook_run"] is True
