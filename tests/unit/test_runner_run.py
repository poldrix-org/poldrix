"""The pipelines image's run process (python -m poldrix_pipelines.run): its log goes to Studio in batches
once the run has its connection key (kept while Studio doesn't answer), and the run's end is SUCCESS, FAILURE with why,
or FAILURE for a run an Approval step paused (exit 2: Studio knows it waits). Also the step settings (Config)."""
import os
import sys

import pytest
from support import repo_path

sys.path.insert(0, str(repo_path("images/pipelines")))
os.environ.setdefault("POLDRIX_DOMAIN", "poldrix.test")

import poldrix_pipelines as cp  # noqa: E402
from poldrix_pipelines import run as rp  # noqa: E402


def test_the_log_goes_in_batches_after_the_key(monkeypatch, capsys):
    sent = []
    log = rp.Log("r1", post=lambda b: sent.append(list(b)) or True)
    log.info("before the key")
    assert log.flush() is False and sent == []                       # (no key yet: kept)
    log.key = "k"
    monkeypatch.setattr(rp, "BATCH", 2)
    log.warning("w")
    log.error("e")
    assert log.flush() is True
    assert [[x["message"] for x in b] for b in sent] == [["before the key", "w"], ["e"]]
    assert [x["level"] for b in sent for x in b] == ["INFO", "WARNING", "ERROR"]
    assert "INFO before the key" in capsys.readouterr().out          # (printed too: the container's output)


def test_lines_wait_while_studio_doesnt_answer(monkeypatch):
    answers = [False, True, True]
    sent = []
    log = rp.Log("r1", post=lambda b: (sent.append(list(b)), answers.pop(0))[1])
    log.key = "k"
    monkeypatch.setattr(rp, "PENDING_MAX", 3)
    for i in range(5):
        log.info(str(i))
    assert log.flush() is False and len(log.pending) == 3 and log.dropped == 2
    assert log.flush() is True and log.pending == [] and log.dropped == 0
    assert sent[-1][0]["message"].startswith("(2 log lines weren't kept") and [x["message"] for x in sent[-1][1:]] == ["2", "3", "4"]


def test_how_a_run_ends(capsys):
    log = rp.Log("r1", post=lambda b: True)
    assert rp.run("r1", "n", log, body=lambda ctx, nonce: ctx.log.info("ok")) == ("SUCCESS", "", 0)

    def fails(ctx, nonce):
        raise cp.Failure(description="step 2/2 (sql): table not found\nline 2: boom")
    status, why, code = rp.run("r1", "n", log, body=fails)
    assert (status, code) == ("FAILURE", 1) and why.endswith("boom") and log.pending[-1]["message"] == "error: line 2: boom"

    def pauses(ctx, nonce):
        raise cp._Paused("step 1/1 (approval): paused until somebody answers")
    assert rp.run("r1", "n", log, body=pauses) == ("FAILURE", "step 1/1 (approval): paused until somebody answers", 2)
    assert log.pending[-1]["level"] == "INFO"


def test_step_settings():
    s = cp.StepConfig(kind="sql", retries="2", unknown="x", notebook=None)
    assert s.retries == 2 and s.notebook == "" and not hasattr(s, "unknown")
    with pytest.raises(AttributeError):
        s.kind = "notebook"
    assert s.model_copy(update={"kind": "notebook"}).kind == "notebook" and s.kind == "sql"
    with pytest.raises(TypeError):
        cp.StepConfig()
